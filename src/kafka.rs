//! Kafka glue (docs/PLAN.md §5.1). Everything that decides anything lives in `consumer`,
//! `runs` and `outbox`; this module only moves bytes between them and the broker.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{Header, Headers, Message, OwnedHeaders, OwnedMessage};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use sqlx::PgPool;

use crate::consumer::{self, EVENTS_TOPIC, Handled, Msg, REDRIVE_HEADER};
use crate::contract::ContractConfig;
use crate::outbox::Publisher;

pub struct Producer(FutureProducer);

impl Producer {
    pub fn new(brokers: &str) -> Result<Self, KafkaError> {
        ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set("compression.type", "zstd")
            .create()
            .map(Self)
    }

    /// Publishes with an explicit broker timestamp (CreateTime) and optional redrive header.
    pub async fn send(
        &self,
        topic: &str,
        key: Option<&str>,
        payload: &[u8],
        at: Option<DateTime<Utc>>,
        redrive: bool,
    ) -> Result<(), String> {
        let mut rec: FutureRecord<'_, str, [u8]> = FutureRecord::to(topic).payload(payload);
        if let Some(k) = key {
            rec = rec.key(k);
        }
        if let Some(t) = at {
            rec = rec.timestamp(t.timestamp_millis());
        }
        if redrive {
            rec = rec.headers(OwnedHeaders::new().insert(Header {
                key: REDRIVE_HEADER,
                value: Some("1"),
            }));
        }
        self.0
            .send(rec, Duration::from_secs(30))
            .await
            .map(|_| ())
            .map_err(|(e, _)| e.to_string())
    }
}

impl Publisher for Producer {
    async fn publish(&self, topic: &str, key: &str, payload: &[u8]) -> Result<(), String> {
        self.send(topic, Some(key), payload, None, false).await
    }
}

/// When to close a batch: at `max` records of one partition, or `wait` after the first
/// buffered record, whichever comes first.
#[derive(Debug, Clone, Copy)]
pub struct Batching {
    pub max: usize,
    pub wait: Duration,
}

/// Consumes `payments.events` forever. Records are buffered per partition and each batch is
/// one database transaction (`consumer::handle_batch`); its offset is committed only after
/// that transaction. A transient error retries the whole batch with backoff, never DLQs.
/// ponytail: retrying inline pauses every partition this instance owns, not just the failing
/// one; per-partition pause/resume if one bad partition must not hold the others.
pub async fn consume(
    brokers: &str,
    group: &str,
    pool: &PgPool,
    cfg: &ContractConfig,
    orphan_ttl: chrono::TimeDelta,
    batching: Batching,
) -> Result<(), KafkaError> {
    let c: Arc<StreamConsumer> = Arc::new(
        ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "true")
            .set("auto.offset.reset", "earliest")
            // A dead consumer's partitions move after 10 s instead of 45 s (60 s lag target).
            .set("session.timeout.ms", "10000")
            .create()?,
    );
    c.subscribe(&[EVENTS_TOPIC])?;
    let mut sweep = tokio::time::interval(Duration::from_secs(60));
    let mut lag = tokio::time::interval(Duration::from_secs(15));
    let mut lag_check: Option<tokio::task::JoinHandle<()>> = None;
    let mut buf: HashMap<i32, Vec<OwnedMessage>> = HashMap::new();
    // ponytail: one deadline for the whole buffer, so a partition may close early (never late).
    let mut deadline: Option<tokio::time::Instant> = None;
    loop {
        tokio::select! {
            r = c.recv() => match r {
                Err(KafkaError::PartitionEOF(p)) => match buf.remove(&p) {
                    Some(b) => flush(&c, pool, cfg, p, b, true).await,
                    None => retry(|| consumer::mark_caught_up(pool, p)).await,
                },
                Err(e) => eprintln!("kafka: {e}"),
                Ok(m) => {
                    let p = m.partition();
                    let b = buf.entry(p).or_default();
                    b.push(m.detach());
                    deadline.get_or_insert_with(|| tokio::time::Instant::now() + batching.wait);
                    if b.len() >= batching.max {
                        let b = buf.remove(&p).unwrap_or_default();
                        flush(&c, pool, cfg, p, b, false).await;
                    }
                }
            },
            () = async { tokio::time::sleep_until(deadline.unwrap_or_else(tokio::time::Instant::now)).await }, if deadline.is_some() => {
                for (p, b) in buf.drain() {
                    flush(&c, pool, cfg, p, b, false).await;
                }
            }
            _ = lag.tick(), if lag_check.as_ref().is_none_or(tokio::task::JoinHandle::is_finished) => {
                // fetch_watermarks takes ~0.5 s per partition behind in-flight fetches: run it
                // beside the loop, never in it, or it stalls consumption (~12 s every 15 s).
                let (c2, pool) = (Arc::clone(&c), pool.clone());
                lag_check = Some(tokio::spawn(async move {
                    let marks = tokio::task::spawn_blocking(move || {
                        owned(&c2).into_iter()
                            .filter_map(|p| c2.fetch_watermarks(EVENTS_TOPIC, p, Duration::from_secs(5)).ok().map(|(_, hw)| (p, hw)))
                            .collect::<Vec<_>>()
                    }).await.unwrap_or_default();
                    if let Err(e) = consumer::record_high_water(&pool, &marks).await {
                        eprintln!("high water: {e}");
                    }
                }));
            }
            _ = sweep.tick() => {
                match consumer::sweep_orphans(pool, &owned(&c), Utc::now() - orphan_ttl).await {
                    Ok(0) => {}
                    Ok(n) => eprintln!("swept {n} orphan events to the DLQ"),
                    Err(e) => eprintln!("sweep: {e}"),
                }
            }
        }
        if buf.is_empty() {
            deadline = None;
        }
    }
}

/// One partition's batch: one transaction, then the offset commit.
async fn flush(
    c: &StreamConsumer,
    pool: &PgPool,
    cfg: &ContractConfig,
    partition: i32,
    batch: Vec<OwnedMessage>,
    eof: bool,
) {
    let Some(last) = batch.last().map(Message::offset) else {
        return;
    };
    let msgs: Vec<Msg<'_>> = batch
        .iter()
        .map(|m| Msg {
            partition,
            offset: m.offset(),
            key: m.key().and_then(|k| std::str::from_utf8(k).ok()),
            payload: m.payload().unwrap_or_default(),
            // ponytail: a record without a timestamp is judged against now().
            timestamp: m
                .timestamp()
                .to_millis()
                .and_then(DateTime::from_timestamp_millis)
                .unwrap_or_else(Utc::now),
            redrive: m
                .headers()
                .is_some_and(|h| h.iter().any(|x| x.key == REDRIVE_HEADER)),
        })
        .collect();
    let handled = retry(|| consumer::handle_batch(pool, cfg, &msgs, eof)).await;
    for (m, h) in msgs.iter().zip(handled) {
        if let Handled::Dlq(reason) = h {
            eprintln!("dlq: partition {partition} offset {}: {reason}", m.offset);
        }
    }
    // A lost commit only means redelivery, which processed_events absorbs.
    let mut tpl = TopicPartitionList::new();
    let commit = tpl
        .add_partition_offset(EVENTS_TOPIC, partition, Offset::Offset(last + 1))
        .and_then(|()| c.commit(&tpl, CommitMode::Async));
    if let Err(e) = commit {
        eprintln!("commit: {e}");
    }
}

fn owned(c: &StreamConsumer) -> Vec<i32> {
    c.assignment()
        .map(|a| {
            a.elements_for_topic(EVENTS_TOPIC)
                .iter()
                .map(|e| e.partition())
                .collect()
        })
        .unwrap_or_default()
}

/// Retries a transient database error with exponential backoff, up to 30 s between tries.
async fn retry<T, F: Future<Output = Result<T, sqlx::Error>>>(mut f: impl FnMut() -> F) -> T {
    let mut wait = Duration::from_millis(100);
    loop {
        match f().await {
            Ok(v) => return v,
            Err(e) => {
                eprintln!("transient: {e}; retrying in {wait:?}");
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(Duration::from_secs(30));
            }
        }
    }
}
