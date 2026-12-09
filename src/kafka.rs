//! Kafka glue (docs/PLAN.md §5.1). Everything that decides anything lives in `consumer`,
//! `runs` and `outbox`; this module only moves bytes between them and the broker.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rdkafka::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{Header, Headers, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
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

/// Consumes `payments.events` forever. Offsets are committed only after the record's
/// database transaction; a transient error retries the same record with backoff, never DLQs.
/// ponytail: retrying inline pauses every partition this instance owns, not just the failing
/// one; per-partition pause/resume if one bad partition must not hold the others.
pub async fn consume(
    brokers: &str,
    group: &str,
    pool: &PgPool,
    cfg: &ContractConfig,
    orphan_ttl: chrono::TimeDelta,
) -> Result<(), KafkaError> {
    let c: Arc<StreamConsumer> = Arc::new(
        ClientConfig::new()
            .set("bootstrap.servers", brokers)
            .set("group.id", group)
            .set("enable.auto.commit", "false")
            .set("enable.partition.eof", "true")
            .set("auto.offset.reset", "earliest")
            .create()?,
    );
    c.subscribe(&[EVENTS_TOPIC])?;
    let mut sweep = tokio::time::interval(Duration::from_secs(60));
    let mut lag = tokio::time::interval(Duration::from_secs(15));
    loop {
        tokio::select! {
            r = c.recv() => match r {
                Err(KafkaError::PartitionEOF(p)) => retry(|| consumer::mark_caught_up(pool, p)).await,
                Err(e) => eprintln!("kafka: {e}"),
                Ok(m) => {
                    let msg = Msg {
                        partition: m.partition(),
                        offset: m.offset(),
                        key: m.key().and_then(|k| std::str::from_utf8(k).ok()),
                        payload: m.payload().unwrap_or_default(),
                        // ponytail: a record without a timestamp is judged against now().
                        timestamp: m.timestamp().to_millis().and_then(DateTime::from_timestamp_millis).unwrap_or_else(Utc::now),
                        redrive: m.headers().is_some_and(|h| h.iter().any(|x| x.key == REDRIVE_HEADER)),
                    };
                    if let Handled::Dlq(reason) = retry(|| consumer::handle(pool, cfg, &msg)).await {
                        eprintln!("dlq: partition {} offset {}: {reason}", msg.partition, msg.offset);
                    }
                    // A lost commit only means redelivery, which processed_events absorbs.
                    if let Err(e) = c.commit_message(&m, CommitMode::Async) {
                        eprintln!("commit: {e}");
                    }
                }
            },
            _ = lag.tick() => {
                // fetch_watermarks blocks on a broker round trip: keep it off this thread.
                let c2 = Arc::clone(&c);
                let marks = tokio::task::spawn_blocking(move || {
                    owned(&c2).into_iter()
                        .filter_map(|p| c2.fetch_watermarks(EVENTS_TOPIC, p, Duration::from_secs(5)).ok().map(|(_, hw)| (p, hw)))
                        .collect::<Vec<_>>()
                }).await.unwrap_or_default();
                if let Err(e) = consumer::record_high_water(pool, &marks).await {
                    eprintln!("high water: {e}");
                }
            }
            _ = sweep.tick() => {
                match consumer::sweep_orphans(pool, &owned(&c), Utc::now() - orphan_ttl).await {
                    Ok(0) => {}
                    Ok(n) => eprintln!("swept {n} orphan events to the DLQ"),
                    Err(e) => eprintln!("sweep: {e}"),
                }
            }
        }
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
