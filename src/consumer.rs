//! `payments.events` consumer core (docs/PLAN.md §3.2, §3.4, §5.1), without Kafka.
//!
//! `handle_batch` turns a run of records from one partition into one Postgres transaction:
//! per record, dedupe, validate, then store / park / DLQ (through the outbox); then the
//! partition watermark once. Records are handled in offset order on the same transaction, so
//! each one sees what the earlier ones wrote, and gets the outcome it would get alone. The
//! caller commits the Kafka offset only after `Ok`. An `Err` is always transient (database
//! down, timeout): nothing was committed, the caller retries the whole batch, never DLQs.
//! ponytail: no SAVEPOINT per record. A permanent outcome is decided before a record writes
//! anything, so a failed statement can only be a database error, which aborts the batch.

use chrono::{DateTime, NaiveDate, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::contract::{self, ContractConfig, EventType, PaymentEvent, Record, Rejection};

pub const EVENTS_TOPIC: &str = "payments.events";
pub const DLQ_TOPIC: &str = "payments.events.dlq";
/// Header set by `recon redrive`: a DLQ'd `event_id` may be processed again (§5.1).
pub const REDRIVE_HEADER: &str = "x-redrive";

/// One Kafka record and where it came from.
#[derive(Debug, Clone, Copy)]
pub struct Msg<'a> {
    pub partition: i32,
    pub offset: i64,
    pub key: Option<&'a str>,
    pub payload: &'a [u8],
    /// Broker timestamp; all time checks use it (§3.1).
    pub timestamp: DateTime<Utc>,
    pub redrive: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Handled {
    /// Written to `transactions` (possibly with a `late_event` / `over_refund` exception).
    Stored,
    /// A movement whose root capture has not arrived yet (§3.2).
    Parked,
    /// Already processed: same `event_id`, or same `payment_id` with the same content.
    Duplicate,
    Dlq(&'static str),
}

/// One record in its own transaction.
pub async fn handle(
    pool: &PgPool,
    cfg: &ContractConfig,
    m: &Msg<'_>,
) -> Result<Handled, sqlx::Error> {
    Ok(handle_batch(pool, cfg, std::slice::from_ref(m), false).await?[0])
}

/// Records of one partition, in offset order, in one transaction. `eof`: the last record is
/// the partition's end, so the watermark is marked caught up (§3.5.2).
pub async fn handle_batch(
    pool: &PgPool,
    cfg: &ContractConfig,
    batch: &[Msg<'_>],
    eof: bool,
) -> Result<Vec<Handled>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let mut out = Vec::with_capacity(batch.len());
    let mut max_at = None;
    for m in batch {
        let (handled, occurred_at) = one(&mut tx, cfg, m).await?;
        out.push(handled);
        max_at = max_at.max(occurred_at);
    }
    if let Some(last) = batch.last() {
        watermark(&mut tx, last, max_at, eof).await?;
    }
    tx.commit().await?;
    Ok(out)
}

async fn one(
    tx: &mut PgConnection,
    cfg: &ContractConfig,
    m: &Msg<'_>,
) -> Result<(Handled, Option<DateTime<Utc>>), sqlx::Error> {
    let sha: [u8; 32] = Sha256::digest(m.payload).into();
    // Read leniently so even an invalid record can be deduped by its id.
    let event_id = serde_json::from_slice::<Value>(m.payload)
        .ok()
        .and_then(|v| {
            v.get("event_id")?
                .as_str()
                .and_then(|s| Uuid::parse_str(s).ok())
        });

    let seen: Option<(String, Vec<u8>)> = match event_id {
        Some(id) => sqlx::query_as(
            "SELECT outcome, content_sha256 FROM processed_events WHERE event_id = $1 FOR UPDATE",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?,
        None => None,
    };
    let retry = |outcome: &str| outcome == "dlq" && m.redrive;
    let (handled, occurred_at) = match seen {
        Some((outcome, old)) if !retry(&outcome) => {
            if old == sha {
                (Handled::Duplicate, None)
            } else {
                // Keep the processed_events row of the first version untouched.
                dlq(
                    tx,
                    m,
                    "conflicting_duplicate",
                    "same event_id, different content",
                )
                .await?;
                return Ok((Handled::Dlq("conflicting_duplicate"), None));
            }
        }
        _ => {
            let rec = Record {
                key: m.key,
                payload: m.payload,
                timestamp: m.timestamp,
            };
            match contract::validate(&rec, cfg) {
                Err(Rejection { reason, detail }) => {
                    dlq(tx, m, reason, &detail).await?;
                    (Handled::Dlq(reason), None)
                }
                Ok(ev) => (accept(tx, cfg, m, &ev).await?, Some(ev.occurred_at)),
            }
        }
    };

    if let (Some(id), false) = (event_id, handled == Handled::Duplicate) {
        let outcome = if matches!(handled, Handled::Dlq(_)) {
            "dlq"
        } else {
            "stored"
        };
        sqlx::query(
            "INSERT INTO processed_events (event_id, content_sha256, outcome) VALUES ($1, $2, $3)
             ON CONFLICT (event_id) DO UPDATE
             SET content_sha256 = EXCLUDED.content_sha256, outcome = EXCLUDED.outcome,
                 processed_at = now()",
        )
        .bind(id)
        .bind(&sha[..])
        .bind(outcome)
        .execute(&mut *tx)
        .await?;
    }
    Ok((handled, occurred_at))
}

/// A valid event: park it if its root is unknown, else store it and, for a capture,
/// release the movements that were waiting for it (same partition, same transaction).
async fn accept(
    tx: &mut PgConnection,
    cfg: &ContractConfig,
    m: &Msg<'_>,
    ev: &PaymentEvent,
) -> Result<Handled, sqlx::Error> {
    let root_amount = match &ev.root_payment_id {
        None => None,
        Some(root) => {
            // The row lock serializes the over-refund check per root (§3.2).
            let row: Option<(String, i64)> = sqlx::query_as(
                "SELECT event_type, amount_cents FROM transactions WHERE payment_id = $1 FOR UPDATE",
            )
            .bind(root)
            .fetch_optional(&mut *tx)
            .await?;
            match row {
                None => {
                    park(tx, m, ev, root).await?;
                    return Ok(Handled::Parked);
                }
                Some((t, _)) if t != EventType::Captured.as_str() => {
                    dlq(
                        tx,
                        m,
                        "invalid_root_payment_id",
                        "root_payment_id is not a capture",
                    )
                    .await?;
                    return Ok(Handled::Dlq("invalid_root_payment_id"));
                }
                Some((_, amount)) => Some(amount),
            }
        }
    };
    let handled = store(tx, m, ev, root_amount).await?;
    if ev.event_type == EventType::Captured && handled == Handled::Stored {
        release(tx, cfg, ev).await?;
    }
    Ok(handled)
}

async fn store(
    tx: &mut PgConnection,
    m: &Msg<'_>,
    ev: &PaymentEvent,
    root_amount: Option<i64>,
) -> Result<Handled, sqlx::Error> {
    let bsha = business_sha(ev);
    let existing: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT content_sha256 FROM transaction_keys WHERE payment_id = $1 FOR UPDATE",
    )
    .bind(&ev.payment_id)
    .fetch_optional(&mut *tx)
    .await?;
    match existing {
        // A producer retry that minted a new event_id.
        Some(old) if old == bsha => return Ok(Handled::Duplicate),
        Some(_) => {
            dlq(
                tx,
                m,
                "conflicting_duplicate",
                "same payment_id, different content",
            )
            .await?;
            return Ok(Handled::Dlq("conflicting_duplicate"));
        }
        None => {}
    }

    let date = ev.business_date();
    sqlx::query("INSERT INTO transaction_keys (payment_id, business_date, content_sha256) VALUES ($1, $2, $3)")
        .bind(&ev.payment_id)
        .bind(date)
        .bind(&bsha[..])
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "INSERT INTO transactions (payment_id, root_payment_id, event_id, event_type, amount_cents,
             currency, provider, reference, merchant_id, occurred_at, business_date, metadata)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb)",
    )
    .bind(&ev.payment_id)
    .bind(&ev.root_payment_id)
    .bind(ev.event_id)
    .bind(ev.event_type.as_str())
    .bind(ev.amount.get())
    .bind(&ev.currency)
    .bind(&ev.provider)
    .bind(&ev.reference)
    .bind(&ev.merchant_id)
    .bind(ev.occurred_at)
    .bind(date)
    .bind(
        ev.metadata
            .as_ref()
            .map(|md| Value::Object(md.clone()).to_string()),
    )
    .execute(&mut *tx)
    .await?;

    // §3.4: a closed day is final; the event is booked as an exception on the open day.
    let open_day: Option<NaiveDate> = sqlx::query_scalar(
        "SELECT GREATEST($3::date, max(business_date) + 1) FROM day_closures
         WHERE provider = $1 HAVING bool_or(business_date = $2)",
    )
    .bind(&ev.provider)
    .bind(date)
    .bind(m.timestamp.date_naive())
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(day) = open_day {
        exception(
            tx,
            "late_event",
            ev,
            day,
            Some(date),
            ev.signed_amount().negated().get(),
        )
        .await?;
    }

    if let (Some(root), Some(capture)) = (&ev.root_payment_id, root_amount) {
        let out: i64 = sqlx::query_scalar(
            "SELECT coalesce(sum(CASE event_type WHEN 'payment.chargeback_reversed'
                                 THEN -amount_cents ELSE amount_cents END), 0)::bigint
             FROM transactions WHERE root_payment_id = $1",
        )
        .bind(root)
        .fetch_one(&mut *tx)
        .await?;
        if out > capture {
            // Real data, so an exception, not a DLQ record (§3.2). Difference: capture − out.
            exception(
                tx,
                "over_refund",
                ev,
                open_day.unwrap_or(date),
                None,
                capture - out,
            )
            .await?;
        }
    }
    Ok(Handled::Stored)
}

async fn exception(
    tx: &mut PgConnection,
    category: &str,
    ev: &PaymentEvent,
    business_date: NaiveDate,
    original_date: Option<NaiveDate>,
    difference: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO exceptions (category, provider, business_date, original_date, payment_id, difference_cents)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(category)
    .bind(&ev.provider)
    .bind(business_date)
    .bind(original_date)
    .bind(&ev.payment_id)
    .bind(difference)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

async fn park(
    tx: &mut PgConnection,
    m: &Msg<'_>,
    ev: &PaymentEvent,
    root: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO pending_events (event_id, root_payment_id, kafka_partition, kafka_offset,
             business_date, envelope, msg_key, record_timestamp)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (event_id) DO NOTHING",
    )
    .bind(ev.event_id)
    .bind(root)
    .bind(m.partition)
    .bind(m.offset)
    .bind(ev.business_date())
    .bind(String::from_utf8_lossy(m.payload).as_ref())
    .bind(m.key)
    .bind(m.timestamp)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

type PendingRow = (Uuid, i32, i64, Option<String>, DateTime<Utc>, String);

/// Released in-band, in arrival order, inside the capture's transaction (§3.2).
async fn release(
    tx: &mut PgConnection,
    cfg: &ContractConfig,
    capture: &PaymentEvent,
) -> Result<(), sqlx::Error> {
    let mut rows: Vec<PendingRow> = sqlx::query_as(
        "DELETE FROM pending_events WHERE root_payment_id = $1
         RETURNING event_id, kafka_partition, kafka_offset, msg_key, record_timestamp, envelope",
    )
    .bind(&capture.payment_id)
    .fetch_all(&mut *tx)
    .await?;
    rows.sort_by_key(|r| (r.1, r.2));
    for (event_id, partition, offset, key, ts, envelope) in &rows {
        let m = Msg {
            partition: *partition,
            offset: *offset,
            key: key.as_deref(),
            payload: envelope.as_bytes(),
            timestamp: *ts,
            redrive: false,
        };
        let rec = Record {
            key: m.key,
            payload: m.payload,
            timestamp: m.timestamp,
        };
        // It passed validation when parked; same record and timestamp give the same answer.
        let handled = match contract::validate(&rec, cfg) {
            Ok(ev) => store(tx, &m, &ev, Some(capture.amount.get())).await?,
            Err(r) => {
                dlq(tx, &m, r.reason, &r.detail).await?;
                Handled::Dlq(r.reason)
            }
        };
        if matches!(handled, Handled::Dlq(_)) {
            mark_dlq(tx, *event_id).await?;
        }
    }
    Ok(())
}

async fn mark_dlq(tx: &mut PgConnection, event_id: Uuid) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE processed_events SET outcome = 'dlq' WHERE event_id = $1")
        .bind(event_id)
        .execute(&mut *tx)
        .await?;
    Ok(())
}

/// Writes the DLQ record to the outbox; the relay publishes it (§5.1). PANs are redacted.
async fn dlq(
    tx: &mut PgConnection,
    m: &Msg<'_>,
    reason: &str,
    detail: &str,
) -> Result<(), sqlx::Error> {
    let key = m.key.map(contract::redact_pans);
    let payload = json!({
        "original_redacted": contract::redact_pans(&String::from_utf8_lossy(m.payload)),
        "reason_code": reason,
        "detail": detail,
        "source_partition": m.partition,
        "source_offset": m.offset,
        "source_key": key,
        "source_timestamp": m.timestamp.to_rfc3339(),
        "failed_at": Utc::now().to_rfc3339(),
    });
    sqlx::query("INSERT INTO outbox (topic, msg_key, payload) VALUES ($1, $2, $3::jsonb)")
        .bind(DLQ_TOPIC)
        .bind(key.unwrap_or_default())
        .bind(payload.to_string())
        .execute(&mut *tx)
        .await?;
    Ok(())
}

async fn watermark(
    tx: &mut PgConnection,
    m: &Msg<'_>,
    occurred_at: Option<DateTime<Utc>>,
    eof: bool,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO consumer_watermarks (topic, kafka_partition, max_occurred_at, committed_offset, caught_up)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (topic, kafka_partition) DO UPDATE SET
             max_occurred_at  = GREATEST(consumer_watermarks.max_occurred_at, EXCLUDED.max_occurred_at),
             committed_offset = GREATEST(consumer_watermarks.committed_offset, EXCLUDED.committed_offset),
             caught_up        = EXCLUDED.caught_up",
    )
    .bind(EVENTS_TOPIC)
    .bind(m.partition)
    .bind(occurred_at)
    .bind(m.offset + 1)
    .bind(eof)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// Partition EOF: nothing left to read, so it cannot hold a group back (§3.5.2).
pub async fn mark_caught_up(pool: &PgPool, partition: i32) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO consumer_watermarks (topic, kafka_partition, committed_offset, caught_up)
         VALUES ($1, $2, 0, true)
         ON CONFLICT (topic, kafka_partition) DO UPDATE SET caught_up = true",
    )
    .bind(EVENTS_TOPIC)
    .bind(partition)
    .execute(pool)
    .await?;
    Ok(())
}

/// Moves movements parked before `cutoff` on `partitions` (the ones this instance owns) to the
/// DLQ as `orphan_event`. Returns how many. Row locks keep it from racing an in-band release.
pub async fn sweep_orphans(
    pool: &PgPool,
    partitions: &[i32],
    cutoff: DateTime<Utc>,
) -> Result<usize, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let rows: Vec<PendingRow> = sqlx::query_as(
        "DELETE FROM pending_events WHERE event_id IN (
             SELECT event_id FROM pending_events
             WHERE kafka_partition = ANY($1) AND parked_at < $2
             FOR UPDATE SKIP LOCKED)
         RETURNING event_id, kafka_partition, kafka_offset, msg_key, record_timestamp, envelope",
    )
    .bind(partitions)
    .bind(cutoff)
    .fetch_all(&mut *tx)
    .await?;
    for (event_id, partition, offset, key, ts, envelope) in &rows {
        let m = Msg {
            partition: *partition,
            offset: *offset,
            key: key.as_deref(),
            payload: envelope.as_bytes(),
            timestamp: *ts,
            redrive: false,
        };
        dlq(&mut tx, &m, "orphan_event", "root capture never arrived").await?;
        mark_dlq(&mut tx, *event_id).await?;
    }
    tx.commit().await?;
    Ok(rows.len())
}

/// Business content of a movement, for "same `payment_id`, same content?" (§3.2). Envelope
/// fields (`event_id`, `produced_at`) are left out: a producer retry may mint new ones.
fn business_sha(ev: &PaymentEvent) -> [u8; 32] {
    let md = ev
        .metadata
        .as_ref()
        .map(|m| Value::Object(m.clone()).to_string());
    let parts = [
        ev.event_type.as_str(),
        &ev.payment_id,
        ev.root_payment_id.as_deref().unwrap_or(""),
        &ev.amount.get().to_string(),
        &ev.currency,
        &ev.provider,
        &ev.reference,
        &ev.merchant_id,
        &ev.occurred_at.to_rfc3339(),
        md.as_deref().unwrap_or(""),
    ];
    Sha256::digest(parts.join("\u{1f}")).into()
}

/// Records the broker high-water mark of owned partitions, for the lag metric (Phase 6).
pub async fn record_high_water(pool: &PgPool, marks: &[(i32, i64)]) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO consumer_watermarks (topic, kafka_partition, committed_offset, high_water_offset, high_water_at)
         SELECT $1, p, 0, h, now() FROM UNNEST($2::int[], $3::bigint[]) AS u(p, h)
         ON CONFLICT (topic, kafka_partition) DO UPDATE
             SET high_water_offset = EXCLUDED.high_water_offset, high_water_at = now()",
    )
    .bind(EVENTS_TOPIC)
    .bind(marks.iter().map(|m| m.0).collect::<Vec<_>>())
    .bind(marks.iter().map(|m| m.1).collect::<Vec<_>>())
    .execute(pool)
    .await?;
    Ok(())
}
