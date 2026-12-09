//! Outbox relay and DLQ redrive (docs/PLAN.md §5.1).
//!
//! Several relays may run: each claims rows with `FOR UPDATE SKIP LOCKED`. A row is marked
//! published only after the broker acked it, so a failed publish leaves it for the next pass.
//! Delivery is at-least-once; consumers dedupe on the payload's id (part of the contract).

use chrono::{DateTime, Utc};
use sqlx::PgPool;

use crate::consumer::DLQ_TOPIC;

pub trait Publisher {
    #[allow(async_fn_in_trait)] // only used with concrete types, never `dyn`
    async fn publish(&self, topic: &str, key: &str, payload: &[u8]) -> Result<(), String>;
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Relayed {
    pub published: usize,
    /// The first publish error; that row and the rest of the batch stay unpublished.
    pub error: Option<String>,
}

pub async fn relay_once<P: Publisher>(
    pool: &PgPool,
    p: &P,
    batch: i64,
) -> Result<Relayed, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let rows: Vec<(i64, String, String, String)> = sqlx::query_as(
        "SELECT id, topic, msg_key, payload::text FROM outbox
         WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED",
    )
    .bind(batch)
    .fetch_all(&mut *tx)
    .await?;
    let mut out = Relayed::default();
    let mut done = Vec::new();
    for (id, topic, key, payload) in rows {
        if let Err(e) = p.publish(&topic, &key, payload.as_bytes()).await {
            out.error = Some(e);
            break; // keep per-key order: nothing after a failed row goes out first
        }
        done.push(id);
    }
    sqlx::query("UPDATE outbox SET published_at = now() WHERE id = ANY($1)")
        .bind(&done)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    out.published = done.len();
    Ok(out)
}

/// A DLQ'd record to publish again on `payments.events`, with its original key and
/// broker timestamp so it validates exactly as it did the first time (§3.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Redrive {
    pub key: Option<String>,
    pub payload: String,
    pub timestamp: DateTime<Utc>,
}

/// DLQ history for `reason` since `since`, oldest first.
pub async fn redrive_batch(
    pool: &PgPool,
    reason: &str,
    since: DateTime<Utc>,
) -> Result<Vec<Redrive>, sqlx::Error> {
    let rows: Vec<(Option<String>, String, String)> = sqlx::query_as(
        "SELECT payload->>'source_key', payload->>'original_redacted', payload->>'source_timestamp'
         FROM outbox WHERE topic = $1 AND payload->>'reason_code' = $2 AND created_at >= $3
         ORDER BY id",
    )
    .bind(DLQ_TOPIC)
    .bind(reason)
    .bind(since)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|(key, payload, ts)| {
            let timestamp = DateTime::parse_from_rfc3339(&ts).ok()?.with_timezone(&Utc);
            Some(Redrive {
                key,
                payload,
                timestamp,
            })
        })
        .collect())
}
