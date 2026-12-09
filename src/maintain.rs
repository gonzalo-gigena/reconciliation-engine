//! Housekeeping, run by `recon maintain` once a day (docs/PLAN.md §3.2, §5.2, migration 0001).
//!
//! - `processed_events` older than 14 days (twice Kafka's retention) are deleted in batches.
//! - `idempotency_keys` older than `IDEMPOTENCY_TTL` are deleted (a claim also expires lazily).
//! - Monthly partitions of `transactions` and `settlement_lines` are created ahead of time.
//!   Only months after the current one: the current month may already have rows in the
//!   DEFAULT partition, and attaching a range that the default holds rows for fails.

use chrono::{DateTime, Datelike, Months, NaiveDate, TimeDelta, Utc};
use sqlx::PgPool;

pub const PROCESSED_EVENTS_KEEP_DAYS: i64 = 14;
const BATCH: i64 = 10_000;

/// Deletes in batches so no single statement holds locks on millions of rows.
async fn delete_batched(
    pool: &PgPool,
    sql: &str,
    before: DateTime<Utc>,
) -> Result<u64, sqlx::Error> {
    let mut total = 0;
    loop {
        let n = sqlx::query(sql)
            .bind(before)
            .bind(BATCH)
            .execute(pool)
            .await?
            .rows_affected();
        total += n;
        if n == 0 {
            return Ok(total);
        }
    }
}

/// Returns (processed_events deleted, idempotency_keys deleted).
pub async fn purge(
    pool: &PgPool,
    now: DateTime<Utc>,
    idempotency_ttl_secs: i64,
) -> Result<(u64, u64), sqlx::Error> {
    let events = delete_batched(
        pool,
        "DELETE FROM processed_events WHERE event_id IN (
             SELECT event_id FROM processed_events WHERE processed_at < $1 LIMIT $2)",
        now - TimeDelta::days(PROCESSED_EVENTS_KEEP_DAYS),
    )
    .await?;
    let keys = delete_batched(
        pool,
        "DELETE FROM idempotency_keys WHERE (caller, route, key) IN (
             SELECT caller, route, key FROM idempotency_keys WHERE created_at < $1 LIMIT $2)",
        now - TimeDelta::seconds(idempotency_ttl_secs),
    )
    .await?;
    Ok((events, keys))
}

fn month_start(d: NaiveDate) -> NaiveDate {
    d.with_day(1).unwrap_or(d)
}

/// Creates the partitions for the `months_ahead` months after `today`'s month. Idempotent.
/// Returns the partitions that did not exist before.
pub async fn create_partitions(
    pool: &PgPool,
    today: NaiveDate,
    months_ahead: u32,
) -> Result<Vec<String>, sqlx::Error> {
    let mut created = Vec::new();
    let this = month_start(today);
    for i in 1..=months_ahead {
        let (Some(from), Some(to)) = (
            this.checked_add_months(Months::new(i)),
            this.checked_add_months(Months::new(i + 1)),
        ) else {
            continue;
        };
        for table in ["transactions", "settlement_lines"] {
            let name = format!("{table}_p{}", from.format("%Y%m"));
            let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                .bind(&name)
                .fetch_one(pool)
                .await?;
            if exists {
                continue;
            }
            // Names and bounds are generated here from dates, never from input.
            sqlx::query(&format!(
                "CREATE TABLE IF NOT EXISTS {name} PARTITION OF {table} FOR VALUES FROM ('{from}') TO ('{to}')"
            ))
            .execute(pool)
            .await?;
            created.push(name);
        }
    }
    Ok(created)
}
