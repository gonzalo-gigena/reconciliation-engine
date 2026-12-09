//! `recon` commands (docs/PLAN.md §6):
//!
//! ```text
//! recon ingest <path> --provider P --date YYYY-MM-DD --kind settlement|deposit --revision N
//! recon simulate --date YYYY-MM-DD [--count N] [--out F]  publish synthetic payments.events
//!                                                (--out: write `key value` lines for rpk)
//! recon consume                                  payments.events → Postgres / DLQ outbox
//! recon relay                                    outbox → Kafka
//! recon worker                                   queue eligible groups, run them
//! recon close --provider P --date YYYY-MM-DD     make a group final, emit recon.day-closed
//! recon redrive --reason R --since RFC3339       publish DLQ'd records again
//! recon serve                                    ops HTTP API (/api/v1, src/api.rs), /metrics
//! recon maintain                                 daily: purge dedupe/idempotency rows, add partitions
//! ```
//!
//! Environment: `DATABASE_URL` (required); `KAFKA_BROKERS` (localhost:9092); `CONSUMER_GROUP`
//! (recon); `EVENT_PARTITIONS` (24); `RUN_GRACE_SECS` (3600); `RUN_LEASE_SECS` (30);
//! `ORPHAN_EVENT_TTL_SECS` (86400); consume: `CONSUMER_BATCH` (500, 1..=10000 records per
//! transaction), `CONSUMER_BATCH_MS` (100, 1..=10000); ingest: `RAW_STORE_DIR` (./raw-store), `CHUNK_LINES`
//! (1000..=100000), `MAX_REJECTED_LINE_BPS` (0..=500). Re-running an ingest resumes it.
//! serve: `API_ADDR` (127.0.0.1:8080), `API_TOKENS` (required, see `api::parse_tokens`),
//! `IDEMPOTENCY_TTL_SECS` (604800, 1d..=30d), plus the ingest and run settings above.
//! Alert thresholds (src/metrics.rs): `FILE_SLA_SECS` (43200), `ALERT_DLQ_PER_HOUR` (50),
//! `ALERT_CONSUMER_LAG` (36000), `ALERT_CONSUMER_STALE_SECS` (300), `ALERT_WATERMARK_AGE_SECS`
//! (3600), `ALERT_MATCH_RATE_DROP_BPS` (500), `ALERT_OPEN_EXCEPTION_CENTS` (1000000),
//! `ALERT_OUTBOX_AGE_SECS` (300).

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use recon::contract::ContractConfig;
use recon::ingest::{self, FileMeta, Outcome, Settings};
use recon::kafka::Producer;
use recon::{kafka, outbox, runs, simulate};

const USAGE: &str = "usage: recon ingest|simulate|consume|relay|worker|close|redrive|serve|maintain (see src/main.rs)";

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok()
}

/// Positive integer setting with a default.
fn setting(k: &str, default: i64) -> Result<i64, String> {
    env(k).map_or(Ok(default), |v| {
        v.parse()
            .ok()
            .filter(|n| *n > 0)
            .ok_or(format!("{k} must be a positive integer"))
    })
}

fn flag(args: &[String], name: &str) -> Result<String, String> {
    args.iter()
        .position(|a| a == name)
        .and_then(|i| args.get(i + 1).cloned())
        .ok_or_else(|| format!("missing {name}\n{USAGE}"))
}

fn date(s: &str) -> Result<NaiveDate, String> {
    NaiveDate::parse_from_str(s, "%Y-%m-%d").map_err(|e| format!("--date: {e}"))
}

async fn run() -> Result<ExitCode, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cmd = args.first().ok_or(USAGE)?.as_str();
    let brokers = env("KAFKA_BROKERS").unwrap_or_else(|| "localhost:9092".into());
    if cmd == "simulate" {
        let day = date(&flag(&args, "--date")?)?;
        let count = flag(&args, "--count").map_or(Ok(1000), |c| {
            c.parse().map_err(|_| "--count must be a number")
        })?;
        let msgs = [simulate::valid(count, day), simulate::invalid(day)].concat();
        if let Ok(out) = flag(&args, "--out") {
            // `key value` per line, for `rpk topic produce -f '%k %v\n'` (scripts/chaos.sh).
            // Keys hold no spaces and JSON payloads no raw newlines.
            let text: String = msgs
                .iter()
                .map(|m| format!("{} {}\n", m.key, m.payload))
                .collect();
            std::fs::write(&out, text).map_err(|e| format!("{out}: {e}"))?;
            println!("wrote {} records to {out}", msgs.len());
            return Ok(ExitCode::SUCCESS);
        }
        let p = Producer::new(&brokers).map_err(|e| e.to_string())?;
        for m in &msgs {
            p.send(
                recon::consumer::EVENTS_TOPIC,
                Some(&m.key),
                m.payload.as_bytes(),
                Some(m.timestamp),
                false,
            )
            .await?;
        }
        println!("published {} records", msgs.len());
        return Ok(ExitCode::SUCCESS);
    }

    let url = env("DATABASE_URL").ok_or("DATABASE_URL is not set")?;
    let pool = sqlx::PgPool::connect(&url)
        .await
        .map_err(|e| e.to_string())?;
    let rs = runs::Settings {
        partitions: setting("EVENT_PARTITIONS", 24)?,
        grace: TimeDelta::seconds(setting("RUN_GRACE_SECS", 3600)?),
        lease: TimeDelta::seconds(setting("RUN_LEASE_SECS", 30)?),
    };
    match cmd {
        "ingest" => ingest_cmd(&pool, &args).await,
        "consume" => {
            let group = env("CONSUMER_GROUP").unwrap_or_else(|| "recon".into());
            let ttl = TimeDelta::seconds(setting("ORPHAN_EVENT_TTL_SECS", 86_400)?);
            let cfg = ContractConfig::defaults();
            cfg.validate()?;
            let batching = kafka::Batching {
                max: usize::try_from(setting("CONSUMER_BATCH", 500)?)
                    .ok()
                    .filter(|n| *n <= 10_000)
                    .ok_or("CONSUMER_BATCH must be in 1..=10000")?,
                wait: Duration::from_millis(
                    u64::try_from(setting("CONSUMER_BATCH_MS", 100)?)
                        .ok()
                        .filter(|n| *n <= 10_000)
                        .ok_or("CONSUMER_BATCH_MS must be in 1..=10000")?,
                ),
            };
            kafka::consume(&brokers, &group, &pool, &cfg, ttl, batching)
                .await
                .map_err(|e| e.to_string())?;
            Ok(ExitCode::SUCCESS)
        }
        "relay" => {
            let p = Producer::new(&brokers).map_err(|e| e.to_string())?;
            loop {
                let r = outbox::relay_once(&pool, &p, 500)
                    .await
                    .map_err(|e| e.to_string())?;
                if let Some(e) = &r.error {
                    eprintln!("publish failed, will retry: {e}");
                }
                if r.published == 0 {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
        "worker" => loop {
            let queued = runs::schedule(&pool, &rs)
                .await
                .map_err(|e| e.to_string())?;
            if !queued.is_empty() {
                println!("queued runs {queued:?}");
            }
            match runs::work_once(&pool, &rs)
                .await
                .map_err(|e| e.to_string())?
            {
                Some((c, r)) => {
                    println!("run {} {} {}: {r:?}", c.run_id, c.provider, c.business_date)
                }
                None => tokio::time::sleep(Duration::from_secs(5)).await,
            }
        },
        "close" => {
            let provider = flag(&args, "--provider")?;
            let day = date(&flag(&args, "--date")?)?;
            match runs::close_day(&pool, &provider, day)
                .await
                .map_err(|e| e.to_string())?
            {
                Ok(run_id) => println!("closed {provider} {day} at run {run_id}"),
                Err(e) => return Err(e.to_string()),
            }
            Ok(ExitCode::SUCCESS)
        }
        "redrive" => {
            let reason = flag(&args, "--reason")?;
            let since: DateTime<Utc> = flag(&args, "--since")?
                .parse()
                .map_err(|e| format!("--since: {e}"))?;
            let p = Producer::new(&brokers).map_err(|e| e.to_string())?;
            let batch = outbox::redrive_batch(&pool, &reason, since)
                .await
                .map_err(|e| e.to_string())?;
            for r in &batch {
                p.send(
                    recon::consumer::EVENTS_TOPIC,
                    r.key.as_deref(),
                    r.payload.as_bytes(),
                    Some(r.timestamp),
                    true,
                )
                .await?;
            }
            println!("redrove {} records", batch.len());
            Ok(ExitCode::SUCCESS)
        }
        "maintain" => {
            let (events, keys) = recon::maintain::purge(&pool, Utc::now(), idempotency_ttl()?)
                .await
                .map_err(|e| e.to_string())?;
            let parts = recon::maintain::create_partitions(&pool, Utc::now().date_naive(), 2)
                .await
                .map_err(|e| e.to_string())?;
            println!(
                "purged {events} processed_events, {keys} idempotency_keys; created partitions {parts:?}"
            );
            Ok(ExitCode::SUCCESS)
        }
        "serve" => {
            let ttl = idempotency_ttl()?;
            let d = recon::metrics::Thresholds::defaults();
            let thresholds = recon::metrics::Thresholds {
                file_sla_secs: setting("FILE_SLA_SECS", d.file_sla_secs)?,
                dlq_per_hour: setting("ALERT_DLQ_PER_HOUR", d.dlq_per_hour)?,
                consumer_lag: setting("ALERT_CONSUMER_LAG", d.consumer_lag)?,
                consumer_stale_secs: setting("ALERT_CONSUMER_STALE_SECS", d.consumer_stale_secs)?,
                watermark_age_secs: setting("ALERT_WATERMARK_AGE_SECS", d.watermark_age_secs)?,
                match_rate_drop_bps: setting("ALERT_MATCH_RATE_DROP_BPS", d.match_rate_drop_bps)?,
                open_exception_cents: setting(
                    "ALERT_OPEN_EXCEPTION_CENTS",
                    d.open_exception_cents,
                )?,
                outbox_age_secs: setting("ALERT_OUTBOX_AGE_SECS", d.outbox_age_secs)?,
            };
            let contract = ContractConfig::defaults();
            contract.validate()?;
            let st = recon::api::AppState {
                pool,
                runs: rs,
                ingest: ingest_settings()?,
                contract,
                tokens: recon::api::parse_tokens(&env("API_TOKENS").unwrap_or_default())?,
                idempotency_ttl_secs: ttl,
                thresholds,
            };
            let addr = env("API_ADDR").unwrap_or_else(|| "127.0.0.1:8080".into());
            let listener = tokio::net::TcpListener::bind(&addr)
                .await
                .map_err(|e| format!("{addr}: {e}"))?;
            println!("listening on {addr}");
            axum::serve(listener, recon::api::router(st))
                .with_graceful_shutdown(async {
                    let _ = tokio::signal::ctrl_c().await;
                })
                .await
                .map_err(|e| e.to_string())?;
            Ok(ExitCode::SUCCESS)
        }
        _ => Err(USAGE.into()),
    }
}

fn idempotency_ttl() -> Result<i64, String> {
    let ttl = setting("IDEMPOTENCY_TTL_SECS", 604_800)?;
    if !(86_400..=2_592_000).contains(&ttl) {
        return Err("IDEMPOTENCY_TTL_SECS must be 86400..=2592000".into());
    }
    Ok(ttl)
}

fn ingest_settings() -> Result<Settings, String> {
    let mut s = Settings::defaults(PathBuf::from(
        env("RAW_STORE_DIR").unwrap_or_else(|| "raw-store".into()),
    ));
    if let Some(v) = env("CHUNK_LINES") {
        s.chunk_lines = v
            .parse()
            .ok()
            .filter(|n| (1000..=100_000).contains(n))
            .ok_or("CHUNK_LINES must be 1000..=100000")?;
    }
    if let Some(v) = env("MAX_REJECTED_LINE_BPS") {
        s.max_rejected_line_bps = v
            .parse()
            .ok()
            .filter(|n| (0..=500).contains(n))
            .ok_or("MAX_REJECTED_LINE_BPS must be 0..=500")?;
    }
    Ok(s)
}

async fn ingest_cmd(pool: &sqlx::PgPool, args: &[String]) -> Result<ExitCode, String> {
    let path = args.get(1).ok_or(USAGE)?;
    let meta = FileMeta {
        provider: flag(args, "--provider")?,
        txn_date: date(&flag(args, "--date")?)?,
        file_kind: flag(args, "--kind")?,
        revision: flag(args, "--revision")?
            .parse()
            .map_err(|e| format!("--revision: {e}"))?,
    };
    let s = ingest_settings()?;
    let out = ingest::ingest(pool, path.as_ref(), &meta, &s)
        .await
        .map_err(|e| e.to_string())?;
    println!("{out:?}");
    Ok(if matches!(out, Outcome::Loaded { .. }) {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(2)
    })
}
