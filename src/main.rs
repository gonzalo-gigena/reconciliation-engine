//! `recon` commands (docs/PLAN.md §6):
//!
//! ```text
//! recon ingest <path> --provider P --date YYYY-MM-DD --kind settlement|deposit --revision N
//! recon simulate --date YYYY-MM-DD [--count N]   publish synthetic payments.events
//! recon consume                                  payments.events → Postgres / DLQ outbox
//! recon relay                                    outbox → Kafka
//! recon worker                                   queue eligible groups, run them
//! recon close --provider P --date YYYY-MM-DD     make a group final, emit recon.day-closed
//! recon redrive --reason R --since RFC3339       publish DLQ'd records again
//! ```
//!
//! Environment: `DATABASE_URL` (required); `KAFKA_BROKERS` (localhost:9092); `CONSUMER_GROUP`
//! (recon); `EVENT_PARTITIONS` (24); `RUN_GRACE_SECS` (3600); `RUN_LEASE_SECS` (30);
//! `ORPHAN_EVENT_TTL_SECS` (86400); ingest: `RAW_STORE_DIR` (./raw-store), `CHUNK_LINES`
//! (1000..=100000), `MAX_REJECTED_LINE_BPS` (0..=500). Re-running an ingest resumes it.

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use recon::contract::ContractConfig;
use recon::ingest::{self, FileMeta, Outcome, Settings};
use recon::kafka::Producer;
use recon::{kafka, outbox, runs, simulate};

const USAGE: &str =
    "usage: recon ingest|simulate|consume|relay|worker|close|redrive (see src/main.rs)";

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
        let p = Producer::new(&brokers).map_err(|e| e.to_string())?;
        let msgs = [simulate::valid(count, day), simulate::invalid(day)].concat();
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
            kafka::consume(&brokers, &group, &pool, &cfg, ttl)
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
        _ => Err(USAGE.into()),
    }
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
