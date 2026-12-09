//! `recon ingest <path> --provider P --date YYYY-MM-DD --kind settlement|deposit --revision N`
//!
//! Environment: `DATABASE_URL` (required), `RAW_STORE_DIR` (default `./raw-store`),
//! `CHUNK_LINES` (1000..=100000), `MAX_REJECTED_LINE_BPS` (0..=500). Re-running the same
//! command after a crash resumes the load.

use std::path::PathBuf;
use std::process::ExitCode;

use chrono::NaiveDate;
use recon::ingest::{self, FileMeta, Outcome, Settings};

const USAGE: &str =
    "usage: recon ingest <path> --provider P --date YYYY-MM-DD --kind K --revision N";

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(Outcome::Loaded { .. }) => ExitCode::SUCCESS,
        Ok(_) => ExitCode::from(2),
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<Outcome, String> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [cmd, path, rest @ ..] = args.as_slice() else {
        return Err(USAGE.into());
    };
    if cmd != "ingest" || rest.len() != 8 {
        return Err(USAGE.into());
    }
    let flag = |name: &str| {
        rest.chunks(2)
            .find(|kv| kv[0] == name)
            .map(|kv| kv[1].clone())
            .ok_or_else(|| format!("missing {name}\n{USAGE}"))
    };
    let meta = FileMeta {
        provider: flag("--provider")?,
        txn_date: NaiveDate::parse_from_str(&flag("--date")?, "%Y-%m-%d")
            .map_err(|e| format!("--date: {e}"))?,
        file_kind: flag("--kind")?,
        revision: flag("--revision")?
            .parse()
            .map_err(|e| format!("--revision: {e}"))?,
    };

    let env = |k: &str| std::env::var(k).ok();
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
    let url = env("DATABASE_URL").ok_or("DATABASE_URL is not set")?;
    let pool = sqlx::PgPool::connect(&url)
        .await
        .map_err(|e| e.to_string())?;

    let out = ingest::ingest(&pool, path.as_ref(), &meta, &s)
        .await
        .map_err(|e| e.to_string())?;
    println!("{out:?}");
    Ok(out)
}
