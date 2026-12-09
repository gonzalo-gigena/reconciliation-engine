//! Settlement file ingest (docs/PLAN.md §3.3): raw store, `source_files` registration
//! (sha256 dedupe, revisions), chunked load with a checkpoint, trailer check, rejected lines.
//!
//! Lines of a file are written while it is `loading` and stay in place if it ends `rejected`;
//! matching only reads lines whose file is `loaded` and that are not `superseded`.

use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::NaiveDate;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Postgres, Transaction};
use thiserror::Error;

use crate::card_processor;
use crate::contract::{ContractConfig, redact_pans};
use crate::money::{Cents, MoneyError, Total};

/// Default for the `MAX_SETTLEMENT_LINE_CENTS` setting (§7).
pub const DEFAULT_MAX_SETTLEMENT_LINE_CENTS: i64 = 100_000_000_000_000;
/// Placeholder until match rules are versioned (Phase 4).
const RULESET_VERSION: i32 = 1;

/// Ingest settings (§7). `Settings::defaults` gives the documented defaults.
#[derive(Debug, Clone)]
pub struct Settings {
    pub chunk_lines: usize,
    pub max_rejected_line_bps: i64,
    pub max_txn_cents: i64,
    pub max_settlement_line_cents: i64,
    pub allowed_currencies: Vec<String>,
    /// Raw store directory: every received file is copied here untouched, named by sha256.
    pub raw_dir: PathBuf,
}

impl Settings {
    pub fn defaults(raw_dir: PathBuf) -> Self {
        let c = ContractConfig::defaults();
        Self {
            chunk_lines: 10_000,
            max_rejected_line_bps: 10,
            max_txn_cents: c.max_txn_cents,
            max_settlement_line_cents: DEFAULT_MAX_SETTLEMENT_LINE_CENTS,
            allowed_currencies: c.allowed_currencies,
            raw_dir,
        }
    }
}

/// What the caller says the file is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMeta {
    pub provider: String,
    pub txn_date: NaiveDate,
    pub file_kind: String,
    pub revision: i32,
}

/// A parsed settlement line (§3.3), produced by an adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line {
    pub kind: &'static str,
    pub reference: Option<String>,
    pub txn_date: NaiveDate,
    pub value_date: NaiveDate,
    pub currency: String,
    pub gross: Cents,
    pub fee: Cents,
    pub net: Cents,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Loaded {
        file_id: i64,
        data_lines: i64,
        rejected_lines: i64,
        /// Older revisions this file superseded; a group re-run was queued if non-empty.
        superseded: Vec<i64>,
    },
    Rejected {
        file_id: i64,
        reason: &'static str,
        data_lines: i64,
        rejected_lines: i64,
    },
    /// Stopped on purpose after `stop_after_chunks`; ingesting the same file again resumes.
    Paused { file_id: i64, last_line_done: i32 },
}

#[derive(Debug, Error)]
pub enum IngestError {
    #[error("duplicate_file: same bytes as file {0}")]
    DuplicateFile(i64),
    #[error("revision_conflict: file {0} already holds this provider/date/kind/revision")]
    RevisionConflict(i64),
    #[error("unsupported provider {0}")]
    UnsupportedProvider(String),
    #[error("file {0} is being loaded by someone else")]
    ConcurrentLoad(i64),
    #[error("file has more lines than fit in i32")]
    TooManyLines,
    #[error(transparent)]
    Money(#[from] MoneyError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}

/// Store, register and load a file. Re-ingesting a file whose load was interrupted resumes it.
pub async fn ingest(
    pool: &PgPool,
    path: &Path,
    meta: &FileMeta,
    s: &Settings,
) -> Result<Outcome, IngestError> {
    let file_id = receive(pool, path, meta, s).await?;
    load(pool, file_id, s, None).await
}

// ------------------------------------------------------------------ raw store

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Copies `src` untouched into `dir/<sha256 hex>` and returns the hash and stored path.
/// ponytail: local disk only; production swaps this one function for a bucket write with
/// customer-managed encryption (CMEK) and object retention, since raw files can hold PANs.
pub fn store_raw(src: &Path, dir: &Path) -> io::Result<([u8; 32], PathBuf)> {
    fs::create_dir_all(dir)?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = dir.join(format!(".incoming-{}-{seq}", std::process::id()));
    let mut input = File::open(src)?;
    let mut out = File::create(&tmp)?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0_u8; 1 << 16];
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        out.write_all(&buf[..n])?;
    }
    out.sync_all()?;
    let sha: [u8; 32] = hasher.finalize().into();
    let dest = dir.join(hex(&sha));
    fs::rename(&tmp, &dest)?;
    Ok((sha, fs::canonicalize(dest)?))
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

// ------------------------------------------------------------------ registration

/// Raw-stores the file and creates its `source_files` row. Returns the file id to load:
/// a new row, or an existing one whose load did not finish (resume).
pub async fn receive(
    pool: &PgPool,
    path: &Path,
    meta: &FileMeta,
    s: &Settings,
) -> Result<i64, IngestError> {
    if meta.provider != card_processor::PROVIDER {
        return Err(IngestError::UnsupportedProvider(meta.provider.clone()));
    }
    let (sha, stored) = store_raw(path, &s.raw_dir)?;
    if let Some(id) = existing_by_sha(pool, &sha, meta).await? {
        return Ok(id);
    }
    let uri = format!("file://{}", stored.display());
    let inserted = sqlx::query_scalar::<_, i64>(
        "INSERT INTO source_files (provider, txn_date, file_kind, revision, sha256, storage_uri)
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING id",
    )
    .bind(&meta.provider)
    .bind(meta.txn_date)
    .bind(&meta.file_kind)
    .bind(meta.revision)
    .bind(&sha[..])
    .bind(&uri)
    .fetch_one(pool)
    .await;
    match inserted {
        Ok(id) => Ok(id),
        Err(sqlx::Error::Database(e)) if e.constraint() == Some("source_files_sha256_key") => {
            // Lost a race with the same bytes.
            existing_by_sha(pool, &sha, meta)
                .await?
                .ok_or(IngestError::Db(sqlx::Error::Database(e)))
        }
        Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
            let id = sqlx::query_scalar(
                "SELECT id FROM source_files
                 WHERE provider = $1 AND txn_date = $2 AND file_kind = $3 AND revision = $4",
            )
            .bind(&meta.provider)
            .bind(meta.txn_date)
            .bind(&meta.file_kind)
            .bind(meta.revision)
            .fetch_one(pool)
            .await?;
            Err(IngestError::RevisionConflict(id))
        }
        Err(e) => Err(e.into()),
    }
}

/// `Ok(Some(id))` to resume an unfinished load of the same file; `DuplicateFile` otherwise.
async fn existing_by_sha(
    pool: &PgPool,
    sha: &[u8; 32],
    meta: &FileMeta,
) -> Result<Option<i64>, IngestError> {
    let row: Option<(i64, String, String, NaiveDate, String, i32)> = sqlx::query_as(
        "SELECT id, status, provider, txn_date, file_kind, revision
         FROM source_files WHERE sha256 = $1",
    )
    .bind(&sha[..])
    .fetch_optional(pool)
    .await?;
    let Some((id, status, provider, txn_date, file_kind, revision)) = row else {
        return Ok(None);
    };
    let same_meta = FileMeta {
        provider,
        txn_date,
        file_kind,
        revision,
    } == *meta;
    if same_meta && (status == "received" || status == "loading") {
        Ok(Some(id))
    } else {
        Err(IngestError::DuplicateFile(id))
    }
}

// ------------------------------------------------------------------ load

#[derive(Default)]
struct Chunk {
    lines: Vec<(i32, Line)>,
    rejected: Vec<(i32, &'static str, String)>,
}

impl Chunk {
    fn len(&self) -> usize {
        self.lines.len() + self.rejected.len()
    }
}

/// Loads file `file_id` from the raw store, `chunk_lines` lines per transaction, starting
/// after `last_line_done`. `stop_after_chunks` stops early (crash simulation in tests).
pub async fn load(
    pool: &PgPool,
    file_id: i64,
    s: &Settings,
    stop_after_chunks: Option<usize>,
) -> Result<Outcome, IngestError> {
    let (provider, uri, last_done): (String, String, i32) = sqlx::query_as(
        "UPDATE source_files SET status = 'loading'
         WHERE id = $1 AND status IN ('received', 'loading')
         RETURNING provider, storage_uri, last_line_done",
    )
    .bind(file_id)
    .fetch_optional(pool)
    .await?
    .ok_or(IngestError::DuplicateFile(file_id))?;
    if provider != card_processor::PROVIDER {
        return Err(IngestError::UnsupportedProvider(provider));
    }
    let path = uri.strip_prefix("file://").unwrap_or(&uri);
    // ponytail: blocking reads on the async runtime; fine for the single-file CLI, move to
    // spawn_blocking + a channel when ingest runs inside a server.
    let mut reader = BufReader::new(File::open(path)?);

    let mut buf = Vec::new();
    let mut line_no: i32 = 0;
    let mut checkpoint = last_done;
    let mut chunks_done = 0;
    let mut chunk = Chunk::default();
    let mut data_lines: i64 = 0;
    let mut rejected_lines: i64 = 0;
    let mut net_total = Total::default();
    let mut trailer = None;

    // ponytail: no line-length cap; add one if a provider ever sends a file without newlines.
    while next_line(&mut reader, &mut buf)? {
        line_no = line_no.checked_add(1).ok_or(IngestError::TooManyLines)?;
        let text = std::str::from_utf8(&buf);
        let raw = text.unwrap_or("");
        if line_no == 1 {
            if raw != card_processor::HEADER {
                return reject(pool, file_id, "bad_header", 0, 0).await;
            }
            continue;
        }
        if trailer.is_some() {
            return reject(
                pool,
                file_id,
                "data_after_trailer",
                data_lines,
                rejected_lines,
            )
            .await;
        }
        if text.is_ok() && card_processor::is_trailer(raw) {
            match card_processor::parse_trailer(raw) {
                Some(t) => trailer = Some(t),
                None => {
                    return reject(
                        pool,
                        file_id,
                        "trailer_malformed",
                        data_lines,
                        rejected_lines,
                    )
                    .await;
                }
            }
            continue;
        }

        data_lines += 1;
        let parsed = match text {
            Ok(raw) => card_processor::parse_line(raw, s),
            Err(_) => Err("not_utf8"),
        };
        match parsed {
            Ok(line) => {
                net_total = net_total.checked_add(line.net)?;
                if line_no > last_done {
                    chunk.lines.push((line_no, line));
                }
            }
            Err(reason) => {
                rejected_lines += 1;
                if line_no > last_done {
                    let lossy = String::from_utf8_lossy(&buf);
                    let redacted = redact_pans(&lossy).replace('\0', "\u{fffd}");
                    chunk.rejected.push((line_no, reason, redacted));
                }
            }
        }
        if chunk.len() >= s.chunk_lines.max(1) {
            flush(
                pool,
                file_id,
                &provider,
                std::mem::take(&mut chunk),
                checkpoint,
                line_no,
            )
            .await?;
            checkpoint = line_no;
            chunks_done += 1;
            if stop_after_chunks == Some(chunks_done) {
                return Ok(Outcome::Paused {
                    file_id,
                    last_line_done: checkpoint,
                });
            }
        }
    }
    if chunk.len() > 0 {
        flush(pool, file_id, &provider, chunk, checkpoint, line_no).await?;
    }

    let reason = match trailer {
        _ if line_no == 0 => Some("bad_header"),
        None => Some("trailer_missing"),
        Some(t) if t.line_count != data_lines => Some("trailer_count_mismatch"),
        Some(t) if i128::from(t.net_total.get()) != net_total.get() => {
            Some("trailer_amount_mismatch")
        }
        _ if rejected_lines * 10_000 > s.max_rejected_line_bps * data_lines => {
            Some("too_many_rejected_lines")
        }
        _ => None,
    };
    if let Some(reason) = reason {
        return reject(pool, file_id, reason, data_lines, rejected_lines).await;
    }
    let superseded = finish(pool, file_id).await?;
    Ok(Outcome::Loaded {
        file_id,
        data_lines,
        rejected_lines,
        superseded,
    })
}

/// Reads one line without its `\n` / `\r\n`. `false` at end of file.
fn next_line(r: &mut impl BufRead, buf: &mut Vec<u8>) -> io::Result<bool> {
    buf.clear();
    if r.read_until(b'\n', buf)? == 0 {
        return Ok(false);
    }
    if buf.last() == Some(&b'\n') {
        buf.pop();
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
    }
    Ok(true)
}

/// One transaction: the chunk's lines, its rejected lines and the checkpoint move together.
/// The checkpoint update is fenced on its previous value, so two loaders cannot interleave.
async fn flush(
    pool: &PgPool,
    file_id: i64,
    provider: &str,
    chunk: Chunk,
    from: i32,
    to: i32,
) -> Result<(), IngestError> {
    let mut tx = pool.begin().await?;
    if !chunk.lines.is_empty() {
        let ls = &chunk.lines;
        sqlx::query(
            "INSERT INTO settlement_lines (file_id, line_no, provider, kind, reference, txn_date,
                                           value_date, currency, gross_cents, fee_cents, net_cents)
             SELECT $1, u.line_no, $2, u.kind, u.reference, u.txn_date, u.value_date, u.currency,
                    u.gross, u.fee, u.net
             FROM UNNEST($3::int4[], $4::text[], $5::text[], $6::date[], $7::date[], $8::text[],
                         $9::int8[], $10::int8[], $11::int8[])
                  AS u(line_no, kind, reference, txn_date, value_date, currency, gross, fee, net)
             ON CONFLICT DO NOTHING",
        )
        .bind(file_id)
        .bind(provider)
        .bind(ls.iter().map(|l| l.0).collect::<Vec<_>>())
        .bind(ls.iter().map(|l| l.1.kind).collect::<Vec<_>>())
        .bind(ls.iter().map(|l| l.1.reference.clone()).collect::<Vec<_>>())
        .bind(ls.iter().map(|l| l.1.txn_date).collect::<Vec<_>>())
        .bind(ls.iter().map(|l| l.1.value_date).collect::<Vec<_>>())
        .bind(ls.iter().map(|l| l.1.currency.clone()).collect::<Vec<_>>())
        .bind(ls.iter().map(|l| l.1.gross.get()).collect::<Vec<_>>())
        .bind(ls.iter().map(|l| l.1.fee.get()).collect::<Vec<_>>())
        .bind(ls.iter().map(|l| l.1.net.get()).collect::<Vec<_>>())
        .execute(&mut *tx)
        .await?;
    }
    if !chunk.rejected.is_empty() {
        let rs = &chunk.rejected;
        sqlx::query(
            "INSERT INTO rejected_lines (file_id, line_no, reason_code, raw_redacted)
             SELECT $1, * FROM UNNEST($2::int4[], $3::text[], $4::text[])
             ON CONFLICT DO NOTHING",
        )
        .bind(file_id)
        .bind(rs.iter().map(|r| r.0).collect::<Vec<_>>())
        .bind(rs.iter().map(|r| r.1).collect::<Vec<_>>())
        .bind(rs.iter().map(|r| r.2.clone()).collect::<Vec<_>>())
        .execute(&mut *tx)
        .await?;
    }
    let moved = sqlx::query(
        "UPDATE source_files SET last_line_done = $3
         WHERE id = $1 AND last_line_done = $2 AND status = 'loading'",
    )
    .bind(file_id)
    .bind(from)
    .bind(to)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if moved != 1 {
        return Err(IngestError::ConcurrentLoad(file_id));
    }
    tx.commit().await?;
    Ok(())
}

async fn reject(
    pool: &PgPool,
    file_id: i64,
    reason: &'static str,
    data_lines: i64,
    rejected_lines: i64,
) -> Result<Outcome, IngestError> {
    sqlx::query(
        "UPDATE source_files SET status = 'rejected', reject_reason = $2
         WHERE id = $1 AND status = 'loading'",
    )
    .bind(file_id)
    .bind(reason)
    .execute(pool)
    .await?;
    Ok(Outcome::Rejected {
        file_id,
        reason,
        data_lines,
        rejected_lines,
    })
}

/// Accepts the file in one transaction: rejected lines become `unparseable_line` exceptions,
/// the file becomes `loaded`, and the highest loaded revision of its group supersedes the
/// others (their lines are flagged, never deleted) and queues a group re-run.
async fn finish(pool: &PgPool, file_id: i64) -> Result<Vec<i64>, IngestError> {
    let mut tx = pool.begin().await?;
    let (provider, txn_date, file_kind): (String, NaiveDate, String) =
        sqlx::query_as("SELECT provider, txn_date, file_kind FROM source_files WHERE id = $1")
            .bind(file_id)
            .fetch_one(&mut *tx)
            .await?;
    // Serialize finishes within one group so two revisions cannot both stay `loaded`.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(format!("ingest:{provider}:{txn_date}:{file_kind}"))
        .execute(&mut *tx)
        .await?;
    let moved = sqlx::query(
        "UPDATE source_files SET status = 'loaded' WHERE id = $1 AND status = 'loading'",
    )
    .bind(file_id)
    .execute(&mut *tx)
    .await?
    .rows_affected();
    if moved != 1 {
        return Err(IngestError::ConcurrentLoad(file_id));
    }
    sqlx::query(
        "WITH e AS (
             INSERT INTO exceptions (category, provider, business_date, difference_cents,
                                     file_id, file_line_no)
             SELECT 'unparseable_line', $2, $3, 0, file_id, line_no
             FROM rejected_lines WHERE file_id = $1
             RETURNING exception_id)
         INSERT INTO exception_events (exception_id, status, actor)
         SELECT exception_id, 'open', 'ingest' FROM e",
    )
    .bind(file_id)
    .bind(&provider)
    .bind(txn_date)
    .execute(&mut *tx)
    .await?;

    let loaded: Vec<i64> = sqlx::query_scalar(
        "SELECT id FROM source_files
         WHERE provider = $1 AND txn_date = $2 AND file_kind = $3 AND status = 'loaded'
         ORDER BY revision DESC",
    )
    .bind(&provider)
    .bind(txn_date)
    .bind(&file_kind)
    .fetch_all(&mut *tx)
    .await?;
    let (winner, losers) = loaded
        .split_first()
        .map_or((file_id, &[][..]), |(w, l)| (*w, l));
    if !losers.is_empty() {
        supersede(&mut tx, winner, losers, &provider, txn_date).await?;
    }
    tx.commit().await?;
    Ok(losers.to_vec())
}

async fn supersede(
    tx: &mut Transaction<'_, Postgres>,
    winner: i64,
    losers: &[i64],
    provider: &str,
    txn_date: NaiveDate,
) -> Result<(), IngestError> {
    sqlx::query(
        "UPDATE source_files SET status = 'superseded', superseded_by = $1 WHERE id = ANY($2)",
    )
    .bind(winner)
    .bind(losers)
    .execute(&mut **tx)
    .await?;
    sqlx::query("UPDATE settlement_lines SET superseded = true WHERE file_id = ANY($1)")
        .bind(losers)
        .execute(&mut **tx)
        .await?;
    sqlx::query(
        "WITH c AS (
             UPDATE exceptions SET status = 'cancelled'
             WHERE file_id = ANY($1) AND status = 'open'
             RETURNING exception_id)
         INSERT INTO exception_events (exception_id, status, actor, note)
         SELECT exception_id, 'cancelled', 'ingest', 'file superseded' FROM c",
    )
    .bind(losers)
    .execute(&mut **tx)
    .await?;

    // Fingerprint of the group's inputs as ingest sees them: its loaded files.
    // Phase 4 adds transaction count/sum (§5.2).
    let shas: Vec<Vec<u8>> = sqlx::query_scalar(
        "SELECT sha256 FROM source_files
         WHERE provider = $1 AND txn_date = $2 AND status = 'loaded' ORDER BY file_kind",
    )
    .bind(provider)
    .bind(txn_date)
    .fetch_all(&mut **tx)
    .await?;
    let fingerprint: [u8; 32] = Sha256::digest(shas.concat()).into();
    sqlx::query(
        "INSERT INTO runs (provider, business_date, ruleset_version, input_fingerprint)
         VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING",
    )
    .bind(provider)
    .bind(txn_date)
    .bind(RULESET_VERSION)
    .bind(&fingerprint[..])
    .execute(&mut **tx)
    .await?;
    Ok(())
}
