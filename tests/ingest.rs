//! Phase 3 ingest against a real Postgres (docs/PLAN.md §6 "Proves").
//! Needs `DATABASE_URL` (the local compose Postgres); each test creates and drops its own
//! database. Without `DATABASE_URL` the tests print SKIP and pass.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};

use chrono::NaiveDate;
use recon::ingest::{self, FileMeta, IngestError, Outcome, Settings};
use sqlx::postgres::PgConnectOptions;
use sqlx::{Executor, PgPool};

static SEQ: AtomicU32 = AtomicU32::new(0);

struct TestDb {
    pool: PgPool,
    admin: PgPool,
    name: String,
    dir: PathBuf,
}

impl TestDb {
    async fn new() -> Option<Self> {
        let Ok(url) = std::env::var("DATABASE_URL") else {
            eprintln!(
                "SKIP: DATABASE_URL is unset; run `docker compose up -d postgres` and set it"
            );
            return None;
        };
        let name = format!(
            "recon_test_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        );
        let admin = PgPool::connect(&url).await.unwrap();
        admin
            .execute(format!("DROP DATABASE IF EXISTS {name}").as_str())
            .await
            .unwrap();
        admin
            .execute(format!("CREATE DATABASE {name}").as_str())
            .await
            .unwrap();
        let opts: PgConnectOptions = url.parse().unwrap();
        let pool = PgPool::connect_with(opts.database(&name)).await.unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        let dir = std::env::temp_dir().join(&name);
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Some(Self {
            pool,
            admin,
            name,
            dir,
        })
    }

    fn settings(&self) -> Settings {
        let mut s = Settings::defaults(self.dir.join("raw"));
        s.chunk_lines = 4;
        s
    }

    fn write(&self, file: &str, body: &str) -> PathBuf {
        let p = self.dir.join(file);
        std::fs::write(&p, body).unwrap();
        p
    }

    async fn drop(self) {
        self.pool.close().await;
        self.admin
            .execute(format!("DROP DATABASE {} WITH (FORCE)", self.name).as_str())
            .await
            .unwrap();
        let _ = std::fs::remove_dir_all(&self.dir);
    }

    async fn count(&self, sql: &str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(&self.pool).await.unwrap()
    }

    async fn file_status(&self, id: i64) -> (String, Option<String>, i32) {
        sqlx::query_as(
            "SELECT status, reject_reason, last_line_done FROM source_files WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }
}

fn date() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 12, 8).unwrap()
}

fn meta(revision: i32) -> FileMeta {
    FileMeta {
        provider: "CARD_PROCESSOR".into(),
        txn_date: date(),
        file_kind: "settlement".into(),
        revision,
    }
}

/// `n` valid lines of $1.00 + i cents, fee 0.10. Returns the lines and their net total text.
fn lines(n: u32) -> (Vec<String>, String) {
    let mut net_cents: i64 = 0;
    let ls = (1..=n)
        .map(|i| {
            let gross = 100 + i64::from(i);
            net_cents += gross - 10;
            format!(
                "txn,REF-{i},2026-12-08T12:00:00Z,2026-12-10,USD,{}.{:02},0.10,{}.{:02}",
                gross / 100,
                gross % 100,
                (gross - 10) / 100,
                (gross - 10) % 100
            )
        })
        .collect();
    (ls, format!("{}.{:02}", net_cents / 100, net_cents % 100))
}

fn file(data: &[String], trailer_count: usize, trailer_net: &str) -> String {
    let mut out = String::from("kind,reference,txn_time,value_date,currency,gross,fee,net\n");
    for l in data {
        out.push_str(l);
        out.push('\n');
    }
    out.push_str(&format!("TRAILER,{trailer_count},{trailer_net}\n"));
    out
}

fn loaded_id(o: &Outcome) -> i64 {
    match o {
        Outcome::Loaded { file_id, .. } => *file_id,
        other => panic!("expected Loaded, got {other:?}"),
    }
}

async fn ingest(db: &TestDb, p: &Path, m: &FileMeta, s: &Settings) -> Result<Outcome, IngestError> {
    ingest::ingest(&db.pool, p, m, s).await
}

#[tokio::test]
async fn loads_a_file_in_chunks_and_stores_it_raw() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (ls, total) = lines(10);
    let body = file(&ls, 10, &total);
    let p = db.write("f.csv", &body);
    let out = ingest(&db, &p, &meta(1), &db.settings()).await.unwrap();
    let id = loaded_id(&out);
    assert_eq!(db.file_status(id).await, ("loaded".into(), None, 12));
    assert_eq!(db.count("SELECT count(*) FROM settlement_lines").await, 10);
    let net: i64 = db
        .count("SELECT sum(net_cents)::int8 FROM settlement_lines")
        .await;
    assert_eq!(net, 10 * 90 + 55);
    let uri: String = sqlx::query_scalar("SELECT storage_uri FROM source_files")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let stored = std::fs::read_to_string(uri.strip_prefix("file://").unwrap()).unwrap();
    assert_eq!(stored, body, "raw store keeps the bytes untouched");
    db.drop().await;
}

#[tokio::test]
async fn duplicate_file_is_refused() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (ls, total) = lines(3);
    let p = db.write("f.csv", &file(&ls, 3, &total));
    let id = loaded_id(&ingest(&db, &p, &meta(1), &db.settings()).await.unwrap());
    // Same bytes, even under another name or revision, are a duplicate.
    let copy = db.write("copy.csv", &file(&ls, 3, &total));
    for m in [meta(1), meta(2)] {
        let err = ingest(&db, &copy, &m, &db.settings()).await.unwrap_err();
        assert!(
            matches!(err, IngestError::DuplicateFile(d) if d == id),
            "{err:?}"
        );
    }
    assert_eq!(db.count("SELECT count(*) FROM source_files").await, 1);
    assert_eq!(db.count("SELECT count(*) FROM settlement_lines").await, 3);
    db.drop().await;
}

#[tokio::test]
async fn truncated_file_is_rejected() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let s = db.settings();
    let (ls, total) = lines(10);
    let full = file(&ls, 10, &total);

    // Cut mid-file: no trailer at all.
    let cut = &full[..full.len() / 2];
    let out = ingest(&db, &db.write("a.csv", cut), &meta(1), &s)
        .await
        .unwrap();
    assert!(
        matches!(
            out,
            Outcome::Rejected {
                reason: "trailer_missing",
                ..
            }
        ),
        "{out:?}"
    );

    // Lines dropped but the trailer kept: count mismatch.
    let out = ingest(
        &db,
        &db.write("b.csv", &file(&ls[..9], 10, &total)),
        &meta(2),
        &s,
    )
    .await
    .unwrap();
    assert!(
        matches!(
            out,
            Outcome::Rejected {
                reason: "trailer_count_mismatch",
                data_lines: 9,
                ..
            }
        ),
        "{out:?}"
    );

    // Count right, amount wrong.
    let out = ingest(
        &db,
        &db.write("c.csv", &file(&ls, 10, "1.00")),
        &meta(3),
        &s,
    )
    .await
    .unwrap();
    assert!(
        matches!(
            out,
            Outcome::Rejected {
                reason: "trailer_amount_mismatch",
                ..
            }
        ),
        "{out:?}"
    );

    let rejected = db
        .count("SELECT count(*) FROM source_files WHERE status = 'rejected' AND reject_reason IS NOT NULL")
        .await;
    assert_eq!(rejected, 3);
    db.drop().await;
}

const SNAPSHOT: &str = "
    SELECT string_agg(row_text, E'\\n' ORDER BY row_text) FROM (
        SELECT concat_ws('|', line_no, kind, reference, txn_date, value_date, currency,
                         gross_cents, fee_cents, net_cents, superseded) AS row_text
        FROM settlement_lines
        UNION ALL SELECT concat_ws('|', 'rej', line_no, reason_code, raw_redacted) FROM rejected_lines
        UNION ALL SELECT concat_ws('|', 'exc', category, file_line_no, status) FROM exceptions
        UNION ALL SELECT concat_ws('|', 'file', status, last_line_done) FROM source_files
    ) t";

#[tokio::test]
async fn kill_and_resume_gives_the_same_rows_as_a_clean_run() {
    let Some(clean) = TestDb::new().await else {
        return;
    };
    let Some(crashy) = TestDb::new().await else {
        return;
    };
    let (mut ls, _) = lines(25);
    ls[12] = "txn,BAD,2026-12-08T12:00:00Z,2026-12-10,USD,1.00,0.10,0.95".into(); // rejected
    let mut net: i64 = 0;
    for i in (1..=25).filter(|i| *i != 13) {
        net += 100 + i - 10;
    }
    let body = file(&ls, 25, &format!("{}.{:02}", net / 100, net % 100));
    let mut s = clean.settings();
    s.max_rejected_line_bps = 500; // 1 of 25 lines (4%) is acceptable here

    let p = clean.write("f.csv", &body);
    loaded_id(&ingest(&clean, &p, &meta(1), &s).await.unwrap());

    // Crash after 2 chunks of 4 lines: lines 2..=9 are in, the rest is not.
    let mut s2 = crashy.settings();
    s2.max_rejected_line_bps = 500;
    let p = crashy.write("f.csv", &body);
    let id = ingest::receive(&crashy.pool, &p, &meta(1), &s2)
        .await
        .unwrap();
    let out = ingest::load(&crashy.pool, id, &s2, Some(2)).await.unwrap();
    assert_eq!(
        out,
        Outcome::Paused {
            file_id: id,
            last_line_done: 9
        }
    );
    assert_eq!(
        crashy.count("SELECT count(*) FROM settlement_lines").await,
        8
    );
    assert_eq!(crashy.file_status(id).await, ("loading".into(), None, 9));

    // Second crash with a different chunk size, then the same command resumes and finishes.
    s2.chunk_lines = 3;
    let out = ingest::load(&crashy.pool, id, &s2, Some(1)).await.unwrap();
    assert_eq!(
        out,
        Outcome::Paused {
            file_id: id,
            last_line_done: 12
        }
    );
    let out = ingest(&crashy, &p, &meta(1), &s2).await.unwrap();
    assert_eq!(loaded_id(&out), id);

    let a: String = sqlx::query_scalar(SNAPSHOT)
        .fetch_one(&clean.pool)
        .await
        .unwrap();
    let b: String = sqlx::query_scalar(SNAPSHOT)
        .fetch_one(&crashy.pool)
        .await
        .unwrap();
    assert_eq!(a, b);
    assert!(a.contains("rej|14|net_mismatch|"), "{a}");
    assert!(a.contains("exc|unparseable_line|14|open"), "{a}");
    clean.drop().await;
    crashy.drop().await;
}

#[tokio::test]
async fn corrected_revision_supersedes_and_queues_a_rerun() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let mut s = db.settings();
    s.max_rejected_line_bps = 500;
    let (mut ls, _) = lines(30);
    let good_net: i64 = (1..=30).map(|i| 100 + i - 10).sum::<i64>() - (100 + 5 - 10);
    ls[4] = "txn,REF-5,2026-12-08T12:00:00Z,2026-12-10,USD,1.05,0.10,0.90".into(); // bad net
    let t = |c: i64| format!("{}.{:02}", c / 100, c % 100);
    let v1 = file(&ls, 30, &t(good_net));
    let id1 = loaded_id(
        &ingest(&db, &db.write("v1.csv", &v1), &meta(1), &s)
            .await
            .unwrap(),
    );
    assert_eq!(
        db.count("SELECT count(*) FROM exceptions WHERE status = 'open'")
            .await,
        1
    );
    assert_eq!(db.count("SELECT count(*) FROM runs").await, 0);

    // The provider fixes line 5 and sends revision 2.
    ls[4] = "txn,REF-5,2026-12-08T12:00:00Z,2026-12-10,USD,1.05,0.10,0.95".into();
    let v2 = file(&ls, 30, &t(good_net + 95));
    let out = ingest(&db, &db.write("v2.csv", &v2), &meta(2), &s)
        .await
        .unwrap();
    let Outcome::Loaded {
        file_id: id2,
        superseded,
        ..
    } = out
    else {
        panic!("{out:?}")
    };
    assert_eq!(superseded, vec![id1]);

    let (status, by): (String, Option<i64>) =
        sqlx::query_as("SELECT status, superseded_by FROM source_files WHERE id = $1")
            .bind(id1)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!((status.as_str(), by), ("superseded", Some(id2)));
    // Old lines are flagged, never deleted.
    let q = |f: i64, sup: bool| {
        format!("SELECT count(*) FROM settlement_lines WHERE file_id = {f} AND superseded = {sup}")
    };
    assert_eq!(db.count(&q(id1, true)).await, 29);
    assert_eq!(db.count(&q(id1, false)).await, 0);
    assert_eq!(db.count(&q(id2, false)).await, 30);
    // The old file's unparseable_line exception is cancelled, with history.
    assert_eq!(
        db.count("SELECT count(*) FROM exceptions WHERE status = 'cancelled'")
            .await,
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM exceptions WHERE status = 'open'")
            .await,
        0
    );
    assert_eq!(
        db.count("SELECT count(*) FROM exception_events WHERE status = 'cancelled'")
            .await,
        1
    );
    // A re-run of the group is queued.
    let (provider, d, status): (String, NaiveDate, String) =
        sqlx::query_as("SELECT provider, business_date, status FROM runs")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        (provider.as_str(), d, status.as_str()),
        ("CARD_PROCESSOR", date(), "queued")
    );

    // Different bytes under an existing revision: conflict.
    let v2b = file(&ls[..29], 29, &t(good_net + 95 - 120));
    let err = ingest(&db, &db.write("v2b.csv", &v2b), &meta(2), &s)
        .await
        .unwrap_err();
    assert!(
        matches!(err, IngestError::RevisionConflict(i) if i == id2),
        "{err:?}"
    );
    db.drop().await;
}

#[tokio::test]
async fn net_not_gross_minus_fee_is_rejected_and_rejected_lines_have_a_threshold() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let (mut ls, _) = lines(3);
    ls[1] = "txn,REF-2,2026-12-08T12:00:00Z,2026-12-10,USD,1.02,0.10,1.02".into();
    let net = 91 + 93;
    let body = file(&ls, 3, &format!("{}.{:02}", net / 100, net % 100));

    // Default threshold (0.1 %): 1 of 3 lines rejects the file.
    let out = ingest(&db, &db.write("f.csv", &body), &meta(1), &db.settings())
        .await
        .unwrap();
    assert!(
        matches!(
            out,
            Outcome::Rejected {
                reason: "too_many_rejected_lines",
                rejected_lines: 1,
                ..
            }
        ),
        "{out:?}"
    );
    let reason: String =
        sqlx::query_scalar("SELECT reason_code FROM rejected_lines WHERE line_no = 3")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(reason, "net_mismatch");
    assert_eq!(
        db.count("SELECT count(*) FROM exceptions").await,
        0,
        "no exceptions for a rejected file"
    );
    db.drop().await;
}

#[tokio::test]
async fn pan_in_a_line_is_redacted_in_rejected_lines() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let mut s = db.settings();
    s.max_rejected_line_bps = 5000;
    let (mut ls, _) = lines(2);
    ls[0] = "txn,4111111111111111,2026-12-08T12:00:00Z,2026-12-10,USD,1.01,0.10,0.91".into();
    let body = file(&ls, 2, "0.92");
    let out = ingest(&db, &db.write("f.csv", &body), &meta(1), &s)
        .await
        .unwrap();
    loaded_id(&out);
    let (reason, raw): (String, String) =
        sqlx::query_as("SELECT reason_code, raw_redacted FROM rejected_lines")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(reason, "pan_detected");
    assert!(!raw.contains("4111111111111111"), "{raw}");
    assert!(
        raw.starts_with("txn,sha256:") && raw.contains("last4:1111,2026-12-08"),
        "{raw}"
    );
    assert_eq!(
        db.count("SELECT count(*) FROM exceptions WHERE category = 'unparseable_line'")
            .await,
        1
    );
    db.drop().await;
}
