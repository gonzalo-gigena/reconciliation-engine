//! Phase 4 against a real Postgres (docs/PLAN.md §6 "Proves"), without a broker: Kafka
//! redelivery, a crash before the offset commit and a failed publish are all "call the same
//! function again", which is exactly what the Kafka layer does.
//! Needs `DATABASE_URL`; without it the tests print SKIP and pass.

use std::cell::RefCell;
use std::sync::atomic::{AtomicU32, Ordering};

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use recon::consumer::{self, Handled, Msg};
use recon::contract::ContractConfig;
use recon::ingest::{self, FileMeta};
use recon::outbox::{self, Publisher};
use recon::runs::{self, CloseError, Finished};
use recon::simulate;
use serde_json::json;
use sqlx::postgres::PgConnectOptions;
use sqlx::{Executor, PgPool};
use uuid::Uuid;

static SEQ: AtomicU32 = AtomicU32::new(0);

struct Db {
    pool: PgPool,
    admin: PgPool,
    name: String,
    cfg: ContractConfig,
}

impl Db {
    async fn new() -> Option<Self> {
        let Ok(url) = std::env::var("DATABASE_URL") else {
            eprintln!(
                "SKIP: DATABASE_URL is unset; run `docker compose up -d postgres` and set it"
            );
            return None;
        };
        let name = format!(
            "recon_ev_{}_{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        );
        let admin = PgPool::connect(&url).await.unwrap();
        admin
            .execute(format!("CREATE DATABASE {name}").as_str())
            .await
            .unwrap();
        let opts: PgConnectOptions = url.parse().unwrap();
        let pool = PgPool::connect_with(opts.database(&name)).await.unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        Some(Self {
            pool,
            admin,
            name,
            cfg: ContractConfig::defaults(),
        })
    }

    async fn drop(self) {
        self.pool.close().await;
        let sql = format!("DROP DATABASE {} WITH (FORCE)", self.name);
        self.admin.execute(sql.as_str()).await.unwrap();
    }

    async fn count(&self, sql: &str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(&self.pool).await.unwrap()
    }

    /// Delivers one record on partition 0 at `offset`.
    async fn send(&self, r: &Rec, offset: i64) -> Handled {
        self.send_with(r, offset, &self.cfg, false).await
    }

    async fn send_with(
        &self,
        r: &Rec,
        offset: i64,
        cfg: &ContractConfig,
        redrive: bool,
    ) -> Handled {
        let m = Msg {
            partition: 0,
            offset,
            key: Some(&r.key),
            payload: r.payload.as_bytes(),
            timestamp: r.at,
            redrive,
        };
        consumer::handle(&self.pool, cfg, &m).await.unwrap()
    }

    /// Delivers `recs` on partition 0, offsets 0.., as one batch.
    async fn batch(&self, pool: &PgPool, recs: &[&Rec]) -> Result<Vec<Handled>, sqlx::Error> {
        let msgs: Vec<Msg<'_>> = recs
            .iter()
            .zip(0..)
            .map(|(r, offset)| Msg {
                partition: 0,
                offset,
                key: Some(&r.key),
                payload: r.payload.as_bytes(),
                timestamp: r.at,
                redrive: false,
            })
            .collect();
        consumer::handle_batch(pool, &self.cfg, &msgs, true).await
    }

    /// Everything the consumer decides, minus ids it generates itself.
    async fn fingerprint(&self) -> Vec<String> {
        let mut out = Vec::new();
        for sql in [
            "SELECT payment_id || ':' || event_type || ':' || amount_cents FROM transactions",
            "SELECT event_id || ':' || outcome FROM processed_events",
            "SELECT event_id::text FROM pending_events",
            "SELECT (payload->>'reason_code') || '@' || (payload->>'source_offset') FROM outbox",
            "SELECT category || ':' || payment_id || ':' || difference_cents FROM exceptions",
            "SELECT committed_offset || ':' || max_occurred_at FROM consumer_watermarks",
        ] {
            let mut rows: Vec<String> =
                sqlx::query_scalar(sql).fetch_all(&self.pool).await.unwrap();
            rows.sort();
            out.push(rows.join(","));
        }
        out
    }
}

struct Rec {
    key: String,
    payload: String,
    at: DateTime<Utc>,
}

fn day() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 12, 8).unwrap()
}

fn noon() -> DateTime<Utc> {
    day().and_hms_opt(12, 0, 0).unwrap().and_utc()
}

fn event(
    event_type: &str,
    id: &str,
    root: Option<&str>,
    amount: i64,
    provider: &str,
    at: DateTime<Utc>,
) -> Rec {
    let mut data = json!({
        "payment_id": id, "amount_cents": amount, "currency": "USD", "provider": provider,
        "reference": format!("REF-{}", root.unwrap_or(id)), "merchant_id": "m_1",
        "occurred_at": at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    });
    if let Some(r) = root {
        data["root_payment_id"] = json!(r);
    }
    let payload = json!({
        "event_id": Uuid::now_v7().to_string(), "event_type": event_type, "schema_version": 1,
        "produced_at": at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        "producer": "payments", "data": data,
    });
    Rec {
        key: root.unwrap_or(id).into(),
        payload: payload.to_string(),
        at,
    }
}

fn capture(id: &str, amount: i64) -> Rec {
    event(
        "payment.captured",
        id,
        None,
        amount,
        "CARD_PROCESSOR",
        noon(),
    )
}

fn refund(id: &str, root: &str, amount: i64) -> Rec {
    event(
        "payment.refunded",
        id,
        Some(root),
        amount,
        "CARD_PROCESSOR",
        noon() + TimeDelta::minutes(5),
    )
}

#[tokio::test]
async fn duplicate_delivery_and_crash_before_offset_commit() {
    let Some(db) = Db::new().await else { return };
    let c = capture("p1", 1000);
    assert_eq!(db.send(&c, 0).await, Handled::Stored);
    // Crash between DB commit and offset commit = the broker delivers it again.
    assert_eq!(db.send(&c, 0).await, Handled::Duplicate);
    assert_eq!(db.count("SELECT count(*) FROM transactions").await, 1);
    assert_eq!(
        db.count("SELECT committed_offset FROM consumer_watermarks")
            .await,
        1
    );
    assert_eq!(db.count("SELECT count(*) FROM outbox").await, 0);
    db.drop().await;
}

#[tokio::test]
async fn business_key_duplicates() {
    let Some(db) = Db::new().await else { return };
    let c = capture("p1", 1000);
    assert_eq!(db.send(&c, 0).await, Handled::Stored);
    // Producer retry with a new event_id, same content: skipped.
    let retry = capture("p1", 1000); // capture() mints a fresh event_id
    assert_eq!(db.send(&retry, 1).await, Handled::Duplicate);
    // New event_id, same payment_id, different content.
    assert_eq!(
        db.send(&capture("p1", 999), 2).await,
        Handled::Dlq("conflicting_duplicate")
    );
    // Same event_id, different content.
    let tampered = Rec {
        payload: c.payload.replace("1000", "1001"),
        key: c.key.clone(),
        at: c.at,
    };
    assert_eq!(
        db.send(&tampered, 3).await,
        Handled::Dlq("conflicting_duplicate")
    );
    assert_eq!(db.count("SELECT count(*) FROM transactions").await, 1);
    assert_eq!(
        db.count(
            "SELECT count(*) FROM outbox WHERE payload->>'reason_code' = 'conflicting_duplicate'"
        )
        .await,
        2
    );
    // The first version's processed_events row is untouched.
    assert_eq!(
        db.count("SELECT count(*) FROM processed_events WHERE outcome = 'stored'")
            .await,
        1
    );
    db.drop().await;
}

#[tokio::test]
async fn every_invalid_record_goes_to_the_dlq_redacted() {
    let Some(db) = Db::new().await else { return };
    let bad = simulate::invalid(day());
    for (i, m) in bad.iter().enumerate() {
        let r = Rec {
            key: m.key.clone(),
            payload: m.payload.clone(),
            at: m.timestamp,
        };
        let offset = i64::try_from(i).unwrap();
        assert_eq!(
            db.send(&r, offset).await,
            Handled::Dlq(m.expect.unwrap()),
            "{}",
            m.payload
        );
    }
    let n = i64::try_from(bad.len()).unwrap();
    assert_eq!(
        db.count("SELECT count(*) FROM outbox WHERE topic = 'payments.events.dlq'")
            .await,
        n
    );
    assert_eq!(db.count("SELECT count(*) FROM transactions").await, 0);
    // Poison messages still move the partition forward.
    assert_eq!(
        db.count("SELECT committed_offset FROM consumer_watermarks")
            .await,
        n
    );
    assert_eq!(
        db.count("SELECT count(*) FROM outbox WHERE payload::text LIKE '%4111111111111111%'")
            .await,
        0
    );
    assert_eq!(
        db.count(
            "SELECT count(*) FROM outbox WHERE payload->>'original_redacted' LIKE '%last4:1111%'"
        )
        .await,
        1
    );
    db.drop().await;
}

#[tokio::test]
async fn refund_before_capture_is_parked_then_released() {
    let Some(db) = Db::new().await else { return };
    assert_eq!(db.send(&refund("r1", "p1", 400), 0).await, Handled::Parked);
    assert_eq!(db.count("SELECT count(*) FROM pending_events").await, 1);
    assert_eq!(db.send(&capture("p1", 1000), 1).await, Handled::Stored);
    assert_eq!(db.count("SELECT count(*) FROM pending_events").await, 0);
    assert_eq!(
        db.count("SELECT count(*) FROM transactions WHERE root_payment_id = 'p1'")
            .await,
        1
    );
    db.drop().await;
}

#[tokio::test]
async fn orphan_ttl_moves_parked_events_to_the_dlq() {
    let Some(db) = Db::new().await else { return };
    assert_eq!(
        db.send(&refund("r1", "ghost", 400), 0).await,
        Handled::Parked
    );
    let later = Utc::now() + TimeDelta::seconds(1);
    // Only partitions this instance owns are swept.
    assert_eq!(
        consumer::sweep_orphans(&db.pool, &[1, 2], later)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        consumer::sweep_orphans(&db.pool, &[0], Utc::now() - TimeDelta::hours(1))
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        consumer::sweep_orphans(&db.pool, &[0], later)
            .await
            .unwrap(),
        1
    );
    assert_eq!(db.count("SELECT count(*) FROM pending_events").await, 0);
    assert_eq!(
        db.count("SELECT count(*) FROM outbox WHERE payload->>'reason_code' = 'orphan_event'")
            .await,
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM processed_events WHERE outcome = 'dlq'")
            .await,
        1
    );
    db.drop().await;
}

#[tokio::test]
async fn over_refund_is_an_exception_not_a_dlq() {
    let Some(db) = Db::new().await else { return };
    db.send(&capture("p1", 1000), 0).await;
    assert_eq!(db.send(&refund("r1", "p1", 600), 1).await, Handled::Stored);
    assert_eq!(db.send(&refund("r2", "p1", 600), 2).await, Handled::Stored);
    let diff: i64 = sqlx::query_scalar("SELECT difference_cents FROM exceptions WHERE category = 'over_refund' AND payment_id = 'r2'")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(diff, -200);
    assert_eq!(db.count("SELECT count(*) FROM exceptions").await, 1);
    db.drop().await;
}

struct Fail;
impl Publisher for Fail {
    async fn publish(&self, _: &str, _: &str, _: &[u8]) -> Result<(), String> {
        Err("broker down".into())
    }
}

#[derive(Default)]
struct Sink(RefCell<Vec<(String, String)>>);
impl Publisher for Sink {
    async fn publish(&self, topic: &str, key: &str, _: &[u8]) -> Result<(), String> {
        self.0.borrow_mut().push((topic.into(), key.into()));
        Ok(())
    }
}

#[tokio::test]
async fn dlq_publish_failure_keeps_the_record() {
    let Some(db) = Db::new().await else { return };
    let r = Rec {
        key: "k".into(),
        payload: "{oops".into(),
        at: noon(),
    };
    assert_eq!(db.send(&r, 0).await, Handled::Dlq("malformed_json"));
    let failed = outbox::relay_once(&db.pool, &Fail, 100).await.unwrap();
    assert_eq!(
        (failed.published, failed.error.as_deref()),
        (0, Some("broker down"))
    );
    assert_eq!(
        db.count("SELECT count(*) FROM outbox WHERE published_at IS NULL")
            .await,
        1
    );
    let sink = Sink::default();
    assert_eq!(
        outbox::relay_once(&db.pool, &sink, 100)
            .await
            .unwrap()
            .published,
        1
    );
    assert_eq!(
        sink.0.borrow().as_slice(),
        [("payments.events.dlq".to_string(), "k".to_string())]
    );
    assert_eq!(
        outbox::relay_once(&db.pool, &sink, 100)
            .await
            .unwrap()
            .published,
        0
    );
    db.drop().await;
}

#[tokio::test]
async fn redrive_reprocesses_a_dlqd_event() {
    let Some(db) = Db::new().await else { return };
    let mut strict = ContractConfig::defaults();
    strict.providers = vec!["CARD_PROCESSOR".into()];
    let ach = event("payment.captured", "p1", None, 1000, "ACH", noon());
    assert_eq!(
        db.send_with(&ach, 0, &strict, false).await,
        Handled::Dlq("unknown_provider")
    );

    let batch = outbox::redrive_batch(&db.pool, "unknown_provider", noon() - TimeDelta::days(30))
        .await
        .unwrap();
    assert_eq!(batch.len(), 1);
    let r = Rec {
        key: batch[0].key.clone().unwrap(),
        payload: batch[0].payload.clone(),
        at: batch[0].timestamp,
    };
    assert_eq!(r.at, ach.at);
    // A plain redelivery of a DLQ'd event is a duplicate; only a redrive retries it.
    assert_eq!(
        db.send_with(&r, 1, &db.cfg, false).await,
        Handled::Duplicate
    );
    assert_eq!(db.send_with(&r, 1, &db.cfg, true).await, Handled::Stored);
    assert_eq!(
        db.count("SELECT count(*) FROM processed_events WHERE outcome = 'stored'")
            .await,
        1
    );
    db.drop().await;
}

/// File for CARD_PROCESSOR on `day()`: one line per (reference, cents).
async fn load_file(db: &Db, lines: &[(&str, i64)]) {
    let mut body = String::from("kind,reference,txn_time,value_date,currency,gross,fee,net\n");
    let mut net = 0;
    for (r, c) in lines {
        let n = c - 10;
        net += n;
        body += &format!(
            "txn,{r},2026-12-08T12:00:00Z,2026-12-10,USD,{}.{:02},0.10,{}.{:02}\n",
            c / 100,
            c % 100,
            n / 100,
            n % 100
        );
    }
    body += &format!("TRAILER,{},{}.{:02}\n", lines.len(), net / 100, net % 100);
    let dir = std::env::temp_dir().join(&db.name);
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("f.csv");
    std::fs::write(&path, body).unwrap();
    let meta = FileMeta {
        provider: "CARD_PROCESSOR".into(),
        txn_date: day(),
        file_kind: "settlement".into(),
        revision: 1,
    };
    let out = ingest::ingest(
        &db.pool,
        &path,
        &meta,
        &ingest::Settings::defaults(dir.join("raw")),
    )
    .await
    .unwrap();
    assert!(matches!(out, ingest::Outcome::Loaded { .. }), "{out:?}");
}

fn settings() -> runs::Settings {
    runs::Settings {
        partitions: 2,
        ..runs::Settings::defaults()
    }
}

#[tokio::test]
async fn runs_wait_for_watermarks_and_fence_out_zombies() {
    let Some(db) = Db::new().await else { return };
    let s = settings();
    load_file(&db, &[("REF-p1", 1000), ("REF-p2", 2000)]).await;
    db.send(&capture("p1", 1000), 0).await;
    db.send(&capture("p2", 2000), 1).await;
    db.send(&refund("r9", "p9", 1), 2).await; // parked: its root never shows up

    let why = |db: &Db| {
        let (pool, s) = (db.pool.clone(), s.clone());
        async move {
            runs::eligible(&pool, &s, "CARD_PROCESSOR", day())
                .await
                .unwrap()
        }
    };
    // Lag: partition 0 has only seen noon of D, partition 1 has not reported at all.
    assert_eq!(why(&db).await, Err("watermark_behind"));
    assert!(runs::schedule(&db.pool, &s).await.unwrap().is_empty());
    consumer::mark_caught_up(&db.pool, 1).await.unwrap();
    assert_eq!(why(&db).await, Err("watermark_behind"));
    consumer::mark_caught_up(&db.pool, 0).await.unwrap();
    assert_eq!(why(&db).await, Err("pending_events"));
    consumer::sweep_orphans(&db.pool, &[0], Utc::now() + TimeDelta::seconds(1))
        .await
        .unwrap();
    assert_eq!(why(&db).await, Ok(()));
    assert_eq!(runs::schedule(&db.pool, &s).await.unwrap().len(), 1);
    assert!(
        runs::schedule(&db.pool, &s).await.unwrap().is_empty(),
        "same inputs, same run"
    );

    let a = runs::claim(&db.pool, s.lease).await.unwrap().unwrap();
    assert!(
        runs::claim(&db.pool, s.lease).await.unwrap().is_none(),
        "leased"
    );
    // A's lease runs out (GC pause, network partition); B takes the run over.
    sqlx::query("UPDATE runs SET lease_until = now() - interval '1 second'")
        .execute(&db.pool)
        .await
        .unwrap();
    let b = runs::claim(&db.pool, s.lease).await.unwrap().unwrap();
    assert_eq!((b.run_id, b.token), (a.run_id, a.token + 1));
    assert!(!runs::renew(&db.pool, &a, s.lease).await.unwrap());
    assert!(matches!(
        runs::execute(&db.pool, &a).await,
        Err(runs::RunError::Fenced(_))
    ));
    assert_eq!(
        db.count("SELECT count(*) FROM matches").await,
        0,
        "zombie wrote nothing"
    );
    assert_eq!(
        runs::execute(&db.pool, &b).await.unwrap(),
        Finished::Done {
            matches: 2,
            exceptions: 0
        }
    );
    assert_eq!(
        db.count("SELECT count(*) FROM match_items WHERE active")
            .await,
        4
    );
    db.drop().await;
}

#[tokio::test]
async fn rerun_supersedes_then_close_is_final_and_late_events_go_to_the_open_day() {
    let Some(db) = Db::new().await else { return };
    let s = settings();
    load_file(&db, &[("REF-p1", 1000), ("REF-p2", 2000)]).await;
    db.send(&capture("p1", 1000), 0).await;
    consumer::mark_caught_up(&db.pool, 0).await.unwrap();
    consumer::mark_caught_up(&db.pool, 1).await.unwrap();
    runs::schedule(&db.pool, &s).await.unwrap();
    let (_, first) = runs::work_once(&db.pool, &s).await.unwrap().unwrap();
    assert_eq!(
        first.unwrap(),
        Finished::Done {
            matches: 1,
            exceptions: 1
        }
    ); // REF-p2 missing_internal

    // p2 arrives before close: new inputs, new run, the first one is superseded.
    db.send(&capture("p2", 2000), 1).await;
    consumer::mark_caught_up(&db.pool, 0).await.unwrap();
    assert_eq!(runs::schedule(&db.pool, &s).await.unwrap().len(), 1);
    let (_, second) = runs::work_once(&db.pool, &s).await.unwrap().unwrap();
    assert_eq!(
        second.unwrap(),
        Finished::Done {
            matches: 2,
            exceptions: 0
        }
    );
    assert_eq!(
        db.count("SELECT count(*) FROM runs WHERE status = 'superseded'")
            .await,
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM matches WHERE active").await,
        2
    );
    assert_eq!(
        db.count("SELECT count(*) FROM exceptions WHERE status = 'open'")
            .await,
        0
    );

    assert_eq!(
        runs::close_day(&db.pool, "CARD_PROCESSOR", day())
            .await
            .unwrap(),
        Ok(2)
    );
    assert_eq!(
        runs::close_day(&db.pool, "CARD_PROCESSOR", day())
            .await
            .unwrap(),
        Err(CloseError::AlreadyClosed)
    );
    let closed: serde_json::Value = sqlx::query_scalar::<_, String>(
        "SELECT payload::text FROM outbox WHERE topic = 'recon.day-closed'",
    )
    .fetch_one(&db.pool)
    .await
    .map(|t| serde_json::from_str(&t).unwrap())
    .unwrap();
    assert_eq!(
        (
            closed["matched_count"].as_i64(),
            closed["matched_cents"].as_i64(),
            closed["fee_cents"].as_i64()
        ),
        (Some(2), Some(3000), Some(20))
    );

    // A capture for the closed day, delivered two days later.
    let late = Rec {
        at: noon() + TimeDelta::days(2),
        ..capture("p3", 500)
    };
    assert_eq!(db.send(&late, 2).await, Handled::Stored);
    let (date, original, diff): (NaiveDate, NaiveDate, i64) = sqlx::query_as(
        "SELECT business_date, original_date, difference_cents FROM exceptions WHERE category = 'late_event'",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        (date, original, diff),
        (day() + TimeDelta::days(2), day(), -500)
    );
    assert!(
        runs::schedule(&db.pool, &s).await.unwrap().is_empty(),
        "closed groups never run again"
    );
    db.drop().await;
}

/// Records of one batch that affect each other get the outcome they get one by one.
#[tokio::test]
async fn a_batch_matches_one_record_at_a_time() {
    let Some(a) = Db::new().await else { return };
    let b = Db::new().await.unwrap();
    let c1 = capture("p1", 1000);
    let c1_tampered = Rec {
        payload: c1.payload.replace("1000", "1001"),
        key: c1.key.clone(),
        at: c1.at,
    };
    let c1_retry = capture("p1", 1000); // new event_id, same content
    let c2 = capture("p2", 1000);
    let c2_conflict = capture("p2", 999);
    let r3 = refund("r3", "p3", 400);
    let c3 = capture("p3", 1000);
    let c4 = capture("p4", 1000);
    let r4a = refund("r4a", "p4", 600);
    let r4b = refund("r4b", "p4", 600);
    let bad = &simulate::invalid(day())[0];
    let bad = Rec {
        key: bad.key.clone(),
        payload: bad.payload.clone(),
        at: bad.timestamp,
    };
    let recs = [
        &c1,
        &c1,
        &c1_retry,
        &c1_tampered,
        &c2,
        &c2_conflict,
        &r3,
        &c3,
        &c4,
        &r4a,
        &r4b,
        &bad,
    ];
    let one_by_one = {
        let mut v = Vec::new();
        for (r, offset) in recs.iter().zip(0..) {
            v.push(b.send(r, offset).await);
        }
        v
    };
    let batched = a.batch(&a.pool, &recs).await.unwrap();
    assert_eq!(batched, one_by_one);
    assert_eq!(
        &batched[..11],
        [
            Handled::Stored,
            Handled::Duplicate,
            Handled::Duplicate,
            Handled::Dlq("conflicting_duplicate"),
            Handled::Stored,
            Handled::Dlq("conflicting_duplicate"),
            Handled::Parked,
            Handled::Stored,
            Handled::Stored,
            Handled::Stored,
            Handled::Stored,
        ]
    );
    assert!(matches!(batched[11], Handled::Dlq(_)));
    assert_eq!(a.fingerprint().await, b.fingerprint().await);
    // The parked refund was released by the capture later in the batch.
    assert_eq!(a.count("SELECT count(*) FROM pending_events").await, 0);
    assert_eq!(
        a.count("SELECT count(*) FROM transactions WHERE payment_id = 'r3'")
            .await,
        1
    );
    // The over-refund check saw the earlier refund of the same batch.
    assert_eq!(
        a.count("SELECT difference_cents FROM exceptions WHERE category = 'over_refund' AND payment_id = 'r4b'")
            .await,
        -200
    );
    // One watermark write: last offset + 1, caught up because the batch ended at EOF.
    assert_eq!(
        a.count("SELECT committed_offset FROM consumer_watermarks WHERE caught_up")
            .await,
        12
    );
    a.drop().await;
    b.drop().await;
}

/// A database error mid-batch commits nothing and DLQs nothing; the retry gives the outcomes.
#[tokio::test]
async fn a_transient_error_retries_the_whole_batch() {
    let Some(db) = Db::new().await else { return };
    let url = std::env::var("DATABASE_URL").unwrap();
    let opts: PgConnectOptions = url.parse().unwrap();
    let slow = PgPool::connect_with(
        opts.database(&db.name)
            .options([("statement_timeout", "300")]),
    )
    .await
    .unwrap();
    let c = capture("p1", 1000);
    let bad = &simulate::invalid(day())[0];
    let bad = Rec {
        key: bad.key.clone(),
        payload: bad.payload.clone(),
        at: bad.timestamp,
    };
    // The watermark update, the batch's last statement, times out behind this lock.
    let mut lock = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE consumer_watermarks IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *lock)
        .await
        .unwrap();
    assert!(db.batch(&slow, &[&c, &bad]).await.is_err());
    lock.rollback().await.unwrap();
    for table in [
        "transactions",
        "processed_events",
        "outbox",
        "consumer_watermarks",
    ] {
        let n = db.count(&format!("SELECT count(*) FROM {table}")).await;
        assert_eq!(n, 0, "{table}");
    }
    let handled = db.batch(&slow, &[&c, &bad]).await.unwrap();
    assert_eq!(handled[0], Handled::Stored);
    assert!(matches!(handled[1], Handled::Dlq(_)));
    assert_eq!(db.count("SELECT count(*) FROM outbox").await, 1);
    slow.close().await;
    db.drop().await;
}
