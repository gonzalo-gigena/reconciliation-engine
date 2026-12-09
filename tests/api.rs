//! Phase 5 against a real Postgres (docs/PLAN.md §6 "Proves"): auth roles, the idempotency
//! table of §5.2, the remaining-amount check under concurrency, and responses that conform to
//! the served OpenAPI document. Needs `DATABASE_URL`; without it the tests print SKIP and pass.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use chrono::{NaiveDate, TimeDelta};
use http_body_util::BodyExt;
use recon::api::{self, AppState, Caller, Role};
use recon::contract::ContractConfig;
use recon::{ingest, runs};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::postgres::PgConnectOptions;
use sqlx::{Executor, PgPool};
use tower::ServiceExt;

static SEQ: AtomicU32 = AtomicU32::new(0);

struct Db {
    pool: PgPool,
    admin: PgPool,
    name: String,
    dir: std::path::PathBuf,
    app: Router,
}

fn tokens() -> HashMap<[u8; 32], Caller> {
    [
        ("tok-ops", "ops", vec![Role::Read, Role::Write]),
        ("tok-viewer", "viewer", vec![Role::Read]),
        ("tok-rules", "rules-admin", vec![Role::Read, Role::Rules]),
    ]
    .into_iter()
    .map(|(t, name, roles)| {
        (
            Sha256::digest(t).into(),
            Caller {
                name: name.into(),
                roles,
            },
        )
    })
    .collect()
}

impl Db {
    async fn new() -> Option<Self> {
        let Ok(url) = std::env::var("DATABASE_URL") else {
            eprintln!(
                "SKIP: DATABASE_URL is unset; run `docker compose up -d postgres` and set it"
            );
            return None;
        };
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let name = format!("recon_api_{}_{n}", std::process::id());
        let admin = PgPool::connect(&url).await.unwrap();
        admin
            .execute(format!("CREATE DATABASE {name}").as_str())
            .await
            .unwrap();
        let opts: PgConnectOptions = url.parse().unwrap();
        let pool = PgPool::connect_with(opts.database(&name)).await.unwrap();
        sqlx::migrate!("./migrations").run(&pool).await.unwrap();
        let dir = std::env::temp_dir().join(&name);
        let st = AppState {
            pool: pool.clone(),
            runs: runs::Settings {
                partitions: 1,
                grace: TimeDelta::hours(1),
                lease: TimeDelta::seconds(30),
            },
            ingest: ingest::Settings::defaults(dir.clone()),
            contract: ContractConfig::defaults(),
            tokens: tokens(),
            idempotency_ttl_secs: 604_800,
            thresholds: recon::metrics::Thresholds::defaults(),
        };
        Some(Self {
            pool,
            admin,
            name,
            dir,
            app: api::router(st),
        })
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

    async fn call(
        &self,
        method: Method,
        uri: &str,
        token: Option<&str>,
        key: Option<&str>,
        body: Body,
    ) -> Resp {
        let mut req = Request::builder().method(method).uri(uri);
        if let Some(t) = token {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        if let Some(k) = key {
            req = req.header("idempotency-key", k);
        }
        let res = self
            .app
            .clone()
            .oneshot(req.body(body).unwrap())
            .await
            .unwrap();
        let status = res.status();
        let location = res
            .headers()
            .get("location")
            .map(|v| v.to_str().unwrap().to_owned());
        let replayed = res.headers().contains_key("idempotent-replayed");
        let bytes = res.into_body().collect().await.unwrap().to_bytes();
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        Resp {
            status,
            location,
            replayed,
            body,
        }
    }

    async fn get(&self, uri: &str) -> Resp {
        self.call(Method::GET, uri, Some("tok-ops"), None, Body::empty())
            .await
    }

    async fn post(&self, uri: &str, key: &str, body: &Value) -> Resp {
        self.post_as("tok-ops", uri, key, body).await
    }

    async fn post_as(&self, token: &str, uri: &str, key: &str, body: &Value) -> Resp {
        self.call(
            Method::POST,
            uri,
            Some(token),
            Some(key),
            Body::from(body.to_string()),
        )
        .await
    }

    /// An open exception with `difference_cents = diff`.
    async fn exception(&self, diff: i64) -> i64 {
        sqlx::query_scalar(
            "INSERT INTO exceptions (category, provider, business_date, difference_cents)
             VALUES ('amount_mismatch', 'CARD_PROCESSOR', '2026-12-08', $1) RETURNING exception_id",
        )
        .bind(diff)
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }
}

#[derive(Debug)]
struct Resp {
    status: StatusCode,
    location: Option<String>,
    replayed: bool,
    body: Value,
}

impl Resp {
    fn code(&self) -> &str {
        self.body["error"]["code"].as_str().unwrap_or("")
    }
}

/// `value` carries every property the OpenAPI schema `name` marks required, recursively
/// through `$ref`s, arrays and nullable wrappers.
fn conforms(spec: &Value, schema: &Value, value: &Value, at: &str) {
    if let Some(r) = schema["$ref"].as_str() {
        let name = r.rsplit('/').next().unwrap();
        return conforms(spec, &spec["components"]["schemas"][name], value, at);
    }
    if value.is_null() {
        return; // nullability is not what this checks
    }
    for alt in ["allOf", "oneOf", "anyOf"] {
        if let Some(list) = schema[alt].as_array() {
            for s in list.iter().filter(|s| s["type"] != "null") {
                conforms(spec, s, value, at);
            }
        }
    }
    if let Some(items) = schema.get("items") {
        for (i, v) in value.as_array().unwrap().iter().enumerate() {
            conforms(spec, items, v, &format!("{at}[{i}]"));
        }
    }
    for req in schema["required"].as_array().into_iter().flatten() {
        let k = req.as_str().unwrap();
        assert!(value.get(k).is_some(), "{at}: missing required field {k}");
        conforms(
            spec,
            &schema["properties"][k],
            &value[k],
            &format!("{at}.{k}"),
        );
    }
}

/// Checks a response against the documented schema for its path, method and status.
fn check(spec: &Value, path: &str, method: &str, r: &Resp) {
    let doc = &spec["paths"][path][method]["responses"][r.status.as_str()];
    assert!(
        !doc.is_null(),
        "{method} {path}: status {} is not documented",
        r.status
    );
    let schema = &doc["content"]["application/json"]["schema"];
    if !schema.is_null() {
        conforms(spec, schema, &r.body, &format!("{method} {path}"));
    }
}

async fn spec(db: &Db) -> Value {
    let r = db.get("/api/v1/openapi.json").await;
    assert_eq!(r.status, StatusCode::OK);
    r.body
}

#[tokio::test]
async fn auth_roles_and_health() {
    let Some(db) = Db::new().await else { return };
    let none = db
        .call(Method::GET, "/api/v1/exceptions", None, None, Body::empty())
        .await;
    assert_eq!(
        (none.status, none.code()),
        (StatusCode::UNAUTHORIZED, "unauthenticated")
    );
    let wrong = db
        .call(
            Method::GET,
            "/api/v1/exceptions",
            Some("nope"),
            None,
            Body::empty(),
        )
        .await;
    assert_eq!(wrong.status, StatusCode::UNAUTHORIZED);

    let id = db.exception(500).await;
    let body = json!({"action": "accept", "reason_code": "ok"});
    let uri = format!("/api/v1/exceptions/{id}/resolutions");
    let viewer = db.post_as("tok-viewer", &uri, "k1", &body).await;
    assert_eq!(
        (viewer.status, viewer.code()),
        (StatusCode::FORBIDDEN, "forbidden")
    );
    let ops_on_rules = db
        .post_as(
            "tok-ops",
            "/api/v1/match-rules/split/versions",
            "k1",
            &json!({"params": {}}),
        )
        .await;
    assert_eq!(ops_on_rules.status, StatusCode::FORBIDDEN);

    for p in ["/healthz", "/readyz"] {
        let r = db.call(Method::GET, p, None, None, Body::empty()).await;
        assert_eq!(r.status, StatusCode::OK, "{p}");
    }
    db.drop().await;
}

#[tokio::test]
async fn idempotency_key_rules() {
    let Some(db) = Db::new().await else { return };
    let spec = spec(&db).await;
    let id = db.exception(500).await;
    let uri = format!("/api/v1/exceptions/{id}/resolutions");
    let doc_path = "/api/v1/exceptions/{id}/resolutions";
    let accept = json!({"action": "accept", "reason_code": "within_tolerance"});

    let missing = db
        .call(
            Method::POST,
            &uri,
            Some("tok-ops"),
            None,
            Body::from(accept.to_string()),
        )
        .await;
    assert_eq!(
        (missing.status, missing.code()),
        (StatusCode::BAD_REQUEST, "missing_idempotency_key")
    );

    // Same key, same body: the stored response is replayed and nothing runs twice.
    let first = db.post(&uri, "k-accept", &accept).await;
    assert_eq!(first.status, StatusCode::CREATED);
    check(&spec, doc_path, "post", &first);
    assert!(!first.replayed);
    let again = db.post(&uri, "k-accept", &accept).await;
    assert_eq!(again.status, StatusCode::CREATED);
    assert!(again.replayed);
    assert_eq!(again.body, first.body);
    assert_eq!(again.location, first.location);
    assert_eq!(db.count("SELECT count(*) FROM exception_events").await, 1);

    // Same key, different body.
    let other = json!({"action": "accept", "reason_code": "something_else"});
    let reused = db.post(&uri, "k-accept", &other).await;
    assert_eq!(
        (reused.status, reused.code()),
        (StatusCode::UNPROCESSABLE_ENTITY, "idempotency_key_reused")
    );

    // A stored 4xx is replayed too: a new key on the resolved exception is 409, twice.
    let late = db.post(&uri, "k-late", &accept).await;
    assert_eq!(
        (late.status, late.code()),
        (StatusCode::CONFLICT, "already_resolved")
    );
    check(&spec, doc_path, "post", &late);
    let late2 = db.post(&uri, "k-late", &accept).await;
    assert!(late2.replayed);
    assert_eq!(late2.body, late.body);

    // Same key while the first request is still in flight.
    let id2 = db.exception(500).await;
    let uri2 = format!("/api/v1/exceptions/{id2}/resolutions");
    sqlx::query(
        "INSERT INTO idempotency_keys (caller, route, key, request_sha256) VALUES ('ops', $1, 'k-busy', $2)",
    )
    .bind(format!("/exceptions/{id2}/resolutions"))
    .bind(&Sha256::digest(accept.to_string())[..])
    .execute(&db.pool)
    .await
    .unwrap();
    let busy = db.post(&uri2, "k-busy", &accept).await;
    assert_eq!(
        (busy.status, busy.code()),
        (StatusCode::CONFLICT, "request_in_progress")
    );
    // An abandoned claim (crashed handler) is taken over by a retry after the stale window.
    sqlx::query(
        "UPDATE idempotency_keys SET created_at = now() - interval '1 hour' WHERE key = 'k-busy'",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        db.post(&uri2, "k-busy", &accept).await.status,
        StatusCode::CREATED
    );

    // Keys are scoped per caller: another caller's identical key is a separate request.
    let id3 = db.exception(500).await;
    let uri3 = format!("/api/v1/exceptions/{id3}/resolutions");
    assert_eq!(
        db.post(&uri3, "shared", &accept).await.status,
        StatusCode::CREATED
    );
    let rules = db
        .post_as(
            "tok-rules",
            "/api/v1/match-rules/split/versions",
            "shared",
            &json!({"params": {"window_days": 2}}),
        )
        .await;
    assert_eq!(rules.status, StatusCode::CREATED);
    db.drop().await;
}

#[tokio::test]
async fn partial_adjustments_cannot_exceed_the_remaining_amount() {
    let Some(db) = Db::new().await else { return };
    let spec = spec(&db).await;
    let id = db.exception(-1000).await;
    let uri = format!("/api/v1/exceptions/{id}/resolutions");
    let adj = |amount: i64| json!({"action": "adjust", "amount_cents": amount, "reason_code": "fee_diff"});

    // Two concurrent 600s on a 1000 difference: exactly one wins.
    let six = adj(600);
    let (a, b) = tokio::join!(db.post(&uri, "a", &six), db.post(&uri, "b", &six));
    let mut statuses = [a.status, b.status];
    statuses.sort();
    assert_eq!(
        statuses,
        [StatusCode::CREATED, StatusCode::UNPROCESSABLE_ENTITY]
    );
    let lost = if a.status == StatusCode::CREATED {
        &b
    } else {
        &a
    };
    assert_eq!(lost.code(), "amount_exceeds_remaining");
    assert_eq!(
        db.count("SELECT coalesce(sum(amount_cents), 0)::bigint FROM adjustments")
            .await,
        600
    );

    let zero = db.post(&uri, "c", &adj(0)).await;
    assert_eq!(zero.code(), "amount_exceeds_remaining");
    let rest = db.post(&uri, "d", &adj(400)).await;
    assert_eq!(rest.status, StatusCode::CREATED);
    check(&spec, "/api/v1/exceptions/{id}/resolutions", "post", &rest);
    assert_eq!(rest.body["status"], "resolved");
    assert_eq!(rest.body["remaining_cents"], 0);
    let after = db.post(&uri, "e", &adj(1)).await;
    assert_eq!(after.code(), "already_resolved");

    // Negative difference (provider paid less): suspense is debited. The ledger record went
    // through the outbox with the adjustment's id, keyed by exception.
    let (debit, credit): (String, String) =
        sqlx::query_as("SELECT DISTINCT debit_account, credit_account FROM adjustments")
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        (debit.as_str(), credit.as_str()),
        ("recon_suspense", "provider_clearing:CARD_PROCESSOR")
    );
    assert_eq!(
        db.count(
            "SELECT count(*) FROM outbox o JOIN adjustments a
                  ON (o.payload->>'adjustment_id')::uuid = a.adjustment_id
                  WHERE o.topic = 'recon.ledger-adjustments' AND o.msg_key = a.exception_id::text"
        )
        .await,
        2
    );

    let detail = db.get(&format!("/api/v1/exceptions/{id}")).await;
    check(&spec, "/api/v1/exceptions/{id}", "get", &detail);
    assert_eq!(detail.body["remaining_cents"], 0);
    assert_eq!(detail.body["adjustments"].as_array().unwrap().len(), 2);
    assert_eq!(detail.body["history"].as_array().unwrap().len(), 2);

    let page = db.get("/api/v1/exceptions?status=resolved&limit=1").await;
    check(&spec, "/api/v1/exceptions", "get", &page);
    assert_eq!(page.body["items"][0]["exception_id"], id);
    let bad = db.get("/api/v1/exceptions?limit=501").await;
    assert_eq!(bad.status, StatusCode::UNPROCESSABLE_ENTITY);
    check(&spec, "/api/v1/exceptions", "get", &bad);
    db.drop().await;
}

#[tokio::test]
async fn retried_adjustment_keeps_its_id() {
    let Some(db) = Db::new().await else { return };
    let id = db.exception(1000).await;
    let uri = format!("/api/v1/exceptions/{id}/resolutions");
    let body = json!({"action": "adjust", "amount_cents": 100, "reason_code": "x"});
    let a = db.post(&uri, "same", &body).await;
    let b = db.post(&uri, "same", &body).await;
    assert_eq!(a.body["adjustment_id"], b.body["adjustment_id"]);
    assert_eq!(db.count("SELECT count(*) FROM adjustments").await, 1);
    db.drop().await;
}

fn date() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 12, 8).unwrap()
}

fn settlement_file(cents: i64) -> String {
    let amount = format!("{}.{:02}", cents / 100, cents % 100);
    format!(
        "{}\ntxn,ORD-1,2026-12-08T10:00:00Z,2026-12-10,USD,{amount},0.00,{amount}\nTRAILER,1,{amount}\n",
        recon::card_processor::HEADER
    )
}

#[tokio::test]
async fn files_runs_and_rules() {
    let Some(db) = Db::new().await else { return };
    let spec = spec(&db).await;
    let upload = async |key: &str, body: String, rev: i32| {
        let uri = format!(
            "/api/v1/files?provider=CARD_PROCESSOR&date=2026-12-08&kind=settlement&revision={rev}"
        );
        db.call(
            Method::POST,
            &uri,
            Some("tok-ops"),
            Some(key),
            Body::from(body),
        )
        .await
    };

    let up = upload("f1", settlement_file(1234), 1).await;
    assert_eq!(up.status, StatusCode::CREATED, "{:?}", up.body);
    check(&spec, "/api/v1/files", "post", &up);
    let loc = up.location.clone().unwrap();
    let file = db.get(&loc).await;
    check(&spec, "/api/v1/files/{id}", "get", &file);
    assert_eq!(file.body["status"], "loaded");
    assert_eq!(file.body["data_lines"], 1);
    assert!(upload("f1", settlement_file(1234), 1).await.replayed);
    let dup = upload("f2", settlement_file(1234), 1).await;
    assert_eq!(
        (dup.status, dup.code()),
        (StatusCode::CONFLICT, "duplicate_file")
    );
    let conflict = upload("f3", settlement_file(999), 1).await;
    assert_eq!(conflict.code(), "revision_conflict");
    let bad_trailer = upload(
        "f4",
        settlement_file(1000).replace("TRAILER,1,10.00", "TRAILER,1,11.00"),
        2,
    )
    .await;
    assert_eq!(
        (bad_trailer.status, bad_trailer.code()),
        (StatusCode::UNPROCESSABLE_ENTITY, "trailer_amount_mismatch")
    );
    check(&spec, "/api/v1/files", "post", &bad_trailer);
    assert_eq!(
        db.get("/api/v1/files/999999").await.status,
        StatusCode::NOT_FOUND
    );

    // Runs: not eligible until every partition (1 here) is past the day.
    let req = json!({"provider": "CARD_PROCESSOR", "business_date": date()});
    let early = db.post("/api/v1/reconciliation-runs", "r1", &req).await;
    assert_eq!(
        (early.status, early.code()),
        (StatusCode::UNPROCESSABLE_ENTITY, "not_eligible")
    );
    check(&spec, "/api/v1/reconciliation-runs", "post", &early);
    sqlx::query(
        "INSERT INTO consumer_watermarks (topic, kafka_partition, committed_offset, caught_up)
         VALUES ('payments.events', 0, 0, true)",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let run = db.post("/api/v1/reconciliation-runs", "r2", &req).await;
    assert_eq!(run.status, StatusCode::ACCEPTED);
    check(&spec, "/api/v1/reconciliation-runs", "post", &run);
    // Nothing changed since r2: the same run key returns the same run.
    let same = db.post("/api/v1/reconciliation-runs", "r3", &req).await;
    assert_eq!(same.body["run_id"], run.body["run_id"]);
    assert_eq!(same.body["newly_queued"], false);
    let view = db.get(run.location.as_deref().unwrap()).await;
    check(&spec, "/api/v1/reconciliation-runs/{id}", "get", &view);
    assert_eq!(view.body["status"], "queued");

    let run_id = run.body["run_id"].as_i64().unwrap();
    sqlx::query("INSERT INTO day_closures (provider, business_date, run_id) VALUES ('CARD_PROCESSOR', $1, $2)")
        .bind(date())
        .bind(run_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let closed = db.post("/api/v1/reconciliation-runs", "r4", &req).await;
    assert_eq!(
        (closed.status, closed.code()),
        (StatusCode::CONFLICT, "group_closed")
    );

    // Rules: a new version is appended and bumps the provider's ruleset version.
    let rules = db.get("/api/v1/match-rules").await;
    check(&spec, "/api/v1/match-rules", "get", &rules);
    assert_eq!(rules.body.as_array().unwrap().len(), 4);
    let bad = db
        .post_as(
            "tok-rules",
            "/api/v1/match-rules/ref_amount/versions",
            "v1",
            &json!({"params": {"window_days": 9}}),
        )
        .await;
    assert_eq!(
        (bad.status, bad.code()),
        (StatusCode::UNPROCESSABLE_ENTITY, "invalid_params")
    );
    let v2 = db
        .post_as(
            "tok-rules",
            "/api/v1/match-rules/ref_amount/versions",
            "v2",
            &json!({"params": {"window_days": 2}}),
        )
        .await;
    assert_eq!(v2.status, StatusCode::CREATED);
    check(&spec, "/api/v1/match-rules/{id}/versions", "post", &v2);
    assert_eq!(
        (v2.body["version"].as_i64(), v2.body["created_by"].as_str()),
        (Some(2), Some("rules-admin"))
    );
    // Concurrent bumps of one rule serialize into consecutive versions.
    let (w, x) = (
        json!({"params": {"window_days": 3}}),
        json!({"params": {"window_days": 4}}),
    );
    let (a, b) = tokio::join!(
        db.post_as(
            "tok-rules",
            "/api/v1/match-rules/ref_amount/versions",
            "v4",
            &w
        ),
        db.post_as(
            "tok-rules",
            "/api/v1/match-rules/ref_amount/versions",
            "v5",
            &x
        ),
    );
    let mut vs = [a.body["version"].as_i64(), b.body["version"].as_i64()];
    vs.sort();
    assert_eq!(vs, [Some(3), Some(4)], "{a:?} {b:?}");
    let missing = db
        .post_as(
            "tok-rules",
            "/api/v1/match-rules/nope/versions",
            "v3",
            &json!({"params": {}}),
        )
        .await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    let latest = db.get("/api/v1/match-rules").await;
    let flags: Vec<(i64, bool)> = latest
        .body
        .as_array()
        .unwrap()
        .iter()
        .filter(|r| r["rule_id"] == "ref_amount")
        .map(|r| {
            (
                r["version"].as_i64().unwrap(),
                r["latest"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(flags, [(1, false), (2, false), (3, false), (4, true)]);
    db.drop().await;
}

#[tokio::test]
async fn openapi_documents_every_route() {
    let Some(db) = Db::new().await else { return };
    let spec = spec(&db).await;
    let routes = [
        ("/api/v1/files", "post", "201"),
        ("/api/v1/files/{id}", "get", "200"),
        ("/api/v1/reconciliation-runs", "post", "202"),
        ("/api/v1/reconciliation-runs/{id}", "get", "200"),
        ("/api/v1/exceptions", "get", "200"),
        ("/api/v1/exceptions/{id}", "get", "200"),
        ("/api/v1/exceptions/{id}/resolutions", "post", "201"),
        ("/api/v1/match-rules", "get", "200"),
        ("/api/v1/match-rules/{id}/versions", "post", "201"),
        ("/healthz", "get", "200"),
        ("/readyz", "get", "200"),
        ("/metrics", "get", "200"),
    ];
    for (p, m, s) in routes {
        assert!(
            !spec["paths"][p][m]["responses"][s].is_null(),
            "{m} {p} {s} undocumented"
        );
    }
    assert_eq!(spec["paths"].as_object().unwrap().len(), routes.len());
    assert!(spec["components"]["schemas"]["ErrorEnvelope"].is_object());
    db.drop().await;
}

#[tokio::test]
async fn metrics_scrape_reports_numbers_and_alerts() {
    let Some(db) = Db::new().await else { return };
    // The database clock, as the snapshot uses it.
    let today: NaiveDate = sqlx::query_scalar("SELECT (now() AT TIME ZONE 'UTC')::date")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let seed = [
        // Partition 0: 50 000 behind, newest event 2 h old.
        "INSERT INTO consumer_watermarks (topic, kafka_partition, max_occurred_at, committed_offset,
             high_water_offset, high_water_at)
         VALUES ('payments.events', 0, now() - interval '2 hours', 100, 50100, now())",
        // 60 DLQ records in the last hour, plus one unpublished row 70 min old.
        "INSERT INTO outbox (topic, msg_key, payload, published_at)
         SELECT 'payments.events.dlq', 'k', '{\"reason_code\": \"amount_too_large\"}', now()
         FROM generate_series(1, 60)",
        "INSERT INTO outbox (topic, msg_key, payload, created_at)
         VALUES ('recon.day-closed', 'k', '{}', now() - interval '70 minutes')",
        "INSERT INTO exceptions (category, provider, business_date, difference_cents)
         VALUES ('amount_mismatch', 'ACH', '2026-12-08', -2000000)",
    ];
    for sql in seed {
        sqlx::query(sql).execute(&db.pool).await.unwrap();
    }
    // The provider's only file is 5 days old, so the days after it are missing.
    sqlx::query(
        "INSERT INTO source_files (provider, txn_date, file_kind, revision, sha256, storage_uri, status)
         VALUES ('CARD_PROCESSOR', $1, 'settlement', 1, decode(repeat('ab', 32), 'hex'), 'file:///x', 'loaded')",
    )
    .bind(today - TimeDelta::days(5))
    .execute(&db.pool)
    .await
    .unwrap();

    let res = db
        .app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert!(
        res.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/plain")
    );
    let text =
        String::from_utf8(res.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
    let missing_day = today - TimeDelta::days(2);
    for want in [
        "recon_consumer_lag_messages{partition=\"0\"} 50000\n".to_owned(),
        "recon_dlq_records_total{reason=\"amount_too_large\"} 60\n".into(),
        "recon_open_exception_cents{provider=\"ACH\"} 2000000\n".into(),
        "recon_outbox_unpublished 1\n".into(),
        format!(
            "recon_settlement_file_missing{{provider=\"CARD_PROCESSOR\",business_date=\"{missing_day}\"}} 1\n"
        ),
        "recon_alert{alert=\"consumer_lag\",partition=\"0\"} 1\n".into(),
        "recon_alert{alert=\"watermark_age\",partition=\"0\"} 1\n".into(),
        "recon_alert{alert=\"dlq_rate\"} 1\n".into(),
        "recon_alert{alert=\"open_exception_amount\",provider=\"ACH\"} 1\n".into(),
        "recon_alert{alert=\"outbox_stuck\"} 1\n".into(),
        format!(
            "recon_alert{{alert=\"file_missing\",provider=\"CARD_PROCESSOR\",business_date=\"{missing_day}\"}} 1\n"
        ),
    ] {
        assert!(text.contains(&want), "missing {want:?} in\n{text}");
    }
    // The day of the file itself is not missing.
    let file_day = today - TimeDelta::days(5);
    assert!(!text.contains(&format!("business_date=\"{file_day}\"")));
    db.drop().await;
}

#[tokio::test]
async fn maintain_purges_and_adds_partitions() {
    let Some(db) = Db::new().await else { return };
    for sql in [
        "INSERT INTO processed_events (event_id, content_sha256, outcome, processed_at) VALUES
            (gen_random_uuid(), decode(repeat('ab', 32), 'hex'), 'stored', now() - interval '15 days'),
            (gen_random_uuid(), decode(repeat('ab', 32), 'hex'), 'stored', now() - interval '13 days')",
        "INSERT INTO idempotency_keys (caller, route, key, request_sha256, created_at) VALUES
            ('ops', '/x', 'old', decode(repeat('ab', 32), 'hex'), now() - interval '8 days'),
            ('ops', '/x', 'new', decode(repeat('ab', 32), 'hex'), now())",
    ] {
        sqlx::query(sql).execute(&db.pool).await.unwrap();
    }
    let now = chrono::Utc::now();
    assert_eq!(
        recon::maintain::purge(&db.pool, now, 604_800)
            .await
            .unwrap(),
        (1, 1)
    );
    assert_eq!(
        recon::maintain::purge(&db.pool, now, 604_800)
            .await
            .unwrap(),
        (0, 0)
    );

    let made = recon::maintain::create_partitions(&db.pool, date(), 2)
        .await
        .unwrap();
    assert_eq!(
        made,
        [
            "transactions_p202701",
            "settlement_lines_p202701",
            "transactions_p202702",
            "settlement_lines_p202702"
        ]
    );
    assert!(
        recon::maintain::create_partitions(&db.pool, date(), 2)
            .await
            .unwrap()
            .is_empty()
    );
    // New rows route to their month; the current month stays in DEFAULT.
    for (id, day) in [("p-jan", "2027-01-15"), ("p-dec", "2026-12-08")] {
        sqlx::query(
            "INSERT INTO transaction_keys VALUES ($1, $2::date, decode(repeat('ab', 32), 'hex'))",
        )
        .bind(id)
        .bind(day)
        .execute(&db.pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO transactions (payment_id, event_id, event_type, amount_cents, currency, provider,
                 reference, merchant_id, occurred_at, business_date)
             VALUES ($1, gen_random_uuid(), 'payment.captured', 100, 'USD', 'CARD_PROCESSOR', 'R1', 'm',
                     $2::date, $2::date)",
        )
        .bind(id)
        .bind(day)
        .execute(&db.pool)
        .await
        .unwrap();
    }
    let homes: Vec<(String, String)> = sqlx::query_as(
        "SELECT payment_id, tableoid::regclass::text FROM transactions ORDER BY payment_id",
    )
    .fetch_all(&db.pool)
    .await
    .unwrap();
    assert_eq!(
        homes,
        [
            ("p-dec".to_owned(), "transactions_default".to_owned()),
            ("p-jan".to_owned(), "transactions_p202701".to_owned())
        ]
    );
    db.drop().await;
}
