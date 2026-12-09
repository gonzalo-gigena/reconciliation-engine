//! Internal ops HTTP API, `/api/v1` (docs/PLAN.md §5.2).
//!
//! Every request except `/healthz` and `/readyz` carries `Authorization: Bearer <token>`.
//! GETs need `read`; `POST /match-rules/...` needs `rules`; every other POST needs `write`.
//! Every POST needs an `Idempotency-Key` (see [`Idem`]). Errors use one envelope:
//! `{"error":{"code","message","details":[{field,code,message}]}}`.

use std::collections::HashMap;
use std::path::PathBuf;

use axum::body::{Body, Bytes};
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use chrono::{DateTime, NaiveDate, Utc};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use tokio::io::AsyncWriteExt;
use utoipa::{OpenApi, ToSchema};
use uuid::Uuid;

use crate::contract::ContractConfig;
use crate::ingest::{self, FileMeta, IngestError, Outcome};
use crate::runs;

pub const LEDGER_TOPIC: &str = "recon.ledger-adjustments";
/// `POST /files` limit (§5.2: `413` above 5 GB).
pub const MAX_UPLOAD_BYTES: u64 = 5 << 30;
/// An in-flight idempotency claim older than this was abandoned (crashed handler) and may be
/// taken over by a retry with the same body.
/// ponytail: fixed; a file upload slower than this could run twice (ingest dedupes by sha256).
const STALE_CLAIM_SECS: i64 = 900;

// ------------------------------------------------------------------------ state and auth

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Read,
    Write,
    Rules,
}

#[derive(Debug, Clone)]
pub struct Caller {
    pub name: String,
    pub roles: Vec<Role>,
}

#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub runs: runs::Settings,
    pub ingest: ingest::Settings,
    pub contract: ContractConfig,
    /// sha256(token) → caller.
    pub tokens: HashMap<[u8; 32], Caller>,
    pub idempotency_ttl_secs: i64,
    pub thresholds: crate::metrics::Thresholds,
}

/// `API_TOKENS`: comma-separated `caller:role+role:sha256-hex-of-token`, roles in
/// `read|write|rules`. Only hashes are configured, never tokens.
/// ponytail: static service tokens; OIDC JWT verification (§5.2) replaces this one function
/// and `authenticate` once an identity provider exists.
pub fn parse_tokens(s: &str) -> Result<HashMap<[u8; 32], Caller>, String> {
    let mut out = HashMap::new();
    for entry in s.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        let bad = || format!("API_TOKENS entry {entry:?}: want caller:role+role:sha256hex");
        let mut it = entry.split(':');
        let (Some(name), Some(roles), Some(hash), None) =
            (it.next(), it.next(), it.next(), it.next())
        else {
            return Err(bad());
        };
        if !crate::contract::is_valid_id(name) {
            return Err(bad());
        }
        let roles = roles
            .split('+')
            .map(|r| match r {
                "read" => Ok(Role::Read),
                "write" => Ok(Role::Write),
                "rules" => Ok(Role::Rules),
                _ => Err(bad()),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let hash = unhex32(hash).ok_or_else(bad)?;
        out.insert(
            hash,
            Caller {
                name: name.into(),
                roles,
            },
        );
    }
    if out.is_empty() {
        return Err("API_TOKENS must list at least one caller".into());
    }
    Ok(out)
}

fn unhex32(s: &str) -> Option<[u8; 32]> {
    let b = s.as_bytes();
    if b.len() != 64 {
        return None;
    }
    let mut out = [0_u8; 32];
    for (i, pair) in b.chunks(2).enumerate() {
        out[i] = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
    }
    Some(out)
}

async fn authenticate(
    State(st): State<AppState>,
    mut req: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or_else(|| {
            ApiError::new(
                StatusCode::UNAUTHORIZED,
                "unauthenticated",
                "bearer token required",
            )
        })?;
    // Lookup by hash: the comparison never touches the secret itself.
    let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    let caller = st.tokens.get(&digest).cloned().ok_or_else(|| {
        ApiError::new(StatusCode::UNAUTHORIZED, "unauthenticated", "unknown token")
    })?;
    let need = if req.method() == Method::GET {
        Role::Read
    } else if req.uri().path().starts_with("/match-rules") {
        // Paths here are relative to the /api/v1 nest.
        Role::Rules
    } else {
        Role::Write
    };
    if !caller.roles.contains(&need) {
        return Err(ApiError::new(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("requires role {need:?}"),
        ));
    }
    req.extensions_mut().insert(caller);
    Ok(next.run(req).await)
}

// ------------------------------------------------------------------------ errors

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ErrorDetail {
    pub field: String,
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
    pub details: Vec<ErrorDetail>,
}

#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct ErrorEnvelope {
    pub error: ErrorBody,
}

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub body: ErrorBody,
}

impl ApiError {
    fn new(status: StatusCode, code: &str, message: impl Into<String>) -> Self {
        Self {
            status,
            body: ErrorBody {
                code: code.into(),
                message: message.into(),
                details: Vec::new(),
            },
        }
    }

    fn field(mut self, field: &str, code: &str, message: impl Into<String>) -> Self {
        self.body.details.push(ErrorDetail {
            field: field.into(),
            code: code.into(),
            message: message.into(),
        });
        self
    }

    fn invalid(field: &str, message: impl Into<String>) -> Self {
        let m = message.into();
        Self::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_request",
            m.clone(),
        )
        .field(field, "invalid", m)
    }

    fn not_found() -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", "no such resource")
    }

    fn json(&self) -> Value {
        json!({ "error": self.body })
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(e: sqlx::Error) -> Self {
        eprintln!("api: database error: {e}");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "internal error",
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(self.json())).into_response()
    }
}

type ApiResult<T> = Result<T, ApiError>;

fn json_body<T: for<'de> Deserialize<'de>>(body: &Bytes) -> ApiResult<T> {
    serde_json::from_slice(body).map_err(|e| ApiError::invalid("body", e.to_string()))
}

fn query<T>(q: Result<Query<T>, axum::extract::rejection::QueryRejection>) -> ApiResult<T> {
    q.map(|Query(v)| v)
        .map_err(|e| ApiError::invalid("query", e.body_text()))
}

fn path<T>(p: Result<Path<T>, axum::extract::rejection::PathRejection>) -> ApiResult<T> {
    p.map(|Path(v)| v).map_err(|_| ApiError::not_found())
}

// ------------------------------------------------------------------------ idempotency (§5.2)

/// A successful write, or a stored 4xx, as replayed for the same key.
#[derive(Debug)]
struct Reply {
    status: StatusCode,
    location: Option<String>,
    body: Value,
}

impl Reply {
    fn new(status: StatusCode, body: impl Serialize) -> ApiResult<Self> {
        let body = serde_json::to_value(body).map_err(|e| {
            eprintln!("api: serialize: {e}");
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "internal error",
            )
        })?;
        Ok(Self {
            status,
            location: None,
            body,
        })
    }

    fn at(mut self, location: String) -> Self {
        self.location = Some(location);
        self
    }

    fn into_response(self, replayed: bool) -> Response {
        let mut r = (self.status, Json(self.body)).into_response();
        if let Some(l) = self.location.and_then(|l| HeaderValue::from_str(&l).ok()) {
            r.headers_mut().insert(header::LOCATION, l);
        }
        if replayed {
            r.headers_mut()
                .insert("idempotent-replayed", HeaderValue::from_static("true"));
        }
        r
    }
}

/// One claimed `(caller, route, key)`. Protocol:
/// 1. `key()` checks the header (`400 missing_idempotency_key`) before the body is read.
/// 2. `claim()` commits an in-flight row, or answers from the stored one: a different body is
///    `422 idempotency_key_reused`, an unfinished first request is `409 request_in_progress`,
///    a finished one is replayed. A row past `IDEMPOTENCY_TTL` is free again.
/// 3. The handler works in the returned transaction; `finish()` stores the response in that
///    same transaction, so the work and the stored response commit together. A 4xx is stored
///    (after a rollback of the work); a 5xx releases the claim so the client can retry.
struct Idem {
    caller: String,
    route: String,
    key: String,
    /// `UUIDv5(caller, route, key)`: the id a retried request gives downstream (§5.2).
    id: Uuid,
}

enum Claimed {
    Go(Idem, Transaction<'static, Postgres>),
    Replay(Response),
}

fn idem_key(headers: &HeaderMap) -> ApiResult<String> {
    let key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if key.is_empty() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "missing_idempotency_key",
            "Idempotency-Key header is required",
        ));
    }
    if key.len() > 255 {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_idempotency_key",
            "Idempotency-Key is at most 255 bytes",
        ));
    }
    Ok(key.into())
}

async fn claim(
    st: &AppState,
    caller: &Caller,
    route: &str,
    key: String,
    request_sha: [u8; 32],
) -> ApiResult<Claimed> {
    let mine: Option<bool> = sqlx::query_scalar(
        "INSERT INTO idempotency_keys (caller, route, key, request_sha256) VALUES ($1, $2, $3, $4)
         ON CONFLICT (caller, route, key) DO UPDATE
           SET request_sha256 = EXCLUDED.request_sha256, status_code = NULL, response = NULL,
               created_at = now()
           WHERE idempotency_keys.created_at < now() - make_interval(secs => $5)
              OR (idempotency_keys.status_code IS NULL
                  AND idempotency_keys.request_sha256 = EXCLUDED.request_sha256
                  AND idempotency_keys.created_at < now() - make_interval(secs => $6))
         RETURNING true",
    )
    .bind(&caller.name)
    .bind(route)
    .bind(&key)
    .bind(&request_sha[..])
    .bind(st.idempotency_ttl_secs)
    .bind(STALE_CLAIM_SECS)
    .fetch_optional(&st.pool)
    .await?;
    if mine.is_none() {
        let (sha, status, response): (Vec<u8>, Option<i16>, Option<Value>) = sqlx::query_as(
            "SELECT request_sha256, status_code, response FROM idempotency_keys
             WHERE caller = $1 AND route = $2 AND key = $3",
        )
        .bind(&caller.name)
        .bind(route)
        .bind(&key)
        .fetch_one(&st.pool)
        .await?;
        if sha != request_sha {
            return Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "idempotency_key_reused",
                "this Idempotency-Key was used with a different request body",
            ));
        }
        let (Some(code), Some(mut stored)) = (status, response) else {
            return Err(ApiError::new(
                StatusCode::CONFLICT,
                "request_in_progress",
                "a request with this Idempotency-Key is still in progress",
            ));
        };
        let status = u16::try_from(code)
            .ok()
            .and_then(|c| StatusCode::from_u16(c).ok())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let reply = Reply {
            status,
            location: stored
                .get("location")
                .and_then(Value::as_str)
                .map(String::from),
            body: stored
                .get_mut("body")
                .map(Value::take)
                .unwrap_or(Value::Null),
        };
        return Ok(Claimed::Replay(reply.into_response(true)));
    }
    let id = Uuid::new_v5(
        &Uuid::NAMESPACE_OID,
        format!("{}\0{route}\0{key}", caller.name).as_bytes(),
    );
    let idem = Idem {
        caller: caller.name.clone(),
        route: route.into(),
        key,
        id,
    };
    match st.pool.begin().await {
        Ok(tx) => Ok(Claimed::Go(idem, tx)),
        Err(e) => {
            idem.release(&st.pool).await;
            Err(e.into())
        }
    }
}

impl Idem {
    async fn store(&self, conn: &mut PgConnection, r: &Reply) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE idempotency_keys SET status_code = $4, response = $5
             WHERE caller = $1 AND route = $2 AND key = $3",
        )
        .bind(&self.caller)
        .bind(&self.route)
        .bind(&self.key)
        .bind(i16::try_from(r.status.as_u16()).unwrap_or(500))
        .bind(json!({ "location": r.location, "body": r.body }))
        .execute(conn)
        .await
        .map(drop)
    }

    async fn release(&self, pool: &PgPool) {
        let res = sqlx::query(
            "DELETE FROM idempotency_keys
             WHERE caller = $1 AND route = $2 AND key = $3 AND status_code IS NULL",
        )
        .bind(&self.caller)
        .bind(&self.route)
        .bind(&self.key)
        .execute(pool)
        .await;
        if let Err(e) = res {
            // The claim goes stale and a retry takes it over after STALE_CLAIM_SECS.
            eprintln!("api: releasing idempotency claim: {e}");
        }
    }

    async fn finish(
        self,
        pool: &PgPool,
        mut tx: Transaction<'static, Postgres>,
        res: ApiResult<Reply>,
    ) -> ApiResult<Response> {
        match res {
            Ok(r) => {
                let stored = match self.store(&mut tx, &r).await {
                    Ok(()) => tx.commit().await,
                    Err(e) => Err(e),
                };
                if let Err(e) = stored {
                    self.release(pool).await;
                    return Err(e.into());
                }
                Ok(r.into_response(false))
            }
            Err(e) if e.status.is_client_error() => {
                drop(tx); // roll back the handler's work, keep the answer
                let r = Reply {
                    status: e.status,
                    location: None,
                    body: e.json(),
                };
                let mut conn = pool.acquire().await?;
                if let Err(err) = self.store(&mut conn, &r).await {
                    self.release(pool).await;
                    return Err(err.into());
                }
                Err(e)
            }
            Err(e) => {
                drop(tx);
                self.release(pool).await;
                Err(e)
            }
        }
    }
}

// ------------------------------------------------------------------------ router

#[derive(OpenApi)]
#[openapi(
    info(title = "recon ops API", version = "1"),
    paths(
        upload_file,
        get_file,
        create_run,
        get_run,
        list_exceptions,
        get_exception,
        resolve_exception,
        list_rules,
        create_rule_version,
        healthz,
        readyz,
        metrics
    ),
    components(schemas(ErrorEnvelope))
)]
pub struct ApiDoc;

pub fn router(st: AppState) -> Router {
    let api = Router::new()
        .route("/files", post(upload_file))
        .route("/files/{id}", get(get_file))
        .route("/reconciliation-runs", post(create_run))
        .route("/reconciliation-runs/{id}", get(get_run))
        .route("/exceptions", get(list_exceptions))
        .route("/exceptions/{id}", get(get_exception))
        .route("/exceptions/{id}/resolutions", post(resolve_exception))
        .route("/match-rules", get(list_rules))
        .route("/match-rules/{id}/versions", post(create_rule_version))
        .route("/openapi.json", get(openapi))
        .layer(middleware::from_fn_with_state(st.clone(), authenticate));
    Router::new()
        .nest("/api/v1", api)
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .with_state(st)
}

async fn openapi() -> Json<utoipa::openapi::OpenApi> {
    Json(ApiDoc::openapi())
}

#[utoipa::path(get, path = "/healthz", responses((status = 200, description = "Process is up")))]
async fn healthz() -> &'static str {
    "ok"
}

/// Ready when Postgres answers.
/// ponytail: the API process never talks to Kafka (writes go through the outbox), so only
/// Postgres is checked here; the relay and consumer report broker health in Phase 6 metrics.
#[utoipa::path(get, path = "/readyz", responses(
    (status = 200, description = "Postgres reachable"),
    (status = 503, description = "Postgres unreachable")))]
async fn readyz(State(st): State<AppState>) -> StatusCode {
    match sqlx::query("SELECT 1").execute(&st.pool).await {
        Ok(_) => StatusCode::OK,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}

/// Prometheus scrape: system-wide numbers read from Postgres, plus firing alerts.
/// Unauthenticated like the health checks: scrapers sit on the internal network.
#[utoipa::path(get, path = "/metrics", responses(
    (status = 200, description = "Prometheus text format", content_type = "text/plain")))]
async fn metrics(State(st): State<AppState>) -> ApiResult<Response> {
    let snap = crate::metrics::snapshot(&st.pool, &st.thresholds).await?;
    let alerts = crate::metrics::alerts(&snap, &st.thresholds);
    let body = crate::metrics::render(&snap, &alerts);
    Ok(([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], body).into_response())
}

// ------------------------------------------------------------------------ files

#[derive(Debug, Deserialize, ToSchema, utoipa::IntoParams)]
pub struct UploadParams {
    pub provider: String,
    /// The file's `txn_date`, `YYYY-MM-DD`.
    pub date: NaiveDate,
    /// `settlement` or `deposit`.
    pub kind: String,
    pub revision: i32,
}

#[derive(Debug, Serialize, ToSchema, sqlx::FromRow)]
pub struct RejectedLineView {
    pub line_no: i32,
    pub reason_code: String,
}

#[derive(Debug, Serialize, ToSchema, sqlx::FromRow)]
pub struct FileView {
    pub id: i64,
    pub provider: String,
    pub txn_date: NaiveDate,
    pub file_kind: String,
    pub revision: i32,
    pub status: String,
    pub reject_reason: Option<String>,
    pub last_line_done: i32,
    pub superseded_by: Option<i64>,
    pub received_at: DateTime<Utc>,
    pub data_lines: i64,
    pub rejected_count: i64,
    #[sqlx(skip)]
    /// The first 100 rejected lines.
    pub rejected_lines: Vec<RejectedLineView>,
}

/// Deletes the upload's temporary copy however the request ends.
struct TempFile(PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Upload a provider file: the body is the file's raw bytes. Loads it before answering.
/// ponytail: synchronous load (~20 s for 1 M lines at the §2 target); return 202 and load in
/// the background if callers time out.
#[utoipa::path(post, path = "/api/v1/files", params(UploadParams),
    request_body(content = Vec<u8>, content_type = "application/octet-stream"),
    responses(
        (status = 201, body = FileView, description = "Loaded"),
        (status = 409, body = ErrorEnvelope, description = "duplicate_file, revision_conflict, load_in_progress"),
        (status = 413, body = ErrorEnvelope, description = "Larger than 5 GB"),
        (status = 422, body = ErrorEnvelope, description = "Rejected file (reason as code, e.g. trailer_amount_mismatch) or invalid parameters")))]
async fn upload_file(
    State(st): State<AppState>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    q: Result<Query<UploadParams>, axum::extract::rejection::QueryRejection>,
    body: Body,
) -> ApiResult<Response> {
    let key = idem_key(&headers)?;
    let p = query(q)?;
    if !st.contract.providers.contains(&p.provider) {
        return Err(ApiError::invalid("provider", "unknown provider"));
    }
    if p.kind != "settlement" && p.kind != "deposit" {
        return Err(ApiError::invalid("kind", "settlement or deposit"));
    }
    if p.revision < 1 {
        return Err(ApiError::invalid("revision", "must be >= 1"));
    }

    tokio::fs::create_dir_all(&st.ingest.raw_dir)
        .await
        .map_err(io_err)?;
    let tmp = TempFile(
        st.ingest
            .raw_dir
            .join(format!(".upload-{}", Uuid::now_v7())),
    );
    let mut out = tokio::fs::File::create(&tmp.0).await.map_err(io_err)?;
    let mut hasher = Sha256::new();
    let mut size: u64 = 0;
    let mut stream = body.into_data_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| ApiError::invalid("body", e.to_string()))?;
        size = size.saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
        if size > MAX_UPLOAD_BYTES {
            return Err(ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "file_too_large",
                "files are at most 5 GB",
            ));
        }
        hasher.update(&chunk);
        out.write_all(&chunk).await.map_err(io_err)?;
    }
    out.flush().await.map_err(io_err)?;
    drop(out);
    let file_sha: [u8; 32] = hasher.finalize().into();
    let request_sha: [u8; 32] = Sha256::new()
        .chain_update(format!(
            "{}\0{}\0{}\0{}\0",
            p.provider, p.date, p.kind, p.revision
        ))
        .chain_update(file_sha)
        .finalize()
        .into();

    let (idem, tx) = match claim(&st, &caller, "/files", key, request_sha).await? {
        Claimed::Replay(r) => return Ok(r),
        Claimed::Go(i, tx) => (i, tx),
    };
    let meta = FileMeta {
        provider: p.provider,
        txn_date: p.date,
        file_kind: p.kind,
        revision: p.revision,
    };
    // ingest commits chunk by chunk on its own; only the stored response rides in `tx`.
    let res = async {
        let out = ingest::ingest(&st.pool, &tmp.0, &meta, &st.ingest)
            .await
            .map_err(ingest_err)?;
        let id = match out {
            Outcome::Loaded { file_id, .. } => file_id,
            Outcome::Rejected {
                file_id, reason, ..
            } => {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    reason,
                    format!("file {file_id} was rejected: {reason}"),
                )
                .field("file_id", reason, file_id.to_string()));
            }
            Outcome::Paused { file_id, .. } => {
                return Err(ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal",
                    format!("file {file_id} load paused"),
                ));
            }
        };
        let view = file_view(&st.pool, id)
            .await?
            .ok_or_else(ApiError::not_found)?;
        Ok(Reply::new(StatusCode::CREATED, view)?.at(format!("/api/v1/files/{id}")))
    }
    .await;
    idem.finish(&st.pool, tx, res).await
}

fn io_err(e: std::io::Error) -> ApiError {
    eprintln!("api: io: {e}");
    ApiError::new(
        StatusCode::INTERNAL_SERVER_ERROR,
        "internal",
        "internal error",
    )
}

fn ingest_err(e: IngestError) -> ApiError {
    match e {
        IngestError::DuplicateFile(id) => ApiError::new(
            StatusCode::CONFLICT,
            "duplicate_file",
            e.to_string(),
        )
        .field("file_id", "duplicate_file", id.to_string()),
        IngestError::RevisionConflict(id) => ApiError::new(
            StatusCode::CONFLICT,
            "revision_conflict",
            e.to_string(),
        )
        .field("file_id", "revision_conflict", id.to_string()),
        IngestError::ConcurrentLoad(_) => {
            ApiError::new(StatusCode::CONFLICT, "load_in_progress", e.to_string())
        }
        IngestError::UnsupportedProvider(_) => ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported_provider",
            e.to_string(),
        ),
        IngestError::TooManyLines | IngestError::Money(_) => ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_file",
            e.to_string(),
        ),
        IngestError::Io(e) => io_err(e),
        IngestError::Db(e) => e.into(),
    }
}

async fn file_view(pool: &PgPool, id: i64) -> Result<Option<FileView>, sqlx::Error> {
    let Some(mut f) = sqlx::query_as::<_, FileView>(
        "SELECT id, provider, txn_date, file_kind, revision, status, reject_reason, last_line_done,
                superseded_by, received_at,
                (SELECT count(*) FROM settlement_lines WHERE file_id = $1) AS data_lines,
                (SELECT count(*) FROM rejected_lines WHERE file_id = $1) AS rejected_count
         FROM source_files WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };
    f.rejected_lines = sqlx::query_as(
        "SELECT line_no, reason_code FROM rejected_lines WHERE file_id = $1 ORDER BY line_no LIMIT 100",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;
    Ok(Some(f))
}

#[utoipa::path(get, path = "/api/v1/files/{id}", params(("id" = i64, Path)), responses(
    (status = 200, body = FileView), (status = 404, body = ErrorEnvelope)))]
async fn get_file(
    State(st): State<AppState>,
    p: Result<Path<i64>, axum::extract::rejection::PathRejection>,
) -> ApiResult<Json<FileView>> {
    let id = path(p)?;
    file_view(&st.pool, id)
        .await?
        .map(Json)
        .ok_or_else(ApiError::not_found)
}

// ------------------------------------------------------------------------ runs

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct RunRequest {
    pub provider: String,
    pub business_date: NaiveDate,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct RunQueued {
    pub run_id: i64,
    /// False when the group's inputs and rules already had a run (same run key).
    pub newly_queued: bool,
}

#[derive(Debug, Serialize, ToSchema, sqlx::FromRow)]
pub struct RunView {
    pub run_id: i64,
    pub provider: String,
    pub business_date: NaiveDate,
    pub ruleset_version: i32,
    pub status: String,
    pub superseded_by: Option<i64>,
    pub created_at: DateTime<Utc>,
    pub matches: i64,
    pub matched_payments: i64,
    pub transactions: i64,
    /// matched_payments / transactions in basis points; null without transactions.
    #[sqlx(skip)]
    pub match_rate_bps: Option<i64>,
    pub open_exceptions: i64,
    pub exceptions: i64,
    #[sqlx(skip)]
    pub rules: Vec<RuleUsed>,
}

#[derive(Debug, Serialize, ToSchema, sqlx::FromRow)]
pub struct RuleUsed {
    pub rule_id: String,
    pub version: i32,
    pub matches: i64,
}

/// Queue a run of `(provider, business_date)`. The same run key returns the existing run.
#[utoipa::path(post, path = "/api/v1/reconciliation-runs", request_body = RunRequest, responses(
    (status = 202, body = RunQueued),
    (status = 409, body = ErrorEnvelope, description = "group_closed"),
    (status = 422, body = ErrorEnvelope, description = "not_eligible (detail says why), invalid_request")))]
async fn create_run(
    State(st): State<AppState>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    body: Bytes,
) -> ApiResult<Response> {
    let key = idem_key(&headers)?;
    let req: RunRequest = json_body(&body)?;
    if !st.contract.providers.contains(&req.provider) {
        return Err(ApiError::invalid("provider", "unknown provider"));
    }
    let sha: [u8; 32] = Sha256::digest(&body).into();
    let (idem, mut tx) = match claim(&st, &caller, "/reconciliation-runs", key, sha).await? {
        Claimed::Replay(r) => return Ok(r),
        Claimed::Go(i, tx) => (i, tx),
    };
    let res = async {
        if let Err(why) =
            runs::eligible(&st.pool, &st.runs, &req.provider, req.business_date).await?
        {
            return Err(if why == "group_closed" {
                ApiError::new(
                    StatusCode::CONFLICT,
                    "group_closed",
                    "the group is closed; late data takes the late_event path",
                )
            } else {
                ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "not_eligible",
                    format!("group is not eligible: {why}"),
                )
                .field("group", why, "see docs/PLAN.md §3.5")
            });
        }
        queued(&mut tx, &req.provider, req.business_date).await
    }
    .await;
    idem.finish(&st.pool, tx, res).await
}

async fn queued(conn: &mut PgConnection, provider: &str, date: NaiveDate) -> ApiResult<Reply> {
    let Some((run_id, newly_queued)) = runs::queue_or_existing(conn, provider, date).await? else {
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "no_rules",
            "the provider has no match rules",
        ));
    };
    Ok(Reply::new(
        StatusCode::ACCEPTED,
        RunQueued {
            run_id,
            newly_queued,
        },
    )?
    .at(format!("/api/v1/reconciliation-runs/{run_id}")))
}

#[utoipa::path(get, path = "/api/v1/reconciliation-runs/{id}", params(("id" = i64, Path)), responses(
    (status = 200, body = RunView), (status = 404, body = ErrorEnvelope)))]
async fn get_run(
    State(st): State<AppState>,
    p: Result<Path<i64>, axum::extract::rejection::PathRejection>,
) -> ApiResult<Json<RunView>> {
    let id = path(p)?;
    let Some(mut r) = sqlx::query_as::<_, RunView>(
        "SELECT r.run_id, r.provider, r.business_date, r.ruleset_version, r.status, r.superseded_by,
                r.created_at,
                (SELECT count(*) FROM matches WHERE run_id = r.run_id) AS matches,
                (SELECT count(*) FROM match_items mi JOIN matches m ON m.match_id = mi.match_id
                 WHERE m.run_id = r.run_id AND mi.payment_id IS NOT NULL) AS matched_payments,
                (SELECT count(*) FROM transactions
                 WHERE provider = r.provider AND business_date = r.business_date) AS transactions,
                (SELECT count(*) FROM exceptions WHERE run_id = r.run_id AND status = 'open') AS open_exceptions,
                (SELECT count(*) FROM exceptions WHERE run_id = r.run_id) AS exceptions
         FROM runs r WHERE r.run_id = $1",
    )
    .bind(id)
    .fetch_optional(&st.pool)
    .await?
    else {
        return Err(ApiError::not_found());
    };
    r.match_rate_bps =
        (r.transactions > 0).then(|| r.matched_payments.saturating_mul(10_000) / r.transactions);
    r.rules = sqlx::query_as(
        "SELECT rule_id, rule_version AS version, count(*) AS matches FROM matches
         WHERE run_id = $1 GROUP BY 1, 2 ORDER BY 1, 2",
    )
    .bind(id)
    .fetch_all(&st.pool)
    .await?;
    Ok(Json(r))
}

// ------------------------------------------------------------------------ exceptions

#[derive(Debug, Deserialize, utoipa::IntoParams)]
pub struct ExceptionFilter {
    pub provider: Option<String>,
    pub business_date: Option<NaiveDate>,
    pub category: Option<String>,
    pub status: Option<String>,
    /// `next_cursor` of the previous page.
    pub cursor: Option<i64>,
    /// 1..=500, default 100.
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema, sqlx::FromRow)]
pub struct ExceptionView {
    pub exception_id: i64,
    pub run_id: Option<i64>,
    pub category: String,
    pub provider: String,
    pub business_date: NaiveDate,
    pub original_date: Option<NaiveDate>,
    pub payment_id: Option<String>,
    pub line_id: Option<i64>,
    pub file_id: Option<i64>,
    pub file_line_no: Option<i32>,
    /// provider − internal, signed (§5.2).
    pub difference_cents: i64,
    pub status: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ExceptionPage {
    pub items: Vec<ExceptionView>,
    pub next_cursor: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema, sqlx::FromRow)]
pub struct HistoryEntry {
    pub status: String,
    pub actor: String,
    pub note: Option<String>,
    pub at: DateTime<Utc>,
}

#[derive(Debug, Serialize, ToSchema, sqlx::FromRow)]
pub struct AdjustmentView {
    pub adjustment_id: Uuid,
    pub amount_cents: i64,
    pub currency: String,
    pub debit_account: String,
    pub credit_account: String,
    pub reason_code: String,
    pub actor: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ExceptionDetail {
    #[serde(flatten)]
    pub exception: ExceptionView,
    /// |difference| − Σ adjustments.
    pub remaining_cents: i64,
    pub history: Vec<HistoryEntry>,
    pub adjustments: Vec<AdjustmentView>,
}

const EXCEPTION_COLS: &str =
    "exception_id, run_id, category, provider, business_date, original_date,
    payment_id, line_id, file_id, file_line_no, difference_cents, status, created_at";

#[utoipa::path(get, path = "/api/v1/exceptions", params(ExceptionFilter), responses(
    (status = 200, body = ExceptionPage), (status = 422, body = ErrorEnvelope)))]
async fn list_exceptions(
    State(st): State<AppState>,
    q: Result<Query<ExceptionFilter>, axum::extract::rejection::QueryRejection>,
) -> ApiResult<Json<ExceptionPage>> {
    let f = query(q)?;
    let limit = f.limit.unwrap_or(100);
    if !(1..=500).contains(&limit) {
        return Err(ApiError::invalid("limit", "must be 1..=500"));
    }
    let items: Vec<ExceptionView> = sqlx::query_as(&format!(
        "SELECT {EXCEPTION_COLS} FROM exceptions
         WHERE ($1::text IS NULL OR provider = $1) AND ($2::date IS NULL OR business_date = $2)
           AND ($3::text IS NULL OR category = $3) AND ($4::text IS NULL OR status = $4)
           AND exception_id > $5
         ORDER BY exception_id LIMIT $6"
    ))
    .bind(&f.provider)
    .bind(f.business_date)
    .bind(&f.category)
    .bind(&f.status)
    .bind(f.cursor.unwrap_or(0))
    .bind(limit)
    .fetch_all(&st.pool)
    .await?;
    let full = i64::try_from(items.len()).is_ok_and(|n| n == limit);
    let next_cursor = items.last().filter(|_| full).map(|e| e.exception_id);
    Ok(Json(ExceptionPage { items, next_cursor }))
}

async fn exception_detail(pool: &PgPool, id: i64) -> Result<Option<ExceptionDetail>, sqlx::Error> {
    let Some(exception) = sqlx::query_as::<_, ExceptionView>(&format!(
        "SELECT {EXCEPTION_COLS} FROM exceptions WHERE exception_id = $1"
    ))
    .bind(id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };
    let history = sqlx::query_as(
        "SELECT status, actor, note, at FROM exception_events WHERE exception_id = $1 ORDER BY at, ctid",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;
    let adjustments: Vec<AdjustmentView> = sqlx::query_as(
        "SELECT adjustment_id, amount_cents, currency::text AS currency, debit_account, credit_account,
                reason_code, actor, created_at
         FROM adjustments WHERE exception_id = $1 ORDER BY created_at, adjustment_id",
    )
    .bind(id)
    .fetch_all(pool)
    .await?;
    let adjusted = adjustments
        .iter()
        .fold(0_i64, |a, x| a.saturating_add(x.amount_cents));
    Ok(Some(ExceptionDetail {
        remaining_cents: exception
            .difference_cents
            .saturating_abs()
            .saturating_sub(adjusted),
        exception,
        history,
        adjustments,
    }))
}

#[utoipa::path(get, path = "/api/v1/exceptions/{id}", params(("id" = i64, Path)), responses(
    (status = 200, body = ExceptionDetail), (status = 404, body = ErrorEnvelope)))]
async fn get_exception(
    State(st): State<AppState>,
    p: Result<Path<i64>, axum::extract::rejection::PathRejection>,
) -> ApiResult<Json<ExceptionDetail>> {
    let id = path(p)?;
    exception_detail(&st.pool, id)
        .await?
        .map(Json)
        .ok_or_else(ApiError::not_found)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, ToSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// Post a ledger adjustment of `amount_cents`; resolves the exception at remaining 0.
    Adjust,
    /// Accept the difference as is.
    Accept,
    /// Queue a run of the exception's group with the current rules; the exception stays open
    /// until that run replaces it.
    Rematch,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ResolutionRequest {
    pub action: Action,
    pub amount_cents: Option<i64>,
    pub reason_code: String,
    pub note: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ResolutionView {
    pub exception_id: i64,
    pub action: Action,
    pub status: String,
    pub remaining_cents: i64,
    pub adjustment_id: Option<Uuid>,
    pub run_id: Option<i64>,
}

/// Resolve an exception (§5.2 rules for `adjust`).
#[utoipa::path(post, path = "/api/v1/exceptions/{id}/resolutions", params(("id" = i64, Path)),
    request_body = ResolutionRequest, responses(
    (status = 201, body = ResolutionView),
    (status = 404, body = ErrorEnvelope),
    (status = 409, body = ErrorEnvelope, description = "already_resolved, group_closed (rematch)"),
    (status = 422, body = ErrorEnvelope, description = "amount_exceeds_remaining, invalid_request")))]
async fn resolve_exception(
    State(st): State<AppState>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    p: Result<Path<i64>, axum::extract::rejection::PathRejection>,
    body: Bytes,
) -> ApiResult<Response> {
    let id = path(p)?;
    let key = idem_key(&headers)?;
    let req: ResolutionRequest = json_body(&body)?;
    if req.reason_code.is_empty() || req.reason_code.len() > 64 {
        return Err(ApiError::invalid("reason_code", "1..=64 characters"));
    }
    if req.note.as_ref().is_some_and(|n| n.len() > 2000) {
        return Err(ApiError::invalid("note", "at most 2000 characters"));
    }
    if (req.action == Action::Adjust) != req.amount_cents.is_some() {
        return Err(ApiError::invalid(
            "amount_cents",
            "required for adjust, and only for adjust",
        ));
    }
    let sha: [u8; 32] = Sha256::digest(&body).into();
    let route = format!("/exceptions/{id}/resolutions");
    let (idem, mut tx) = match claim(&st, &caller, &route, key, sha).await? {
        Claimed::Replay(r) => return Ok(r),
        Claimed::Go(i, tx) => (i, tx),
    };
    let res = resolve(&st, &mut tx, &caller, id, &req, idem.id).await;
    idem.finish(&st.pool, tx, res).await
}

async fn resolve(
    st: &AppState,
    tx: &mut PgConnection,
    caller: &Caller,
    id: i64,
    req: &ResolutionRequest,
    adjustment_id: Uuid,
) -> ApiResult<Reply> {
    // The row lock serializes resolutions of one exception: two partial adjustments can't
    // both pass the remaining-amount check (§5.2). The sum is a separate statement so it reads
    // a snapshot taken after the lock was granted (READ COMMITTED), not before the wait.
    let row: Option<(String, String, NaiveDate, i64)> = sqlx::query_as(
        "SELECT status, provider, business_date, difference_cents
         FROM exceptions WHERE exception_id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((status, provider, date, diff)) = row else {
        return Err(ApiError::not_found());
    };
    let adjusted: i64 = sqlx::query_scalar(
        "SELECT coalesce(sum(amount_cents), 0)::bigint FROM adjustments WHERE exception_id = $1",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    if status != "open" {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "already_resolved",
            format!("exception is {status}"),
        ));
    }
    let remaining = diff.saturating_abs().saturating_sub(adjusted);
    let mut view = ResolutionView {
        exception_id: id,
        action: req.action,
        status: "open".into(),
        remaining_cents: remaining,
        adjustment_id: None,
        run_id: None,
    };
    let event = |status: &str| {
        sqlx::query(
            "INSERT INTO exception_events (exception_id, status, actor, note) VALUES ($1, $2, $3, $4)",
        )
        .bind(id)
        .bind(status.to_owned())
        .bind(caller.name.clone())
        .bind(match &req.note {
            Some(n) => format!("{}: {n}", req.reason_code),
            None => req.reason_code.clone(),
        })
    };
    let set_status = |status: &str| {
        sqlx::query("UPDATE exceptions SET status = $2 WHERE exception_id = $1")
            .bind(id)
            .bind(status.to_owned())
    };
    match req.action {
        Action::Adjust => {
            let amount = req.amount_cents.unwrap_or(0);
            if amount < 1 || amount > remaining {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "amount_exceeds_remaining",
                    format!("amount must be 1..={remaining}"),
                )
                .field(
                    "amount_cents",
                    "amount_exceeds_remaining",
                    format!("remaining is {remaining}"),
                ));
            }
            // Accounts come from the sign of the difference, never from the request (§5.2).
            // Provider has more than we booked (+): debit the provider's clearing account.
            let clearing = format!("provider_clearing:{provider}");
            let suspense = "recon_suspense".to_owned();
            let (debit, credit) = if diff > 0 {
                (clearing, suspense)
            } else {
                (suspense, clearing)
            };
            let currency = st
                .contract
                .allowed_currencies
                .first()
                .cloned()
                .unwrap_or_else(|| "USD".into());
            sqlx::query(
                "INSERT INTO adjustments (adjustment_id, exception_id, amount_cents, currency,
                     debit_account, credit_account, reason_code, actor)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
            )
            .bind(adjustment_id)
            .bind(id)
            .bind(amount)
            .bind(&currency)
            .bind(&debit)
            .bind(&credit)
            .bind(&req.reason_code)
            .bind(&caller.name)
            .execute(&mut *tx)
            .await?;
            let payload = json!({
                "adjustment_id": adjustment_id,
                "exception_id": id,
                "debit_account": debit,
                "credit_account": credit,
                "amount_cents": amount,
                "currency": currency,
                "reason_code": req.reason_code,
                "rule_id": null,
                "rule_version": null,
            });
            sqlx::query("INSERT INTO outbox (topic, msg_key, payload) VALUES ($1, $2, $3)")
                .bind(LEDGER_TOPIC)
                .bind(id.to_string())
                .bind(payload)
                .execute(&mut *tx)
                .await?;
            view.remaining_cents = remaining - amount;
            view.adjustment_id = Some(adjustment_id);
            if view.remaining_cents == 0 {
                view.status = "resolved".into();
                set_status("resolved").execute(&mut *tx).await?;
                event("resolved").execute(&mut *tx).await?;
            } else {
                event("adjusted").execute(&mut *tx).await?;
            }
        }
        Action::Accept => {
            view.status = "accepted".into();
            set_status("accepted").execute(&mut *tx).await?;
            event("accepted").execute(&mut *tx).await?;
        }
        Action::Rematch => {
            let closed: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM day_closures WHERE provider = $1 AND business_date = $2)",
            )
            .bind(&provider)
            .bind(date)
            .fetch_one(&mut *tx)
            .await?;
            if closed {
                return Err(ApiError::new(
                    StatusCode::CONFLICT,
                    "group_closed",
                    "the group is closed; adjust or accept instead",
                ));
            }
            let Some((run_id, _)) = runs::queue_or_existing(&mut *tx, &provider, date).await?
            else {
                return Err(ApiError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "no_rules",
                    "the provider has no match rules",
                ));
            };
            view.run_id = Some(run_id);
            event("rematch_requested").execute(&mut *tx).await?;
        }
    }
    Ok(Reply::new(StatusCode::CREATED, view)?.at(format!("/api/v1/exceptions/{id}")))
}

// ------------------------------------------------------------------------ match rules

#[derive(Debug, Serialize, ToSchema, sqlx::FromRow)]
pub struct RuleView {
    pub rule_id: String,
    pub version: i32,
    pub provider: String,
    pub round: i16,
    #[schema(value_type = Object)]
    pub params: Value,
    pub active_from: DateTime<Utc>,
    pub created_by: String,
    /// The highest version of this rule: the one new runs use.
    pub latest: bool,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct RuleVersionRequest {
    /// Round 1–3: `{"window_days": 0..=7}`. Round 4: `{}`.
    #[schema(value_type = Object)]
    pub params: Value,
}

const RULE_COLS: &str = "rule_id, version, provider, round, params, active_from, created_by,
    version = max(version) OVER (PARTITION BY rule_id) AS latest";

#[utoipa::path(get, path = "/api/v1/match-rules", responses((status = 200, body = Vec<RuleView>)))]
async fn list_rules(State(st): State<AppState>) -> ApiResult<Json<Vec<RuleView>>> {
    Ok(Json(
        sqlx::query_as(&format!(
            "SELECT {RULE_COLS} FROM match_rules ORDER BY provider, round, rule_id, version"
        ))
        .fetch_all(&st.pool)
        .await?,
    ))
}

/// Append a new version of a rule (needs role `rules`). Open groups re-run with it.
#[utoipa::path(post, path = "/api/v1/match-rules/{id}/versions", params(("id" = String, Path)),
    request_body = RuleVersionRequest, responses(
    (status = 201, body = RuleView),
    (status = 404, body = ErrorEnvelope),
    (status = 422, body = ErrorEnvelope, description = "invalid_params")))]
async fn create_rule_version(
    State(st): State<AppState>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    p: Result<Path<String>, axum::extract::rejection::PathRejection>,
    body: Bytes,
) -> ApiResult<Response> {
    let rule_id = path(p)?;
    let key = idem_key(&headers)?;
    let req: RuleVersionRequest = json_body(&body)?;
    let sha: [u8; 32] = Sha256::digest(&body).into();
    let route = format!("/match-rules/{rule_id}/versions");
    let (idem, mut tx) = match claim(&st, &caller, &route, key, sha).await? {
        Claimed::Replay(r) => return Ok(r),
        Claimed::Go(i, tx) => (i, tx),
    };
    let res = async {
        // Locking the latest row serializes concurrent version bumps of one rule.
        let latest: Option<(i32, String, i16)> = sqlx::query_as(
            "SELECT version, provider, round FROM match_rules WHERE rule_id = $1
             ORDER BY version DESC LIMIT 1 FOR UPDATE",
        )
        .bind(&rule_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((_, provider, round)) = latest else {
            return Err(ApiError::not_found());
        };
        // Read the version after the lock: a bump we waited on is visible only to a new
        // statement (READ COMMITTED).
        let version: i32 =
            sqlx::query_scalar("SELECT max(version) FROM match_rules WHERE rule_id = $1")
                .bind(&rule_id)
                .fetch_one(&mut *tx)
                .await?;
        runs::rule_kind(round, &req.params).map_err(|why| {
            ApiError::new(StatusCode::UNPROCESSABLE_ENTITY, "invalid_params", why).field(
                "params",
                "invalid_params",
                why,
            )
        })?;
        let row: RuleView = sqlx::query_as(&format!(
            "WITH ins AS (
                 INSERT INTO match_rules (rule_id, version, provider, round, params, created_by)
                 VALUES ($1, $2, $3, $4, $5, $6) RETURNING *)
             SELECT {} FROM ins",
            RULE_COLS.replace(
                "version = max(version) OVER (PARTITION BY rule_id) AS latest",
                "true AS latest"
            )
        ))
        .bind(&rule_id)
        .bind(version + 1)
        .bind(&provider)
        .bind(round)
        .bind(&req.params)
        .bind(&caller.name)
        .fetch_one(&mut *tx)
        .await?;
        Reply::new(StatusCode::CREATED, row)
    }
    .await;
    idem.finish(&st.pool, tx, res).await
}
