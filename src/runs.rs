//! Matching work queue (docs/PLAN.md §3.5, §5.1 "Matching work queue", §5.2 re-run rule).
//!
//! `schedule` queues a run for each group that is eligible. Workers `claim` a run with a lease
//! and a fencing token, `renew` the lease while matching, and `execute` writes every result in
//! one transaction that first checks the token is still theirs, so a zombie's commit fails.
//! A new run of a group supersedes the previous one atomically. `close_day` makes a group final.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{NaiveDate, TimeDelta, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, PgPool};
use thiserror::Error;

use crate::consumer::EVENTS_TOPIC;
use crate::matcher::{self, Line, LineKind, Rule, RuleKind, RuleRef, Txn};
use crate::money::{Cents, MoneyError};

pub const DAY_CLOSED_TOPIC: &str = "recon.day-closed";

#[derive(Debug, Clone)]
pub struct Settings {
    /// Partitions of `payments.events` (§2: 24). Every one must be past the group (§3.5.2).
    pub partitions: i64,
    /// `RUN_GRACE`: how far past the end of day D every watermark must be.
    pub grace: TimeDelta,
    pub lease: TimeDelta,
}

impl Settings {
    pub fn defaults() -> Self {
        Self {
            partitions: 24,
            grace: TimeDelta::hours(1),
            lease: TimeDelta::seconds(30),
        }
    }
}

#[derive(Debug, Error)]
pub enum RunError {
    /// The lease was lost: another worker holds the run now. Nothing was written.
    #[error("run {0} is no longer ours (fencing token moved)")]
    Fenced(i64),
    #[error("rule {0}: {1}")]
    BadRule(String, &'static str),
    #[error(transparent)]
    Money(#[from] MoneyError),
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    pub run_id: i64,
    pub provider: String,
    pub business_date: NaiveDate,
    pub ruleset_version: i32,
    pub token: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Finished {
    Done {
        matches: usize,
        exceptions: usize,
    },
    /// A newer run of the same group finished first; this one wrote nothing.
    Superseded,
    /// The group was closed meanwhile (§3.4); this one wrote nothing.
    GroupClosed,
}

// ------------------------------------------------------------------------ queueing

/// Ruleset version of a provider: its number of rule rows (append-only, so it only grows).
/// ponytail: a count, not a ruleset table; add one if rules ever get deleted or edited in place.
async fn ruleset_version(conn: &mut PgConnection, provider: &str) -> Result<i32, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*)::int FROM match_rules WHERE provider = $1")
        .bind(provider)
        .fetch_one(conn)
        .await
}

/// Fingerprint of a group's inputs (§5.2): loaded file hashes, then transaction count and sum.
async fn fingerprint(
    conn: &mut PgConnection,
    provider: &str,
    date: NaiveDate,
) -> Result<[u8; 32], sqlx::Error> {
    let text: String = sqlx::query_scalar(
        "SELECT (SELECT coalesce(string_agg(encode(sha256, 'hex'), ',' ORDER BY file_kind, id), '')
                 FROM source_files WHERE provider = $1 AND txn_date = $2 AND status = 'loaded')
             || '|' ||
                (SELECT count(*) || ':' || coalesce(sum(amount_cents), 0)
                 FROM transactions WHERE provider = $1 AND business_date = $2)",
    )
    .bind(provider)
    .bind(date)
    .fetch_one(conn)
    .await?;
    Ok(Sha256::digest(text).into())
}

/// Queues a run for the group's current inputs. Same key as an existing run → `None`.
/// Also `None` for a provider without rules.
pub async fn queue(
    conn: &mut PgConnection,
    provider: &str,
    date: NaiveDate,
) -> Result<Option<i64>, sqlx::Error> {
    Ok(queue_or_existing(conn, provider, date)
        .await?
        .and_then(|(id, new)| new.then_some(id)))
}

/// Like `queue`, but a key that already has a run returns that run: `(run_id, newly queued)`.
/// `None` only for a provider without rules.
pub async fn queue_or_existing(
    conn: &mut PgConnection,
    provider: &str,
    date: NaiveDate,
) -> Result<Option<(i64, bool)>, sqlx::Error> {
    let version = ruleset_version(conn, provider).await?;
    if version == 0 {
        return Ok(None);
    }
    let fp = fingerprint(conn, provider, date).await?;
    let new: Option<i64> = sqlx::query_scalar(
        "INSERT INTO runs (provider, business_date, ruleset_version, input_fingerprint)
         VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING RETURNING run_id",
    )
    .bind(provider)
    .bind(date)
    .bind(version)
    .bind(&fp[..])
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(id) = new {
        return Ok(Some((id, true)));
    }
    let id = sqlx::query_scalar(
        "SELECT run_id FROM runs WHERE provider = $1 AND business_date = $2
           AND ruleset_version = $3 AND input_fingerprint = $4",
    )
    .bind(provider)
    .bind(date)
    .bind(version)
    .bind(&fp[..])
    .fetch_one(conn)
    .await?;
    Ok(Some((id, false)))
}

/// §3.5: why the group may not run yet, or `Ok(())`.
pub async fn eligible(
    pool: &PgPool,
    s: &Settings,
    provider: &str,
    date: NaiveDate,
) -> Result<Result<(), &'static str>, sqlx::Error> {
    let end_of_day = date
        .succ_opt()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|t| t.and_utc() + s.grace);
    let (closed, has_file, ready, pending): (bool, bool, i64, bool) = sqlx::query_as(
        "SELECT
           EXISTS (SELECT 1 FROM day_closures WHERE provider = $1 AND business_date = $2),
           EXISTS (SELECT 1 FROM source_files WHERE provider = $1 AND txn_date = $2
                   AND file_kind = 'settlement' AND status = 'loaded'),
           (SELECT count(*) FROM consumer_watermarks
            WHERE topic = $3 AND (caught_up OR max_occurred_at >= $4)),
           EXISTS (SELECT 1 FROM pending_events WHERE business_date = $2)",
    )
    .bind(provider)
    .bind(date)
    .bind(EVENTS_TOPIC)
    .bind(end_of_day)
    .fetch_one(pool)
    .await?;
    // ponytail: "file ingested or its SLA passed" is "a settlement file is loaded"; the
    // per-provider expected-file list and the file_missing alert come with Phase 6.
    Ok(if closed {
        Err("group_closed")
    } else if !has_file {
        Err("file_missing")
    } else if ready < s.partitions {
        Err("watermark_behind")
    } else if pending {
        Err("pending_events")
    } else {
        Ok(())
    })
}

/// Queues a run for every open group that is eligible. Returns the new run ids.
pub async fn schedule(pool: &PgPool, s: &Settings) -> Result<Vec<i64>, sqlx::Error> {
    let groups: Vec<(String, NaiveDate)> = sqlx::query_as(
        "SELECT DISTINCT f.provider, f.txn_date FROM source_files f
         WHERE f.file_kind = 'settlement' AND f.status = 'loaded'
           AND NOT EXISTS (SELECT 1 FROM day_closures c
                           WHERE c.provider = f.provider AND c.business_date = f.txn_date)",
    )
    .fetch_all(pool)
    .await?;
    let mut queued = Vec::new();
    for (provider, date) in groups {
        if eligible(pool, s, &provider, date).await?.is_ok() {
            let mut conn = pool.acquire().await?;
            queued.extend(queue(&mut conn, &provider, date).await?);
        }
    }
    Ok(queued)
}

// ------------------------------------------------------------------------ claiming

pub async fn claim(pool: &PgPool, lease: TimeDelta) -> Result<Option<Claim>, sqlx::Error> {
    let row: Option<(i64, String, NaiveDate, i32, i64)> = sqlx::query_as(
        "UPDATE runs SET status = 'running', lease_until = now() + make_interval(secs => $1),
                fencing_token = fencing_token + 1
         WHERE run_id = (SELECT run_id FROM runs
                         WHERE status = 'queued' OR (status = 'running' AND lease_until < now())
                         ORDER BY run_id LIMIT 1 FOR UPDATE SKIP LOCKED)
         RETURNING run_id, provider, business_date, ruleset_version, fencing_token",
    )
    .bind(lease.num_seconds())
    .fetch_optional(pool)
    .await?;
    Ok(row.map(
        |(run_id, provider, business_date, ruleset_version, token)| Claim {
            run_id,
            provider,
            business_date,
            ruleset_version,
            token,
        },
    ))
}

/// Extends the lease. `false`: the run is no longer ours; stop working on it.
pub async fn renew(pool: &PgPool, c: &Claim, lease: TimeDelta) -> Result<bool, sqlx::Error> {
    let r = sqlx::query(
        "UPDATE runs SET lease_until = now() + make_interval(secs => $3)
         WHERE run_id = $1 AND fencing_token = $2 AND status = 'running'",
    )
    .bind(c.run_id)
    .bind(c.token)
    .bind(lease.num_seconds())
    .execute(pool)
    .await?;
    Ok(r.rows_affected() == 1)
}

pub async fn fail(pool: &PgPool, c: &Claim) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE runs SET status = 'failed', lease_until = NULL
         WHERE run_id = $1 AND fencing_token = $2 AND status = 'running'",
    )
    .bind(c.run_id)
    .bind(c.token)
    .execute(pool)
    .await?;
    Ok(())
}

/// Claims one run and executes it while renewing the lease. `Ok(None)`: nothing to do.
/// A run that cannot succeed (bad rule, amount overflow) is marked `failed`.
pub async fn work_once(
    pool: &PgPool,
    s: &Settings,
) -> Result<Option<(Claim, Result<Finished, RunError>)>, sqlx::Error> {
    let Some(c) = claim(pool, s.lease).await? else {
        return Ok(None);
    };
    let every = Duration::from_secs(u64::try_from(s.lease.num_seconds() / 3).unwrap_or(1).max(1));
    let mut tick = tokio::time::interval(every);
    tick.tick().await;
    let res = {
        let exec = execute(pool, &c);
        tokio::pin!(exec);
        loop {
            tokio::select! {
                r = &mut exec => break r,
                _ = tick.tick() => if !renew(pool, &c, s.lease).await? {
                    break Err(RunError::Fenced(c.run_id));
                },
            }
        }
    };
    if matches!(res, Err(RunError::BadRule(..) | RunError::Money(_))) {
        fail(pool, &c).await?;
    }
    Ok(Some((c, res)))
}

// ------------------------------------------------------------------------ executing

/// A rule row's round and params as the matcher reads them. Also validates new rule versions.
pub fn rule_kind(round: i16, p: &Value) -> Result<RuleKind, &'static str> {
    let days = || {
        p.get("window_days")
            .and_then(Value::as_u64)
            .and_then(|d| u8::try_from(d).ok())
            .filter(|d| *d <= 7)
            .ok_or("window_days must be 0..=7")
    };
    Ok(match round {
        1 => RuleKind::RefAmount {
            window_days: days()?,
        },
        2 => RuleKind::AmountDate {
            window_days: days()?,
        },
        3 => RuleKind::Split {
            window_days: days()?,
        },
        4 => RuleKind::Deposit,
        _ => return Err("round must be 1..=4"),
    })
}

async fn rules(pool: &PgPool, c: &Claim) -> Result<(Vec<Rule>, u8), RunError> {
    // The first `ruleset_version` rows are the ruleset this run was queued with.
    let rows: Vec<(String, i32, i16, String)> = sqlx::query_as(
        "SELECT rule_id, version, round, params::text FROM (
             SELECT * FROM match_rules WHERE provider = $1
             ORDER BY active_from, rule_id, version LIMIT $2) r",
    )
    .bind(&c.provider)
    .bind(i64::from(c.ruleset_version))
    .fetch_all(pool)
    .await?;
    let mut latest: HashMap<String, (i32, i16, String)> = HashMap::new();
    for (id, version, round, params) in rows {
        if latest.get(&id).is_none_or(|(v, ..)| *v < version) {
            latest.insert(id, (version, round, params));
        }
    }
    let mut out = Vec::new();
    let mut window = 0;
    for (rule_id, (version, round, params)) in latest {
        let p: Value = serde_json::from_str(&params)
            .map_err(|_| RunError::BadRule(rule_id.clone(), "params is not JSON"))?;
        let kind = rule_kind(round, &p).map_err(|why| RunError::BadRule(rule_id.clone(), why))?;
        if let RuleKind::RefAmount { window_days }
        | RuleKind::AmountDate { window_days }
        | RuleKind::Split { window_days } = kind
        {
            window = window.max(window_days);
        }
        out.push((
            round,
            Rule {
                id: RuleRef { rule_id, version },
                kind,
            },
        ));
    }
    out.sort_by(|a, b| (a.0, &a.1.id.rule_id).cmp(&(b.0, &b.1.id.rule_id)));
    Ok((out.into_iter().map(|(_, r)| r).collect(), window))
}

/// "Still unmatched" = not in an active match of another group's run. This group's own
/// previous matches are inputs again: the new run replaces them.
const NOT_MATCHED_ELSEWHERE: &str = "NOT EXISTS (
    SELECT 1 FROM match_items mi JOIN matches m ON m.match_id = mi.match_id
    JOIN runs r ON r.run_id = m.run_id
    WHERE mi.active AND {col} AND (r.provider, r.business_date) <> ($1, $4))";

pub async fn execute(pool: &PgPool, c: &Claim) -> Result<Finished, RunError> {
    let (rules, window) = rules(pool, c).await?;
    let w = TimeDelta::days(i64::from(window));
    let (from, to, d) = (c.business_date - w, c.business_date + w, c.business_date);

    let tq = format!(
        "SELECT t.payment_id, t.reference, t.event_type, t.amount_cents, t.business_date
         FROM transactions t
         WHERE t.provider = $1 AND t.business_date BETWEEN $2 AND $3 AND {}",
        NOT_MATCHED_ELSEWHERE.replace("{col}", "mi.payment_id = t.payment_id")
    );
    let trows: Vec<(String, String, String, i64, NaiveDate)> = sqlx::query_as(&tq)
        .bind(&c.provider)
        .bind(from)
        .bind(to)
        .bind(d)
        .fetch_all(pool)
        .await?;
    let mut txns = Vec::with_capacity(trows.len());
    for (payment_id, reference, event_type, amount, business_date) in trows {
        let a = Cents::new(amount)?;
        let inflow = matches!(
            event_type.as_str(),
            "payment.captured" | "payment.chargeback_reversed"
        );
        txns.push(Txn {
            payment_id,
            reference,
            amount: if inflow { a } else { a.negated() },
            business_date,
        });
    }

    let lq = format!(
        "SELECT l.id, l.kind, l.reference, l.gross_cents, l.fee_cents, l.net_cents, l.txn_date, l.value_date
         FROM settlement_lines l JOIN source_files f ON f.id = l.file_id
         WHERE f.status = 'loaded' AND NOT l.superseded
           AND l.provider = $1 AND l.txn_date BETWEEN $2 AND $3 AND {}",
        NOT_MATCHED_ELSEWHERE.replace("{col}", "mi.line_id = l.id")
    );
    type LineRow = (
        i64,
        String,
        Option<String>,
        i64,
        i64,
        i64,
        NaiveDate,
        NaiveDate,
    );
    let lrows: Vec<LineRow> = sqlx::query_as(&lq)
        .bind(&c.provider)
        .bind(from)
        .bind(to)
        .bind(d)
        .fetch_all(pool)
        .await?;
    let mut lines = Vec::with_capacity(lrows.len());
    for (id, kind, reference, gross, fee, net, txn_date, value_date) in lrows {
        let kind = match kind.as_str() {
            "txn" => LineKind::Txn,
            "batch" => LineKind::Batch,
            "fee" => LineKind::Fee,
            _ => LineKind::Adjustment,
        };
        lines.push(Line {
            id,
            kind,
            reference,
            gross: Cents::new(gross)?,
            fee: Cents::new(fee)?,
            net: Cents::new(net)?,
            txn_date,
            value_date,
        });
    }

    let out = matcher::run(&txns, &lines, &rules)?;
    let txn_date: HashMap<&str, NaiveDate> = txns
        .iter()
        .map(|t| (t.payment_id.as_str(), t.business_date))
        .collect();
    let line_date: HashMap<i64, NaiveDate> = lines.iter().map(|l| (l.id, l.txn_date)).collect();
    commit(pool, c, &out, &txn_date, &line_date).await
}

async fn commit(
    pool: &PgPool,
    c: &Claim,
    out: &matcher::Outcome,
    txn_date: &HashMap<&str, NaiveDate>,
    line_date: &HashMap<i64, NaiveDate>,
) -> Result<Finished, RunError> {
    let mut tx = pool.begin().await?;
    // Locking every run of the group serializes commits of the same group.
    let group: Vec<(i64, String, i64)> = sqlx::query_as(
        "SELECT run_id, status, fencing_token FROM runs
         WHERE provider = $1 AND business_date = $2 ORDER BY run_id FOR UPDATE",
    )
    .bind(&c.provider)
    .bind(c.business_date)
    .fetch_all(&mut *tx)
    .await?;
    let ours = group.iter().find(|r| r.0 == c.run_id);
    if ours.is_none_or(|(_, status, token)| status != "running" || *token != c.token) {
        return Err(RunError::Fenced(c.run_id)); // rollback on drop: a zombie writes nothing
    }

    let closed: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM day_closures WHERE provider = $1 AND business_date = $2)",
    )
    .bind(&c.provider)
    .bind(c.business_date)
    .fetch_one(&mut *tx)
    .await?;
    let newer = group
        .iter()
        .find(|r| r.0 > c.run_id && r.1 == "done")
        .map(|r| r.0);
    if closed || newer.is_some() {
        sqlx::query(
            "UPDATE runs SET status = $2, superseded_by = $3, lease_until = NULL WHERE run_id = $1",
        )
        .bind(c.run_id)
        .bind(if closed { "failed" } else { "superseded" })
        .bind(newer)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        return Ok(if closed {
            Finished::GroupClosed
        } else {
            Finished::Superseded
        });
    }

    // §5.2: the previous run's results are replaced atomically.
    let old: Vec<i64> = group
        .iter()
        .filter(|r| r.1 == "done")
        .map(|r| r.0)
        .collect();
    if !old.is_empty() {
        for sql in [
            "UPDATE runs SET status = 'superseded', superseded_by = $2 WHERE run_id = ANY($1)",
            "UPDATE match_items SET active = false WHERE match_id IN (SELECT match_id FROM matches WHERE run_id = ANY($1))",
            "UPDATE matches SET active = false WHERE run_id = ANY($1)",
            "WITH c AS (UPDATE exceptions SET status = 'cancelled' WHERE run_id = ANY($1) AND status = 'open'
                        RETURNING exception_id)
             INSERT INTO exception_events (exception_id, status, actor, note)
             SELECT exception_id, 'cancelled', 'run ' || $2, 'run superseded' FROM c",
        ] {
            sqlx::query(sql).bind(&old).bind(c.run_id).execute(&mut *tx).await?;
        }
    }

    // Matches: ids allocated first so the items can reference them in one UNNEST insert.
    // ponytail: one statement per table; chunk if Phase 7 shows a 1M-row run is too slow.
    let n = i64::try_from(out.matches.len()).unwrap_or(i64::MAX);
    let ids: Vec<i64> = sqlx::query_scalar(
        "SELECT nextval(pg_get_serial_sequence('matches', 'match_id')) FROM generate_series(1, $1)",
    )
    .bind(n)
    .fetch_all(&mut *tx)
    .await?;
    let kind = |k| match k {
        matcher::MatchKind::OneToOne => "one_to_one",
        matcher::MatchKind::OneToMany => "one_to_many",
        matcher::MatchKind::Aggregate => "aggregate",
    };
    sqlx::query(
        "INSERT INTO matches (match_id, run_id, rule_id, rule_version, kind, fee_cents) OVERRIDING SYSTEM VALUE
         SELECT u.id, $2, u.rule_id, u.version, u.kind, u.fee
         FROM UNNEST($1::bigint[], $3::text[], $4::int[], $5::text[], $6::bigint[]) AS u(id, rule_id, version, kind, fee)",
    )
    .bind(&ids)
    .bind(c.run_id)
    .bind(out.matches.iter().map(|m| m.rule.rule_id.clone()).collect::<Vec<_>>())
    .bind(out.matches.iter().map(|m| m.rule.version).collect::<Vec<_>>())
    .bind(out.matches.iter().map(|m| kind(m.kind)).collect::<Vec<_>>())
    .bind(out.matches.iter().map(|m| m.fee.get()).collect::<Vec<_>>())
    .execute(&mut *tx)
    .await?;

    let (mut item_match, mut item_line, mut item_date, mut item_pay) =
        (vec![], vec![], vec![], vec![]);
    for (m, id) in out.matches.iter().zip(&ids) {
        for p in &m.payment_ids {
            item_match.push(*id);
            item_line.push(None);
            item_date.push(None);
            item_pay.push(Some(p.clone()));
        }
        for l in &m.line_ids {
            item_match.push(*id);
            item_line.push(Some(*l));
            item_date.push(line_date.get(l).copied());
            item_pay.push(None);
        }
    }
    sqlx::query(
        "INSERT INTO match_items (match_id, line_id, line_txn_date, payment_id)
         SELECT * FROM UNNEST($1::bigint[], $2::bigint[], $3::date[], $4::text[])",
    )
    .bind(&item_match)
    .bind(&item_line)
    .bind(&item_date)
    .bind(&item_pay)
    .execute(&mut *tx)
    .await?;

    // Leftovers from the ±window neighbours belong to their own group. One owner per
    // exception: the payment's date if it has one, else the line's.
    let own: Vec<&matcher::Exception> = out
        .exceptions
        .iter()
        .filter(|e| {
            let date = match (&e.payment_id, e.line_id) {
                (Some(p), _) => txn_date.get(p.as_str()).copied(),
                (None, Some(l)) => line_date.get(&l).copied(),
                (None, None) => None,
            };
            date == Some(c.business_date)
        })
        .collect();
    sqlx::query(
        "INSERT INTO exceptions (run_id, category, provider, business_date, payment_id, line_id, line_txn_date, difference_cents)
         SELECT $1, u.category, $2, $3, u.payment_id, u.line_id, u.line_date, u.diff
         FROM UNNEST($4::text[], $5::text[], $6::bigint[], $7::date[], $8::bigint[])
              AS u(category, payment_id, line_id, line_date, diff)",
    )
    .bind(c.run_id)
    .bind(&c.provider)
    .bind(c.business_date)
    .bind(own.iter().map(|e| e.category.as_str()).collect::<Vec<_>>())
    .bind(own.iter().map(|e| e.payment_id.clone()).collect::<Vec<_>>())
    .bind(own.iter().map(|e| e.line_id).collect::<Vec<_>>())
    .bind(own.iter().map(|e| e.line_id.and_then(|l| line_date.get(&l).copied())).collect::<Vec<_>>())
    .bind(own.iter().map(|e| e.difference.get()).collect::<Vec<_>>())
    .execute(&mut *tx)
    .await?;

    // A neighbour's open exception for an item this run just matched is answered.
    sqlx::query(
        "WITH c AS (
             UPDATE exceptions e SET status = 'cancelled'
             WHERE e.status = 'open' AND e.run_id <> $1
               AND (e.payment_id = ANY($2) OR e.line_id = ANY($3))
             RETURNING e.exception_id)
         INSERT INTO exception_events (exception_id, status, actor, note)
         SELECT exception_id, 'cancelled', 'run ' || $1, 'matched by a neighbouring day' FROM c",
    )
    .bind(c.run_id)
    .bind(item_pay.iter().flatten().collect::<Vec<_>>())
    .bind(item_line.iter().flatten().collect::<Vec<_>>())
    .execute(&mut *tx)
    .await?;

    sqlx::query("UPDATE runs SET status = 'done', lease_until = NULL WHERE run_id = $1")
        .bind(c.run_id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Finished::Done {
        matches: out.matches.len(),
        exceptions: own.len(),
    })
}

// ------------------------------------------------------------------------ closing

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CloseError {
    #[error("group already closed")]
    AlreadyClosed,
    #[error("the latest run of the group is not done")]
    NotReady,
}

/// Makes `(provider, date)` final (§3.4) and queues `recon.day-closed` through the outbox.
pub async fn close_day(
    pool: &PgPool,
    provider: &str,
    date: NaiveDate,
) -> Result<Result<i64, CloseError>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    let latest: Option<(i64, String)> = sqlx::query_as(
        "SELECT run_id, status FROM runs WHERE provider = $1 AND business_date = $2
         ORDER BY run_id DESC LIMIT 1 FOR UPDATE",
    )
    .bind(provider)
    .bind(date)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((run_id, "done")) = latest.as_ref().map(|(id, s)| (*id, s.as_str())) else {
        return Ok(Err(CloseError::NotReady));
    };
    let inserted = sqlx::query(
        "INSERT INTO day_closures (provider, business_date, run_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING",
    )
    .bind(provider)
    .bind(date)
    .bind(run_id)
    .execute(&mut *tx)
    .await?;
    if inserted.rows_affected() == 0 {
        return Ok(Err(CloseError::AlreadyClosed));
    }
    // ::bigint fails loudly instead of truncating; a day's total stays far below i64 (§2).
    let (matched, fees, cents, open): (i64, i64, i64, i64) = sqlx::query_as(
        "SELECT
           (SELECT count(*) FROM matches WHERE run_id = $1 AND active),
           (SELECT coalesce(sum(fee_cents), 0)::bigint FROM matches WHERE run_id = $1 AND active),
           (SELECT coalesce(sum(CASE WHEN t.event_type IN ('payment.captured', 'payment.chargeback_reversed')
                                     THEN t.amount_cents ELSE -t.amount_cents END), 0)::bigint
            FROM match_items mi JOIN matches m ON m.match_id = mi.match_id
            JOIN transactions t ON t.payment_id = mi.payment_id
            WHERE m.run_id = $1 AND mi.active),
           (SELECT count(*) FROM exceptions WHERE provider = $2 AND business_date = $3 AND status = 'open')",
    )
    .bind(run_id)
    .bind(provider)
    .bind(date)
    .fetch_one(&mut *tx)
    .await?;
    let payload = json!({
        "provider": provider,
        "business_date": date.to_string(),
        "matched_count": matched,
        "matched_cents": cents,
        "fee_cents": fees,
        "open_exceptions": open,
        "closed_at": Utc::now().to_rfc3339(),
    });
    sqlx::query("INSERT INTO outbox (topic, msg_key, payload) VALUES ($1, $2, $3::jsonb)")
        .bind(DAY_CLOSED_TOPIC)
        .bind(format!("{provider}:{date}"))
        .bind(payload.to_string())
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Ok(run_id))
}
