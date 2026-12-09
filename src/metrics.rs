//! Metrics and alerts (docs/PLAN.md §6 Phase 6).
//!
//! Every number is read from Postgres at scrape time, so any process (the API serves
//! `/metrics`) reports the whole system, and a dead consumer or relay shows up as stale data
//! instead of a missing series. `alerts` is a pure function of the snapshot, so thresholds are
//! unit-tested here; Prometheus needs one rule: `recon_alert == 1` → page with its labels.
//! ponytail: no in-process latency histograms (the only reason metrics.rs may use floats,
//! §4.5); add them with the `metrics` crate when a latency SLO exists.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use chrono::{DateTime, NaiveDate, Utc};
use sqlx::PgPool;

use crate::consumer::{DLQ_TOPIC, EVENTS_TOPIC};

/// Alert thresholds. `Thresholds::defaults()` gives the documented defaults (§7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Thresholds {
    /// A settlement file for day D is due by end of D + this (`FILE_SLA_SECS`).
    pub file_sla_secs: i64,
    /// DLQ records in the last hour (`ALERT_DLQ_PER_HOUR`).
    pub dlq_per_hour: i64,
    /// Messages behind on one partition (`ALERT_CONSUMER_LAG`): 60 s at the 600 msg/s peak.
    pub consumer_lag: i64,
    /// Seconds without a high-water check: the consumer is down (`ALERT_CONSUMER_STALE_SECS`).
    pub consumer_stale_secs: i64,
    /// now − newest committed `occurred_at` on a partition with data left (`ALERT_WATERMARK_AGE_SECS`).
    pub watermark_age_secs: i64,
    /// Latest day's match rate below the previous days' mean by more than this (`ALERT_MATCH_RATE_DROP_BPS`).
    pub match_rate_drop_bps: i64,
    /// Open exception amount per provider, after partial adjustments (`ALERT_OPEN_EXCEPTION_CENTS`).
    pub open_exception_cents: i64,
    /// Oldest unpublished outbox row: the relay is down (`ALERT_OUTBOX_AGE_SECS`).
    pub outbox_age_secs: i64,
}

impl Thresholds {
    pub fn defaults() -> Self {
        Self {
            file_sla_secs: 12 * 3600,
            dlq_per_hour: 50,
            consumer_lag: 36_000,
            consumer_stale_secs: 300,
            watermark_age_secs: 3600,
            match_rate_drop_bps: 500,
            open_exception_cents: 1_000_000,
            outbox_age_secs: 300,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionStat {
    pub partition: i32,
    pub caught_up: bool,
    /// high water − committed; `None` until the consumer has checked the broker.
    pub lag: Option<i64>,
    /// Seconds since the consumer last checked the broker.
    pub high_water_age_secs: Option<i64>,
    /// now − max committed `occurred_at`; 0 when caught up.
    pub watermark_age_secs: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DayRate {
    pub business_date: NaiveDate,
    pub matched: i64,
    pub transactions: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub partitions: Vec<PartitionStat>,
    /// reason → (all-time count, count in the last hour).
    pub dlq: BTreeMap<String, (i64, i64)>,
    /// (provider, day) whose settlement file is past its SLA.
    pub files_missing: Vec<(String, NaiveDate)>,
    /// provider → latest done run per day, oldest first.
    pub match_rates: BTreeMap<String, Vec<DayRate>>,
    /// provider → (open count, remaining cents).
    pub open_exceptions: BTreeMap<String, (i64, i64)>,
    pub outbox_unpublished: i64,
    pub outbox_oldest_secs: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alert {
    pub name: &'static str,
    pub labels: Vec<(&'static str, String)>,
    pub message: String,
}

/// Days of history the file-SLA and match-rate checks look at.
const LOOKBACK_DAYS: i32 = 8;

/// Reads every number at once. Ages are measured on the database clock, the same clock that
/// stamped the rows, so skew between this host and Postgres cannot fire or hide an alert.
pub async fn snapshot(pool: &PgPool, t: &Thresholds) -> Result<Snapshot, sqlx::Error> {
    let now: DateTime<Utc> = sqlx::query_scalar("SELECT now()").fetch_one(pool).await?;
    let today = now.date_naive();
    let mut s = Snapshot::default();

    type Row = (i32, bool, i64, Option<i64>, Option<i64>, Option<i64>);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT kafka_partition, caught_up, committed_offset, high_water_offset,
                floor(extract(epoch FROM $2 - high_water_at))::bigint,
                floor(extract(epoch FROM $2 - max_occurred_at))::bigint
         FROM consumer_watermarks WHERE topic = $1 ORDER BY kafka_partition",
    )
    .bind(EVENTS_TOPIC)
    .bind(now)
    .fetch_all(pool)
    .await?;
    s.partitions = rows
        .into_iter()
        .map(
            |(partition, caught_up, committed, hw, hw_age, wm_age)| PartitionStat {
                partition,
                caught_up,
                lag: hw.map(|h| (h - committed).max(0)),
                high_water_age_secs: hw_age,
                watermark_age_secs: if caught_up { Some(0) } else { wm_age },
            },
        )
        .collect();

    let rows: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT coalesce(payload->>'reason_code', 'unknown'), count(*),
                count(*) FILTER (WHERE created_at > $2 - interval '1 hour')
         FROM outbox WHERE topic = $1 GROUP BY 1",
    )
    .bind(DLQ_TOPIC)
    .bind(now)
    .fetch_all(pool)
    .await?;
    s.dlq = rows
        .into_iter()
        .map(|(r, all, hour)| (r, (all, hour)))
        .collect();

    // A provider is expected to send a file every day from its first file on.
    s.files_missing = sqlx::query_as(
        "WITH p AS (SELECT provider, min(txn_date) AS first FROM source_files
                    WHERE file_kind = 'settlement' GROUP BY provider)
         SELECT p.provider, d::date FROM p,
                generate_series(greatest(p.first, $1::date - $3::int)::timestamp, $1::timestamp,
                                interval '1 day') AS d
         WHERE $2 > (d + interval '1 day' + make_interval(secs => $4)) AT TIME ZONE 'UTC'
           AND NOT EXISTS (SELECT 1 FROM source_files f
                           WHERE f.provider = p.provider AND f.txn_date = d::date
                             AND f.file_kind = 'settlement' AND f.status = 'loaded')
         ORDER BY 1, 2",
    )
    .bind(today)
    .bind(now)
    .bind(LOOKBACK_DAYS)
    .bind(t.file_sla_secs)
    .fetch_all(pool)
    .await?;

    let rows: Vec<(String, NaiveDate, i64, i64)> = sqlx::query_as(
        "SELECT r.provider, r.business_date,
                (SELECT count(*) FROM match_items mi JOIN matches m ON m.match_id = mi.match_id
                 WHERE m.run_id = r.run_id AND mi.active AND mi.payment_id IS NOT NULL),
                (SELECT count(*) FROM transactions t
                 WHERE t.provider = r.provider AND t.business_date = r.business_date)
         FROM (SELECT DISTINCT ON (provider, business_date) * FROM runs
               WHERE status = 'done' AND business_date >= $1 - $2
               ORDER BY provider, business_date, run_id DESC) r
         ORDER BY 1, 2",
    )
    .bind(today)
    .bind(LOOKBACK_DAYS)
    .fetch_all(pool)
    .await?;
    for (provider, business_date, matched, transactions) in rows {
        s.match_rates.entry(provider).or_default().push(DayRate {
            business_date,
            matched,
            transactions,
        });
    }

    let rows: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT e.provider, count(*),
                coalesce(sum(abs(e.difference_cents) - coalesce(a.adjusted, 0)), 0)::bigint
         FROM exceptions e
         LEFT JOIN (SELECT exception_id, sum(amount_cents) AS adjusted FROM adjustments
                    GROUP BY exception_id) a ON a.exception_id = e.exception_id
         WHERE e.status = 'open' GROUP BY 1",
    )
    .fetch_all(pool)
    .await?;
    s.open_exceptions = rows.into_iter().map(|(p, n, c)| (p, (n, c))).collect();

    (s.outbox_unpublished, s.outbox_oldest_secs) = sqlx::query_as(
        "SELECT count(*), floor(extract(epoch FROM $1 - min(created_at)))::bigint
         FROM outbox WHERE published_at IS NULL",
    )
    .bind(now)
    .fetch_one(pool)
    .await?;
    Ok(s)
}

/// Rate in basis points; `None` for a day without transactions.
fn rate_bps(d: &DayRate) -> Option<i64> {
    (d.transactions > 0).then(|| d.matched.saturating_mul(10_000) / d.transactions)
}

/// The latest day's rate and the mean of the earlier days' rates (needs 3 earlier days).
pub fn match_rate(days: &[DayRate]) -> (Option<i64>, Option<i64>) {
    let rates: Vec<i64> = days.iter().filter_map(rate_bps).collect();
    let Some((latest, before)) = rates.split_last() else {
        return (None, None);
    };
    let n = i64::try_from(before.len()).unwrap_or(i64::MAX);
    let baseline = (n >= 3).then(|| before.iter().sum::<i64>() / n);
    (Some(*latest), baseline)
}

pub fn alerts(s: &Snapshot, t: &Thresholds) -> Vec<Alert> {
    let mut out = Vec::new();
    let mut alert = |name, labels: Vec<(&'static str, String)>, message: String| {
        out.push(Alert {
            name,
            labels,
            message,
        });
    };
    for (provider, day) in &s.files_missing {
        alert(
            "file_missing",
            vec![
                ("provider", provider.clone()),
                ("business_date", day.to_string()),
            ],
            format!("{provider} settlement file for {day} is past its SLA"),
        );
    }
    let dlq_hour: i64 = s.dlq.values().map(|(_, h)| h).sum();
    if dlq_hour > t.dlq_per_hour {
        alert(
            "dlq_rate",
            vec![],
            format!(
                "{dlq_hour} DLQ records in the last hour (limit {})",
                t.dlq_per_hour
            ),
        );
    }
    for p in &s.partitions {
        let part = || vec![("partition", p.partition.to_string())];
        match (p.lag, p.high_water_age_secs) {
            (_, None) | (None, _) => {}
            (_, Some(age)) if age > t.consumer_stale_secs => alert(
                "consumer_stale",
                part(),
                format!(
                    "partition {} not checked for {age}s: is the consumer running?",
                    p.partition
                ),
            ),
            (Some(lag), _) if lag > t.consumer_lag => alert(
                "consumer_lag",
                part(),
                format!("partition {} is {lag} messages behind", p.partition),
            ),
            _ => {}
        }
        if let Some(age) = p.watermark_age_secs.filter(|a| *a > t.watermark_age_secs) {
            alert(
                "watermark_age",
                part(),
                format!(
                    "partition {} watermark is {age}s old; groups cannot run",
                    p.partition
                ),
            );
        }
    }
    for (provider, days) in &s.match_rates {
        if let (Some(latest), Some(base)) = match_rate(days) {
            if base - latest > t.match_rate_drop_bps {
                alert(
                    "match_rate_drop",
                    vec![("provider", provider.clone())],
                    format!("{provider} match rate {latest} bps vs {base} bps baseline"),
                );
            }
        }
    }
    for (provider, (_, cents)) in &s.open_exceptions {
        if *cents > t.open_exception_cents {
            alert(
                "open_exception_amount",
                vec![("provider", provider.clone())],
                format!("{provider} has {cents} cents in open exceptions"),
            );
        }
    }
    if let Some(age) = s.outbox_oldest_secs.filter(|a| *a > t.outbox_age_secs) {
        alert(
            "outbox_stuck",
            vec![],
            format!("oldest unpublished outbox row is {age}s old: is the relay running?"),
        );
    }
    out
}

fn esc(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn labels(ls: &[(&str, String)]) -> String {
    if ls.is_empty() {
        return String::new();
    }
    let inner: Vec<String> = ls
        .iter()
        .map(|(k, v)| format!("{k}=\"{}\"", esc(v)))
        .collect();
    format!("{{{}}}", inner.join(","))
}

/// Prometheus text exposition format 0.0.4.
pub fn render(s: &Snapshot, alerts: &[Alert]) -> String {
    let mut o = String::new();
    let mut family = |name: &str, kind: &str, help: &str, rows: Vec<(Vec<(&str, String)>, i64)>| {
        let _ = writeln!(o, "# HELP {name} {help}\n# TYPE {name} {kind}");
        for (ls, v) in rows {
            let _ = writeln!(o, "{name}{} {v}", labels(&ls));
        }
    };
    let part = |p: &PartitionStat| vec![("partition", p.partition.to_string())];
    family(
        "recon_consumer_lag_messages",
        "gauge",
        "payments.events messages not yet committed, per partition",
        s.partitions
            .iter()
            .filter_map(|p| Some((part(p), p.lag?)))
            .collect(),
    );
    family(
        "recon_consumer_check_age_seconds",
        "gauge",
        "Seconds since the consumer last read the partition high-water mark",
        s.partitions
            .iter()
            .filter_map(|p| Some((part(p), p.high_water_age_secs?)))
            .collect(),
    );
    family(
        "recon_watermark_age_seconds",
        "gauge",
        "now minus the newest committed occurred_at; 0 when caught up",
        s.partitions
            .iter()
            .filter_map(|p| Some((part(p), p.watermark_age_secs?)))
            .collect(),
    );
    family(
        "recon_dlq_records_total",
        "counter",
        "Records sent to payments.events.dlq, by reason",
        s.dlq
            .iter()
            .map(|(r, (all, _))| (vec![("reason", r.clone())], *all))
            .collect(),
    );
    family(
        "recon_settlement_file_missing",
        "gauge",
        "1 for each provider/day whose settlement file is past its SLA",
        s.files_missing
            .iter()
            .map(|(p, d)| {
                (
                    vec![("provider", p.clone()), ("business_date", d.to_string())],
                    1,
                )
            })
            .collect(),
    );
    family(
        "recon_match_rate_bps",
        "gauge",
        "Matched transactions of the latest reconciled day, basis points",
        s.match_rates
            .iter()
            .filter_map(|(p, days)| Some((vec![("provider", p.clone())], match_rate(days).0?)))
            .collect(),
    );
    family(
        "recon_open_exceptions",
        "gauge",
        "Open exceptions",
        s.open_exceptions
            .iter()
            .map(|(p, (n, _))| (vec![("provider", p.clone())], *n))
            .collect(),
    );
    family(
        "recon_open_exception_cents",
        "gauge",
        "Open exception amount after partial adjustments, cents",
        s.open_exceptions
            .iter()
            .map(|(p, (_, c))| (vec![("provider", p.clone())], *c))
            .collect(),
    );
    family(
        "recon_outbox_unpublished",
        "gauge",
        "Outbox rows not yet published",
        vec![(vec![], s.outbox_unpublished)],
    );
    family(
        "recon_outbox_oldest_unpublished_seconds",
        "gauge",
        "Age of the oldest unpublished outbox row",
        vec![(vec![], s.outbox_oldest_secs.unwrap_or(0))],
    );
    family(
        "recon_alert",
        "gauge",
        "1 for each firing alert; route recon_alert == 1",
        alerts
            .iter()
            .map(|a| {
                let mut ls = vec![("alert", a.name.to_owned())];
                ls.extend(a.labels.iter().cloned());
                (ls, 1)
            })
            .collect(),
    );
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    fn day(d: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 12, d).unwrap()
    }

    fn names(s: &Snapshot) -> Vec<&'static str> {
        alerts(s, &Thresholds::defaults())
            .iter()
            .map(|a| a.name)
            .collect()
    }

    fn rates(r: &[(i64, i64)]) -> Vec<DayRate> {
        r.iter()
            .zip(1..)
            .map(|(&(matched, transactions), d)| DayRate {
                business_date: day(d),
                matched,
                transactions,
            })
            .collect()
    }

    #[test]
    fn quiet_system_fires_nothing() {
        let s = Snapshot {
            partitions: vec![PartitionStat {
                partition: 0,
                caught_up: true,
                lag: Some(0),
                high_water_age_secs: Some(10),
                watermark_age_secs: Some(0),
            }],
            dlq: [("amount_too_large".into(), (1000, 50))].into(),
            match_rates: [(
                "CARD_PROCESSOR".into(),
                rates(&[(99, 100), (98, 100), (99, 100), (98, 100)]),
            )]
            .into(),
            open_exceptions: [("CARD_PROCESSOR".into(), (3, 1_000_000))].into(),
            outbox_unpublished: 2,
            outbox_oldest_secs: Some(300),
            ..Snapshot::default()
        };
        assert_eq!(
            names(&s),
            Vec::<&str>::new(),
            "every value sits exactly at its limit"
        );
    }

    #[test]
    fn each_threshold_fires_just_past_its_limit() {
        let t = Thresholds::defaults();
        let mut s = Snapshot {
            files_missing: vec![("CARD_PROCESSOR".into(), day(7))],
            dlq: [("a".into(), (9, 30)), ("b".into(), (9, 21))].into(),
            open_exceptions: [("ACH".into(), (1, 1_000_001))].into(),
            outbox_oldest_secs: Some(301),
            ..Snapshot::default()
        };
        s.partitions = vec![
            PartitionStat {
                partition: 0,
                lag: Some(t.consumer_lag + 1),
                high_water_age_secs: Some(5),
                watermark_age_secs: Some(t.watermark_age_secs + 1),
                ..PartitionStat::default()
            },
            // Stale check wins over lag: the lag number is old.
            PartitionStat {
                partition: 1,
                lag: Some(t.consumer_lag + 1),
                high_water_age_secs: Some(t.consumer_stale_secs + 1),
                ..PartitionStat::default()
            },
        ];
        s.match_rates = [(
            "CARD_PROCESSOR".into(),
            rates(&[(99, 100), (99, 100), (99, 100), (93, 100)]),
        )]
        .into();
        let got = alerts(&s, &t);
        let mut n: Vec<_> = got.iter().map(|a| a.name).collect();
        n.sort_unstable();
        assert_eq!(
            n,
            [
                "consumer_lag",
                "consumer_stale",
                "dlq_rate",
                "file_missing",
                "match_rate_drop",
                "open_exception_amount",
                "outbox_stuck",
                "watermark_age"
            ]
        );
        let file = got.iter().find(|a| a.name == "file_missing").unwrap();
        assert_eq!(file.labels[1], ("business_date", "2026-12-07".into()));
    }

    #[test]
    fn match_rate_needs_a_baseline_and_skips_empty_days() {
        assert_eq!(match_rate(&[]), (None, None));
        // Two earlier days are not a baseline.
        assert_eq!(
            match_rate(&rates(&[(100, 100), (100, 100), (10, 100)])),
            (Some(1000), None)
        );
        // A day without transactions is not a 0 % day.
        assert_eq!(
            match_rate(&rates(&[
                (100, 100),
                (0, 0),
                (100, 100),
                (100, 100),
                (50, 100)
            ])),
            (Some(5000), Some(10_000))
        );
        let s = Snapshot {
            match_rates: [("X".into(), rates(&[(100, 100), (100, 100), (0, 100)]))].into(),
            ..Snapshot::default()
        };
        assert_eq!(names(&s), Vec::<&str>::new());
    }

    #[test]
    fn unchecked_partitions_do_not_alert_on_lag() {
        let s = Snapshot {
            partitions: vec![PartitionStat {
                partition: 3,
                lag: None,
                high_water_age_secs: None,
                ..PartitionStat::default()
            }],
            ..Snapshot::default()
        };
        assert!(names(&s).is_empty());
    }

    #[test]
    fn render_escapes_labels_and_lists_alerts() {
        let s = Snapshot {
            dlq: [("we\"ird\\".into(), (2, 0))].into(),
            ..Snapshot::default()
        };
        let a = Alert {
            name: "outbox_stuck",
            labels: vec![],
            message: String::new(),
        };
        let text = render(&s, &[a]);
        assert!(
            text.contains("recon_dlq_records_total{reason=\"we\\\"ird\\\\\"} 2\n"),
            "{text}"
        );
        assert!(text.contains("recon_alert{alert=\"outbox_stuck\"} 1\n"));
        assert!(text.contains("# TYPE recon_dlq_records_total counter\n"));
        assert!(text.contains("recon_outbox_unpublished 0\n"));
    }
}
