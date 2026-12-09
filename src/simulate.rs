//! Synthetic `payments.events` traffic (docs/PLAN.md §6 Phase 4): valid captures and refunds,
//! one refund sent before its capture, and one record for every invalid case of §3.1/§5.1.
//! Pure: `recon simulate` publishes the result; tests feed it to the consumer directly.

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use serde_json::{Value, json};
use uuid::{NoContext, Timestamp, Uuid};

#[derive(Debug, Clone)]
pub struct SimMsg {
    pub key: String,
    pub payload: String,
    /// Broker timestamp to set on the record (CreateTime).
    pub timestamp: DateTime<Utc>,
    /// DLQ reason the consumer must give, or `None` for a valid event.
    pub expect: Option<&'static str>,
}

fn v7(at: DateTime<Utc>) -> String {
    let secs = u64::try_from(at.timestamp()).unwrap_or(0);
    Uuid::new_v7(Timestamp::from_unix(
        NoContext,
        secs,
        at.timestamp_subsec_nanos(),
    ))
    .to_string()
}

fn event(event_type: &str, id: &str, root: Option<&str>, amount: i64, at: DateTime<Utc>) -> Value {
    let mut data = json!({
        "payment_id": id,
        "amount_cents": amount,
        "currency": "USD",
        "provider": "CARD_PROCESSOR",
        // Dashes become letters: normalization drops `-`, and `<day><i>` would be a 13+ digit
        // run that the PAN scan flags (§3.1) once i ≥ 10000.
        "reference": format!("REF-{}", root.unwrap_or(id).replace('-', "X")),
        "merchant_id": "m_1",
        "occurred_at": at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
    });
    if let Some(r) = root {
        data["root_payment_id"] = json!(r);
    }
    json!({
        "event_id": v7(at),
        "event_type": event_type,
        "schema_version": 1,
        "produced_at": at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        "producer": "simulator",
        "data": data,
    })
}

fn msg(v: &Value, key: &str, at: DateTime<Utc>, expect: Option<&'static str>) -> SimMsg {
    SimMsg {
        key: key.into(),
        payload: v.to_string(),
        timestamp: at + TimeDelta::seconds(1),
        expect,
    }
}

/// `n` captures on `day` (ids `sim-<day>-<i>`), a half refund for every 10th, and the last
/// refund sent ahead of its capture so the consumer has to park it.
pub fn valid(n: u32, day: NaiveDate) -> Vec<SimMsg> {
    let start = day
        .and_hms_opt(0, 0, 0)
        .map(|t| t.and_utc())
        .unwrap_or_default();
    let mut out = Vec::new();
    for i in 1..=n {
        let at = start + TimeDelta::seconds(i64::from(i) * 86_000 / i64::from(n.max(1)));
        let id = format!("sim-{day}-{i}");
        let amount = 1000 + i64::from(i);
        out.push(msg(
            &event("payment.captured", &id, None, amount, at),
            &id,
            at,
            None,
        ));
        if i % 10 == 0 {
            let rid = format!("{id}-r");
            let later = at + TimeDelta::seconds(30);
            out.push(msg(
                &event("payment.refunded", &rid, Some(&id), amount / 2, later),
                &id,
                later,
                None,
            ));
        }
    }
    // Refund before capture: swap the last capture/refund pair.
    if let Some(p) = out
        .iter()
        .rposition(|m| m.payload.contains("payment.refunded"))
    {
        out.swap(p - 1, p);
    }
    out
}

/// One record per invalid case, each a single mutation of a valid capture on `day`.
pub fn invalid(day: NaiveDate) -> Vec<SimMsg> {
    let at = day
        .and_hms_opt(12, 0, 0)
        .map(|t| t.and_utc())
        .unwrap_or_default();
    type Mutate = fn(&mut Value);
    let cases: [(&'static str, Mutate); 22] = [
        ("pan_detected", |v| {
            v["data"]["reference"] = json!("4111111111111111")
        }),
        ("invalid_event_id", |v| {
            v["event_id"] = json!(Uuid::nil().to_string())
        }),
        ("unknown_event_type", |v| {
            v["event_type"] = json!("payment.voided")
        }),
        ("unsupported_schema_version", |v| {
            v["schema_version"] = json!(2)
        }),
        ("produced_at_skew", |v| {
            v["produced_at"] = json!("2100-01-01T00:00:00Z")
        }),
        ("invalid_timestamp", |v| {
            v["data"]["occurred_at"] = json!("yesterday")
        }),
        ("timestamp_not_utc", |v| {
            v["data"]["occurred_at"] = json!("2026-12-08T12:00:00+01:00")
        }),
        ("timestamp_out_of_range", |v| {
            v["data"]["occurred_at"] = json!("2020-01-01T00:00:00Z")
        }),
        ("unknown_producer", |v| v["producer"] = json!("someone")),
        ("invalid_payment_id", |v| {
            v["data"]["payment_id"] = json!("bad id!")
        }),
        ("unexpected_root", |v| {
            v["data"]["root_payment_id"] = json!("x")
        }),
        ("missing_root", |v| {
            v["event_type"] = json!("payment.refunded")
        }),
        ("invalid_root_payment_id", |v| {
            v["event_type"] = json!("payment.refunded");
            v["data"]["root_payment_id"] = json!(42);
        }),
        ("key_mismatch", |v| {
            v["data"]["payment_id"] = json!("not-the-key")
        }),
        ("amount_not_integer", |v| {
            v["data"]["amount_cents"] = json!("1220")
        }),
        ("amount_non_positive", |v| {
            v["data"]["amount_cents"] = json!(0)
        }),
        ("amount_too_large", |v| {
            v["data"]["amount_cents"] = json!(i64::MAX)
        }),
        ("unsupported_currency", |v| {
            v["data"]["currency"] = json!("EUR")
        }),
        ("unknown_provider", |v| {
            v["data"]["provider"] = json!("NOPE")
        }),
        ("invalid_reference", |v| {
            v["data"]["reference"] = json!("!!")
        }),
        ("invalid_merchant_id", |v| {
            v["data"]["merchant_id"] = json!("")
        }),
        ("metadata_rejected", |v| {
            v["data"]["metadata"] = json!({"n": 1})
        }),
    ];
    let mut out = vec![SimMsg {
        key: "poison".into(),
        payload: "{not json".into(),
        timestamp: at,
        expect: Some("malformed_json"),
    }];
    for (i, (reason, mutate)) in cases.into_iter().enumerate() {
        let id = format!("bad-{day}-{i}");
        let mut v = event("payment.captured", &id, None, 500, at);
        mutate(&mut v);
        out.push(msg(&v, &id, at, Some(reason)));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::{ContractConfig, Record, validate};

    fn day() -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 12, 8).unwrap()
    }

    fn check(m: &SimMsg) -> Result<(), &'static str> {
        let rec = Record {
            key: Some(&m.key),
            payload: m.payload.as_bytes(),
            timestamp: m.timestamp,
        };
        validate(&rec, &ContractConfig::defaults())
            .map(|_| ())
            .map_err(|r| r.reason)
    }

    #[test]
    fn every_invalid_case_gives_its_reason() {
        for m in invalid(day()) {
            assert_eq!(check(&m), Err(m.expect.unwrap()), "{}", m.payload);
        }
    }

    #[test]
    fn valid_events_validate_and_one_refund_comes_first() {
        let v = valid(20, day());
        assert_eq!(v.len(), 22);
        for m in &v {
            assert_eq!(check(m), Ok(()), "{}", m.payload);
        }
        let last_refund = v
            .iter()
            .rposition(|m| m.payload.contains("refunded"))
            .unwrap();
        assert!(v[last_refund + 1].payload.contains("captured"));
        // Ids with 5+ digits must not look like PANs.
        assert!(valid(20_000, day()).iter().all(|m| check(m).is_ok()));
    }
}
