//! The `payments.events` contract (docs/PLAN.md §3.1, §5.1). `validate` turns one Kafka
//! record into a typed `PaymentEvent` or a `Rejection` with a stable DLQ reason code.
//! Checks here are stateless; duplicate/ordering rules against stored state are §3.2.

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::money::Cents;

/// Upper bound for the `MAX_TXN_CENTS` setting (§7).
pub const MAX_TXN_CENTS_LIMIT: i64 = 1_000_000_000_000;
pub const SUPPORTED_SCHEMA_VERSIONS: &[i64] = &[1];
const MAX_METADATA_BYTES: usize = 4096;

fn max_clock_skew() -> TimeDelta {
    TimeDelta::minutes(5)
}
fn max_event_age() -> TimeDelta {
    TimeDelta::days(90)
}

/// Settings the contract depends on (§7). Build with `defaults()` or by hand, then `validate()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContractConfig {
    pub max_txn_cents: i64,
    pub allowed_currencies: Vec<String>,
    pub providers: Vec<String>,
    pub producers: Vec<String>,
}

impl ContractConfig {
    pub fn defaults() -> Self {
        Self {
            max_txn_cents: 1_000_000_000,
            allowed_currencies: vec!["USD".into()],
            providers: ["CARD_PROCESSOR", "ACH", "BANK"].map(String::from).to_vec(),
            producers: ["payments", "simulator"].map(String::from).to_vec(),
        }
    }

    /// Invalid settings must stop startup (§7).
    pub fn validate(&self) -> Result<(), String> {
        if !(1..=MAX_TXN_CENTS_LIMIT).contains(&self.max_txn_cents) {
            return Err(format!(
                "MAX_TXN_CENTS must be in 1..={MAX_TXN_CENTS_LIMIT}"
            ));
        }
        let check = |name: &str, list: &[String], ok: fn(&str) -> bool| {
            if list.is_empty() {
                return Err(format!("{name} must not be empty"));
            }
            match list.iter().find(|v| !ok(v)) {
                Some(bad) => Err(format!("{name} has invalid entry {bad:?}")),
                None => Ok(()),
            }
        };
        check("ALLOWED_CURRENCIES", &self.allowed_currencies, |c| {
            c.len() == 3 && c.bytes().all(|b| b.is_ascii_uppercase())
        })?;
        check("PROVIDERS", &self.providers, is_provider_code)?;
        check("PRODUCERS", &self.producers, is_valid_id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventType {
    Captured,
    Refunded,
    Chargeback,
    ChargebackReversed,
}

impl EventType {
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "payment.captured" => Self::Captured,
            "payment.refunded" => Self::Refunded,
            "payment.chargeback" => Self::Chargeback,
            "payment.chargeback_reversed" => Self::ChargebackReversed,
            _ => return None,
        })
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Captured => "payment.captured",
            Self::Refunded => "payment.refunded",
            Self::Chargeback => "payment.chargeback",
            Self::ChargebackReversed => "payment.chargeback_reversed",
        }
    }
}

/// One Kafka record as the consumer sees it.
#[derive(Debug, Clone, Copy)]
pub struct Record<'a> {
    pub key: Option<&'a str>,
    pub payload: &'a [u8],
    /// Broker timestamp. Time checks use this, never `now()`, so replays validate the same (§3.1).
    pub timestamp: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PaymentEvent {
    pub event_id: Uuid,
    pub event_type: EventType,
    pub produced_at: DateTime<Utc>,
    pub producer: String,
    pub payment_id: String,
    pub root_payment_id: Option<String>,
    pub amount: Cents,
    pub currency: String,
    pub provider: String,
    /// Normalized: trimmed, uppercase, without `-` or spaces.
    pub reference: String,
    pub merchant_id: String,
    pub occurred_at: DateTime<Utc>,
    pub metadata: Option<Map<String, Value>>,
    /// SHA-256 of the raw payload, for same-id-different-content detection (§3.2).
    pub content_sha256: [u8; 32],
}

impl PaymentEvent {
    /// UTC date of `occurred_at`.
    pub fn business_date(&self) -> NaiveDate {
        self.occurred_at.date_naive()
    }

    /// `+` for money in (capture, chargeback reversal), `−` for money out.
    pub fn signed_amount(&self) -> Cents {
        match self.event_type {
            EventType::Captured | EventType::ChargebackReversed => self.amount,
            EventType::Refunded | EventType::Chargeback => self.amount.negated(),
        }
    }
}

/// Why a record was rejected. `detail` never contains field values, so it is safe to log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    pub reason: &'static str,
    pub detail: String,
}

fn reject(reason: &'static str, detail: impl Into<String>) -> Rejection {
    Rejection {
        reason,
        detail: detail.into(),
    }
}

pub fn validate(rec: &Record<'_>, cfg: &ContractConfig) -> Result<PaymentEvent, Rejection> {
    let root: Value = serde_json::from_slice(rec.payload).map_err(|e| {
        reject(
            "malformed_json",
            format!("line {} column {}", e.line(), e.column()),
        )
    })?;
    let env = root
        .as_object()
        .ok_or_else(|| reject("malformed_json", "envelope is not an object"))?;
    let data = env
        .get("data")
        .and_then(Value::as_object)
        .ok_or_else(|| reject("malformed_json", "data is not an object"))?;

    // Card numbers first: such a record must always be reported (and redacted) as pan_detected.
    if let Some(field) = pan_field(data) {
        return Err(reject("pan_detected", format!("PAN-like value in {field}")));
    }

    // ---- envelope (§5.1)
    let event_id = str_of(env, "event_id")
        .and_then(|s| Uuid::parse_str(s).ok())
        .filter(|u| u.get_version_num() == 7)
        .ok_or_else(|| reject("invalid_event_id", "event_id must be a UUIDv7"))?;
    let event_type = str_of(env, "event_type")
        .and_then(EventType::parse)
        .ok_or_else(|| reject("unknown_event_type", "event_type"))?;
    env.get("schema_version")
        .and_then(Value::as_i64)
        .filter(|v| SUPPORTED_SCHEMA_VERSIONS.contains(v))
        .ok_or_else(|| reject("unsupported_schema_version", "schema_version"))?;
    let produced_at = utc_field(env, "produced_at")?;
    // Only an upper bound: a producer may legitimately retry the same envelope hours later.
    if produced_at > rec.timestamp + max_clock_skew() {
        return Err(reject(
            "produced_at_skew",
            "produced_at is ahead of the broker timestamp",
        ));
    }
    let producer = str_of(env, "producer")
        .filter(|p| cfg.producers.iter().any(|x| x == p))
        .ok_or_else(|| reject("unknown_producer", "producer"))?
        .to_owned();

    // ---- data (§3.1)
    let payment_id = str_of(data, "payment_id")
        .filter(|s| is_valid_id(s))
        .ok_or_else(|| reject("invalid_payment_id", "payment_id"))?
        .to_owned();
    let root_payment_id = match data.get("root_payment_id") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) if is_valid_id(s) => Some(s.clone()),
        Some(_) => return Err(reject("invalid_root_payment_id", "root_payment_id")),
    };
    match (event_type, &root_payment_id) {
        (EventType::Captured, Some(_)) => {
            return Err(reject(
                "unexpected_root",
                "a capture has no root_payment_id",
            ));
        }
        (EventType::Captured, None) | (_, Some(_)) => {}
        (_, None) => return Err(reject("missing_root", "root_payment_id is required")),
    }
    // Ordering per payment depends on this key (§3.2).
    let expected_key = root_payment_id.as_deref().unwrap_or(&payment_id);
    if rec.key != Some(expected_key) {
        return Err(reject(
            "key_mismatch",
            "key must be root_payment_id, or payment_id for captures",
        ));
    }

    let amount = amount_field(data, cfg.max_txn_cents)?;
    let currency = str_of(data, "currency")
        .filter(|c| cfg.allowed_currencies.iter().any(|x| x == c))
        .ok_or_else(|| reject("unsupported_currency", "currency"))?
        .to_owned();
    let provider = str_of(data, "provider")
        .filter(|p| cfg.providers.iter().any(|x| x == p))
        .ok_or_else(|| reject("unknown_provider", "provider"))?
        .to_owned();
    let reference = str_of(data, "reference")
        .map(normalize_reference)
        .filter(|r| is_normalized_reference(r))
        .ok_or_else(|| reject("invalid_reference", "reference"))?;
    let merchant_id = str_of(data, "merchant_id")
        .filter(|s| is_valid_id(s))
        .ok_or_else(|| reject("invalid_merchant_id", "merchant_id"))?
        .to_owned();

    let occurred_at = utc_field(data, "occurred_at")?;
    if occurred_at > rec.timestamp + max_clock_skew()
        || occurred_at < rec.timestamp - max_event_age()
    {
        return Err(reject("timestamp_out_of_range", "occurred_at"));
    }

    let metadata = match data.get("metadata") {
        None | Some(Value::Null) => None,
        Some(Value::Object(m))
            if m.values().all(Value::is_string)
                && Value::Object(m.clone()).to_string().len() <= MAX_METADATA_BYTES =>
        {
            Some(m.clone())
        }
        Some(_) => {
            return Err(reject(
                "metadata_rejected",
                "metadata must be an object of strings, at most 4 KB",
            ));
        }
    };

    Ok(PaymentEvent {
        event_id,
        event_type,
        produced_at,
        producer,
        payment_id,
        root_payment_id,
        amount,
        currency,
        provider,
        reference,
        merchant_id,
        occurred_at,
        metadata,
        content_sha256: Sha256::digest(rec.payload).into(),
    })
}

fn str_of<'a>(obj: &'a Map<String, Value>, field: &str) -> Option<&'a str> {
    obj.get(field).and_then(Value::as_str)
}

/// RFC 3339 with a literal `Z` offset only.
fn utc_field(obj: &Map<String, Value>, field: &'static str) -> Result<DateTime<Utc>, Rejection> {
    let s = str_of(obj, field).ok_or_else(|| reject("invalid_timestamp", field))?;
    let t = DateTime::parse_from_rfc3339(s).map_err(|_| reject("invalid_timestamp", field))?;
    if !s.ends_with('Z') {
        return Err(reject("timestamp_not_utc", field));
    }
    Ok(t.with_timezone(&Utc))
}

/// Accepts JSON integers only; we never touch a float even when the producer sends one.
fn amount_field(data: &Map<String, Value>, max: i64) -> Result<Cents, Rejection> {
    let Some(Value::Number(n)) = data.get("amount_cents") else {
        return Err(reject(
            "amount_not_integer",
            "amount_cents must be a JSON integer",
        ));
    };
    match n.as_i64() {
        Some(v) if v <= 0 => Err(reject("amount_non_positive", "amount_cents")),
        Some(v) if v > max => Err(reject(
            "amount_too_large",
            "amount_cents above MAX_TXN_CENTS",
        )),
        Some(v) => Cents::new(v).map_err(|_| reject("amount_too_large", "amount_cents")),
        None if n.is_u64() => Err(reject("amount_too_large", "amount_cents above i64")),
        None => Err(reject(
            "amount_not_integer",
            "amount_cents must be a JSON integer",
        )),
    }
}

/// `^[A-Za-z0-9_-]{1,64}$`
pub fn is_valid_id(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// `^[A-Z][A-Z0-9_]{1,31}$`
fn is_provider_code(s: &str) -> bool {
    let b = s.as_bytes();
    (2..=32).contains(&b.len())
        && b[0].is_ascii_uppercase()
        && b.iter()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || *c == b'_')
}

/// Trim, uppercase, drop `-` and spaces: `" a-100 "` → `"A100"`.
pub fn normalize_reference(s: &str) -> String {
    s.trim()
        .chars()
        .filter(|c| *c != '-' && *c != ' ')
        .map(|c| c.to_ascii_uppercase())
        .collect()
}

/// `^[A-Z0-9]{1,64}$`
pub fn is_normalized_reference(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

// ------------------------------------------------------------------ card numbers (PAN)

/// First field (by name) of `data` holding a PAN-like value. Scans the free-text fields
/// named in §3.1: `reference`, `merchant_id` and every `metadata` string.
fn pan_field(data: &Map<String, Value>) -> Option<String> {
    for field in ["reference", "merchant_id"] {
        if str_of(data, field).is_some_and(contains_pan) {
            return Some(field.to_owned());
        }
    }
    let meta = data.get("metadata").and_then(Value::as_object)?;
    meta.iter()
        .find(|(_, v)| v.as_str().is_some_and(contains_pan))
        .map(|(k, _)| format!("metadata.{k}"))
}

pub fn contains_pan(s: &str) -> bool {
    !pan_spans(s).is_empty()
}

/// Replaces each PAN-like run with `sha256:<16 hex> last4:<dddd>`, for DLQ records (§5.1).
pub fn redact_pans(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut last = 0;
    for (start, end, digits) in pan_spans(s) {
        out.push_str(&s[last..start]);
        let hash = Sha256::digest(&digits);
        let hex: String = hash.iter().take(8).map(|b| format!("{b:02x}")).collect();
        let last4 = String::from_utf8_lossy(&digits[digits.len() - 4..]).into_owned();
        out.push_str(&format!("sha256:{hex} last4:{last4}"));
        last = end;
    }
    out.push_str(&s[last..]);
    out
}

/// Runs of 13–19 ASCII digits (single `' '` or `'-'` allowed between digits) that pass Luhn.
/// Returns (byte start, byte end, digits).
fn pan_spans(s: &str) -> Vec<(usize, usize, Vec<u8>)> {
    let b = s.as_bytes();
    let mut spans = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if !b[i].is_ascii_digit() {
            i += 1;
            continue;
        }
        let start = i;
        let mut digits = Vec::new();
        let mut end = i;
        while i < b.len() {
            if b[i].is_ascii_digit() {
                digits.push(b[i]);
                i += 1;
                end = i;
            } else if (b[i] == b' ' || b[i] == b'-') && b.get(i + 1).is_some_and(u8::is_ascii_digit)
            {
                i += 1;
            } else {
                break;
            }
        }
        if (13..=19).contains(&digits.len()) && luhn_ok(&digits) {
            spans.push((start, end, digits));
        }
        i = end.max(start + 1);
    }
    spans
}

fn luhn_ok(digits: &[u8]) -> bool {
    let sum: u32 = digits
        .iter()
        .rev()
        .enumerate()
        .map(|(i, d)| {
            let d = u32::from(d - b'0');
            if i % 2 == 1 {
                let x = d * 2;
                if x > 9 { x - 9 } else { x }
            } else {
                d
            }
        })
        .sum();
    sum % 10 == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const KEY: &str = "pay_A100";

    fn broker_ts() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-27T10:14:05Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    fn valid() -> Value {
        json!({
            "event_id": "0193a7c2-6d4e-7a1b-8c3d-1234567890ab",
            "event_type": "payment.captured",
            "schema_version": 1,
            "produced_at": "2026-11-27T10:14:04Z",
            "producer": "payments",
            "data": {
                "payment_id": "pay_A100",
                "amount_cents": 50000,
                "currency": "USD",
                "provider": "CARD_PROCESSOR",
                "reference": " a-100 ",
                "merchant_id": "m_cafe_luna",
                "occurred_at": "2026-11-27T10:14:03Z",
                "metadata": { "channel": "pos" }
            }
        })
    }

    fn run(v: &Value, key: Option<&str>, ts: DateTime<Utc>) -> Result<PaymentEvent, Rejection> {
        let payload = serde_json::to_vec(v).unwrap();
        validate(
            &Record {
                key,
                payload: &payload,
                timestamp: ts,
            },
            &ContractConfig::defaults(),
        )
    }

    fn reason(v: &Value, key: Option<&str>) -> &'static str {
        run(v, key, broker_ts())
            .expect_err("should be rejected")
            .reason
    }

    fn refund() -> Value {
        let mut v = valid();
        v["event_type"] = json!("payment.refunded");
        v["data"]["payment_id"] = json!("ref_1");
        v["data"]["root_payment_id"] = json!("pay_A100");
        v
    }

    #[test]
    fn valid_capture_is_typed_and_normalized() {
        let e = run(&valid(), Some(KEY), broker_ts()).unwrap();
        assert_eq!(e.event_type, EventType::Captured);
        assert_eq!(e.amount.get(), 50_000);
        assert_eq!(e.signed_amount().get(), 50_000);
        assert_eq!(e.reference, "A100");
        assert_eq!(
            e.business_date(),
            NaiveDate::from_ymd_opt(2026, 11, 27).unwrap()
        );
        assert_eq!(e.root_payment_id, None);
    }

    #[test]
    fn refund_is_keyed_by_root_and_negative() {
        let e = run(&refund(), Some(KEY), broker_ts()).unwrap();
        assert_eq!(e.signed_amount().get(), -50_000);
        assert_eq!(reason(&refund(), Some("ref_1")), "key_mismatch");
    }

    #[test]
    fn producer_retry_hours_later_is_still_valid() {
        // Same envelope redelivered by an at-least-once producer: must not be DLQ'd as skew.
        let later = broker_ts() + TimeDelta::hours(6);
        assert!(run(&valid(), Some(KEY), later).is_ok());
    }

    #[test]
    fn explicit_null_root_and_metadata_are_absent() {
        let mut v = valid();
        v["data"]["root_payment_id"] = Value::Null;
        v["data"]["metadata"] = Value::Null;
        assert!(run(&v, Some(KEY), broker_ts()).is_ok());
    }

    #[test]
    fn unknown_data_fields_are_ignored() {
        let mut v = valid();
        v["data"]["added_in_a_later_minor_version"] = json!("x");
        assert!(run(&v, Some(KEY), broker_ts()).is_ok());
    }

    #[test]
    fn every_reason_code() {
        type Mutate = fn(&mut Value);
        let cases: &[(&str, Mutate)] = &[
            ("malformed_json", |v| *v = json!([1, 2])),
            ("malformed_json", |v| v["data"] = json!("x")),
            ("pan_detected", |v| {
                v["data"]["metadata"]["note"] = json!("card 4111 1111 1111 1111")
            }),
            ("pan_detected", |v| {
                v["data"]["reference"] = json!("4111111111111111")
            }),
            ("pan_detected", |v| {
                v["data"]["merchant_id"] = json!("4111-1111-1111-1111")
            }),
            ("invalid_event_id", |v| v["event_id"] = json!("not-a-uuid")),
            ("invalid_event_id", |v| {
                v["event_id"] = json!("550e8400-e29b-41d4-a716-446655440000")
            }),
            ("unknown_event_type", |v| {
                v["event_type"] = json!("payment.voided")
            }),
            ("unsupported_schema_version", |v| {
                v["schema_version"] = json!(2)
            }),
            ("unsupported_schema_version", |v| {
                v["schema_version"] = json!("1")
            }),
            ("invalid_timestamp", |v| {
                v["produced_at"] = json!("yesterday")
            }),
            ("timestamp_not_utc", |v| {
                v["produced_at"] = json!("2026-11-27T04:14:04-06:00")
            }),
            ("timestamp_not_utc", |v| {
                v["data"]["occurred_at"] = json!("2026-11-27T10:14:03+00:00")
            }),
            ("produced_at_skew", |v| {
                v["produced_at"] = json!("2026-11-27T10:30:00Z")
            }),
            ("unknown_producer", |v| v["producer"] = json!("someone")),
            ("invalid_payment_id", |v| {
                v["data"]["payment_id"] = json!("pay A100")
            }),
            ("invalid_payment_id", |v| {
                v["data"]["payment_id"] = json!("")
            }),
            ("invalid_payment_id", |v| {
                v["data"]["payment_id"] = json!("x".repeat(65))
            }),
            ("invalid_payment_id", |v| {
                v["data"]["payment_id"] = json!(100)
            }),
            ("unexpected_root", |v| {
                v["data"]["root_payment_id"] = json!("pay_A100")
            }),
            ("missing_root", |v| {
                v["event_type"] = json!("payment.chargeback")
            }),
            ("invalid_root_payment_id", |v| {
                v["data"]["root_payment_id"] = json!("bad id")
            }),
            ("amount_not_integer", |v| {
                v["data"]["amount_cents"] = json!(1220.0)
            }),
            ("amount_not_integer", |v| {
                v["data"]["amount_cents"] = json!("1220")
            }),
            ("amount_not_integer", |v| {
                v["data"]
                    .as_object_mut()
                    .unwrap()
                    .remove("amount_cents")
                    .map(drop)
                    .unwrap()
            }),
            ("amount_non_positive", |v| {
                v["data"]["amount_cents"] = json!(0)
            }),
            ("amount_non_positive", |v| {
                v["data"]["amount_cents"] = json!(-5)
            }),
            ("amount_too_large", |v| {
                v["data"]["amount_cents"] = json!(1_000_000_001)
            }),
            ("amount_too_large", |v| {
                v["data"]["amount_cents"] = json!(u64::MAX)
            }),
            ("unsupported_currency", |v| {
                v["data"]["currency"] = json!("MXN")
            }),
            ("unsupported_currency", |v| {
                v["data"]["currency"] = json!("usd")
            }),
            ("unknown_provider", |v| {
                v["data"]["provider"] = json!("PROSA")
            }),
            ("invalid_reference", |v| {
                v["data"]["reference"] = json!("  ")
            }),
            ("invalid_reference", |v| {
                v["data"]["reference"] = json!("A/100")
            }),
            ("invalid_reference", |v| {
                v["data"]["reference"] = json!("ÁB")
            }),
            ("invalid_merchant_id", |v| {
                v["data"]["merchant_id"] = json!("m cafe")
            }),
            ("timestamp_out_of_range", |v| {
                v["data"]["occurred_at"] = json!("2026-08-01T00:00:00Z")
            }),
            ("timestamp_out_of_range", |v| {
                v["data"]["occurred_at"] = json!("2026-11-27T10:30:00Z")
            }),
            ("metadata_rejected", |v| {
                v["data"]["metadata"] = json!({ "n": 1 })
            }),
            ("metadata_rejected", |v| v["data"]["metadata"] = json!("x")),
            ("metadata_rejected", |v| {
                v["data"]["metadata"] = json!({ "big": "x".repeat(5000) })
            }),
        ];
        for (want, mutate) in cases {
            let mut v = valid();
            mutate(&mut v);
            assert_eq!(reason(&v, Some(KEY)), *want, "case {want}: {v}");
        }
        let truncated = br#"{"event_id": "#;
        let rec = Record {
            key: Some(KEY),
            payload: truncated,
            timestamp: broker_ts(),
        };
        assert_eq!(
            validate(&rec, &ContractConfig::defaults())
                .unwrap_err()
                .reason,
            "malformed_json"
        );
        assert_eq!(reason(&valid(), None), "key_mismatch");
    }

    #[test]
    fn content_hash_differs_when_content_differs() {
        let a = run(&valid(), Some(KEY), broker_ts()).unwrap();
        let mut v = valid();
        v["data"]["amount_cents"] = json!(50001);
        let b = run(&v, Some(KEY), broker_ts()).unwrap();
        assert_eq!(a.event_id, b.event_id);
        assert_ne!(a.content_sha256, b.content_sha256);
    }

    #[test]
    fn pan_detection_and_redaction() {
        assert!(contains_pan("4111111111111111"));
        assert!(!contains_pan("4111111111111112")); // fails Luhn
        assert!(!contains_pan("411111111111")); // 12 digits
        assert!(!contains_pan("order 12345 ref A100"));
        let r = redact_pans("paid with 4111 1111 1111 1111 today");
        assert!(
            r.starts_with("paid with sha256:") && r.ends_with(" last4:1111 today"),
            "{r}"
        );
        assert!(!contains_pan(&r));
    }

    #[test]
    fn config_validation() {
        assert!(ContractConfig::defaults().validate().is_ok());
        let bad = |f: fn(&mut ContractConfig)| {
            let mut c = ContractConfig::defaults();
            f(&mut c);
            c.validate().is_err()
        };
        assert!(bad(|c| c.max_txn_cents = 0));
        assert!(bad(|c| c.max_txn_cents = MAX_TXN_CENTS_LIMIT + 1));
        assert!(bad(|c| c.allowed_currencies = vec!["usd".into()]));
        assert!(bad(|c| c.allowed_currencies.clear()));
        assert!(bad(|c| c.providers = vec!["card processor".into()]));
        assert!(bad(|c| c.producers = vec![String::new()]));
    }
}
