//! Adapter for provider `CARD_PROCESSOR` (docs/PLAN.md §3.3, §8). The format is made up
//! until a real spec exists. One file is UTF-8 text, `\n` or `\r\n` line endings, fields
//! separated by `,`, no quoting (a field may not contain `,`):
//!
//! ```text
//! kind,reference,txn_time,value_date,currency,gross,fee,net         <- line 1: header, exactly this
//! txn,ORD-1001,2026-12-07T21:30:00-05:00,2026-12-09,USD,100.00,2.90,97.10
//! txn,,2026-12-08T10:00:00Z,2026-12-10,USD,-25.00,0.00,-25.00        <- refund, no reference
//! batch,B-77,2026-12-08T00:00:00Z,2026-12-10,USD,75.00,2.90,72.10
//! TRAILER,3,144.20                                                   <- last line
//! ```
//!
//! - `kind`: `txn` | `batch` | `fee` | `adjustment`.
//! - `reference`: optional; normalized as in §3.1 (`ORD-1001` → `ORD1001`).
//! - `txn_time`: RFC 3339 with the provider's own offset; we keep its **UTC date** as `txn_date`.
//! - `value_date`: `YYYY-MM-DD`, the settlement date, already a date.
//! - `gross`, `fee`, `net`: decimal text with `.` and at most 2 decimals, signed, already in
//!   **merchant view** (money to the merchant is `+`; a fee charged is a positive `fee`).
//!   `net` must equal `gross − fee`.
//! - Trailer: `TRAILER,<number of data lines>,<sum of net over parsed lines>`. Data lines are
//!   every line between header and trailer, parsed or rejected.

use chrono::{DateTime, NaiveDate, Utc};

use crate::contract::{contains_pan, is_normalized_reference, normalize_reference};
use crate::ingest::{Line, Settings};
use crate::money::{AmountFormat, Cents, parse_cents};

pub const PROVIDER: &str = "CARD_PROCESSOR";
pub const HEADER: &str = "kind,reference,txn_time,value_date,currency,gross,fee,net";
const TRAILER_TAG: &str = "TRAILER";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trailer {
    pub line_count: i64,
    pub net_total: Cents,
}

pub fn is_trailer(raw: &str) -> bool {
    raw.split(',').next() == Some(TRAILER_TAG)
}

/// `None` if the trailer is malformed.
pub fn parse_trailer(raw: &str) -> Option<Trailer> {
    let f: Vec<&str> = raw.split(',').collect();
    let [TRAILER_TAG, count, total] = f.as_slice() else {
        return None;
    };
    if count.is_empty() || !count.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(Trailer {
        line_count: count.parse().ok()?,
        net_total: parse_cents(total, AmountFormat::SIGNED).ok()?,
    })
}

/// One data line, or the reason code it is rejected with.
pub fn parse_line(raw: &str, s: &Settings) -> Result<Line, &'static str> {
    if contains_pan(raw) {
        return Err("pan_detected");
    }
    let f: Vec<&str> = raw.split(',').collect();
    let [
        kind,
        reference,
        txn_time,
        value_date,
        currency,
        gross,
        fee,
        net,
    ] = f.as_slice()
    else {
        return Err("wrong_field_count");
    };
    let kind = match *kind {
        "txn" => "txn",
        "batch" => "batch",
        "fee" => "fee",
        "adjustment" => "adjustment",
        _ => return Err("invalid_kind"),
    };
    let reference = match normalize_reference(reference) {
        r if r.is_empty() => None,
        r if is_normalized_reference(&r) => Some(r),
        _ => return Err("invalid_reference"),
    };
    let txn_date = DateTime::parse_from_rfc3339(txn_time)
        .map_err(|_| "invalid_txn_time")?
        .with_timezone(&Utc)
        .date_naive();
    let value_date =
        NaiveDate::parse_from_str(value_date, "%Y-%m-%d").map_err(|_| "invalid_value_date")?;
    if !s.allowed_currencies.iter().any(|c| c == currency) {
        return Err("unsupported_currency");
    }
    let amount = |v: &str, code| parse_cents(v.trim(), AmountFormat::SIGNED).map_err(|_| code);
    let gross = amount(gross, "invalid_gross")?;
    let fee = amount(fee, "invalid_fee")?;
    let net = amount(net, "invalid_net")?;

    if gross == Cents::ZERO {
        return Err("gross_zero");
    }
    let max = s.max_settlement_line_cents;
    if [gross, fee, net].iter().any(|c| c.get().abs() > max)
        || (kind != "batch" && gross.get().abs() > s.max_txn_cents)
    {
        return Err("amount_too_large");
    }
    if gross.checked_sub(fee) != Ok(net) {
        return Err("net_mismatch");
    }
    Ok(Line {
        kind,
        reference,
        txn_date,
        value_date,
        currency: (*currency).to_owned(),
        gross,
        fee,
        net,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s() -> Settings {
        Settings::defaults("unused".into())
    }

    fn date(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    #[test]
    fn parses_a_line_and_converts_txn_time_to_utc_date() {
        let l = parse_line(
            "txn,ord-1001,2026-12-07T21:30:00-05:00,2026-12-09,USD,100.00,2.9,97.10",
            &s(),
        )
        .unwrap();
        assert_eq!(l.kind, "txn");
        assert_eq!(l.reference.as_deref(), Some("ORD1001"));
        assert_eq!(l.txn_date, date("2026-12-08")); // 02:30 UTC next day
        assert_eq!(l.value_date, date("2026-12-09"));
        assert_eq!(
            (l.gross.get(), l.fee.get(), l.net.get()),
            (10000, 290, 9710)
        );
    }

    #[test]
    fn empty_reference_is_none_and_refunds_are_negative() {
        let l = parse_line(
            "txn,,2026-12-08T10:00:00Z,2026-12-10,USD,-25.00,0.00,-25.00",
            &s(),
        )
        .unwrap();
        assert_eq!(l.reference, None);
        assert_eq!(l.gross.get(), -2500);
    }

    #[test]
    fn reason_codes() {
        let ok = [
            "txn",
            "R1",
            "2026-12-08T10:00:00Z",
            "2026-12-10",
            "USD",
            "10.00",
            "1.00",
            "9.00",
        ];
        let with = |i: usize, v: &'static str| {
            let mut f = ok;
            f[i] = v;
            parse_line(&f.join(","), &s())
        };
        assert!(with(0, "txn").is_ok());
        assert_eq!(with(0, "sale").unwrap_err(), "invalid_kind");
        assert_eq!(with(1, "R_1").unwrap_err(), "invalid_reference");
        assert_eq!(with(1, "4111 1111 1111 1111").unwrap_err(), "pan_detected");
        assert_eq!(with(2, "2026-12-08 10:00").unwrap_err(), "invalid_txn_time");
        assert_eq!(with(3, "12/10/2026").unwrap_err(), "invalid_value_date");
        assert_eq!(with(4, "EUR").unwrap_err(), "unsupported_currency");
        assert_eq!(with(5, "10.005").unwrap_err(), "invalid_gross");
        assert_eq!(with(6, "1e2").unwrap_err(), "invalid_fee");
        assert_eq!(with(7, "+9.00").unwrap_err(), "invalid_net");
        assert_eq!(with(7, "9.01").unwrap_err(), "net_mismatch");
        assert_eq!(
            parse_line("txn,R1,2026-12-08T10:00:00Z,2026-12-10,USD,0,0,0", &s()).unwrap_err(),
            "gross_zero"
        );
        assert_eq!(
            parse_line("txn,R1,2026-12-08T10:00:00Z,2026-12-10,USD", &s()).unwrap_err(),
            "wrong_field_count"
        );
    }

    #[test]
    fn only_batch_lines_may_exceed_max_txn() {
        let big = "20000000.00"; // $20M > default MAX_TXN_CENTS ($10M)
        let line = |kind: &str| {
            parse_line(
                &format!("{kind},R1,2026-12-08T10:00:00Z,2026-12-10,USD,{big},0,{big}"),
                &s(),
            )
        };
        assert_eq!(line("txn").unwrap_err(), "amount_too_large");
        assert!(line("batch").is_ok());
    }

    #[test]
    fn trailer() {
        assert!(is_trailer("TRAILER,3,144.20"));
        assert!(!is_trailer("txn,TRAILER"));
        assert_eq!(
            parse_trailer("TRAILER,3,-144.20"),
            Some(Trailer {
                line_count: 3,
                net_total: Cents::new(-14420).unwrap()
            })
        );
        for bad in [
            "TRAILER,3",
            "TRAILER,-3,1.00",
            "TRAILER,3,1.001",
            "TRAILER,,1.00",
        ] {
            assert_eq!(parse_trailer(bad), None, "{bad}");
        }
    }
}
