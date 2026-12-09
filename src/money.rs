//! Money as integer cents (docs/PLAN.md §4). `12.20` is `1220`. No floats, ever:
//! amounts are parsed from their text, and floats are a lint error crate-wide.

use std::borrow::Cow;
use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Largest magnitude allowed for any single amount: 2^53 − 1, so JavaScript
/// consumers of our JSON can never lose precision.
pub const MAX_ABS_CENTS: i64 = (1_i64 << 53) - 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum MoneyError {
    #[error("malformed amount")]
    Malformed,
    #[error("amount contains whitespace")]
    Whitespace,
    #[error("explicit '+' sign")]
    ExplicitPlus,
    #[error("sign not allowed for this field")]
    SignNotAllowed,
    #[error("negative zero")]
    NegativeZero,
    #[error("more than 2 decimal digits")]
    TooManyDecimals,
    #[error("amount out of range")]
    OutOfRange,
}

impl MoneyError {
    /// Stable reason code used in DLQ records and rejected lines.
    pub fn code(self) -> &'static str {
        match self {
            Self::Malformed => "malformed",
            Self::Whitespace => "whitespace",
            Self::ExplicitPlus => "explicit_plus",
            Self::SignNotAllowed => "sign_not_allowed",
            Self::NegativeZero => "negative_zero",
            Self::TooManyDecimals => "too_many_decimals",
            Self::OutOfRange => "out_of_range",
        }
    }
}

/// A single amount in cents, always within ±`MAX_ABS_CENTS`.
/// Deserializes only from a JSON integer: `1220.0` and `"1220"` are errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "i64", into = "i64")]
pub struct Cents(i64);

impl Cents {
    pub const ZERO: Cents = Cents(0);

    pub fn new(v: i64) -> Result<Self, MoneyError> {
        if (-MAX_ABS_CENTS..=MAX_ABS_CENTS).contains(&v) {
            Ok(Self(v))
        } else {
            Err(MoneyError::OutOfRange)
        }
    }

    pub fn get(self) -> i64 {
        self.0
    }

    pub fn checked_add(self, other: Self) -> Result<Self, MoneyError> {
        self.0
            .checked_add(other.0)
            .ok_or(MoneyError::OutOfRange)
            .and_then(Self::new)
    }

    pub fn checked_sub(self, other: Self) -> Result<Self, MoneyError> {
        self.0
            .checked_sub(other.0)
            .ok_or(MoneyError::OutOfRange)
            .and_then(Self::new)
    }

    /// Infallible: the valid range is symmetric.
    pub fn negated(self) -> Self {
        Self(-self.0)
    }
}

impl TryFrom<i64> for Cents {
    type Error = MoneyError;
    fn try_from(v: i64) -> Result<Self, Self::Error> {
        Self::new(v)
    }
}

impl From<Cents> for i64 {
    fn from(c: Cents) -> i64 {
        c.0
    }
}

/// `1220` → `12.20`, `-5` → `-0.05`. Inverse of `parse_cents` with `AmountFormat::SIGNED`.
impl fmt::Display for Cents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let sign = if self.0 < 0 { "-" } else { "" };
        let abs = self.0.unsigned_abs();
        write!(f, "{sign}{}.{:02}", abs / 100, abs % 100)
    }
}

/// Sum of many amounts. i128, so no realistic day of volume can overflow it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Total(i128);

impl Total {
    pub fn checked_add(self, c: Cents) -> Result<Self, MoneyError> {
        self.0
            .checked_add(i128::from(c.0))
            .map(Self)
            .ok_or(MoneyError::OutOfRange)
    }

    pub fn get(self) -> i128 {
        self.0
    }
}

/// How a provider writes amounts. Declared per adapter, never guessed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AmountFormat {
    pub decimal_sep: char,
    pub thousands_sep: Option<char>,
    pub allow_sign: bool,
}

impl AmountFormat {
    pub const PLAIN: Self = Self {
        decimal_sep: '.',
        thousands_sep: None,
        allow_sign: false,
    };
    pub const SIGNED: Self = Self {
        decimal_sep: '.',
        thousands_sep: None,
        allow_sign: true,
    };
}

/// Parses `"12.20"` into `Cents(1220)` working on the digits only (§4.2).
/// Callers trim; this function rejects any whitespace.
pub fn parse_cents(s: &str, fmt: AmountFormat) -> Result<Cents, MoneyError> {
    if s.chars().any(char::is_whitespace) {
        return Err(MoneyError::Whitespace);
    }
    let (negative, body) = match s.strip_prefix('-') {
        Some(_) if !fmt.allow_sign => return Err(MoneyError::SignNotAllowed),
        Some(rest) => (true, rest),
        None => (false, s),
    };
    if body.starts_with('+') {
        return Err(MoneyError::ExplicitPlus);
    }
    let (int_part, frac_part) = match body.split_once(fmt.decimal_sep) {
        Some((i, f)) => (i, Some(f)),
        None => (body, None),
    };

    let int_digits = strip_thousands(int_part, fmt.thousands_sep)?;
    let mut cents = digits_to_i64(&int_digits)?
        .checked_mul(100)
        .ok_or(MoneyError::OutOfRange)?;

    if let Some(frac) = frac_part {
        let frac_value = match frac.len() {
            1 => digits_to_i64(frac)? * 10, // "12.2" → 20; at most 90
            2 => digits_to_i64(frac)?,      // at most 99
            0 => return Err(MoneyError::Malformed),
            _ if frac.bytes().all(|b| b.is_ascii_digit()) => {
                return Err(MoneyError::TooManyDecimals);
            }
            _ => return Err(MoneyError::Malformed),
        };
        cents = cents
            .checked_add(frac_value)
            .ok_or(MoneyError::OutOfRange)?;
    }

    if negative {
        if cents == 0 {
            return Err(MoneyError::NegativeZero);
        }
        cents = -cents;
    }
    Cents::new(cents)
}

/// ASCII digits only: `char::is_numeric` would accept full-width and other scripts.
fn digits_to_i64(s: &str) -> Result<i64, MoneyError> {
    if s.is_empty() {
        return Err(MoneyError::Malformed);
    }
    s.bytes().try_fold(0_i64, |acc, b| {
        if !b.is_ascii_digit() {
            return Err(MoneyError::Malformed);
        }
        acc.checked_mul(10)
            .and_then(|v| v.checked_add(i64::from(b - b'0')))
            .ok_or(MoneyError::OutOfRange)
    })
}

/// `"1,234,567"` → `"1234567"` when `,` is the declared separator. Groups must be well
/// formed (first 1–3 digits, then exactly 3), so `"12,34"` is rejected rather than guessed.
fn strip_thousands(int_part: &str, sep: Option<char>) -> Result<Cow<'_, str>, MoneyError> {
    let Some(sep) = sep.filter(|c| int_part.contains(*c)) else {
        return Ok(Cow::Borrowed(int_part));
    };
    let mut groups = int_part.split(sep);
    let first = groups.next().unwrap_or_default();
    let mut out = String::with_capacity(int_part.len());
    if !(1..=3).contains(&first.len()) {
        return Err(MoneyError::Malformed);
    }
    out.push_str(first);
    for g in groups {
        if g.len() != 3 {
            return Err(MoneyError::Malformed);
        }
        out.push_str(g);
    }
    Ok(Cow::Owned(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    const US_THOUSANDS: AmountFormat = AmountFormat {
        decimal_sep: '.',
        thousands_sep: Some(','),
        allow_sign: true,
    };

    #[test]
    fn parse_table() {
        use MoneyError::*;
        let s = AmountFormat::SIGNED;
        let cases: &[(&str, AmountFormat, Result<i64, MoneyError>)] = &[
            ("12.20", s, Ok(1220)),
            ("12.2", s, Ok(1220)),
            ("12", s, Ok(1200)),
            ("0.05", s, Ok(5)),
            ("00012.20", s, Ok(1220)),
            ("-3.00", s, Ok(-300)),
            ("-3.00", AmountFormat::PLAIN, Err(SignNotAllowed)),
            ("0.00", s, Ok(0)),
            ("-0.00", s, Err(NegativeZero)),
            ("-0", s, Err(NegativeZero)),
            ("+12.20", s, Err(ExplicitPlus)),
            (" 12.20", s, Err(Whitespace)),
            ("12.20 ", s, Err(Whitespace)),
            (".5", s, Err(Malformed)),
            ("12.", s, Err(Malformed)),
            ("12.205", s, Err(TooManyDecimals)),
            ("1e3", s, Err(Malformed)),
            ("NaN", s, Err(Malformed)),
            ("", s, Err(Malformed)),
            ("-", s, Err(Malformed)),
            ("12.2.0", s, Err(Malformed)),
            ("１２.２０", s, Err(Malformed)),
            ("1,234.00", s, Err(Malformed)),
            ("1,234.00", US_THOUSANDS, Ok(123_400)),
            ("1,234,567.89", US_THOUSANDS, Ok(123_456_789)),
            ("12,34.00", US_THOUSANDS, Err(Malformed)),
            (",234.00", US_THOUSANDS, Err(Malformed)),
            ("99999999999999999999", s, Err(OutOfRange)),
            ("90071992547409.91", s, Ok(MAX_ABS_CENTS)),
            ("90071992547409.92", s, Err(OutOfRange)),
            ("-90071992547409.91", s, Ok(-MAX_ABS_CENTS)),
        ];
        for (input, fmt, want) in cases {
            let got = parse_cents(input, *fmt).map(Cents::get);
            assert_eq!(got, *want, "input {input:?}");
        }
    }

    #[test]
    fn display() {
        assert_eq!(Cents::new(1220).unwrap().to_string(), "12.20");
        assert_eq!(Cents::new(-5).unwrap().to_string(), "-0.05");
        assert_eq!(Cents::ZERO.to_string(), "0.00");
    }

    #[test]
    fn json_accepts_only_integers() {
        assert_eq!(serde_json::from_str::<Cents>("1220").unwrap().get(), 1220);
        assert!(serde_json::from_str::<Cents>("1220.0").is_err());
        assert!(serde_json::from_str::<Cents>("\"1220\"").is_err());
        assert!(serde_json::from_str::<Cents>("9007199254740992").is_err()); // 2^53
        assert_eq!(
            serde_json::to_string(&Cents::new(1220).unwrap()).unwrap(),
            "1220"
        );
    }

    #[test]
    fn checked_arithmetic_at_the_boundary() {
        let max = Cents::new(MAX_ABS_CENTS).unwrap();
        let one = Cents::new(1).unwrap();
        assert_eq!(max.checked_add(one), Err(MoneyError::OutOfRange));
        assert_eq!(max.negated().checked_sub(one), Err(MoneyError::OutOfRange));
        assert_eq!(max.checked_sub(one).unwrap().get(), MAX_ABS_CENTS - 1);
        assert_eq!(Cents::new(i64::MIN), Err(MoneyError::OutOfRange));
        assert_eq!(
            Total(i128::MAX).checked_add(one),
            Err(MoneyError::OutOfRange)
        );
    }

    #[test]
    fn million_amount_total_matches_reference_fold() {
        // Deterministic LCG so the test is reproducible without a rand dependency.
        let mut x: u64 = 0x2545_F491_4F6C_DD1D;
        let mut total = Total::default();
        let mut reference: i128 = 0;
        for _ in 0..1_000_000 {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let v = i64::try_from(x >> 11).unwrap() % MAX_ABS_CENTS; // 53-bit magnitude
            let v = if x & 1 == 0 { v } else { -v };
            total = total.checked_add(Cents::new(v).unwrap()).unwrap();
            reference += i128::from(v);
        }
        assert_eq!(total.get(), reference);
    }

    proptest! {
        #[test]
        fn display_then_parse_round_trips(v in -MAX_ABS_CENTS..=MAX_ABS_CENTS) {
            let c = Cents::new(v).unwrap();
            prop_assert_eq!(parse_cents(&c.to_string(), AmountFormat::SIGNED), Ok(c));
        }

        #[test]
        fn parse_never_panics(s in "\\PC{0,24}") {
            let _ = parse_cents(&s, US_THOUSANDS);
        }
    }
}
