//! Pure matching for one group (docs/PLAN.md §3.3, design step 6). No I/O.
//!
//! Rounds run strictest first; each sees only what is still unpaired. A pairing is made only
//! when it is unique **in both directions**: the system never guesses. Everything left over
//! becomes exactly one exception, so `matched + exceptions == inputs` always holds.

use std::collections::{HashMap, HashSet};

use chrono::{NaiveDate, TimeDelta};

use crate::money::{Cents, MoneyError, Total};

/// Internal money movement, signed (captures `+`, refunds/chargebacks `−`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Txn {
    pub payment_id: String,
    pub reference: String,
    pub amount: Cents,
    pub business_date: NaiveDate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LineKind {
    Txn,
    /// A deposit / settlement batch total: checked by the aggregate round only.
    Batch,
    Fee,
    Adjustment,
}

/// Provider settlement line, merchant view (money to the merchant is `+`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Line {
    pub id: i64,
    pub kind: LineKind,
    pub reference: Option<String>,
    pub gross: Cents,
    pub fee: Cents,
    pub net: Cents,
    pub txn_date: NaiveDate,
    pub value_date: NaiveDate,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RuleRef {
    pub rule_id: String,
    pub version: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuleKind {
    /// R1: same reference and same amount.
    RefAmount { window_days: u8 },
    /// R2: line without reference, same amount, unique candidate both ways.
    AmountDate { window_days: u8 },
    /// R3: one payment split into several lines with the same reference.
    Split { window_days: u8 },
    /// R4: a batch line equals the sum of `net` of the lines with its value date.
    Deposit,
}

/// One row of `match_rules`, in the order they run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rule {
    pub id: RuleRef,
    pub kind: RuleKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchKind {
    OneToOne,
    OneToMany,
    Aggregate,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Match {
    pub rule: RuleRef,
    pub kind: MatchKind,
    pub payment_ids: Vec<String>,
    pub line_ids: Vec<i64>,
    /// Sum of `fee` over the matched lines; recorded, not an exception.
    pub fee: Cents,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Category {
    MissingAtProvider,
    MissingInternal,
    AmountMismatch,
    Ambiguous,
    DepositMismatch,
}

impl Category {
    /// Matches the `exceptions.category` CHECK constraint.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MissingAtProvider => "missing_at_provider",
            Self::MissingInternal => "missing_internal",
            Self::AmountMismatch => "amount_mismatch",
            Self::Ambiguous => "ambiguous",
            Self::DepositMismatch => "deposit_mismatch",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Exception {
    pub category: Category,
    pub payment_id: Option<String>,
    pub line_id: Option<i64>,
    /// Provider − internal (§5.2).
    pub difference: Cents,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Outcome {
    pub matches: Vec<Match>,
    pub exceptions: Vec<Exception>,
}

/// Runs `rules` in order over one group. `txns` and `lines` are what the caller loaded as
/// still unmatched for the group's date window. Input order does not affect the result.
pub fn run(txns: &[Txn], lines: &[Line], rules: &[Rule]) -> Result<Outcome, MoneyError> {
    let mut st = State::new(txns, lines);
    for rule in rules {
        match rule.kind {
            RuleKind::RefAmount { window_days } => st.ref_amount(rule, window_days)?,
            RuleKind::AmountDate { window_days } => st.amount_date(rule, window_days)?,
            RuleKind::Split { window_days } => st.split(rule, window_days)?,
            RuleKind::Deposit => st.deposit(rule)?,
        }
    }
    st.leftovers()?;
    Ok(st.out)
}

struct State<'a> {
    txns: Vec<&'a Txn>,
    /// Only `LineKind::Txn` lines take part in pairing.
    lines: Vec<&'a Line>,
    batches: Vec<&'a Line>,
    /// Lines whose `net` makes up a deposit: everything except batch lines.
    all_non_batch: Vec<&'a Line>,
    txn_done: Vec<bool>,
    line_done: Vec<bool>,
    batch_done: Vec<bool>,
    txn_ambiguous: HashSet<usize>,
    line_ambiguous: HashSet<usize>,
    out: Outcome,
}

fn within(a: NaiveDate, b: NaiveDate, days: u8) -> bool {
    (a - b).abs() <= TimeDelta::days(i64::from(days))
}

impl<'a> State<'a> {
    fn new(txns: &'a [Txn], lines: &'a [Line]) -> Self {
        // Sort so the outcome is deterministic whatever order the database returned.
        let mut txns: Vec<&Txn> = txns.iter().collect();
        txns.sort_by(|a, b| a.payment_id.cmp(&b.payment_id));
        let mut all: Vec<&Line> = lines.iter().collect();
        all.sort_by_key(|l| l.id);
        let pairing: Vec<&Line> = all
            .iter()
            .copied()
            .filter(|l| l.kind == LineKind::Txn)
            .collect();
        let batches: Vec<&Line> = all
            .iter()
            .copied()
            .filter(|l| l.kind == LineKind::Batch)
            .collect();
        let all_non_batch = all
            .into_iter()
            .filter(|l| l.kind != LineKind::Batch)
            .collect();
        Self {
            txn_done: vec![false; txns.len()],
            line_done: vec![false; pairing.len()],
            batch_done: vec![false; batches.len()],
            txns,
            lines: pairing,
            batches,
            all_non_batch,
            txn_ambiguous: HashSet::new(),
            line_ambiguous: HashSet::new(),
            out: Outcome::default(),
        }
    }

    fn pair(
        &mut self,
        rule: &Rule,
        kind: MatchKind,
        t: usize,
        ls: &[usize],
    ) -> Result<(), MoneyError> {
        let mut fee = Cents::ZERO;
        for &l in ls {
            fee = fee.checked_add(self.lines[l].fee)?;
            self.line_done[l] = true;
        }
        self.txn_done[t] = true;
        self.out.matches.push(Match {
            rule: rule.id.clone(),
            kind,
            payment_ids: vec![self.txns[t].payment_id.clone()],
            line_ids: ls.iter().map(|&l| self.lines[l].id).collect(),
            fee,
        });
        Ok(())
    }

    /// Shared by R1 and R2: pair txn `t` with line `l` only if each is the other's single
    /// candidate. Otherwise mark both sides ambiguous and leave them for a person.
    fn one_to_one<K: std::hash::Hash + Eq>(
        &mut self,
        rule: &Rule,
        window: u8,
        txn_key: impl Fn(&Txn) -> Option<K>,
        line_key: impl Fn(&Line) -> Option<K>,
    ) -> Result<(), MoneyError> {
        let mut lines_by: HashMap<K, Vec<usize>> = HashMap::new();
        for (i, l) in self.lines.iter().enumerate() {
            if !self.line_done[i] {
                if let Some(k) = line_key(l) {
                    lines_by.entry(k).or_default().push(i);
                }
            }
        }
        let mut txns_by: HashMap<K, Vec<usize>> = HashMap::new();
        for (i, t) in self.txns.iter().enumerate() {
            if !self.txn_done[i] {
                if let Some(k) = txn_key(t) {
                    txns_by.entry(k).or_default().push(i);
                }
            }
        }
        let mut pairs = Vec::new();
        for (k, ts) in &txns_by {
            let Some(ls) = lines_by.get(k) else { continue };
            for &t in ts {
                let date = self.txns[t].business_date;
                let cands: Vec<usize> = ls
                    .iter()
                    .copied()
                    .filter(|&l| within(self.lines[l].txn_date, date, window))
                    .collect();
                match cands.as_slice() {
                    [] => {}
                    [l] => {
                        let l_date = self.lines[*l].txn_date;
                        let rivals = ts
                            .iter()
                            .filter(|&&o| within(self.txns[o].business_date, l_date, window))
                            .count();
                        if rivals == 1 {
                            pairs.push((t, *l));
                        } else {
                            self.txn_ambiguous.insert(t);
                            self.line_ambiguous.insert(*l);
                        }
                    }
                    many => {
                        self.txn_ambiguous.insert(t);
                        self.line_ambiguous.extend(many.iter().copied());
                    }
                }
            }
        }
        pairs.sort_unstable();
        for (t, l) in pairs {
            self.pair(rule, MatchKind::OneToOne, t, &[l])?;
        }
        Ok(())
    }

    fn ref_amount(&mut self, rule: &Rule, window: u8) -> Result<(), MoneyError> {
        self.one_to_one(
            rule,
            window,
            |t| Some((t.reference.clone(), t.amount)),
            |l| l.reference.clone().map(|r| (r, l.gross)),
        )
    }

    fn amount_date(&mut self, rule: &Rule, window: u8) -> Result<(), MoneyError> {
        self.one_to_one(
            rule,
            window,
            |t| Some(t.amount),
            |l| l.reference.is_none().then_some(l.gross),
        )
    }

    fn split(&mut self, rule: &Rule, window: u8) -> Result<(), MoneyError> {
        let mut lines_by_ref: HashMap<&str, Vec<usize>> = HashMap::new();
        for (i, l) in self.lines.iter().enumerate() {
            if let (false, Some(r)) = (self.line_done[i], l.reference.as_deref()) {
                lines_by_ref.entry(r).or_default().push(i);
            }
        }
        let mut txns_by_ref: HashMap<&str, Vec<usize>> = HashMap::new();
        for (i, t) in self.txns.iter().enumerate() {
            if !self.txn_done[i] {
                txns_by_ref.entry(t.reference.as_str()).or_default().push(i);
            }
        }
        let mut found = Vec::new();
        for (r, ts) in &txns_by_ref {
            // Two payments sharing a reference: which lines belong to which is a guess.
            let [t] = ts.as_slice() else { continue };
            let date = self.txns[*t].business_date;
            let parts: Vec<usize> = lines_by_ref
                .get(r)
                .map(|ls| {
                    ls.iter()
                        .copied()
                        .filter(|&l| within(self.lines[l].txn_date, date, window))
                        .collect()
                })
                .unwrap_or_default();
            if parts.len() < 2 {
                continue;
            }
            let sum = parts
                .iter()
                .try_fold(Total::default(), |s, &l| s.checked_add(self.lines[l].gross))?;
            if sum.get() == i128::from(self.txns[*t].amount.get()) {
                found.push((*t, parts));
            }
        }
        found.sort_unstable();
        for (t, parts) in found {
            self.pair(rule, MatchKind::OneToMany, t, &parts)?;
        }
        Ok(())
    }

    /// Each batch line must equal the sum of `net` of every non-batch line sharing its value
    /// date, whether or not those lines were paired. A mismatch is an exception, never adjusted.
    fn deposit(&mut self, rule: &Rule) -> Result<(), MoneyError> {
        for b in 0..self.batches.len() {
            if self.batch_done[b] {
                continue;
            }
            let batch = self.batches[b];
            let sum = self
                .all_non_batch
                .iter()
                .filter(|l| l.value_date == batch.value_date)
                .try_fold(Total::default(), |s, l| s.checked_add(l.net))?;
            self.batch_done[b] = true;
            if sum.get() == i128::from(batch.net.get()) {
                self.out.matches.push(Match {
                    rule: rule.id.clone(),
                    kind: MatchKind::Aggregate,
                    payment_ids: Vec::new(),
                    line_ids: vec![batch.id],
                    fee: batch.fee,
                });
            } else {
                let diff = i64::try_from(i128::from(batch.net.get()) - sum.get())
                    .map_err(|_| MoneyError::OutOfRange)?;
                self.out.exceptions.push(Exception {
                    category: Category::DepositMismatch,
                    payment_id: None,
                    line_id: Some(batch.id),
                    difference: Cents::new(diff)?,
                });
            }
        }
        Ok(())
    }

    /// Everything still unpaired becomes exactly one exception.
    fn leftovers(&mut self) -> Result<(), MoneyError> {
        // Same reference, different amount, unique both ways: one amount_mismatch for the pair.
        let mut lines_by_ref: HashMap<&str, Vec<usize>> = HashMap::new();
        for (i, l) in self.lines.iter().enumerate() {
            if let (false, Some(r)) = (self.line_done[i], l.reference.as_deref()) {
                lines_by_ref.entry(r).or_default().push(i);
            }
        }
        let mut txns_by_ref: HashMap<&str, Vec<usize>> = HashMap::new();
        for (i, t) in self.txns.iter().enumerate() {
            if !self.txn_done[i] {
                txns_by_ref.entry(t.reference.as_str()).or_default().push(i);
            }
        }
        let mut mismatches = Vec::new();
        for (r, ts) in &txns_by_ref {
            if let ([t], Some([l])) = (ts.as_slice(), lines_by_ref.get(r).map(Vec::as_slice)) {
                mismatches.push((*t, *l));
            }
        }
        mismatches.sort_unstable();
        for (t, l) in mismatches {
            self.txn_done[t] = true;
            self.line_done[l] = true;
            self.out.exceptions.push(Exception {
                category: Category::AmountMismatch,
                payment_id: Some(self.txns[t].payment_id.clone()),
                line_id: Some(self.lines[l].id),
                difference: self.lines[l].gross.checked_sub(self.txns[t].amount)?,
            });
        }

        for (i, t) in self.txns.iter().enumerate() {
            if self.txn_done[i] {
                continue;
            }
            let category = if self.txn_ambiguous.contains(&i) {
                Category::Ambiguous
            } else {
                Category::MissingAtProvider
            };
            self.out.exceptions.push(Exception {
                category,
                payment_id: Some(t.payment_id.clone()),
                line_id: None,
                difference: t.amount.negated(),
            });
        }
        for (i, l) in self.lines.iter().enumerate() {
            if self.line_done[i] {
                continue;
            }
            let category = if self.line_ambiguous.contains(&i) {
                Category::Ambiguous
            } else {
                Category::MissingInternal
            };
            self.out.exceptions.push(Exception {
                category,
                payment_id: None,
                line_id: Some(l.id),
                difference: l.gross,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn d(day: u32) -> NaiveDate {
        NaiveDate::from_ymd_opt(2026, 11, day).unwrap()
    }
    fn c(v: i64) -> Cents {
        Cents::new(v).unwrap()
    }
    fn txn(id: &str, r: &str, amt: i64) -> Txn {
        Txn {
            payment_id: id.into(),
            reference: r.into(),
            amount: c(amt),
            business_date: d(27),
        }
    }
    fn line(id: i64, r: Option<&str>, gross: i64, day: u32) -> Line {
        Line {
            id,
            kind: LineKind::Txn,
            reference: r.map(Into::into),
            gross: c(gross),
            fee: Cents::ZERO,
            net: c(gross),
            txn_date: d(day),
            value_date: d(28),
        }
    }
    fn batch(id: i64, net: i64) -> Line {
        Line {
            kind: LineKind::Batch,
            ..line(id, None, net, 28)
        }
    }
    fn rule(id: &str, kind: RuleKind) -> Rule {
        Rule {
            id: RuleRef {
                rule_id: id.into(),
                version: 1,
            },
            kind,
        }
    }
    fn rules() -> Vec<Rule> {
        vec![
            rule("r1", RuleKind::RefAmount { window_days: 1 }),
            rule("r2", RuleKind::AmountDate { window_days: 1 }),
            rule("r3", RuleKind::Split { window_days: 1 }),
            rule("r4", RuleKind::Deposit),
        ]
    }
    fn rule_of<'a>(o: &'a Outcome, payment: &str) -> Option<&'a str> {
        o.matches
            .iter()
            .find(|m| m.payment_ids.iter().any(|p| p == payment))
            .map(|m| m.rule.rule_id.as_str())
    }
    fn exception_of(
        o: &Outcome,
        payment: Option<&str>,
        line: Option<i64>,
    ) -> Option<(Category, i64)> {
        o.exceptions
            .iter()
            .find(|e| {
                (payment.is_some() && e.payment_id.as_deref() == payment)
                    || (line.is_some() && e.line_id == line)
            })
            .map(|e| (e.category, e.difference.get()))
    }

    /// The demo from the design artifact: 7 payments, 8 lines, one deposit.
    #[test]
    fn golden_demo() {
        let txns = [
            txn("p100", "A100", 50000),
            txn("p101", "A101", 120000),
            txn("p102", "A102", 8990),
            txn("p103", "A103", 35000),
            txn("p104", "A104", 200000),
            txn("p105", "A105", 7500),
            txn("p106", "A106", 64000),
        ];
        let lines = [
            line(1, Some("A100"), 50000, 27),
            line(2, Some("A101"), 120000, 27),
            line(3, Some("A102"), 8990, 28),
            line(4, None, 35000, 27),
            line(5, Some("A104"), 100000, 27),
            line(6, Some("A104"), 100000, 27),
            line(7, Some("A106"), 60400, 27),
            line(8, Some("A999"), 15000, 27),
            batch(9, 489390),
        ];
        let o = run(&txns, &lines, &rules()).unwrap();
        assert_eq!(rule_of(&o, "p100"), Some("r1"));
        assert_eq!(rule_of(&o, "p101"), Some("r1"));
        assert_eq!(
            rule_of(&o, "p102"),
            Some("r1"),
            "one day apart is inside the window"
        );
        assert_eq!(rule_of(&o, "p103"), Some("r2"));
        assert_eq!(rule_of(&o, "p104"), Some("r3"));
        assert_eq!(
            exception_of(&o, Some("p105"), None),
            Some((Category::MissingAtProvider, -7500))
        );
        assert_eq!(
            exception_of(&o, Some("p106"), None),
            Some((Category::AmountMismatch, -3600))
        );
        assert_eq!(
            exception_of(&o, None, Some(8)),
            Some((Category::MissingInternal, 15000))
        );
        assert!(
            o.matches
                .iter()
                .any(|m| m.kind == MatchKind::Aggregate && m.line_ids == [9])
        );
        assert_eq!(o.exceptions.len(), 3);
    }

    #[test]
    fn r1_needs_reference_and_amount_inside_window() {
        let o = run(
            &[txn("p", "A1", 100)],
            &[line(1, Some("A1"), 100, 27)],
            &rules(),
        )
        .unwrap();
        assert_eq!(rule_of(&o, "p"), Some("r1"));
        let o = run(
            &[txn("p", "A1", 100)],
            &[line(1, Some("A1"), 100, 30)],
            &rules(),
        )
        .unwrap();
        assert_eq!(rule_of(&o, "p"), None, "3 days apart is outside the window");
    }

    #[test]
    fn never_guesses_between_two_candidates() {
        // R2: two blank lines with the same amount.
        let o = run(
            &[txn("p", "A1", 350)],
            &[line(1, None, 350, 27), line(2, None, 350, 27)],
            &rules(),
        )
        .unwrap();
        assert!(o.matches.is_empty());
        assert_eq!(
            exception_of(&o, Some("p"), None).unwrap().0,
            Category::Ambiguous
        );
        assert_eq!(
            exception_of(&o, None, Some(1)).unwrap().0,
            Category::Ambiguous
        );
        assert_eq!(
            exception_of(&o, None, Some(2)).unwrap().0,
            Category::Ambiguous
        );
        // R2 in the other direction: two payments, one blank line.
        let o = run(
            &[txn("p1", "A1", 350), txn("p2", "A2", 350)],
            &[line(1, None, 350, 27)],
            &rules(),
        )
        .unwrap();
        assert!(o.matches.is_empty());
        assert_eq!(
            exception_of(&o, None, Some(1)).unwrap().0,
            Category::Ambiguous
        );
    }

    #[test]
    fn r3_split_must_sum_exactly() {
        let ls = [line(1, Some("A1"), 1000, 27), line(2, Some("A1"), 999, 27)];
        let o = run(&[txn("p", "A1", 2000)], &ls, &rules()).unwrap();
        assert!(o.matches.is_empty());
        assert_eq!(
            exception_of(&o, Some("p"), None).unwrap().0,
            Category::MissingAtProvider
        );
    }

    #[test]
    fn refunds_are_negative_on_both_sides() {
        let o = run(
            &[txn("r", "A1", -500)],
            &[line(1, Some("A1"), -500, 27)],
            &rules(),
        )
        .unwrap();
        assert_eq!(rule_of(&o, "r"), Some("r1"));
    }

    #[test]
    fn fee_is_recorded_on_the_match() {
        let l = Line {
            fee: c(15),
            net: c(485),
            ..line(1, Some("A1"), 500, 27)
        };
        let o = run(&[txn("p", "A1", 500)], &[l], &rules()).unwrap();
        assert_eq!(o.matches[0].fee.get(), 15);
    }

    #[test]
    fn deposit_mismatch_is_an_exception() {
        let o = run(
            &[],
            &[line(1, Some("A1"), 500, 27), batch(2, 400)],
            &rules(),
        )
        .unwrap();
        assert_eq!(
            exception_of(&o, None, Some(2)),
            Some((Category::DepositMismatch, -100))
        );
    }

    #[test]
    fn deposit_sum_past_i64_uses_i128() {
        // 2000 × +max then 2000 × −max: the running sum passes i64::MAX, the total is 0.
        let max = crate::money::MAX_ABS_CENTS;
        let mut ls: Vec<Line> = (0..4000)
            .map(|i| line(i, Some("X"), if i < 2000 { max } else { -max }, 27))
            .collect();
        ls.push(batch(9000, 1));
        let o = run(&[], &ls, &[rule("r4", RuleKind::Deposit)]).unwrap();
        assert_eq!(
            exception_of(&o, None, Some(9000)),
            Some((Category::DepositMismatch, 1))
        );
    }

    #[test]
    fn difference_beyond_the_amount_limit_fails_the_run() {
        // ponytail: a gap above 2^53 cents is broken input, not an exception to file.
        // The run fails loudly (run status failed + alert) instead of storing a wrong number.
        let max = crate::money::MAX_ABS_CENTS;
        let ls = [
            line(1, Some("X"), max, 27),
            line(2, Some("Y"), max, 27),
            batch(3, -max),
        ];
        let r = run(&[], &ls, &[rule("r4", RuleKind::Deposit)]);
        assert_eq!(r, Err(MoneyError::OutOfRange));
    }

    #[test]
    fn rules_run_in_the_order_given() {
        let o = run(
            &[txn("p", "A1", 100)],
            &[line(1, Some("A1"), 100, 27)],
            &[rule("r2", RuleKind::AmountDate { window_days: 1 })],
        )
        .unwrap();
        assert!(
            o.matches.is_empty(),
            "R2 ignores lines that carry a reference"
        );
    }

    fn arb_case() -> impl Strategy<Value = (Vec<Txn>, Vec<Line>)> {
        let txns = prop::collection::vec((0..6u8, -3..6i64, 25..30u32), 0..25).prop_map(|v| {
            v.into_iter()
                .enumerate()
                .map(|(i, (r, a, day))| Txn {
                    payment_id: format!("p{i}"),
                    reference: format!("R{r}"),
                    amount: c(if a == 0 { 1 } else { a * 100 }),
                    business_date: d(day),
                })
                .collect::<Vec<_>>()
        });
        let lines = prop::collection::vec((prop::option::of(0..6u8), -3..6i64, 25..30u32), 0..25)
            .prop_map(|v| {
                v.into_iter()
                    .enumerate()
                    .map(|(i, (r, a, day))| {
                        let id = i64::try_from(i).unwrap();
                        line(
                            id,
                            r.map(|r| format!("R{r}")).as_deref(),
                            if a == 0 { 1 } else { a * 100 },
                            day,
                        )
                    })
                    .collect::<Vec<_>>()
            });
        (txns, lines)
    }

    proptest! {
        /// Paired + unpaired = total: every input lands in exactly one match or exception.
        #[test]
        fn every_item_accounted_for_exactly_once((txns, lines) in arb_case()) {
            let o = run(&txns, &lines, &rules()).unwrap();
            let mut seen_p: HashMap<&str, usize> = HashMap::new();
            let mut seen_l: HashMap<i64, usize> = HashMap::new();
            for m in &o.matches {
                for p in &m.payment_ids { *seen_p.entry(p).or_default() += 1; }
                for l in &m.line_ids { *seen_l.entry(*l).or_default() += 1; }
            }
            for e in &o.exceptions {
                if let Some(p) = &e.payment_id { *seen_p.entry(p).or_default() += 1; }
                if let Some(l) = e.line_id { *seen_l.entry(l).or_default() += 1; }
            }
            for t in &txns { prop_assert_eq!(seen_p.get(t.payment_id.as_str()), Some(&1)); }
            for l in &lines { prop_assert_eq!(seen_l.get(&l.id), Some(&1)); }
            prop_assert_eq!(seen_p.len(), txns.len());
            prop_assert_eq!(seen_l.len(), lines.len());
        }

        /// Matched pairs really agree, and the result ignores input order.
        #[test]
        fn matches_are_sound_and_deterministic((txns, lines) in arb_case()) {
            let o = run(&txns, &lines, &rules()).unwrap();
            for m in &o.matches {
                let t = txns.iter().find(|t| t.payment_id == m.payment_ids[0]).unwrap();
                let sum: i64 = m.line_ids.iter().map(|id| lines.iter().find(|l| l.id == *id).unwrap().gross.get()).sum();
                prop_assert_eq!(sum, t.amount.get());
            }
            let mut rt = txns.clone(); rt.reverse();
            let mut rl = lines.clone(); rl.reverse();
            prop_assert_eq!(run(&rt, &rl, &rules()).unwrap(), o);
        }
    }
}
