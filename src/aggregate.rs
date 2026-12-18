//! Group aggregates (`sum(col)`, `avg`, `min`, `max`, `distinct`), ported
//! from nless/aggregates.py.  Sums are exact decimals, so `0.1 + 0.2` is
//! `0.3`, and an average is rounded half-even as Python rounds it.
//!
//! Known gap: Python sums at 200 digits; rust_decimal has 28.  A cell
//! beyond that counts as text.

use std::collections::HashSet as StdSet;
type HashSet<T> = StdSet<T, ahash::RandomState>;
use std::str::FromStr;
use std::sync::LazyLock;

use regex::Regex;
use rust_decimal::{Decimal, RoundingStrategy};

use crate::types::looks_numeric;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Func {
    Sum,
    Avg,
    Min,
    Max,
    Distinct,
}

impl Func {
    pub fn name(self) -> &'static str {
        match self {
            Func::Sum => "sum",
            Func::Avg => "avg",
            Func::Min => "min",
            Func::Max => "max",
            Func::Distinct => "distinct",
        }
    }

    fn parse(s: &str) -> Option<Func> {
        Some(match s {
            "sum" => Func::Sum,
            "avg" => Func::Avg,
            "min" => Func::Min,
            "max" => Func::Max,
            "distinct" => Func::Distinct,
            _ => return None,
        })
    }
}

/// One parsed aggregate: the function and its source column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Aggregate {
    pub func: Func,
    pub column: String,
}

impl Aggregate {
    /// The column name it shows as: `sum(unit price)`.
    pub fn name(&self) -> String {
        format!("{}({})", self.func.name(), self.column)
    }
}

const FUNCTIONS: &str = "sum, avg, min, max, distinct";

static AGG_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)^\s*([A-Za-z]+)\s*\((.*)\)\s*$").unwrap());

/// `parse_aggregate`
pub fn parse_aggregate(text: &str) -> Result<Aggregate, String> {
    let Some(c) = AGG_RE.captures(text) else {
        return Err(format!(
            "'{}' is not an aggregate: write it like sum(amount), with one of {FUNCTIONS}",
            crate::pyfmt::py_strip(text)
        ));
    };
    let f = c[1].to_lowercase();
    let Some(func) = Func::parse(&f) else {
        return Err(format!(
            "no aggregate called '{}' (there are {FUNCTIONS})",
            &c[1]
        ));
    };
    let column = crate::pyfmt::py_strip(&c[2]).to_string();
    if column.is_empty() {
        return Err(format!("{f}() needs a column, like {f}(amount)"));
    }
    Ok(Aggregate { func, column })
}

/// `split_aggregates`: commas at bracket depth 0 separate aggregates.
pub fn split_aggregates(text: &str) -> Vec<String> {
    let mut parts = vec![];
    let mut depth = 0i32;
    let mut cur = String::new();
    for ch in text.chars() {
        match ch {
            '(' => depth += 1,
            ')' => depth = (depth - 1).max(0),
            ',' if depth == 0 => {
                parts.push(std::mem::take(&mut cur));
                continue;
            }
            _ => {}
        }
        cur.push(ch);
    }
    parts.push(cur);
    parts
        .into_iter()
        .map(|p| crate::pyfmt::py_strip(&p).to_string())
        .filter(|p| !p.is_empty())
        .collect()
}

fn to_decimal(cell: &str) -> Option<Decimal> {
    let s = if cell.contains(',') { cell.replace(',', "") } else { cell.to_string() };
    Decimal::from_str(&s).ok().or_else(|| Decimal::from_scientific(&s).ok())
}

/// Running state for one source column of one group.  Several aggregates
/// of the same column share it.
#[derive(Clone, Debug, Default)]
pub struct Accumulator {
    pub numbers: u64,
    total: Decimal,
    minimum: Option<Decimal>,
    maximum: Option<Decimal>,
    places: u32,
    pub blank: u64,
    pub other: u64,
    pub example: Option<String>,
    values: Option<HashSet<String>>,
}

impl Accumulator {
    pub fn new(track_values: bool) -> Self {
        Accumulator { values: track_values.then(HashSet::default), ..Default::default() }
    }

    pub fn add(&mut self, cell: &str) {
        if let Some(v) = &mut self.values {
            if !v.contains(cell) {
                v.insert(cell.to_string());
            }
        }
        let n = if looks_numeric(cell) { to_decimal(cell) } else { None };
        let Some(n) = n else {
            if !crate::pyfmt::py_strip(cell).is_empty() {
                self.other += 1;
                if self.example.is_none() {
                    self.example = Some(cell.to_string());
                }
            } else {
                self.blank += 1;
            }
            return;
        };
        match self.total.checked_add(n) {
            Some(t) => self.total = t,
            None => {
                // beyond 28 digits: Python would still add it exactly
                self.other += 1;
                return;
            }
        }
        match (self.minimum, self.maximum) {
            (Some(lo), Some(hi)) => {
                if n < lo {
                    self.minimum = Some(n);
                } else if n > hi {
                    self.maximum = Some(n);
                }
            }
            _ => {
                self.minimum = Some(n);
                self.maximum = Some(n);
            }
        }
        self.numbers += 1;
        self.places = self.places.max(n.scale());
    }

    /// Fold in the cells `o` saw after the ones this saw: the same as
    /// adding them one by one.
    pub fn merge(&mut self, o: Accumulator) {
        if let (Some(v), Some(ov)) = (&mut self.values, o.values) {
            v.extend(ov);
        }
        if self.example.is_none() {
            self.example = o.example;
        }
        self.blank += o.blank;
        self.other += o.other;
        if o.numbers == 0 {
            return;
        }
        match self.total.checked_add(o.total) {
            Some(t) => self.total = t,
            None => {
                self.other += o.numbers;
                return;
            }
        }
        if self.numbers == 0 {
            self.minimum = o.minimum;
            self.maximum = o.maximum;
        } else {
            if o.minimum < self.minimum {
                self.minimum = o.minimum;
            }
            if o.maximum > self.maximum {
                self.maximum = o.maximum;
            }
        }
        self.numbers += o.numbers;
        self.places = self.places.max(o.places);
    }

    pub fn text(&self, f: Func) -> String {
        if f == Func::Distinct {
            return self.values.as_ref().map_or(0, |v| v.len()).to_string();
        }
        if self.numbers == 0 {
            return String::new();
        }
        match f {
            Func::Sum => number_text(self.total),
            Func::Min => number_text(self.minimum.unwrap()),
            Func::Max => number_text(self.maximum.unwrap()),
            _ => {
                let mean = self.total / Decimal::from(self.numbers);
                round_average(mean, self.places)
            }
        }
    }
}

/// `number_text`: plain notation, keeping the value's places.  (Values
/// past 1E+60 print in E notation in Python; they cannot occur here.)
pub fn number_text(v: Decimal) -> String {
    v.to_string()
}

/// `round_average`: half-even to `max(places + 4, 6)` places, then
/// trailing zeros dropped.
pub fn round_average(mean: Decimal, places: u32) -> String {
    let dp = (places + 4).max(6);
    let r = mean.round_dp_with_strategy(dp, RoundingStrategy::MidpointNearestEven);
    let mut t = r.to_string();
    if t.contains('.') {
        while t.ends_with('0') {
            t.pop();
        }
        if t.ends_with('.') {
            t.pop();
        }
    }
    t
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agg(cells: &[&str], f: Func) -> String {
        let mut a = Accumulator::new(f == Func::Distinct);
        for c in cells {
            a.add(c);
        }
        a.text(f)
    }

    #[test]
    fn python_examples() {
        assert_eq!(agg(&["0.1", "0.2"], Func::Sum), "0.3");
        assert_eq!(agg(&["0.1", "0.2"], Func::Avg), "0.15");
        assert_eq!(agg(&["9007199254740993", "9007199254740994"], Func::Sum), "18014398509481987");
        assert_eq!(agg(&["1.50", "2.50"], Func::Sum), "4.00");
        assert_eq!(agg(&["1", "-3"], Func::Min), "-3");
        assert_eq!(agg(&["1", "1", "2"], Func::Avg), "1.333333");
        assert_eq!(agg(&["0.01", "0.01", "0.02"], Func::Avg), "0.013333");
        assert_eq!(agg(&["0.001", "0.001", "0.002"], Func::Avg), "0.0013333");
        assert_eq!(agg(&["2", "4"], Func::Avg), "3");
        assert_eq!(agg(&["1,234,567", "-12,345.67", "1,205.10"], Func::Sum), "1223426.43");
        assert_eq!(agg(&["1,234,567", "-12,345.67"], Func::Min), "-12345.67");
        assert_eq!(agg(&["1,234,567", "-12,345.67"], Func::Max), "1234567");
        assert_eq!(agg(&["", " "], Func::Sum), "");
        assert_eq!(agg(&["a", "A", "", "1", "1.0"], Func::Distinct), "5");
        assert_eq!(agg(&["1e3"], Func::Sum), "1000");
        assert_eq!(agg(&["1.0", "1"], Func::Min), "1.0");
    }

    #[test]
    fn merge_equals_adding() {
        let cells = ["1.0", "x", "", "1", "-2", "3.25", "-2.0", "7"];
        for split in 0..cells.len() {
            let mut whole = Accumulator::new(true);
            cells.iter().for_each(|c| whole.add(c));
            let mut a = Accumulator::new(true);
            let mut b = Accumulator::new(true);
            cells[..split].iter().for_each(|c| a.add(c));
            cells[split..].iter().for_each(|c| b.add(c));
            a.merge(b);
            for f in [Func::Sum, Func::Avg, Func::Min, Func::Max, Func::Distinct] {
                assert_eq!(a.text(f), whole.text(f), "split {split} {f:?}");
            }
        }
    }

    #[test]
    fn parsing() {
        let a = parse_aggregate("  SUM ( unit price ) ").unwrap();
        assert_eq!(a.name(), "sum(unit price)");
        assert_eq!(parse_aggregate("max(size (kb))").unwrap().column, "size (kb)");
        assert!(parse_aggregate("median(x)").unwrap_err().contains("no aggregate called 'median'"));
        assert!(parse_aggregate("sum()").unwrap_err().contains("needs a column"));
        assert!(parse_aggregate("bytes").unwrap_err().contains("is not an aggregate"));
        assert_eq!(split_aggregates("sum(a), max(b (c)),, avg(d))"), ["sum(a)", "max(b (c))", "avg(d))"]);
    }
}
