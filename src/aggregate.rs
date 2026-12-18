//! Group aggregates (`sum(col)`, `avg`, `min`, `max`, `distinct`), ported
//! from nless/aggregates.py.  Sums are exact decimals, so `0.1 + 0.2` is
//! `0.3`, and an average is rounded half-even as Python rounds it.  Sums
//! keep 200 digits (`SUM_DIGITS`), means 50.

use std::collections::HashSet as StdSet;
type HashSet<T> = StdSet<T, ahash::RandomState>;
use std::sync::LazyLock;

use regex::Regex;
use crate::dec::{Dec as Decimal, Rounding};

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

/// A sum is exact up to this many digits.
pub const SUM_DIGITS: u32 = 200;
/// The precision of a mean.
pub const MEAN_DIGITS: u32 = 50;

pub fn to_decimal(cell: &str) -> Option<Decimal> {
    if cell.contains(',') { Decimal::parse(&cell.replace(',', "")) } else { Decimal::parse(cell) }
}

/// Running state for one source column of one group.  Several aggregates
/// of the same column share it.
#[derive(Clone, Debug, Default)]
pub struct Accumulator {
    pub numbers: u64,
    total: Decimal,
    /// False once the sum needed more than SUM_DIGITS digits.
    pub inexact: bool,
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
        let (t, inexact) = self.total.add(&n, SUM_DIGITS);
        self.total = t;
        self.inexact |= inexact;
        self.places = self.places.max(u32::try_from(-n.exponent()).unwrap_or(0));
        match (&self.minimum, &self.maximum) {
            (Some(lo), Some(hi)) => {
                if n < *lo {
                    self.minimum = Some(n);
                } else if n > *hi {
                    self.maximum = Some(n);
                }
            }
            _ => {
                self.minimum = Some(n.clone());
                self.maximum = Some(n);
            }
        }
        self.numbers += 1;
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
        let (t, inexact) = self.total.add(&o.total, SUM_DIGITS);
        self.total = t;
        self.inexact |= inexact || o.inexact;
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
            Func::Sum => number_text(&self.total),
            Func::Min => number_text(self.minimum.as_ref().unwrap()),
            Func::Max => number_text(self.maximum.as_ref().unwrap()),
            _ => number_text(&round_average(&self.mean(), self.places)),
        }
    }

    pub fn mean(&self) -> Decimal {
        self.total.div(&Decimal::from(self.numbers), MEAN_DIGITS).unwrap_or_default()
    }

    pub fn total(&self) -> &Decimal {
        &self.total
    }

    pub fn minimum(&self) -> Option<&Decimal> {
        self.minimum.as_ref()
    }

    pub fn maximum(&self) -> Option<&Decimal> {
        self.maximum.as_ref()
    }

    pub fn places(&self) -> u32 {
        self.places
    }
}

/// `number_text`: every digit, plainly; E notation past 1E+60 so 1e300
/// is not written out in full.
pub fn number_text(v: &Decimal) -> String {
    let a = v.adjusted();
    if !v.is_zero() && !(-60 < a && a < 60) { v.normalize().to_sci() } else { v.to_plain() }
}

/// operations.py `round_average`: half-even to `max(places + 4, 6)`
/// places (34 significant digits for a mean of 1E+30 or more), then
/// trailing zeros dropped.
pub fn round_average(mean: &Decimal, places: u32) -> Decimal {
    let r = if mean.adjusted() >= 30 {
        mean.clone().round_to(34)
    } else {
        let p = (places + 4).max(6) as i64;
        match mean.quantize(-p, Rounding::HalfEven, 250) {
            Some(r) => r,
            None => return mean.clone(),
        }
    };
    let t = r.to_plain();
    if t.contains('.') { Decimal::parse(t.trim_end_matches('0').trim_end_matches('.')).unwrap_or(r) } else { r }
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
        assert_eq!(agg(&["99999999999999999999999999999", "99999999999999999999999999999"], Func::Sum), "199999999999999999999999999998");
        assert_eq!(agg(&["1e30", "0.1234567890123456789012345678901"], Func::Sum), "1000000000000000000000000000000.1234567890123456789012345678901");
        assert_eq!(agg(&["1e30", "0.1234567890123456789012345678901"], Func::Avg), "500000000000000000000000000000.06172839450617283945");
        assert_eq!(agg(&["1e300", "1"], Func::Max), "1E+300");
        assert_eq!(agg(&["-0.0000001", "0"], Func::Avg), "-0.00000005");
        assert_eq!(agg(&["-0.0000000001", "0"], Func::Avg), "-0.00000000005");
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
