//! Column types, sort keys and date parsing, ported from
//! nless/dataprocessing.py.  The orders here decide what rows the user
//! sees first, so they follow Python's comparisons exactly.

use std::cmp::Ordering;
use std::sync::LazyLock;

use chrono::{Datelike, FixedOffset, Local, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
use regex::Regex;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ColumnType {
    String,
    Numeric,
    Datetime,
}

impl ColumnType {
    pub fn name(self) -> &'static str {
        match self {
            ColumnType::String => "string",
            ColumnType::Numeric => "numeric",
            ColumnType::Datetime => "datetime",
        }
    }
}

/// What a number looks like; `looks_numeric` is this, written out.
#[cfg(test)]
static NUMERIC_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^[+-]?(?:(?:[0-9]+\.?[0-9]*|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|[1-9][0-9]{0,2}(?:,[0-9]{3})+(?:\.[0-9]+)?)$",
    )
    .unwrap()
});
static EPOCH_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[0-9]{10,13}(?:\.[0-9]+)?$").unwrap());

/// `_looks_numeric`.  Python's `\d` also takes non-ASCII digits; cells of
/// those are rare enough that they read as text here.
pub fn looks_numeric(v: &str) -> bool {
    // `NUMERIC_RE`, by hand: this is asked of every cell a sort makes a key
    // for, and a regex takes a lock to be shared between threads
    let b = v.as_bytes();
    let digits = |mut i: usize| {
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        i
    };
    let body = usize::from(matches!(b.first(), Some(b'+' | b'-')));
    let mut i = digits(body);
    if b.get(i) == Some(&b',') {
        // 1,234,567.89
        if !(1..=3).contains(&(i - body)) || b[body] == b'0' {
            return false;
        }
        while b.get(i) == Some(&b',') {
            if digits(i + 1) != i + 4 {
                return false;
            }
            i += 4;
        }
        if b.get(i) == Some(&b'.') {
            let end = digits(i + 1);
            return end > i + 1 && end == b.len();
        }
        return i == b.len();
    }
    if i > body {
        if b.get(i) == Some(&b'.') {
            i = digits(i + 1);
        }
    } else {
        if b.get(i) != Some(&b'.') || digits(i + 1) == i + 1 {
            return false;
        }
        i = digits(i + 1);
    }
    if matches!(b.get(i), Some(b'e' | b'E')) {
        let from = i + 1 + usize::from(matches!(b.get(i + 1), Some(b'+' | b'-')));
        i = digits(from);
        if i == from {
            return false;
        }
    }
    i == b.len()
}

/// A numeric cell's value; `None` when it is not a number to nless.
pub fn parse_number(v: &str) -> Option<f64> {
    if !looks_numeric(v) {
        return None;
    }
    if v.contains(',') { v.replace(',', "").parse().ok() } else { v.parse().ok() }
}

pub fn match_column_name<'a>(name: &str, names: &'a [String]) -> Option<&'a str> {
    if let Some(n) = names.iter().find(|n| *n == name) {
        return Some(n);
    }
    let lower = name.to_lowercase();
    let m: Vec<&String> = names.iter().filter(|n| n.to_lowercase() == lower).collect();
    if m.len() == 1 { Some(m[0]) } else { None }
}

// --------------------------------------------------------------------- dates

fn month_abbr(s: &str) -> Option<u32> {
    const M: [&str; 12] =
        ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
    let l = s.to_ascii_lowercase();
    M.iter().position(|m| *m == l).map(|i| i as u32 + 1)
}

/// The strptime formats nless tries, as the regexes CPython's _strptime
/// builds for them (whitespace in a format matches `\s+`).
struct Strp {
    fmt: &'static str,
    re: Regex,
}

const FORMATS: [&str; 10] = [
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S,%f",
    "%Y-%m-%d %H:%M:%S.%f",
    "%d/%b/%Y:%H:%M:%S %z",
    "%b %d %H:%M:%S",
    "%Y/%m/%d %H:%M:%S",
    "%m/%d/%Y",
    "%d/%m/%Y",
    "%Y/%m/%d",
    "%b %d, %Y",
];

static STRP: LazyLock<Vec<Strp>> = LazyLock::new(|| {
    FORMATS
        .iter()
        .map(|fmt| {
            let mut re = String::from("(?i)^");
            let mut chars = fmt.chars().peekable();
            while let Some(c) = chars.next() {
                if c == '%' {
                    let d = chars.next().unwrap();
                    re.push_str(match d {
                        'Y' => r"(?P<Y>\d\d\d\d)",
                        'm' => r"(?P<m>1[0-2]|0[1-9]|[1-9])",
                        'd' => r"(?P<d>3[0-1]|[1-2]\d|0[1-9]|[1-9]| [1-9])",
                        'H' => r"(?P<H>2[0-3]|[0-1]\d|\d| \d)",
                        'M' => r"(?P<M>[0-5]\d|\d)",
                        'S' => r"(?P<S>6[0-1]|[0-5]\d|\d)",
                        'f' => r"(?P<f>[0-9]{1,6})",
                        'b' => r"(?P<b>jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)",
                        'z' => r"(?P<z>[+-]\d\d:?[0-5]\d(:?[0-5]\d(\.\d{1,6})?)?|(?-i:Z))",
                        _ => unreachable!(),
                    });
                } else if c.is_whitespace() {
                    while chars.peek().is_some_and(|c| c.is_whitespace()) {
                        chars.next();
                    }
                    re.push_str(r"\s+");
                } else {
                    re.push_str(&regex::escape(&c.to_string()));
                }
            }
            re.push('$');
            Strp { fmt, re: Regex::new(&re).unwrap() }
        })
        .collect()
});

/// A parsed date: naive (local time) or with a UTC offset in seconds.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Dt {
    pub naive: NaiveDateTime,
    pub offset: Option<i32>,
}

impl Dt {
    /// `datetime.timestamp()`: naive times are local.
    pub fn timestamp(&self) -> f64 {
        let utc = match self.offset {
            Some(off) => self.naive - chrono::Duration::seconds(off as i64),
            None => match Local.from_local_datetime(&self.naive).earliest() {
                Some(t) => t.naive_utc(),
                None => self.naive,
            },
        };
        let t = utc.and_utc();
        t.timestamp() as f64 + t.timestamp_subsec_micros() as f64 / 1e6
    }
}

fn parse_offset(z: &str) -> Option<i32> {
    if z == "Z" || z == "z" {
        return Some(0);
    }
    let sign = if z.starts_with('-') { -1 } else { 1 };
    let digits: String = z[1..].chars().filter(|c| *c != ':').collect();
    let (main, _frac) = digits.split_once('.').unwrap_or((&digits, ""));
    let h: i32 = main.get(0..2)?.parse().ok()?;
    let m: i32 = main.get(2..4).map(|s| s.parse().unwrap_or(0)).unwrap_or(0);
    let s: i32 = main.get(4..6).map(|s| s.parse().unwrap_or(0)).unwrap_or(0);
    let total = h * 3600 + m * 60 + s;
    if total >= 86400 {
        return None;
    }
    Some(sign * total)
}

/// `datetime.strptime(value, fmt)` for one of nless's formats.  The year
/// patch for syslog stamps happens in the callers, as in Python.
pub fn strptime(v: &str, fmt: &str) -> Option<Dt> {
    let s = STRP.iter().find(|s| s.fmt == fmt)?;
    let c = s.re.captures(v)?;
    let num = |k: &str, d: u32| -> u32 {
        c.name(k).map(|m| m.as_str().trim().parse().unwrap_or(d)).unwrap_or(d)
    };
    let year = c.name("Y").map(|m| m.as_str().parse().unwrap()).unwrap_or(1900);
    let month = match c.name("b") {
        Some(b) => month_abbr(b.as_str())?,
        None => num("m", 1),
    };
    let date = NaiveDate::from_ymd_opt(year, month, num("d", 1))?;
    let micro = c
        .name("f")
        .map(|f| {
            let s = f.as_str();
            s.parse::<u32>().unwrap() * 10u32.pow(6 - s.len() as u32)
        })
        .unwrap_or(0);
    // %S may read 60 or 61; Python then fails building the datetime
    let time = NaiveTime::from_hms_micro_opt(num("H", 0), num("M", 0), num("S", 0), micro)?;
    let offset = match c.name("z") {
        Some(z) => Some(parse_offset(z.as_str())?),
        None => None,
    };
    Some(Dt { naive: NaiveDateTime::new(date, time), offset })
}

fn digits(s: &[u8], n: usize) -> Option<u32> {
    if s.len() < n || !s[..n].iter().all(u8::is_ascii_digit) {
        return None;
    }
    Some(s[..n].iter().fold(0, |a, d| a * 10 + (d - b'0') as u32))
}

/// `datetime.fromisoformat` as of Python 3.13.
pub fn fromisoformat(s: &str) -> Option<Dt> {
    let b = s.as_bytes();
    // Date: YYYY-MM-DD, YYYYMMDD, YYYY-Www[-D], YYYYWww[D]
    let (date, rest) = parse_iso_date(b)?;
    if rest.is_empty() {
        return Some(Dt { naive: date.and_hms_opt(0, 0, 0)?, offset: None });
    }
    // One separator character of any kind
    let sep_len = s[b.len() - rest.len()..].chars().next()?.len_utf8();
    let tb = &rest[sep_len..];
    let (time, offset) = parse_iso_time(tb)?;
    Some(Dt { naive: NaiveDateTime::new(date, time), offset })
}

fn parse_iso_date(b: &[u8]) -> Option<(NaiveDate, &[u8])> {
    let y = digits(b, 4)? as i32;
    let r = &b[4..];
    let dashed = r.first() == Some(&b'-');
    let r = if dashed { &r[1..] } else { r };
    if r.first() == Some(&b'W') {
        let w = digits(&r[1..], 2)?;
        let mut r2 = &r[3..];
        let mut day = 1;
        if dashed && r2.first() == Some(&b'-') && r2.len() >= 2 && r2[1].is_ascii_digit() {
            day = (r2[1] - b'0') as u32;
            r2 = &r2[2..];
        } else if !dashed && r2.first().is_some_and(u8::is_ascii_digit) {
            day = (r2[0] - b'0') as u32;
            r2 = &r2[1..];
        }
        if !(1..=7).contains(&day) || !(1..=53).contains(&w) {
            return None;
        }
        let wd = chrono::Weekday::try_from((day - 1) as u8).ok()?;
        let d = NaiveDate::from_isoywd_opt(y, w, wd)?;
        return Some((d, r2));
    }
    let m = digits(r, 2)?;
    let r = &r[2..];
    let r = if dashed {
        if r.first() != Some(&b'-') {
            return None;
        }
        &r[1..]
    } else {
        r
    };
    let d = digits(r, 2)?;
    Some((NaiveDate::from_ymd_opt(y, m, d)?, &r[2..]))
}

fn parse_iso_time(b: &[u8]) -> Option<(NaiveTime, Option<i32>)> {
    // Split off a timezone at the first + - Z
    let tz_at = b.iter().position(|c| matches!(c, b'+' | b'-' | b'Z'));
    let (mut t, tz) = match tz_at {
        Some(i) => (&b[..i], Some(&b[i..])),
        None => (b, None),
    };
    // Python allows whitespace before the offset
    while t.last() == Some(&b' ') && tz.is_some() {
        t = &t[..t.len() - 1];
    }
    let h = digits(t, 2)?;
    let mut r = &t[2..];
    let mut parts = [0u32; 2];
    let colon = r.first() == Some(&b':');
    for p in parts.iter_mut() {
        if r.is_empty() || r[0] == b'.' || r[0] == b',' {
            break;
        }
        if colon {
            if r[0] != b':' {
                return None;
            }
            r = &r[1..];
        }
        *p = digits(r, 2)?;
        r = &r[2..];
    }
    let mut micro = 0;
    if !r.is_empty() {
        if !(r[0] == b'.' || r[0] == b',') || r.len() < 2 {
            return None;
        }
        let f = &r[1..];
        if !f.iter().all(u8::is_ascii_digit) {
            return None;
        }
        let take = f.len().min(6);
        micro = digits(f, take)? * 10u32.pow(6 - take as u32);
    }
    let time = NaiveTime::from_hms_micro_opt(h, parts[0], parts[1], micro)?;
    let offset = match tz {
        None => None,
        Some(z) => {
            let z = std::str::from_utf8(z).ok()?;
            if z == "Z" {
                Some(0)
            } else {
                let sign = if z.starts_with('-') { -1 } else { 1 };
                let (dt, _) = parse_iso_time(&z.as_bytes()[1..])?;
                Some(sign * (dt.num_seconds_from_midnight() as i32))
            }
        }
    };
    Some((time, offset))
}

use chrono::Timelike;

fn epoch_value(s: &str) -> Option<f64> {
    if !EPOCH_RE.is_match(s) {
        return None;
    }
    let f: f64 = s.parse().ok()?;
    if (1e9..1e10).contains(&f) {
        Some(f)
    } else if (1e12..1e13).contains(&f) {
        Some(f / 1000.0)
    } else {
        None
    }
}

fn syslog_year(fmt: &str, mut dt: Dt) -> Dt {
    if fmt == "%b %d %H:%M:%S" && dt.naive.year() == 1900 {
        if let Some(n) = dt.naive.with_year(Local::now().year()) {
            dt.naive = n;
        }
    }
    dt
}

/// `_try_parse_datetime`, as an epoch time.
pub fn try_parse_datetime(value: &str) -> Option<f64> {
    let s = crate::pyfmt::py_strip(value);
    if s.is_empty() {
        return None;
    }
    if let Some(e) = epoch_value(s) {
        return Some(e);
    }
    if let Some(d) = fromisoformat(s) {
        return Some(d.timestamp());
    }
    for fmt in FORMATS {
        if let Some(d) = strptime(s, fmt) {
            return Some(syslog_year(fmt, d).timestamp());
        }
    }
    None
}

/// A hint for parsing one column's dates fast.
#[derive(Clone, Debug, PartialEq)]
pub enum DateHint {
    Epoch,
    Format(&'static str),
}

impl DateHint {
    /// The hint as Python stores it: `"epoch"` or the strptime format.
    pub fn as_str(&self) -> &'static str {
        match self {
            DateHint::Epoch => "epoch",
            DateHint::Format(f) => f,
        }
    }

    /// A stored hint read back; None for a format nless does not try.
    pub fn parse(s: &str) -> Option<DateHint> {
        if s == "epoch" {
            return Some(DateHint::Epoch);
        }
        FORMATS.iter().find(|f| **f == s).map(|f| DateHint::Format(f))
    }
}

/// `_detect_datetime_format`
pub fn detect_datetime_format(values: &[&str], threshold: f64) -> Option<DateHint> {
    let ne: Vec<&str> = values
        .iter()
        .map(|v| crate::pyfmt::py_strip(v))
        .filter(|v| !v.is_empty())
        .take(100)
        .collect();
    if ne.len() < 3 {
        return None;
    }
    let n = ne.len() as f64;
    let iso = ne.iter().filter(|v| fromisoformat(v).is_some()).count() as f64;
    if iso / n >= threshold {
        return None;
    }
    let ep = ne.iter().filter(|v| EPOCH_RE.is_match(v)).count() as f64;
    if ep / n >= threshold {
        return Some(DateHint::Epoch);
    }
    for fmt in FORMATS {
        let c = ne.iter().filter(|v| strptime(v, fmt).is_some()).count() as f64;
        if c / n >= threshold {
            return Some(DateHint::Format(fmt));
        }
    }
    None
}

fn looks_like_epoch(v: &str) -> bool {
    epoch_value(crate::pyfmt::py_strip(v)).is_some()
}

/// `infer_column_type`
pub fn infer_column_type(values: &[&str], threshold: f64) -> ColumnType {
    let ne: Vec<&str> =
        values.iter().copied().filter(|v| !crate::pyfmt::py_strip(v).is_empty()).take(100).collect();
    if ne.len() < 3 {
        return ColumnType::String;
    }
    let n = ne.len() as f64;
    let numeric = ne.iter().filter(|v| looks_numeric(v)).count() as f64;
    if numeric / n >= threshold {
        let epoch = ne.iter().filter(|v| looks_like_epoch(v)).count() as f64;
        if epoch / n >= threshold {
            return ColumnType::Datetime;
        }
        return ColumnType::Numeric;
    }
    let dt = ne.iter().filter(|v| try_parse_datetime(v).is_some()).count() as f64;
    if dt / n >= threshold {
        return ColumnType::Datetime;
    }
    ColumnType::String
}

/// `coerce_datetime_sort_key`: an epoch time, or None for "keep the text".
pub fn datetime_sort_value(value: &str, hint: Option<&DateHint>) -> Option<f64> {
    let s = crate::pyfmt::py_strip(value);
    if s.is_empty() {
        return None;
    }
    match hint {
        Some(DateHint::Epoch) => {
            if let Some(e) = epoch_value(s) {
                return Some(e);
            }
        }
        Some(DateHint::Format(fmt)) => {
            if let Some(d) = strptime(s, fmt) {
                return Some(syslog_year(fmt, d).timestamp());
            }
        }
        None => {}
    }
    try_parse_datetime(s)
}

// ----------------------------------------------------------------- sort keys

/// One piece of a natural sort key: text, or a run of digits compared by
/// value (kept as its digits, so any length compares exactly).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NatPart {
    Text(String),
    Num(String),
}

impl Ord for NatPart {
    fn cmp(&self, o: &Self) -> Ordering {
        match (self, o) {
            (NatPart::Text(a), NatPart::Text(b)) => a.cmp(b),
            (NatPart::Num(a), NatPart::Num(b)) => a.len().cmp(&b.len()).then_with(|| a.cmp(b)),
            // Positions alternate text/number, so these never meet
            (NatPart::Text(_), NatPart::Num(_)) => Ordering::Less,
            (NatPart::Num(_), NatPart::Text(_)) => Ordering::Greater,
        }
    }
}
impl PartialOrd for NatPart {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}

/// `natural_sort_key`: `re.split(r"(\d+)", value.lower())`.
pub fn natural_key(value: &str) -> Vec<NatPart> {
    let lower = value.to_lowercase();
    let mut out = Vec::new();
    let mut text = String::new();
    let mut chars = lower.chars().peekable();
    while let Some(c) = chars.next() {
        if c.is_ascii_digit() {
            out.push(NatPart::Text(std::mem::take(&mut text)));
            let mut d = String::new();
            d.push(c);
            while let Some(&n) = chars.peek() {
                if !n.is_ascii_digit() {
                    break;
                }
                d.push(n);
                chars.next();
            }
            let trimmed = d.trim_start_matches('0');
            out.push(NatPart::Num(if trimmed.is_empty() { "0".into() } else { trimmed.into() }));
        } else {
            text.push(c);
        }
    }
    out.push(NatPart::Text(text));
    out
}

/// A key for a numeric or date column: blanks first, then values, then
/// any other text.
#[derive(Clone, Debug, Default)]
pub enum SortKey {
    #[default]
    Blank,
    Int(i128),
    Float(f64),
    Text(String),
    Natural(Vec<NatPart>),
}

impl SortKey {
    fn rank(&self) -> u8 {
        match self {
            SortKey::Blank => 0,
            SortKey::Int(_) | SortKey::Float(_) => 1,
            SortKey::Text(_) => 2,
            SortKey::Natural(_) => 3,
        }
    }
}

fn cmp_int_float(i: i128, f: f64) -> Ordering {
    // Python compares int and float exactly
    if f.is_nan() {
        return Ordering::Equal;
    }
    if f.is_infinite() {
        return if f > 0.0 { Ordering::Less } else { Ordering::Greater };
    }
    let fl = f.floor();
    if (fl as i128) < i {
        return Ordering::Greater;
    }
    if (fl as i128) > i {
        return Ordering::Less;
    }
    if f > fl { Ordering::Less } else { Ordering::Equal }
}

impl Ord for SortKey {
    fn cmp(&self, o: &Self) -> Ordering {
        use SortKey::*;
        match (self, o) {
            (Int(a), Int(b)) => a.cmp(b),
            (Float(a), Float(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            (Int(a), Float(b)) => cmp_int_float(*a, *b),
            (Float(a), Int(b)) => cmp_int_float(*b, *a).reverse(),
            (Text(a), Text(b)) => a.cmp(b),
            (Natural(a), Natural(b)) => a.cmp(b),
            _ => self.rank().cmp(&o.rank()),
        }
    }
}
impl PartialOrd for SortKey {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl PartialEq for SortKey {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for SortKey {}

/// `coerce_sort_key`
pub fn sort_key(value: &str, ty: Option<ColumnType>, hint: Option<&DateHint>) -> SortKey {
    match ty {
        Some(ColumnType::String) => return SortKey::Natural(natural_key(value)),
        Some(ColumnType::Datetime) => {
            if value.is_empty() {
                return SortKey::Blank;
            }
            return match datetime_sort_value(value, hint) {
                Some(f) => SortKey::Float(f),
                None => SortKey::Text(value.to_string()),
            };
        }
        _ => {}
    }
    if value.is_empty() {
        return SortKey::Blank;
    }
    if b"0123456789+-.".contains(&value.as_bytes()[0]) {
        let owned;
        let mut v = value;
        if v.contains(',') && looks_numeric(v) {
            owned = v.replace(',', "");
            v = &owned;
        }
        // int() takes digits with an optional sign; nless rejects "_" and
        // trailing whitespace, and leading whitespace cannot occur here.
        let body = v.strip_prefix(['+', '-']).unwrap_or(v);
        if !body.is_empty() && body.bytes().all(|b| b.is_ascii_digit()) {
            if let Ok(i) = v.parse::<i128>() {
                return SortKey::Int(i);
            }
            if let Ok(f) = v.parse::<f64>() {
                return SortKey::Float(f);
            }
        } else if looks_numeric(v) {
            if let Ok(f) = v.parse::<f64>() {
                return SortKey::Float(f);
            }
        }
    }
    SortKey::Text(value.to_string())
}

/// `format_arrival`: ISO 8601 UTC with milliseconds.
pub fn format_arrival(ts: f64) -> String {
    let sec = ts.floor() as i64;
    let ms = ((ts - ts.floor()) * 1000.0) as i64;
    let t = chrono::DateTime::from_timestamp(sec, 0).unwrap_or_default();
    format!("{}.{:03}", t.format("%Y-%m-%dT%H:%M:%S"), ms)
}

pub fn fixed(off: i32) -> Option<FixedOffset> {
    FixedOffset::east_opt(off)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn looks_numeric_is_the_pattern() {
        const PIECES: &[&str] = &["0", "1", "9", "12", "123", "1234", "+", "-", ".", ",", "e", "E", " ", "x", "٣", "\n"];
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        let mut roll = |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        let mut numbers = 0;
        for _ in 0..400_000 {
            let v: String = (0..roll(8)).map(|_| PIECES[roll(PIECES.len())]).collect();
            assert_eq!(looks_numeric(&v), NUMERIC_RE.is_match(&v), "{v:?}");
            numbers += usize::from(looks_numeric(&v));
        }
        assert!(numbers > 10_000, "{numbers} numbers");
    }

    #[test]
    fn numeric_like_python() {
        for v in ["1", "-1.5", ".5", "1e3", "1,200", "1,200.50", "+3"] {
            assert!(looks_numeric(v), "{v}");
        }
        for v in ["0,123", "1,20", "abc", "", "1.2.3", "-", "inf"] {
            assert!(!looks_numeric(v), "{v}");
        }
    }

    #[test]
    fn natural_order() {
        let mut v = vec!["file10", "File2", "file1", "a"];
        v.sort_by_key(|s| natural_key(s));
        assert_eq!(v, ["a", "file1", "File2", "file10"]);
    }

    #[test]
    fn numeric_keys_put_blanks_first_and_text_last() {
        let mut v = vec!["10", "", "abc", "2.5", "-1", "1,000"];
        v.sort_by_key(|s| sort_key(s, Some(ColumnType::Numeric), None));
        assert_eq!(v, ["", "-1", "2.5", "10", "1,000", "abc"]);
    }

    #[test]
    fn isoformat_cases() {
        for ok in [
            "2024-01-02",
            "20240102",
            "2024-01-02T03",
            "2024-01-02T0304",
            "2024-01-02 03:04:05.1",
            "2024-01-02x03:04:05,123456789",
            "2024-01-02T03:04:05Z",
            "2024-01-02T03:04:05+0530",
            "2024-01-02T03:04:05+05",
            "2024-W01-2",
            "2024-01-02T03:04:05 +05:00",
        ] {
            assert!(fromisoformat(ok).is_some(), "{ok}");
        }
        for bad in ["2024-01-02T24:00", "2024-1-2", "2024-01-02T03:4", "2024-01"] {
            assert!(fromisoformat(bad).is_none(), "{bad}");
        }
        assert_eq!(fromisoformat("2024-W01-2").unwrap().naive.date().day(), 2);
    }

    #[test]
    fn strptime_cases() {
        assert!(strptime("10/Oct/2000:13:55:36 -0700", "%d/%b/%Y:%H:%M:%S %z").is_some());
        assert!(strptime("Jan  5 03:04:05", "%b %d %H:%M:%S").is_some());
        assert!(strptime("1/2/2024", "%m/%d/%Y").is_some());
        assert!(strptime("13/2/2024", "%m/%d/%Y").is_none());
        assert_eq!(infer_column_type(&["2024-01-01", "2024-02-01", "2024-03-01"], 0.8), ColumnType::Datetime);
        assert_eq!(infer_column_type(&["1", "2", "3"], 0.8), ColumnType::Numeric);
        assert_eq!(infer_column_type(&["1700000000", "1700000001", "1700000002"], 0.8), ColumnType::Datetime);
    }
}

/// `_try_parse_datetime` as a date (epoch times become local naive times).
pub fn try_parse_dt(value: &str) -> Option<Dt> {
    let s = crate::pyfmt::py_strip(value);
    if s.is_empty() {
        return None;
    }
    if let Some(e) = epoch_value(s) {
        return Some(Dt { naive: local_naive(e)?, offset: None });
    }
    if let Some(d) = fromisoformat(s) {
        return Some(d);
    }
    for fmt in FORMATS {
        if let Some(d) = strptime(s, fmt) {
            return Some(syslog_year(fmt, d));
        }
    }
    None
}

/// Parse with a detected hint first, as format_datetime_value does.
pub fn parse_dt_with_hint(value: &str, hint: Option<&DateHint>) -> Option<Dt> {
    let s = crate::pyfmt::py_strip(value);
    let first = match hint {
        Some(DateHint::Epoch) if EPOCH_RE.is_match(s) => {
            epoch_value(s).and_then(|e| Some(Dt { naive: local_naive(e)?, offset: None }))
        }
        Some(DateHint::Format(f)) => strptime(s, f).map(|d| syslog_year(f, d)),
        _ => None,
    };
    first.or_else(|| try_parse_dt(s))
}

/// `datetime.fromtimestamp(t)`: local wall time.
pub fn local_naive(t: f64) -> Option<NaiveDateTime> {
    let secs = t.floor() as i64;
    let micros = ((t - t.floor()) * 1e6).round() as u32;
    let utc = chrono::DateTime::from_timestamp(secs, micros.min(999_999) * 1000)?;
    Some(utc.with_timezone(&Local).naive_local())
}
