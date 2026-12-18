//! Time windows, ported from nless/timebucket.py: the start of the window
//! a timestamp falls in, from the cell alone (no local zone, no today).

use std::sync::LazyLock;

use chrono::{Datelike, NaiveDate, Timelike};
use regex::Regex;

pub const DAY: i64 = 86400;

static WINDOW_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)(\d+)\s*([dhms])").unwrap());
static WINDOW_FULL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^(?:\s*\d+\s*[dhms])+\s*$").unwrap());
static EPOCH_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?:(\d{10})(?:\.\d+)?|(\d{10})\d{3})$").unwrap());
static SLASHED_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^(\d{4})/(\d{2})/(\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:[.,]\d+)?$").unwrap()
});
static CLF_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^(\d{2})/([A-Za-z]{3})/(\d{4}):(\d{2}):(\d{2}):(\d{2})(?: ([+-])(\d{2}):?(\d{2}))?$",
    )
    .unwrap()
});
static SYSLOG_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^([A-Za-z]{3}) +(\d{1,2}) (\d{2}):(\d{2}):(\d{2})(?:[.,]\d+)?$").unwrap()
});

const MONTHS: [&str; 12] =
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
const DAYS_IN_MONTH: [u32; 13] = [0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];

fn month(s: &str) -> Option<u32> {
    let l = s.to_ascii_lowercase();
    MONTHS.iter().position(|m| *m == l).map(|i| i as u32 + 1)
}

/// `parse_window`: `30s`, `5m`, `1h30m` as seconds; must divide a day.
pub fn parse_window(text: &str) -> Result<i64, String> {
    let text = crate::pyfmt::py_strip(text);
    if !WINDOW_FULL_RE.is_match(text) {
        return Err(format!(
            "'{text}' is not a bucket size: write a number and a unit, such as 30s, 5m, 1h or 1d"
        ));
    }
    let mut seconds: i64 = 0;
    for c in WINDOW_RE.captures_iter(text) {
        let amount: i64 = c[1].parse().unwrap_or(i64::MAX / 2);
        let unit = match c[2].to_ascii_lowercase().as_str() {
            "d" => DAY,
            "h" => 3600,
            "m" => 60,
            _ => 1,
        };
        seconds = seconds.saturating_add(amount.saturating_mul(unit));
    }
    if seconds < 1 {
        return Err("a bucket must be at least 1s long".into());
    }
    if seconds > DAY || DAY % seconds != 0 {
        return Err(format!(
            "a size of {} does not divide a day evenly, so buckets would not start at midnight: use a size such as 1s, 10s, 1m, 5m, 15m, 1h, 6h or 1d",
            format_window(seconds)
        ));
    }
    Ok(seconds)
}

/// `format_window`: 300 is `5m`, 5400 is `1h30m`.
pub fn format_window(mut seconds: i64) -> String {
    let mut out = String::new();
    for (unit, size) in [("d", DAY), ("h", 3600), ("m", 60), ("s", 1)] {
        let amount = seconds / size;
        seconds %= size;
        if amount != 0 {
            out.push_str(&format!("{amount}{unit}"));
        }
    }
    if out.is_empty() { "0s".into() } else { out }
}

fn floor(h: u32, m: u32, s: u32, window: i64) -> Option<String> {
    if h > 23 || m > 59 || s > 59 {
        return None;
    }
    let start = (h as i64 * 3600 + m as i64 * 60 + s as i64) / window * window;
    Some(format!("{:02}:{:02}:{:02}", start / 3600, start % 3600 / 60, start % 60))
}

fn dated(d: NaiveDate, h: u32, m: u32, s: u32, offset: Option<i32>, window: i64) -> String {
    let clock = floor(h, m, s, window).unwrap_or_default();
    let mut text = format!("{:04}-{:02}-{:02} {}", d.year(), d.month(), d.day(), clock);
    let Some(total) = offset else { return text };
    if total == 0 {
        text.push('Z');
        return text;
    }
    let sign = if total < 0 { '-' } else { '+' };
    let t = total.abs();
    text.push_str(&format!("{sign}{:02}:{:02}", t / 3600, t % 3600 / 60));
    if t % 60 != 0 {
        text.push_str(&format!(":{:02}", t % 60));
    }
    text
}

/// `bucket_start`
pub fn bucket_start(cell: &str, window: i64) -> Option<String> {
    let cell = crate::pyfmt::py_strip(cell);
    let first = cell.chars().next()?;
    if first.is_ascii_digit() {
        if let Some(c) = EPOCH_RE.captures(cell) {
            let secs: i64 = c.get(1).or(c.get(2)).unwrap().as_str().parse().ok()?;
            let start = secs.div_euclid(window) * window;
            let t = chrono::DateTime::from_timestamp(start, 0)?.naive_utc();
            return Some(dated(t.date(), t.hour(), t.minute(), t.second(), Some(0), window));
        }
        if let Some(dt) = crate::types::fromisoformat(cell) {
            let n = dt.naive;
            return Some(dated(n.date(), n.hour(), n.minute(), n.second(), dt.offset, window));
        }
        if let Some(c) = SLASHED_RE.captures(cell) {
            let g = |i: usize| c[i].parse::<u32>().unwrap();
            let d = NaiveDate::from_ymd_opt(g(1) as i32, g(2), g(3))?;
            if g(4) > 23 || g(5) > 59 || g(6) > 59 {
                return None;
            }
            return Some(dated(d, g(4), g(5), g(6), None, window));
        }
        if let Some(c) = CLF_RE.captures(cell) {
            let mo = month(&c[2])?;
            let day: u32 = c[1].parse().ok()?;
            let year: i32 = c[3].parse().ok()?;
            NaiveDate::from_ymd_opt(year, mo, day)?;
            let g = |i: usize| c[i].parse::<u32>().unwrap();
            let clock = floor(g(4), g(5), g(6), window)?;
            let text = format!("{year:04}-{mo:02}-{day:02} {clock}");
            let Some(sign) = c.get(7) else { return Some(text) };
            let (hh, mm) = (&c[8], &c[9]);
            if g(8) > 23 || g(9) > 59 {
                return None;
            }
            if g(8) == 0 && g(9) == 0 {
                return Some(text + "Z");
            }
            return Some(format!("{text}{}{hh}:{mm}", sign.as_str()));
        }
        return None;
    }
    let c = SYSLOG_RE.captures(cell)?;
    let mo = month(&c[1])?;
    let day: u32 = c[2].parse().ok()?;
    if !(1..=DAYS_IN_MONTH[mo as usize]).contains(&day) {
        return None;
    }
    let g = |i: usize| c[i].parse::<u32>().unwrap();
    let clock = floor(g(3), g(4), g(5), window)?;
    let name = MONTHS[mo as usize - 1];
    let name = name[..1].to_uppercase() + &name[1..];
    Some(format!("{name} {day:02} {clock}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets() {
        assert_eq!(
            bucket_start("2026-03-09T14:07:31+02:00", 300).unwrap(),
            "2026-03-09 14:05:00+02:00"
        );
        assert_eq!(bucket_start("1700000000", 3600).unwrap(), "2023-11-14 22:00:00Z");
        assert_eq!(bucket_start("Mar  9 14:07:31", 60).unwrap(), "Mar 09 14:07:00");
        assert_eq!(
            bucket_start("09/Mar/2026:14:07:31 +0000", 600).unwrap(),
            "2026-03-09 14:00:00Z"
        );
        assert_eq!(parse_window("1h30m").unwrap(), 5400);
        assert!(parse_window("7m").is_err());
        assert_eq!(format_window(5400), "1h30m");
    }
}
