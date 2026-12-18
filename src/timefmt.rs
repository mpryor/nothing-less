//! Converting date cells to another format: `format_datetime_value`,
//! `parse_tz_and_format`, `_resolve_tz`, `_format_relative_time`.

use std::fmt::Write;

use chrono::{FixedOffset, Local, NaiveDateTime, Offset, TimeZone, Timelike};
use chrono_tz::Tz;

use crate::pyfmt::py_strip;
use crate::types::{DateHint, parse_dt_with_hint};

/// `'UTC>US/Eastern %H:%M:%S'` → (Some("UTC"), Some("US/Eastern"), "%H:%M:%S")
pub fn parse_tz_and_format(target: &str) -> (Option<&str>, Option<&str>, &str) {
    let t = py_strip(target);
    let parts = crate::pyfmt::py_split_ws(t, Some(1));
    if parts.len() >= 2 && parts[0].contains('>') {
        let (src, dst) = parts[0].split_once('>').unwrap();
        let rest = py_strip(&t[parts[0].len()..]);
        return ((!src.is_empty()).then_some(src), (!dst.is_empty()).then_some(dst), rest);
    }
    (None, None, target)
}

/// A zone name, or one of the four US abbreviations nless accepts.
pub fn resolve_tz(name: &str) -> Option<Tz> {
    let name = match name.to_uppercase().as_str() {
        "EST" => "America/New_York",
        "PST" => "America/Los_Angeles",
        "CST" => "America/Chicago",
        "MST" => "America/Denver",
        _ => name,
    };
    name.parse().ok()
}

/// A date with the zone facts Python's datetime would carry.
struct When {
    naive: NaiveDateTime,
    /// None: naive (local).
    offset: Option<i32>,
    /// `%Z`: the zone's abbreviation, or `UTC±HH:MM` for a fixed offset.
    tzname: Option<String>,
}

impl When {
    fn utc(&self) -> NaiveDateTime {
        match self.offset {
            Some(o) => self.naive - chrono::Duration::seconds(o as i64),
            None => Local
                .from_local_datetime(&self.naive)
                .earliest()
                .map(|t| t.naive_utc())
                .unwrap_or(self.naive),
        }
    }

    fn timestamp(&self) -> f64 {
        let t = self.utc().and_utc();
        t.timestamp() as f64 + t.timestamp_subsec_micros() as f64 / 1e6
    }
}

fn fixed_name(off: i32) -> String {
    if off == 0 {
        return "UTC".into();
    }
    let (sign, a) = if off < 0 { ('-', -off) } else { ('+', off) };
    let mut s = format!("UTC{sign}{:02}:{:02}", a / 3600, a % 3600 / 60);
    if a % 60 != 0 {
        s.push_str(&format!(":{:02}", a % 60));
    }
    s
}

fn in_zone(utc: NaiveDateTime, tz: Tz) -> When {
    let t = tz.from_utc_datetime(&utc);
    When {
        naive: t.naive_local(),
        offset: Some(t.offset().fix().local_minus_utc()),
        tzname: Some(t.format("%Z").to_string()),
    }
}

fn offset_text(off: i32) -> String {
    let (sign, a) = if off < 0 { ('-', -off) } else { ('+', off) };
    let mut s = format!("{sign}{:02}:{:02}", a / 3600, a % 3600 / 60);
    if a % 60 != 0 {
        s.push_str(&format!(":{:02}", a % 60));
    }
    s
}

/// `datetime.isoformat()`
fn isoformat(w: &When) -> String {
    let mut s = w.naive.format("%Y-%m-%dT%H:%M:%S").to_string();
    let us = w.naive.nanosecond() / 1000;
    if us != 0 {
        s.push_str(&format!(".{us:06}"));
    }
    if let Some(o) = w.offset {
        s.push_str(&offset_text(o));
    }
    s
}

/// `datetime.strftime(fmt)`; None when chrono cannot write the pattern.
fn strftime(w: &When, fmt: &str) -> Option<String> {
    // Python's %f is microseconds; %Z/%z are empty for naive dates.
    let mut f = String::new();
    let mut it = fmt.chars().peekable();
    while let Some(c) = it.next() {
        if c != '%' {
            f.push(c);
            continue;
        }
        match it.next() {
            Some('f') => f.push_str("%6f"),
            Some('Z') => f.push_str(&w.tzname.clone().unwrap_or_default().replace('%', "%%")),
            Some('z') => {
                if let Some(o) = w.offset {
                    f.push_str(&offset_text(o).replace(':', ""));
                }
            }
            Some(d) => {
                f.push('%');
                f.push(d);
            }
            None => f.push('%'),
        }
    }
    let off = FixedOffset::east_opt(w.offset.unwrap_or(0))?;
    let t = off.from_local_datetime(&w.naive).single()?;
    let mut out = String::new();
    write!(out, "{}", t.format(&f)).ok()?;
    Some(out)
}

/// `_format_relative_time`
fn relative(w: &When) -> String {
    let now = chrono::Utc::now().naive_utc();
    let d = now - w.utc();
    let secs = d.num_microseconds().map(|m| m as f64 / 1e6).unwrap_or(d.num_seconds() as f64);
    if secs < 0.0 {
        return "in the future".into();
    }
    let s = secs as i64;
    if secs < 60.0 {
        return format!("{s}s ago");
    }
    if secs < 3600.0 {
        return format!("{}m ago", s / 60);
    }
    if secs < 86400.0 {
        let (h, m) = (s / 3600, s % 3600 / 60);
        return if m > 0 { format!("{h}h{m}m ago") } else { format!("{h}h ago") };
    }
    if secs < 86400.0 * 365.0 {
        return format!("{}d ago", s / 86400);
    }
    format!("{}y ago", s / (86400 * 365))
}

/// `format_datetime_value`: the value unchanged when it does not parse.
pub fn format_datetime_value(value: &str, hint: Option<&DateHint>, target: &str) -> String {
    let s = py_strip(value);
    if s.is_empty() {
        return value.to_string();
    }
    let (src, dst, fmt) = parse_tz_and_format(target);
    let src = src.and_then(resolve_tz);
    let dst = dst.and_then(resolve_tz);
    let Some(dt) = parse_dt_with_hint(s, hint) else {
        return value.to_string();
    };
    let mut w = When {
        naive: dt.naive,
        offset: dt.offset,
        tzname: dt.offset.map(fixed_name),
    };
    if let (Some(tz), None) = (src, w.offset) {
        // replace(tzinfo=...): fold 0, the earlier of two readings
        let off = match tz.from_local_datetime(&w.naive).earliest() {
            Some(t) => t.offset().fix().local_minus_utc(),
            None => tz.offset_from_utc_datetime(&w.naive).fix().local_minus_utc(),
        };
        let utc = w.naive - chrono::Duration::seconds(off as i64);
        w = in_zone(utc, tz);
    }
    if let Some(tz) = dst {
        w = in_zone(w.utc(), tz);
    }
    match fmt {
        "epoch" => format!("{}", w.timestamp().trunc() as i64),
        "epoch_ms" => format!("{}", (w.timestamp() * 1000.0).trunc() as i64),
        "iso" => isoformat(&w),
        "relative" => relative(&w),
        f => strftime(&w, f).unwrap_or_else(|| value.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversions() {
        assert_eq!(parse_tz_and_format("UTC>US/Eastern %H:%M:%S"), (Some("UTC"), Some("US/Eastern"), "%H:%M:%S"));
        assert_eq!(parse_tz_and_format(">UTC epoch"), (None, Some("UTC"), "epoch"));
        assert_eq!(parse_tz_and_format("%H:%M:%S"), (None, None, "%H:%M:%S"));
        let f = |v, t| format_datetime_value(v, None, t);
        assert_eq!(f("2024-01-02T03:04:05Z", "epoch"), "1704164645");
        assert_eq!(f("2024-01-02T03:04:05Z", "UTC>US/Eastern %Y-%m-%d %H:%M:%S %Z"), "2024-01-01 22:04:05 EST");
        assert_eq!(f("2024-01-02T03:04:05", "UTC>UTC iso"), "2024-01-02T03:04:05+00:00");
        assert_eq!(f("2024-01-02T03:04:05.5+01:00", "iso"), "2024-01-02T03:04:05.500000+01:00");
        assert_eq!(f("2024-01-02T03:04:05.5+01:00", "%H %f %z %Z"), "03 500000 +0100 UTC+01:00");
        assert_eq!(f("nope", "epoch"), "nope");
        assert_eq!(f("2099-01-01", "relative"), "in the future");
    }
}
