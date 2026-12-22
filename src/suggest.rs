//! Autocomplete suggestion providers — a port of `nless/suggestions.py`.
//!
//! Every provider implements [`Provider`]. Ranking, filtering, case rules,
//! caps and ordering follow the Python classes exactly (checked by the
//! differential test at the bottom of this file against a JSON dump produced
//! by the Python implementation).
//!
//! Providers that need application state take it as plain data (or, for ex
//! mode, through the small [`ExModeSource`] trait so a long-lived prompt can
//! read the *current* buffer on every keystroke, as the Python one does).
//!
//! String helpers mirror Python semantics: `str.split()` / `strip()` use
//! Python's whitespace set (Unicode White_Space plus `\x1c`–`\x1f`), `lower()`
//! is `to_lowercase()`, and sorting is by code point (= UTF-8 byte order).
#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

/// Most providers cap their output at this many items.
pub const MAX_RESULTS: usize = 20;

/// A source of autocomplete suggestions for one prompt.
pub trait Provider {
    /// Suggestions for `text` (the prompt value with its prefix removed).
    fn suggestions(&self, text: &str) -> Vec<String>;
    /// Optional muted description shown after an item in the dropdown
    /// (`"{item}  — {desc}"`). Mirrors Python's optional `get_description`.
    fn description(&self, _item: &str) -> Option<String> {
        None
    }
    /// How what is being typed is written, and which part of it the cursor
    /// is on.  The prompt shows it above its suggestions.
    fn hint(&self, _text: &str) -> Option<Hint> {
        None
    }
    /// What choosing `item` does, when its text does not say it: the `D`
    /// prompt's log formats are `"{name}\0{pattern}"`.
    fn value(&self, _item: &str) -> Option<String> {
        None
    }
}

/// A command's arguments, with the one being typed marked.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Hint {
    /// `sort <column> [asc|desc]`
    pub usage: String,
    /// The bytes of `usage` that are being typed.
    pub mark: Option<std::ops::Range<usize>>,
    /// What that argument is.
    pub note: String,
}

// ---------------------------------------------------------------------------
// Python string helpers
// ---------------------------------------------------------------------------

/// Python `str.isspace()` for one character.
pub fn py_isspace(c: char) -> bool {
    c.is_whitespace() || ('\x1c'..='\x1f').contains(&c)
}

pub fn py_strip(s: &str) -> &str {
    s.trim_matches(py_isspace)
}

pub fn py_lstrip(s: &str) -> &str {
    s.trim_start_matches(py_isspace)
}

pub fn py_rstrip(s: &str) -> &str {
    s.trim_end_matches(py_isspace)
}

pub fn py_lower(s: &str) -> String {
    s.to_lowercase()
}

/// Python `s.split(None, 1)`: at most two parts, no empty parts; the second
/// part keeps its trailing whitespace.
pub fn py_split1(s: &str) -> Vec<&str> {
    let s = py_lstrip(s);
    if s.is_empty() {
        return vec![];
    }
    match s.char_indices().find(|&(_, c)| py_isspace(c)) {
        None => vec![s],
        Some((i, _)) => {
            let rest = py_lstrip(&s[i..]);
            if rest.is_empty() { vec![&s[..i]] } else { vec![&s[..i], rest] }
        }
    }
}

/// Python `s.rsplit(None, 1)`.
pub fn py_rsplit1(s: &str) -> Vec<&str> {
    let s = py_rstrip(s);
    if s.is_empty() {
        return vec![];
    }
    match s.char_indices().rev().find(|&(_, c)| py_isspace(c)) {
        None => vec![s],
        Some((i, c)) => {
            let head = py_rstrip(&s[..i]);
            let tail = &s[i + c.len_utf8()..];
            if head.is_empty() { vec![tail] } else { vec![head, tail] }
        }
    }
}

/// Case-insensitive "prefix matches, then substring matches" over `items`,
/// in item order. `lower` must already be lower-cased.
fn prefix_then_substring<'a, I>(items: I, lower: &str) -> Vec<String>
where
    I: IntoIterator<Item = &'a String>,
{
    let mut prefix = Vec::new();
    let mut substring = Vec::new();
    for item in items {
        let il = py_lower(item);
        if il.starts_with(lower) {
            prefix.push(item.clone());
        } else if il.contains(lower) {
            substring.push(item.clone());
        }
    }
    prefix.extend(substring);
    prefix
}

fn capped(mut v: Vec<String>, n: usize) -> Vec<String> {
    v.truncate(n);
    v
}

/// `list(dict.fromkeys(reversed(history)))`: most recent first, deduped.
fn dedupe_recent_first(history: &[String]) -> Vec<String> {
    let mut seen = HashSet::new();
    history.iter().rev().filter(|h| seen.insert(h.as_str())).cloned().collect()
}

// ---------------------------------------------------------------------------
// HistorySuggestionProvider
// ---------------------------------------------------------------------------

/// Prompt history (oldest first). Empty input → most recent first; otherwise
/// prefix then substring matches in history order. No cap.
#[derive(Clone, Debug, Default)]
pub struct HistoryProvider {
    pub history: Vec<String>,
}

impl HistoryProvider {
    pub fn new(history: Vec<String>) -> Self {
        HistoryProvider { history }
    }
}

impl Provider for HistoryProvider {
    fn suggestions(&self, value: &str) -> Vec<String> {
        if value.is_empty() {
            return self.history.iter().rev().cloned().collect();
        }
        prefix_then_substring(&self.history, &py_lower(value))
    }
}

// ---------------------------------------------------------------------------
// StaticSuggestionProvider
// ---------------------------------------------------------------------------

/// Fixed options, preceded by history items (deduped, most recent first,
/// excluding ones already among the options). Cap 20.
#[derive(Clone, Debug, Default)]
pub struct StaticProvider {
    pub history: Vec<String>,
    pub options: Vec<String>,
}

impl StaticProvider {
    pub fn new(options: Vec<String>, history: &[String]) -> Self {
        let set: HashSet<&str> = options.iter().map(String::as_str).collect();
        let history =
            dedupe_recent_first(history).into_iter().filter(|h| !set.contains(h.as_str())).collect();
        StaticProvider { history, options }
    }
}

impl Provider for StaticProvider {
    fn suggestions(&self, value: &str) -> Vec<String> {
        let all = self.history.iter().chain(self.options.iter());
        if value.is_empty() {
            return all.take(MAX_RESULTS).cloned().collect();
        }
        capped(prefix_then_substring(all, &py_lower(value)), MAX_RESULTS)
    }
}

// ---------------------------------------------------------------------------
// ColumnDelimiterSuggestionProvider
// ---------------------------------------------------------------------------

/// The `D` (delimiter) prompt: delimiters as `(typed, description)`, likeliest
/// first, or history and the fixed options while there are no lines to rate.
#[derive(Clone, Debug)]
pub struct RatedProvider {
    items: Vec<(String, String)>,
    /// What an item stands for, where it is not the text typed.
    values: HashMap<String, String>,
}

impl RatedProvider {
    pub fn new(rated: Vec<(String, String)>, history: &[String]) -> Self {
        if !rated.is_empty() {
            return RatedProvider { items: rated, values: HashMap::new() };
        }
        let p = StaticProvider::new(DELIMITER_OPTIONS.map(String::from).to_vec(), history);
        let items = p.history.into_iter().chain(p.options).map(|o| (o, String::new())).collect();
        RatedProvider { items, values: HashMap::new() }
    }

    pub fn with_values(mut self, values: HashMap<String, String>) -> Self {
        self.values = values;
        self
    }
}

impl Provider for RatedProvider {
    fn suggestions(&self, value: &str) -> Vec<String> {
        let all = self.items.iter().map(|(v, _)| v);
        if value.is_empty() {
            return all.take(MAX_RESULTS).cloned().collect();
        }
        capped(prefix_then_substring(all, &py_lower(value)), MAX_RESULTS)
    }

    fn description(&self, item: &str) -> Option<String> {
        self.items.iter().find(|(v, _)| v == item).map(|(_, d)| d.clone())
    }

    fn value(&self, item: &str) -> Option<String> {
        // a name typed in another case is still the name
        let v = self.values.get(item).or_else(|| self.values.iter().find(|(k, _)| k.eq_ignore_ascii_case(item)).map(|(_, v)| v));
        v.cloned()
    }
}

/// Delimiter options for the `d` prompt (`_DELIMITER_OPTIONS` in Python).
pub const DELIMITER_OPTIONS: [&str; 8] = [",", "\\t", "space", "space+", "|", ";", ":", "raw"];

/// The `d` (column delimiter) prompt: delimiters detected in the cell under
/// the cursor first (with previews), then history, then static options.
#[derive(Clone, Debug)]
pub struct ColumnDelimiterProvider {
    history: Vec<String>,
    /// `(display, parts)`; display is `json`, `kv`, or the delimiter (`\t` as `\\t`).
    pub detected: Vec<(String, Vec<String>)>,
    /// Log formats as `(name, description)`, likeliest first.
    formats: Vec<(String, String)>,
    /// How many of them match the column; the rest show once typed.
    matching: usize,
    /// The delimiters and formats rated on the column's values, surest
    /// first, as `(item, description)`: in place of `detected` and the
    /// matching formats.
    ranked: Option<Vec<(String, String)>>,
}

const PROBE_DELIMITERS: [&str; 6] = ["|", ";", ",", ":", ".", "\t"];
/// `raw` splits nothing in a column: it is for lines only.
const COLDELIM_STATIC: [&str; 7] = [",", "\\t", "space", "space+", "|", ";", ":"];

fn kv_regex() -> &'static regex::Regex {
    static RE: OnceLock<regex::Regex> = OnceLock::new();
    RE.get_or_init(|| {
        // Python: (\w[\w.-]*)=([^,|;\s]+|"[^"]*"|'[^']*'); Python's \s also
        // covers \x1c-\x1f.
        // the quoted values first, or a quote would never hold a space
        regex::Regex::new(r#"(\w[\w.\-]*)=("[^"]*"|'[^']*'|[^,|;\s\x1c-\x1f]+)"#).unwrap()
    })
}

impl ColumnDelimiterProvider {
    /// `cell_value`: the cell under the cursor (or `""`); `history`: this
    /// prompt's history, oldest first.
    pub fn new(cell_value: &str, history: &[String]) -> Self {
        ColumnDelimiterProvider {
            history: dedupe_recent_first(history),
            detected: Self::detect(cell_value),
            formats: vec![],
            matching: 0,
            ranked: None,
        }
    }

    /// The choices rated on the column, and the formats that match none of
    /// it, offered once something is typed.
    pub fn ranked(mut self, ranked: Vec<(String, String)>, rest: Vec<(String, String)>) -> Self {
        (self.ranked, self.formats, self.matching) = (Some(ranked), rest, 0);
        self
    }

    pub fn with_formats(mut self, formats: Vec<(String, String)>, matching: usize) -> Self {
        (self.formats, self.matching) = (formats, matching);
        self
    }

    fn detect(cell: &str) -> Vec<(String, Vec<String>)> {
        if cell.is_empty() {
            return vec![];
        }
        let mut results: Vec<(String, Vec<String>)> = Vec::new();
        match pyjson::top_level(cell) {
            Some(pyjson::Top::Object(keys)) if !keys.is_empty() => {
                results.push(("json".into(), keys));
            }
            Some(pyjson::Top::Array(n)) if n > 1 => {
                results.push(("json".into(), (0..n).map(|i| i.to_string()).collect()));
            }
            _ => {}
        }
        let keys: Vec<String> =
            kv_regex().captures_iter(cell).map(|c| c[1].to_string()).collect();
        if keys.len() >= 2 {
            results.push(("kv".into(), keys));
        }
        for d in PROBE_DELIMITERS {
            let parts: Vec<String> = cell
                .split(d)
                .map(py_strip)
                .filter(|p| !p.is_empty())
                .map(String::from)
                .collect();
            if parts.len() >= 2 {
                let display = if d == "\t" { "\\t" } else { d };
                results.push((display.into(), parts));
            }
        }
        results.sort_by_key(|(d, parts)| {
            let g = match d.as_str() {
                "json" => 0,
                "kv" => 1,
                _ => 2,
            };
            (g, std::cmp::Reverse(parts.len()))
        });
        results
    }
}

impl Provider for ColumnDelimiterProvider {
    fn suggestions(&self, value: &str) -> Vec<String> {
        // a JSON cell is surely JSON; a log format says more than a delimiter
        let json = self.detected.iter().take_while(|(d, _)| d == "json").count();
        let shown = if value.is_empty() { self.matching } else { self.formats.len() };
        let mut items: Vec<String> = match &self.ranked {
            Some(r) => r.iter().map(|(d, _)| d.clone()).collect(),
            None => {
                let mut items: Vec<String> = self.detected[..json].iter().map(|(d, _)| d.clone()).collect();
                items.extend(self.formats[..self.matching].iter().map(|(n, _)| n.clone()));
                items.extend(self.detected[json..].iter().map(|(d, _)| d.clone()));
                items
            }
        };
        if value.is_empty() {
            items.truncate(MAX_RESULTS);
        }
        let mut seen: HashSet<String> = items.iter().cloned().collect();
        for h in &self.history {
            if !seen.contains(h) && items.len() < MAX_RESULTS {
                items.push(h.clone());
                seen.insert(h.clone());
            }
        }
        for opt in COLDELIM_STATIC {
            if !seen.contains(opt) && items.len() < MAX_RESULTS {
                items.push(opt.to_string());
                seen.insert(opt.to_string());
            }
        }
        items.extend(self.formats[self.matching..shown].iter().map(|(n, _)| n.clone()).filter(|n| !seen.contains(n)));
        if value.is_empty() {
            return capped(items, MAX_RESULTS);
        }
        capped(prefix_then_substring(&items, &py_lower(value)), MAX_RESULTS)
    }

    fn description(&self, item: &str) -> Option<String> {
        if let Some((_, d)) = self.ranked.iter().flatten().chain(&self.formats).find(|(n, _)| n == item) {
            return Some(d.clone());
        }
        if self.ranked.is_some() {
            return None;
        }
        let (d, parts) = self.detected.iter().find(|(d, _)| d == item)?;
        let keys = |label: &str| {
            let mut s = parts.iter().take(5).cloned().collect::<Vec<_>>().join(", ");
            if parts.len() > 5 {
                s += &format!(", \u{2026} ({} keys)", parts.len());
            }
            format!("{label}: {s}")
        };
        Some(match d.as_str() {
            "json" => keys("JSON keys"),
            "kv" => keys("key=value"),
            _ => {
                let mut preview = parts.iter().take(4).cloned().collect::<Vec<_>>().join(", ");
                if parts.len() > 4 {
                    preview += ", \u{2026}";
                }
                format!("{} parts: {preview}", parts.len())
            }
        })
    }
}

/// Just enough of Python's `json.loads` to tell whether a cell is a JSON
/// object (and its keys, first-occurrence order) or an array (and its length).
/// Accepts Python's extensions `NaN`, `Infinity`, `-Infinity` and lone
/// surrogate escapes; rejects raw control characters in strings (strict mode).
mod pyjson {
    pub enum Top {
        Object(Vec<String>),
        Array(usize),
        Other,
    }

    pub fn top_level(s: &str) -> Option<Top> {
        let mut p = P { b: s.as_bytes(), s, i: 0 };
        p.ws();
        let top = match p.peek()? {
            b'{' => Top::Object(p.object()?),
            b'[' => Top::Array(p.array()?),
            _ => {
                p.value()?;
                Top::Other
            }
        };
        p.ws();
        if p.i != p.b.len() {
            return None;
        }
        Some(top)
    }

    struct P<'a> {
        b: &'a [u8],
        s: &'a str,
        i: usize,
    }

    impl P<'_> {
        fn peek(&self) -> Option<u8> {
            self.b.get(self.i).copied()
        }
        fn ws(&mut self) {
            while matches!(self.peek(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
                self.i += 1;
            }
        }
        fn lit(&mut self, w: &str) -> Option<()> {
            if self.s[self.i..].starts_with(w) {
                self.i += w.len();
                Some(())
            } else {
                None
            }
        }
        fn value(&mut self) -> Option<()> {
            match self.peek()? {
                b'{' => self.object().map(|_| ()),
                b'[' => self.array().map(|_| ()),
                b'"' => self.string().map(|_| ()),
                b'n' => self.lit("null"),
                b't' => self.lit("true"),
                b'f' => self.lit("false"),
                b'N' => self.lit("NaN"),
                b'I' => self.lit("Infinity"),
                b'-' if self.s[self.i..].starts_with("-Infinity") => self.lit("-Infinity"),
                b'-' | b'0'..=b'9' => self.number(),
                _ => None,
            }
        }
        fn digits(&mut self) -> usize {
            let st = self.i;
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.i += 1;
            }
            self.i - st
        }
        fn number(&mut self) -> Option<()> {
            if self.peek() == Some(b'-') {
                self.i += 1;
            }
            match self.peek()? {
                b'0' => self.i += 1,
                b'1'..=b'9' => {
                    self.digits();
                }
                _ => return None,
            }
            // Python's NUMBER_RE makes frac/exp optional: a bad tail simply
            // ends the number (and then fails as trailing data).
            if self.peek() == Some(b'.') && matches!(self.b.get(self.i + 1), Some(b'0'..=b'9')) {
                self.i += 1;
                self.digits();
            }
            if matches!(self.peek(), Some(b'e' | b'E')) {
                let save = self.i;
                self.i += 1;
                if matches!(self.peek(), Some(b'+' | b'-')) {
                    self.i += 1;
                }
                if self.digits() == 0 {
                    self.i = save;
                }
            }
            Some(())
        }
        fn hex4(&mut self) -> Option<u32> {
            let h = self.s.get(self.i..self.i + 4)?;
            if !h.bytes().all(|c| c.is_ascii_hexdigit()) {
                return None;
            }
            self.i += 4;
            u32::from_str_radix(h, 16).ok()
        }
        fn string(&mut self) -> Option<String> {
            self.i += 1; // opening quote
            let mut out = String::new();
            loop {
                let c = self.s[self.i..].chars().next()?;
                self.i += c.len_utf8();
                match c {
                    '"' => return Some(out),
                    '\\' => {
                        let e = self.peek()?;
                        self.i += 1;
                        match e {
                            b'"' => out.push('"'),
                            b'\\' => out.push('\\'),
                            b'/' => out.push('/'),
                            b'b' => out.push('\x08'),
                            b'f' => out.push('\x0c'),
                            b'n' => out.push('\n'),
                            b'r' => out.push('\r'),
                            b't' => out.push('\t'),
                            b'u' => {
                                let mut u = self.hex4()?;
                                if (0xd800..0xdc00).contains(&u) && self.s[self.i..].starts_with("\\u") {
                                    let save = self.i;
                                    self.i += 2;
                                    match self.hex4() {
                                        Some(l) if (0xdc00..0xe000).contains(&l) => {
                                            u = 0x10000 + ((u - 0xd800) << 10) + (l - 0xdc00);
                                        }
                                        _ => self.i = save,
                                    }
                                }
                                out.push(char::from_u32(u).unwrap_or('\u{fffd}'));
                            }
                            _ => return None,
                        }
                    }
                    c if (c as u32) < 0x20 => return None,
                    c => out.push(c),
                }
            }
        }
        fn object(&mut self) -> Option<Vec<String>> {
            self.i += 1;
            let mut keys: Vec<String> = Vec::new();
            self.ws();
            if self.peek()? == b'}' {
                self.i += 1;
                return Some(keys);
            }
            loop {
                self.ws();
                if self.peek()? != b'"' {
                    return None;
                }
                let k = self.string()?;
                if !keys.contains(&k) {
                    keys.push(k);
                }
                self.ws();
                if self.peek()? != b':' {
                    return None;
                }
                self.i += 1;
                self.ws();
                self.value()?;
                self.ws();
                match self.peek()? {
                    b',' => self.i += 1,
                    b'}' => {
                        self.i += 1;
                        return Some(keys);
                    }
                    _ => return None,
                }
            }
        }
        fn array(&mut self) -> Option<usize> {
            self.i += 1;
            let mut n = 0;
            self.ws();
            if self.peek()? == b']' {
                self.i += 1;
                return Some(0);
            }
            loop {
                self.ws();
                self.value()?;
                n += 1;
                self.ws();
                match self.peek()? {
                    b',' => self.i += 1,
                    b']' => {
                        self.i += 1;
                        return Some(n);
                    }
                    _ => return None,
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// TimeWindowSuggestionProvider
// ---------------------------------------------------------------------------

/// `_TIME_WINDOW_OPTIONS` from app.py.
pub const TIME_WINDOW_OPTIONS: [&str; 9] =
    ["off", "30s", "1m", "5m", "5m+", "15m", "15m+", "1h", "1h+"];

/// The option list app.py builds for the `@` prompt: the base windows, then
/// `"{col} {dur}"` for each datetime column and rolling/fixed duration.
pub fn time_window_options(dt_cols: &[String]) -> Vec<String> {
    let mut v: Vec<String> = TIME_WINDOW_OPTIONS.iter().map(|s| s.to_string()).collect();
    for col in dt_cols {
        for dur in ["5m", "5m+", "15m", "15m+", "1h", "1h+"] {
            v.push(format!("{col} {dur}"));
        }
    }
    v
}

pub const TW_FORMAT_OPTIONS: [&str; 12] = [
    "iso",
    "epoch",
    "epoch_ms",
    "relative",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d",
    "%H:%M:%S",
    "%m/%d/%Y %H:%M",
    "%b %d, %Y",
    "%d/%m/%Y",
    "%Y/%m/%d %H:%M:%S",
    "%b %d %H:%M:%S",
];

fn tw_format_description(f: &str) -> Option<&'static str> {
    Some(match f {
        "iso" => "2024-01-15T10:30:00",
        "epoch" => "1705312200",
        "epoch_ms" => "1705312200000",
        "relative" => "2m ago, 1h ago, 3d ago",
        "%Y-%m-%d %H:%M:%S" => "2024-01-15 10:30:00",
        "%Y-%m-%d" => "2024-01-15",
        "%H:%M:%S" => "10:30:00",
        "%m/%d/%Y %H:%M" => "01/15/2024 10:30",
        "%b %d, %Y" => "Jan 15, 2024",
        "%d/%m/%Y" => "15/01/2024",
        "%Y/%m/%d %H:%M:%S" => "2024/01/15 10:30:00",
        "%b %d %H:%M:%S" => "Jan 15 10:30:00",
        _ => return None,
    })
}

fn tw_duration_description(d: &str) -> Option<&'static str> {
    Some(match d {
        "off" => "clear time window",
        "30s" => "last 30 seconds",
        "1m" => "last 1 minute",
        "5m" => "last 5 minutes",
        "5m+" => "last 5 minutes (rolling)",
        "15m" => "last 15 minutes",
        "15m+" => "last 15 minutes (rolling)",
        "1h" => "last 1 hour",
        "1h+" => "last 1 hour (rolling)",
        _ => return None,
    })
}

/// Common timezones shown before the full IANA list.
pub const COMMON_TZ: [&str; 16] = [
    "UTC",
    "US/Eastern",
    "US/Central",
    "US/Mountain",
    "US/Pacific",
    "Europe/London",
    "Europe/Paris",
    "Europe/Berlin",
    "Asia/Tokyo",
    "Asia/Shanghai",
    "Asia/Kolkata",
    "Australia/Sydney",
    "EST",
    "CST",
    "MST",
    "PST",
];

/// `COMMON_TZ` followed by the rest of `available`, sorted.
pub fn timezone_list<I: IntoIterator<Item = String>>(available: I) -> Vec<String> {
    let mut rest: Vec<String> = available.into_iter().filter(|t| !COMMON_TZ.contains(&t.as_str())).collect();
    rest.sort();
    rest.dedup();
    COMMON_TZ.iter().map(|s| s.to_string()).chain(rest).collect()
}

/// Timezones from the bundled chrono-tz database (Python reads the system
/// tzdata via `zoneinfo.available_timezones()`, so the long tail can differ).
fn default_timezones() -> &'static Vec<String> {
    static TZ: OnceLock<Vec<String>> = OnceLock::new();
    TZ.get_or_init(|| timezone_list(chrono_tz::TZ_VARIANTS.iter().map(|t| t.name().to_string())))
}

/// The `@` prompt: durations and `col -> ` conversions, then formats or
/// timezone names after `->`.
#[derive(Clone, Debug)]
pub struct TimeWindowProvider {
    static_: StaticProvider,
    dt_col_names: Vec<String>,
    /// `COMMON_TZ` + the rest sorted; `None` → chrono-tz's list.
    pub timezones: Option<Vec<String>>,
}

impl TimeWindowProvider {
    /// `options`: usually [`time_window_options`]`(dt_cols)`.
    pub fn new(options: Vec<String>, dt_col_names: Vec<String>) -> Self {
        TimeWindowProvider { static_: StaticProvider::new(options, &[]), dt_col_names, timezones: None }
    }

    /// Override the timezone catalogue (already in `timezone_list` order).
    pub fn with_timezones(mut self, tz: Vec<String>) -> Self {
        self.timezones = Some(tz);
        self
    }

    fn all_tz(&self) -> &[String] {
        self.timezones.as_deref().unwrap_or_else(|| default_timezones())
    }

    fn match_tz(&self, partial: &str) -> Vec<String> {
        let lower = py_lower(partial);
        let all = self.all_tz();
        let prefix: Vec<String> = all.iter().filter(|t| py_lower(t).starts_with(&lower)).cloned().collect();
        if !partial.contains('/') {
            let substring: Vec<String> = all
                .iter()
                .filter(|t| !prefix.contains(t) && py_lower(t).contains(&lower))
                .cloned()
                .collect();
            let mut v = prefix;
            v.extend(substring);
            return capped(v, MAX_RESULTS);
        }
        capped(prefix, MAX_RESULTS)
    }

    fn after_arrow(&self, col: &str, fmt_part: &str) -> Vec<String> {
        let raw = py_lstrip(fmt_part);
        if let Some((src, rest)) = raw.split_once('>') {
            let rs = py_strip(rest);
            let parts = py_split1(rs);
            if parts.len() == 2 {
                let (dst, fp) = (parts[0], parts[1]);
                let prefix = format!("{src}>{dst}");
                let fl = py_lower(fp);
                return capped(
                    TW_FORMAT_OPTIONS
                        .iter()
                        .filter(|f| py_lower(f).starts_with(&fl))
                        .map(|f| format!("{col} -> {prefix} {f}"))
                        .collect(),
                    MAX_RESULTS,
                );
            }
            if !rs.is_empty() && py_rstrip(rest) != rest {
                let prefix = format!("{src}>{rs}");
                return capped(
                    TW_FORMAT_OPTIONS.iter().map(|f| format!("{col} -> {prefix} {f}")).collect(),
                    MAX_RESULTS,
                );
            }
            return capped(
                self.match_tz(rs).iter().map(|tz| format!("{col} -> {src}>{tz}")).collect(),
                MAX_RESULTS,
            );
        }
        let trimmed = py_strip(raw);
        if trimmed.is_empty() {
            return capped(TW_FORMAT_OPTIONS.iter().map(|f| format!("{col} -> {f}")).collect(), MAX_RESULTS);
        }
        let fl = py_lower(trimmed);
        let mut out: Vec<String> = TW_FORMAT_OPTIONS
            .iter()
            .filter(|f| py_lower(f).starts_with(&fl))
            .map(|f| format!("{col} -> {f}"))
            .collect();
        out.extend(self.match_tz(trimmed).iter().map(|tz| format!("{col} -> {tz}>")));
        capped(out, MAX_RESULTS)
    }
}

impl Provider for TimeWindowProvider {
    fn suggestions(&self, value: &str) -> Vec<String> {
        if let Some((col, fmt)) = value.split_once(" -> ") {
            return self.after_arrow(py_strip(col), fmt);
        }
        let base = self.static_.suggestions(value);
        let stripped = py_strip(value);
        if !stripped.is_empty() && !self.dt_col_names.is_empty() {
            let lower = py_lower(stripped);
            let arrow: Vec<String> = self
                .dt_col_names
                .iter()
                .filter(|c| py_lower(c).starts_with(&lower))
                .map(|c| format!("{c} -> "))
                .collect();
            if !arrow.is_empty() {
                if self.dt_col_names.iter().any(|c| c == stripped) && value.ends_with(' ') {
                    let mut v = arrow;
                    v.extend(base);
                    return capped(v, MAX_RESULTS);
                }
                let mut v = base;
                v.extend(arrow);
                return capped(v, MAX_RESULTS);
            }
        }
        base
    }

    fn description(&self, item: &str) -> Option<String> {
        if let Some((_, fmt_part)) = item.split_once(" -> ") {
            let mut fmt = py_strip(fmt_part);
            if fmt.contains('>') {
                let parts = py_split1(fmt);
                if parts.len() == 2 {
                    fmt = parts[1];
                } else {
                    return Some("select target timezone".into());
                }
            }
            return Some(tw_format_description(fmt).unwrap_or("convert timestamp format").into());
        }
        let stripped = py_strip(item);
        let parts = py_rsplit1(stripped);
        let dur = parts.last().copied().unwrap_or(stripped);
        if let Some(d) = tw_duration_description(dur) {
            return Some(if parts.len() > 1 { format!("filter by column: {d}") } else { d.into() });
        }
        if stripped.ends_with(" -> ") {
            return Some("convert timestamp format".into());
        }
        None
    }
}

// ---------------------------------------------------------------------------
// PipeSeparatedSuggestionProvider
// ---------------------------------------------------------------------------

/// Pipe-separated multi-select (`col1|col2|...`): completes the part after
/// the last `|`, excluding names already listed. Cap 20.
#[derive(Clone, Debug, Default)]
pub struct PipeSeparatedProvider {
    pub options: Vec<String>,
}

impl PipeSeparatedProvider {
    pub fn new(options: Vec<String>) -> Self {
        PipeSeparatedProvider { options }
    }
}

impl Provider for PipeSeparatedProvider {
    fn suggestions(&self, value: &str) -> Vec<String> {
        let (prefix, partial, selected): (String, &str, HashSet<String>) = match value.rsplit_once('|') {
            Some((head, tail)) => {
                let prefix = format!("{head}|");
                let sel = prefix
                    .split('|')
                    .map(py_strip)
                    .filter(|v| !v.is_empty())
                    .map(py_lower)
                    .collect();
                (prefix, tail, sel)
            }
            None => (String::new(), value, HashSet::new()),
        };
        let available = self.options.iter().filter(|o| !selected.contains(&py_lower(o)));
        if partial.is_empty() {
            return available.take(MAX_RESULTS).map(|o| format!("{prefix}{o}")).collect();
        }
        let lower = py_lower(partial);
        let mut starts = Vec::new();
        let mut contains = Vec::new();
        for item in available {
            let il = py_lower(item);
            if il.starts_with(&lower) {
                starts.push(format!("{prefix}{item}"));
            } else if il.contains(&lower) {
                contains.push(format!("{prefix}{item}"));
            }
        }
        starts.extend(contains);
        capped(starts, MAX_RESULTS)
    }
}

// ---------------------------------------------------------------------------
// ColumnValueSuggestionProvider
// ---------------------------------------------------------------------------

/// Distinct values of a column, most frequent first (the app orders them).
/// Prefix then substring; stops scanning once 20 matches are found.
#[derive(Clone, Debug, Default)]
pub struct ColumnValueProvider {
    pub values: Vec<String>,
}

impl ColumnValueProvider {
    pub fn new(values: Vec<String>) -> Self {
        ColumnValueProvider { values }
    }
}

/// `_get_column_values` from app_filters.py: distinct non-empty cell values,
/// ordered by descending count; ties keep first-seen order (stable sort).
pub fn values_by_frequency<'a, I: IntoIterator<Item = &'a str>>(cells: I) -> Vec<String> {
    let mut counts: indexmap::IndexMap<&str, usize> = indexmap::IndexMap::new();
    for c in cells {
        if !c.is_empty() {
            *counts.entry(c).or_insert(0) += 1;
        }
    }
    let mut v: Vec<(&str, usize)> = counts.into_iter().collect();
    v.sort_by(|a, b| b.1.cmp(&a.1));
    v.into_iter().map(|(s, _)| s.to_string()).collect()
}

impl Provider for ColumnValueProvider {
    fn suggestions(&self, value: &str) -> Vec<String> {
        if value.is_empty() {
            return self.values.iter().take(MAX_RESULTS).cloned().collect();
        }
        let lower = py_lower(value);
        let mut prefix = Vec::new();
        let mut substring = Vec::new();
        for item in &self.values {
            let il = py_lower(item);
            if il.starts_with(&lower) {
                prefix.push(item.clone());
            } else if il.contains(&lower) {
                substring.push(item.clone());
            }
            if prefix.len() + substring.len() >= MAX_RESULTS {
                break;
            }
        }
        prefix.extend(substring);
        capped(prefix, MAX_RESULTS)
    }
}

// ---------------------------------------------------------------------------
// FilePathSuggestionProvider
// ---------------------------------------------------------------------------

/// Filesystem completions. Paths are returned as pathlib would print them
/// (`./a` → `a`, `a//b` → `a/b`); directories get a trailing `/`. No `~`
/// expansion (the Python one does not expand either). Cap 20.
#[derive(Clone, Debug, Default)]
pub struct FilePathProvider {
    /// Directory relative paths are resolved against; `None` = process cwd.
    /// Only affects lookup, never the returned strings.
    pub base_dir: Option<PathBuf>,
}

/// pathlib's normalised string for a POSIX path.
fn pathlib_str(s: &str) -> String {
    if s.is_empty() {
        return ".".into();
    }
    let root = if s.starts_with("//") && !s.starts_with("///") {
        "//"
    } else if s.starts_with('/') {
        "/"
    } else {
        ""
    };
    let parts: Vec<&str> = s.split('/').filter(|p| !p.is_empty() && *p != ".").collect();
    let joined = parts.join("/");
    if root.is_empty() && joined.is_empty() {
        ".".into()
    } else {
        format!("{root}{joined}")
    }
}

/// `(parent, name)` of a normalised pathlib string.
fn pathlib_parent_name(norm: &str) -> (String, String) {
    match norm.rfind('/') {
        None => {
            if norm == "." { (".".into(), String::new()) } else { (".".into(), norm.into()) }
        }
        Some(i) => {
            let head = &norm[..i];
            let name = &norm[i + 1..];
            let parent = if head.is_empty() || head == "/" {
                if norm.starts_with("//") && i == 1 { "//".into() } else { "/".into() }
            } else {
                head.to_string()
            };
            (parent, name.to_string())
        }
    }
}

impl FilePathProvider {
    pub fn new() -> Self {
        Self::default()
    }

    fn resolve(&self, p: &str) -> PathBuf {
        match &self.base_dir {
            Some(b) if !p.starts_with('/') => b.join(p),
            _ => PathBuf::from(p),
        }
    }

    /// Sorted `(name, is_dir)` entries of `dir`, or `None` on error.
    fn entries(&self, dir: &str) -> Option<Vec<(String, bool)>> {
        let rd = std::fs::read_dir(self.resolve(dir)).ok()?;
        let mut v: Vec<(String, bool)> = rd
            .filter_map(|e| e.ok())
            .map(|e| {
                let is_dir = std::fs::metadata(e.path()).map(|m| m.is_dir()).unwrap_or(false);
                (e.file_name().to_string_lossy().into_owned(), is_dir)
            })
            .collect();
        v.sort();
        Some(v)
    }

    fn join(dir: &str, name: &str, is_dir: bool) -> String {
        let mut s = match dir {
            "." => name.to_string(),
            d if d.ends_with('/') => format!("{d}{name}"),
            d => format!("{d}/{name}"),
        };
        if is_dir {
            s.push('/');
        }
        s
    }

    fn is_dir(&self, p: &str) -> bool {
        self.resolve(p).is_dir()
    }
}

impl Provider for FilePathProvider {
    fn suggestions(&self, value: &str) -> Vec<String> {
        if value.is_empty() {
            return self
                .entries(".")
                .unwrap_or_default()
                .into_iter()
                .take(MAX_RESULTS)
                .map(|(n, d)| Self::join(".", &n, d))
                .collect();
        }
        let norm = pathlib_str(value);
        if value.ends_with('/') {
            if self.is_dir(&norm) {
                return self
                    .entries(&norm)
                    .unwrap_or_default()
                    .into_iter()
                    .take(MAX_RESULTS)
                    .map(|(n, d)| Self::join(&norm, &n, d))
                    .collect();
            }
            return vec![];
        }
        let (parent, name) = pathlib_parent_name(&norm);
        let partial = py_lower(&name);
        if !self.is_dir(&parent) {
            return vec![];
        }
        let mut out = Vec::new();
        for (n, d) in self.entries(&parent).unwrap_or_default() {
            if py_lower(&n).starts_with(&partial) {
                out.push(Self::join(&parent, &n, d));
                if out.len() >= MAX_RESULTS {
                    break;
                }
            }
        }
        out
    }
}

// ---------------------------------------------------------------------------
// ExModeSuggestionProvider
// ---------------------------------------------------------------------------

/// Ex-mode command names, in dropdown order.
pub const EX_COMMANDS: [&str; 40] = [
    "sort", "filter", "f", "exclude", "e", "where", "let", "agg", "bucket", "s/", "type", "clear",
    "cols", "w", "write", "recipe", "o", "open", "q", "q!", "limit", "drop", "pause", "resume", "disconnect", "memory", "prof", "audit",
    "delim", "delimiter", "set theme", "set keymap", "set max-lines", "set max-memory", "set at-limit", "mark", "marks", "delmark",
    "delmarks!", "help",
];

/// Dropdown description for an ex-mode command.
pub fn ex_description(item: &str) -> Option<&'static str> {
    Some(match item {
        "sort" => "sort by column",
        "filter" => "filter column by pattern",
        "f" => "filter (short alias)",
        "exclude" => "exclude matches from column",
        "e" => "exclude (short alias)",
        "where" => "filter by condition (e.g. :where latency > 500 && status != 200)",
        "let" => "add a computed column (e.g. :let secs = latency / 1000)",
        "agg" => "add per-group aggregates (e.g. :agg sum(amount), avg(amount))",
        "bucket" => "group into time buckets (e.g. :bucket time 5m)",
        "recipe" => "export this view as a recipe for nless --replay",
        "s/" => "substitute in column(s)",
        "type" => "set column type (numeric/date/string/auto)",
        "clear" => "reset sort, search, and columns",
        "cols" => "show/hide columns",
        "w" | "write" => "write buffer to file",
        "o" | "open" => "open file in new group",
        "q" => "close buffer or quit",
        "q!" => "pipe to stdout and exit",
        "delim" | "delimiter" => "change delimiter",
        "set theme" => "switch theme",
        "set keymap" => "switch keymap",
        "set max-lines" => "keep only the newest N lines of each input, in every run (off: keep all)",
        "set max-memory" => "keep nless to about this much memory, in every run (e.g. 500mb; off: no limit)",
        "set at-limit" => "at a limit, drop the oldest lines, pause reading or disconnect the input, in every run",
        "limit" => "keep only the newest N lines of each input, or those that fit a size (e.g. :limit 100k, :limit 500mb pause, :limit off)",
        "drop" => "drop the rows read so far; the stream goes on",
        "pause" => "stop reading the inputs (nothing is lost)",
        "resume" => "read the inputs again",
        "disconnect" => "close this tab's input for good: its writer is let go, what was read stays",
        "memory" => "what nless holds in memory, and what is left",
        "prof" => "a tab of bars: nless's own memory, speed and work, a reading a second (:prof table for the readings as rows)",
        "audit" => "the log of what agents did in this session",
        "mark" => "set mark at current row (e.g. :mark a)",
        "marks" => "list all marks in current buffer",
        "delmark" => "delete mark(s) (e.g. :delmark a or :delmark abc)",
        "delmarks!" => "delete all marks",
        "help" => "show help screen",
        _ => return None,
    })
}

/// One column of the current buffer, in display order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnInfo {
    pub name: String,
    pub hidden: bool,
}

/// What the ex-mode provider reads from the app. It is queried on every
/// keystroke (like the Python provider, which reads `app._get_current_buffer()`
/// live), so implement it on a handle to live state if the prompt can stay
/// open across commands; [`ExContext`] is the plain snapshot version.
pub trait ExModeSource {
    /// `buffer.current_columns` in order, hidden ones included.
    fn columns(&self) -> Vec<ColumnInfo>;
    /// Cell values of column `idx` (an index into [`columns`](Self::columns))
    /// over the *displayed* rows, skipping rows too short to have it. Raw
    /// values are fine (and duplicates are fine): the provider strips, drops
    /// empties, de-dups and sorts.
    fn column_values(&self, idx: usize) -> Vec<String>;
    /// Theme names (any order; the provider sorts).
    fn theme_names(&self) -> Vec<String>;
    /// Keymap names (any order; the provider sorts).
    fn keymap_names(&self) -> Vec<String>;
    /// The marks of the current tab: the letter, and the row it is on
    /// (counted from 0).
    fn marks(&self) -> Vec<(char, usize)> {
        vec![]
    }
}

/// Plain-data [`ExModeSource`].
#[derive(Default)]
pub struct ExContext {
    /// All columns of the current buffer, in order, with their hidden flag.
    pub columns: Vec<ColumnInfo>,
    /// Displayed-row values for a column index (see
    /// [`ExModeSource::column_values`]). `None` → no values.
    pub column_values: Option<Box<dyn Fn(usize) -> Vec<String>>>,
    pub theme_names: Vec<String>,
    pub keymap_names: Vec<String>,
    pub marks: Vec<(char, usize)>,
}

impl ExModeSource for ExContext {
    fn columns(&self) -> Vec<ColumnInfo> {
        self.columns.clone()
    }
    fn column_values(&self, idx: usize) -> Vec<String> {
        self.column_values.as_ref().map(|f| f(idx)).unwrap_or_default()
    }
    fn theme_names(&self) -> Vec<String> {
        self.theme_names.clone()
    }
    fn keymap_names(&self) -> Vec<String> {
        self.keymap_names.clone()
    }
    fn marks(&self) -> Vec<(char, usize)> {
        self.marks.clone()
    }
}

/// `:` prompt completions (command names, then per-command arguments).
pub struct ExModeProvider {
    pub source: Box<dyn ExModeSource>,
    pub files: FilePathProvider,
}

fn quote_col(name: &str) -> String {
    if name.contains(' ') { format!("\"{name}\"") } else { name.to_string() }
}

fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_'
}

fn is_ident_rest(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'.'
}

/// `re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.]*", s)`.
fn is_ident(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty() && is_ident_start(b[0]) && b[1..].iter().all(|&c| is_ident_rest(c))
}

/// `re.search(r"[A-Za-z_][A-Za-z0-9_.]*$", s)` → the match (Python's `$`
/// also matches before a single trailing newline).
fn trailing_ident(s: &str) -> &str {
    let b = s.as_bytes();
    let end = if b.last() == Some(&b'\n') { b.len() - 1 } else { b.len() };
    // Leftmost start i with an ident-start byte whose run of ident bytes
    // reaches `end` (or the true end).
    let mut i = 0;
    while i < b.len() {
        if is_ident_start(b[i]) {
            let mut j = i + 1;
            while j < b.len() && is_ident_rest(b[j]) {
                j += 1;
            }
            if j == b.len() || j == end {
                return &s[i..j];
            }
            i = j;
        } else {
            i += 1;
        }
    }
    ""
}

/// The column a command's arguments start with, which may be in double
/// quotes, and what follows it: None while the column is still being typed.
fn split_col(args: &str) -> (&str, Option<&str>) {
    if let Some(rest) = args.strip_prefix('"') {
        return match rest.find('"') {
            Some(end) => (&rest[..end], Some(py_lstrip(&rest[end + 1..]))),
            None => (rest, None),
        };
    }
    let parts = py_split1(args);
    match parts.len() {
        0 => ("", None),
        1 => (parts[0], args.ends_with(' ').then_some("")),
        _ => (parts[0], Some(parts[1])),
    }
}

// ---- what the arguments of each command are --------------------------------

/// What a limit does when it is reached.
const AT_LIMIT: [(&str, &str); 3] = [
    ("drop", "at the limit, drop the oldest lines"),
    ("pause", "at the limit, stop reading: nothing is dropped"),
    ("disconnect", "at the limit, close the input for good: its writer is let go"),
];

const DELIMITERS: [(&str, &str); 8] = [
    ("\\t", "tab"),
    (",", "comma"),
    ("|", "pipe"),
    (";", "semicolon"),
    ("space", "one or more spaces"),
    ("space+", "two or more spaces, so a value may hold single spaces"),
    ("raw", "no splitting: each line is one column"),
    ("json", "a JSON object on each line: its keys are the columns"),
];

const COLUMN_TYPES: [(&str, &str); 4] = [
    ("numeric", "sort and compare its values as numbers"),
    ("date", "sort and compare its values as dates and times"),
    ("string", "sort and compare its values as text"),
    ("auto", "let nless tell from the values"),
];

const SORT_ORDERS: [(&str, &str); 2] = [("asc", "smallest first"), ("desc", "largest first")];

const PROF_VIEWS: [(&str, &str); 2] =
    [("bars", "a bar for each number"), ("table", "the readings as rows, one a second")];

const CMP_OPS: [(&str, &str); 8] = [
    ("==", "is equal to"),
    ("!=", "is not equal to"),
    (">", "is greater than"),
    (">=", "is greater than or equal to"),
    ("<", "is less than"),
    ("<=", "is less than or equal to"),
    ("=~", "matches the regular expression"),
    ("!~", "does not match the regular expression"),
];

const LOGIC_OPS: [(&str, &str); 2] = [("&&", "and: both must hold"), ("||", "or: either may hold")];

const ARITH_OPS: [(&str, &str); 4] = [("+", "plus"), ("-", "minus"), ("*", "times"), ("/", "divided by")];

/// The functions of `:where` and `:let` (`expr.rs`).
const EXPR_FUNCTIONS: [(&str, &str); 9] = [
    ("contains", "contains(text, part): text has part in it"),
    ("startswith", "startswith(text, start): text begins with start"),
    ("endswith", "endswith(text, end): text ends with end"),
    ("len", "len(text): how many characters it has"),
    ("upper", "upper(text): in capital letters"),
    ("lower", "lower(text): in small letters"),
    ("abs", "abs(number): without its sign"),
    ("round", "round(number, digits): to that many decimal places"),
    ("bucket", "bucket(time, '5m'): the start of the stretch of time it is in"),
];

fn described(table: &[(&'static str, &'static str)], word: &str) -> Option<String> {
    table.iter().find(|(w, _)| *w == word).map(|(_, d)| d.to_string())
}

/// What `100k`, `500mb` or `off` asks of a limit, in words.
fn limit_description(word: &str) -> Option<String> {
    use crate::limit::Asked;
    Some(match crate::limit::parse_limit(word).ok()? {
        Asked::Off => "no limit: every line is kept".to_string(),
        Asked::Lines(n) => format!("keep the newest {} lines of each input", crate::app::commas(n)),
        Asked::Memory(b) => format!("keep nless to about {} of memory", crate::memory::size(b)),
    })
}

/// A command's arguments as its usage line writes them, and what each one
/// is.  The command's own name goes in front.
type UsageArgs = &'static [(&'static str, &'static str)];

fn ex_usage(cmd: &str) -> Option<(&'static str, UsageArgs)> {
    Some(match cmd {
        "sort" => (
            "<column> [asc|desc]",
            &[("<column>", "the column to sort by"), ("[asc|desc]", "asc: smallest first; desc: largest first")],
        ),
        "filter" | "f" => (
            "<column> <pattern>",
            &[
                ("<column>", "the column to look in"),
                ("<pattern>", "a regular expression, in any case: the rows it matches stay"),
            ],
        ),
        "exclude" | "e" => (
            "<column> <pattern>",
            &[
                ("<column>", "the column to look in"),
                ("<pattern>", "a regular expression, in any case: the rows it matches go"),
            ],
        ),
        "where" => ("<condition>", &[("<condition>", "")]),
        "let" | "add-column" | "addcol" => {
            ("<name> = <expression>", &[("<name>", "a name for the new column, then ="), ("<expression>", "")])
        }
        "agg" | "aggregate" => (
            "<function>(<column>), ...",
            &[("<function>(<column>)", "sum, avg, min, max or distinct of a column, for each group")],
        ),
        "bucket" => (
            "<column> <size>",
            &[
                ("<column>", "a column of times (_arrival: when each line came in)"),
                ("<size>", "how long each stretch of time is: 30s, 5m, 1h, 1d"),
            ],
        ),
        "type" => (
            "<column> <numeric|date|string|auto>",
            &[
                ("<column>", "the column to set the type of"),
                ("<numeric|date|string|auto>", "how its values sort and compare"),
            ],
        ),
        "cols" | "columns" => (
            "<column>|<column>|...",
            &[("<column>|<column>|...", "the columns to show, with | between them; all shows every column")],
        ),
        "w" | "write" => {
            ("<file|->", &[("<file|->", "the file to write the rows to; - writes them to stdout and exits")])
        }
        "o" | "open" => ("<file>", &[("<file>", "a file to open in a new group")]),
        "recipe" => ("[file]", &[("[file]", "the file to write the recipe to; left out, it is named after the input")]),
        "delim" | "delimiter" => (
            "<delimiter>",
            &[("<delimiter>", "a character, a word from the list, or a regular expression whose groups are the columns")],
        ),
        "limit" => (
            "<N|size|off> [drop|pause|disconnect]",
            &[
                ("<N|size|off>", "lines (100k, 2m) or memory (500mb, 2gb) to keep; off keeps everything"),
                ("[drop|pause|disconnect]", "at the limit: drop the oldest lines, pause reading, or disconnect the input"),
            ],
        ),
        "prof" | "profile" => {
            ("[bars|table]", &[("[bars|table]", "bars: a bar for each number; table: the readings as rows")])
        }
        "mark" => ("<a-z>", &[("<a-z>", "a letter to name the cursor's row")]),
        "delmark" | "delmarks" => ("<letters>", &[("<letters>", "the marks to delete: a, or several as abc")]),
        _ => return None,
    })
}

/// `:set`, by its setting.
fn set_usage(setting: &str) -> Option<(&'static str, UsageArgs)> {
    Some(match setting {
        "theme" => ("theme <name>", &[("<name>", "a theme, kept for every run")]),
        "keymap" => ("keymap <name>", &[("<name>", "a keymap, kept for every run")]),
        "max-lines" | "max_lines" => (
            "max-lines <N|off>",
            &[("<N|off>", "the newest lines to keep of each input, in every run: 100000, 100k, 2m, or off")],
        ),
        "max-memory" | "max_memory" | "max_memory_mb" => (
            "max-memory <size|off>",
            &[("<size|off>", "the memory to keep nless to, in every run: 500mb, 2gb, or off")],
        ),
        "at-limit" | "at_limit" => (
            "at-limit <drop|pause|disconnect>",
            &[("<drop|pause|disconnect>", "what a limit does when it is reached, in every run")],
        ),
        _ => return None,
    })
}

/// The commands that take no arguments.
const NO_ARGUMENTS: [&str; 17] = [
    "clear", "reset", "q", "quit", "q!", "quit!", "drop", "pause", "resume", "disconnect", "memory", "mem", "marks",
    "delmarks!", "help", "header", "audit",
];

fn usage_hint(cmd: &str, (rest, args): (&'static str, UsageArgs), at: usize, note: Option<String>) -> Hint {
    let usage = format!("{cmd} {rest}");
    let arg = args.get(at.min(args.len().saturating_sub(1)));
    let mark = arg.and_then(|(piece, _)| rest.find(piece).map(|i| cmd.len() + 1 + i..cmd.len() + 1 + i + piece.len()));
    let note = note.unwrap_or_else(|| arg.map(|(_, n)| n.to_string()).unwrap_or_default());
    Hint { usage, mark, note }
}

// ---- the expressions of :where and :let ------------------------------------

/// A finished piece of an expression, as far as suggesting what comes next
/// needs to tell them apart.
#[derive(Debug, PartialEq)]
enum ETok {
    /// A number, a string, or a name that is no column of ours to look up.
    Operand,
    Col(String),
    Close,
    Cmp(String),
    Logic,
    Not,
    /// `(` and `,`: an operand is due.
    Open,
    Arith,
}

/// The piece the cursor is in, if the text ends inside one.
#[derive(Debug, PartialEq)]
enum Partial<'a> {
    None,
    Word(&'a str),
    Num(&'a str),
    /// An open quote, and what follows it.
    Str(char, &'a str),
    /// An open backtick, and what follows it.
    Tick(&'a str),
}

/// The finished pieces of `src`, the piece it ends in, and where that
/// piece starts.
fn scan_expr(src: &str) -> (Vec<ETok>, Partial<'_>, usize) {
    let b = src.as_bytes();
    let mut toks = vec![];
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if matches!(c, b'\'' | b'"' | b'`') {
            match src[i + 1..].find(c as char) {
                Some(j) => {
                    toks.push(if c == b'`' { ETok::Col(src[i + 1..i + 1 + j].to_string()) } else { ETok::Operand });
                    i += j + 2;
                }
                None if c == b'`' => return (toks, Partial::Tick(&src[i + 1..]), i),
                None => return (toks, Partial::Str(c as char, &src[i + 1..]), i),
            }
        } else if c.is_ascii_digit() || (c == b'.' && b.get(i + 1).is_some_and(u8::is_ascii_digit)) {
            let mut j = i;
            while j < b.len() && (b[j].is_ascii_digit() || b[j] == b'.') {
                j += 1;
            }
            if j == b.len() {
                return (toks, Partial::Num(&src[i..]), i);
            }
            toks.push(ETok::Operand);
            i = j;
        } else if is_ident_start(c) {
            let mut j = i + 1;
            while j < b.len() && is_ident_rest(b[j]) {
                j += 1;
            }
            if j == b.len() {
                return (toks, Partial::Word(&src[i..]), i);
            }
            let word = &src[i..j];
            toks.push(match word.to_ascii_lowercase().as_str() {
                "and" | "or" => ETok::Logic,
                "not" => ETok::Not,
                _ => ETok::Col(word.to_string()),
            });
            i = j;
        } else {
            let two = if i + 2 <= b.len() && src.is_char_boundary(i + 2) { &src[i..i + 2] } else { "" };
            if matches!(two, "&&" | "||") {
                toks.push(ETok::Logic);
                i += 2;
            } else if matches!(two, "==" | "!=" | "<=" | ">=" | "=~" | "!~") {
                toks.push(ETok::Cmp(two.to_string()));
                i += 2;
            } else {
                match c {
                    b'<' | b'>' | b'=' => toks.push(ETok::Cmp((c as char).to_string())),
                    b'!' => toks.push(ETok::Not),
                    b'+' | b'-' | b'*' | b'/' => toks.push(ETok::Arith),
                    b'(' | b',' => toks.push(ETok::Open),
                    b')' => toks.push(ETok::Close),
                    _ => {}
                }
                i += src[i..].chars().next().map_or(1, char::len_utf8);
            }
        }
    }
    (toks, Partial::None, src.len())
}

fn is_operand(t: Option<&ETok>) -> bool {
    matches!(t, Some(ETok::Operand | ETok::Col(_) | ETok::Close))
}

/// A cell's value that an expression reads as a number.
fn is_number(v: &str) -> bool {
    let d = v.strip_prefix('-').unwrap_or(v);
    !d.is_empty()
        && d.bytes().all(|b| b.is_ascii_digit() || b == b'.')
        && d.bytes().filter(|&b| b == b'.').count() <= 1
        && d.bytes().any(|b| b.is_ascii_digit())
}

/// Whether a number is written the one way its value is: `01234`, `5.` and
/// `1.50` are not, and bare they would also match `1234`, `5` and `1.5`.
fn is_plain_number(v: &str) -> bool {
    let d = v.strip_prefix('-').unwrap_or(v);
    let (whole, part) = d.split_once('.').unwrap_or((d, ""));
    is_number(v)
        && !whole.is_empty()
        && (whole == "0" || !whole.starts_with('0'))
        && (!d.contains('.') || (!part.is_empty() && !part.ends_with('0')))
}

/// A cell's value as an expression writes it: a number bare, text in
/// quotes.  `exact` is a test for equality, where a number that is not
/// written plainly goes in quotes so that only cells written the same way
/// match.  None for text with both kinds of quote in it, which the language
/// cannot write.
fn value_item(v: &str, exact: bool) -> Option<String> {
    if is_number(v) && !(exact && !is_plain_number(v)) {
        Some(v.to_string())
    } else if !v.contains('\'') {
        Some(format!("'{v}'"))
    } else if !v.contains('"') {
        Some(format!("\"{v}\""))
    } else {
        None
    }
}

/// What is due where an expression ends.
fn expr_note(expr: &str, arith: bool) -> &'static str {
    let (toks, _, _) = scan_expr(expr);
    match toks.last() {
        Some(ETok::Cmp(op)) if op.ends_with('~') => "a regular expression in quotes, like '^5\\d\\d$'",
        Some(ETok::Cmp(_)) => "a value: a number, text in quotes, or another column",
        t if is_operand(t) && arith => "+ - * /, or a comparison: == != > >= < <= =~ !~",
        t if is_operand(t) => "a comparison: == != > >= < <= =~ !~; then && or || to add another",
        _ => "a column (in `backticks` if its name has spaces), a value or a function",
    }
}

impl ExModeProvider {
    pub fn new(source: Box<dyn ExModeSource>) -> Self {
        ExModeProvider { source, files: FilePathProvider::default() }
    }

    fn column_names(&self) -> Vec<String> {
        self.source.columns().into_iter().filter(|c| !c.hidden).map(|c| c.name).collect()
    }

    fn column_values(&self, col_name: &str) -> Vec<String> {
        let lower = py_lower(col_name);
        let Some(idx) = self.source.columns().iter().position(|c| py_lower(&c.name) == lower) else {
            return vec![];
        };
        let mut seen: Vec<String> = self
            .source
            .column_values(idx)
            .iter()
            .map(|v| py_strip(v))
            .filter(|v| !v.is_empty())
            .map(String::from)
            .collect();
        seen.sort();
        seen.dedup();
        seen
    }

    /// Shared shape of `type` / `sort` / `bucket`: a column, then a keyword.
    fn col_then_word(&self, cmd: &str, args: &str, cols: &[String], words: &[&str], all_if_empty: bool) -> Vec<String> {
        let (col_part, rest) = split_col(args);
        let cl = py_lower(col_part);
        let matched = !col_part.is_empty() && cols.iter().any(|c| py_lower(c) == cl);
        if let (true, Some(rest)) = (matched, rest) {
            let wp = py_lower(rest);
            return words
                .iter()
                .filter(|w| w.starts_with(&wp))
                .map(|w| format!("{cmd} {} {w}", quote_col(col_part)))
                .collect();
        }
        if all_if_empty && args.is_empty() {
            return cols.iter().take(MAX_RESULTS).map(|c| format!("{cmd} {}", quote_col(c))).collect();
        }
        let lower = py_lower(args.strip_prefix('"').unwrap_or(args));
        capped(
            cols.iter()
                .filter(|c| py_lower(c).starts_with(&lower))
                .map(|c| format!("{cmd} {}", quote_col(c)))
                .collect(),
            MAX_RESULTS,
        )
    }

    /// What may come next in the expression `expr`, which `value` ends with.
    /// `arith` is `:let`, where sums come before comparisons.
    fn expr_suggestions(&self, value: &str, expr: &str, arith: bool) -> Vec<String> {
        let (toks, partial, at) = scan_expr(expr);
        let base = &value[..value.len() - expr.len() + at];
        let spaced = value.ends_with(char::is_whitespace);
        let last = toks.last();
        // the column a value is being compared with
        let (compared_col, exact) = match toks.as_slice() {
            [.., ETok::Col(c), ETok::Cmp(op)] if !op.ends_with('~') => (Some(c.as_str()), matches!(op.as_str(), "==" | "!=" | "=")),
            _ => (None, false),
        };
        let cols = self.column_names();
        let col_item = |c: &String| if is_ident(c) { c.clone() } else { format!("`{c}`") };
        let operands = |out: &mut Vec<String>, lead: &str, start: &str| {
            let l = py_lower(start);
            out.extend(cols.iter().filter(|c| py_lower(c).starts_with(&l)).map(|c| format!("{lead}{}", col_item(c))));
            out.extend(EXPR_FUNCTIONS.iter().filter(|(f, _)| f.starts_with(&l)).map(|(f, _)| format!("{lead}{f}(")));
        };
        let values = |out: &mut Vec<String>, lead: &str, start: &str| {
            let Some(c) = compared_col else { return };
            let l = py_lower(start);
            out.extend(
                self.column_values(c)
                    .iter()
                    .filter(|v| py_lower(v).starts_with(&l))
                    .filter_map(|v| value_item(v, exact))
                    .map(|v| format!("{lead}{v}")),
            );
        };
        let mut out: Vec<String> = vec![];
        match partial {
            Partial::Tick(p) => {
                let l = py_lower(p);
                out.extend(cols.iter().filter(|c| py_lower(c).starts_with(&l)).map(|c| format!("{base}`{c}`")));
            }
            Partial::Str(q, p) => {
                if let Some(c) = compared_col {
                    let l = py_lower(p);
                    out.extend(
                        self.column_values(c)
                            .iter()
                            .filter(|v| !v.contains(q) && py_lower(v).starts_with(&l))
                            .map(|v| format!("{base}{q}{v}{q}")),
                    );
                }
            }
            Partial::Num(p) => {
                if let Some(c) = compared_col {
                    out.extend(
                        self.column_values(c)
                            .iter()
                            .filter(|v| is_number(v) && v.starts_with(p))
                            .map(|v| format!("{base}{v}")),
                    );
                }
            }
            Partial::Word(p) if is_operand(last) => {
                let l = py_lower(p);
                out.extend(["and", "or"].iter().filter(|w| w.starts_with(&l)).map(|w| format!("{base}{w} ")));
            }
            Partial::Word(p) => {
                values(&mut out, base, p);
                operands(&mut out, base, p);
            }
            Partial::None if is_operand(last) => {
                if spaced {
                    let mut compared = false;
                    for t in &toks {
                        match t {
                            ETok::Cmp(_) => compared = true,
                            ETok::Logic => compared = false,
                            _ => {}
                        }
                    }
                    let mut ops: Vec<&str> = vec![];
                    if !compared {
                        if arith {
                            ops.extend(ARITH_OPS.iter().map(|(o, _)| *o));
                        }
                        ops.extend(CMP_OPS.iter().map(|(o, _)| *o));
                    }
                    // a call such as contains() is a condition as it stands
                    if compared || last == Some(&ETok::Close) {
                        ops.extend(LOGIC_OPS.iter().map(|(o, _)| *o));
                    }
                    out.extend(ops.iter().map(|o| format!("{base}{o} ")));
                }
            }
            Partial::None => match last {
                Some(ETok::Cmp(op)) => {
                    let sp = if spaced { "" } else { " " };
                    // `=` may be the start of `==` or `=~`
                    if let (false, Some(stem)) = (spaced, base.strip_suffix(op.as_str())) {
                        out.extend(
                            CMP_OPS
                                .iter()
                                .filter(|(o, _)| o.len() > op.len() && o.starts_with(op.as_str()))
                                .map(|(o, _)| format!("{stem}{o} ")),
                        );
                    }
                    if !op.ends_with('~') {
                        let lead = format!("{base}{sp}");
                        values(&mut out, &lead, "");
                        operands(&mut out, &lead, "");
                    }
                }
                Some(ETok::Not) if !spaced && toks.len() >= 2 && is_operand(toks.get(toks.len() - 2)) => {
                    if let Some(stem) = base.strip_suffix('!') {
                        out.extend(["!=", "!~"].iter().map(|o| format!("{stem}{o} ")));
                    }
                }
                _ => {
                    let sp = if spaced || matches!(last, None | Some(ETok::Open | ETok::Not)) { "" } else { " " };
                    operands(&mut out, &format!("{base}{sp}"), "");
                }
            },
        }
        capped(out, MAX_RESULTS)
    }

    /// The description of a suggestion that is a command with arguments.
    fn arg_description(&self, item: &str) -> Option<String> {
        let parts = py_split1(item);
        let cmd = py_lower(parts.first()?);
        let args = *parts.get(1)?;
        let words: Vec<&str> = args.split_whitespace().collect();
        let last = *words.last()?;
        match cmd.as_str() {
            "sort" => described(&SORT_ORDERS, split_col(args).1?),
            "type" => described(&COLUMN_TYPES, split_col(args).1?),
            "limit" => described(&AT_LIMIT, last).or_else(|| limit_description(last)),
            "set" => match (words.first().copied()?, words.get(1).copied()?) {
                ("at-limit", v) => described(&AT_LIMIT, v),
                ("max-lines" | "max-memory", v) => limit_description(v),
                _ => None,
            },
            "prof" => described(&PROF_VIEWS, last),
            "delim" | "delimiter" => described(&DELIMITERS, args),
            "w" | "write" if args == "-" => Some("write the rows to stdout and exit".into()),
            "delmark" => {
                let c = last.chars().last()?;
                let row = self.source.marks().into_iter().find(|(m, _)| *m == c)?.1;
                Some(format!("row {}", crate::app::commas(row + 1)))
            }
            "where" | "let" | "add-column" | "addcol" => {
                if let Some(call) = item.strip_suffix('(') {
                    return described(&EXPR_FUNCTIONS, trailing_ident(call));
                }
                described(&CMP_OPS, last)
                    .or_else(|| described(&LOGIC_OPS, last))
                    .or_else(|| described(&ARITH_OPS, last))
                    .or_else(|| described(&[("and", "both must hold"), ("or", "either may hold")], last))
            }
            _ => None,
        }
    }
}

impl Provider for ExModeProvider {
    fn description(&self, item: &str) -> Option<String> {
        ex_description(item).map(String::from).or_else(|| self.arg_description(item))
    }

    fn hint(&self, value: &str) -> Option<Hint> {
        // s/pattern/replacement/flags, with any mark for the slash
        let mut cs = py_lstrip(value).chars();
        if cs.next() == Some('s') {
            if let Some(sep) = cs.next().filter(|c| !c.is_alphanumeric() && !c.is_whitespace()) {
                let (mut seps, mut escaped) = (0, false);
                for c in cs {
                    if escaped {
                        escaped = false;
                    } else if c == '\\' {
                        escaped = true;
                    } else if c == sep {
                        seps += 1;
                    }
                }
                let args: UsageArgs = &[
                    ("<pattern>", "a regular expression to look for in the cursor's column"),
                    ("<replacement>", "what to put in place of each match"),
                    ("[gi]", "g: in every column; i: in any case"),
                ];
                let usage = "s/<pattern>/<replacement>/[gi]";
                let (piece, note) = args[seps.min(2)];
                let mark = usage.find(piece).map(|i| i..i + piece.len());
                return Some(Hint { usage: usage.into(), mark, note: note.into() });
            }
        }
        let parts = py_split1(value);
        if parts.is_empty() || (parts.len() == 1 && !value.ends_with(' ')) {
            return None;
        }
        let cmd = py_lower(parts[0]);
        let args = parts.get(1).copied().unwrap_or("");
        if NO_ARGUMENTS.contains(&cmd.as_str()) || cmd == "noheader" {
            return Some(Hint { usage: cmd, mark: None, note: "takes no arguments".into() });
        }
        if cmd == "set" {
            let sp = py_split1(args);
            let setting = sp.first().map(|s| py_lower(s)).unwrap_or_default();
            if sp.len() > 1 || (sp.len() == 1 && args.ends_with(' ')) {
                return set_usage(&setting).map(|u| usage_hint("set", u, 0, None));
            }
            let all: (&'static str, UsageArgs) = (
                "<theme|keymap|max-lines|max-memory|at-limit> <value>",
                &[("<theme|keymap|max-lines|max-memory|at-limit>", "a setting to change and keep for every run")],
            );
            return Some(usage_hint("set", all, 0, None));
        }
        let usage = ex_usage(&cmd)?;
        let (at, note) = match cmd.as_str() {
            "sort" | "type" | "bucket" | "filter" | "f" | "exclude" | "e" => {
                (if split_col(args).1.is_some() { 1 } else { 0 }, None)
            }
            "where" => (0, Some(expr_note(args, false).to_string())),
            "let" | "add-column" | "addcol" => match args.split_once('=') {
                Some((_, expr)) => (1, Some(expr_note(expr, true).to_string())),
                None => (0, None),
            },
            "limit" => {
                let first = args.split_whitespace().next().unwrap_or("");
                let mode = !first.is_empty()
                    && !"off".starts_with(&py_lower(first))
                    && AT_LIMIT.iter().any(|(m, _)| m.starts_with(&py_lower(first)));
                (if mode || split_col(args).1.is_some() { 1 } else { 0 }, None)
            }
            "mark" => {
                let mut marks: Vec<char> = self.source.marks().into_iter().map(|(c, _)| c).collect();
                marks.sort();
                let used: Vec<String> = marks.iter().map(char::to_string).collect();
                let note = match used.is_empty() {
                    true => None,
                    false => Some(format!("a letter to name the cursor's row (in use: {})", used.join(" "))),
                };
                (0, note)
            }
            _ => (0, None),
        };
        Some(usage_hint(&cmd, usage, at, note))
    }

    fn suggestions(&self, value: &str) -> Vec<String> {
        if value.is_empty() || py_strip(value).is_empty() {
            return EX_COMMANDS.iter().map(|s| s.to_string()).collect();
        }
        let parts = py_split1(value);
        let cmd = py_lower(parts[0]);
        if parts.len() == 1 && !value.ends_with(' ') {
            let lower = py_lower(value);
            return capped(
                EX_COMMANDS.iter().filter(|c| c.starts_with(&lower)).map(|s| s.to_string()).collect(),
                MAX_RESULTS,
            );
        }
        let args = parts.get(1).copied().unwrap_or("");

        match cmd.as_str() {
            "type" => {
                let cols = self.column_names();
                self.col_then_word("type", args, &cols, &["numeric", "date", "string", "auto"], true)
            }
            "sort" => {
                let cols = self.column_names();
                self.col_then_word("sort", args, &cols, &["asc", "desc"], true)
            }
            "bucket" => {
                let mut cols: Vec<String> =
                    self.column_names().into_iter().filter(|c| !c.contains('(') && c != "count").collect();
                if !cols.iter().any(|c| c == "_arrival") {
                    cols.push("_arrival".into());
                }
                self.col_then_word("bucket", args, &cols, &["1s", "10s", "1m", "5m", "15m", "1h", "1d"], false)
            }
            "filter" | "f" | "exclude" | "e" => {
                let (col_name, rest) = split_col(args);
                let Some(pattern) = rest else {
                    let cols = self.column_names();
                    let partial = py_lower(col_name);
                    return capped(
                        cols.iter()
                            .filter(|c| partial.is_empty() || py_lower(c).starts_with(&partial))
                            .map(|c| format!("{cmd} {}", quote_col(c)))
                            .collect(),
                        MAX_RESULTS,
                    );
                };
                let mut values = self.column_values(col_name);
                if !pattern.is_empty() {
                    let lower = py_lower(pattern);
                    values.retain(|v| py_lower(v).starts_with(&lower));
                }
                values
                    .iter()
                    .take(MAX_RESULTS)
                    .map(|v| format!("{cmd} {} {v}", quote_col(col_name)))
                    .collect()
            }
            "agg" | "aggregate" => {
                let last = py_lstrip(args.rsplit(',').next().unwrap_or(""));
                let head = &value[..value.len() - last.len()];
                if last.ends_with(')') {
                    return vec![];
                }
                match last.split_once('(') {
                    None => {
                        let ll = py_lower(last);
                        ["sum", "avg", "min", "max", "distinct"]
                            .iter()
                            .filter(|f| f.starts_with(&ll))
                            .map(|f| format!("{head}{f}("))
                            .collect()
                    }
                    Some((function, partial)) => {
                        let lower = py_lower(partial);
                        capped(
                            self.column_names()
                                .iter()
                                .filter(|c| py_lower(c).starts_with(&lower) && !c.contains('(') && *c != "count")
                                .map(|c| format!("{head}{function}({c})"))
                                .collect(),
                            MAX_RESULTS,
                        )
                    }
                }
            }
            "where" => self.expr_suggestions(value, args, false),
            "let" | "add-column" | "addcol" => match args.split_once('=') {
                // the name of the new column is the user's to make up
                None => vec![],
                Some((_, expr)) => self.expr_suggestions(value, expr, true),
            },
            "cols" | "columns" => {
                let cols = self.column_names();
                if args.is_empty() {
                    return std::iter::once("all".to_string())
                        .chain(cols)
                        .take(MAX_RESULTS)
                        .map(|c| format!("{cmd} {c}"))
                        .collect();
                }
                let raw = PipeSeparatedProvider::new(cols).suggestions(args);
                raw.into_iter().take(MAX_RESULTS).map(|r| format!("{cmd} {r}")).collect()
            }
            "set" => {
                let sp = py_split1(args);
                let subcmd = sp.first().map(|s| py_lower(s)).unwrap_or_default();
                let subarg = sp.get(1).copied().unwrap_or("");
                if subcmd.is_empty() || (sp.len() == 1 && !args.ends_with(' ')) {
                    return ["theme", "keymap", "max-lines", "max-memory", "at-limit"]
                        .iter()
                        .filter(|o| o.starts_with(&subcmd))
                        .map(|o| format!("set {o}"))
                        .collect();
                }
                let mut names = match subcmd.as_str() {
                    "theme" => self.source.theme_names(),
                    "keymap" => self.source.keymap_names(),
                    "max-lines" => vec!["100000".into(), "1000000".into(), "off".into()],
                    "max-memory" => vec!["500mb".into(), "1gb".into(), "2gb".into(), "off".into()],
                    "at-limit" => vec!["drop".into(), "pause".into(), "disconnect".into()],
                    _ => return vec![],
                };
                names.sort();
                let lower = py_lower(subarg);
                capped(
                    names
                        .iter()
                        .filter(|n| py_lower(n).starts_with(&lower))
                        .map(|n| format!("set {subcmd} {n}"))
                        .collect(),
                    MAX_RESULTS,
                )
            }
            // the whole line is what a suggestion puts in the prompt, so
            // each one starts with the command
            "w" | "write" | "o" | "open" | "recipe" => {
                let mut out: Vec<String> = vec![];
                if matches!(cmd.as_str(), "w" | "write") && (args.is_empty() || args == "-") {
                    out.push(format!("{cmd} -"));
                }
                out.extend(self.files.suggestions(args).into_iter().map(|p| format!("{cmd} {p}")));
                out
            }
            "delim" | "delimiter" => {
                DELIMITERS.iter().filter(|(d, _)| d.starts_with(args)).map(|(d, _)| format!("{cmd} {d}")).collect()
            }
            "limit" => {
                let sized = |w: &str| {
                    use crate::limit::Asked;
                    matches!(crate::limit::parse_limit(w), Ok(Asked::Lines(_) | Asked::Memory(_)))
                };
                let words: Vec<&str> = args.split_whitespace().collect();
                let typing = !args.is_empty() && !args.ends_with(' ');
                match (words.as_slice(), typing) {
                    ([], _) => ["100k", "1m", "500mb", "1gb", "off"]
                        .iter()
                        .chain(AT_LIMIT.iter().map(|(m, _)| m))
                        .map(|w| format!("limit {w}"))
                        .collect(),
                    ([w], true) => {
                        let l = py_lower(w);
                        let mut out: Vec<String> = ["100k", "1m", "500mb", "1gb", "off"]
                            .iter()
                            .chain(AT_LIMIT.iter().map(|(m, _)| m))
                            .filter(|o| o.starts_with(&l))
                            .map(|o| format!("limit {o}"))
                            .collect();
                        // a bare number: the units it may take
                        if !l.is_empty() && l.bytes().all(|b| b.is_ascii_digit()) {
                            out.extend(["k", "m", "mb", "gb"].iter().map(|u| format!("limit {l}{u}")));
                        }
                        if sized(&l) {
                            out.extend(AT_LIMIT.iter().map(|(m, _)| format!("limit {l} {m}")));
                        }
                        let mut seen = HashSet::new();
                        out.retain(|o| seen.insert(o.clone()));
                        capped(out, MAX_RESULTS)
                    }
                    ([w], false) | ([w, _], true) if sized(w) => {
                        let p = words.get(1).map(|s| py_lower(s)).unwrap_or_default();
                        AT_LIMIT.iter().filter(|(m, _)| m.starts_with(&p)).map(|(m, _)| format!("limit {w} {m}")).collect()
                    }
                    _ => vec![],
                }
            }
            "prof" | "profile" => {
                let l = py_lower(args);
                PROF_VIEWS.iter().filter(|(v, _)| v.starts_with(&l)).map(|(v, _)| format!("{cmd} {v}")).collect()
            }
            "delmark" | "delmarks" => {
                let mut marks: Vec<char> = self.source.marks().into_iter().map(|(c, _)| c).collect();
                marks.sort();
                let typed = py_strip(args);
                marks.iter().filter(|c| !typed.contains(**c)).map(|c| format!("{cmd} {typed}{c}")).collect()
            }
            _ => vec![],
        }
    }
}

// ---------------------------------------------------------------------------
// ShellCommandSuggestionProvider
// ---------------------------------------------------------------------------

/// `!` prompt: first word completes executables on `$PATH` (scanned on a
/// background thread; history is used until the scan finishes); after a
/// space, or for empty input, the history provider.
pub struct ShellCommandProvider {
    history: HistoryProvider,
    executables: Arc<OnceLock<Vec<String>>>,
}

/// Executable names on `PATH` (`os.get_exec_path()`), first-seen deduped,
/// sorted. Unset `PATH` falls back to Python's `os.defpath`.
pub fn scan_path_executables() -> Vec<String> {
    use std::os::unix::fs::PermissionsExt;
    let path = std::env::var("PATH").unwrap_or_else(|_| "/bin:/usr/bin".into());
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for dir in path.split(':') {
        if dir.is_empty() {
            continue;
        }
        let Ok(rd) = std::fs::read_dir(dir) else { continue };
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if seen.contains(&name) {
                continue;
            }
            if let Ok(m) = std::fs::metadata(e.path()) {
                if m.is_file() && m.permissions().mode() & 0o111 != 0 {
                    seen.insert(name.clone());
                    out.push(name);
                }
            }
        }
    }
    out.sort();
    out
}

impl ShellCommandProvider {
    /// Starts the PATH scan on a background thread.
    pub fn new(history: Vec<String>) -> Self {
        let executables = Arc::new(OnceLock::new());
        let e2 = executables.clone();
        std::thread::spawn(move || {
            let _ = e2.set(scan_path_executables());
        });
        ShellCommandProvider { history: HistoryProvider::new(history), executables }
    }

    /// With a known executable list (no scan) — for tests.
    pub fn with_executables(history: Vec<String>, exes: Vec<String>) -> Self {
        let executables = Arc::new(OnceLock::new());
        let _ = executables.set(exes);
        ShellCommandProvider { history: HistoryProvider::new(history), executables }
    }
}

impl Provider for ShellCommandProvider {
    fn suggestions(&self, value: &str) -> Vec<String> {
        if value.is_empty() || value.contains(' ') {
            return self.history.suggestions(value);
        }
        let Some(exes) = self.executables.get() else {
            return self.history.suggestions(value);
        };
        let lower = py_lower(value);
        exes.iter().filter(|e| py_lower(e).starts_with(&lower)).take(MAX_RESULTS).cloned().collect()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    #[test]
    fn history_examples() {
        assert_eq!(HistoryProvider::new(s(&["foo", "bar"])).suggestions(""), s(&["bar", "foo"]));
        assert_eq!(
            HistoryProvider::new(s(&["apple", "banana", "apricot"])).suggestions("ap"),
            s(&["apple", "apricot"])
        );
        assert_eq!(
            HistoryProvider::new(s(&["search foo", "foo search", "foobar"])).suggestions("foo"),
            s(&["foo search", "foobar", "search foo"])
        );
    }

    #[test]
    fn static_examples() {
        let p = StaticProvider::new(s(&["csv", "tsv", "raw"]), &s(&["tsv", "raw"]));
        assert_eq!(p.suggestions(""), s(&["csv", "tsv", "raw"]));
        let p = StaticProvider::new(vec![], &s(&["a", "b", "a", "c"]));
        assert_eq!(p.history, s(&["c", "a", "b"]));
        let p = StaticProvider::new(s(&["csv", "tsv", "raw"]), &[]);
        assert_eq!(p.suggestions("sv"), s(&["csv", "tsv"]));
    }

    #[test]
    fn py_split_helpers() {
        assert_eq!(py_split1("  a  b c  "), vec!["a", "b c  "]);
        assert_eq!(py_split1("a   "), vec!["a"]);
        assert_eq!(py_split1("   "), Vec::<&str>::new());
        assert_eq!(py_rsplit1(" a b  c "), vec![" a b", "c"]);
        assert_eq!(py_rsplit1("c"), vec!["c"]);
        assert_eq!(trailing_ident("x > 5 && re"), "re");
        assert_eq!(trailing_ident("1abc"), "abc");
        assert_eq!(trailing_ident("a-b"), "b");
        assert_eq!(trailing_ident("a "), "");
    }

    #[test]
    fn pathlib_normalisation() {
        assert_eq!(pathlib_str("./foo"), "foo");
        assert_eq!(pathlib_str("a//b/"), "a/b");
        assert_eq!(pathlib_str("///x"), "/x");
        assert_eq!(pathlib_str("//x"), "//x");
        assert_eq!(pathlib_parent_name("foo"), (".".into(), "foo".into()));
        assert_eq!(pathlib_parent_name("/foo"), ("/".into(), "foo".into()));
        assert_eq!(pathlib_parent_name("a/b"), ("a".into(), "b".into()));
    }

    // ---- the arguments of ex commands -------------------------------------

    /// Columns `name`, `status` and `took ms`, three rows, two marks.
    fn ex() -> ExModeProvider {
        let rows: Vec<Vec<String>> = vec![s(&["alice", "200", "12"]), s(&["bob", "500", "7"]), s(&["al", "200", "3"])];
        let ctx = ExContext {
            columns: ["name", "status", "took ms"]
                .iter()
                .map(|n| ColumnInfo { name: n.to_string(), hidden: false })
                .collect(),
            column_values: Some(Box::new(move |i| rows.iter().map(|r| r[i].clone()).collect())),
            theme_names: s(&["monokai", "nord"]),
            keymap_names: s(&["vim", "less"]),
            marks: vec![('b', 41), ('a', 0)],
        };
        ExModeProvider::new(Box::new(ctx))
    }

    /// A folder of its own with `out.csv` and `logs/` in it.
    fn folder(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("nless-suggest-{}-{tag}", std::process::id()));
        std::fs::create_dir_all(dir.join("logs")).unwrap();
        std::fs::write(dir.join("out.csv"), "a\n").unwrap();
        dir
    }

    #[test]
    fn a_suggestion_is_the_whole_line_so_taking_one_keeps_the_command() {
        let dir = folder("whole");
        let mut p = ex();
        p.files.base_dir = Some(dir.clone());
        for typed in [
            "w ", "w o", "write ", "o ", "open o", "recipe ", "delim ", "delim sp", "delimiter ", "limit ", "limit 5",
            "limit 500mb ", "prof ", "delmark ", "sort ", "sort name ", "filter status ", "e status ", "where ",
            "where status ", "where status == ", "let x = ", "cols ", "type name ", "bucket ", "agg ", "agg sum(",
            "set ", "set at-limit ",
        ] {
            let command = typed.split_whitespace().next().unwrap();
            let got = p.suggestions(typed);
            assert!(!got.is_empty(), "nothing for {typed:?}");
            for item in &got {
                assert!(item.starts_with(&format!("{command} ")), "{typed:?} suggests {item:?}, which drops the command");
            }
        }
        assert_eq!(p.suggestions("w o"), s(&["w out.csv"]));
        assert_eq!(p.suggestions("open l"), s(&["open logs/"]));
        assert_eq!(p.suggestions("recipe o"), s(&["recipe out.csv"]));
        // stdout is the first place :w offers
        assert_eq!(p.suggestions("w ")[0], "w -");
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn the_arguments_of_limit_prof_delim_and_delmark_are_suggested() {
        let p = ex();
        assert_eq!(
            p.suggestions("limit "),
            s(&[
                "limit 100k", "limit 1m", "limit 500mb", "limit 1gb", "limit off", "limit drop", "limit pause",
                "limit disconnect"
            ])
        );
        // a bare number is offered its units, and what to do at the limit
        assert_eq!(
            p.suggestions("limit 5"),
            s(&[
                "limit 500mb", "limit 5k", "limit 5m", "limit 5mb", "limit 5gb", "limit 5 drop", "limit 5 pause",
                "limit 5 disconnect"
            ])
        );
        assert_eq!(p.suggestions("limit pa"), s(&["limit pause"]));
        assert_eq!(
            p.suggestions("limit 500mb "),
            s(&["limit 500mb drop", "limit 500mb pause", "limit 500mb disconnect"])
        );
        assert_eq!(p.suggestions("limit 500mb p"), s(&["limit 500mb pause"]));
        // nothing follows a limit that is no size, nor a third word
        assert_eq!(p.suggestions("limit pause "), s(&[]));
        assert_eq!(p.suggestions("limit off "), s(&[]));
        assert_eq!(p.suggestions("limit 1m pause "), s(&[]));

        assert_eq!(p.suggestions("prof "), s(&["prof bars", "prof table"]));
        assert_eq!(p.suggestions("prof t"), s(&["prof table"]));
        assert_eq!(p.suggestions("delim sp"), s(&["delim space", "delim space+"]));
        assert_eq!(p.suggestions("delim ").len(), DELIMITERS.len());
        // the marks there are, in order; one already named is not offered again
        assert_eq!(p.suggestions("delmark "), s(&["delmark a", "delmark b"]));
        assert_eq!(p.suggestions("delmark a"), s(&["delmark ab"]));
        // a new mark's letter is the user's to choose
        assert_eq!(p.suggestions("mark "), s(&[]));
    }

    #[test]
    fn a_column_in_quotes_is_followed_by_its_second_argument() {
        let p = ex();
        assert_eq!(p.suggestions("sort \"to"), s(&["sort \"took ms\""]));
        assert_eq!(p.suggestions("sort \"took ms\" "), s(&["sort \"took ms\" asc", "sort \"took ms\" desc"]));
        assert_eq!(p.suggestions("sort \"took ms\" d"), s(&["sort \"took ms\" desc"]));
        assert_eq!(p.suggestions("type \"took ms\" n"), s(&["type \"took ms\" numeric"]));
        assert_eq!(
            p.suggestions("filter \"took ms\" "),
            s(&["filter \"took ms\" 12", "filter \"took ms\" 3", "filter \"took ms\" 7"])
        );
        assert_eq!(p.suggestions("e \"took ms\" 1"), s(&["e \"took ms\" 12"]));
        // and without quotes, as before
        assert_eq!(p.suggestions("sort name "), s(&["sort name asc", "sort name desc"]));
        assert_eq!(p.suggestions("filter status 5"), s(&["filter status 500"]));
    }

    #[test]
    fn a_condition_is_completed_a_piece_at_a_time() {
        let p = ex();
        // a column, or a function
        assert_eq!(p.suggestions("where ")[..3], s(&["where name", "where status", "where `took ms`"]));
        assert_eq!(p.suggestions("where sta"), s(&["where status", "where startswith("]));
        assert_eq!(p.suggestions("where con"), s(&["where contains("]));
        assert_eq!(p.suggestions("where `to"), s(&["where `took ms`"]));
        // then a comparison
        assert_eq!(
            p.suggestions("where status "),
            s(&[
                "where status == ", "where status != ", "where status > ", "where status >= ", "where status < ",
                "where status <= ", "where status =~ ", "where status !~ "
            ])
        );
        assert_eq!(p.suggestions("where status =")[..2], s(&["where status == ", "where status =~ "]));
        assert_eq!(p.suggestions("where status !"), s(&["where status != ", "where status !~ "]));
        assert_eq!(p.suggestions("where status >")[..2], s(&["where status >= ", "where status > 200"]));
        // then that column's values: numbers bare, text in quotes
        assert_eq!(
            p.suggestions("where status == ")[..3],
            s(&["where status == 200", "where status == 500", "where status == name"])
        );
        assert_eq!(p.suggestions("where status == 2"), s(&["where status == 200"]));
        assert_eq!(
            p.suggestions("where name == ")[..3],
            s(&["where name == 'al'", "where name == 'alice'", "where name == 'bob'"])
        );
        assert_eq!(p.suggestions("where name == 'a"), s(&["where name == 'al'", "where name == 'alice'"]));
        assert_eq!(p.suggestions("where name == \"b"), s(&["where name == \"bob\""]));
        assert_eq!(p.suggestions("where name == al"), s(&["where name == 'al'", "where name == 'alice'"]));
        assert_eq!(p.suggestions("where `took ms` > ")[..3], s(&["where `took ms` > 12", "where `took ms` > 3", "where `took ms` > 7"]));
        // a regular expression is the user's to write
        assert_eq!(p.suggestions("where name =~ "), s(&[]));
        // then a way to go on
        assert_eq!(p.suggestions("where status == 200 "), s(&["where status == 200 && ", "where status == 200 || "]));
        assert_eq!(p.suggestions("where status == 200 a"), s(&["where status == 200 and "]));
        assert_eq!(p.suggestions("where status == 200 && n"), s(&["where status == 200 && name"]));
        assert_eq!(p.suggestions("where status == 200 && name ")[0], "where status == 200 && name == ");
        // a call is a condition as it stands, or one side of a comparison
        let after_call = p.suggestions("where contains(name, 'a') ");
        assert_eq!(after_call.len(), 10);
        assert_eq!(after_call[8..], s(&["where contains(name, 'a') && ", "where contains(name, 'a') || "]));
        assert_eq!(p.suggestions("where len(n"), s(&["where len(name"]));

        // :let names its column first, and its sums come before comparisons
        assert_eq!(p.suggestions("let x"), s(&[]));
        assert_eq!(p.suggestions("let x = ")[..2], s(&["let x = name", "let x = status"]));
        assert_eq!(p.suggestions("let x = status ")[..5], s(&[
            "let x = status + ", "let x = status - ", "let x = status * ", "let x = status / ", "let x = status == "
        ]));
        assert_eq!(p.suggestions("let x = ro"), s(&["let x = round("]));
    }

    #[test]
    fn an_argument_says_what_it_does() {
        let p = ex();
        let d = |item: &str| p.description(item);
        assert_eq!(d("limit 100k").as_deref(), Some("keep the newest 100,000 lines of each input"));
        assert_eq!(d("limit 500mb").as_deref(), Some("keep nless to about 500 MB of memory"));
        assert_eq!(d("limit off").as_deref(), Some("no limit: every line is kept"));
        assert_eq!(d("limit 500mb pause").as_deref(), Some("at the limit, stop reading: nothing is dropped"));
        assert_eq!(d("limit drop").as_deref(), Some("at the limit, drop the oldest lines"));
        assert_eq!(d("set at-limit disconnect"), d("limit 1m disconnect"));
        assert_eq!(d("set max-lines 100000").as_deref(), Some("keep the newest 100,000 lines of each input"));
        assert_eq!(d("prof table").as_deref(), Some("the readings as rows, one a second"));
        assert_eq!(d("sort name desc").as_deref(), Some("largest first"));
        assert_eq!(d("sort \"took ms\" asc").as_deref(), Some("smallest first"));
        assert_eq!(d("type name numeric").as_deref(), Some("sort and compare its values as numbers"));
        assert_eq!(d("delim space+").as_deref(), Some("two or more spaces, so a value may hold single spaces"));
        assert_eq!(d("w -").as_deref(), Some("write the rows to stdout and exit"));
        // a mark says where it is, counted as the status bar counts rows
        assert_eq!(d("delmark b").as_deref(), Some("row 42"));
        assert_eq!(d("delmark ba").as_deref(), Some("row 1"));
        assert_eq!(d("where status == ").as_deref(), Some("is equal to"));
        assert_eq!(d("where status =~ ").as_deref(), Some("matches the regular expression"));
        assert_eq!(d("where status == 200 && ").as_deref(), Some("and: both must hold"));
        assert_eq!(d("let x = status / ").as_deref(), Some("divided by"));
        assert_eq!(d("where contains(").as_deref(), Some("contains(text, part): text has part in it"));
        // every suggested delimiter, type and limit says something
        for typed in ["delim ", "limit ", "limit 1m ", "type name ", "prof ", "where status ", "set at-limit "] {
            for item in p.suggestions(typed) {
                assert!(d(&item).is_some(), "{item:?} says nothing");
            }
        }
        // a column or a value needs no words, and a command says what it did before
        assert_eq!(d("sort name"), None);
        assert_eq!(d("sort asc"), None);
        assert_eq!(d("where status == 200"), None);
        assert_eq!(d("sort").as_deref(), Some("sort by column"));
    }

    #[test]
    fn a_hint_shows_how_the_command_is_written_and_marks_the_argument_being_typed() {
        let p = ex();
        // (usage, the marked piece, the note)
        let h = |typed: &str| {
            p.hint(typed).map(|h| {
                let piece = h.mark.clone().map(|m| h.usage[m].to_string()).unwrap_or_default();
                (h.usage, piece, h.note)
            })
        };
        let hint = |typed: &str| h(typed).unwrap_or_else(|| panic!("no hint for {typed:?}"));
        // none while the command itself is being typed, nor for a word that is no command
        assert_eq!(h(""), None);
        assert_eq!(h("so"), None);
        assert_eq!(h("sort"), None);
        assert_eq!(h("xyz "), None);

        assert_eq!(
            hint("sort "),
            ("sort <column> [asc|desc]".into(), "<column>".into(), "the column to sort by".into())
        );
        assert_eq!(hint("sort na").1, "<column>");
        assert_eq!(hint("sort name ").1, "[asc|desc]");
        assert_eq!(hint("sort \"took").1, "<column>");
        assert_eq!(hint("sort \"took ms\" d").1, "[asc|desc]");
        // the hint is written with the name that was typed
        assert_eq!(hint("f status 2").0, "f <column> <pattern>");
        assert_eq!(hint("f status 2").1, "<pattern>");
        assert!(hint("filter status ").2.contains("stay"));
        assert!(hint("exclude status ").2.contains("go"));
        assert_eq!(hint("limit ").1, "<N|size|off>");
        assert_eq!(hint("limit 1m ").1, "[drop|pause|disconnect]");
        assert_eq!(hint("limit pa").1, "[drop|pause|disconnect]");
        assert_eq!(hint("limit o").1, "<N|size|off>");
        assert_eq!(hint("set ").0, "set <theme|keymap|max-lines|max-memory|at-limit> <value>");
        assert_eq!(hint("set max-memory ").0, "set max-memory <size|off>");
        assert_eq!(hint("set max-memory ").1, "<size|off>");
        assert_eq!(h("set nonsense 1"), None);
        assert_eq!(hint("bucket time ").1, "<size>");
        assert_eq!(hint("prof ").1, "[bars|table]");
        assert_eq!(hint("w ").1, "<file|->");
        assert_eq!(hint("delmark ").1, "<letters>");
        assert_eq!(hint("mark ").2, "a letter to name the cursor's row (in use: a b)");
        assert_eq!(hint("pause "), ("pause".into(), String::new(), "takes no arguments".into()));

        // a substitution, by its slashes
        assert_eq!(hint("s/").0, "s/<pattern>/<replacement>/[gi]");
        assert_eq!(hint("s/err").1, "<pattern>");
        assert_eq!(hint("s/err/").1, "<replacement>");
        assert_eq!(hint("s/a\\/b/").1, "<replacement>");
        assert_eq!(hint("s/err/warn/").1, "[gi]");
        assert_eq!(hint("s/err/warn/g").1, "[gi]");
        assert_eq!(h("set"), None);

        // a condition says what is due next
        assert!(hint("where ").2.starts_with("a column"));
        assert_eq!(hint("where ").1, "<condition>");
        assert!(hint("where status ").2.starts_with("a comparison"));
        assert!(hint("where status == ").2.starts_with("a value"));
        assert!(hint("where status == 2").2.starts_with("a value"));
        assert!(hint("where name =~ ").2.starts_with("a regular expression"));
        assert!(hint("where status == 200 && ").2.starts_with("a column"));
        assert_eq!(hint("let ").1, "<name>");
        assert_eq!(hint("let secs").1, "<name>");
        assert_eq!(hint("let secs = ").1, "<expression>");
        assert!(hint("let secs = status ").2.starts_with("+ - * /"));
    }

    #[test]
    fn the_pieces_of_a_condition_are_told_apart() {
        use ETok::*;
        let col = |n: &str| Col(n.to_string());
        let cmp = |o: &str| Cmp(o.to_string());
        assert_eq!(scan_expr(""), (vec![], Partial::None, 0));
        assert_eq!(scan_expr("status == 200 "), (vec![col("status"), cmp("=="), Operand], Partial::None, 14));
        assert_eq!(scan_expr("status == 2"), (vec![col("status"), cmp("==")], Partial::Num("2"), 10));
        assert_eq!(scan_expr("`took ms`>=1 and na"), (vec![col("took ms"), cmp(">="), Operand, Logic], Partial::Word("na"), 17));
        assert_eq!(scan_expr("name == 'a b"), (vec![col("name"), cmp("==")], Partial::Str('\'', "a b"), 8));
        assert_eq!(scan_expr("not (a + `b"), (vec![Not, Open, col("a"), Arith], Partial::Tick("b"), 9));
        assert_eq!(scan_expr("len(name) "), (vec![col("len"), Open, col("name"), Close], Partial::None, 10));
        // text that is no ASCII does not break the scan
        assert_eq!(scan_expr("name == 'é' ü "), (vec![col("name"), cmp("=="), Operand], Partial::None, 16));
        assert!(is_number("200") && is_number("-1.5") && !is_number("1.2.3") && !is_number("-") && !is_number("a1"));
        assert_eq!(value_item("it's", false).as_deref(), Some("\"it's\""));
        assert_eq!(value_item("a'b\"c", true), None);
        // a number that is not written plainly is matched as it is written,
        // where the test is for equality; an order needs it as a number
        for (v, plain) in [("200", true), ("-1.5", true), ("0", true), ("0.5", true), ("01234", false), ("5.", false), ("1.50", false), ("-007", false), (".5", false)] {
            assert_eq!(is_plain_number(v), plain, "{v}");
            assert_eq!(value_item(v, false).as_deref(), Some(v));
            assert_eq!(value_item(v, true), Some(if plain { v.to_string() } else { format!("'{v}'") }));
        }
    }

    // ---- differential test against the Python providers -------------------

    /// Produce the JSON with `scripts/gen_suggest_cases.py` (run under the
    /// Python repo's poetry env), then
    /// `NLESS_SUGGEST_DIFF=/path/cases.json cargo test --release suggest_diff -- --ignored`.
    /// The `exmode` cases no longer all agree, on purpose: the arguments of
    /// `w`, `o` and `delim` carry their command here, and `limit`, `prof`,
    /// `recipe`, `delmark`, `where` and `let` are suggested where Python
    /// suggests nothing.
    #[test]
    #[ignore]
    fn suggest_diff() {
        use serde_json::Value;
        let path = std::env::var("NLESS_SUGGEST_DIFF").expect("set NLESS_SUGGEST_DIFF");
        let doc: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let strs = |v: &Value| -> Vec<String> {
            v.as_array().unwrap().iter().map(|x| x.as_str().unwrap().to_string()).collect()
        };
        let mut total = 0;
        let mut failures = Vec::new();
        for case in doc["providers"].as_array().unwrap() {
            let kind = case["kind"].as_str().unwrap();
            let cfg = &case["config"];
            let provider: Box<dyn Provider> = match kind {
                "history" => Box::new(HistoryProvider::new(strs(&cfg["history"]))),
                "static" => Box::new(StaticProvider::new(strs(&cfg["options"]), &strs(&cfg["history"]))),
                "coldelim" => Box::new(ColumnDelimiterProvider::new(
                    cfg["cell"].as_str().unwrap(),
                    &strs(&cfg["history"]),
                )),
                "timewindow" => Box::new(
                    TimeWindowProvider::new(strs(&cfg["options"]), strs(&cfg["dt_cols"]))
                        .with_timezones(strs(&doc["timezones"])),
                ),
                "pipe" => Box::new(PipeSeparatedProvider::new(strs(&cfg["options"]))),
                "colvalue" => Box::new(ColumnValueProvider::new(strs(&cfg["values"]))),
                "filepath" => Box::new(FilePathProvider { base_dir: Some(cfg["base"].as_str().unwrap().into()) }),
                "shell" => {
                    Box::new(ShellCommandProvider::with_executables(strs(&cfg["history"]), strs(&cfg["executables"])))
                }
                "exmode" => {
                    let columns: Vec<ColumnInfo> = cfg["columns"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|c| ColumnInfo {
                            name: c["name"].as_str().unwrap().into(),
                            hidden: c["hidden"].as_bool().unwrap(),
                        })
                        .collect();
                    let rows: Vec<Vec<String>> = cfg["rows"].as_array().unwrap().iter().map(&strs).collect();
                    let ctx = ExContext {
                        columns,
                        column_values: Some(Box::new(move |i| {
                            rows.iter().filter(|r| i < r.len()).map(|r| r[i].clone()).collect()
                        })),
                        theme_names: strs(&cfg["themes"]),
                        keymap_names: strs(&cfg["keymaps"]),
                        marks: vec![],
                    };
                    let mut p = ExModeProvider::new(Box::new(ctx));
                    p.files.base_dir = Some(cfg["base"].as_str().unwrap().into());
                    Box::new(p)
                }
                other => panic!("unknown provider {other}"),
            };
            for io in case["cases"].as_array().unwrap() {
                total += 1;
                let input = io["input"].as_str().unwrap();
                let want = strs(&io["output"]);
                let got = provider.suggestions(input);
                if got != want {
                    failures.push(format!("{kind} {:?} input={input:?}\n  want {want:?}\n  got  {got:?}", cfg));
                }
                for (item, d) in io["descriptions"].as_object().unwrap() {
                    total += 1;
                    let want = d.as_str().map(String::from);
                    let got = provider.description(item);
                    if got != want {
                        failures.push(format!("{kind} description {item:?}: want {want:?} got {got:?}"));
                    }
                }
            }
        }
        eprintln!("suggest_diff: {} checks, {} failures", total, failures.len());
        for f in failures.iter().take(40) {
            eprintln!("{f}");
        }
        assert!(failures.is_empty(), "{} of {total} checks differ", failures.len());
    }
}
