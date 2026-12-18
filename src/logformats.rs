//! Library of common log format patterns and auto-detection logic
//! (port of `nless/logformats.py`; spec: config-cli.md §10 and Appendix A,
//! data-pipeline.md §6).
//!
//! Patterns are Python `re` source strings.  They are compiled with
//! `fancy-regex` (inferred patterns with a `" - "` separator use a negative
//! look-ahead) after `delimiter::py_regex` and a small escape translation.
//! "Matching" always means Python's `pattern.match(line)`: anchored at the
//! start, not at the end.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use indexmap::IndexMap;
use regex::Regex;
use serde_json::Value;

use crate::pyfmt::py_strip;

/// A named log format.  `pattern` is the Python regex source (what gets
/// saved, shown and handed to `Delimiter::regex`); `regex` is it compiled.
#[derive(Clone, Debug)]
pub struct LogFormat {
    pub name: String,
    pub pattern: String,
    pub regex: fancy_regex::Regex,
    /// Python's priority is an int for built-ins but is taken unchecked from
    /// JSON for custom formats, so a float is possible.
    pub priority: f64,
    anchored: fancy_regex::Regex,
}

impl LogFormat {
    /// Compile a Python-syntax pattern; None if it does not compile.
    pub fn new(name: &str, pattern: &str, priority: f64) -> Option<LogFormat> {
        let src = to_rust_regex(pattern);
        let regex = fancy_regex::Regex::new(&src).ok()?;
        let anchored = fancy_regex::Regex::new(&format!(r"\A(?:{src})")).ok()?;
        Some(LogFormat { name: name.to_string(), pattern: pattern.to_string(), regex, priority, anchored })
    }

    /// `pattern.match(line)` — anchored at the start only.
    pub fn is_match(&self, line: &str) -> bool {
        matches!(self.anchored.is_match(line), Ok(true))
    }

    /// Named groups in group order (`pattern.groupindex` keys) — the columns.
    pub fn column_names(&self) -> Vec<String> {
        self.regex.capture_names().flatten().map(str::to_string).collect()
    }

    /// `len(pattern.groupindex)`.
    pub fn group_count(&self) -> usize {
        self.regex.capture_names().flatten().count()
    }
}

/// Python spellings Rust's parsers reject: `re.escape` writes `\ ` and a
/// backslash before a raw tab/newline/etc.; `\Z` is Rust's `\z`.
fn to_rust_regex(p: &str) -> String {
    let p = crate::delimiter::py_regex(p);
    let mut out = String::with_capacity(p.len());
    let mut it = p.chars();
    while let Some(c) = it.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match it.next() {
            Some(' ') => out.push_str(r"\x20"),
            Some('\t') => out.push_str(r"\t"),
            Some('\n') => out.push_str(r"\n"),
            Some('\r') => out.push_str(r"\r"),
            Some('\x0b') => out.push_str(r"\x0B"),
            Some('\x0c') => out.push_str(r"\x0C"),
            Some('Z') => out.push_str(r"\z"),
            Some(n) => {
                out.push('\\');
                out.push(n);
            }
            None => out.push('\\'),
        }
    }
    out
}

fn builtin(name: &str, pattern: &str, priority: i32) -> LogFormat {
    LogFormat::new(name, pattern, priority as f64).expect("built-in log format compiles")
}

/// `LOG_FORMATS`, verbatim and in order.
pub static LOG_FORMATS: LazyLock<Vec<LogFormat>> = LazyLock::new(|| {
    vec![
        builtin(
            "Apache/nginx Combined",
            concat!(
                r"(?P<ip>\S+) \S+ (?P<user>\S+) \[(?P<timestamp>[^\]]+)\] ",
                r#""(?P<method>\S+) (?P<path>\S+) (?P<protocol>\S+)" "#,
                r"(?P<status>\d{3}) (?P<size>\S+) ",
                r#""(?P<referer>[^"]*)" "(?P<useragent>[^"]*)""#,
            ),
            10,
        ),
        builtin(
            "Apache/nginx Common",
            concat!(
                r"(?P<ip>\S+) \S+ (?P<user>\S+) \[(?P<timestamp>[^\]]+)\] ",
                r#""(?P<method>\S+) (?P<path>\S+) (?P<protocol>\S+)" "#,
                r"(?P<status>\d{3}) (?P<size>\S+)",
            ),
            5,
        ),
        builtin(
            "Syslog (RFC 5424)",
            concat!(
                r"<(?P<priority>\d+)>(?P<version>\d+) ",
                r"(?P<timestamp>\S+) (?P<host>\S+) (?P<app>\S+) ",
                r"(?P<procid>\S+) (?P<msgid>\S+) \S+ ",
                r"(?P<message>.*)",
            ),
            10,
        ),
        builtin(
            "NGINX Error",
            concat!(
                r"(?P<timestamp>\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) ",
                r"\[(?P<level>\w+)\] ",
                r"(?P<pid>\d+)#(?P<tid>\d+): ",
                r"(?P<message>.*)",
            ),
            5,
        ),
        builtin(
            "AWS CloudWatch/Lambda",
            concat!(
                r"(?P<timestamp>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z)\t",
                r"(?P<request_id>[0-9a-f-]+)\t",
                r"(?P<level>\S+)\t",
                r"(?P<message>.*)",
            ),
            5,
        ),
        builtin(
            "Syslog (RFC 3164)",
            concat!(
                r"(?P<timestamp>[A-Z][a-z]{2} [ \d]\d \d{2}:\d{2}:\d{2}) ",
                r"(?P<host>\S+) ",
                r"(?P<process>[^\[:]+)(?:\[(?P<pid>\d+)\])?: ",
                r"(?P<message>.*)",
            ),
            3,
        ),
        builtin(
            "ISO 8601 + Level + Logger",
            concat!(
                r"(?P<timestamp>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}[,\.]\d+) ",
                r"(?P<level>[A-Z]+) +(?P<logger>\S+) ",
                r"(?P<message>.*)",
            ),
            2,
        ),
        builtin(
            "ISO 8601 + Level",
            concat!(
                r"(?P<timestamp>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}\S*) ",
                r"(?P<level>[A-Z]+) ",
                r"(?P<message>.*)",
            ),
            1,
        ),
        builtin(
            "Bracket Timestamp + Level",
            concat!(
                r"\[(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}[^\]]*)\] ",
                r"\[(?P<level>\w+)\] ",
                r"(?P<message>.*)",
            ),
            1,
        ),
        builtin(
            "Spring Boot / Logback",
            concat!(
                r"(?P<timestamp>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}\.\d+\S*) +",
                r"(?P<level>[A-Z]+) +",
                r"(?P<pid>\d+) +--- +\[ *(?P<thread>[^\]]+)\] ",
                r"(?P<logger>\S+) +: ",
                r"(?P<message>.*)",
            ),
            8,
        ),
        builtin(
            "Go Log",
            concat!(r"(?P<timestamp>\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) ", r"(?P<message>.*)"),
            0,
        ),
        builtin(
            "Logrus / slog Text",
            concat!(
                r#"time="(?P<timestamp>[^"]+)" "#,
                r"level=(?P<level>\w+) ",
                r#"msg="(?P<message>[^"]*)""#,
                r"(?P<fields>.*)",
            ),
            3,
        ),
        builtin(
            "Elixir Logger",
            concat!(
                r"(?P<timestamp>(?:\d{4}-\d{2}-\d{2} )?\d{2}:\d{2}:\d{2}\.\d+) ",
                r"\[(?P<level>\w+)\] ",
                r"(?P<message>.*)",
            ),
            1,
        ),
        builtin(
            "Ruby/Rails Logger",
            concat!(
                r"(?P<severity_char>[DIWEF]), ",
                r"\[(?P<timestamp>[^\s]+) #(?P<pid>\d+)\] +",
                r"(?P<level>\w+) -- ",
                r"(?P<progname>[^:]*): ",
                r"(?P<message>.*)",
            ),
            5,
        ),
        builtin(
            "Laravel / Monolog",
            concat!(
                r"\[(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\] ",
                r"(?P<channel>\w+)\.(?P<level>[A-Z]+): ",
                r"(?P<message>.*)",
            ),
            5,
        ),
        builtin(
            "Rust env_logger",
            concat!(
                r"\[(?P<timestamp>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\S*) ",
                r"(?P<level>\w+) +(?P<target>[^\]]+)\] ",
                r"(?P<message>.*)",
            ),
            5,
        ),
        builtin(
            ".NET Core Logger",
            concat!(r"(?P<level>\w+): ", r"(?P<category>[^\[]+)\[(?P<event_id>\d+)\]", r"(?P<message>.*)"),
            2,
        ),
        builtin("Python Logging Default", r"(?P<level>[A-Z]+):(?P<logger>[^:]+):(?P<message>.*)", 0),
        builtin(
            "Python Logging Dash",
            concat!(
                r"(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}[,\.]\d+) - ",
                r"(?P<logger>\S+) - ",
                r"(?P<level>[A-Z]+) - ",
                r"(?P<message>.*)",
            ),
            2,
        ),
    ]
});

pub const AUTO_DETECTED: &str = "Auto-detected";

// ------------------------------------------------------------ custom formats

/// `~/.config/nless/log_formats.json`.
pub fn log_formats_path() -> PathBuf {
    crate::config::config_dir().join("log_formats.json")
}

/// `load_custom_formats()` from the default location.
pub fn load_custom_formats() -> Vec<LogFormat> {
    load_custom_formats_from(&log_formats_path())
}

fn py_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

/// Missing / unreadable / unparsable / non-list file → empty.  Entries that
/// are not objects, lack a truthy `name`/`pattern`, fail to compile or have
/// no named group are skipped.  `priority` defaults to 100.
///
/// Port decisions where Python would crash or behave oddly: a non-string
/// `name` or `pattern`, or a `priority` that is not a number/bool, skips the
/// entry.
pub fn load_custom_formats_from(path: &Path) -> Vec<LogFormat> {
    let Ok(text) = std::fs::read_to_string(path) else { return vec![] };
    let Ok(Value::Array(data)) = serde_json::from_str::<Value>(&text) else { return vec![] };
    let mut out = Vec::new();
    for entry in &data {
        let Value::Object(o) = entry else { continue };
        let (Some(name), Some(pat)) = (o.get("name"), o.get("pattern")) else { continue };
        if !py_truthy(name) || !py_truthy(pat) {
            continue;
        }
        let (Value::String(name), Value::String(pat)) = (name, pat) else { continue };
        let priority = match o.get("priority") {
            None => 100.0,
            Some(Value::Number(n)) => match n.as_f64() {
                Some(f) => f,
                None => continue,
            },
            Some(Value::Bool(b)) => *b as i32 as f64,
            Some(_) => continue,
        };
        let Some(fmt) = LogFormat::new(name, pat, priority) else { continue };
        if fmt.group_count() == 0 {
            continue;
        }
        out.push(fmt);
    }
    out
}

/// `save_custom_format(name, pattern)` to the default location.
pub fn save_custom_format(name: &str, pattern: &str) -> std::io::Result<()> {
    save_custom_format_to(&log_formats_path(), name, pattern)
}

/// Replace any entry with the same `name`, append `{"name", "pattern"}` and
/// write `json.dump(..., indent=2)` (ASCII-escaped, no trailing newline,
/// non-atomic).  An unreadable file or a non-list top level counts as `[]`
/// (Python would crash on the latter).
pub fn save_custom_format_to(path: &Path, name: &str, pattern: &str) -> std::io::Result<()> {
    if let Some(d) = path.parent() {
        std::fs::create_dir_all(d)?;
    }
    let mut existing: Vec<Value> = match std::fs::read_to_string(path) {
        Ok(t) => match serde_json::from_str::<Value>(&t) {
            Ok(Value::Array(a)) => a,
            _ => vec![],
        },
        Err(_) => vec![],
    };
    existing.retain(|e| match e {
        Value::Object(o) => o.get("name") != Some(&Value::String(name.to_string())),
        _ => true,
    });
    let mut entry = serde_json::Map::new();
    entry.insert("name".into(), Value::String(name.into()));
    entry.insert("pattern".into(), Value::String(pattern.into()));
    existing.push(Value::Object(entry));
    std::fs::write(path, crate::config::py_json_indent(&Value::Array(existing), 2))
}

// ------------------------------------------------------------------ detection

fn match_ratio(fmt: &LogFormat, non_empty: &[&str]) -> f64 {
    let matches = non_empty.iter().filter(|l| fmt.is_match(l)).count();
    matches as f64 / non_empty.len() as f64
}

/// `detect_log_formats(sample, min_match_ratio)` with custom formats loaded
/// from the config dir.
pub fn detect_log_formats<S: AsRef<str>>(sample: &[S], min_match_ratio: f64) -> Vec<(LogFormat, f64)> {
    detect_log_formats_with(&load_custom_formats(), sample, min_match_ratio)
}

/// Score `custom + LOG_FORMATS` (custom first): `ratio*100 + groups*2 +
/// priority`, keep `ratio >= min_match_ratio`, stable sort descending.
/// Lines are matched unstripped; blank lines (`not line.strip()`) are ignored.
pub fn detect_log_formats_with<S: AsRef<str>>(
    custom: &[LogFormat],
    sample: &[S],
    min_match_ratio: f64,
) -> Vec<(LogFormat, f64)> {
    let non_empty: Vec<&str> = sample.iter().map(|s| s.as_ref()).filter(|l| !py_strip(l).is_empty()).collect();
    if non_empty.is_empty() {
        return vec![];
    }
    let mut candidates = Vec::new();
    for fmt in custom.iter().chain(LOG_FORMATS.iter()) {
        let ratio = match_ratio(fmt, &non_empty);
        if ratio < min_match_ratio {
            continue;
        }
        let score = ratio * 100.0 + (fmt.group_count() * 2) as f64 + fmt.priority;
        candidates.push((fmt.clone(), score));
    }
    sort_candidates(&mut candidates);
    candidates
}

fn sort_candidates(c: &mut [(LogFormat, f64)]) {
    c.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
}

/// `detect_log_format`: the top candidate.
pub fn detect_log_format<S: AsRef<str>>(sample: &[S], min_match_ratio: f64) -> Option<LogFormat> {
    detect_log_formats(sample, min_match_ratio).into_iter().next().map(|(f, _)| f)
}

/// `_sample_lines(lines, max_total)` (buffer_delimiter.py): all lines if
/// ≤ max_total, else `max_total // 3` from the start, middle and end.
pub fn sample_lines<S: Clone>(lines: &[S], max_total: usize) -> Vec<S> {
    let n = lines.len();
    if n <= max_total {
        return lines.to_vec();
    }
    let chunk = max_total / 3;
    let mid = (n - chunk) / 2;
    let mut out = lines[..chunk].to_vec();
    out.extend_from_slice(&lines[mid..(mid + chunk).min(n)]);
    out.extend_from_slice(&lines[n - chunk..]);
    out
}

/// Known formats plus the inferred pattern, as the buffer and the `P` action
/// combine them (buffer_streaming.py:282-353, app.py:868-900).  The inferred
/// pattern is scored `ratio*100 + groups*2` (no priority) and added when its
/// match ratio over the non-empty (unstripped) sample is ≥ `inferred_min_ratio`
/// — 0.8 on load, 0.0 (always) for `P`.
pub fn detect_with_inferred_from<S: AsRef<str>>(
    custom: &[LogFormat],
    sample: &[S],
    inferred_min_ratio: f64,
) -> Vec<(LogFormat, f64)> {
    let mut candidates = detect_log_formats_with(custom, sample, 0.6);
    if let Some(inf) = infer_log_pattern(sample) {
        let non_empty: Vec<&str> = sample.iter().map(|s| s.as_ref()).filter(|l| !py_strip(l).is_empty()).collect();
        if !non_empty.is_empty() {
            let ratio = match_ratio(&inf, &non_empty);
            let score = ratio * 100.0 + (inf.group_count() * 2) as f64;
            if ratio >= inferred_min_ratio {
                candidates.push((inf, score));
                sort_candidates(&mut candidates);
            }
        }
    }
    candidates
}

/// [`detect_with_inferred_from`] with custom formats from the config dir.
pub fn detect_with_inferred<S: AsRef<str>>(sample: &[S], inferred_min_ratio: f64) -> Vec<(LogFormat, f64)> {
    detect_with_inferred_from(&load_custom_formats(), sample, inferred_min_ratio)
}

// ------------------------------------------------------------------ inference

const LOG_LEVELS: [&str; 11] =
    ["TRACE", "DEBUG", "INFO", "WARN", "WARNING", "ERROR", "FATAL", "CRITICAL", "NOTICE", "ALERT", "EMERG"];
const HTTP_METHODS: [&str; 7] = ["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"];

fn full(p: &str) -> Regex {
    Regex::new(&format!(r"\A(?:{p})\z")).unwrap()
}
fn start(p: &str) -> Regex {
    Regex::new(&format!(r"\A(?:{p})")).unwrap()
}

static DATE_RE: LazyLock<Regex> = LazyLock::new(|| full(r"\d{4}-\d{2}-\d{2}"));
static TIME_RE: LazyLock<Regex> = LazyLock::new(|| full(r"\d{2}:\d{2}:\d{2}(?:[.,]\d+)?"));
static BRACKETED_RE: LazyLock<Regex> = LazyLock::new(|| full(r"\[([^\]]+)\]"));
static QUOTED_RE: LazyLock<Regex> = LazyLock::new(|| full(r#""([^"]*)""#));
static DURATION_RE: LazyLock<Regex> = LazyLock::new(|| full(r"\d+(?:\.\d+)?(?:ms|s|us|ns|µs)"));
static KV_RE: LazyLock<Regex> = LazyLock::new(|| full(r"(\w+)=(\S+)"));
static ISO8601_FULL_RE: LazyLock<Regex> =
    LazyLock::new(|| full(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:\d{2})?"));
static IPV4_RE: LazyLock<Regex> = LazyLock::new(|| full(r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}"));
static UUID_RE: LazyLock<Regex> =
    LazyLock::new(|| full(r"(?i:[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"));
static ANGLE_PRIORITY_RE: LazyLock<Regex> = LazyLock::new(|| full(r"<\d+>"));
static PID_HASH_RE: LazyLock<Regex> = LazyLock::new(|| full(r"#\d+"));
static DOTTED_PACKAGE_RE: LazyLock<Regex> = LazyLock::new(|| full(r"[a-zA-Z]\w*(?:\.[a-zA-Z]\w*){1,}"));
static SINGLE_SEVERITY_RE: LazyLock<Regex> = LazyLock::new(|| full(r"[IWEFD]"));
static DATE_TIME_DIGITS_RE: LazyLock<Regex> = LazyLock::new(|| start(r".*\d{2}[:/.-]\d{2}.*"));
static COMPOSITE_TIMESTAMP_RE: LazyLock<Regex> =
    LazyLock::new(|| full(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:[.,]\d+)?"));
static THREAD_RE: LazyLock<Regex> = LazyLock::new(|| start(r"[\w.-]+-\d+|Thread-\d+|main|pool-"));
static STATUS_RE: LazyLock<Regex> = LazyLock::new(|| full(r"\d{3}"));
static NUMBER_RE: LazyLock<Regex> = LazyLock::new(|| full(r"\d+"));

fn is_log_level(token: &str) -> bool {
    let up = token.to_uppercase();
    LOG_LEVELS.contains(&up.as_str())
}

/// Python `re.escape` (3.7+): only `()[]{}?*+-|^$\.&~# \t\n\r\v\f` get a
/// backslash (whitespace is escaped as itself, not as `\t`).
pub fn py_re_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for c in s.chars() {
        if "()[]{}?*+-|^$\\.&~# \t\n\r\x0b\x0c".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// `_classify_token`: `(pattern, suggested_name)` or None for free text.
fn classify_token(token: &str) -> Option<(String, String)> {
    let r = |p: &str, n: &str| Some((p.to_string(), n.to_string()));
    if COMPOSITE_TIMESTAMP_RE.is_match(token) {
        return r(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:[.,]\d+)?", "timestamp");
    }
    if ISO8601_FULL_RE.is_match(token) {
        return r(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:\d{2})?", "timestamp");
    }
    if DATE_RE.is_match(token) {
        return r(r"\d{4}-\d{2}-\d{2}", "date");
    }
    if TIME_RE.is_match(token) {
        return r(r"\d{2}:\d{2}:\d{2}(?:[.,]\d+)?", "time");
    }
    if let Some(m) = BRACKETED_RE.captures(token) {
        let inner = m.get(1).unwrap().as_str();
        if DATE_TIME_DIGITS_RE.is_match(inner) {
            return r("bracket", "timestamp");
        }
        if is_log_level(inner) {
            return r("bracket", "level");
        }
        if THREAD_RE.is_match(inner) {
            return r("bracket", "thread");
        }
        return r("bracket", "tag");
    }
    if QUOTED_RE.is_match(token) {
        return r("quoted", "request");
    }
    if ANGLE_PRIORITY_RE.is_match(token) {
        return r(r"<\d+>", "priority");
    }
    if UUID_RE.is_match(token) {
        return r(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}", "request_id");
    }
    if IPV4_RE.is_match(token) {
        return r(r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}", "ip");
    }
    if PID_HASH_RE.is_match(token) {
        return r(r"#\d+", "pid");
    }
    if HTTP_METHODS.contains(&token) {
        return r(r"(?:GET|POST|PUT|DELETE|PATCH|HEAD|OPTIONS)", "method");
    }
    if token.starts_with('/') {
        return r(r"\S+", "path");
    }
    if DURATION_RE.is_match(token) {
        return r(r"\d+(?:\.\d+)?(?:ms|s|us|ns|µs)", "duration");
    }
    if let Some(m) = KV_RE.captures(token) {
        let key = m.get(1).unwrap().as_str();
        return Some((format!(r"{}=\S+", py_re_escape(key)), key.to_string()));
    }
    if is_log_level(token) {
        return r(r"\w+", "level");
    }
    if DOTTED_PACKAGE_RE.is_match(token) {
        return r(r"\S+", "logger");
    }
    if SINGLE_SEVERITY_RE.is_match(token) {
        return r(r"[IWEFD]", "severity");
    }
    if STATUS_RE.is_match(token) {
        return r(r"\d{3}", "status");
    }
    if NUMBER_RE.is_match(token) {
        return r(r"\d+", "number");
    }
    None
}

/// `_detect_separator`: tab, `" - "`, `" | "`, else space.
fn detect_separator(lines: &[&str]) -> &'static str {
    if lines.len() < 2 {
        return " ";
    }
    if lines.iter().all(|l| l.contains('\t')) {
        return "\t";
    }
    let n = lines.len() as f64;
    for sep in [" - ", " | "] {
        let hits = lines.iter().filter(|l| l.matches(sep).count() >= 3).count();
        if hits as f64 / n >= 0.8 {
            return sep;
        }
    }
    " "
}

/// `_tokenize_line` / `_tokenize_line_space`: split on `sep` outside
/// `[...]` (nested) and `"..."` (only at depth 0).  For space, empty tokens
/// are dropped; for other separators only a trailing empty one is.
fn tokenize_line(line: &str, sep: &str) -> Vec<String> {
    let chars: Vec<char> = line.chars().collect();
    let sepc: Vec<char> = sep.chars().collect();
    let space = sep == " ";
    let mut out = Vec::new();
    let mut buf = String::new();
    let mut depth = 0usize;
    let mut in_quote = false;
    let mut i = 0;
    while i < chars.len() {
        let ch = chars[i];
        if ch == '[' && !in_quote {
            depth += 1;
            buf.push(ch);
        } else if ch == ']' && !in_quote && depth > 0 {
            depth -= 1;
            buf.push(ch);
        } else if ch == '"' && depth == 0 {
            in_quote = !in_quote;
            buf.push(ch);
        } else if depth == 0 && !in_quote && chars[i..].starts_with(&sepc) {
            if !space || !buf.is_empty() {
                out.push(std::mem::take(&mut buf));
            }
            i += sepc.len();
            continue;
        } else {
            buf.push(ch);
        }
        i += 1;
    }
    if !buf.is_empty() {
        out.push(buf);
    }
    out
}

static ND_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\A\p{Nd}\z").unwrap());
static ALPHA_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\A\p{L}\z").unwrap());

/// Python `str.isdigit()` for one char: Numeric_Type Decimal or Digit.
fn py_isdigit(c: char) -> bool {
    if c.is_ascii_digit() {
        return true;
    }
    if c.is_ascii() {
        return false;
    }
    const DIGIT: &[(u32, u32)] = &[
        (0xB2, 0xB3),
        (0xB9, 0xB9),
        (0x1369, 0x1371),
        (0x19DA, 0x19DA),
        (0x2070, 0x2070),
        (0x2074, 0x2079),
        (0x2080, 0x2089),
        (0x2460, 0x2468),
        (0x2474, 0x247C),
        (0x2488, 0x2490),
        (0x24EA, 0x24EA),
        (0x24F5, 0x24FD),
        (0x24FF, 0x24FF),
        (0x2776, 0x277E),
        (0x2780, 0x2788),
        (0x278A, 0x2792),
        (0x10A40, 0x10A43),
        (0x10E60, 0x10E68),
        (0x11052, 0x1105A),
        (0x1F100, 0x1F10A),
    ];
    let u = c as u32;
    if DIGIT.iter().any(|&(a, b)| (a..=b).contains(&u)) {
        return true;
    }
    let mut b = [0u8; 4];
    ND_RE.is_match(c.encode_utf8(&mut b))
}

/// Python `str.isalpha()` for one char: general category L*.
fn py_isalpha(c: char) -> bool {
    if c.is_ascii() {
        return c.is_ascii_alphabetic();
    }
    let mut b = [0u8; 4];
    ALPHA_RE.is_match(c.encode_utf8(&mut b))
}

/// `_token_shape`: digit runs → `D`, letter runs → `L`, other chars kept;
/// consecutive equal categories collapse.
fn token_shape(token: &str) -> String {
    let mut out = String::new();
    let mut prev: Option<char> = None;
    for ch in token.chars() {
        let cat = if py_isdigit(ch) {
            'D'
        } else if py_isalpha(ch) {
            'L'
        } else {
            ch
        };
        if prev != Some(cat) {
            out.push(cat);
            prev = Some(cat);
        }
    }
    out
}

/// Stand-in for Python's per-process-randomized `hash(str)`: 64-bit FNV-1a
/// of the UTF-8 bytes.  (The differential test injects the same function
/// into the Python module.)
pub fn shape_hash(s: &str) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

/// `_classify_position`: a ≥70% vote (ties → first inserted), else a shared
/// non-trivial shape → `(\S+, field_NNNN)`, else None.
fn classify_position(tokens: &[&str]) -> Option<(String, String)> {
    let mut votes: IndexMap<(String, String), usize> = IndexMap::new();
    for t in tokens {
        if let Some(k) = classify_token(t) {
            *votes.entry(k).or_insert(0) += 1;
        }
    }
    let total = tokens.len() as f64;
    let mut best: Option<(&(String, String), usize)> = None;
    for (k, &v) in &votes {
        if best.is_none_or(|(_, bv)| v > bv) {
            best = Some((k, v));
        }
    }
    if let Some((k, v)) = best
        && v as f64 / total >= 0.7
    {
        return Some(k.clone());
    }
    let first = token_shape(tokens[0]);
    if tokens[1..].iter().all(|t| token_shape(t) == first)
        && first != "L"
        && first != "D"
        && first.chars().count() > 1
    {
        return Some((r"\S+".to_string(), format!("field_{}", shape_hash(&first) % 10000)));
    }
    None
}

/// `_build_named_regex`.
fn build_named_regex(classifications: &[(String, String)], sep: &str, message_at_start: bool) -> String {
    let mut merged: Vec<(String, String)> = Vec::new();
    let mut i = 0;
    while i < classifications.len() {
        let (pat, name) = &classifications[i];
        if name == "date" && i + 1 < classifications.len() && classifications[i + 1].1 == "time" {
            merged.push((
                format!("{}{}{}", pat, py_re_escape(sep), classifications[i + 1].0),
                "timestamp".to_string(),
            ));
            i += 2;
        } else {
            merged.push((pat.clone(), name.clone()));
            i += 1;
        }
    }
    let mut counts: IndexMap<String, usize> = IndexMap::new();
    for (_, n) in &merged {
        *counts.entry(n.clone()).or_insert(0) += 1;
    }
    let mut seen: IndexMap<String, usize> = IndexMap::new();
    for item in merged.iter_mut() {
        if counts[&item.1] > 1 {
            let idx = seen.get(&item.1).copied().unwrap_or(0) + 1;
            seen.insert(item.1.clone(), idx);
            item.1 = format!("{}{}", item.1, idx);
        } else {
            seen.insert(item.1.clone(), 1);
        }
    }
    let sep_re = if sep != " " { py_re_escape(sep) } else { " ".to_string() };
    let generic = match sep {
        " " => r"\S+".to_string(),
        "\t" => r"[^\t]+".to_string(),
        _ => format!(r"(?:(?!{sep_re}).)+?"),
    };
    let parts: Vec<String> = merged
        .iter()
        .map(|(pat, name)| {
            if pat == "bracket" {
                format!(r"\[(?P<{name}>[^\]]+)\]")
            } else if pat == "quoted" {
                format!(r#""(?P<{name}>[^"]*)""#)
            } else if pat.contains(r"=\S+") {
                pat.replace(r"=\S+", &format!(r"=(?P<{name}>\S+)"))
            } else if pat == r"\S+" && sep != " " {
                format!("(?P<{name}>{generic})")
            } else {
                format!("(?P<{name}>{pat})")
            }
        })
        .collect();
    let main = parts.join(&sep_re);
    if message_at_start {
        format!("(?P<message>.*?){sep_re}{main}")
    } else {
        format!("{main}(?:{sep_re}(?P<message>.*))?")
    }
}

/// `infer_log_pattern(sample)`: an `Auto-detected` format (priority 0) built
/// from the sample's structure, or None.
pub fn infer_log_pattern<S: AsRef<str>>(sample: &[S]) -> Option<LogFormat> {
    let non_empty: Vec<&str> = sample.iter().map(|s| py_strip(s.as_ref())).filter(|l| !l.is_empty()).collect();
    if non_empty.len() < 3 {
        return None;
    }
    let sep = detect_separator(&non_empty);
    let tokenized: Vec<Vec<String>> = non_empty.iter().map(|l| tokenize_line(l, sep)).collect();
    let min_tokens = tokenized.iter().map(Vec::len).min().unwrap_or(0);
    if min_tokens < 2 {
        return None;
    }
    let at = |pos: usize| -> Vec<&str> { tokenized.iter().map(|t| t[pos].as_str()).collect() };
    let mut classifications = Vec::new();
    let mut at_start = false;
    for pos in 0..min_tokens {
        match classify_position(&at(pos)) {
            Some(c) => classifications.push(c),
            None => break,
        }
    }
    if classifications.len() < 2 {
        let mut rtl = Vec::new();
        for pos in (0..min_tokens).rev() {
            match classify_position(&at(pos)) {
                Some(c) => rtl.push(c),
                None => break,
            }
        }
        if rtl.len() >= 2 {
            rtl.reverse();
            classifications = rtl;
            at_start = true;
        }
    }
    if classifications.len() < 2 {
        return None;
    }
    let full_regex = build_named_regex(&classifications, sep, at_start);
    let fmt = LogFormat::new(AUTO_DETECTED, &full_regex, 0.0)?;
    if match_ratio(&fmt, &non_empty) < 0.6 {
        return None;
    }
    Some(fmt)
}

// ---------------------------------------------------------------------- tests

#[cfg(test)]
mod tests {
    use super::*;

    fn names(v: &[(LogFormat, f64)]) -> Vec<&str> {
        v.iter().map(|(f, _)| f.name.as_str()).collect()
    }

    #[test]
    fn builtins_compile_in_order() {
        assert_eq!(LOG_FORMATS.len(), 19);
        assert_eq!(LOG_FORMATS[0].name, "Apache/nginx Combined");
        assert_eq!(LOG_FORMATS[18].name, "Python Logging Dash");
        assert_eq!(
            LOG_FORMATS[0].column_names(),
            ["ip", "user", "timestamp", "method", "path", "protocol", "status", "size", "referer", "useragent"]
        );
    }

    #[test]
    fn detects_apache_combined() {
        let l = r#"127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] "GET /apache_pb.gif HTTP/1.0" 200 2326 "http://x/" "Mozilla/4.08""#;
        let c = detect_log_formats_with(&[], &[l, l, ""], 0.6);
        assert_eq!(names(&c), ["Apache/nginx Combined", "Apache/nginx Common"]);
        assert_eq!(c[0].1, 100.0 + 20.0 + 10.0);
    }

    #[test]
    fn spring_boot_and_python_dash() {
        let l = "2024-01-15T14:23:01.123+00:00  INFO 12345 --- [main] c.e.MyApp : started";
        assert_eq!(detect_log_formats_with(&[], &[l], 0.6)[0].0.name, "Spring Boot / Logback");
        let p = "2024-01-15 14:23:01,123 - myapp - INFO - hello - world";
        assert_eq!(detect_log_formats_with(&[], &[p], 0.6)[0].0.name, "Python Logging Dash");
    }

    #[test]
    fn custom_first_and_ties_stable() {
        let c = LogFormat::new("Mine", r"(?P<a>\S+) (?P<b>.*)", 0.0).unwrap();
        let c2 = LogFormat::new("Mine2", r"(?P<x>\S+) (?P<y>.*)", 0.0).unwrap();
        let r = detect_log_formats_with(&[c, c2], &["foo bar"], 0.6);
        assert_eq!(names(&r), ["Mine", "Mine2"]);
    }

    #[test]
    fn custom_file_roundtrip() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("sub").join("log_formats.json");
        save_custom_format_to(&p, "A", r"(?P<x>\d+) (?P<m>.*)").unwrap();
        save_custom_format_to(&p, "B", r"(?P<y>é+)").unwrap();
        save_custom_format_to(&p, "A", r"(?P<z>\w+)").unwrap();
        let text = std::fs::read_to_string(&p).unwrap();
        assert_eq!(
            text,
            "[\n  {\n    \"name\": \"B\",\n    \"pattern\": \"(?P<y>\\u00e9+)\"\n  },\n  {\n    \"name\": \"A\",\n    \"pattern\": \"(?P<z>\\\\w+)\"\n  }\n]"
        );
        let f = load_custom_formats_from(&p);
        assert_eq!(f.len(), 2);
        assert_eq!(f[1].priority, 100.0);
        std::fs::write(&p, r#"[{"name":"x","pattern":"(\\d+)"},{"name":"","pattern":"(?P<a>.)"},3,{"name":"ok","pattern":"(?P<a>.)","priority":7},{"name":"bad","pattern":"(?P<a>"}]"#).unwrap();
        let f = load_custom_formats_from(&p);
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].priority, 7.0);
        std::fs::write(&p, "{}").unwrap();
        assert!(load_custom_formats_from(&p).is_empty());
    }

    #[test]
    fn infer_space_separated() {
        let s = [
            "2024-01-15 14:23:01 INFO server started on port 8080",
            "2024-01-15 14:23:02 WARN disk usage high",
            "2024-01-15 14:23:03 ERROR connection refused",
        ];
        let f = infer_log_pattern(&s).unwrap();
        assert_eq!(
            f.pattern,
            r"(?P<timestamp>\d{4}-\d{2}-\d{2}\ \d{2}:\d{2}:\d{2}(?:[.,]\d+)?) (?P<level>\w+)(?: (?P<message>.*))?"
        );
        assert_eq!(f.column_names(), ["timestamp", "level", "message"]);
        assert!(f.is_match(s[0]));
    }

    #[test]
    fn infer_dash_separator_uses_lookahead() {
        let s = [
            "2024-01-15 14:23:01,123 - my.app - INFO - x - started",
            "2024-01-15 14:23:02,456 - my.app - WARN - y - slow",
            "2024-01-15 14:23:03,789 - my.db - ERROR - z - down",
        ];
        let f = infer_log_pattern(&s).unwrap();
        assert!(f.pattern.contains(r"(?:(?!\ \-\ ).)+?"), "{}", f.pattern);
        assert!(f.is_match(s[1]));
    }

    #[test]
    fn infer_needs_three_lines() {
        assert!(infer_log_pattern(&["a b", "c d"]).is_none());
    }

    #[test]
    fn shape_and_tokenize() {
        assert_eq!(token_shape("ab12-x²"), "LD-LD");
        assert_eq!(tokenize_line(r#"a [b c] "d e" f"#, " "), ["a", "[b c]", "\"d e\"", "f"]);
        assert_eq!(tokenize_line("a - [x - y] - - b", " - "), ["a", "[x - y]", "- b"]);
        assert_eq!(tokenize_line("a -  - b - ", " - "), ["a", "", "b"]);
    }

    #[test]
    fn sampling() {
        let v: Vec<i32> = (0..20).collect();
        assert_eq!(sample_lines(&v, 15), [0, 1, 2, 3, 4, 7, 8, 9, 10, 11, 15, 16, 17, 18, 19]);
    }

    /// Differential check against Python.  Generate the cases from the Python
    /// checkout (`cd nothing-less && poetry run python
    /// <rust>/scripts/logformats_diff.py /path/cases.json 20000`), then run
    /// `NLESS_LOGFORMAT_CASES=/path/cases.json cargo test --release
    /// differential -- --include-ignored`.
    #[test]
    #[ignore]
    fn differential_against_python() {
        let path = std::env::var("NLESS_LOGFORMAT_CASES").expect("NLESS_LOGFORMAT_CASES");
        let data: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let custom_cases = data["custom"].as_array().unwrap();
        let custom: Vec<LogFormat> = custom_cases
            .iter()
            .map(|c| {
                LogFormat::new(
                    c["name"].as_str().unwrap(),
                    c["pattern"].as_str().unwrap(),
                    c["priority"].as_f64().unwrap(),
                )
                .unwrap()
            })
            .collect();
        let cases = data["cases"].as_array().unwrap();
        let mut failures = 0;
        for (i, case) in cases.iter().enumerate() {
            let lines: Vec<&str> = case["lines"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
            let use_custom = case["custom"].as_bool().unwrap();
            let cust: &[LogFormat] = if use_custom { &custom } else { &[] };
            let det: Vec<Value> = detect_log_formats_with(cust, &lines, 0.6)
                .iter()
                .map(|(f, s)| serde_json::json!([f.name, *s]))
                .collect();
            let inf = infer_log_pattern(&lines).map(|f| {
                let matches: Vec<bool> = lines.iter().map(|l| f.is_match(l)).collect();
                serde_json::json!({"pattern": f.pattern, "groups": f.column_names(), "matches": matches})
            });
            let load: Vec<Value> = detect_with_inferred_from(cust, &lines, 0.8)
                .iter()
                .map(|(f, s)| serde_json::json!([f.name, *s]))
                .collect();
            let manual: Vec<Value> = detect_with_inferred_from(cust, &lines, 0.0)
                .iter()
                .map(|(f, s)| serde_json::json!([f.name, *s]))
                .collect();
            let got = serde_json::json!({"detect": det, "infer": inf, "load": load, "manual": manual});
            let want = serde_json::json!({
                "detect": case["detect"], "infer": case["infer"], "load": case["load"], "manual": case["manual"]
            });
            // compare floats numerically
            if !json_eq(&got, &want) {
                failures += 1;
                if failures <= 10 {
                    eprintln!("case {i}: lines={lines:?}\n got={got}\nwant={want}\n");
                }
            }
        }
        eprintln!("{} cases, {} failures", cases.len(), failures);
        assert_eq!(failures, 0);
    }

    fn json_eq(a: &Value, b: &Value) -> bool {
        match (a, b) {
            (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
            (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(p, q)| json_eq(p, q)),
            (Value::Object(x), Value::Object(y)) => {
                x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| json_eq(v, w)))
            }
            _ => a == b,
        }
    }
}
