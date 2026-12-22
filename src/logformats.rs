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
use std::sync::{LazyLock, OnceLock};

use indexmap::IndexMap;
use regex::Regex;
use serde_json::Value;

use crate::delimiter::Delimiter;
use crate::pyfmt::py_strip;

/// A named log format.  `pattern` is the Python regex source (what gets
/// saved, shown and handed to `Delimiter::regex`).
#[derive(Clone, Debug)]
pub struct LogFormat {
    pub name: String,
    pub pattern: String,
    /// Python's priority is an int for built-ins but is taken unchecked from
    /// JSON for custom formats, so a float is possible.
    pub priority: f64,
    compiled: std::sync::Arc<Compiled>,
}

/// A pattern that matches at the start of a line, compiled when a line
/// first needs it, in one of two forms.  Telling the format of a file tries
/// every format on its first lines, and compiling them all was most of the
/// time before the first rows were shown: `\w` and `\d` hold the letters and
/// digits of every script.  Nearly every line is ASCII, and for those a form
/// that knows only the ASCII letters and digits matches the same and
/// compiles in a fifth of the time.
#[derive(Debug)]
struct Compiled {
    src: String,
    full: OnceLock<Option<fancy_regex::Regex>>,
    ascii: OnceLock<Option<fancy_regex::Regex>>,
}

impl Compiled {
    fn new(pattern: &str) -> Compiled {
        let src = format!(r"\A(?:{})", crate::delimiter::to_rust_regex(pattern));
        Compiled { src, full: OnceLock::new(), ascii: OnceLock::new() }
    }

    /// The form for any line.
    fn full(&self) -> Option<&fancy_regex::Regex> {
        self.full.get_or_init(|| fancy_regex::Regex::new(&self.src).ok()).as_ref()
    }

    /// The form that knows only ASCII, when the pattern can be written so.
    fn ascii_form(&self) -> Option<&fancy_regex::Regex> {
        let form = || match is_verbose(&self.src) {
            // a `[` in a comment is not the start of a class
            true => None,
            false => fancy_regex::Regex::new(&ascii_classes(&self.src)).ok(),
        };
        self.ascii.get_or_init(form).as_ref()
    }

    /// The form for a line of ASCII.
    fn ascii(&self) -> Option<&fancy_regex::Regex> {
        self.ascii_form().or_else(|| self.full())
    }

    fn for_line(&self, line: &str) -> Option<&fancy_regex::Regex> {
        if line.is_ascii() { self.ascii() } else { self.full() }
    }

    /// Either form: the groups are the same.
    fn groups(&self) -> Option<&fancy_regex::Regex> {
        self.full.get().and_then(Option::as_ref).or_else(|| self.ascii())
    }
}

impl LogFormat {
    /// A format of a Python-syntax pattern; None if it does not compile.
    pub fn new(name: &str, pattern: &str, priority: f64) -> Option<LogFormat> {
        // on its own: `a)|(b` compiles once it stands in a group
        fancy_regex::Regex::new(&crate::delimiter::to_rust_regex(pattern)).ok()?;
        Some(LogFormat::known(name, pattern, priority))
    }

    /// A format of a pattern known to compile.
    fn known(name: &str, pattern: &str, priority: f64) -> LogFormat {
        let compiled = std::sync::Arc::new(Compiled::new(pattern));
        LogFormat { name: name.to_string(), pattern: pattern.to_string(), priority, compiled }
    }

    /// The groups of `line`, when the pattern matches at its start.
    pub fn captures<'a>(&self, line: &'a str) -> Option<fancy_regex::Captures<'a, str>> {
        self.compiled.for_line(line)?.captures(line).ok().flatten()
    }

    /// `pattern.match(line)` — anchored at the start only.
    pub fn is_match(&self, line: &str) -> bool {
        self.compiled.for_line(line).is_some_and(|r| matches!(r.is_match(line), Ok(true)))
    }

    /// Named groups in group order (`pattern.groupindex` keys) — the columns.
    pub fn column_names(&self) -> Vec<String> {
        let Some(r) = self.compiled.groups() else { return vec![] };
        r.capture_names().flatten().map(str::to_string).collect()
    }

    /// Every group of the pattern, named or not.
    pub fn group_total(&self) -> usize {
        self.compiled.groups().map_or(0, |r| r.captures_len() - 1)
    }

    /// `len(pattern.groupindex)`.
    pub fn group_count(&self) -> usize {
        self.compiled.groups().map_or(0, |r| r.capture_names().flatten().count())
    }
}
/// Whether `src` turns on the mode in which spaces are left out and a `#`
/// starts a comment (`(?x)`, or with other flags).
fn is_verbose(src: &str) -> bool {
    src.match_indices("(?").any(|(i, _)| {
        let rest = &src[i + 2..];
        let end = rest.find(|c: char| !(c.is_ascii_alphabetic() || c == '-')).unwrap_or(rest.len());
        rest[..end].contains('x') && matches!(rest[end..].chars().next(), Some(')' | ':'))
    })
}

/// `src` with `\w`, `\d` and `\s` written as the ASCII characters they
/// match.  It matches an ASCII line just as `src` does, and compiles in a
/// fraction of the time: the tables of every letter and digit of every
/// script are most of a compiled pattern.
fn ascii_classes(src: &str) -> String {
    let mut out = String::with_capacity(src.len() + 16);
    let mut in_class = false;
    let mut chars = src.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let Some(e) = chars.next() else {
                    out.push(c);
                    break;
                };
                let set = match e {
                    'w' => Some("0-9A-Za-z_"),
                    'd' => Some("0-9"),
                    's' => Some(r"\t\n\x0B\x0C\r\x20"),
                    _ => None,
                };
                match set {
                    Some(set) if in_class => out.push_str(set),
                    Some(set) => {
                        out.push('[');
                        out.push_str(set);
                        out.push(']');
                    }
                    None => {
                        out.push(c);
                        out.push(e);
                    }
                }
            }
            '[' if !in_class => {
                in_class = true;
                out.push(c);
                // `[]a]` and `[^]a]`: a `]` first is itself
                if chars.peek() == Some(&'^') {
                    out.push(chars.next().unwrap());
                }
                if chars.peek() == Some(&']') {
                    out.push(chars.next().unwrap());
                }
            }
            ']' if in_class => {
                in_class = false;
                out.push(c);
            }
            _ => out.push(c),
        }
    }
    out
}

fn builtin(name: &str, pattern: &str, priority: i32) -> LogFormat {
    LogFormat::known(name, pattern, priority as f64)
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
        // After the Python version's formats: HAProxy's httplog, httpslog and tcplog.
        builtin("HAProxy HTTP", &format!("{HAPROXY_START}{HAPROXY_HTTP}"), 10),
        builtin("HAProxy HTTPS", &format!("{HAPROXY_START}{HAPROXY_HTTP}{HAPROXY_TLS}"), 10),
        // Both kinds of line in one log (a router with TLS passthrough
        // routes).  It has the columns of an HTTP line, one point under
        // "HAProxy HTTP", so that one names a log of HTTP lines alone.
        builtin("HAProxy", &format!("{HAPROXY_START}{HAPROXY_ANY}"), 9),
        // "HAProxy" has 9 more columns (18 points): this names a log of TCP
        // lines alone, and "HAProxy" one with any HTTP line in it.
        builtin("HAProxy TCP", &format!("{HAPROXY_START}{HAPROXY_TCP}"), 28),
    ]
});

/// An optional syslog prefix (only its host is kept: the line has its own
/// time), then the client, accept time, frontend, backend and server.  A
/// collector may put tabs between the fields of the prefix, a second host
/// (OpenShift's router), and drop the brackets of the accept time.
const HAPROXY_START: &str = concat!(
    r"(?:<\d+>)?(?:(?:1 )?(?:[A-Z][a-z]{2} [ \d]\d \d{2}:\d{2}:\d{2}|\d{4}-\d{2}-\d{2}T\S+)\s+",
    r"(?:(?P<host>\S+)\s+(?:\S+\s+)??)??[^\s\[:]+(?:\[\d+\]:| \S+ \S+ -)\s+)?",
    r"(?P<client_ip>\S+):(?P<client_port>\d+)\s+",
    r"\[?(?P<timestamp>[^\]\s]+)\]?\s+",
    r"(?P<frontend>\S+) (?P<backend>[^\s/]+)/(?P<server>\S+) ",
);

/// Times are in ms, -1 when that stage was never reached. `+` marks a value
/// logged before the end (`option logasap`).
const HAPROXY_HTTP: &str = concat!(
    r"(?P<request_ms>-?\d+)/(?P<queue_ms>-?\d+)/(?P<connect_ms>-?\d+)/(?P<response_ms>-?\d+)/(?P<total_ms>[+-]?\d+) ",
    r"(?P<status>-?\d+) (?P<bytes>\+?\d+) (?P<request_cookie>\S+) (?P<response_cookie>\S+) ",
    r"(?P<term_state>\S{4}) (?P<conns>\d+/\d+/\d+/\d+/\+?\d+) (?P<queues>\d+/\d+) ",
    r"(?:(?P<captured_headers>\{.*\}) )?",
    r#""(?P<method>[^" ]+)(?: (?P<path>[^"]*?)(?: (?P<protocol>HTTP/[^" ]+))?)?(?:"|$)"#,
);

const HAPROXY_TLS: &str = concat!(
    r" (?P<tls_errors>[^\s/]+/[^\s/]+/[^\s/]+/[^\s/]+/[^\s/]+) ",
    r"(?P<sni>[^\s/]+)/(?P<tls_version>[^\s/]+)/(?P<tls_cipher>\S+)",
);

const HAPROXY_TCP: &str = concat!(
    r"(?P<queue_ms>-?\d+)/(?P<connect_ms>-?\d+)/(?P<total_ms>[+-]?\d+) (?P<bytes>\+?\d+) ",
    r"(?P<term_state>\S{2}) (?P<conns>\d+/\d+/\d+/\d+/\+?\d+) (?P<queues>\d+/\d+)",
);

/// An HTTP line or a TCP line: what only HTTP has is optional.
const HAPROXY_ANY: &str = concat!(
    r"(?:(?P<request_ms>-?\d+)/)?(?P<queue_ms>-?\d+)/(?P<connect_ms>-?\d+)/(?:(?P<response_ms>-?\d+)/)?(?P<total_ms>[+-]?\d+) ",
    r"(?:(?P<status>-?\d+) )?(?P<bytes>\+?\d+) (?:(?P<request_cookie>\S+) (?P<response_cookie>\S+) )?",
    r"(?P<term_state>\S{4}|\S{2}) (?P<conns>\d+/\d+/\d+/\d+/\+?\d+) (?P<queues>\d+/\d+)",
    r#"(?: (?:(?P<captured_headers>\{.*\}) )?"(?P<method>[^" ]+)(?: (?P<path>[^"]*?)(?: (?P<protocol>HTTP/[^" ]+))?)?(?:"|$))?"#,
);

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

/// What the `d` prompt reads as a delimiter, even if a format has that name.
pub fn is_delimiter_word(s: &str) -> bool {
    matches!(s, "json" | "kv") || crate::suggest::DELIMITER_OPTIONS.contains(&s)
}

/// The saved or built-in format called `name`.
pub fn by_name(name: &str) -> Option<LogFormat> {
    if is_delimiter_word(name) {
        return None;
    }
    load_custom_formats().iter().chain(LOG_FORMATS.iter()).find(|f| f.name.eq_ignore_ascii_case(name)).cloned()
}

/// The share of the non-blank lines that `fmt` matches.
pub fn matched<S: AsRef<str>>(fmt: &LogFormat, sample: &[S]) -> f64 {
    let lines: Vec<&str> = sample.iter().map(|s| s.as_ref()).filter(|l| !py_strip(l).is_empty()).collect();
    if lines.is_empty() { 0.0 } else { match_ratio(fmt, &lines) }
}

/// Whether the lines read better as the table `inferred` makes of them than
/// as `fmt`.  A broad pattern such as `(\S+) (\S+) (.*)` matches nearly any
/// line with two spaces in it, rows of a CSV included.  The table wins when
/// the pattern's groups run across its fields, or when it has a header row
/// and more columns than the pattern has.
pub fn table_fits_better(fmt: &LogFormat, sample: &[&str], inferred: &Delimiter) -> bool {
    let comma = matches!(inferred, Delimiter::Str(s) if s == ",");
    if comma && runs_across_fields(fmt, sample) {
        return true;
    }
    // the guessed pattern splits on spaces, so it leaves `a, b, c` its commas
    if comma && fmt.name == AUTO_DETECTED && keeps_commas(fmt, sample) {
        let (share, columns) = even_columns(sample, inferred);
        if share >= 0.8 && columns > 2 {
            return true;
        }
    }
    (comma || inferred.is_space())
        && header_columns(sample, inferred).is_some_and(|n| n > fmt.group_count())
}

/// Whether, in most lines `fmt` matches, a group before the last one holds a
/// comma that separates fields.  The last group is usually the message, where
/// commas (in JSON, say) mean nothing; `10:00:00,123` and `KHTML, like Gecko`
/// hold no separators either.
fn runs_across_fields(fmt: &LogFormat, sample: &[&str]) -> bool {
    static SEPARATOR: LazyLock<fancy_regex::Regex> = LazyLock::new(|| {
        fancy_regex::Regex::new(r"(?<!\d),(?!\s|$)|,(?!\s|$|\d{3}(?!\d))").unwrap()
    });
    let (mut matched, mut across) = (0, 0);
    for line in sample.iter().filter(|l| !py_strip(l).is_empty()) {
        let Some(c) = fmt.captures(line) else { continue };
        matched += 1;
        let groups: Vec<_> = c.iter().skip(1).flatten().collect();
        let end = groups.iter().map(|m| m.end()).max().unwrap_or(0);
        across += groups.iter().any(|m| m.end() < end && SEPARATOR.is_match(m.as_str()).unwrap_or(false)) as usize;
    }
    across * 2 > matched
}

/// Whether, in most lines `fmt` matches, a group before the last one ends in a comma.
fn keeps_commas(fmt: &LogFormat, sample: &[&str]) -> bool {
    let (mut matched, mut kept) = (0, 0);
    for line in sample.iter().filter(|l| !py_strip(l).is_empty()) {
        let Some(c) = fmt.captures(line) else { continue };
        matched += 1;
        let groups: Vec<_> = c.iter().skip(1).flatten().collect();
        kept += groups.iter().rev().skip(1).any(|m| m.as_str().ends_with(',')) as usize;
    }
    kept * 2 > matched
}

/// The usual number of columns `d` splits the lines into, when more than one,
/// and the share of the lines that have it.
pub fn even_columns(sample: &[&str], d: &Delimiter) -> (f64, usize) {
    if matches!(d, Delimiter::Kv) {
        // the pairs need not be the same in each line: the lines with two
        // or more, and every key a column
        let lines: Vec<&str> = sample.iter().copied().filter(|l| !py_strip(l).is_empty()).collect();
        let pairs = |l: &str| {
            let mut n = 0;
            crate::buffer::kv_pairs(l, |_, _| n += 1);
            n
        };
        let with = lines.iter().filter(|l| pairs(l) > 1).count();
        let share = if lines.is_empty() { 0.0 } else { with as f64 / lines.len() as f64 };
        return (share, if with > 0 { crate::buffer::kv_keys(lines).len() } else { 0 });
    }
    let mut sp = crate::delimiter::Splitter::new(d.clone());
    (sp.column_positions, sp.max_fields) = crate::delimiter::detect_space_splitting_strategy(sample, d);
    sp.bordered = crate::delimiter::bordered(sample, d);
    if sp.max_fields > 0 && sp.column_positions.is_none() {
        // under a header the last column takes the rest: as many columns as
        // it names.  A first line of words is none, or any log would do.
        let first = sample.iter().find(|l| !py_strip(l).is_empty()).and_then(|l| sp.split(l));
        if let Some(h) = first.filter(|h| h.iter().enumerate().all(|(i, c)| is_column_name(c, i == 0))) {
            let distinct = h.iter().collect::<std::collections::HashSet<_>>().len() == h.len();
            if distinct {
                sp.max_fields = h.len();
            }
        }
    }
    let mut lines = 0;
    let mut widths = std::collections::BTreeMap::<usize, usize>::new();
    // the lines drawn in a table are no rows of it, whatever splits them
    for l in sample.iter().filter(|l| !py_strip(l).is_empty() && !crate::delimiter::border_rule(l)) {
        lines += 1;
        let n = match d {
            Delimiter::Json => matches!(crate::pyfmt::json_loads(l), Ok(Value::Object(_))) as usize * 2,
            _ => sp.split(l).map_or(0, |c| c.len()),
        };
        if n > 1 {
            *widths.entry(n).or_default() += 1;
        }
    }
    widths.iter().max_by_key(|(_, k)| **k).map_or((0.0, 0), |(&n, &k)| (k as f64 / lines as f64, n))
}

/// The number of columns, if the lines are a table under a header row: rows
/// of the same width, below distinct names that never come back as values.
pub fn header_columns(sample: &[&str], d: &Delimiter) -> Option<usize> {
    let rule = crate::delimiter::border_rule;
    let lines: Vec<&str> = sample.iter().copied().filter(|l| !py_strip(l).is_empty() && !rule(l)).collect();
    let first = crate::delimiter::find_header_index(&lines, d, 0);
    let mut sp = crate::delimiter::Splitter::new(d.clone());
    sp.bordered = crate::delimiter::bordered(sample, d);
    let mut rows = lines[first..].iter().filter_map(|l| sp.split(l));
    let header = rows.next()?;
    let rows: Vec<_> = rows.collect();
    let n = header.len();
    let same = rows.iter().filter(|r| r.len() == n).count();
    if n < 3 || rows.is_empty() || same * 5 < rows.len() * 4 {
        return None;
    }
    let distinct = header.iter().collect::<std::collections::HashSet<_>>().len() == n;
    let named = header.iter().enumerate().all(|(i, c)| is_column_name(c, i == 0));
    let repeated = rows.iter().any(|r| r.iter().zip(&header).any(|(v, h)| !h.is_empty() && v == h));
    (distinct && named && !repeated).then_some(n)
}

/// `id`, `First Name`, `Price (USD)`, a year, or the empty name pandas gives
/// an index; not a timestamp, `[main]`, `key=value` or JSON.
pub(crate) fn is_column_name(cell: &str, first: bool) -> bool {
    let Some(c) = cell.chars().next() else { return true };
    let number = cell.chars().all(|c| c.is_ascii_digit());
    (c.is_alphabetic() || matches!(c, '_' | '#' | '%' | '$') || (number && !first))
        && !cell.contains(['[', ']', '{', '}', '=', ':', '"'])
}

/// The on-load check (`_try_auto_detect_log_format`), as an
/// [`crate::ingest::LogDetector`]: apply the top named format, or what a
/// container tool put in front of the lines, or the inferred format when it
/// is the only candidate; otherwise hint at `P`.
pub fn on_load_detector(sample: &[&str], inferred: &Delimiter) -> crate::ingest::LogDetection {
    use crate::ingest::LogDetection;
    let mut c = if matches!(inferred, Delimiter::Space) {
        // Logs with the same number of words in every line (access logs, say)
        // look space-separated.  Only formats strict enough not to match
        // plain columns may take them.
        let mut c = detect_log_formats_with(&[], sample, 0.6);
        c.retain(|(f, _)| f.priority >= 5.0);
        c
    } else {
        detect_with_inferred(sample, 0.8)
    };
    c.retain(|(f, _)| !table_fits_better(f, sample, inferred));
    // No format reads the whole lines.  A pod and a container in front of
    // each says more than a pattern guessed from the shapes of the words.
    if c.first().is_none_or(|(f, _)| f.name == AUTO_DETECTED)
        && let Some(f) = crate::wrappers::on_load(sample, &load_custom_formats(), crate::layout::format_kind)
        && !table_fits_better(&f, sample, inferred)
    {
        return LogDetection::Apply { pattern: f.pattern, name: Some(f.name) };
    }
    let Some((best, _)) = c.first() else { return LogDetection::None };
    if best.name != AUTO_DETECTED || c.len() == 1 {
        let name = (best.name != AUTO_DETECTED).then(|| best.name.clone());
        LogDetection::Apply { pattern: best.pattern.clone(), name }
    } else {
        LogDetection::Hint(c.len())
    }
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

/// `_classify_position`: a ≥70% vote (ties → first inserted), else a shared
/// non-trivial shape → `(\S+, field)`, else None.  (Python named such a
/// column `field_` and a hash of the shape; [`build_named_regex`] numbers
/// the ones that share a name, so these come out as `field1`, `field2`.)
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
        return Some((r"\S+".to_string(), "field".to_string()));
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
        assert_eq!(LOG_FORMATS.len(), 23);
        assert_eq!(LOG_FORMATS[0].name, "Apache/nginx Combined");
        assert_eq!(LOG_FORMATS[18].name, "Python Logging Dash");
        assert_eq!(
            LOG_FORMATS[0].column_names(),
            ["ip", "user", "timestamp", "method", "path", "protocol", "status", "size", "referer", "useragent"]
        );
    }

    /// The patterns are compiled when a line needs them, so nothing else
    /// says that each of them compiles, in the form for ASCII lines too.
    #[test]
    fn builtins_compile_in_both_forms() {
        for f in LOG_FORMATS.iter() {
            assert!(f.compiled.full().is_some(), "{}", f.name);
            assert!(f.compiled.ascii_form().is_some(), "{}", f.name);
            assert!(f.group_count() > 0, "{}", f.name);
        }
    }

    #[test]
    fn ascii_classes_are_written_out() {
        assert_eq!(ascii_classes(r"\w+ \d{3}\s"), r"[0-9A-Za-z_]+ [0-9]{3}[\t\n\x0B\x0C\r\x20]");
        assert_eq!(ascii_classes(r"[\w.-]+ [^\s\]]"), r"[0-9A-Za-z_.-]+ [^\t\n\x0B\x0C\r\x20\]]");
        // not these: a backslash and a letter, the other classes, a `]` first
        assert_eq!(ascii_classes(r"\\w \W\D\S \[\d\] []\d]"), r"\\w \W\D\S \[[0-9]\] []0-9]");
        assert_eq!(ascii_classes(r"[^]\w]\w"), r"[^]0-9A-Za-z_][0-9A-Za-z_]");
    }

    /// The form for ASCII lines reads every such line as the full form does:
    /// each format on each line of the files here.
    #[test]
    fn an_ascii_line_is_read_the_same_by_both_forms() {
        let root = env!("CARGO_MANIFEST_DIR");
        let mut custom = vec![
            LogFormat::new("words", r"(?P<a>\w+)\s+(?P<b>[\w.-]+)\s(?P<rest>.*)", 0.0).unwrap(),
            LogFormat::new("fold", r"(?i)(?P<a>[a-f\d]+)\W+(?P<b>\D*)\b(?P<c>\S*)", 0.0).unwrap(),
        ];
        custom.extend(LOG_FORMATS.iter().cloned());
        let (mut lines, mut matched) = (0, 0);
        for dir in ["tests/golden/inputs", "example_data"] {
            for e in std::fs::read_dir(format!("{root}/{dir}")).unwrap() {
                let path = e.unwrap().path();
                if path.metadata().unwrap().len() > 1 << 20 {
                    continue;
                }
                let Ok(text) = std::fs::read_to_string(&path) else { continue };
                for line in text.lines().filter(|l| l.is_ascii()).take(300) {
                    lines += 1;
                    for f in &custom {
                        let cells = |r: &fancy_regex::Regex| {
                            r.captures(line).unwrap().map(|c| {
                                c.iter().map(|m| m.map(|m| (m.start(), m.end()))).collect::<Vec<_>>()
                            })
                        };
                        let full = cells(f.compiled.full().unwrap());
                        assert_eq!(cells(f.compiled.ascii_form().unwrap()), full, "{}: {line}", f.name);
                        matched += full.is_some() as usize;
                    }
                }
            }
        }
        // the files in git alone give some 1,700 lines
        assert!(lines > 1000 && matched > 1000, "{lines} lines, {matched} matched");
    }

    /// A pattern with comments is not rewritten: a `[` in a comment would
    /// be taken for the start of a class, and the `\d` after it for a part of it.
    #[test]
    fn a_pattern_with_comments_keeps_its_full_form() {
        let f = LogFormat::new("verbose", "(?x) (?P<a>\\w+) # [ the word\n \\x20 (?P<n>\\d+)", 0.0).unwrap();
        assert!(f.compiled.ascii_form().is_none());
        assert_eq!(&f.captures("up 12").unwrap()["n"], "12");
        assert!(!f.is_match("up -"));
        for (src, verbose) in [("(?x)a", true), ("(?ix: a )", true), ("(?P<x>a)", false), ("(?i)x", false), ("(?:x)", false)] {
            assert_eq!(is_verbose(src), verbose, "{src}");
        }
    }

    /// A line with other letters is read by the full form.
    #[test]
    fn a_line_with_other_letters_is_read_by_the_full_form() {
        let f = LogFormat::new("words", r"(?P<a>\w+) (?P<n>\d+)", 0.0).unwrap();
        assert!(f.is_match("cafe 12") && f.is_match("café 12") && f.is_match("ناب ٣"));
        assert!(!f.is_match("café -"));
        let c = f.captures("München 80331").unwrap();
        assert_eq!((&c["a"], &c["n"]), ("München", "80331"));
        assert_eq!(f.column_names(), ["a", "n"]);
    }

    #[test]
    fn detects_apache_combined() {
        let l = r#"127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] "GET /apache_pb.gif HTTP/1.0" 200 2326 "http://x/" "Mozilla/4.08""#;
        let c = detect_log_formats_with(&[], &[l, l, ""], 0.6);
        assert_eq!(names(&c), ["Apache/nginx Combined", "Apache/nginx Common"]);
        assert_eq!(c[0].1, 100.0 + 20.0 + 10.0);
    }

    #[test]
    fn haproxy() {
        let cell = |line: &str, col: &str| {
            let best = detect_log_formats_with(&[], &[line], 0.6)[0].0.clone();
            let caps = best.captures(line).unwrap();
            (best.name, caps.name(col).map_or(String::new(), |m| m.as_str().to_string()))
        };
        let http = r#"10.0.1.2:33317 [06/Feb/2009:12:14:14.655] http-in static/srv1 10/0/30/69/109 200 2750 - - ---- 1/1/1/1/0 0/0 {1wt.eu} {} "GET /index.html HTTP/1.1""#;
        let is = |n: &str, v: &str| (n.to_string(), v.to_string());
        // straight from stdout, and behind each kind of syslog prefix
        assert_eq!(cell(http, "host"), is("HAProxy HTTP", ""));
        for (prefix, host) in [
            ("Feb  6 12:14:14 lb1 haproxy[14389]: ", "lb1"),
            ("2009-02-06T12:14:14+00:00 lb1 haproxy[14389]: ", "lb1"),
            ("<134>1 2009-02-06T12:14:14Z lb1 haproxy 14389 - - ", "lb1"),
            ("<134>Feb  6 12:14:14 haproxy[14389]: ", ""),
        ] {
            let line = format!("{prefix}{http}");
            assert_eq!(cell(&line, "host"), is("HAProxy HTTP", host), "{prefix}");
            assert_eq!(cell(&line, "client_ip").1, "10.0.1.2", "{prefix}");
        }
        for (col, want) in [
            ("backend", "static"), ("server", "srv1"), ("total_ms", "109"), ("status", "200"),
            ("captured_headers", "{1wt.eu} {}"), ("path", "/index.html"), ("protocol", "HTTP/1.1"),
        ] {
            assert_eq!(cell(http, col).1, want, "{col}");
        }
        let bad = r#"2001:db8::1:33317 [06/Feb/2009:12:14:14.655] https-in~ https-in/<NOSRV> -1/-1/-1/-1/+50001 408 +212 - - cR-- 2/2/0/0/+1 0/0 "<BADREQ>""#;
        assert_eq!(cell(bad, "method"), is("HAProxy HTTP", "<BADREQ>"));
        assert_eq!(cell(bad, "client_ip").1, "2001:db8::1");
        assert_eq!(cell(bad, "server").1, "<NOSRV>");
        let tls = format!("{http} 0/0000000000000000/0/0/0 1wt.eu/TLSv1.3/TLS_AES_256_GCM_SHA384");
        assert_eq!(cell(&tls, "tls_version"), is("HAProxy HTTPS", "TLSv1.3"));
        let tcp = "Feb  6 12:12:56 lb1 haproxy[14387]: 10.0.1.2:33313 [06/Feb/2009:12:12:51.443] fnt bck/srv1 0/0/5007 212 -- 0/0/0/0/3 0/0";
        assert_eq!(cell(tcp, "total_ms"), is("HAProxy TCP", "5007"));

        // a collector's prefix: tabs, the host twice, the accept time unbracketed
        let tabbed = |rest: &str| {
            let rest = rest.replacen(" [", "\t", 1).replacen("] ", "\t", 1);
            format!("2009-02-06T12:14:14.000000+00:00\tlb1\tlb1\thaproxy[14389]:\t{rest}")
        };
        let tcp = "10.0.1.2:33313 [06/Feb/2009:12:12:51.443] fnt bck/srv1 0/0/5007 212 -- 0/0/0/0/3 0/0";
        let (h, t) = (tabbed(http), tabbed(tcp));
        assert_eq!(cell(&h, "host"), is("HAProxy HTTP", "lb1"));
        assert_eq!(cell(&h, "timestamp").1, "06/Feb/2009:12:14:14.655");
        assert_eq!(cell(&h, "path").1, "/index.html");
        assert_eq!(cell(&t, "total_ms"), is("HAProxy TCP", "5007"));
        // HTTP and TCP lines in one log
        let mixed = [h.as_str(), t.as_str(), h.as_str()];
        let best = detect_log_formats_with(&[], &mixed, 0.6)[0].0.clone();
        assert_eq!(best.name, "HAProxy");
        let at = |l: &str, col: &str| best.captures(l).unwrap().name(col).map_or("", |m| m.as_str()).to_string();
        assert_eq!((at(&h, "response_ms"), at(&h, "status"), at(&h, "method")), ("69".into(), "200".into(), "GET".into()));
        assert_eq!((at(&t, "queue_ms"), at(&t, "connect_ms"), at(&t, "total_ms")), ("0".into(), "0".into(), "5007".into()));
        assert_eq!((at(&t, "response_ms"), at(&t, "status"), at(&t, "bytes"), at(&t, "term_state")), ("".into(), "".into(), "212".into(), "--".into()));
        // and on load, where the tabs would make it a TSV
        let inferred = crate::delimiter::infer_delimiter(&mixed);
        assert!(matches!(
            on_load_detector(&mixed, &inferred),
            crate::ingest::LogDetection::Apply { name: Some(n), .. } if n == "HAProxy"
        ));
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

    /// What the on-load check would apply, given one saved format.
    fn on_load(pattern: &str, lines: &[String]) -> bool {
        let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
        let d = crate::delimiter::infer_delimiter(&lines);
        let f = LogFormat::new("mine", pattern, 100.0).unwrap();
        assert!(matched(&f, &lines) >= 0.6, "the format must be a candidate");
        !table_fits_better(&f, &lines, &d)
    }

    const BROAD: &str = r"(?P<pod>\S+)\s+(?P<container>\S+)\s+(?P<rest>.*)";

    fn wide_csv(header: bool) -> Vec<String> {
        let head = (0..21).map(|i| format!("col_{i}")).collect::<Vec<_>>().join(",");
        let row = |r: usize| (0..21).map(|i| if i % 4 == 1 { format!("Ann Lee {r}") } else { format!("v{r}{i}") }).collect::<Vec<_>>().join(",");
        header.then_some(head).into_iter().chain((0..9).map(row)).collect()
    }

    #[test]
    fn a_broad_saved_format_does_not_take_a_csv() {
        assert!(!on_load(BROAD, &wide_csv(true)));
        assert!(!on_load(BROAD, &wide_csv(false)));
        // spaces only inside the first field: just the header tells
        let mut v = vec!["name,age,city,team".to_string()];
        v.extend((0..9).map(|i| format!("Ann B C{i},{i},Oslo,red")));
        assert!(!on_load(BROAD, &v));
        let mut v = vec!["NAME         READY   STATUS    RESTARTS".to_string()];
        v.extend((0..9).map(|i| format!("web-{i}        1/1     Running   {i}")));
        assert!(!on_load(BROAD, &v));
    }

    #[test]
    fn a_csv_full_of_words_is_a_csv() {
        let mut v = vec!["full name,home address,job title".to_string()];
        v.extend((0..9).map(|i| format!("Ann Lee,{i} Main St Oslo Norway,head of very many things")));
        let lines: Vec<&str> = v.iter().map(String::as_str).collect();
        assert_eq!(crate::delimiter::infer_delimiter(&lines).label(), ",");
        assert_eq!(crate::delimiter::infer_delimiter(&lines[1..]).label(), "' '");
    }

    #[test]
    fn a_saved_format_still_takes_its_logs() {
        let json = |i| format!(r#"web-{i} nginx {{"level":"info","status":20{i},"path":"/a","ms":{i}}}"#);
        assert!(on_load(BROAD, &(0..9).map(json).collect::<Vec<_>>()));
        assert!(on_load(BROAD, &(0..9).map(|i| format!("web-{i} nginx started a{i},b,c,d")).collect::<Vec<_>>()));
        let dash = r"(?P<time>\S+ \S+) - (?P<logger>\S+) - (?P<message>.*)";
        assert!(on_load(dash, &(0..9).map(|i| format!("2026-01-01 10:00:0{i},123 - app - a, b, c, d")).collect::<Vec<_>>()));
        // a pattern written for the CSV itself
        let own = r"(?P<a>[^,]*),(?P<b>[^,]*),(?P<c>[^,]*)";
        assert!(on_load(own, &["id,name,team".into(), "1,Ann,red".into(), "2,Bo,blue".into()]));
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

    /// What a built-in format reads from a line of its kind.
    #[test]
    fn each_builtin_reads_its_own_lines() {
        let cases: &[(&str, &str, &[(&str, &str)])] = &[
            (
                "Apache/nginx Common",
                r#"127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] "GET /apache_pb.gif HTTP/1.0" 200 2326"#,
                &[("ip", "127.0.0.1"), ("user", "frank"), ("method", "GET"), ("status", "200"), ("size", "2326")],
            ),
            (
                "Syslog (RFC 5424)",
                "<165>1 2023-08-24T05:14:15.000003-07:00 myhost myapp 1234 ID47 - This is a message",
                &[("priority", "165"), ("version", "1"), ("host", "myhost"), ("app", "myapp"), ("message", "This is a message")],
            ),
            (
                "NGINX Error",
                "2024/01/15 14:23:01 [error] 12345#0: *67890 upstream timed out",
                &[("level", "error"), ("pid", "12345"), ("tid", "0")],
            ),
            (
                "AWS CloudWatch/Lambda",
                "2024-01-15T14:23:01.123Z\td4c3b2a1-e5f6-7890-abcd-ef1234567890\tINFO\tProcessing request",
                &[("level", "INFO"), ("request_id", "d4c3b2a1-e5f6-7890-abcd-ef1234567890"), ("message", "Processing request")],
            ),
            (
                "Syslog (RFC 3164)",
                "Jan  5 14:23:01 myhost sshd[12345]: Accepted publickey for user",
                &[("host", "myhost"), ("process", "sshd"), ("pid", "12345"), ("message", "Accepted publickey for user")],
            ),
            (
                "Syslog (RFC 3164)",
                "Jan  5 14:23:01 myhost kernel: some kernel message",
                &[("process", "kernel"), ("pid", ""), ("message", "some kernel message")],
            ),
            (
                "ISO 8601 + Level + Logger",
                "2024-01-15 14:23:01,123 INFO com.example.Main Starting application",
                &[("level", "INFO"), ("logger", "com.example.Main"), ("message", "Starting application")],
            ),
            (
                "ISO 8601 + Level",
                "2024-01-15T14:23:01 INFO Server started on port 8080",
                &[("level", "INFO"), ("message", "Server started on port 8080")],
            ),
            (
                "Bracket Timestamp + Level",
                "[2024-01-15 14:23:01] [INFO] Application started",
                &[("level", "INFO"), ("message", "Application started")],
            ),
            (
                "Spring Boot / Logback",
                "2024-01-15T14:23:01.123+00:00  INFO 12345 --- [main] c.e.demo.MyApp                : Starting MyApp",
                &[("level", "INFO"), ("pid", "12345"), ("thread", "main"), ("logger", "c.e.demo.MyApp"), ("message", "Starting MyApp")],
            ),
            (
                "Spring Boot / Logback",
                "2024-01-15T14:23:01.123+00:00  INFO 12345 --- [           main] c.e.demo.MyApp : Starting MyApp",
                &[("thread", "main"), ("message", "Starting MyApp")],
            ),
            (
                "Go Log",
                "2024/01/15 14:23:01 Starting server on :8080",
                &[("timestamp", "2024/01/15 14:23:01"), ("message", "Starting server on :8080")],
            ),
            (
                "Logrus / slog Text",
                r#"time="2024-01-15T14:23:01Z" level=info msg="Server started" port=8080"#,
                &[("level", "info"), ("message", "Server started")],
            ),
            ("Elixir Logger", "14:23:01.123 [info] Running MyApp.Endpoint", &[("level", "info"), ("message", "Running MyApp.Endpoint")]),
            ("Elixir Logger", "2024-01-15 14:23:01.123 [warning] Something happened", &[("level", "warning"), ("message", "Something happened")]),
            (
                "Ruby/Rails Logger",
                "I, [2024-01-15T14:23:01.123456 #12345]  INFO -- app: Started GET /users",
                &[("severity_char", "I"), ("pid", "12345"), ("level", "INFO"), ("progname", "app"), ("message", "Started GET /users")],
            ),
            (
                "Laravel / Monolog",
                r#"[2024-01-15 14:23:01] production.ERROR: Something failed {"exception":"RuntimeException"} []"#,
                &[("channel", "production"), ("level", "ERROR")],
            ),
            (
                "Rust env_logger",
                "[2024-01-15T14:23:01Z INFO  myapp::server] Listening on 0.0.0.0:8080",
                &[("level", "INFO"), ("target", "myapp::server"), ("message", "Listening on 0.0.0.0:8080")],
            ),
            (
                ".NET Core Logger",
                "info: Microsoft.Hosting.Lifetime[14] Now listening on: https://localhost:5001",
                &[("level", "info"), ("category", "Microsoft.Hosting.Lifetime"), ("event_id", "14")],
            ),
            (
                "Python Logging Default",
                "WARNING:root:some warning message",
                &[("level", "WARNING"), ("logger", "root"), ("message", "some warning message")],
            ),
            (
                "Python Logging Dash",
                "2024-01-15 14:23:01,123 - myapp.module - INFO - Processing request",
                &[("level", "INFO"), ("logger", "myapp.module"), ("message", "Processing request")],
            ),
        ];
        for (name, line, want) in cases {
            let f = LOG_FORMATS.iter().find(|f| f.name == *name).unwrap_or_else(|| panic!("no format {name}"));
            let caps = f.captures(line).unwrap_or_else(|| panic!("{name} does not match {line}"));
            for (group, value) in *want {
                let got = caps.name(group).map_or("", |m| m.as_str().trim());
                assert_eq!(got, *value, "{name}: {group} of {line}");
            }
        }
        // every format has a line here, but the ones of the tests above
        let covered: std::collections::HashSet<&str> = cases.iter().map(|c| c.0).collect();
        let left: Vec<&str> =
            LOG_FORMATS.iter().map(|f| f.name.as_str()).filter(|n| !covered.contains(n) && !n.starts_with("HAProxy")).collect();
        assert_eq!(left, ["Apache/nginx Combined"]);
    }

    /// Which format a few lines of each kind are taken for.
    #[test]
    fn a_sample_is_taken_for_its_format() {
        let top = |lines: &[&str]| detect_log_formats_with(&[], lines, 0.6).first().map(|(f, _)| f.name.clone()).unwrap_or_default();
        let samples: &[(&str, &[&str])] = &[
            (
                "Syslog (RFC 3164)",
                &[
                    "Jan  5 14:23:01 myhost sshd[12345]: Accepted publickey",
                    "Jan  5 14:23:02 myhost sshd[12345]: pam_unix session opened",
                    "Jan  5 14:23:03 myhost cron[999]: (root) CMD (/usr/bin/foo)",
                    "Jan  5 14:24:00 myhost kernel: some kernel message",
                ],
            ),
            (
                "Syslog (RFC 5424)",
                &[
                    "<165>1 2023-08-24T05:14:15.000003-07:00 myhost myapp 1234 ID47 - one",
                    "<165>1 2023-08-24T05:14:16.000003-07:00 myhost myapp 1234 ID48 - two",
                    "<34>1 2023-08-24T05:14:17.000003-07:00 myhost su - ID49 - three",
                ],
            ),
            (
                "Apache/nginx Combined",
                &[
                    r#"93.180.71.3 - - [17/May/2015:08:05:32 +0000] "GET /downloads/product_1 HTTP/1.1" 304 0 "-" "Debian APT-HTTP/1.3""#,
                    r#"93.180.71.3 - - [17/May/2015:08:05:23 +0000] "GET /downloads/product_2 HTTP/1.1" 200 490 "-" "Debian APT-HTTP/1.3""#,
                    r#"80.91.33.133 - - [17/May/2015:08:05:24 +0000] "GET /downloads/product_1 HTTP/1.1" 304 0 "-" "Debian APT-HTTP/1.3""#,
                ],
            ),
            (
                "Apache/nginx Common",
                &[
                    r#"127.0.0.1 - frank [10/Oct/2000:13:55:36 -0700] "GET /a.gif HTTP/1.0" 200 2326"#,
                    r#"127.0.0.1 - - [10/Oct/2000:13:55:37 -0700] "GET /b.gif HTTP/1.0" 404 0"#,
                    r#"127.0.0.2 - - [10/Oct/2000:13:55:38 -0700] "POST /c HTTP/1.0" 500 12"#,
                ],
            ),
            (
                "NGINX Error",
                &[
                    "2024/01/15 14:23:01 [error] 12345#0: *67890 upstream timed out",
                    "2024/01/15 14:23:02 [warn] 12345#0: *67891 buffered to a temporary file",
                    "2024/01/15 14:23:03 [error] 12346#1: *67892 connect() failed",
                ],
            ),
            (
                "AWS CloudWatch/Lambda",
                &[
                    "2024-01-15T14:23:01.123Z\td4c3b2a1-e5f6-7890-abcd-ef1234567890\tINFO\tProcessing request",
                    "2024-01-15T14:23:02.456Z\ta1b2c3d4-e5f6-7890-abcd-ef1234567890\tDEBUG\tLoading config",
                    "2024-01-15T14:23:03.789Z\tb2c3d4e5-f6a7-8901-bcde-f12345678901\tWARN\tSlow query detected",
                ],
            ),
            (
                "ISO 8601 + Level",
                &["2024-01-15T14:23:01 INFO Server started", "2024-01-15T14:23:02 DEBUG Loading config", "2024-01-15T14:23:03 WARN Low memory"],
            ),
            (
                "ISO 8601 + Level + Logger",
                &[
                    "2024-01-15 14:23:01,123 INFO com.example.Main Starting application",
                    "2024-01-15 14:23:02,456 DEBUG com.example.DB Loading config",
                    "2024-01-15 14:23:03,789 WARN com.example.Cache Memory low",
                ],
            ),
            (
                "Bracket Timestamp + Level",
                &[
                    "[2024-01-15 14:23:01] [INFO] Application started",
                    "[2024-01-15 14:23:02] [DEBUG] Loading modules",
                    "[2024-01-15 14:23:03] [ERROR] Worker died",
                ],
            ),
            (
                "Go Log",
                &["2024/01/15 14:23:01 Starting server on :8080", "2024/01/15 14:23:02 Listening", "2024/01/15 14:23:03 Shutting down"],
            ),
            (
                "Logrus / slog Text",
                &[
                    r#"time="2024-01-15T14:23:01Z" level=info msg="Server started" port=8080"#,
                    r#"time="2024-01-15T14:23:02Z" level=warning msg="Slow request" ms=900"#,
                    r#"time="2024-01-15T14:23:03Z" level=error msg="Request failed""#,
                ],
            ),
            (
                "Elixir Logger",
                &["14:23:01.123 [info] Running MyApp.Endpoint", "14:23:01.456 [debug] Processing with PageController", "14:23:02.001 [error] Timed out"],
            ),
            (
                "Ruby/Rails Logger",
                &[
                    "I, [2024-01-15T14:23:01.123456 #12345]  INFO -- app: Started GET /users",
                    "I, [2024-01-15T14:23:01.234567 #12345]  INFO -- app: Processing by UsersController#index",
                    "I, [2024-01-15T14:23:01.345678 #12345]  INFO -- app: Completed 200 OK in 15ms",
                ],
            ),
            (
                "Laravel / Monolog",
                &[
                    "[2024-01-15 14:23:01] production.ERROR: Something failed {} []",
                    "[2024-01-15 14:23:02] production.INFO: Request processed {} []",
                    "[2024-01-15 14:23:03] production.WARNING: Slow query {} []",
                ],
            ),
            (
                "Rust env_logger",
                &[
                    "[2024-01-15T14:23:01Z INFO  myapp::server] Listening on 0.0.0.0:8080",
                    "[2024-01-15T14:23:01Z DEBUG myapp::db] Connected to database",
                    "[2024-01-15T14:23:02Z WARN  myapp::cache] Cache miss for key=abc",
                ],
            ),
            (
                ".NET Core Logger",
                &[
                    "info: Microsoft.Hosting.Lifetime[14] Now listening on: https://localhost:5001",
                    "info: Microsoft.Hosting.Lifetime[0] Application started",
                    "warn: Microsoft.EntityFrameworkCore[20503] Query took too long",
                ],
            ),
            (
                "Spring Boot / Logback",
                &[
                    "2024-01-15T14:23:01.123+00:00  INFO 12345 --- [main] c.e.demo.MyApp                : Starting",
                    "2024-01-15T14:23:01.456+00:00  INFO 12345 --- [main] c.e.demo.MyApp                : Started",
                    "2024-01-15T14:23:02.789+00:00 DEBUG 12345 --- [http-nio-8080-exec-1] c.e.demo.Controller : Request received",
                ],
            ),
            ("Python Logging Default", &["WARNING:root:something happened", "INFO:myapp:started", "ERROR:myapp.db:connection failed"]),
            (
                "Python Logging Dash",
                &[
                    "2024-01-15 14:23:01,123 - myapp.module - INFO - Processing request",
                    "2024-01-15 14:23:02,456 - myapp.module - DEBUG - Cache hit",
                    "2024-01-15 14:23:03,789 - myapp.db - ERROR - Connection failed",
                ],
            ),
            // no logs
            ("", &["name,age,city", "Alice,30,NYC", "Bob,25,LA"]),
            ("", &[]),
            ("", &["", "  ", ""]),
        ];
        for (want, lines) in samples {
            assert_eq!(top(lines), *want, "{lines:?}");
        }
    }

    /// Lines that are no logs may stand among the logs: up to four in ten.
    #[test]
    fn some_noise_is_allowed() {
        let sample = |logs: usize, noise: usize| -> Vec<String> {
            let logs = (0..logs).map(|i| format!("2024-01-15T14:23:0{i} INFO msg{i}"));
            logs.chain((0..noise).map(|i| format!("random noise {i}"))).collect()
        };
        let top = |s: &[String]| detect_log_formats_with(&[], s, 0.6).first().map(|(f, r)| (f.name.clone(), *r));
        let clean = top(&sample(7, 0)).unwrap();
        let noisy = top(&sample(7, 3)).unwrap();
        assert_eq!(noisy.0, "ISO 8601 + Level");
        // 7 of 10 lines: 30 less than all of them
        assert!((clean.1 - noisy.1 - 30.0).abs() < 1e-9, "{clean:?} {noisy:?}");
        assert_eq!(top(&sample(6, 4)).unwrap().0, "ISO 8601 + Level");
        assert_eq!(top(&sample(5, 4)), None);
        assert_eq!(top(&sample(2, 5)), None);
        // blank lines are not counted
        let mut blanks = sample(2, 0);
        blanks.extend(["".to_string(), "   ".to_string(), "".to_string()]);
        assert_eq!(top(&blanks).unwrap(), top(&sample(2, 0)).unwrap());
    }

    #[test]
    fn candidates_are_listed_best_first() {
        let lines = [
            "2024-01-15 14:23:01,123 INFO com.example.Main Starting application",
            "2024-01-15 14:23:02,456 DEBUG com.example.DB Loading config",
            "2024-01-15 14:23:03,789 WARN com.example.Cache Memory low",
        ];
        let c = detect_log_formats_with(&[], &lines, 0.6);
        assert_eq!(names(&c), ["ISO 8601 + Level + Logger", "ISO 8601 + Level"]);
        assert!(c.is_sorted_by(|a, b| a.1 >= b.1));
    }

    /// The group `name` of `line` under the pattern inferred from `lines`.
    fn inferred(lines: &[&str], line: &str, name: &str) -> String {
        let f = infer_log_pattern(lines).unwrap_or_else(|| panic!("nothing inferred from {lines:?}"));
        let caps = f.captures(line).unwrap_or_else(|| panic!("{} does not match {line}", f.pattern));
        caps.name(name).unwrap_or_else(|| panic!("no group {name} in {}", f.pattern)).as_str().to_string()
    }

    #[test]
    fn infer_tab_separated() {
        let s = [
            "2024-01-15T14:23:01.123Z\td4c3b2a1-e5f6-7890-abcd-ef1234567890\tINFO\tProcessing request",
            "2024-01-15T14:23:02.456Z\ta1b2c3d4-e5f6-7890-abcd-ef1234567890\tDEBUG\tLoading config",
            "2024-01-15T14:23:03.789Z\tb2c3d4e5-f6a7-8901-bcde-f12345678901\tWARN\tSlow query detected",
        ];
        assert_eq!(detect_separator(&s), "\t");
        assert_eq!(infer_log_pattern(&s).unwrap().column_names(), ["timestamp", "request_id", "level", "message"]);
        assert_eq!(inferred(&s, s[0], "timestamp"), "2024-01-15T14:23:01.123Z");
        assert_eq!(inferred(&s, s[0], "request_id"), "d4c3b2a1-e5f6-7890-abcd-ef1234567890");
        assert_eq!(inferred(&s, s[0], "level"), "INFO");
        assert_eq!(inferred(&s, s[2], "message"), "Slow query detected");
    }

    /// A message before the fields: the fields are read from the right.
    #[test]
    fn infer_pipes_with_the_message_first() {
        let s = [
            "Processing request | INFO | com.app.Server | 2026-03-15 18:14:00,950 | 10.0.0.5",
            "User logged in | DEBUG | com.app.Auth | 2026-03-15 18:14:01,123 | 10.0.0.6",
            "Database query slow | WARN | com.app.DB | 2026-03-15 18:14:02,456 | 10.0.0.7",
            "Connection refused | ERROR | com.app.Net | 2026-03-15 18:14:03,789 | 10.0.0.8",
            "Cache miss detected | INFO | com.app.Cache | 2026-03-15 18:14:04,012 | 10.0.0.9",
        ];
        assert_eq!(detect_separator(&s[..3]), " | ");
        assert_eq!(infer_log_pattern(&s).unwrap().column_names(), ["message", "level", "logger", "timestamp", "ip"]);
        assert_eq!(inferred(&s, s[0], "message"), "Processing request");
        assert_eq!(inferred(&s, s[0], "level"), "INFO");
        assert_eq!(inferred(&s, s[0], "logger"), "com.app.Server");
        assert_eq!(inferred(&s, s[0], "timestamp"), "2026-03-15 18:14:00,950");
        assert_eq!(inferred(&s, s[4], "ip"), "10.0.0.9");
    }

    /// The usual order is read from the left, with the message last.
    #[test]
    fn infer_keeps_the_message_last() {
        let s = [
            "2024-01-15 14:23:01 INFO Starting server on port 8080",
            "2024-01-15 14:23:02 DEBUG Loading configuration from /etc/app.conf",
            "2024-01-15 14:23:03 WARN Memory usage above threshold",
            "2024-01-15 14:23:04 ERROR Connection refused to database",
        ];
        assert_eq!(detect_separator(&s), " ");
        assert_eq!(inferred(&s, s[0], "message"), "Starting server on port 8080");
        assert_eq!(inferred(&s, s[0], "level"), "INFO");
        assert_eq!(inferred(&s, s[0], "timestamp"), "2024-01-15 14:23:01");
    }

    #[test]
    fn infer_names_brackets_by_what_is_in_them() {
        let s = [
            "[2024-01-15 14:23:01] INFO Application started successfully",
            "[2024-01-15 14:23:02] DEBUG Loading module configuration",
            "[2024-01-15 14:23:03] WARN Deprecated API call detected",
            "[2024-01-15 14:23:04] ERROR Unhandled exception in worker",
        ];
        assert_eq!(inferred(&s, s[0], "timestamp"), "2024-01-15 14:23:01");
        assert_eq!(inferred(&s, s[0], "level"), "INFO");
        let s = [
            "2024-01-15 14:23:01 INFO [main-thread-1] Starting application",
            "2024-01-15 14:23:02 DEBUG [pool-worker-3] Processing task",
            "2024-01-15 14:23:03 WARN [main-thread-1] High memory usage",
            "2024-01-15 14:23:04 ERROR [pool-worker-5] Task failed",
        ];
        assert_eq!(inferred(&s, s[0], "level"), "INFO");
        assert_eq!(inferred(&s, s[1], "thread"), "pool-worker-3");
        assert_eq!(inferred(&s, s[1], "message"), "Processing task");
    }

    #[test]
    fn infer_names_addresses_and_requests() {
        let s = [
            "2024-01-15 14:23:01 192.168.1.1 INFO GET /api/users 200",
            "2024-01-15 14:23:02 10.0.0.5 DEBUG GET /api/health 200",
            "2024-01-15 14:23:03 172.16.0.1 WARN POST /api/data 429",
            "2024-01-15 14:23:04 192.168.1.1 ERROR DELETE /api/old 500",
        ];
        assert_eq!(inferred(&s, s[0], "ip"), "192.168.1.1");
        assert_eq!(inferred(&s, s[2], "level"), "WARN");
        let s = [
            r#"2024-01-15 14:23:01 INFO "GET /api/users HTTP/1.1" 200"#,
            r#"2024-01-15 14:23:02 DEBUG "POST /api/data HTTP/1.1" 201"#,
            r#"2024-01-15 14:23:03 WARN "GET /api/health HTTP/1.1" 429"#,
            r#"2024-01-15 14:23:04 ERROR "DELETE /api/old HTTP/1.1" 500"#,
        ];
        assert_eq!(inferred(&s, s[0], "request"), "GET /api/users HTTP/1.1");
    }

    /// One line that is no log does not stand in the way, most of them do.
    #[test]
    fn infer_needs_most_lines_to_fit() {
        let mut s = vec!["--- Application starting ---"];
        s.extend([
            "2024-01-15 14:23:01 INFO Server started on port 8080",
            "2024-01-15 14:23:02 DEBUG Loading configuration",
            "2024-01-15 14:23:03 WARN Memory above threshold",
            "2024-01-15 14:23:04 ERROR Connection refused",
            "2024-01-15 14:23:05 INFO Request handled OK",
            "2024-01-15 14:23:06 DEBUG Processing complete",
            "2024-01-15 14:23:07 INFO Shutdown initiated",
        ]);
        assert_eq!(infer_log_pattern(&s).unwrap().column_names(), ["timestamp", "level", "message"]);
        assert_eq!(inferred(&s, s[1], "message"), "Server started on port 8080");
        let noise = ["2024-01-15 14:23:01 INFO msg1", "random noise alpha", "random noise beta", "random noise gamma", "random noise delta"];
        assert!(infer_log_pattern(&noise).is_none());
    }

    /// What `infer_log_pattern` calls each kind of token.
    #[test]
    fn infer_names_each_kind_of_token() {
        let names = |lines: &[&str]| infer_log_pattern(lines).map(|f| f.column_names()).unwrap_or_default();
        let a = [
            "<34> 2024-01-15 #101 GET /api/users 12ms user=bob 200 done here",
            "<35> 2024-01-16 #102 POST /api/data 7ms user=amy 201 made it",
            "<36> 2024-01-17 #103 GET /api/x 150ms user=cy 404 not there",
        ];
        assert_eq!(names(&a), ["priority", "date", "pid", "method", "path", "duration", "user", "status", "message"]);
        assert_eq!(inferred(&a, a[2], "duration"), "150ms");
        assert_eq!(inferred(&a, a[2], "user"), "cy");
        let b = [
            "14:23:01 [web] [INFO] [worker-1] com.app.Main started up fine",
            "14:23:02 [db] [WARN] [worker-2] com.app.Db slow query seen",
            "14:23:03 [web] [ERROR] [worker-1] com.app.Net gave up now",
        ];
        assert_eq!(names(&b), ["time", "tag", "level", "thread", "logger", "message"]);
        assert_eq!(inferred(&b, b[1], "tag"), "db");
        let c = ["I 12345 7 started the job", "W 12346 12 job is slow", "E 12347 3 job failed"];
        assert_eq!(names(&c), ["severity", "number1", "number2", "message"]);
        assert_eq!(inferred(&c, c[1], "number2"), "12");
    }

    /// Words that share a shape and nothing else are numbered.
    #[test]
    fn unknown_columns_are_numbered() {
        let names = |lines: &[&str]| infer_log_pattern(lines).unwrap().column_names();
        let two = ["web-01 q#1 started on port 8080", "web-02 q#2 connected to the database", "web-03 q#3 ready"];
        assert_eq!(names(&two), ["field1", "field2", "message"]);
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
    /// checkout (`cd ../nless-python && poetry run python
    /// ../nothing-less/scripts/logformats_diff.py /path/cases.json 20000`), then run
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
