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

use crate::delimiter::Delimiter;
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
        let src = crate::delimiter::to_rust_regex(pattern);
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
        // After the Python version's formats: HAProxy's httplog, httpslog and tcplog.
        builtin("HAProxy HTTP", &format!("{HAPROXY_START}{HAPROXY_HTTP}"), 10),
        builtin("HAProxy HTTPS", &format!("{HAPROXY_START}{HAPROXY_HTTP}{HAPROXY_TLS}"), 10),
        builtin("HAProxy TCP", &format!("{HAPROXY_START}{HAPROXY_TCP}"), 10),
    ]
});

/// An optional syslog prefix (only its host is kept: the line has its own
/// time), then the client, accept time, frontend, backend and server.
const HAPROXY_START: &str = concat!(
    r"(?:<\d+>)?(?:(?:1 )?(?:[A-Z][a-z]{2} [ \d]\d \d{2}:\d{2}:\d{2}|\d{4}-\d{2}-\d{2}T\S+) ",
    r"(?:(?P<host>\S+) )??[^\s\[:]+(?:\[\d+\]:| \S+ \S+ -) +)?",
    r"(?P<client_ip>\S+):(?P<client_port>\d+) \[(?P<timestamp>[^\]]+)\] ",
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
        let Ok(Some(c)) = fmt.anchored.captures(line) else { continue };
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
        let Ok(Some(c)) = fmt.anchored.captures(line) else { continue };
        matched += 1;
        let groups: Vec<_> = c.iter().skip(1).flatten().collect();
        kept += groups.iter().rev().skip(1).any(|m| m.as_str().ends_with(',')) as usize;
    }
    kept * 2 > matched
}

/// The usual number of columns `d` splits the lines into, when more than one,
/// and the share of the lines that have it.
pub fn even_columns(sample: &[&str], d: &Delimiter) -> (f64, usize) {
    let mut sp = crate::delimiter::Splitter::new(d.clone());
    (sp.column_positions, sp.max_fields) = crate::delimiter::detect_space_splitting_strategy(sample, d);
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
    for l in sample.iter().filter(|l| !py_strip(l).is_empty()) {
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
    let lines: Vec<&str> = sample.iter().copied().filter(|l| !py_strip(l).is_empty()).collect();
    let first = crate::delimiter::find_header_index(&lines, d, 0);
    let sp = crate::delimiter::Splitter::new(d.clone());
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
fn is_column_name(cell: &str, first: bool) -> bool {
    let Some(c) = cell.chars().next() else { return true };
    let number = cell.chars().all(|c| c.is_ascii_digit());
    (c.is_alphabetic() || matches!(c, '_' | '#' | '%' | '$') || (number && !first))
        && !cell.contains(['[', ']', '{', '}', '=', ':', '"'])
}

/// The on-load check (`_try_auto_detect_log_format`), as an
/// [`crate::ingest::LogDetector`]: apply the top named format, or the
/// inferred one when it is the only candidate; otherwise hint at `P`.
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
        assert_eq!(LOG_FORMATS.len(), 22);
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
    fn haproxy() {
        let cell = |line: &str, col: &str| {
            let best = detect_log_formats_with(&[], &[line], 0.6)[0].0.clone();
            let caps = best.anchored.captures(line).unwrap().unwrap();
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
