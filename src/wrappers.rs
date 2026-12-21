//! What container tools put in front of each log line, such as the pod and
//! container from `stern`.  For `P`: each wrapper that fits the lines is a
//! format of its own, and so is each pair of a wrapper and a format that
//! fits what is behind it.  A file or stream that opens with such lines is
//! read by the best of them ([`on_load`]).

use std::sync::LazyLock;

use regex::Regex;

use crate::logformats::{LOG_FORMATS, LogFormat, matched};
use crate::pyfmt::py_strip;

struct Wrapper {
    name: String,
    /// What comes before the message, as the source of a regex.
    head: String,
    re: Regex,
    /// Matches when the line must come from the tool; `head` alone can also
    /// match plain words.
    sign: Regex,
}

const TIME: &str = r"(?P<timestamp>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))";
/// Container runtimes log nanoseconds, programs seldom do.
const NANOS: &str = r"\S+T\d{2}:\d{2}:\d{2}\.\d{7,9}(?:Z|[+-]\d{2}:\d{2})(?: |$)";
const POD: &str = r"(?P<pod>[a-z0-9][-a-z0-9.]*) (?P<container>[a-z0-9][-a-z0-9]*)";
/// A pod name as a workload makes it: an ordinal, or five characters out of
/// those Kubernetes uses (no vowels, so `well-known` is not one).
const POD_SIGN: &str = r"[a-z0-9][-a-z0-9.]*-(?:\d+|[bcdfghjklmnpqrstvwxz2456789]{5}) [a-z0-9][-a-z0-9]*(?: |$)";

static WRAPPERS: LazyLock<Vec<Wrapper>> = LazyLock::new(|| {
    let wrapper = |name: &str, head: String, sign: &str| Wrapper {
        name: name.to_string(),
        re: Regex::new(&format!(r"\A(?:{head})")).unwrap(),
        sign: Regex::new(&format!(r"\A(?:{sign})")).unwrap(),
        head,
    };
    let mut all = vec![];
    // (name, name with timestamps, head, sign)
    for (name, timed, head, sign) in [
        ("stern", "stern -t", format!("{POD}(?: |$)"), POD_SIGN.to_string()),
        (
            "stern -A",
            "stern -A -t",
            format!(r"(?P<namespace>[a-z0-9][-a-z0-9]*) {POD}(?: |$)"),
            format!(r"[a-z0-9][-a-z0-9]* {POD_SIGN}"),
        ),
        (
            "kubectl logs --prefix",
            "kubectl logs --prefix --timestamps",
            r"\[pod/(?P<pod>[^/\]\s]+)/(?P<container>[^\]\s]+)\](?: |$)".to_string(),
            r"\[pod/".to_string(),
        ),
        (
            "docker compose",
            "docker compose -t",
            r"(?P<service>[A-Za-z0-9][\w.-]*) +\|(?: |$)".to_string(),
            r"\S+(?:[-_]\d+ +|  +)\|".to_string(),
        ),
        ("", "kubectl/docker logs with timestamps", String::new(), String::new()),
    ] {
        if !name.is_empty() {
            all.push(wrapper(name, head.clone(), &sign));
        }
        all.push(wrapper(timed, format!("{head}{TIME}(?: |$)"), &format!("{head}{NANOS}")));
    }
    let cri = format!(r"{TIME} (?P<stream>stdout|stderr) (?P<partial>[FP])(?: |$)");
    all.push(wrapper("Container log file (CRI)", cri.clone(), &cri));
    all
});

/// The wrapper's pattern with `inner` behind it.  Lines whose message `inner`
/// does not match keep it whole in `unparsed`.
fn around(w: &Wrapper, inner: &LogFormat) -> Option<LogFormat> {
    static BACKREF: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\\[1-9]").unwrap());
    if BACKREF.is_match(&inner.pattern) {
        return None; // the wrapper's groups would shift its numbers
    }
    let taken = inner.column_names();
    let mut head = w.head.clone();
    for n in w.re.capture_names().flatten().filter(|n| taken.iter().any(|t| t == n)) {
        head = head.replace(&format!("(?P<{n}>"), &format!("(?P<log_{n}>"));
    }
    let body = inner.pattern.trim_start_matches('^');
    LogFormat::new(
        &format!("{} + {}", w.name, inner.name),
        &format!("{head}(?:(?:{body})|(?P<unparsed>.*))"),
        inner.priority,
    )
}

/// The wrappers that match any of the lines, alone and around each format
/// that matches what is behind them, with a confidence from 0 to 1.
/// `kind(format, saved)` is how far a match of that format can be trusted.
pub fn candidates(lines: &[&str], saved: &[LogFormat], kind: impl Fn(&LogFormat, bool) -> f64) -> Vec<(LogFormat, f64)> {
    rated(lines, saved, kind).into_iter().map(|(f, conf, _)| (f, conf)).collect()
}

/// As sure as a wrapper has to be for lines to be read by it unasked.
const ON_LOAD: f64 = 0.6;

/// The format to open these lines with, if they come from one of the tools:
/// the one `P` would list first of those whose lines carry the tool's sign.
/// Two words in front of a line are not enough to go by.
pub fn on_load(lines: &[&str], saved: &[LogFormat], kind: impl Fn(&LogFormat, bool) -> f64) -> Option<LogFormat> {
    rated(lines, saved, kind)
        .into_iter()
        .filter(|(_, conf, signed)| *signed && *conf >= ON_LOAD)
        .max_by(|a, b| a.1.total_cmp(&b.1).then(a.0.group_count().cmp(&b.0.group_count())))
        .map(|(f, ..)| f)
}

/// [`candidates`], and whether the lines carry the wrapper's sign.
fn rated(lines: &[&str], saved: &[LogFormat], kind: impl Fn(&LogFormat, bool) -> f64) -> Vec<(LogFormat, f64, bool)> {
    let lines: Vec<&str> = lines.iter().copied().filter(|l| !py_strip(l).is_empty()).collect();
    let formats: Vec<_> = saved
        .iter()
        .map(|f| (f, true))
        .chain(LOG_FORMATS.iter().map(|f| (f, false)))
        .map(|(f, s)| (f, kind(f, s), matched(f, &lines)))
        .collect();
    let mut out = vec![];
    for w in WRAPPERS.iter() {
        let behind: Vec<&str> = lines.iter().filter_map(|l| w.re.find(l).map(|m| &l[m.end()..])).collect();
        if behind.is_empty() {
            continue;
        }
        let share = |k: usize| k as f64 / lines.len() as f64;
        let signed = lines.iter().filter(|l| w.sign.is_match(l)).count() * 2 >= behind.len();
        let alone = LogFormat::new(&w.name, &format!("{}(?P<message>.*)", w.head), 0.0);
        out.extend(alone.map(|f| (f, share(behind.len()) * if signed { 0.85 } else { 0.1 }, signed)));
        for &(f, kind, unwrapped) in &formats {
            let fits = share(behind.iter().filter(|m| f.is_match(m)).count());
            // a format that matches the whole lines as well is too broad for
            // the match behind the wrapper to mean anything
            if fits > unwrapped {
                out.extend(around(w, f).map(|c| (c, fits * kind * if signed { 1.0 } else { 0.7 }, signed)));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const HAPROXY: &str = r#"192.0.2.1:33317 [06/Feb/2009:12:14:14.655] http-in static/srv1 10/0/30/69/109 200 2750 - - ---- 1/1/1/1/0 0/0 "GET /p HTTP/1.1""#;
    const PYTHON: &str = "2026-12-18 14:00:00,123 - app.db - INFO - ready";

    fn rated(lines: &[String], saved: &[LogFormat]) -> Vec<(LogFormat, f64)> {
        let lines: Vec<&str> = lines.iter().map(|s| s.as_str()).collect();
        let mut c = candidates(&lines, saved, |_, saved| if saved { 0.96 } else { 0.95 });
        c.sort_by(|a, b| b.1.total_cmp(&a.1).then(b.0.group_count().cmp(&a.0.group_count())));
        c
    }

    fn cells(f: &LogFormat, line: &str) -> Vec<(String, String)> {
        let c = f.captures(line).unwrap();
        f.column_names().into_iter().filter_map(|n| c.name(&n).map(|m| (n.clone(), m.as_str().to_string()))).collect()
    }

    #[test]
    fn each_tool_is_recognised() {
        let t = "2026-12-18T14:00:00.123456789Z";
        for (head, name, first) in [
            ("api-7d9f8b6c5-x2x4q haproxy".to_string(), "stern", "pod"),
            (format!("db-0 haproxy {t}"), "stern -t", "pod"),
            ("prod api-7d9f8b6c5-x2x4q haproxy".into(), "stern -A", "namespace"),
            (format!("prod db-0 haproxy {t}"), "stern -A -t", "namespace"),
            ("[pod/api-7d9f8b6c5-x2x4q/haproxy]".into(), "kubectl logs --prefix", "pod"),
            (format!("[pod/lb/haproxy] {t}"), "kubectl logs --prefix --timestamps", "pod"),
            ("lb-1   |".into(), "docker compose", "service"),
            ("lb-1 |".into(), "docker compose", "service"),
            (format!("lb-1  | {t}"), "docker compose -t", "service"),
            (t.into(), "kubectl/docker logs with timestamps", "timestamp"),
            (format!("{t} stdout F"), "Container log file (CRI)", "timestamp"),
        ] {
            let lines = vec![format!("{head} {HAPROXY}"); 4];
            let c = rated(&lines, &[]);
            assert_eq!(c[0].0.name, format!("{name} + HAProxy HTTP"), "{head}");
            let got = cells(&c[0].0, &lines[0]);
            // HAProxy has a timestamp of its own
            assert!(got[0].0.trim_start_matches("log_") == first, "{got:?}");
            assert!(got.contains(&("path".into(), "/p".into())), "{got:?}");
            let plain = vec![format!("{head} some words, then more"); 4];
            assert_eq!(rated(&plain, &[])[0].0.name, name, "{head}");
        }
    }

    #[test]
    fn lines_the_format_misses_are_kept() {
        let mut lines = vec![format!("db-0 haproxy {HAPROXY}"); 3];
        lines.push("db-0 haproxy [NOTICE]   (1) : Loading success.".into());
        let c = rated(&lines, &[]);
        let (f, conf) = c.iter().find(|c| c.0.name == "stern + HAProxy HTTP").unwrap();
        assert!((conf - 0.75 * 0.95).abs() < 1e-9);
        let got = cells(f, &lines[3]);
        assert_eq!(got.iter().map(|c| c.0.as_str()).collect::<Vec<_>>(), ["pod", "container", "unparsed"]);
        assert_eq!(got[2].1, "[NOTICE]   (1) : Loading success.");
        assert!(!cells(f, &lines[0]).iter().any(|c| c.0 == "unparsed"));
    }

    #[test]
    fn saved_formats_are_wrapped_unless_they_fit_any_line() {
        let saved = [
            LogFormat::new("mine", r"^(?P<pod>\d+) (?P<rest>.*)", 100.0).unwrap(),
            LogFormat::new("broad", r"(?P<a>.*) (?P<b>.*)", 100.0).unwrap(),
        ];
        let c = rated(&vec!["db-0 app 17 hello".to_string(); 3], &saved);
        assert_eq!(c[0].0.name, "stern + mine");
        assert_eq!(c[0].0.column_names(), ["log_pod", "container", "pod", "rest", "unparsed"]);
        assert!(!c.iter().any(|c| c.0.name.contains("broad")));
    }

    #[test]
    fn plain_text_is_not_wrapped() {
        for line in ["the quick brown fox jumps", "well-known things are like this", "2026-12-18T14:00:00.123Z INFO up", "a | b | c"] {
            for (f, conf) in rated(&vec![line.to_string(); 3], &[]) {
                assert!(conf <= 0.1, "{line}: {} {conf}", f.name);
            }
        }
        for line in ["1,ann,smith", HAPROXY, PYTHON] {
            assert!(rated(&vec![line.to_string(); 3], &[]).is_empty(), "{line}");
        }
        // a name Kubernetes did not make up, but the format behind it fits
        let c = rated(&vec![format!("lb haproxy {HAPROXY}"); 3], &[]);
        assert_eq!(c[0].0.name, "stern + HAProxy HTTP");
    }
}
