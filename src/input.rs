//! Input: stdin, files and shell commands, each read on its own thread and
//! handed to the UI thread in batches over a channel (nless/input.py).
//!
//! Line rules follow Python's: `\n`, `\r\n` and a lone `\r` all end a
//! line; undecodable bytes are dropped (`errors="ignore"`); a byte order
//! mark at the start is removed; a final line without a newline counts.
//! A JSON document spread over many lines (pretty-printed, or an array)
//! arrives as one compact object per line.

use std::io::Read;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::Sender;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub enum Event {
    Lines { source: usize, lines: Vec<String>, at: f64 },
    Done { source: usize, error: Option<String> },
    /// A request line from the control socket; the reply goes back on
    /// `reply` (control_server.rs).
    Control { line: Vec<u8>, reply: std::sync::mpsc::Sender<String> },
    /// The newest version on PyPI, from `App::check_for_update`'s thread.
    UpdateCheck { latest: String },
    /// A `W` / `:w` export finished on its own thread (`App::write_view`):
    /// the toast to show.
    Wrote { text: String, error: bool },
}

pub fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0)
}

/// Decode bytes as UTF-8, dropping what does not decode.
pub fn decode_ignore(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.to_string(),
        Err(_) => {
            let mut out = String::with_capacity(bytes.len());
            for chunk in bytes.utf8_chunks() {
                out.push_str(chunk.valid());
            }
            out
        }
    }
}

/// Experiment: find line ends with `memchr` (true) or a byte loop.
pub static LINE_SCAN_SIMD: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);

/// Splits a byte stream into lines across reads.
#[derive(Default)]
pub struct LineSplitter {
    pending: Vec<u8>,
    at_start: bool,
    started: bool,
}

impl LineSplitter {
    pub fn new() -> Self {
        LineSplitter { pending: Vec::new(), at_start: true, started: false }
    }

    /// Complete lines in `data` (plus what was left over before).
    pub fn feed(&mut self, data: &[u8], out: &mut Vec<String>) {
        if !LINE_SCAN_SIMD.load(std::sync::atomic::Ordering::Relaxed) {
            return self.feed_loop(data, out);
        }
        self.pending.extend_from_slice(data);
        let buf = std::mem::take(&mut self.pending);
        let mut start = 0;
        while let Some(k) = memchr::memchr2(b'\n', b'\r', &buf[start..]) {
            let i = start + k;
            if buf[i] == b'\n' {
                self.emit(&buf[start..i], out);
                start = i + 1;
            } else {
                if i + 1 == buf.len() {
                    // A "\n" may follow in the next read
                    break;
                }
                self.emit(&buf[start..i], out);
                start = i + if buf[i + 1] == b'\n' { 2 } else { 1 };
            }
        }
        self.pending = buf[start..].to_vec();
    }

    /// `feed` a byte at a time: what it was, kept to time against.
    fn feed_loop(&mut self, data: &[u8], out: &mut Vec<String>) {
        self.pending.extend_from_slice(data);
        let buf = std::mem::take(&mut self.pending);
        let mut start = 0;
        let mut i = 0;
        while i < buf.len() {
            match buf[i] {
                b'\n' => {
                    self.emit(&buf[start..i], out);
                    i += 1;
                    start = i;
                }
                b'\r' => {
                    if i + 1 == buf.len() {
                        // A "\n" may follow in the next read
                        break;
                    }
                    self.emit(&buf[start..i], out);
                    i += if buf[i + 1] == b'\n' { 2 } else { 1 };
                    start = i;
                }
                _ => i += 1,
            }
        }
        self.pending = buf[start..].to_vec();
    }

    /// The end of input: a last line without a newline.
    pub fn finish(&mut self, out: &mut Vec<String>) {
        let mut rest = std::mem::take(&mut self.pending);
        if rest.last() == Some(&b'\r') {
            rest.pop();
        }
        if !rest.is_empty() {
            self.emit(&rest, out);
        }
    }

    fn emit(&mut self, bytes: &[u8], out: &mut Vec<String>) {
        let mut s = decode_ignore(bytes);
        if self.at_start {
            self.at_start = false;
            if let Some(r) = s.strip_prefix('\u{feff}') {
                s = r.to_string();
            }
        }
        self.started = true;
        out.push(s);
    }
}

pub(crate) fn looks_like_json(lines: &[String]) -> bool {
    let Some(first) = lines.iter().map(|l| crate::pyfmt::py_strip(l)).find(|l| !l.is_empty())
    else {
        return false;
    };
    // "{" alone opens a pretty-printed object: flatten_json_lines (spec
    // §2) turns it into one line, as the pipe's regrouping does here
    if first.starts_with('[') || first == "{" {
        return true;
    }
    first.starts_with('{')
        && crate::pyfmt::json_loads(first.trim_end_matches(',')).is_ok()
}

/// `handle_input`'s JSON step: lines that are one JSON document become a
/// line per object; JSON lines pass as they are.  None: hold the lines,
/// the document is not complete yet.
pub(crate) fn json_batch(lines: &mut Vec<String>, eof: bool) -> Option<Vec<String>> {
    if crate::pyfmt::json_loads(&lines[0]).is_ok() {
        return Some(std::mem::take(lines));
    }
    // One document, or several pretty-printed ones back to back: emit each
    // complete value and hold an unfinished tail.
    let text = lines.join("\n");
    let mut it = serde_json::Deserializer::from_str(&text).into_iter::<serde_json::Value>();
    let mut out = vec![];
    let mut tail = None;
    loop {
        let at = it.byte_offset();
        match it.next() {
            None => break,
            Some(Ok(serde_json::Value::Array(a))) => out.extend(a.iter().map(crate::pyfmt::py_json_dumps)),
            Some(Ok(v)) => out.push(crate::pyfmt::py_json_dumps(&v)),
            Some(Err(e)) if e.is_eof() && !eof => {
                tail = Some(text[at..].to_string());
                break;
            }
            Some(Err(_)) => {
                // a value that ends in the middle of a line is not one: the
                // lines are text that starts like JSON (`[    0.000000] Linux`
                // from `dmesg`), and stay as they are
                let mid_line = !text[..at].trim_end_matches([' ', '\t']).ends_with('\n') && at > 0;
                if mid_line && (eof || !out.is_empty()) {
                    return Some(std::mem::take(lines));
                }
                if eof || !out.is_empty() {
                    // Not JSON after all (or broken): pass the rest through.
                    out.extend(text[at..].lines().map(str::to_string));
                    tail = None;
                    break;
                }
                return if eof { Some(std::mem::take(lines)) } else { None };
            }
        }
    }
    lines.clear();
    if let Some(t) = tail {
        if out.is_empty() {
            lines.push(t);
            return None;
        }
        lines.extend(t.lines().map(str::to_string));
    }
    Some(out)
}

/// How long a reader may sit on lines before handing them on.
const BATCH_WINDOW: Duration = Duration::from_millis(20);
/// How long an incomplete JSON document is held before giving up on it.
const JSON_HOLD: Duration = Duration::from_secs(2);

struct Batcher<'a> {
    source: usize,
    json: Option<bool>,
    json_like: Option<bool>,
    tx: &'a Sender<Event>,
}

impl Batcher<'_> {
    /// Send `batch`; false when it is an incomplete JSON document that
    /// should be held (it is left in `batch`).
    fn send(&mut self, batch: &mut Vec<String>, force: bool) -> bool {
        if batch.is_empty() {
            return true;
        }
        let json = self.json;
        let jl = *self
            .json_like
            .get_or_insert_with(|| json == Some(true) || (json.is_none() && looks_like_json(batch)));
        let lines = if jl {
            match json_batch(batch, force) {
                Some(l) => l,
                None => return false,
            }
        } else {
            std::mem::take(batch)
        };
        let _ = self.tx.send(Event::Lines { source: self.source, lines, at: now() });
        true
    }
}

/// Read `reader` to the end, sending batches.  `json` is the -d json flag
/// (Some(true)), another delimiter (Some(false)) or inference (None).
pub fn pump(reader: impl Read, source: usize, json: Option<bool>, tx: &Sender<Event>) -> Option<String> {
    pump_inner(reader, source, json, tx, false)
}

/// `pump`, but a file is followed like `tail -f`: at the end it sends
/// Done once (everything there has been read) and keeps polling.
fn pump_inner(mut reader: impl Read, source: usize, json: Option<bool>, tx: &Sender<Event>, follow: bool) -> Option<String> {
    let mut caught_up = false;
    let mut split = LineSplitter::new();
    let mut buf = vec![0u8; 1 << 20];
    let mut batch: Vec<String> = Vec::new();
    let mut held_since: Option<Instant> = None;
    let mut first = true;
    let mut out = Batcher { source, json, json_like: None, tx };
    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) if follow => {
                split.finish(&mut batch);
                out.send(&mut batch, true);
                held_since = None;
                if !caught_up {
                    caught_up = true;
                    let _ = tx.send(Event::Done { source, error: None });
                }
                thread::sleep(Duration::from_secs(1));
                continue;
            }
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Some(e.to_string()),
        };
        split.feed(&buf[..n], &mut batch);
        if !batch.is_empty() && held_since.is_none() {
            held_since = Some(Instant::now());
        }
        // The first batch goes at once so the screen fills quickly; later
        // ones when the window passes or the batch is large.
        let waited = held_since.map(|t| t.elapsed()).unwrap_or_default();
        // A short read means the pipe is drained: nothing is gained by waiting
        // (a blocked read could hold these lines for as long as the
        // source is quiet).
        let due = first || n < buf.len() || waited >= BATCH_WINDOW || batch.len() >= 100_000;
        if due && !batch.is_empty() && out.send(&mut batch, waited >= JSON_HOLD) {
            first = false;
            held_since = None;
        }
    }
    split.finish(&mut batch);
    out.send(&mut batch, true);
    None
}

/// Start reading stdin, a file or a command on a thread.
pub enum Source {
    Stdin,
    File(String),
    Command(String),
}

pub fn spawn(src: Source, source: usize, json: Option<bool>, tx: Sender<Event>) -> Option<Child> {
    match src {
        Source::Stdin => {
            thread::spawn(move || {
                let err = pump(std::io::stdin().lock(), source, json, &tx);
                let _ = tx.send(Event::Done { source, error: err });
            });
            None
        }
        Source::File(path) => {
            thread::spawn(move || {
                let err = match std::fs::File::open(&path) {
                    // a regular file is followed for appended lines
                    Ok(f) if f.metadata().is_ok_and(|m| m.is_file()) => pump_inner(f, source, json, &tx, true),
                    Ok(f) => pump(f, source, json, &tx),
                    Err(e) => Some(format!("{path}: {e}")),
                };
                let _ = tx.send(Event::Done { source, error: err });
            });
            None
        }
        Source::Command(cmd) => {
            let child = Command::new("sh")
                .arg("-c")
                .arg(&cmd)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn();
            match child {
                Ok(mut child) => {
                    let out = child.stdout.take().unwrap();
                    thread::spawn(move || {
                        let err = pump(out, source, json, &tx);
                        let _ = tx.send(Event::Done { source, error: err });
                    });
                    Some(child)
                }
                Err(e) => {
                    let _ = tx.send(Event::Done { source, error: Some(format!("Error running command: {e}")) });
                    None
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_endings_and_bom() {
        let mut s = LineSplitter::new();
        let mut out = vec![];
        s.feed(b"\xef\xbb\xbfa\r", &mut out);
        s.feed(b"\nb\rc\r\nd\xffe", &mut out);
        s.finish(&mut out);
        assert_eq!(out, ["a", "b", "c", "de"]);
    }

    /// The scan with `memchr` cuts the lines the byte loop does, however
    /// the bytes are dealt out.
    #[test]
    fn both_scans_cut_the_same_lines() {
        let data = b"\xef\xbb\xbfone\ntwo\r\nthree\rfour\r\r\n\n\n\r\rfive, six\xff\r\nlast\r";
        for size in 1..=data.len() {
            let (mut a, mut b) = (LineSplitter::new(), LineSplitter::new());
            let (mut fast, mut slow) = (vec![], vec![]);
            for chunk in data.chunks(size) {
                a.feed(chunk, &mut fast);
                b.feed_loop(chunk, &mut slow);
                assert_eq!(a.pending, b.pending, "in pieces of {size}");
            }
            a.finish(&mut fast);
            b.finish(&mut slow);
            assert_eq!(fast, slow, "in pieces of {size}");
            assert_eq!(fast, ["one", "two", "three", "four", "", "", "", "", "", "five, six", "last"]);
        }
    }

    #[test]
    fn pretty_json_becomes_lines() {
        let (tx, rx) = std::sync::mpsc::channel();
        let data = b"[\n {\"a\": 1},\n {\"a\": 2}\n]\n";
        pump(&data[..], 0, None, &tx);
        let Event::Lines { lines, .. } = rx.recv().unwrap() else { panic!() };
        assert_eq!(lines, [r#"{"a": 1}"#, r#"{"a": 2}"#]);
    }

    /// Hands out one chunk per read, waiting before each.
    struct Slow(std::collections::VecDeque<&'static str>, Duration);

    impl Read for Slow {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let Some(s) = self.0.pop_front() else { return Ok(0) };
            thread::sleep(self.1);
            buf[..s.len()].copy_from_slice(s.as_bytes());
            Ok(s.len())
        }
    }

    fn batches(chunks: &[&'static str], gap_ms: u64, json: Option<bool>) -> Vec<(Vec<String>, f64)> {
        let (tx, rx) = std::sync::mpsc::channel();
        assert_eq!(pump(Slow(chunks.iter().copied().collect(), Duration::from_millis(gap_ms)), 3, json, &tx), None);
        drop(tx);
        rx.iter()
            .map(|e| match e {
                Event::Lines { source: 3, lines, at } => (lines, at),
                _ => panic!("not lines from source 3"),
            })
            .collect()
    }

    fn all_lines(chunks: &[&'static str], json: Option<bool>) -> Vec<String> {
        batches(chunks, 0, json).into_iter().flat_map(|b| b.0).collect()
    }

    #[test]
    fn each_batch_has_its_own_arrival_time() {
        let before = now();
        let b = batches(&["a,b\n", "1,2\n"], 60, None);
        assert_eq!(b.iter().map(|b| b.0.join("")).collect::<Vec<_>>(), ["a,b", "1,2"]);
        assert!(b[0].1 >= before + 0.05 && b[1].1 >= b[0].1 + 0.05, "{b:?}");
    }

    #[test]
    fn a_line_split_over_reads_is_one_line() {
        assert_eq!(all_lines(&["hel", "lo\nwor", "ld\nend"], None), ["hello", "world", "end"]);
    }

    #[test]
    fn json_is_regrouped_only_when_it_is_json() {
        assert_eq!(all_lines(&["{\"a\": 1}\n", "{\"a\": 2}\n"], None), [r#"{"a": 1}"#, r#"{"a": 2}"#]);
        assert_eq!(all_lines(&["{\n\"a\"", ": 1\n}\n"], Some(true)), [r#"{"a": 1}"#]);
        assert_eq!(all_lines(&["{not json\nplain\n"], None), ["{not json", "plain"]);
    }

    /// `dmesg`: a time in brackets starts each line, and is no JSON array.
    #[test]
    fn lines_that_start_like_json_stay_as_they_are() {
        let text = "[    0.000000] Linux version 5.15\n[    0.000012] Command line: quiet\n[    1.250000] usb 1-1: new device\n";
        assert_eq!(all_lines(&[text], None), text.lines().collect::<Vec<_>>());
        // an array of numbers on each line is JSON, and is still taken apart
        assert_eq!(all_lines(&["[1, 2]\n[3]\n"], None), ["[1, 2]", "[3]"]);
    }

    #[test]
    fn a_command_is_read_to_its_end() {
        let (tx, rx) = std::sync::mpsc::channel();
        let child = spawn(Source::Command("echo hello; echo world".into()), 0, None, tx);
        let mut lines = vec![];
        for e in rx.iter() {
            match e {
                Event::Lines { lines: l, .. } => lines.extend(l),
                Event::Done { error, .. } => assert_eq!(error, None),
                _ => {}
            }
        }
        assert_eq!(lines, ["hello", "world"]);
        child.unwrap().wait().unwrap();
    }
}
