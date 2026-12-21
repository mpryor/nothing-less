//! JSON spread over many lines, read after the fact.
//!
//! The reader joins a pretty-printed document into a line per object as it
//! arrives, unless the input was opened with another delimiter (`--raw`).
//! When such a tab is then switched to JSON, it moves to a stream of its own
//! that holds the joined objects and is fed from the lines of the first, so
//! every count is in objects, as if the input had been opened as JSON.
//! Switching to any other delimiter goes back to the lines as they came.

use serde_json::Value;

use crate::app::{App, Tab};
use crate::buffer::{Buffer, Data, make_columns};
use crate::delimiter::{Delimiter, Splitter};
use crate::ingest::Parse;
use crate::pyfmt::{json_loads, py_json_dumps, py_strip};
use crate::store::{Lines, Table};

/// How a stream of joined objects is fed.
pub struct Feed {
    parent: usize,
    /// Lines of the parent that have been read.
    read_to: usize,
    joiner: Joiner,
}

/// Where a tab on joined objects came from.
#[derive(Clone, Debug)]
pub struct Origin {
    pub stream: usize,
    pub parse: Parse,
    table: usize,
}

/// Text not joined yet: the start of an object, for each source.
#[derive(Default)]
struct Joiner {
    held: Vec<String>,
}

impl Feed {
    /// The stream it reads, and the lines of it that it has read.
    pub fn reads(&self) -> (usize, usize) {
        (self.parent, self.read_to)
    }

    /// Lines `lo..hi` were taken out of the stream it reads.
    pub fn lines_dropped(&mut self, lo: usize, hi: usize) {
        self.read_to = crate::store::moved_to(self.read_to, lo, hi);
    }
}

impl Origin {
    /// The first line of its stream that may be taken out ([`Parse::head`]).
    pub fn head(&self) -> usize {
        self.parse.head()
    }

    /// Lines `lo..hi` were taken out of its stream.
    pub fn lines_dropped(&mut self, lo: usize, hi: usize) {
        self.parse.lines_dropped(lo, hi);
    }
}

impl Joiner {
    fn add(&mut self, line: &str, source: u16) {
        let k = source as usize;
        if self.held.len() <= k {
            self.held.resize(k + 1, String::new());
        }
        self.held[k].push_str(line);
        self.held[k].push('\n');
    }

    /// Put the complete objects in `out`; how many there were.
    fn join(&mut self, finish: bool, at: f64, out: &mut Lines) -> usize {
        let mut n = 0;
        for (k, text) in self.held.iter_mut().enumerate() {
            let mut lines = vec![];
            n += take_objects(text, finish, &mut lines);
            out.extend(lines.iter().map(String::as_str), at, k as u16);
        }
        n
    }
}

/// Move the complete objects at the front of `text` to `out`, one per line,
/// without the brackets and commas of an array around them.  Lines that are
/// not JSON are passed on as they are, to be counted as skipped.  An
/// unfinished object stays in `text`, unless `finish`.
fn take_objects(text: &mut String, finish: bool, out: &mut Vec<String>) -> usize {
    let (mut at, mut n) = (0, 0);
    loop {
        let rest = &text[at..];
        let body = rest.trim_start_matches(|c: char| c.is_whitespace() || matches!(c, '[' | ']' | ','));
        if body.is_empty() {
            at = text.len();
            break;
        }
        let start = text.len() - body.len();
        if body.starts_with('{') {
            let mut it = serde_json::Deserializer::from_str(body).into_iter::<Value>();
            match it.next() {
                Some(Ok(v)) => {
                    out.push(py_json_dumps(&v));
                    n += 1;
                    at = start + it.byte_offset();
                    continue;
                }
                Some(Err(e)) if e.is_eof() && !finish => {
                    at = start;
                    break;
                }
                _ => {}
            }
        }
        let from = text[at..start].rfind('\n').map_or(at, |i| at + i + 1);
        let end = text[start..].find('\n').map_or(text.len(), |i| start + i);
        out.push(text[from..end].to_string());
        at = (end + 1).min(text.len());
    }
    text.drain(..at);
    n
}

/// Whether JSON starts in these lines before any line that is a whole object.
fn spread<'a>(lines: impl Iterator<Item = &'a str>) -> bool {
    for l in lines {
        let l = py_strip(l);
        if l.starts_with('{') || l == "[" || l.strip_prefix('[').is_some_and(|r| r.trim_start().starts_with('{')) {
            return !matches!(json_loads(l), Ok(Value::Object(_)));
        }
    }
    false
}

/// The lines of a tab in order: before the header, the header, the rest.
fn line_ids<'a>(p: &'a Parse, table: &'a Table) -> impl Iterator<Item = u32> + 'a {
    let lead = p.header.filter(|h| table.plan.first() != Some(h));
    p.preamble.iter().copied().chain(lead).chain(table.plan.iter().copied())
}

/// The objects in the first `limit` lines, as a raw tab over them: what to
/// switch to JSON.  None when the lines can be read as they are.
fn join(p: &Parse, table: &Table, lines: &Lines, limit: usize, finish: bool) -> Option<(Data, Parse, Buffer, Joiner)> {
    if !spread(line_ids(p, table).take(limit).map(|i| lines.get(i as usize))) {
        return None;
    }
    let mut joiner = Joiner::default();
    let mut at = 0.0;
    for i in line_ids(p, table).take(limit) {
        joiner.add(lines.get(i as usize), lines.source[i as usize]);
        at = lines.arrival[i as usize];
    }
    let mut d = Data::default();
    d.lines.sources = lines.sources.clone();
    if joiner.join(finish, at, &mut d.lines) == 0 {
        return None;
    }
    let sp = Splitter::new(Delimiter::Raw);
    let n = d.lines.len();
    let mut raw = Table::with_plan(sp.clone(), 1, (0..n as u32).collect(), n);
    raw.repeat_header = None;
    d.tables.push(raw);
    let parse = Parse {
        splitter: Some(sp),
        header: Some(0),
        merged: p.merged,
        log_checked: true,
        initial_load_done: p.initial_load_done,
        ..Default::default()
    };
    Some((d, parse, Buffer::new(0, make_columns(&["log".to_string()])), joiner))
}

/// Lines looked at for a preview: an object can take many.
pub const PREVIEW: usize = 20_000;

/// For the previews: the first objects of the lines.
pub fn preview(p: &Parse, table: &Table, lines: &Lines) -> Option<(Data, Parse)> {
    let finish = p.preamble.len() + 1 + table.plan.len() <= PREVIEW;
    join(p, table, lines, PREVIEW, finish).map(|(d, p, ..)| (d, p))
}

/// What a switch of the tab starts from: its lines as they came.
pub fn source<'a>(app: &'a App, t: &'a Tab) -> Option<(&'a Data, &'a Parse, usize)> {
    Some(match &t.origin {
        Some(o) => (&app.streams[o.stream].data, &o.parse, o.table),
        None => (&app.streams[t.stream].data, &t.parse, t.buf.as_ref()?.table),
    })
}

/// Before a tab switches to `value`: move it to the joined objects for JSON,
/// and back to its lines for anything else.
pub fn prepare(app: &mut App, gi: usize, ti: usize, value: &str) {
    let t = &mut app.groups[gi].tabs[ti];
    let Some(b) = t.buf.as_mut() else { return };
    if value != "json" {
        if let Some(o) = t.origin.take() {
            t.stream = o.stream;
            t.parse = Parse { initial_load_done: t.parse.initial_load_done, ..o.parse };
            b.table = o.table;
            t.skip = None;
            t.fresh_since = None;
        }
        return;
    }
    if t.origin.is_some() {
        return;
    }
    let st = &app.streams[t.stream];
    let table = &st.data.tables[b.table];
    // a view of chosen lines gets no new ones
    let follow = table.follow;
    let done = st.done || !follow;
    let Some((data, parse, _, joiner)) = join(&t.parse, table, &st.data.lines, usize::MAX, done) else { return };
    let origin = Origin { stream: t.stream, parse: t.parse.clone(), table: b.table };
    let (merged, first_at, read_to) = (st.merged, st.first_at, table.follow_from);
    t.parse = parse;
    t.origin = Some(Box::new(origin));
    b.table = 0;
    t.skip = None;
    t.fresh_since = None;
    let parent = t.stream;
    let s = app.new_stream(merged);
    app.groups[gi].tabs[ti].stream = s;
    let st = &mut app.streams[s];
    st.data = data;
    st.first_at = first_at;
    st.done = done;
    st.input = Some(parent);
    st.joined = (!done).then_some(Feed { parent, read_to, joiner });
}

/// Give the streams of joined objects what their parents received.
pub fn feed(app: &mut App) {
    for s in 0..app.streams.len() {
        let Some(mut f) = app.streams[s].joined.take() else { continue };
        let p = &app.streams[f.parent];
        let n = p.data.lines.len();
        let finish = p.done;
        if n == f.read_to && !finish {
            app.streams[s].joined = Some(f);
            continue;
        }
        for i in f.read_to..n {
            f.joiner.add(p.data.lines.get(i), p.data.lines.source[i]);
        }
        let at = p.data.lines.arrival.last().copied().unwrap_or_default();
        f.read_to = n;
        let sources = p.data.lines.sources.clone();
        let st = &mut app.streams[s];
        st.data.lines.sources = sources;
        let before = st.data.lines.len();
        f.joiner.join(finish, at, &mut st.data.lines);
        st.arrived += st.data.lines.len() - before;
        st.done = finish;
        st.joined = (!finish).then_some(f);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn take(text: &str, finish: bool) -> (Vec<String>, String) {
        let (mut t, mut out) = (text.to_string(), vec![]);
        take_objects(&mut t, finish, &mut out);
        (out, t)
    }

    #[test]
    fn objects_are_taken_one_by_one() {
        let (out, left) = take("[\n {\"a\": 1},\n {\n \"a\": [1,\n 2]\n }, {\"a\": 3}\n]\n", false);
        assert_eq!(out, [r#"{"a": 1}"#, r#"{"a": [1, 2]}"#, r#"{"a": 3}"#]);
        assert_eq!(left, "");
        // an unfinished one waits
        let (out, left) = take("{\"a\": 1}\n{\n \"a\":\n", false);
        assert_eq!((out.len(), left.as_str()), (1, "{\n \"a\":\n"));
        // unless nothing more comes: then its lines are passed on
        assert_eq!(take("{\"a\": 1}\n{\n \"a\":\n", true).0, [r#"{"a": 1}"#, "{", " \"a\":"]);
        // text around the objects is kept, whole
        let (out, _) = take("[2024] start\n{\n\"a\": 1\n}\nbye\n", false);
        assert_eq!(out, ["[2024] start", r#"{"a": 1}"#, "bye"]);
    }

    #[test]
    fn only_spread_json_is_joined() {
        assert!(spread(["[", "{\"a\":1},"].into_iter()));
        assert!(spread(["hello", "{", "\"a\":1}"].into_iter()));
        assert!(spread(["[{\"a\":1},", "{\"a\":2}]"].into_iter()));
        assert!(!spread(["hello", "{\"a\":1}", "{"].into_iter()));
        assert!(!spread(["[INFO] a", "b"].into_iter()));
    }
}
