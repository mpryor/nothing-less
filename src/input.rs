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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::Sender;
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Lines end to end in one text with where each starts, as the store
/// keeps them: a batch from a reader costs no allocation a line, and the
/// store takes it in with one copy.
#[derive(Default, Debug, Clone, PartialEq)]
pub struct Block {
    text: String,
    starts: Vec<usize>,
}

impl Block {
    /// The most room a batch is given before it has the lines to need it.
    const MOST_ROOM: usize = 16 << 20;

    fn with_room(bytes: usize, lines: usize) -> Block {
        Block { text: String::with_capacity(bytes), starts: Vec::with_capacity(lines) }
    }

    pub fn len(&self) -> usize {
        self.starts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.starts.is_empty()
    }

    pub fn push(&mut self, line: &str) {
        self.starts.push(self.text.len());
        self.text.push_str(line);
    }

    pub fn get(&self, i: usize) -> &str {
        let end = self.starts.get(i + 1).copied().unwrap_or(self.text.len());
        &self.text[self.starts[i]..end]
    }

    pub fn iter(&self) -> impl Iterator<Item = &str> + '_ {
        (0..self.len()).map(move |i| self.get(i))
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    pub fn starts(&self) -> &[usize] {
        &self.starts
    }

    pub fn to_vec(&self) -> Vec<String> {
        self.iter().map(str::to_string).collect()
    }
}

impl<S: AsRef<str>> FromIterator<S> for Block {
    fn from_iter<I: IntoIterator<Item = S>>(lines: I) -> Self {
        let mut b = Block::default();
        for l in lines {
            b.push(l.as_ref());
        }
        b
    }
}

/// Where a reader's lines go: a list of strings, or a `Block`.
pub trait LineOut {
    fn line(&mut self, line: &str);
}

impl LineOut for Vec<String> {
    fn line(&mut self, line: &str) {
        self.push(line.to_string());
    }
}

impl LineOut for Block {
    fn line(&mut self, line: &str) {
        self.push(line);
    }
}

/// What the app tells its readers, and they it.
#[derive(Default, Debug)]
pub struct Gate {
    /// Nothing is to be read (`:pause`).
    pub paused: AtomicBool,
    /// Bytes of lines that were sent and that the app has not taken yet.
    pub waiting: AtomicU64,
    /// The most of them there may be (0: any number).  A reader that has
    /// more waiting reads no further: what it has read is memory nless
    /// holds, and under a limit on the memory a file is not to be read
    /// into it faster than its lines are taken in and let go.
    pub most: AtomicU64,
    /// The most that waited since this was last asked ([`Gate::peak`]).
    /// The app takes all that waits before it looks, so what waits when
    /// it looks says nothing of how far behind it was in between.
    peak: AtomicU64,
    /// Inputs that are to be closed (`:disconnect`): their readers stop,
    /// and a pipe's writer is let go with a broken pipe.
    closed: std::sync::Mutex<Vec<usize>>,
    /// Whether there is one (so that a reader does not take the lock for
    /// every read to find that there is none).
    closing: AtomicBool,
}

/// How a reader ended.
#[derive(Debug, PartialEq)]
pub struct Ended {
    pub error: Option<String>,
    /// `Done` was sent already: a file that was followed past its end,
    /// and then closed.
    said: bool,
}

impl Ended {
    fn tell(self, tx: &Sender<Event>, source: usize) {
        if !self.said || self.error.is_some() {
            let _ = tx.send(Event::Done { source, error: self.error });
        }
    }
}

impl Gate {
    /// Close input `source`: its reader ends within a tenth of a second.
    pub fn close(&self, source: usize) {
        let mut closed = self.closed.lock().unwrap_or_else(|e| e.into_inner());
        if !closed.contains(&source) {
            closed.push(source);
        }
        self.closing.store(true, Ordering::Relaxed);
    }

    pub fn is_closed(&self, source: usize) -> bool {
        self.closing.load(Ordering::Relaxed) && self.closed.lock().unwrap_or_else(|e| e.into_inner()).contains(&source)
    }

    fn full(&self) -> bool {
        let most = self.most.load(Ordering::Relaxed);
        most > 0 && self.waiting.load(Ordering::Relaxed) > most
    }

    /// The most bytes that waited at one time since this was last called.
    pub fn peak(&self) -> u64 {
        let now = self.waiting.load(Ordering::Relaxed);
        self.peak.swap(now, Ordering::Relaxed).max(now)
    }

    /// The app has taken lines of so many bytes.
    pub fn took(&self, bytes: usize) {
        let _ = self.waiting.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |w| Some(w.saturating_sub(bytes as u64)));
    }
}

pub enum Event {
    Lines { source: usize, lines: Block, at: f64 },
    Done { source: usize, error: Option<String> },
    /// The source pauses between its writes (see `Pace`): it is being
    /// followed as it writes, not read through as fast as it can be.
    Paced { source: usize },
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

/// Experiment: how `feed` finds the line ends.  0: a byte at a time, in a
/// copy of the bytes.  1: with `memchr`, in a copy of the bytes.  2: with
/// `memchr` in the bytes as they were read, checked as UTF-8 once.
pub static LINE_SCAN: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(2);

/// Splits a byte stream into lines across reads.
#[derive(Default)]
pub struct LineSplitter {
    /// The start of a line whose end has not been read: no line end in
    /// it, but for a last `\r` that a `\n` may follow.
    pending: Vec<u8>,
    at_start: bool,
}

impl LineSplitter {
    pub fn new() -> Self {
        LineSplitter { pending: Vec::new(), at_start: true }
    }

    /// Complete lines in `data` (plus what was left over before).
    pub fn feed<O: LineOut>(&mut self, data: &[u8], out: &mut O) {
        match LINE_SCAN.load(std::sync::atomic::Ordering::Relaxed) {
            0 => self.feed_loop(data, out),
            1 => self.feed_copy(data, out),
            _ => self.feed_in_place(data, out),
        }
    }

    /// The lines are cut from `data` where it lies.  Only a line that
    /// runs over two reads is put together in `pending`, and the bytes
    /// are checked as UTF-8 once for all the lines of a read.
    fn feed_in_place<O: LineOut>(&mut self, mut data: &[u8], out: &mut O) {
        if self.at_start {
            // the first line may start with a byte order mark
            return self.feed_copy(data, out);
        }
        if data.is_empty() {
            return;
        }
        if !self.pending.is_empty() {
            // the line that was not at its end
            let mut line = std::mem::take(&mut self.pending);
            if line.last() == Some(&b'\r') {
                line.pop();
                if data[0] == b'\n' {
                    data = &data[1..];
                }
            } else {
                let Some(k) = memchr::memchr2(b'\n', b'\r', data) else {
                    line.extend_from_slice(data);
                    self.pending = line;
                    return;
                };
                if data[k] == b'\r' && k + 1 == data.len() {
                    // A "\n" may follow in the next read
                    line.extend_from_slice(data);
                    self.pending = line;
                    return;
                }
                line.extend_from_slice(&data[..k]);
                data = &data[k + if data[k] == b'\r' && data[k + 1] == b'\n' { 2 } else { 1 }..];
            }
            self.emit(&line, out);
            line.clear();
            // its room is kept for the next line that is cut in two
            self.pending = line;
        }
        // `whole`: where the last line that ends in `data` ends
        let whole = match memchr::memrchr2(b'\n', b'\r', data) {
            // A "\n" may follow a last "\r" in the next read
            Some(j) if data[j] == b'\r' && j + 1 == data.len() => memchr::memrchr2(b'\n', b'\r', &data[..j]).map_or(0, |j| j + 1),
            Some(j) => j + 1,
            None => 0,
        };
        // a line ends at an ASCII byte, so every line of valid text is valid
        let text = std::str::from_utf8(&data[..whole]).ok();
        let mut start = 0;
        // (one search for all the ends: a search for each costs more than
        // the line does)
        for i in memchr::memchr2_iter(b'\n', b'\r', &data[..whole]) {
            if i < start {
                // the "\n" of a "\r\n"
                continue;
            }
            match text {
                Some(t) => out.line(&t[start..i]),
                None => self.emit(&data[start..i], out),
            }
            start = i + if data[i] == b'\r' && data.get(i + 1) == Some(&b'\n') { 2 } else { 1 };
        }
        self.pending.extend_from_slice(&data[whole..]);
    }

    /// `feed` with `memchr` over a copy of the bytes: kept to time against.
    fn feed_copy<O: LineOut>(&mut self, data: &[u8], out: &mut O) {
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
    fn feed_loop<O: LineOut>(&mut self, data: &[u8], out: &mut O) {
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
    pub fn finish<O: LineOut>(&mut self, out: &mut O) {
        let mut rest = std::mem::take(&mut self.pending);
        if rest.last() == Some(&b'\r') {
            rest.pop();
        }
        if !rest.is_empty() {
            self.emit(&rest, out);
        }
    }

    fn emit<O: LineOut>(&mut self, bytes: &[u8], out: &mut O) {
        let owned;
        let mut s = match std::str::from_utf8(bytes) {
            Ok(s) => s,
            Err(_) => {
                owned = decode_ignore(bytes);
                &owned
            }
        };
        if self.at_start {
            self.at_start = false;
            s = s.strip_prefix('\u{feff}').unwrap_or(s);
        }
        out.line(s);
    }
}

pub(crate) fn looks_like_json<'a>(lines: impl IntoIterator<Item = &'a str>) -> bool {
    let Some(first) = lines.into_iter().map(crate::pyfmt::py_strip).find(|l| !l.is_empty())
    else {
        return false;
    };
    // "{" alone opens a pretty-printed object: flatten_json_lines (spec
    // §2) turns it into one line, as the pipe's regrouping does here
    if first == "{" {
        return true;
    }
    // "[" opens an array, on this line or over the next ones, but also
    // many log lines (`[08:00:00.000] <worker-1> ...`, `[INFO] ...`): those
    // are wrong as JSON before the line ends, and no later line can mend it
    if first.starts_with('[') {
        return crate::pyfmt::json_loads(first).is_ok() || !broken_json(first);
    }
    first.starts_with('{')
        && crate::pyfmt::json_loads(first.trim_end_matches(',')).is_ok()
}

/// `text` starts with something that is not JSON, however it goes on
/// (text that only stops short is not broken).
fn broken_json(text: &str) -> bool {
    let mut it = serde_json::Deserializer::from_str(text).into_iter::<serde_json::Value>();
    matches!(it.next(), Some(Err(e)) if !e.is_eof())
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
                // wrong from its start, which more lines will not change:
                // holding it would only keep a live source off the screen
                return Some(std::mem::take(lines));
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

/// A read that waited this long found the source with nothing to write.
const PAUSE: Duration = Duration::from_millis(2);
/// The time over which a source's pauses are added up.
const PACE_WINDOW: Duration = Duration::from_millis(250);

/// Tells a source that is followed as it writes from one that is read
/// through.  Something already written (`cat`, `zcat`, `grep`, `awk`, the
/// history `kubectl logs -f` starts with) comes without a break, however
/// slowly: measured, their reads wait a fraction of a millisecond.  A live
/// source stops between its writes, and when those stops take up more
/// than two thirds of a window it is live, whatever its rate: 500,000
/// lines a second written every hundredth of a second are as live as 10.
/// One stop, as when the writer loses the processor for a moment, is not
/// enough, and the wait for the first byte (`sort`, a query) is no stop
/// between writes.  A tool that hands on what it read in large blocks with
/// work between them (`bzcat`) cannot be told from a live source this way.
struct Pace {
    /// When the window began; None until the source has written something.
    since: Option<Instant>,
    paused: Duration,
}

impl Pace {
    fn new() -> Self {
        Pace { since: None, paused: Duration::ZERO }
    }

    /// A read came back after `waited`; true when a window ends in which
    /// the source was paused more than two thirds of the time.
    fn read_took(&mut self, waited: Duration) -> bool {
        let Some(since) = self.since else {
            self.since = Some(Instant::now());
            return false;
        };
        if waited >= PAUSE {
            self.paused += waited;
        }
        let window = since.elapsed();
        if window < PACE_WINDOW {
            return false;
        }
        let paced = self.paused * 3 > window * 2;
        *self = Pace { since: Some(Instant::now()), paused: Duration::ZERO };
        paced
    }
}

struct Batcher<'a> {
    source: usize,
    json: Option<bool>,
    json_like: Option<bool>,
    /// Lines of a JSON document that is not complete yet.
    held: Vec<String>,
    tx: &'a Sender<Event>,
    gate: &'a Gate,
}

impl Batcher<'_> {
    /// Send `batch`; false when it is an incomplete JSON document that
    /// should be held (its lines are kept in `held`).
    fn send(&mut self, batch: &mut Block, force: bool) -> bool {
        if batch.is_empty() && self.held.is_empty() {
            return true;
        }
        let json = self.json;
        let jl = *self
            .json_like
            .get_or_insert_with(|| json == Some(true) || (json.is_none() && looks_like_json(batch.iter())));
        // JSON lines with nothing held from before pass as they are, which
        // is what `json_batch` makes of them: they are not copied a line at
        // a time to find that out
        let as_they_are = self.held.is_empty() && !batch.is_empty() && crate::pyfmt::json_loads(batch.get(0)).is_ok();
        let lines = if jl && !as_they_are {
            self.held.extend(std::mem::take(batch).iter().map(str::to_string));
            match json_batch(&mut self.held, force) {
                Some(l) => l.into_iter().collect(),
                None => return false,
            }
        } else {
            // room for as much again: a batch that grows from nothing is
            // copied over and over on the way
            let next = Block::with_room(batch.text.len().min(Block::MOST_ROOM), batch.starts.len().min(1 << 20));
            std::mem::replace(batch, next)
        };
        let size = lines.text().len() as u64;
        self.gate.peak.fetch_max(self.gate.waiting.fetch_add(size, Ordering::Relaxed) + size, Ordering::Relaxed);
        let _ = self.tx.send(Event::Lines { source: self.source, lines, at: now() });
        true
    }
}

/// Read `reader` to the end, sending batches.  `json` is the -d json flag
/// (Some(true)), another delimiter (Some(false)) or inference (None).
#[cfg(test)]
pub fn pump(reader: impl Read, source: usize, json: Option<bool>, tx: &Sender<Event>) -> Option<String> {
    pump_inner(reader, source, json, tx, false, &Gate::default(), None).error
}

/// Tell a command whose output is no longer read to end, and see that it
/// has: it is asked to (so that it can tidy up), and killed if it has not
/// ended two seconds on.
pub fn end_child(mut child: Child) {
    // SAFETY: a signal to a process of ours that was not waited for yet,
    // so the id is still its own.
    #[cfg(unix)]
    unsafe {
        libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
    }
    #[cfg(not(unix))]
    let _ = child.kill();
    thread::spawn(move || {
        for _ in 0..40 {
            if !matches!(child.try_wait(), Ok(None)) {
                return;
            }
            thread::sleep(Duration::from_millis(50));
        }
        let _ = child.kill();
        let _ = child.wait();
    });
}

/// The descriptor of a pipe, to wait on (`readable`).
#[cfg(unix)]
fn fd_of(f: &impl std::os::fd::AsRawFd) -> Option<i32> {
    Some(f.as_raw_fd())
}

#[cfg(not(unix))]
fn fd_of<T>(_: &T) -> Option<i32> {
    None
}

/// Wait until `fd` has something to read (or has ended); false when the
/// input was closed first.  A read of a pipe waits for its writer for as
/// long as the writer is quiet, and could not be told to stop.
#[cfg(unix)]
fn readable(fd: Option<i32>, gate: &Gate, source: usize) -> bool {
    let Some(fd) = fd else { return !gate.is_closed(source) };
    let mut p = libc::pollfd { fd, events: libc::POLLIN, revents: 0 };
    loop {
        if gate.is_closed(source) {
            return false;
        }
        // SAFETY: `p` is one pollfd, and it is ours for the call.
        match unsafe { libc::poll(&mut p, 1, 100) } {
            0 => {}
            n if n < 0 && std::io::Error::last_os_error().kind() == std::io::ErrorKind::Interrupted => {}
            // (an error is the read's to report)
            _ => return true,
        }
    }
}

#[cfg(not(unix))]
fn readable(_: Option<i32>, gate: &Gate, source: usize) -> bool {
    !gate.is_closed(source)
}

/// Put nothing where stdin was: the pipe is closed, and its writer gets a
/// broken pipe when it next writes.  (Descriptor 0 stays taken, so that
/// no file opened later is found there.)
#[cfg(unix)]
fn close_stdin() {
    use std::os::fd::AsRawFd;
    if let Ok(null) = std::fs::File::open("/dev/null") {
        // SAFETY: both descriptors are open; dup2 closes what 0 was.
        unsafe { libc::dup2(null.as_raw_fd(), 0) };
    }
}

#[cfg(not(unix))]
fn close_stdin() {}

/// `pump`, but a file is followed like `tail -f`: at the end it sends
/// Done once (everything there has been read) and keeps polling.
///
/// While `paused` is set nothing is read (`:pause`).  Nothing is lost by
/// it: a pipe fills and its writer waits, and a file is still there.
///
/// When the input is closed (`Gate::close`) the reader ends, wherever it
/// waits; `fd` is the pipe it reads, which is waited on so that it ends
/// while the writer is quiet too.  The lines read whole are sent.
fn pump_inner(
    mut reader: impl Read,
    source: usize,
    json: Option<bool>,
    tx: &Sender<Event>,
    follow: bool,
    gate: &Gate,
    fd: Option<i32>,
) -> Ended {
    let paused = &gate.paused;
    let shut = || gate.is_closed(source);
    let mut caught_up = false;
    let mut split = LineSplitter::new();
    let mut buf = vec![0u8; 1 << 20];
    let mut batch = Block::default();
    let mut held_since: Option<Instant> = None;
    let mut first = true;
    let mut out = Batcher { source, json, json_like: None, held: Vec::new(), tx, gate };
    let mut pace = Pace::new();
    loop {
        if paused.load(Ordering::Relaxed) {
            // what was read is shown: only the reading stops
            if out.send(&mut batch, false) {
                (first, held_since) = (false, None);
            }
            while paused.load(Ordering::Relaxed) && !shut() {
                thread::sleep(Duration::from_millis(50));
            }
            // (the wait was ours, not the source's)
            pace = Pace::new();
        }
        // (a wait that is long is for a stream that is full: it is not
        // looked at a thousand times a second)
        let mut waits = 0;
        while gate.full() && !paused.load(Ordering::Relaxed) && !shut() {
            thread::sleep(Duration::from_millis(if waits < 200 { 1 } else { 20 }));
            waits += 1;
        }
        let asked = Instant::now();
        if !readable(fd, gate, source) {
            // (a line that was cut short by the close is not a line of
            // the input, and is not shown as one)
            out.send(&mut batch, true);
            return Ended { error: None, said: caught_up };
        }
        let read = reader.read(&mut buf);
        // a file is all there when it is opened: a slow disk is not a pause
        if !follow && pace.read_took(asked.elapsed()) {
            let _ = tx.send(Event::Paced { source });
        }
        let n = match read {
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
            Err(e) => return Ended { error: Some(e.to_string()), said: false },
        };
        split.feed(&buf[..n], &mut batch);
        // lines to send: new ones, or a JSON document held for its end
        let lines = batch.len() + out.held.len();
        if lines > 0 && held_since.is_none() {
            held_since = Some(Instant::now());
        }
        // The first batch goes at once so the screen fills quickly; later
        // ones when the window passes or the batch is large.
        let waited = held_since.map(|t| t.elapsed()).unwrap_or_default();
        // A short read means the pipe is drained: nothing is gained by waiting
        // (a blocked read could hold these lines for as long as the
        // source is quiet).
        // (nor is a batch to be more than may wait, where that is held to)
        let most = gate.most.load(Ordering::Relaxed);
        let due = first || n < buf.len() || waited >= BATCH_WINDOW || lines >= 100_000 || (most > 0 && batch.text().len() as u64 >= most);
        if due && lines > 0 && out.send(&mut batch, waited >= JSON_HOLD) {
            first = false;
            held_since = None;
        }
    }
    split.finish(&mut batch);
    out.send(&mut batch, true);
    Ended { error: None, said: false }
}

/// Start reading stdin, a file or a command on a thread.
pub enum Source {
    Stdin,
    File(String),
    Command(String),
}

pub fn spawn(src: Source, source: usize, json: Option<bool>, tx: Sender<Event>, paused: Arc<Gate>) -> Option<Child> {
    match src {
        Source::Stdin => {
            thread::spawn(move || {
                let stdin = std::io::stdin();
                let fd = fd_of(&stdin);
                let end = pump_inner(stdin.lock(), source, json, &tx, false, &paused, fd);
                if paused.is_closed(source) {
                    close_stdin();
                }
                end.tell(&tx, source);
            });
            None
        }
        Source::File(path) => {
            thread::spawn(move || {
                let end = match std::fs::File::open(&path) {
                    // a regular file is followed for appended lines
                    Ok(f) if f.metadata().is_ok_and(|m| m.is_file()) => pump_inner(f, source, json, &tx, true, &paused, None),
                    // (a named pipe: closed when the reader ends)
                    Ok(f) => {
                        let fd = fd_of(&f);
                        pump_inner(f, source, json, &tx, false, &paused, fd)
                    }
                    Err(e) => Ended { error: Some(format!("{path}: {e}")), said: false },
                };
                end.tell(&tx, source);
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
                        // (the pipe is closed when the reader ends)
                        let fd = fd_of(&out);
                        pump_inner(out, source, json, &tx, false, &paused, fd).tell(&tx, source);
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
                a.feed_copy(chunk, &mut fast);
                b.feed_loop(chunk, &mut slow);
                assert_eq!(a.pending, b.pending, "in pieces of {size}");
            }
            a.finish(&mut fast);
            b.finish(&mut slow);
            assert_eq!(fast, slow, "in pieces of {size}");
            assert_eq!(fast, ["one", "two", "three", "four", "", "", "", "", "", "five, six", "last"]);
        }
    }

    /// Lines cut from the bytes where they lie are the lines cut a byte
    /// at a time, into a block or a list, however the bytes are dealt out:
    /// with every line end, bytes that are not UTF-8 (alone, in the
    /// middle of a character, across a read), and a byte order mark.
    #[test]
    fn lines_cut_in_place_are_the_same_lines() {
        let texts: [&[u8]; 6] = [
            b"\xef\xbb\xbfone\ntwo\r\nthree\rfour\r\r\n\n\n\r\rfive, six\xff\r\nlast\r",
            "caf\u{e9},na\u{ef}ve\n\u{65e5}\u{672c}\u{8a9e}\r\n\u{1f600} end\rtail".as_bytes(),
            b"a\xe6\x97\nb\xa5c\r\n\xf0\x9f\n\x98\x80d\n\xffe\xfe\rf",
            b"\xff\xef\xbb\xbfx\ny\n",
            b"no line end at all",
            b"\r\n\r\n\r\r\n\n",
        ];
        let mut dice = 7u32;
        let mut roll = |n: usize| {
            dice = dice.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (dice >> 8) as usize % n
        };
        // made-up text of every kind of byte that matters here
        let pieces: [&[u8]; 9] = [b"\n", b"\r", b"\r\n", b"a", b"bc,d", b"\xc3\xa9", b"\xe6\x97\xa5", b"\xff", b"\xc3"];
        let mut made = vec![];
        for _ in 0..40 {
            let mut t = vec![];
            for _ in 0..1 + roll(60) {
                t.extend_from_slice(pieces[roll(pieces.len())]);
            }
            made.push(t);
        }
        let cut = |data: &[u8], size: usize, way: u8| {
            let (mut s, mut list, mut block) = (LineSplitter::new(), Vec::<String>::new(), Block::default());
            let mut t = LineSplitter::new();
            for chunk in data.chunks(size) {
                match way {
                    0 => s.feed_loop(chunk, &mut list),
                    1 => s.feed_copy(chunk, &mut list),
                    _ => s.feed_in_place(chunk, &mut list),
                }
                t.feed_in_place(chunk, &mut block);
            }
            s.finish(&mut list);
            t.finish(&mut block);
            assert_eq!(block.to_vec(), block.iter().collect::<Vec<_>>());
            (list, block.to_vec())
        };
        for data in texts.iter().copied().chain(made.iter().map(Vec::as_slice)) {
            for size in 1..=data.len() {
                let (slow, _) = cut(data, size, 0);
                for way in 1..3 {
                    let (list, block) = cut(data, size, way);
                    assert_eq!(list, slow, "way {way}, pieces of {size}, {data:?}");
                    assert_eq!(block, slow, "block, pieces of {size}, {data:?}");
                }
            }
        }
        // and with an empty read in the middle
        let (mut s, mut out) = (LineSplitter::new(), Block::default());
        for chunk in [&b"a\r"[..], b"", b"\nb", b"", b"\n"] {
            s.feed(chunk, &mut out);
        }
        s.finish(&mut out);
        assert_eq!(out.to_vec(), ["a", "b"]);
    }

    /// A JSON document that comes in pieces is held as lines and sent
    /// whole, and the lines after it are not lost.
    #[test]
    fn a_held_json_document_is_sent_when_it_is_whole() {
        let lines = all_lines(&["[\n", "{\"a\": 1},\n", "{\"a\": 2}\n", "]\n"], None);
        assert_eq!(lines, [r#"{"a": 1}"#, r#"{"a": 2}"#]);
        let lines = all_lines(&["{\n\"a\": 1\n}\n{\n", "\"a\": 2\n", "}\n"], Some(true));
        assert_eq!(lines, [r#"{"a": 1}"#, r#"{"a": 2}"#]);
    }

    #[test]
    fn a_paused_reader_reads_nothing_until_it_is_let_go() {
        let (tx, rx) = std::sync::mpsc::channel();
        let gate = Arc::new(Gate::default());
        let paused = &gate.paused;
        paused.store(true, Ordering::Relaxed);
        let flag = gate.clone();
        let reader = thread::spawn(move || pump_inner(&b"a\nb\n"[..], 0, None, &tx, false, &flag, None).error);
        thread::sleep(Duration::from_millis(150));
        assert!(rx.try_recv().is_err());
        paused.store(false, Ordering::Relaxed);
        assert_eq!(reader.join().unwrap(), None);
        let Event::Lines { lines, .. } = rx.recv().unwrap() else { panic!() };
        assert_eq!(lines.to_vec(), ["a", "b"]);
    }

    #[test]
    fn a_reader_that_is_paused_or_held_back_ends_when_its_input_is_closed() {
        for held_back in [false, true] {
            let (tx, rx) = std::sync::mpsc::channel();
            let gate = Arc::new(Gate::default());
            if held_back {
                gate.most.store(1, Ordering::Relaxed);
                gate.waiting.store(2, Ordering::Relaxed);
            } else {
                gate.paused.store(true, Ordering::Relaxed);
            }
            let theirs = gate.clone();
            let reader = thread::spawn(move || pump_inner(&b"a\nb\n"[..], 3, None, &tx, false, &theirs, None));
            thread::sleep(Duration::from_millis(100));
            assert!(!reader.is_finished());
            // (another input's close is not its own)
            gate.close(2);
            thread::sleep(Duration::from_millis(100));
            assert!(!reader.is_finished() && !gate.is_closed(3) && gate.is_closed(2));
            gate.close(3);
            assert_eq!(reader.join().unwrap(), Ended { error: None, said: false });
            // nothing was read, so nothing is sent
            assert!(rx.try_recv().is_err());
        }
    }

    /// The case `:disconnect` is for: a writer that says nothing, whose
    /// reader would wait in a read with no end.
    #[cfg(unix)]
    #[test]
    fn a_reader_that_waits_for_a_quiet_writer_ends_when_closed_and_the_writer_gets_a_broken_pipe() {
        use std::io::Write;
        let (read, mut write) = std::io::pipe().unwrap();
        write.write_all(b"a\nb\nhalf a li").unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let gate = Arc::new(Gate::default());
        let theirs = gate.clone();
        let fd = fd_of(&read);
        assert!(fd.is_some());
        let reader = thread::spawn(move || {
            let end = pump_inner(read, 0, None, &tx, false, &theirs, fd);
            end.tell(&tx, 0);
            end_said(tx)
        });
        fn end_said(_: Sender<Event>) {}
        let Event::Lines { lines, .. } = rx.recv().unwrap() else { panic!() };
        assert_eq!(lines.to_vec(), ["a", "b"]);
        thread::sleep(Duration::from_millis(150));
        assert!(!reader.is_finished());
        let asked = Instant::now();
        gate.close(0);
        reader.join().unwrap();
        assert!(asked.elapsed() < Duration::from_millis(1500), "{:?}", asked.elapsed());
        // its end is said once, and the line that was cut short is no line
        let rest: Vec<Event> = rx.iter().collect();
        assert!(matches!(rest[..], [Event::Done { source: 0, error: None }]), "{}", rest.len());
        // the pipe has no reader now
        let err = write.write_all(b"ne\nc\n").and_then(|_| write.flush()).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn a_file_that_is_no_longer_followed_does_not_end_twice() {
        use std::io::Write;
        let path = std::env::temp_dir().join(format!("nless-unfollowed-{}.csv", std::process::id()));
        std::fs::write(&path, "a,b\n1,2\n").unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let gate = Arc::new(Gate::default());
        let (theirs, file) = (gate.clone(), std::fs::File::open(&path).unwrap());
        let reader = thread::spawn(move || {
            let end = pump_inner(file, 0, None, &tx, true, &theirs, None);
            let said = end.said;
            end.tell(&tx, 0);
            said
        });
        // read to its end, which is said, and followed from there
        let Event::Lines { lines, .. } = rx.recv().unwrap() else { panic!() };
        assert_eq!(lines.to_vec(), ["a,b", "1,2"]);
        assert!(matches!(rx.recv().unwrap(), Event::Done { source: 0, error: None }));
        gate.close(0);
        std::fs::OpenOptions::new().append(true).open(&path).unwrap().write_all(b"3,4\n").unwrap();
        assert!(reader.join().unwrap());
        // no second end, and nothing of what was added after
        assert_eq!(rx.iter().count(), 0);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_reader_waits_for_the_app_where_little_may_wait() {
        // 4 MiB of lines, and 64 KiB of them may wait to be taken
        let data: Vec<u8> = (0..65_536).flat_map(|i| format!("{i:063}\n").into_bytes()).collect();
        let all = data.len() as u64;
        let (tx, rx) = std::sync::mpsc::channel();
        let gate = Arc::new(Gate::default());
        gate.most.store(64 << 10, Ordering::Relaxed);
        let theirs = gate.clone();
        let reader = thread::spawn(move || pump_inner(&data[..], 0, None, &tx, false, &theirs, None).error);
        // with nothing taken it stops: no more is read than one read over
        thread::sleep(Duration::from_millis(200));
        let waiting = gate.waiting.load(Ordering::Relaxed);
        assert!(waiting > 0 && waiting < all / 2, "{waiting} of {all}");
        assert!(!reader.is_finished());
        // and goes on as the lines are taken, to the last of them
        let (mut lines, mut bytes) = (0, 0u64);
        for e in rx.iter() {
            let Event::Lines { lines: block, .. } = e else { continue };
            assert!(block.text().len() < 2 << 20, "{}", block.text().len());
            lines += block.len();
            bytes += block.text().len() as u64;
            gate.took(block.text().len());
        }
        assert_eq!(reader.join().unwrap(), None);
        assert_eq!(lines, 65_536);
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 0, "{bytes}");
        // the most that waited is told of once, though none waits now
        let peak = gate.peak();
        assert!(peak >= waiting && peak < all / 2, "{peak} of {all}");
        assert_eq!(gate.peak(), 0);
        // (more may not be taken off than was put on)
        gate.took(10);
        assert_eq!(gate.waiting.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn pretty_json_becomes_lines() {
        let (tx, rx) = std::sync::mpsc::channel();
        let data = b"[\n {\"a\": 1},\n {\"a\": 2}\n]\n";
        pump(&data[..], 0, None, &tx);
        let Event::Lines { lines, .. } = rx.recv().unwrap() else { panic!() };
        assert_eq!(lines.to_vec(), [r#"{"a": 1}"#, r#"{"a": 2}"#]);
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
            .filter(|e| !matches!(e, Event::Paced { .. }))
            .map(|e| match e {
                Event::Lines { source: 3, lines, at } => (lines.to_vec(), at),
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

    fn paced(chunks: usize, gap_ms: u64) -> usize {
        let (tx, rx) = std::sync::mpsc::channel();
        let chunks = std::iter::repeat_n("a,b\n", chunks).collect();
        assert_eq!(pump(Slow(chunks, Duration::from_millis(gap_ms)), 3, None, &tx), None);
        drop(tx);
        rx.iter().filter(|e| matches!(e, Event::Paced { source: 3 })).count()
    }

    #[test]
    fn a_source_that_stops_between_writes_is_paced() {
        // 0.6 s of writes 5 ms apart: two windows, each nearly all pause
        assert!(paced(120, 5) >= 1);
        // the same writes with no break between them
        assert_eq!(paced(120, 0), 0);
        // too short to tell
        assert_eq!(paced(10, 5), 0);
    }

    #[test]
    fn one_stop_does_not_make_a_source_paced() {
        let window_over = || Pace { since: Some(Instant::now() - PACE_WINDOW), paused: Duration::ZERO };
        // 40 ms lost in a quarter of a second of steady reading
        assert!(!window_over().read_took(Duration::from_millis(40)));
        // paused for half of the time: a tool with work to do between blocks
        assert!(!window_over().read_took(PACE_WINDOW / 2));
        assert!(window_over().read_took(PACE_WINDOW * 4 / 5));
        // the wait for the first byte, however long, is not a pause
        let mut p = Pace::new();
        assert!(!p.read_took(Duration::from_secs(5)));
        assert!(!p.read_took(Duration::ZERO));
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

    /// A clock time or a level in brackets is wrong as JSON from the
    /// start: the lines are not kept back for the end of a document.
    #[test]
    fn log_lines_that_start_with_a_bracket_are_not_held() {
        for chunks in [
            ["[08:00:00.000] <worker-1> order=1 :: ok\n", "[08:00:00.010] <worker-2> order=2 :: ok\n"],
            ["[INFO] started\n", "[WARN] slow\n"],
            ["[2026-01-05 10:00:00] started\n", "[2026-01-05 10:00:01] slow\n"],
        ] {
            let b = batches(&chunks, 30, None);
            let want: Vec<Vec<String>> = chunks.iter().map(|c| vec![c.trim_end().to_string()]).collect();
            assert_eq!(b.iter().map(|b| b.0.clone()).collect::<Vec<_>>(), want);
            assert!(b[1].1 >= b[0].1 + 0.02, "{b:?}");
            assert!(!looks_like_json(chunks.iter().copied()));
        }
        // an array that has only begun is still waited for
        assert!(looks_like_json(["[", "{\"a\": 1},"]));
        assert!(looks_like_json(["[{\"a\": 1},"]));
        assert_eq!(json_batch(&mut vec!["[".into(), "{\"a\": 1},".into()], false), None);
        assert_eq!(all_lines(&["[\n{\"a\": 1},\n", "{\"a\": 2}\n]\n"], None), [r#"{"a": 1}"#, r#"{"a": 2}"#]);
        // a document that goes wrong after its first line is given up at once
        let mut held = vec!["[".to_string(), "08:00 x".to_string()];
        assert_eq!(json_batch(&mut held, false), Some(vec!["[".to_string(), "08:00 x".to_string()]));
    }

    #[test]
    fn a_command_is_read_to_its_end() {
        let (tx, rx) = std::sync::mpsc::channel();
        let child = spawn(Source::Command("echo hello; echo world".into()), 0, None, tx, Arc::default());
        let mut lines = vec![];
        for e in rx.iter() {
            match e {
                Event::Lines { lines: l, .. } => lines.extend(l.to_vec()),
                Event::Done { error, .. } => assert_eq!(error, None),
                _ => {}
            }
        }
        assert_eq!(lines, ["hello", "world"]);
        child.unwrap().wait().unwrap();
    }
}
