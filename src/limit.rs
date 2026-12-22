//! Keeping what a stream holds within bounds: a limit on its lines, taking
//! the old ones out, stopping the reading, and telling the user when the
//! memory runs short ([`crate::memory`]).
//!
//! Lines that are taken out are gone as if they had not been read, but
//! for one count ([`crate::store::Lines::gone`]) that the status bar and
//! the row accounting show: a row that is not in a total is told of.

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use crate::app::{App, Severity, commas};
use crate::buffer::Buffer;
use crate::memory::{self, Level, Sample};
use crate::store::moved_to;

/// Who set the limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LimitFrom {
    /// `--max-lines`.
    Flag,
    /// `max_lines` in the config (`:set max-lines`).
    Setting,
    /// `:limit`, or the choice made when the memory ran short.
    Command,
}

/// The newest lines of each stream that are kept.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limit {
    pub lines: usize,
    pub from: LimitFrom,
}

/// What is done when a limit is reached (`--at-limit`, `:set at-limit`,
/// `:limit 100k pause`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AtLimit {
    /// The oldest lines go as new ones come.
    #[default]
    Drop,
    /// Reading stops: every line that was read is kept, and the input
    /// waits until there is room ([`App::room_left`]).
    Pause,
    /// The input is closed ([`App::disconnect`]): every line read up to
    /// the limit is kept, and the writer is let go.
    Close,
}

impl AtLimit {
    pub fn parse(text: &str) -> Option<AtLimit> {
        match text.trim().to_lowercase().as_str() {
            "drop" | "roll" => Some(AtLimit::Drop),
            "pause" => Some(AtLimit::Pause),
            "disconnect" | "close" => Some(AtLimit::Close),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            AtLimit::Drop => "drop",
            AtLimit::Pause => "pause",
            AtLimit::Close => "disconnect",
        }
    }

    /// No line goes for the limit: the stream takes no more at it.
    pub fn holds(self) -> bool {
        self != AtLimit::Drop
    }
}

/// An input that was closed by nless (`:disconnect`, or at a limit).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Closed {
    /// For a limit, and not for `:disconnect`.
    pub at_limit: bool,
    /// Lines that had been read past the limit when the input was closed,
    /// and are not kept.
    pub past: usize,
    /// The lines the stream held when it was closed.
    pub at: usize,
    /// Only files were closed: they are read to where they ended then,
    /// and what is added to them is not.
    pub files: bool,
}

/// What `:disconnect` did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disconnected {
    /// A pipe or a command was closed.
    Closed,
    /// Only files: they are no longer followed.
    Unfollowed,
    /// Nothing was open.
    Ended,
}

/// How long a stream is full under a limit on the memory before its input
/// is closed for it ([`App::close_full`]).
const SETTLED: Duration = Duration::from_secs(1);

/// `--at-limit`.
pub fn at_limit_flag(text: &str) -> Result<AtLimit, String> {
    AtLimit::parse(text).ok_or_else(|| format!("{}: drop (the oldest lines go), pause (reading waits) or disconnect (the input is closed)", text.trim()))
}

/// What a run starts with: the flag, else what is saved.
pub fn at_limit_at_start(flag: Option<AtLimit>, saved: &str) -> AtLimit {
    flag.or_else(|| AtLimit::parse(saved)).unwrap_or_default()
}

/// `100k pause` is (`100k`, pause): what `:limit` was given, and what is
/// to be done at the limit if it was said.
pub fn split_at_limit(args: &str) -> (&str, Option<AtLimit>) {
    let t = args.trim();
    let (rest, last) = t.rsplit_once(char::is_whitespace).unwrap_or(("", t));
    match AtLimit::parse(last) {
        Some(m) => (rest.trim(), Some(m)),
        None => (t, None),
    }
}

/// The limit a run starts with: `--max-lines` (0 turns the saved one off
/// for the run), else the saved one.
pub fn at_start(flag: Option<usize>, saved: usize) -> Option<Limit> {
    match flag {
        Some(0) => None,
        Some(n) => Some(Limit { lines: n, from: LimitFrom::Flag }),
        None => (saved > 0).then_some(Limit { lines: saved, from: LimitFrom::Setting }),
    }
}

/// `100000`, `100,000`, `100k`, `2m`: a number of lines.  None for `off`
/// (and 0); an error for anything else.
pub fn parse_lines(text: &str) -> Result<Option<usize>, String> {
    let t = text.trim().to_lowercase().replace([',', '_'], "");
    if matches!(t.as_str(), "off" | "none" | "0") {
        return Ok(None);
    }
    let (digits, times) = match t.strip_suffix('k') {
        Some(d) => (d, 1_000),
        None => match t.strip_suffix('m') {
            Some(d) => (d, 1_000_000),
            None => (t.as_str(), 1),
        },
    };
    match digits.parse::<usize>().ok().and_then(|n| n.checked_mul(times)) {
        Some(0) => Ok(None),
        Some(n) => Ok(Some(n)),
        None => Err(format!("Not a number of lines: {} (a number, 100k, 2m, or off)", text.trim())),
    }
}

/// `--max-lines`: a number as `:limit` takes it (`100k`), 0 for off.
pub fn lines_flag(text: &str) -> Result<usize, String> {
    parse_lines(text).map(|n| n.unwrap_or(0))
}

/// What nless may hold in all (`--max-memory`, `:set max-memory`,
/// `:limit 500mb`).  It is kept by holding each stream to the newest of
/// its lines that fit ([`App::fit_memory`]).
#[derive(Clone, Copy, Debug)]
pub struct MemoryLimit {
    pub bytes: u64,
    pub from: LimitFrom,
    /// What nless takes apart from the rows, as the readings have shown it.
    rest: Option<u64>,
    /// The user was told that the limit is less than that.
    told: bool,
    /// What the rows take for a thousand bytes they fill (1000 and more).
    pub cost: u16,
    /// The last readings of that, while they are taken.
    seen: [u16; SEEN],
    /// No line has gone for the limit since it was set, or since the
    /// memory was last given back: the readings say what the rows take.
    growing: bool,
    /// Lines went for the limit since the last reading.
    cut: bool,
    /// Lines went for it since the memory was last given back.
    loose: bool,
    /// When that was.
    given: Option<Instant>,
}

/// The part of a limit on the memory that is taken in between two
/// readings.
pub fn part(bytes: u64) -> u64 {
    (bytes / 16).max(1 << 20)
}

/// The bytes of lines taken in a frame under a limit on the memory, and
/// that may wait with the readers ([`crate::input::Gate`]): the lines over
/// the limit go at the end of a frame, and until then they are held.
pub fn frame(bytes: u64) -> u64 {
    part(bytes) / 8
}

/// The same under a limit on the lines.  Where reading stops at it, what
/// is read past it is held until there is room, and is not to be much.
const HELD_BACK: u64 = 4 << 20;

/// Where the oldest lines go, a file is not to be read into the memory
/// whole before they do (3.2 GB at the most for a 1.5 GB file held to
/// 100,000 lines, without this).  It is read as fast with this much on
/// its way as with all of it; with a quarter of this it took twice as long.
const ON_ITS_WAY: u64 = 16 << 20;

pub fn may_wait(memory: Option<MemoryLimit>, lines: Option<Limit>, at: AtLimit) -> u64 {
    match (memory, lines, at) {
        (Some(m), ..) => frame(m.bytes),
        (None, Some(_), AtLimit::Pause | AtLimit::Close) => HELD_BACK,
        (None, Some(_), AtLimit::Drop) => ON_ITS_WAY,
        _ => 0,
    }
}

/// The readings `cost` is the least of: lines that go are gone for good,
/// and none is to go for one reading that was out.
const SEEN: usize = 2;

/// The rows are not held to take more than three times what they fill.
const DEAREST: u64 = 3000;

/// Rows under this say little of what rows take.
const WEIGHED: u64 = 8 << 20;

/// The memory that lines taken out have left is given back no more often.
const GIVE_EVERY: Duration = Duration::from_secs(2);

impl MemoryLimit {
    pub fn new(bytes: u64, from: LimitFrom) -> Self {
        MemoryLimit { bytes, from, rest: None, told: false, cost: 1000, seen: [0; SEEN], growing: true, cut: false, loose: false, given: None }
    }

    /// The memory was given back: the readings say again what rows take.
    fn given_back(&mut self, now: Instant) {
        self.growing = true;
        self.seen = [0; SEEN];
        (self.cut, self.loose) = (false, false);
        self.given = Some(now);
    }
}

/// The limit on the memory a run starts with: `--max-memory` (0 turns
/// the saved one off for the run), else the saved one.
pub fn memory_at_start(flag: Option<u64>, saved_mb: usize) -> Option<MemoryLimit> {
    match flag {
        Some(0) => None,
        Some(bytes) => Some(MemoryLimit::new(bytes, LimitFrom::Flag)),
        None => (saved_mb > 0).then(|| MemoryLimit::new((saved_mb as u64) << 20, LimitFrom::Setting)),
    }
}

/// `500mb`, `1.5gb`, `2g`: a size in memory, in bytes.  None for `off`
/// (and 0); an error for anything else, a number with no unit too.
pub fn parse_memory(text: &str) -> Result<Option<u64>, String> {
    let t = text.trim().to_lowercase().replace([',', '_', ' '], "");
    if matches!(t.as_str(), "off" | "none" | "0") {
        return Ok(None);
    }
    let err = || format!("Not a size: {} (500mb, 2gb, or off)", text.trim());
    let unit_at = t.find(|c: char| !(c.is_ascii_digit() || c == '.')).ok_or_else(err)?;
    let (number, unit) = t.split_at(unit_at);
    let times: u64 = match unit {
        "k" | "kb" | "kib" => 1 << 10,
        "m" | "mb" | "mib" => 1 << 20,
        "g" | "gb" | "gib" => 1 << 30,
        "t" | "tb" | "tib" => 1 << 40,
        _ => return Err(err()),
    };
    match number.parse::<f64>() {
        Ok(n) if n.is_finite() => Ok(Some((n * times as f64) as u64).filter(|b| *b > 0)),
        _ => Err(err()),
    }
}

/// `--max-memory`: 0 for off.
pub fn memory_flag(text: &str) -> Result<u64, String> {
    parse_memory(text).map(|b| b.unwrap_or(0))
}

/// What `:limit` was given.
#[derive(Debug, PartialEq, Eq)]
pub enum Asked {
    Off,
    Lines(usize),
    Memory(u64),
}

/// `100k` and `2m` are numbers of lines; a size says so: `500mb`, `2gb`.
pub fn parse_limit(text: &str) -> Result<Asked, String> {
    let t = text.trim().to_lowercase();
    if t.ends_with('b') || t.ends_with('g') {
        return parse_memory(text).map(|b| b.map_or(Asked::Off, Asked::Memory));
    }
    match parse_lines(text) {
        Ok(n) => Ok(n.map_or(Asked::Off, Asked::Lines)),
        Err(_) => Err(format!("Not a limit: {} (lines: 100k, 2m; memory: 500mb, 2gb; or off)", text.trim())),
    }
}

/// How often the lines that fit a limit on the memory are worked out.
pub const FIT_EVERY: Duration = Duration::from_millis(200);

/// A limit on the memory holds a stream to this many lines at the least.
const FEWEST: usize = 1_000;

/// The newest lines of each stream that fit `room` bytes, from the
/// (lines, bytes) each holds now.  None for a stream with nothing in it
/// to go by.
fn fitting(each: &[(usize, u64)], room: u64) -> Vec<Option<usize>> {
    let all: u64 = each.iter().map(|e| e.1).sum();
    let fit = |&(lines, bytes): &(usize, u64)| {
        if lines == 0 || bytes == 0 {
            return None;
        }
        let fit = if all >= room {
            // too much is held: every stream gives up the same part
            lines as f64 * room as f64 / all as f64
        } else {
            // there is room, and any stream may grow into all of it
            lines as f64 * (1.0 + (room - all) as f64 / bytes as f64)
        };
        Some((fit as usize).max(FEWEST))
    };
    each.iter().map(fit).collect()
}

/// Text this small is taken from every frame; more is taken from in steps.
const SMALL_TEXT: usize = 4 << 20;

impl App {
    /// The lines of stream `si` that may be taken out, as `lo..most`:
    /// after what its tabs were read from (headers, lines left out above
    /// them, tables that have ended), and before what is still being looked
    /// at.  None while a tab is not set up.
    fn droppable(&self, si: usize) -> Option<(usize, usize)> {
        let st = &self.streams[si];
        let (mut lo, mut most) = (0, st.data.lines.len());
        for t in self.groups.iter().flat_map(|g| &g.tabs) {
            if let Some(o) = t.origin.as_ref().filter(|o| o.stream == si) {
                lo = lo.max(o.head());
            }
            if t.stream != si {
                continue;
            }
            if t.buf.is_none() || t.redetect.is_some() {
                return None;
            }
            lo = lo.max(t.parse.head());
            if let Some((_, to)) = &t.unparsed_of {
                most = most.min(*to);
            }
        }
        for tb in &st.data.tables {
            if let Some(end) = tb.end {
                // what is under its end is not known yet
                tb.under_table?;
                lo = lo.max(end as usize);
            }
            if let Some(&s) = tb.suspects.iter().min() {
                most = most.min(s as usize);
            }
        }
        // a stream of joined objects has not read past here
        for other in &self.streams {
            if let Some((parent, read_to)) = other.joined.as_ref().map(|f| f.reads())
                && parent == si
            {
                most = most.min(read_to);
            }
        }
        Some((lo, most))
    }

    /// Take lines `lo..hi` out of stream `si` and bring every tab on it in
    /// line: what it was read from, its rows, the cursor and the marks.
    /// Returns how many went.
    pub fn drop_lines(&mut self, si: usize, lo: usize, hi: usize) -> usize {
        if hi <= lo {
            return 0;
        }
        let slim = self.memory_limit.is_none();
        let App { groups, streams, .. } = self;
        let removed = streams[si].data.drop_lines(lo, hi, slim);
        for st in streams.iter_mut() {
            if let Some(f) = st.joined.as_mut().filter(|f| f.reads().0 == si) {
                f.lines_dropped(lo, hi);
            }
        }
        let st = &mut streams[si];
        for e in st.tables_at.iter_mut() {
            *e = moved_to(*e, lo, hi);
        }
        let data = &st.data;
        for t in groups.iter_mut().flat_map(|g| &mut g.tabs) {
            if let Some(o) = t.origin.as_mut().filter(|o| o.stream == si) {
                o.lines_dropped(lo, hi);
            }
            if t.stream != si {
                continue;
            }
            t.parse.lines_dropped(lo, hi);
            if let Some((_, to)) = t.unparsed_of.as_mut() {
                *to = moved_to(*to, lo, hi);
            }
            t.examples.retain_mut(|e| match (&mut e.spot, removed.get(e.table)) {
                (crate::examples::Spot::Row(r), Some((rows, _))) if !rows.is_empty() => {
                    let there = !rows.contains(&(*r as usize));
                    *r = moved_to(*r as usize, rows.start, rows.end) as u32;
                    there
                }
                _ => true,
            });
            let Some(b) = t.buf.as_mut() else { continue };
            let Some((rows, rejected)) = removed.get(b.table).cloned() else { continue };
            if let Some((table, seen, count)) = t.skip.as_mut()
                && *table == b.table
            {
                *seen -= rejected.min(*seen);
                *count = count.saturating_sub(rejected);
            }
            if rows.is_empty() {
                continue;
            }
            // where a table row is afterwards (a row that went: the one after it)
            let after = |row: u32| moved_to(row as usize, rows.start, rows.end) as u32;
            // a view in the order the rows came keeps its place: the row
            // under the cursor, the rows on the screen, and the marks
            let place = (b.in_table_order() && !b.is_empty()).then(|| {
                let at = |shown: usize| b.row_of(shown.min(b.len() - 1));
                let marks: Vec<(char, u32)> = t.marks.iter().filter(|(_, r)| **r < b.len()).map(|(&c, &r)| (c, at(r))).collect();
                (at(t.row), marks)
            });
            // (an undo step shares the cells until they change)
            for columns in &mut t.column_history {
                Buffer::forget_cells(columns);
            }
            b.rows_dropped(rows.clone());
            b.rebuild(data);
            t.fresh_since = t.fresh_since.map(|f| if f == u32::MAX { f } else { after(f) });
            let last = b.len().saturating_sub(1);
            if let Some((row, marks)) = place {
                let gone = |r: u32| (rows.start as u32..rows.end as u32).contains(&r);
                t.marks = marks.into_iter().filter(|&(_, r)| !gone(r)).map(|(c, r)| (c, b.shown_at(after(r)))).collect();
                if !t.tailing {
                    let to = b.shown_at(after(row)).min(last);
                    t.scroll_y = t.scroll_y.saturating_sub(t.row.saturating_sub(to));
                    t.row = to;
                }
            }
            t.row = if t.tailing { last } else { t.row.min(last) };
            if b.len() < crate::app::COLUMN_WIDTH_SAMPLE_SIZE {
                t.widths_grow = true;
            }
        }
        self.dirty = true;
        hi - lo
    }

    /// Keep the newest `keep` lines of stream `si`, once at least `step`
    /// lines are over.  What its tabs were read from (a header, the lines
    /// above it, a table that has ended) stays, and is not of the `keep`.
    /// Returns how many went.
    pub fn keep_newest(&mut self, si: usize, keep: usize, step: usize) -> usize {
        let Some((lo, most)) = self.droppable(si) else { return 0 };
        let n = self.streams[si].data.lines.len();
        let hi = (lo + n.saturating_sub(lo).saturating_sub(keep)).min(most);
        if hi <= lo || hi - lo < step {
            return 0;
        }
        self.drop_lines(si, lo, hi)
    }

    /// The newest lines stream `si` is held to: the limit on the lines, or
    /// what fits the limit on the memory, if that is less.
    fn kept(&self, si: usize) -> Option<usize> {
        if self.streams[si].own {
            return None;
        }
        match (self.limit.map(|l| l.lines), self.streams[si].fits) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Hold stream `si` to the limits, if there are any.  A stream with
    /// much in it is cut in steps of an eighth of the limit: moving all of
    /// it down for every frame would cost more than the lines are worth.
    pub fn apply_limit(&mut self, si: usize) -> usize {
        if self.at_limit.holds() {
            return 0;
        }
        let Some(keep) = self.kept(si) else { return 0 };
        let step = if self.streams[si].data.lines.held().0 <= SMALL_TEXT { 1 } else { (keep / 8).max(1) };
        let gone = self.keep_newest(si, keep, step);
        if gone > 0
            && let Some(m) = &mut self.memory_limit
        {
            m.loose = true;
            m.cut |= self.streams[si].fits == Some(keep);
        }
        gone
    }

    /// Hold every stream to the limits now, to the line, and give back
    /// the memory of the lines that went.
    fn cut_now(&mut self) -> usize {
        if self.at_limit.holds() {
            return 0;
        }
        let mut gone = 0;
        for si in 0..self.streams.len() {
            let Some(keep) = self.kept(si) else { continue };
            let n = self.keep_newest(si, keep, 1);
            if n > 0 {
                self.streams[si].data.compact();
            }
            gone += n;
        }
        if gone > 0
            && let Some(m) = &mut self.memory_limit
        {
            m.given_back(Instant::now());
        }
        gone
    }

    /// Set the limit, or take it off, and hold every stream to it now.
    pub fn set_limit(&mut self, limit: Option<Limit>) {
        self.limit = limit;
        self.full_told = false;
        self.set_gate();
        self.cut_now();
        self.dirty = true;
    }

    /// Say what is done at a limit.  Lines that waited for room are taken
    /// in with the next frame, and with `Drop` the oldest go for them.
    pub fn set_at_limit(&mut self, at: AtLimit) {
        self.at_limit = at;
        self.full_told = false;
        self.set_gate();
        // (what fits the memory is not the same for the two: with `Drop`
        // lines are held between two cuts, and there is to be room for them)
        if self.memory_limit.is_none() || !self.hold_to_memory_now() {
            self.cut_now();
        }
        self.dirty = true;
    }

    /// Tell the readers how much may wait for the app.
    fn set_gate(&self) {
        self.gate.most.store(may_wait(self.memory_limit, self.limit, self.at_limit), Ordering::Relaxed);
    }

    /// The lines stream `si` can take before it is full, where reading
    /// stops at the limit.  None where no line is held back.
    pub fn room_left(&self, si: usize) -> Option<usize> {
        if !self.at_limit.holds() {
            return None;
        }
        let keep = self.kept(si)?;
        // (a header and what is above it are not of the lines counted)
        let head = self.droppable(si).map_or(0, |d| d.0);
        Some((head + keep).saturating_sub(self.streams[si].data.lines.len()))
    }

    /// A stream is full and reading waits: said once for a limit.
    pub fn tell_full(&mut self) {
        // (an input that is to be closed at the limit waits a moment at
        // the most, and that it was closed is said then)
        if self.at_limit == AtLimit::Close || std::mem::replace(&mut self.full_told, true) {
            return;
        }
        let lines = self.stalled.iter().find_map(|e| match e {
            crate::input::Event::Lines { source, .. } => Some(self.streams[self.inputs[*source].0].data.lines.len()),
            _ => None,
        });
        let held = lines.map_or(String::new(), |n| format!("This input holds {} lines.  ", commas(n)));
        self.notify_titled(
            AT_LIMIT,
            format!(
                "{held}Nothing is dropped: the input waits.\n:limit <more> raises the limit, :drop clears the rows read so far, :limit drop keeps the newest lines instead."
            ),
            Severity::Warning,
            20.0,
        );
    }

    /// Set the limit on the memory, or take it off.  It holds nothing
    /// until a reading is taken ([`App::hold_to_memory_now`]).
    pub fn set_memory_limit(&mut self, limit: Option<MemoryLimit>) {
        self.memory_limit = limit;
        self.full_told = false;
        self.set_gate();
        for st in &mut self.streams {
            st.fits = None;
        }
        self.dirty = true;
    }

    /// (lines, bytes) of each stream: the bytes its lines, its columns and
    /// the views of its tabs fill.
    pub fn rows_filled(&self) -> Vec<(usize, u64)> {
        // (nless's own feed is not held to a limit: it is no part of this)
        let of = |s: &crate::app::Stream| if s.own { (0, 0) } else { (s.data.lines.len(), s.data.filled() as u64) };
        let mut each: Vec<(usize, u64)> = self.streams.iter().map(of).collect();
        for t in self.groups.iter().flat_map(|g| &g.tabs) {
            if let (Some(b), Some(e)) = (t.buf.as_ref(), each.get_mut(t.stream).filter(|e| e.0 > 0)) {
                e.1 += b.filled() as u64;
            }
        }
        each
    }

    /// Work out the lines of each stream that fit the limit on the memory,
    /// from a reading of what nless holds in all.
    ///
    /// What is not rows (`rest`) is what the reading has over the rows.
    /// The least that was seen is taken: memory that lines taken out have
    /// left is still held until new lines fill it, and is no part of it.
    ///
    /// The rows take more than they fill (`cost`): what the lists left
    /// behind as they grew, and what is kept of a row that is not counted.
    /// How much is read while the rows only grow.  Once lines have gone the
    /// reading has their memory in it too, and it can only show that the
    /// rows take less: when the most that was held between two cuts was
    /// under the limit.
    ///
    /// The rows may take what the limit leaves, less a ninth: lines go an
    /// eighth at a time ([`App::apply_limit`]), and the most that is held
    /// between two cuts is to fit.  A twentieth more is left free, for
    /// what the readings are out by: under the limit is the side to be on.
    pub fn fit_memory(&mut self, used: u64) {
        let Some(mut limit) = self.memory_limit else { return };
        let each = self.rows_filled();
        let filled: u64 = each.iter().map(|e| e.1).sum();
        let rest = used.saturating_sub(filled);
        let rest = limit.rest.map_or(rest, |r| r.min(rest));
        limit.rest = Some(rest);
        let left = limit.bytes.saturating_sub(rest);
        if std::mem::take(&mut limit.cut) {
            if limit.growing {
                limit.growing = false;
            } else if left > 0 && used < limit.bytes / 100 * 97 {
                let cost = limit.cost as u64 * (used - rest) / left;
                limit.cost = cost.max(limit.cost as u64 * 4 / 5).clamp(1000, limit.cost as u64) as u16;
            }
        } else if limit.growing && filled >= WEIGHED {
            limit.seen.rotate_left(1);
            limit.seen[SEEN - 1] = ((used - rest) as u128 * 1000 / filled as u128).clamp(1000, DEAREST as u128) as u16;
            if limit.seen[0] > 0 {
                limit.cost = limit.seen.iter().copied().min().unwrap_or(1000);
            }
        }
        // (a ninth is for the lines between two cuts: none where reading
        // stops at what fits)
        let pause = self.at_limit.holds();
        let room = if pause { left / 20 * 19 } else { left / 20 * 19 / 9 * 8 };
        let room = room as u128 * 1000 / limit.cost as u128;
        let line_limit = self.limit.map(|l| l.lines);
        for (st, fit) in self.streams.iter_mut().zip(fitting(&each, room as u64)) {
            // room for all that will be held, taken while little is: a
            // list that is long is then not moved to grow
            let most = fit.map_or(0, |k| k + k / 8);
            let n = st.data.lines.len();
            let binds = line_limit.is_none_or(|l| fit.is_some_and(|k| k <= l));
            if pause {
                // Reading stops at what fits, and no more is ever held:
                // the room for just that is taken, whenever it is found
                // to be short (a limit can be set when much is held), and
                // reading stops no later than where the room ends.
                st.fits = match fit {
                    Some(k) if binds && n > 0 && n >= k / 16 => {
                        if st.data.room() < k {
                            st.data.room_for(k + k / 8);
                        }
                        Some(k.min(st.data.room()).max(n.min(k)))
                    }
                    fit => fit,
                };
                continue;
            }
            // (once: the lines that come are not quite like the ones
            // held, and the room is not taken again for a little more)
            if (most / 16..=most / 2).contains(&n) && n > 0 && binds && st.data.room() < most + most / 4 {
                st.data.room_for(most + most / 2);
            }
            // nor for more lines to fit than was thought: a list that is
            // moved is held twice until it is, and that is more over the
            // limit than the lines it would make room for are worth.  No
            // line goes for it: the lines held are let be.
            // (the lines are at their most an eighth over what fits, and
            // what a frame takes and a reader has waiting, which is a
            // megabyte more where it had read that much at once)
            st.fits = match fit {
                Some(k) if n > most / 2 && binds => {
                    let text = st.data.lines.filled().max(1) as u128;
                    let over = ((2 * frame(limit.bytes) + (1 << 20)) as u128 * n as u128 / text) as usize;
                    Some(k.min((st.data.room().saturating_sub(over) / 9 * 8).max(n.min(k))))
                }
                fit => fit,
            };
        }
        if limit.bytes <= rest && !limit.told {
            limit.told = true;
            self.notify_titled(
                "The memory limit cannot be kept",
                format!(
                    "nless takes {} with no rows at all, and the limit is {}.\n{} {} lines.",
                    memory::size(rest),
                    memory::size(limit.bytes),
                    if pause { "Reading stops when an input holds" } else { "Each input is held to its newest" },
                    commas(FEWEST)
                ),
                Severity::Warning,
                15.0,
            );
        }
        self.memory_limit = Some(limit);
    }

    /// Take a reading and hold the streams to the limit on the memory, a
    /// step at a time.  False where the memory cannot be read.
    pub fn hold_to_memory(&mut self) -> bool {
        if self.memory_limit.is_none() {
            return true;
        }
        self.unfit = 0;
        // (what was freed and is still held would be read as in use)
        memory::give_back();
        let Some(s) = memory::sample() else { return false };
        self.fit_memory(s.used);
        self.give_back(s.used, Instant::now());
        for si in 0..self.streams.len() {
            self.apply_limit(si);
        }
        true
    }

    /// Give back the memory that lines taken out have left, when nless
    /// holds more than the limit with it (a sixteenth over is let be: the
    /// rows are moved to give it back, and that is not done for little).
    /// It is so when much was read before the first reading, or when the
    /// rows turned out to take more than was thought.
    pub fn give_back(&mut self, used: u64, now: Instant) -> bool {
        let Some(mut limit) = self.memory_limit else { return false };
        if used <= limit.bytes + limit.bytes / 16 || !limit.loose || limit.given.is_some_and(|t| now.duration_since(t) < GIVE_EVERY) {
            return false;
        }
        for st in &mut self.streams {
            st.data.compact();
        }
        limit.given_back(now);
        self.memory_limit = Some(limit);
        true
    }

    /// The same when the limit has just been set: to the line, and the
    /// memory of the lines that went is given back.
    pub fn hold_to_memory_now(&mut self) -> bool {
        if self.memory_limit.is_none() {
            return true;
        }
        memory::give_back();
        let Some(s) = memory::sample() else { return false };
        self.fit_memory(s.used);
        self.cut_now();
        memory::give_back();
        true
    }

    /// The limits in force, as `:limit` and `:memory` say them.
    pub fn limits_said(&self) -> Vec<String> {
        let mut out = vec![];
        let at = self.at_limit;
        if let Some(l) = self.limit {
            let what = match at {
                AtLimit::Drop => "the newest",
                AtLimit::Pause => "reading pauses at",
                AtLimit::Close => "the input is closed at",
            };
            out.push(format!("Row limit: {what} {} lines of each input{}", commas(l.lines), limit_source(l.from)));
        }
        if let Some(m) = self.memory_limit {
            let fits = match (self.cur_tab().and_then(|t| self.streams[t.stream].fits), at) {
                (Some(n), AtLimit::Pause) => format!(": reading pauses at {} lines", commas(n)),
                (Some(n), AtLimit::Close) => format!(": the input is closed at {} lines", commas(n)),
                (Some(n), AtLimit::Drop) => format!(": the newest {} lines fit", commas(n)),
                (None, _) => String::new(),
            };
            out.push(format!("Memory limit: about {}{}{fits}", memory::size(m.bytes), memory_source(m.from)));
        }
        if !out.is_empty() {
            match at {
                AtLimit::Drop => {}
                AtLimit::Pause => out.push("At the limit reading pauses and no line is dropped (:limit drop keeps the newest instead)".to_string()),
                AtLimit::Close => out.push(
                    "At the limit the input is disconnected and its writer let go; the lines up to it are kept (:limit pause waits instead)".to_string(),
                ),
            }
        }
        out
    }

    /// The stream of the current tab, and the streams it is fed from.
    fn cur_streams(&self) -> Vec<usize> {
        let mut out = vec![];
        let mut next = self.cur_tab().map(|t| t.stream);
        while let Some(s) = next.filter(|s| !out.contains(s)) {
            out.push(s);
            next = self.streams[s].input;
        }
        out
    }

    /// `:drop`: take out the rows read so far.  The stream goes on.
    pub fn clear_rows(&mut self) -> usize {
        let streams = self.cur_streams();
        let Some(&shown) = streams.first() else { return 0 };
        let mut gone = 0;
        for si in streams {
            let n = self.keep_newest(si, 0, 1);
            if si == shown {
                gone = n;
            }
        }
        self.full_told = false;
        gone
    }

    /// Lines taken out of the stream the current tab shows.
    pub fn lines_gone(&self) -> usize {
        self.cur_tab().map_or(0, |t| self.streams[t.stream].data.lines.gone)
    }

    /// `:disconnect`, and a limit that closes (`at_limit`): close the
    /// inputs of stream `s` for good.  What was read stays; a pipe's
    /// writer gets a broken pipe when it next writes (at once, where it
    /// was waiting to), a command is told to end, and a file is no longer
    /// followed.
    pub fn disconnect(&mut self, s: usize, at_limit: bool) -> Disconnected {
        let (mut pipes, mut files) = (0, 0);
        for source in 0..self.inputs.len() {
            if self.inputs[source].0 != s || self.closed.contains(&source) {
                continue;
            }
            // (a file that was read to its end is followed still; any
            // other input that ended is closed already)
            let file = self.input_paths[source].as_deref().is_some_and(|p| std::fs::metadata(p).is_ok_and(|m| m.is_file()));
            if self.ended.contains(&source) && !file {
                continue;
            }
            self.gate.close(source);
            self.closed.insert(source);
            if file { files += 1 } else { pipes += 1 }
        }
        if pipes + files == 0 {
            return Disconnected::Ended;
        }
        if let Some(child) = self.streams[s].child.take() {
            crate::input::end_child(child);
        }
        let st = &mut self.streams[s];
        let closed = st.closed.get_or_insert(Closed { at_limit, past: 0, at: st.data.lines.len(), files: true });
        closed.at_limit |= at_limit;
        closed.files &= pipes == 0;
        self.dirty = true;
        if pipes > 0 { Disconnected::Closed } else { Disconnected::Unfollowed }
    }

    /// Where an input is closed at the limit: close the one that is full.
    /// False while it waits (`blocked` is whether a stream took less than
    /// came for it in this frame).
    ///
    /// Under a limit on the memory what fits is an estimate that moves
    /// with each reading, so the input is closed when the stream has been
    /// full for a while, and not at the first, low, estimate.
    pub fn close_full(&mut self, blocked: bool, now: Instant) -> bool {
        if !blocked || self.at_limit != AtLimit::Close {
            self.full_since = None;
            return false;
        }
        let since = *self.full_since.get_or_insert(now);
        if self.memory_limit.is_some() && now.duration_since(since) < SETTLED {
            return false;
        }
        let Some(s) = self.stalled.iter().find_map(|e| match e {
            crate::input::Event::Lines { source, .. } => Some(self.inputs[*source].0),
            _ => None,
        }) else {
            return false;
        };
        self.full_since = None;
        if self.disconnect(s, true) == Disconnected::Ended {
            return false;
        }
        let what = match (self.limit, self.memory_limit) {
            (Some(l), None) => format!("the limit of {} lines", commas(l.lines)),
            (_, Some(m)) => format!("the limit of about {}", memory::size(m.bytes)),
            _ => "the limit".to_string(),
        };
        let held = self.streams[s].data.lines.len();
        self.notify_titled(
            "Disconnected at the limit",
            format!(
                "The input is closed at {what}: its writer is let go.\nThe {} lines read up to it are kept; nothing more is read (:limit pause waits instead).",
                commas(held)
            ),
            Severity::Warning,
            20.0,
        );
        true
    }

    /// Whether an input is still being read.
    pub fn reading(&self) -> bool {
        self.streams.iter().any(|s| !s.done && !s.own)
    }

    /// Whether the input of stream `s` can still bring rows, for an
    /// agent: `streaming`, `following` (files read to their end, read on
    /// as they grow), `paused`, `ended`, `disconnected` (closed by nless),
    /// or `none` (nless writes its lines itself).
    pub fn input_state(&self, s: usize) -> &'static str {
        let s = self.input_stream(s);
        let st = &self.streams[s];
        if st.own {
            return "none";
        }
        if st.closed.is_some() {
            return "disconnected";
        }
        let is_file = |source: usize| {
            self.input_paths[source].as_deref().is_some_and(|p| std::fs::metadata(p).is_ok_and(|m| m.is_file()))
        };
        let open: Vec<usize> = (0..self.inputs.len())
            .filter(|&source| self.inputs[source].0 == s && !self.closed.contains(&source))
            .filter(|&source| !self.ended.contains(&source) || is_file(source))
            .collect();
        if open.is_empty() {
            "ended"
        } else if self.is_paused() {
            "paused"
        } else if open.iter().all(|&source| self.ended.contains(&source)) {
            "following"
        } else {
            "streaming"
        }
    }

    pub fn is_paused(&self) -> bool {
        self.gate.paused.load(Ordering::Relaxed)
    }

    /// `:pause`, `:resume`: stop and start reading the inputs.  What a
    /// pipe's writer has to say waits in the pipe; nothing is lost.
    pub fn set_paused(&mut self, paused: bool) {
        self.gate.paused.store(paused, Ordering::Relaxed);
        self.memory.stopped = false;
        if !paused {
            self.toasts.retain(|t| t.title != FULL);
        }
        self.dirty = true;
    }

    // ------------------------------------------------------------- memory

    /// Take a reading of the memory, once a second.
    pub fn check_memory(&mut self) {
        // (first, what was freed goes back to the system: after a file is
        // read the lists that were moved as they grew are still held, as
        // much again as is in use, and it is not to be warned of)
        memory::give_back();
        if let Some(s) = memory::sample() {
            self.take_memory(s, Instant::now());
        }
    }

    /// A reading: tell the user when the memory has become short, ask what
    /// to do when it is nearly full, and stop reading when it is full and
    /// nothing was chosen.
    pub fn take_memory(&mut self, s: Sample, now: Instant) {
        let was = self.memory.level;
        let told = self.memory.take(s, now);
        if self.memory.level != was || self.memory.level > Level::Fine {
            self.dirty = true;
        }
        let held = format!("nless holds {} and {} is left ({})", memory::size(s.used), memory::size(s.left), used(s));
        let reading = self.reading() && !self.is_paused();
        match told {
            // (memory that goes up and down around the mark is told of
            // once in a while; the status bar has it all the time)
            Some(Level::Tight) if self.memory.warned.is_some_and(|t| now.duration_since(t) < TELL_AGAIN) => {}
            Some(Level::Tight) => {
                self.memory.warned = Some(now);
                let what = if reading {
                    ":limit N keeps only the newest N rows, :drop clears the rows read so far, :pause stops reading."
                } else {
                    ":limit N keeps only the newest N rows; :memory shows what takes the room."
                };
                self.notify_titled("Memory is getting short", format!("{held}.\n{what}"), Severity::Warning, 15.0);
            }
            Some(Level::Critical) if self.memory.quiet => {}
            Some(Level::Critical) if reading => self.memory_ask = true,
            Some(Level::Critical) => {
                self.notify_titled("Memory is nearly full", format!("{held}.\n:limit N keeps only the newest N rows."), Severity::Error, 20.0);
            }
            Some(Level::Last) if reading && !self.memory.quiet => {
                // (a step in the memory can pass the question by: it is
                // asked now, with the reading stopped)
                self.set_paused(true);
                self.memory.stopped = true;
                self.memory_ask = !self.select.as_ref().is_some_and(|s| s.id == "memory_select");
                self.notify_titled(
                    FULL,
                    format!("{held}.\nNothing is lost: the input waits.  :limit N or :drop makes room, :resume reads on."),
                    Severity::Error,
                    60.0,
                );
            }
            _ => {}
        }
        if self.memory.level < Level::Critical && !self.memory.stopped {
            self.memory_ask = false;
        }
        // (asked once nothing else is open that takes the keys)
        if self.memory_ask && self.select.is_none() && self.prompt.is_none() && self.help.is_none() && self.menu.is_none() {
            self.memory_ask = false;
            self.ask_about_memory(&held);
        }
    }

    fn ask_about_memory(&mut self, held: &str) {
        let most = self.streams.iter().filter(|s| !s.done && !s.own).map(|s| s.data.lines.len()).max().unwrap_or(0);
        // (half, as a round number: 452,750 is 450,000)
        let unit = 10usize.pow(((most / 2).max(1).ilog10()).saturating_sub(1));
        let half = ((most / 2) / unit * unit).max(1);
        let stopped = self.memory.stopped;
        let (on, title) = if stopped { (", and read on", "Memory is full, reading is paused") } else { ("", "Memory is nearly full") };
        let options = vec![
            (format!("Keep only the newest {} rows from now on{on} (:limit {half})", commas(half)), format!("limit:{half}")),
            (format!("Clear the rows read so far{on} (:drop)"), "drop".to_string()),
            (if stopped { "Stay paused; :resume reads on" } else { "Pause reading; :resume reads on (:pause)" }.to_string(), "pause".to_string()),
            (if stopped { "Read on, and don't ask again" } else { "Carry on, and don't ask again" }.to_string(), "ignore".to_string()),
        ];
        self.open_select("memory_select", format!("{title}: {held}"), options, None);
    }

    /// What was chosen when the memory ran short.
    pub fn memory_chosen(&mut self, choice: &str) {
        // room is made, or the user takes it on: the reading goes on
        if self.memory.stopped && choice != "pause" {
            self.set_paused(false);
        }
        self.memory.stopped = false;
        match choice.split_once(':') {
            Some(("limit", n)) => {
                if let Ok(n) = n.parse::<usize>() {
                    // (the choice is to keep the newest: rows are to go)
                    self.at_limit = AtLimit::Drop;
                    self.set_limit(Some(Limit { lines: n, from: LimitFrom::Command }));
                    self.notify(format!("Keeping the newest {} rows (:limit off takes the limit off)", commas(n)), Severity::Info);
                }
            }
            _ if choice == "drop" => {
                let n: usize = (0..self.streams.len()).map(|si| if self.streams[si].own { 0 } else { self.keep_newest(si, 0, 1) }).sum();
                self.notify(format!("Cleared {} lines", commas(n)), Severity::Info);
            }
            _ if choice == "pause" => {
                self.set_paused(true);
                self.notify("Reading is paused (:resume reads on)", Severity::Info);
            }
            _ => {
                self.memory.quiet = true;
                self.notify("Carrying on: nless will not ask again or pause on its own in this run", Severity::Warning);
            }
        }
    }

    /// `:memory`: what nless holds, where, and what is left.
    pub fn memory_report(&self) -> String {
        let (mut text, mut index, mut tables, mut views, mut lines) = (0, 0, 0, 0, 0);
        for st in &self.streams {
            let (t, i, tb) = st.data.held();
            (text, index, tables) = (text + t, index + i, tables + tb);
            lines += st.data.lines.len();
        }
        for t in self.groups.iter().flat_map(|g| &g.tabs) {
            views += t.buf.as_ref().map_or(0, |b| b.held());
        }
        let mut out = vec![];
        let row = |name: &str, bytes: usize, note: String| format!("  {name:<12}{:>9}{note}", memory::size(bytes as u64));
        match self.memory.last.or_else(memory::sample) {
            Some(s) => {
                out.push(format!("nless holds {}; {} is left ({})", memory::size(s.used), memory::size(s.left), used(s)));
                out.push(row("lines", text, format!("  {} lines", commas(lines))));
                out.push(row("line index", index, String::new()));
                out.push(row("columns", tables, String::new()));
                out.push(row("views", views, String::new()));
                let other = (s.used as usize).saturating_sub(text + index + tables + views);
                out.push(row("other", other, String::new()));
                let rate = self.memory.rate();
                if let Some(secs) = self.memory.seconds_left() {
                    out.push(format!("Growing by {} a second: full in about {}", memory::size(rate as u64), memory::span(secs)));
                } else {
                    out.push("Not growing".to_string());
                }
            }
            None => {
                out.push("The memory of this system cannot be read".to_string());
                out.push(row("lines", text, format!("  {} lines", commas(lines))));
                out.push(row("line index", index, String::new()));
                out.push(row("columns", tables, String::new()));
                out.push(row("views", views, String::new()));
            }
        }
        match self.limits_said() {
            said if said.is_empty() => out.push("Row limit: off (:limit N keeps only the newest N rows)".to_string()),
            said => out.extend(said),
        }
        let gone: usize = self.streams.iter().map(|s| s.data.lines.gone).sum();
        if gone > 0 {
            out.push(format!("Dropped so far: {} lines", commas(gone)));
        }
        if self.is_paused() {
            out.push("Reading is paused (:resume reads on)".to_string());
        }
        out.join("\n")
    }
}

const FULL: &str = "Memory is full: reading is paused";
pub const AT_LIMIT: &str = "At the limit: reading waits";
/// Memory that is short is said to be so in a toast this often at most.
const TELL_AGAIN: Duration = Duration::from_secs(300);

/// `76% used`: how much of what nless could take it holds.
fn used(s: Sample) -> String {
    match (s.share() * 100.0).round() as u32 {
        0 => "under 1% used".to_string(),
        pct => format!("{pct}% used"),
    }
}

/// ` (setting)`: where a limit came from, when the user did not just say it.
pub fn limit_source(from: LimitFrom) -> &'static str {
    match from {
        LimitFrom::Setting => " (setting)",
        LimitFrom::Flag => " (--max-lines)",
        LimitFrom::Command => "",
    }
}

/// The same for a limit on the memory.
pub fn memory_source(from: LimitFrom) -> &'static str {
    match from {
        LimitFrom::Setting => " (setting)",
        LimitFrom::Flag => " (--max-memory)",
        LimitFrom::Command => "",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_size_is_read_with_its_unit() {
        assert_eq!(parse_memory("500mb"), Ok(Some(500 << 20)));
        assert_eq!(parse_memory(" 500 MB "), Ok(Some(500 << 20)));
        assert_eq!(parse_memory("500m"), Ok(Some(500 << 20)));
        assert_eq!(parse_memory("1.5gb"), Ok(Some(3 << 29)));
        assert_eq!(parse_memory("2G"), Ok(Some(2 << 30)));
        assert_eq!(parse_memory("64kib"), Ok(Some(64 << 10)));
        assert_eq!(parse_memory("off"), Ok(None));
        assert_eq!(parse_memory("0"), Ok(None));
        assert_eq!(parse_memory("0mb"), Ok(None));
        // a number alone could be bytes or megabytes: it is not guessed at
        for bad in ["500", "mb", "1.2.3gb", "5 parsecs", "-1gb", ""] {
            assert!(parse_memory(bad).is_err(), "{bad}");
        }
        assert_eq!(memory_flag("0"), Ok(0));
    }

    #[test]
    fn what_is_done_at_the_limit_is_the_last_word() {
        assert_eq!((lines_flag("100k"), lines_flag("0"), lines_flag("250")), (Ok(100_000), Ok(0), Ok(250)));
        assert!(lines_flag("many").is_err());
        assert_eq!(split_at_limit("100k pause"), ("100k", Some(AtLimit::Pause)));
        assert_eq!(split_at_limit(" 500 mb  drop "), ("500 mb", Some(AtLimit::Drop)));
        assert_eq!(split_at_limit("pause"), ("", Some(AtLimit::Pause)));
        assert_eq!(split_at_limit("PAUSE"), ("", Some(AtLimit::Pause)));
        assert_eq!(split_at_limit("100k disconnect"), ("100k", Some(AtLimit::Close)));
        assert_eq!(split_at_limit("500mb close"), ("500mb", Some(AtLimit::Close)));
        // (`stop` would be either of the two that stop reading)
        assert_eq!(split_at_limit("stop"), ("stop", None));
        assert_eq!((AtLimit::Close.name(), AtLimit::parse("disconnect")), ("disconnect", Some(AtLimit::Close)));
        assert_eq!(split_at_limit("500 mb"), ("500 mb", None));
        assert_eq!(split_at_limit("off"), ("off", None));
        assert_eq!(split_at_limit(""), ("", None));
        assert!(at_limit_flag("hold").is_err());
        // the flag goes before what is saved, and nothing saved is `drop`
        assert_eq!(at_limit_at_start(None, ""), AtLimit::Drop);
        assert_eq!(at_limit_at_start(None, "pause"), AtLimit::Pause);
        assert_eq!(at_limit_at_start(Some(AtLimit::Drop), "pause"), AtLimit::Drop);
        // readers are held back under a limit, and only under one
        let lines = Some(Limit { lines: 10, from: LimitFrom::Command });
        assert_eq!(may_wait(None, None, AtLimit::Drop), 0);
        assert_eq!(may_wait(None, None, AtLimit::Pause), 0);
        assert_eq!(may_wait(None, None, AtLimit::Close), 0);
        assert_eq!(may_wait(None, lines, AtLimit::Close), may_wait(None, lines, AtLimit::Pause));
        assert!(may_wait(None, lines, AtLimit::Pause) > 0 && may_wait(None, lines, AtLimit::Drop) > 0);
    }

    #[test]
    fn limit_takes_lines_or_a_size() {
        assert_eq!(parse_limit("100k"), Ok(Asked::Lines(100_000)));
        // (m alone is a million lines, as it was)
        assert_eq!(parse_limit("500m"), Ok(Asked::Lines(500_000_000)));
        assert_eq!(parse_limit("500mb"), Ok(Asked::Memory(500 << 20)));
        assert_eq!(parse_limit("2g"), Ok(Asked::Memory(2 << 30)));
        assert_eq!(parse_limit("off"), Ok(Asked::Off));
        assert!(parse_limit("lots").unwrap_err().contains("500mb"));
        assert!(parse_limit("lotsb").is_err());
    }

    #[test]
    fn the_flag_goes_before_the_saved_memory_limit() {
        let of = |flag, saved| memory_at_start(flag, saved).map(|m| (m.bytes, m.from));
        assert_eq!(of(None, 0), None);
        assert_eq!(of(None, 500), Some((500 << 20, LimitFrom::Setting)));
        assert_eq!(of(Some(1 << 30), 500), Some((1 << 30, LimitFrom::Flag)));
        assert_eq!(of(Some(0), 500), None);
    }

    #[test]
    fn streams_share_the_room_by_what_they_hold() {
        // one stream: the lines that fill the room at what a line takes now
        assert_eq!(fitting(&[(10_000, 1_000_000)], 500_000), [Some(5_000)]);
        assert_eq!(fitting(&[(10_000, 1_000_000)], 3_000_000), [Some(30_000)]);
        // too much is held: each gives up the same part
        assert_eq!(fitting(&[(10_000, 1_000_000), (40_000, 3_000_000)], 2_000_000), [Some(5_000), Some(20_000)]);
        // there is room: either may grow into it, at what its own lines take
        assert_eq!(fitting(&[(10_000, 1_000_000), (40_000, 3_000_000)], 6_000_000), [Some(30_000), Some(40_000 + 26_666)]);
        // nothing to go by, and never down to nothing
        assert_eq!(fitting(&[(0, 0), (10_000, 1_000_000)], 0), [None, Some(FEWEST)]);
    }

    #[test]
    fn a_number_of_lines_is_read_as_people_write_it() {
        assert_eq!(parse_lines("100000"), Ok(Some(100_000)));
        assert_eq!(parse_lines(" 100,000 "), Ok(Some(100_000)));
        assert_eq!(parse_lines("250k"), Ok(Some(250_000)));
        assert_eq!(parse_lines("2M"), Ok(Some(2_000_000)));
        assert_eq!(parse_lines("off"), Ok(None));
        assert_eq!(parse_lines("0"), Ok(None));
        assert!(parse_lines("lots").is_err());
        assert!(parse_lines("-5").is_err());
        assert!(parse_lines("").is_err());
    }

    #[test]
    fn the_flag_goes_before_the_saved_limit() {
        let l = |lines, from| Some(Limit { lines, from });
        assert_eq!(at_start(None, 0), None);
        assert_eq!(at_start(None, 500), l(500, LimitFrom::Setting));
        assert_eq!(at_start(Some(20), 500), l(20, LimitFrom::Flag));
        // 0 turns the saved limit off for the run
        assert_eq!(at_start(Some(0), 500), None);
    }
}
