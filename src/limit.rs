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
        let App { groups, streams, .. } = self;
        let removed = streams[si].data.drop_lines(lo, hi);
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
                t.widths_valid = false;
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

    /// Hold stream `si` to the limit, if there is one.  A stream with much
    /// in it is cut in steps of an eighth of the limit: moving all of it
    /// down for every frame would cost more than the lines are worth.
    pub fn apply_limit(&mut self, si: usize) {
        let Some(l) = self.limit else { return };
        let step = if self.streams[si].data.lines.held().0 <= SMALL_TEXT { 1 } else { (l.lines / 8).max(1) };
        self.keep_newest(si, l.lines, step);
    }

    /// Set the limit, or take it off, and hold every stream to it now.
    pub fn set_limit(&mut self, limit: Option<Limit>) {
        self.limit = limit;
        if let Some(l) = limit {
            for si in 0..self.streams.len() {
                self.keep_newest(si, l.lines, 1);
            }
        }
        self.dirty = true;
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
        gone
    }

    /// Lines taken out of the stream the current tab shows.
    pub fn lines_gone(&self) -> usize {
        self.cur_tab().map_or(0, |t| self.streams[t.stream].data.lines.gone)
    }

    /// Whether an input is still being read.
    pub fn reading(&self) -> bool {
        self.streams.iter().any(|s| !s.done)
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    /// `:pause`, `:resume`: stop and start reading the inputs.  What a
    /// pipe's writer has to say waits in the pipe; nothing is lost.
    pub fn set_paused(&mut self, paused: bool) {
        self.paused.store(paused, Ordering::Relaxed);
        self.memory.stopped = false;
        if !paused {
            self.toasts.retain(|t| t.title != FULL);
        }
        self.dirty = true;
    }

    // ------------------------------------------------------------- memory

    /// Take a reading of the memory, once a second.
    pub fn check_memory(&mut self) {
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
        let most = self.streams.iter().filter(|s| !s.done).map(|s| s.data.lines.len()).max().unwrap_or(0);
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
                    self.set_limit(Some(Limit { lines: n, from: LimitFrom::Command }));
                    self.notify(format!("Keeping the newest {} rows (:limit off takes the limit off)", commas(n)), Severity::Info);
                }
            }
            _ if choice == "drop" => {
                let n: usize = (0..self.streams.len()).map(|si| self.keep_newest(si, 0, 1)).sum();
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
        out.push(match self.limit {
            Some(l) => format!("Row limit: the newest {} lines of each input{}", commas(l.lines), limit_source(l.from)),
            None => "Row limit: off (:limit N keeps only the newest N rows)".to_string(),
        });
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

#[cfg(test)]
mod tests {
    use super::*;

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
