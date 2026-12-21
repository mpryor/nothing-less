//! Lines and parsed cells.
//!
//! Every line that arrives goes into one append-only text arena.  A
//! `Table` is those lines split by one `Splitter`: a flat run of
//! fixed-width rows of `CellRef`s, each a span of its line or an index
//! into a pool of cells that are not substrings of the line (CSV escapes,
//! widened tabs, JSON values).  Buffers are queries over a table and never
//! copy cell text.

use std::borrow::Cow;

use rayon::prelude::*;

use crate::delimiter::Splitter;
use crate::scan::{self, Level, Marks, NONE};

/// All the lines of one source, in arrival order.
#[derive(Default)]
pub struct Lines {
    text: String,
    /// Start of each line in `text`; the line ends where the next starts.
    starts: Vec<usize>,
    /// Arrival time of each line (epoch seconds).
    pub arrival: Vec<f64>,
    /// Index into `sources` for each line (merged and multi-file buffers).
    pub source: Vec<u16>,
    pub sources: Vec<String>,
    /// Lines taken out to make room (`drop_range`): they were read, and
    /// are in no count but this one.
    pub gone: usize,
    /// Bytes that are still to come, where that is known (the size of a
    /// file): room is made for them when the first of them are here.
    expected: usize,
    /// How many lines room was made for (0: none was).
    room: usize,
}

/// Where a line is once lines `lo..hi` are taken out and the later ones
/// have moved down; None for one of those taken out.
pub fn moved(line: u32, lo: u32, hi: u32) -> Option<u32> {
    if line < lo {
        Some(line)
    } else if line < hi {
        None
    } else {
        Some(line - (hi - lo))
    }
}

/// The same for a place between lines (a count of lines read up to):
/// one among the lines taken out is where they were.
pub fn moved_to(at: usize, lo: usize, hi: usize) -> usize {
    if at <= lo {
        at
    } else if at < hi {
        lo
    } else {
        at - (hi - lo)
    }
}

/// Give back the room of a list that is less than half in use.  A
/// quarter is left to grow into: under a row limit the list grows by an
/// eighth and is cut back again, and that is to fit without the list
/// being moved each time.
fn slim<T>(v: &mut Vec<T>) {
    if v.capacity() > 4096 && v.capacity() > 2 * v.len() {
        v.shrink_to(v.len() + v.len() / 4);
    }
}

/// Move a list to room of its own size and a quarter: what it had, and
/// had filled before lines were taken out, is given back to the system
/// (`slim` leaves a list where it is unless most of its room is unused).
fn anew<T>(v: &mut Vec<T>) {
    let mut to = Vec::with_capacity(v.len() + v.len() / 4);
    to.append(v);
    *v = to;
    // (now, and not when the allocator comes to it: the next list is
    // moved at once, and the room this one had would be held with it)
    crate::memory::give_back();
}

/// Move a list to room for `units`, if it has less.  Asked for while the
/// list is short, the room costs nothing until it is filled, and the list
/// is not moved again when it is long: a move holds the old and the new at
/// once.  The list stays as it is where the room is refused.
fn widen<T>(v: &mut Vec<T>, units: usize) {
    if v.capacity() >= units {
        return;
    }
    let mut to: Vec<T> = Vec::new();
    if to.try_reserve_exact(units).is_ok() {
        to.append(v);
        *v = to;
    }
}

impl Lines {
    pub fn len(&self) -> usize {
        self.starts.len()
    }

    /// Take room for `n` lines like the ones held ([`widen`]).
    pub fn room_for(&mut self, n: usize) {
        if self.len() == 0 {
            return;
        }
        let bytes = (self.text.len() as u128 * n as u128 / self.len() as u128) as usize;
        if self.text.capacity() < bytes {
            let mut text = String::new();
            if text.try_reserve_exact(bytes).is_ok() {
                text.push_str(&self.text);
                self.text = text;
            }
        }
        widen(&mut self.starts, n);
        widen(&mut self.arrival, n);
        widen(&mut self.source, n);
    }

    /// The lines like the ones held that there is room for, with no list
    /// moved to grow.
    pub fn room(&self) -> usize {
        let n = self.len();
        if n == 0 {
            return usize::MAX;
        }
        let text = (self.text.capacity() as u128 * n as u128 / self.text.len().max(1) as u128) as usize;
        text.min(self.starts.capacity()).min(self.arrival.capacity()).min(self.source.capacity())
    }

    /// Give back the room that lines taken out have left.
    pub fn compact(&mut self) {
        anew(&mut self.starts);
        anew(&mut self.arrival);
        anew(&mut self.source);
        // the text last: it is the most, and while it is moved it is held
        // twice, which is least to bear when the rest is given back
        let mut text = String::with_capacity(self.text.len() + self.text.len() / 4);
        text.push_str(&self.text);
        self.text = text;
    }

    /// The memory the lines fill: `held` without the room kept to grow into.
    pub fn filled(&self) -> usize {
        self.text.len() + self.starts.len() * 8 + self.arrival.len() * 8 + self.source.len() * 2
    }

    /// Take lines `lo..hi` out.  The lines after them move down: line
    /// `hi` is line `lo` from here on, and whatever holds the number of a
    /// line is to be told ([`moved`]).
    pub fn drop_range(&mut self, lo: usize, hi: usize) {
        let hi = hi.min(self.len());
        if lo >= hi {
            return;
        }
        let (a, b) = (self.starts[lo], self.starts.get(hi).copied().unwrap_or(self.text.len()));
        self.text.drain(a..b);
        self.starts.drain(lo..hi);
        for s in &mut self.starts[lo..] {
            *s -= b - a;
        }
        self.arrival.drain(lo..hi);
        self.source.drain(lo..hi);
        self.gone += hi - lo;
    }

    /// Give back the room lines taken out have left, where it is most of
    /// what there is.
    pub fn slim(&mut self) {
        if self.text.capacity() > 1 << 20 && self.text.capacity() > 2 * self.text.len() {
            self.text.shrink_to(self.text.len() + self.text.len() / 4);
        }
        slim(&mut self.starts);
        slim(&mut self.arrival);
        slim(&mut self.source);
    }

    /// The memory the lines take: (their text, what is kept of each).
    pub fn held(&self) -> (usize, usize) {
        let each = self.starts.capacity() * 8 + self.arrival.capacity() * 8 + self.source.capacity() * 2;
        (self.text.capacity(), each)
    }

    pub fn is_empty(&self) -> bool {
        self.starts.is_empty()
    }

    #[inline]
    pub fn get(&self, i: usize) -> &str {
        let end = self.starts.get(i + 1).copied().unwrap_or(self.text.len());
        &self.text[self.starts[i]..end]
    }

    /// Where line `i` starts and ends in the text.
    #[inline]
    fn span(&self, i: usize) -> (usize, usize) {
        (self.starts[i], self.starts.get(i + 1).copied().unwrap_or(self.text.len()))
    }

    pub fn source_index(&mut self, name: &str) -> u16 {
        match self.sources.iter().position(|s| s == name) {
            Some(i) => i as u16,
            None => {
                self.sources.push(name.to_string());
                (self.sources.len() - 1) as u16
            }
        }
    }

    pub fn push(&mut self, line: &str, at: f64, source: u16) {
        self.starts.push(self.text.len());
        self.text.push_str(line);
        self.arrival.push(at);
        self.source.push(source);
    }

    pub fn extend<'a>(&mut self, lines: impl IntoIterator<Item = &'a str>, at: f64, source: u16) {
        for l in lines {
            self.push(l, at, source);
        }
    }

    /// This many bytes are to come (a file of that size is being read).
    pub fn expect(&mut self, bytes: usize) {
        self.expected = self.expected.saturating_add(bytes);
    }

    /// How many lines room was made for, where a known number is to come
    /// (0: none was).
    pub fn sized_for(&self) -> usize {
        self.room
    }

    /// Make room once for all that is to come.  What grows as it is filled
    /// is copied each time it grows, and writes to twice the memory.
    fn make_room(&mut self, block: &crate::input::Block) {
        /// Past this a file is likely read under a limit, or not to the end.
        const MOST: usize = 4 << 30;
        let bytes = std::mem::take(&mut self.expected);
        if bytes > MOST || block.is_empty() {
            return;
        }
        // (the file has line ends, which are not kept: there is room to spare)
        let per_line = block.text().len() / block.len() + 1;
        let lines = bytes / per_line + bytes / per_line / 16 + 1;
        if self.text.try_reserve_exact(bytes).is_ok()
            && self.starts.try_reserve_exact(lines).is_ok()
            && self.arrival.try_reserve_exact(lines).is_ok()
            && self.source.try_reserve_exact(lines).is_ok()
        {
            self.room = self.starts.len() + lines;
        }
    }

    /// Take in a reader's batch: its text in one copy.
    pub fn append(&mut self, block: &crate::input::Block, at: f64, source: u16) {
        if self.expected > 0 {
            self.make_room(block);
        }
        let base = self.text.len();
        self.text.push_str(block.text());
        self.starts.extend(block.starts().iter().map(|s| base + s));
        self.arrival.resize(self.starts.len(), at);
        self.source.resize(self.starts.len(), source);
    }

    pub fn iter(&self) -> impl Iterator<Item = &str> + '_ {
        (0..self.len()).map(move |i| self.get(i))
    }

    pub fn bytes(&self) -> usize {
        self.text.len()
    }

    /// The lines from `from` on with a match of `re` in them, as a bit a
    /// line, found in one pass over the text and not line by line.  The
    /// lines lie end to end, so a match may also run from one line into
    /// the next: a line marked here may hold one, a line not marked holds
    /// none.  Only for a pattern whose matches have a fixed length.
    pub fn lines_matching(&self, re: &regex::Regex, from: usize) -> Vec<u64> {
        let n = self.len();
        let mut bits = vec![0u64; n.div_ceil(64)];
        if from >= n {
            return bits;
        }
        let per = ((n - from) / (rayon::current_num_threads() * 4)).max(4096);
        let firsts: Vec<usize> = (from..n).step_by(per).collect();
        let hits: Vec<Vec<u32>> = firsts
            .par_iter()
            .map(|&a| {
                let b = (a + per).min(n);
                let end = if b < n { self.starts[b] } else { self.text.len() };
                let hay = &self.text[..end];
                let mut out = vec![];
                let mut line = a;
                let mut at = self.starts[a];
                while at < end {
                    let Some(m) = re.find_at(hay, at) else { break };
                    line += self.starts[line..b].partition_point(|&s| s <= m.start()) - 1;
                    out.push(line as u32);
                    line += 1;
                    if line >= b {
                        break;
                    }
                    at = self.starts[line];
                }
                out
            })
            .collect();
        for l in hits.into_iter().flatten() {
            bits[l as usize / 64] |= 1 << (l % 64);
        }
        bits
    }
}

/// A cell: `start` and `len` within its line, or (high bit of `start`
/// set) an index into the table's pool.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CellRef {
    start: u32,
    len: u32,
}

const POOL: u32 = 1 << 31;

/// Lines parsed by one splitter.
pub struct Table {
    pub splitter: Splitter,
    /// Cells per row; rows with another count do not parse.
    pub width: usize,
    cells: Vec<CellRef>,
    /// How many lines room was made for ([`Lines::sized_for`]).
    room: usize,
    /// The line each row came from.
    pub row_line: Vec<u32>,
    pool: Vec<String>,
    /// Lines that did not split into `width` cells, with their cells
    /// (None: did not parse at all).  Kept for accounting and the
    /// unparsed view.
    pub rejected: Vec<(u32, Option<usize>)>,
    /// The lines this table reads, in order: Python's `raw_rows`.  Lines
    /// from `follow_from` on are added as they arrive (when `follow`).
    pub plan: Vec<u32>,
    pub follow: bool,
    pub follow_from: usize,
    /// Merged sources: the first line of each later source is dropped when
    /// it repeats this header (`add_logs`, spec §7.4).
    pub repeat_header: Option<String>,
    /// `plan[..parsed_to]` has been split.
    pub parsed_to: usize,
    /// A table read by its header ends at a blank line with something under
    /// it that is not laid out as its rows are (`7 timers listed.`): no line
    /// from there on is a row.
    pub ended: bool,
    /// The line that names its columns, when another table may start
    /// under it (not in files read as one).
    pub header: Option<u32>,
    /// The line it ended at.
    pub end: Option<u32>,
    /// Whether the lines from there on are another table, once that is
    /// known: they are then no rows of this one that were left out.
    pub under_table: Option<bool>,
    /// Lines with a word across the start of a column, in a table read by
    /// its header: rows with a long value, or where another table starts.
    /// Looked at once the lines under them are in (`ingest::end_table`).
    pub suspects: Vec<u32>,
    /// How many of them may still be read as the start of a table.
    pub checks: u32,
    after_blank: bool,
    /// The columns asked for a [`Dict`], and what each had (None: more
    /// values than one holds).
    dicts: std::sync::Mutex<ahash::AHashMap<usize, Option<std::sync::Arc<Dict>>>>,
}

/// A column of few values: the values, and which of them each row has.
/// It is made when it is first asked for, and added to as rows come.  A
/// value may be one that no row has any more.
#[derive(Clone, Default)]
pub struct Dict {
    pub values: Vec<String>,
    pub codes: Vec<u8>,
}

/// The most values a [`Dict`] holds: what a byte can tell apart.
const DICT_VALUES: usize = 256;

/// Finds the values of a run of cells, and the code of each.
struct Coding {
    /// Values of up to 16 bytes, by the bytes themselves.
    short: Box<[Short; SHORTS]>,
    /// Longer ones.
    long: ahash::AHashMap<String, u8>,
    values: Vec<String>,
}

/// Twice the values a [`Dict`] holds: a value is found in a step or two.
const SHORTS: usize = 2 * DICT_VALUES;

/// A value of up to 16 bytes and its code (`code` 0: none here; else the
/// code and one).
#[derive(Clone, Copy, Default)]
struct Short {
    bytes: [u64; 2],
    len: u8,
    code: u16,
}

/// Up to eight bytes of `text` from `at`, as a number.
#[inline]
fn word(text: &[u8], at: usize, n: usize) -> u64 {
    match text.get(at..at + 8) {
        Some(w) if n >= 8 => u64::from_le_bytes(w.try_into().unwrap()),
        Some(w) => u64::from_le_bytes(w.try_into().unwrap()) & ((1u64 << (8 * n)) - 1),
        None => {
            let mut w = [0u8; 8];
            w[..n].copy_from_slice(&text[at..at + n]);
            u64::from_le_bytes(w)
        }
    }
}

impl Coding {
    fn new() -> Self {
        Coding { short: Box::new([Short::default(); SHORTS]), long: Default::default(), values: vec![] }
    }

    /// The code of the value `text[at..at + len]`, a new one if it has
    /// none: None where there are no more to give.
    #[inline]
    fn code(&mut self, text: &str, at: usize, len: usize) -> Option<u8> {
        if len > 16 {
            let v = &text[at..at + len];
            return match self.long.get(v) {
                Some(&code) => Some(code),
                None if self.values.len() == DICT_VALUES => None,
                None => {
                    self.long.insert(v.to_string(), self.values.len() as u8);
                    self.values.push(v.to_string());
                    Some(self.values.len() as u8 - 1)
                }
            };
        }
        let b = text.as_bytes();
        let bytes = [word(b, at, len.min(8)), if len > 8 { word(b, at + 8, len - 8) } else { 0 }];
        // (the top bits of the product: every byte of the value has a say in them)
        let mixed = (bytes[0] ^ bytes[1].rotate_left(29) ^ len as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut i = ((mixed ^ (mixed >> 29)).wrapping_mul(0xBF58_476D_1CE4_E5B9) >> (64 - SHORTS.trailing_zeros())) as usize;
        loop {
            let s = &mut self.short[i];
            if s.code == 0 {
                if self.values.len() == DICT_VALUES {
                    return None;
                }
                *s = Short { bytes, len: len as u8, code: self.values.len() as u16 + 1 };
                self.values.push(text[at..at + len].to_string());
                return Some(self.values.len() as u8 - 1);
            }
            if s.bytes == bytes && s.len == len as u8 {
                return Some((s.code - 1) as u8);
            }
            i = (i + 1) % SHORTS;
        }
    }
}

/// One parsed chunk, built off the main thread and appended in order.
struct Chunk {
    cells: Vec<CellRef>,
    row_line: Vec<u32>,
    pool: Vec<String>,
    rejected: Vec<(u32, Option<usize>)>,
}

impl Table {
    /// A table of every line from `first_line` on, following new ones.
    pub fn new(splitter: Splitter, width: usize, first_line: usize) -> Self {
        Self::with_plan(splitter, width, vec![], first_line)
    }

    /// A table of the lines in `plan`, then every line from `follow_from`.
    pub fn with_plan(splitter: Splitter, width: usize, plan: Vec<u32>, follow_from: usize) -> Self {
        Table {
            splitter,
            width,
            cells: Vec::new(),
            row_line: Vec::new(),
            pool: Vec::new(),
            rejected: Vec::new(),
            room: 0,
            plan,
            follow: true,
            follow_from,
            repeat_header: None,
            parsed_to: 0,
            ended: false,
            header: None,
            end: None,
            under_table: None,
            suspects: Vec::new(),
            checks: crate::ingest::TABLE_CHECKS,
            after_blank: false,
            dicts: Default::default(),
        }
    }

    /// The values of column `col` and which of them each row has, where
    /// it has no more than a byte can tell apart.  Made here if it is not
    /// yet, which reads the column once; rows that have come since it was
    /// made are added to it.
    pub fn dict(&self, lines: &Lines, col: usize) -> Option<std::sync::Arc<Dict>> {
        use std::sync::Arc;
        let rows = self.rows();
        let mut held = self.dicts.lock().unwrap_or_else(|e| e.into_inner());
        match held.get(&col) {
            Some(None) => return None,
            Some(Some(d)) if d.codes.len() == rows => return Some(d.clone()),
            _ => {}
        }
        let old = held.remove(&col).flatten().map(Arc::unwrap_or_clone);
        let added_to = old.is_some();
        let mut made = self.code_column(lines, col, old.unwrap_or_default());
        if made.is_none() && added_to {
            // too many with the values of rows that are gone: of the rows there are, then
            made = self.code_column(lines, col, Dict::default());
        }
        let made = made.map(Arc::new);
        held.insert(col, made.clone());
        made
    }

    /// The [`Dict`] of column `col` if it is made and has every row.
    pub fn dict_made(&self, col: usize) -> Option<std::sync::Arc<Dict>> {
        let held = self.dicts.lock().unwrap_or_else(|e| e.into_inner());
        held.get(&col)?.as_ref().filter(|d| d.codes.len() == self.rows()).cloned()
    }

    /// Add the rows `dict` does not have to it: None where the column has
    /// more values than it holds.
    fn code_column(&self, lines: &Lines, col: usize, dict: Dict) -> Option<Dict> {
        use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
        const CHUNK: usize = 65_536;
        let Dict { mut values, mut codes } = dict;
        let (from, rows, width) = (codes.len(), self.rows(), self.width);
        // 1. each chunk of rows finds its own values
        let full = AtomicBool::new(false);
        let code = |k: usize| {
            if full.load(Relaxed) {
                return None;
            }
            let span = from + k * CHUNK..(from + (k + 1) * CHUNK).min(rows);
            let mut coding = Coding::new();
            let mut out = Vec::with_capacity(span.len());
            for row in span {
                let r = self.cells[row * width + col];
                let code = if r.start & POOL != 0 {
                    let s = self.pool[(r.start & !POOL) as usize].as_str();
                    coding.code(s, 0, s.len())
                } else {
                    coding.code(lines.get(self.row_line[row] as usize), r.start as usize, r.len as usize)
                };
                let Some(code) = code else {
                    full.store(true, Relaxed);
                    return None;
                };
                out.push(code);
            }
            Some((coding.values, out))
        };
        let chunks = (rows - from).div_ceil(CHUNK);
        let found: Vec<Option<(Vec<String>, Vec<u8>)>> = if chunks > 1 { (0..chunks).into_par_iter().map(code).collect() } else { (0..chunks).map(code).collect() };
        // 2. the values of each chunk take their places among the others
        let mut code_of: ahash::AHashMap<String, u8> = values.iter().enumerate().map(|(i, v)| (v.clone(), i as u8)).collect();
        let mut parts = Vec::with_capacity(found.len());
        for f in found {
            let (of_chunk, out) = f?;
            let mut to = Vec::with_capacity(of_chunk.len());
            for v in of_chunk {
                to.push(match code_of.get(&v) {
                    Some(&code) => code,
                    None if values.len() == DICT_VALUES => return None,
                    None => {
                        code_of.insert(v.clone(), values.len() as u8);
                        values.push(v);
                        values.len() as u8 - 1
                    }
                });
            }
            parts.push((to, out));
        }
        // 3. and the rows get the codes of those places
        let recode = |(to, out): &mut (Vec<u8>, Vec<u8>)| out.iter_mut().for_each(|code| *code = to[*code as usize]);
        if parts.len() > 1 {
            parts.par_iter_mut().for_each(recode);
        } else {
            parts.iter_mut().for_each(recode);
        }
        match from {
            0 => codes.reserve_exact(rows),
            // (added to as a stream comes: not moved for each batch)
            _ => codes.reserve(rows - from),
        }
        for (_, out) in &parts {
            codes.extend_from_slice(out);
        }
        Some(Dict { values, codes })
    }

    /// Rows `rows` are gone: the dictionaries made lose them too.  A
    /// column that had too many values is asked again when it is wanted.
    fn dicts_drop(&mut self, rows: std::ops::Range<usize>) {
        let held = self.dicts.get_mut().unwrap_or_else(|e| e.into_inner());
        held.retain(|_, d| match d {
            Some(d) if d.codes.len() >= rows.end => {
                std::sync::Arc::make_mut(d).codes.drain(rows.clone());
                true
            }
            Some(d) if d.codes.len() > rows.start => {
                std::sync::Arc::make_mut(d).codes.truncate(rows.start);
                true
            }
            Some(_) => true,
            None => false,
        });
    }

    /// Add lines that arrived since the last call to the plan.
    pub fn follow_lines(&mut self, lines: &Lines) {
        if !self.follow || self.follow_from >= lines.len() {
            return;
        }
        let from = self.follow_from;
        match &self.repeat_header {
            None => self.plan.extend(from as u32..lines.len() as u32),
            Some(h) => {
                let h = crate::pyfmt::py_strip(h);
                for i in from..lines.len() {
                    let new_source = i > 0 && lines.source[i] != lines.source[i - 1];
                    if new_source && crate::pyfmt::py_strip(lines.get(i)) == h {
                        continue;
                    }
                    self.plan.push(i as u32);
                }
            }
        }
        self.follow_from = lines.len();
    }

    pub fn rows(&self) -> usize {
        self.row_line.len()
    }

    #[inline]
    pub fn cell<'a>(&'a self, lines: &'a Lines, row: usize, col: usize) -> &'a str {
        let r = self.cells[row * self.width + col];
        if r.start & POOL != 0 {
            &self.pool[(r.start & !POOL) as usize]
        } else {
            let line = lines.get(self.row_line[row] as usize);
            &line[r.start as usize..(r.start + r.len) as usize]
        }
    }

    /// Whether any cell is kept apart from its line.
    pub fn has_pool(&self) -> bool {
        !self.pool.is_empty()
    }

    /// Whether this cell is kept apart from its line, and so may hold
    /// text the line does not.
    #[inline]
    pub fn pooled(&self, row: usize, col: usize) -> bool {
        self.cells[row * self.width + col].start & POOL != 0
    }

    pub fn row<'a>(&'a self, lines: &'a Lines, row: usize) -> impl Iterator<Item = &'a str> + 'a {
        (0..self.width).map(move |c| self.cell(lines, row, c))
    }

    /// Split every line that arrived since the last call, in parallel.
    pub fn catch_up(&mut self, lines: &Lines) {
        self.follow_lines(lines);
        let from = self.parsed_to;
        let to = self.plan.len();
        if from >= to {
            return;
        }
        if lines.sized_for() > self.room {
            // the lines are of a file of a known size: room for a row of each
            self.room = lines.sized_for();
            let rows = self.room.saturating_sub(self.row_line.len());
            if self.follow && self.cells.try_reserve_exact(rows.saturating_mul(self.width)).is_ok() {
                let _ = self.row_line.try_reserve_exact(rows);
                let _ = self.plan.try_reserve_exact(rows);
            }
        }
        const CHUNK: usize = 16_384;
        let splitter = &self.splitter;
        let width = self.width;
        let mut rows_to = to;
        if self.ended {
            rows_to = from;
        } else if let Some(columns) = &splitter.aligned {
            for (k, &i) in self.plan[from..to].iter().enumerate() {
                let line = lines.get(i as usize);
                let blank = crate::pyfmt::py_strip(line).is_empty();
                if self.after_blank && !blank && !splitter.laid_out(line) {
                    (self.ended, self.end, rows_to) = (true, Some(i), from + k);
                    break;
                }
                if !blank && self.checks > 0 && crate::delimiter::across(line, columns) {
                    self.suspects.push(i);
                }
                self.after_blank = blank;
            }
        }
        let chunks: Vec<Chunk> = self.plan[from..rows_to]
            .par_chunks(CHUNK)
            .map(|ids| parse_chunk(splitter, width, lines, ids, SPLIT_MODE.load(std::sync::atomic::Ordering::Relaxed)))
            .collect();
        for mut c in chunks {
            let base = self.pool.len() as u32;
            if base > 0 {
                for r in c.cells.iter_mut() {
                    if r.start & POOL != 0 {
                        r.start = POOL | ((r.start & !POOL) + base);
                    }
                }
            }
            self.cells.append(&mut c.cells);
            self.row_line.append(&mut c.row_line);
            self.pool.append(&mut c.pool);
            self.rejected.append(&mut c.rejected);
        }
        self.rejected.extend(self.plan[rows_to..to].iter().map(|&i| (i, None)));
        self.parsed_to = to;
    }

    /// Forget what was parsed (the plan stays): for a new splitter.
    pub fn reset(&mut self) {
        self.dicts.get_mut().unwrap_or_else(|e| e.into_inner()).clear();
        self.cells.clear();
        self.row_line.clear();
        self.pool.clear();
        self.rejected.clear();
        self.parsed_to = 0;
        (self.ended, self.after_blank) = (false, false);
        (self.end, self.under_table) = (None, None);
        self.suspects.clear();
        self.checks = crate::ingest::TABLE_CHECKS;
    }

    /// End the table at `line`: the rows from it on are taken out, and no
    /// line after it is a row.
    pub fn end_at(&mut self, line: u32) {
        let rows = self.row_line.partition_point(|&l| l < line);
        self.dicts_drop(rows..self.row_line.len());
        self.row_line.truncate(rows);
        self.cells.truncate(rows * self.width);
        self.rejected.retain(|&(l, _)| l < line);
        let from = self.plan[..self.parsed_to].partition_point(|&l| l < line);
        self.rejected.extend(self.plan[from..self.parsed_to].iter().map(|&l| (l, None)));
        (self.ended, self.end, self.under_table) = (true, Some(line), None);
        self.suspects.clear();
    }

    /// Lines in the plan, parsed or not.
    pub fn planned(&self) -> usize {
        self.plan.len()
    }

    /// Lines `lo..hi` were taken out of the stream and the later ones
    /// moved down ([`Lines::drop_range`]): take their rows out, and number
    /// the lines as they are now.  Everything in the plan is to be parsed
    /// first.  Returns the rows that went (the rows after them move down
    /// as the lines did) and how many lines that did not parse.
    pub fn drop_lines(&mut self, lo: u32, hi: u32) -> (std::ops::Range<usize>, usize) {
        let shift = hi - lo;
        // (rows follow the plan, which is in line order)
        let r0 = self.row_line.partition_point(|&l| l < lo);
        let r1 = self.row_line.partition_point(|&l| l < hi);
        let w = self.width;
        if r1 > r0 && !self.pool.is_empty() {
            // the cells kept apart from their lines go with their rows: a
            // row's are after those of the rows before it, but for a word
            // that the rows parsed together with it share
            let index = |r: &CellRef| (r.start & POOL != 0).then_some((r.start & !POOL) as usize);
            let a = self.cells[..r0 * w].iter().filter_map(index).max().map_or(0, |i| i + 1);
            let b = self.cells[r1 * w..].iter().filter_map(index).min().unwrap_or(self.pool.len());
            if a < b {
                self.pool.drain(a..b);
                for r in self.cells[r1 * w..].iter_mut().filter(|r| r.start & POOL != 0) {
                    r.start -= (b - a) as u32;
                }
            }
        }
        self.dicts_drop(r0..r1);
        self.cells.drain(r0 * w..r1 * w);
        self.row_line.drain(r0..r1);
        for l in &mut self.row_line[r0..] {
            *l -= shift;
        }
        let p0 = self.plan.partition_point(|&l| l < lo);
        let p1 = self.plan.partition_point(|&l| l < hi);
        self.plan.drain(p0..p1);
        for l in &mut self.plan[p0..] {
            *l -= shift;
        }
        self.parsed_to -= self.parsed_to.min(p1) - self.parsed_to.min(p0);
        let before = self.rejected.len();
        self.rejected.retain_mut(|(l, _)| moved(*l, lo, hi).map(|m| *l = m).is_some());
        self.suspects.retain_mut(|l| moved(*l, lo, hi).map(|m| *l = m).is_some());
        // (a table that follows nothing has no such place)
        if self.follow_from != usize::MAX {
            self.follow_from = moved_to(self.follow_from, lo as usize, hi as usize);
        }
        self.header = self.header.and_then(|h| moved(h, lo, hi));
        self.end = self.end.map(|e| moved_to(e as usize, lo as usize, hi as usize) as u32);
        (r0..r1, before - self.rejected.len())
    }

    /// Give back the room rows taken out have left, where it is most of
    /// what there is.
    pub fn slim(&mut self) {
        slim(&mut self.pool);
        slim(&mut self.cells);
        slim(&mut self.row_line);
        slim(&mut self.plan);
        let held = self.dicts.get_mut().unwrap_or_else(|e| e.into_inner());
        held.values_mut().flatten().for_each(|d| slim(&mut std::sync::Arc::make_mut(d).codes));
    }

    /// Give back the room that rows taken out have left.
    pub fn compact(&mut self) {
        anew(&mut self.cells);
        anew(&mut self.row_line);
        anew(&mut self.plan);
        anew(&mut self.pool);
        let held = self.dicts.get_mut().unwrap_or_else(|e| e.into_inner());
        held.values_mut().flatten().for_each(|d| anew(&mut std::sync::Arc::make_mut(d).codes));
    }

    /// Take room for the rows of `n` lines, going by those of the `lines`
    /// held ([`widen`]).
    pub fn room_for(&mut self, lines: usize, n: usize) {
        if lines == 0 {
            return;
        }
        let of = |len: usize| (len as u128 * n as u128 / lines as u128) as usize;
        let (cells, rows, plan, pool) = (of(self.cells.len()), of(self.row_line.len()), of(self.plan.len()), of(self.pool.len()));
        widen(&mut self.cells, cells);
        widen(&mut self.row_line, rows);
        widen(&mut self.plan, plan);
        widen(&mut self.pool, pool);
    }

    /// The lines there is room for the rows of, going by those of the
    /// `lines` held, with no list moved to grow.
    pub fn room(&self, lines: usize) -> usize {
        let of = |cap: usize, len: usize| if len == 0 { usize::MAX } else { (cap as u128 * lines as u128 / len as u128) as usize };
        [of(self.cells.capacity(), self.cells.len()), of(self.row_line.capacity(), self.row_line.len()), of(self.plan.capacity(), self.plan.len()), of(self.pool.capacity(), self.pool.len())]
            .into_iter()
            .min()
            .unwrap_or(usize::MAX)
    }

    /// The memory the table fills, the lines apart: `held` without the
    /// room kept to grow into.  It is asked for several times a second, so
    /// the pool is not gone through: a thousand of its cells stand for all.
    pub fn filled(&self) -> usize {
        let step = (self.pool.len() / 1024).max(1);
        let (n, bytes) = self.pool.iter().step_by(step).fold((0usize, 0usize), |(n, b), s| (n + 1, b + s.len()));
        let pooled = if n == 0 { 0 } else { self.pool.len() * 24 + bytes * self.pool.len() / n };
        self.cells.len() * 8 + (self.row_line.len() + self.plan.len()) * 4 + self.rejected.len() * 24 + pooled + self.coded().0
    }

    /// The memory the table takes, the lines apart.
    pub fn held(&self) -> usize {
        self.cells.capacity() * 8
            + (self.row_line.capacity() + self.plan.capacity()) * 4
            + self.rejected.capacity() * 24
            + self.pool.capacity() * 24
            + self.pool.iter().map(|s| s.capacity()).sum::<usize>()
            + self.coded().1
    }

    /// The memory the dictionaries made fill, and take.
    fn coded(&self) -> (usize, usize) {
        let held = self.dicts.lock().unwrap_or_else(|e| e.into_inner());
        held.values().flatten().fold((0, 0), |(len, cap), d| (len + d.codes.len(), cap + d.codes.capacity()))
    }
}

/// Experiment: how the lines of a table are split.  0: each into a
/// list of cells first.  1: straight into the table where the splitter
/// allows it (`Direct`), the places to cut found a byte at a time.  2: the
/// same, the places found many bytes at a time (`scan`).
pub static SPLIT_MODE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(2);

/// How the lines of a table go straight into it: no list of cells is
/// made for a line, and its text is looked at once.  Each way gives what
/// `Splitter::split` gives, or leaves the line to it.
enum Direct<'a> {
    /// Not at all: columns cut at fixed places, a table with borders.
    No,
    /// Cut at one byte.  `csv`: at commas, where a quote can hold one.
    Byte { marks: Marks, csv: bool },
    /// Cut at a text of several bytes.
    Text(memchr::memmem::Finder<'a>, usize),
    /// Cut at spaces (`gaps`: at two or more), into at most `max` cells.
    Words { gaps: bool, max: usize, aligned: bool },
    /// The line is the one cell.
    Raw,
    /// The groups of a pattern: by its steps where it has them and the
    /// line is ASCII, else by the regex engine.
    Groups(&'a fancy_regex::Regex, Option<&'a crate::pattern::Program>),
    /// The values of a JSON object.
    Json,
}

/// What a chunk keeps from one line to the next.
struct Work {
    /// The places to cut the line.
    at: Vec<u32>,
    groups: crate::pattern::Scratch,
    keys: crate::jsonrow::Keys,
    /// Where `True`, `False` and `None` are in the chunk's pool, once
    /// they are.
    words: [u32; 3],
}

impl<'a> Direct<'a> {
    fn of(s: &'a Splitter, mode: u8) -> Self {
        use crate::delimiter::Delimiter as D;
        if mode == 0 || s.bordered {
            return Direct::No;
        }
        let cut = s.column_positions.as_ref().is_some_and(|p| !p.is_empty());
        match &s.delim {
            D::Str(d) if d.len() == 1 => {
                let sep = d.as_bytes()[0];
                let csv = sep == b',';
                // a tab in a cell is widened, which no span of the line is
                let stop = if sep == b'\t' { NONE } else { b'\t' };
                Direct::Byte { marks: Marks { a: sep, b: if csv { b'"' } else { sep }, stop }, csv }
            }
            D::Str(d) if d.len() > 1 => Direct::Text(memchr::memmem::Finder::new(d.as_bytes()), d.len()),
            D::Space if !cut => Direct::Words { gaps: false, max: s.max_fields, aligned: false },
            D::DoubleSpace if !cut => Direct::Words { gaps: true, max: s.max_fields, aligned: s.aligned.is_some() },
            D::Raw => Direct::Raw,
            D::Regex { re, quick, .. } => Direct::Groups(re, quick.as_deref().filter(|_| mode == 2)),
            D::Json if mode == 2 => Direct::Json,
            _ => Direct::No,
        }
    }

    /// Put line `i` in the chunk, as a row or as a line that is none.
    /// False: the line is left to `Splitter::split`, and nothing was put.
    #[inline]
    fn put(&self, level: Level, lines: &Lines, i: usize, width: usize, w: &mut Work, c: &mut Chunk) -> bool {
        let at = &mut w.at;
        let line = lines.get(i);
        let text = lines.text.as_bytes();
        let before = c.cells.len();
        let count = match self {
            Direct::No => return false,
            Direct::Byte { marks, csv } => {
                let (from, to) = lines.span(i);
                let (mut a, mut b) = (from, to);
                if *csv {
                    // the line is stripped before it is cut, so a quote
                    // after a space starts the field
                    let t = crate::pyfmt::py_strip(line);
                    a += t.as_ptr() as usize - line.as_ptr() as usize;
                    b = a + t.len();
                }
                if !scan::marks(level, text, a, b, *marks, at) {
                    return false;
                }
                let (bytes, off, sep) = (&text[a..b], a - from, marks.a);
                let (mut k, mut start, mut count) = (0, 0, 0);
                loop {
                    count += 1;
                    match at.get(k).map(|&p| p as usize) {
                        None => {
                            c.cells.push(span(line, off + start, off + bytes.len()));
                            break;
                        }
                        Some(p) if bytes[p] == sep => {
                            c.cells.push(span(line, off + start, off + p));
                            (start, k) = (p + 1, k + 1);
                        }
                        // a quote: it starts the field, and the next one
                        // ends it.  Any other row with quotes (`""`, text
                        // after the closing quote, a quote inside a field)
                        // is left to the rules of Python's csv.
                        Some(p) => {
                            let mut j = k + 1;
                            while at.get(j).is_some_and(|&q| bytes[q as usize] != b'"') {
                                j += 1;
                            }
                            let close = at.get(j).map(|&q| q as usize);
                            let ends = close.is_some_and(|q| q + 1 == bytes.len() || bytes[q + 1] == sep);
                            let (Some(q), true, true) = (close, ends, p == start) else {
                                c.cells.truncate(before);
                                return false;
                            };
                            c.cells.push(span(line, off + start + 1, off + q));
                            if q + 1 == bytes.len() {
                                break;
                            }
                            (start, k) = (q + 2, j + 2);
                        }
                    }
                }
                count
            }
            Direct::Text(finder, len) => {
                if memchr::memchr(b'\t', line.as_bytes()).is_some() {
                    return false;
                }
                let (mut start, mut count) = (0, 1);
                for p in finder.find_iter(line.as_bytes()) {
                    c.cells.push(span(line, start, p));
                    start = p + len;
                    count += 1;
                }
                c.cells.push(span(line, start, line.len()));
                count
            }
            Direct::Words { gaps, max, aligned } => {
                let (a, b) = lines.span(i);
                if !scan::words(level, text, a, b, at) {
                    return false;
                }
                // the rule drawn under a header is no row
                if at.first().is_some_and(|&s| matches!(text[a + s as usize], b'-' | b'=' | b'+')) && crate::delimiter::is_rule(line) {
                    c.rejected.push((i as u32, None));
                    return true;
                }
                // `at` has where each word starts and ends: the words of a
                // cell are put together in it, a cell after a cell
                let mut cells = 0;
                for w in 0..at.len() / 2 {
                    let (s, e) = (at[2 * w], at[2 * w + 1]);
                    let joined = if *gaps { s - at[(2 * cells).max(1) - 1] < 2 } else { false };
                    if cells > 0 && (joined || cells == *max) {
                        // one space before it, or no cell is left for it
                        at[2 * cells - 1] = e;
                    } else {
                        (at[2 * cells], at[2 * cells + 1]) = (s, e);
                        cells += 1;
                    }
                }
                if *gaps && (cells == 0 || (*aligned && cells < *max)) {
                    // a line that is one space is a row of one empty cell;
                    // a row short of cells may be cut where the columns start
                    return false;
                }
                c.cells.extend(at[..2 * cells].chunks_exact(2).map(|w| CellRef { start: w[0], len: w[1] - w[0] }));
                cells
            }
            Direct::Raw => {
                if memchr::memchr(b'\t', line.as_bytes()).is_some() {
                    return false;
                }
                let cell = line.trim_end_matches(['\n', '\r']);
                c.cells.push(if cell.is_empty() { CellRef::default() } else { CellRef { start: 0, len: cell.len() as u32 } });
                1
            }
            Direct::Json => {
                use crate::jsonrow::Cell;
                let (from, to) = lines.span(i);
                let pooled = c.pool.len();
                let (cells, pool, words) = (&mut c.cells, &mut c.pool, &mut w.words);
                let count = crate::jsonrow::read(&lines.text, from, to, &mut w.keys, |cell| {
                    cells.push(match cell {
                        Cell::Text(t) => {
                            let t = crate::pyfmt::py_strip(t);
                            match t.is_empty() {
                                true => CellRef::default(),
                                false => CellRef { start: (t.as_ptr() as usize - text.as_ptr() as usize - from) as u32, len: t.len() as u32 },
                            }
                        }
                        Cell::Made(s) => {
                            pool.push(crate::delimiter::clean_cell(Cow::Owned(s)).into_owned());
                            CellRef { start: POOL | (pool.len() - 1) as u32, len: 0 }
                        }
                        Cell::Word(word) => {
                            let k = match word.as_bytes()[0] {
                                b'T' => 0,
                                b'F' => 1,
                                _ => 2,
                            };
                            if words[k] == u32::MAX {
                                pool.push(word.to_string());
                                words[k] = (pool.len() - 1) as u32;
                            }
                            CellRef { start: POOL | words[k], len: 0 }
                        }
                    })
                });
                if count == Some(width) {
                    c.row_line.push(i as u32);
                    return true;
                }
                // not a row: nothing of it is kept
                c.cells.truncate(before);
                c.pool.truncate(pooled);
                for k in w.words.iter_mut().filter(|k| **k != u32::MAX && **k as usize >= pooled) {
                    *k = u32::MAX;
                }
                let Some(count) = count else { return false };
                c.rejected.push((i as u32, Some(count)));
                return true;
            }
            Direct::Groups(re, quick) => {
                if let Some(p) = quick
                    && line.is_ascii()
                {
                    use crate::pattern::Found;
                    match p.find(line.as_bytes(), &mut w.groups) {
                        Found::No => {
                            c.rejected.push((i as u32, None));
                            return true;
                        }
                        Found::Yes if p.groups() != width => {
                            c.rejected.push((i as u32, Some(p.groups())));
                            return true;
                        }
                        Found::Yes => {
                            let tab = memchr::memchr(b'\t', line.as_bytes()).is_some();
                            for g in w.groups.slots[2..].chunks_exact(2) {
                                let (a, b) = (g[0] as usize, g[1] as usize);
                                if g[0] == crate::pattern::NONE || a == b {
                                    c.cells.push(CellRef::default());
                                } else if tab && line[a..b].contains('\t') {
                                    c.pool.push(crate::delimiter::clean_cell(Cow::Borrowed(&line[a..b])).into_owned());
                                    c.cells.push(CellRef { start: POOL | (c.pool.len() - 1) as u32, len: 0 });
                                } else {
                                    c.cells.push(span(line, a, b));
                                }
                            }
                            c.row_line.push(i as u32);
                            return true;
                        }
                        Found::GaveUp => {}
                    }
                }
                let Ok(Some(groups)) = re.captures(line) else {
                    c.rejected.push((i as u32, None));
                    return true;
                };
                if groups.len() - 1 != width {
                    c.rejected.push((i as u32, Some(groups.len() - 1)));
                    return true;
                }
                for g in 1..groups.len() {
                    let cell = groups.get(g).map_or("", |m| m.as_str());
                    if cell.contains('\t') {
                        c.pool.push(crate::delimiter::clean_cell(Cow::Borrowed(cell)).into_owned());
                        c.cells.push(CellRef { start: POOL | (c.pool.len() - 1) as u32, len: 0 });
                    } else {
                        let from = cell.as_ptr() as usize - line.as_ptr() as usize;
                        c.cells.push(if cell.is_empty() { CellRef::default() } else { span(line, from, from + cell.len()) });
                    }
                }
                groups.len() - 1
            }
        };
        if count == width {
            c.row_line.push(i as u32);
        } else {
            c.cells.truncate(before);
            c.rejected.push((i as u32, Some(count)));
        }
        true
    }
}

/// The cell `line[a..b]`, without the space around it.
#[inline]
fn span(line: &str, a: usize, b: usize) -> CellRef {
    let cell = crate::pyfmt::py_strip(&line[a..b]);
    if cell.is_empty() {
        CellRef::default()
    } else {
        CellRef { start: (cell.as_ptr() as usize - line.as_ptr() as usize) as u32, len: cell.len() as u32 }
    }
}

fn parse_chunk(splitter: &Splitter, width: usize, lines: &Lines, ids: &[u32], mode: u8) -> Chunk {
    let mut c = Chunk {
        cells: Vec::with_capacity(ids.len() * width),
        row_line: Vec::with_capacity(ids.len()),
        pool: Vec::new(),
        rejected: Vec::new(),
    };
    let direct = Direct::of(splitter, mode);
    let level = if mode == 1 { Level::Loop } else { Level::best() };
    let mut work = Work { at: Vec::with_capacity(64), groups: Default::default(), keys: Default::default(), words: [u32::MAX; 3] };
    for &i in ids {
        let i = i as usize;
        if direct.put(level, lines, i, width, &mut work, &mut c) {
            continue;
        }
        let line = lines.get(i);
        let Some(cells) = splitter.split(line) else {
            c.rejected.push((i as u32, None));
            continue;
        };
        if cells.len() != width {
            c.rejected.push((i as u32, Some(cells.len())));
            continue;
        }
        let base = line.as_ptr() as usize;
        for cell in cells {
            c.cells.push(match cell {
                Cow::Borrowed(s) if s.is_empty() => CellRef::default(),
                Cow::Borrowed(s) if s.as_ptr() as usize >= base => {
                    CellRef { start: (s.as_ptr() as usize - base) as u32, len: s.len() as u32 }
                }
                other => {
                    c.pool.push(other.into_owned());
                    CellRef { start: POOL | (c.pool.len() - 1) as u32, len: 0 }
                }
            });
        }
        c.row_line.push(i as u32);
    }
    c
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delimiter::Delimiter;

    /// A file's size is room made once: the lines are not moved as they
    /// come, they read as they would have, and room not used is given back.
    #[test]
    fn room_for_a_file_is_made_once() {
        let batch = |from: usize| {
            let mut b = crate::input::Block::default();
            (from..from + 1000).for_each(|i| b.push(&format!("{i},name{i},{}", i * 7)));
            b
        };
        let size: usize = (0..10).map(|k| batch(k * 1000).text().len() + 1000).sum();
        let (mut sized, mut plain) = (Lines::default(), Lines::default());
        sized.expect(size);
        assert_eq!(sized.sized_for(), 0);
        sized.append(&batch(0), 1.0, 0);
        plain.append(&batch(0), 1.0, 0);
        let (at, room) = (sized.text.as_ptr(), sized.held());
        assert!(sized.sized_for() >= 10_000 && sized.text.capacity() >= size);
        for k in 1..10 {
            sized.append(&batch(k * 1000), 1.0, 0);
            plain.append(&batch(k * 1000), 1.0, 0);
        }
        assert_eq!((sized.text.as_ptr(), sized.held()), (at, room));
        assert_eq!(sized.len(), plain.len());
        assert!((0..plain.len()).all(|i| sized.get(i) == plain.get(i)));

        // a file that was not read to its end: most of the room goes back
        let mut short = Lines::default();
        short.expect(size * 100);
        short.append(&batch(0), 1.0, 0);
        assert!(short.held().0 >= size * 100);
        short.slim();
        assert!(short.held().0 < size);
        assert_eq!(short.get(999), plain.get(999));

        // a size past what is worth taking at once is not taken
        let mut vast = Lines::default();
        vast.expect(usize::MAX);
        vast.append(&batch(0), 1.0, 0);
        assert_eq!(vast.sized_for(), 0);
    }

    /// Numbers that look random, the same each run.
    struct Dice(u64);

    impl Dice {
        fn roll(&mut self, n: usize) -> usize {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((self.0 >> 33) as usize) % n
        }
    }

    /// Lines made of the pieces that matter to a splitter, in any order.
    fn made_up(dice: &mut Dice, n: usize, pieces: &[&str]) -> Vec<String> {
        (0..n)
            .map(|_| (0..dice.roll(14)).map(|_| pieces[dice.roll(pieces.len())]).collect::<String>())
            .collect()
    }

    /// Split `texts` each way and for each width up to `widths`: the same
    /// rows, the same cells, the same lines left out and why.  Then each
    /// line where it is the last of the text, with no block to read after it.
    /// Gives how many rows there were and how many cells were not of a line.
    fn same_each_way(sp: &Splitter, widths: usize, texts: &[String]) -> (usize, usize) {
        let mut lines = Lines::default();
        lines.extend(texts.iter().map(|s| s.as_str()), 0.0, 0);
        let ids: Vec<u32> = (0..lines.len() as u32).collect();
        let shown = |c: &Chunk, lines: &Lines, width: usize| -> Vec<Vec<String>> {
            let mut t = Table::new(sp.clone(), width, 0);
            t.cells = c.cells.clone();
            t.row_line = c.row_line.clone();
            t.pool = c.pool.clone();
            (0..t.rows()).map(|r| t.row(lines, r).map(|s| s.to_string()).collect()).collect()
        };
        let json = matches!(sp.delim, Delimiter::Json);
        let (mut rows, mut pooled) = (0, 0);
        for width in 1..=widths {
            let old = parse_chunk(sp, width, &lines, &ids, 0);
            rows += old.row_line.len();
            pooled += old.pool.len();
            for mode in [1, 2] {
                let new = parse_chunk(sp, width, &lines, &ids, mode);
                assert_eq!(new.rejected, old.rejected, "{:?} width {width} way {mode}", sp.delim);
                assert_eq!(new.row_line, old.row_line, "{:?} width {width} way {mode}", sp.delim);
                assert_eq!(shown(&new, &lines, width), shown(&old, &lines, width), "{:?} width {width} way {mode}", sp.delim);
                // a cell is a span of its line each way, or of the pool each
                // way; but a value of JSON was never a span before
                if !json {
                    assert_eq!(new.cells, old.cells, "{:?} width {width} way {mode}", sp.delim);
                }
            }
        }
        let mut some = Lines::default();
        for (n, text) in texts.iter().enumerate() {
            some.push(text, 0.0, 0);
            for width in [1, 3] {
                let old = parse_chunk(sp, width, &some, &[n as u32], 0);
                let new = parse_chunk(sp, width, &some, &[n as u32], 2);
                assert_eq!(new.rejected, old.rejected, "{:?} line {text:?}", sp.delim);
                assert_eq!(shown(&new, &some, width), shown(&old, &some, width), "{:?} line {text:?}", sp.delim);
                if !json {
                    assert_eq!((new.cells, new.pool), (old.cells, old.pool), "{:?} line {text:?}", sp.delim);
                }
            }
        }
        (rows, pooled)
    }

    /// A comma table is split into the same cells each way: by the
    /// splitter, and straight into the table by a loop or many bytes at a
    /// time.
    #[test]
    fn a_comma_table_is_split_the_same_each_way() {
        let long = format!("{},{},{}", "a".repeat(31), "b".repeat(32), "c".repeat(33));
        let at_the_edges = format!("{},x,{}", "p".repeat(31), "q".repeat(29));
        let quoted_far = format!("\"{}\",\"{}\",\"x,y\"", "q".repeat(30), "r,".repeat(20));
        let mut texts: Vec<String> = [
            "a,b,c",
            "1,2,3",
            " 1 , 2 ,3 ",
            ",,",
            "",
            "   ",
            "1,2",
            "1,2,3,4",
            "1,\"x,y\",3",
            "\"1\",\"2\",\"3\"",
            "\"1\",\"\",\" 3 \"",
            "  \"1\",2,\"3\"  ",
            "\"1\",2,\"3\",",
            "\"a,b\",\"c\"",
            "1,say \"hi\",3",
            "1,\"say \"\"hi\"\"\",3",
            "1,\"x\"y,3",
            "1, \"x\",3",
            "1,\"x\" ,3",
            "1,\"x,3",
            "\"",
            "\"\"",
            "\"\",\"\",\"\"",
            "1,\t2,3",
            "1,2\t2,3",
            "\t1,2,3\t",
            "1,\"a\tb\",3",
            "h\u{e9}llo,\u{a0}w\u{f6}rld\u{a0},\u{3000}",
            "\u{a0}\"1\",2,3\u{a0}",
            "1,2,3\r",
            long.as_str(),
            at_the_edges.as_str(),
            quoted_far.as_str(),
            "1,2,\"3",
            "x,y,z",
        ]
        .iter()
        .map(|s| s.to_string())
        .chain((0..70).map(|n| format!("{},{},{}", "x".repeat(n), "y".repeat(n % 7), "z".repeat(70 - n))))
        .chain((0..70).map(|n| format!("\"{}\",{},\"{}\"", "x".repeat(n), "y".repeat(n % 7), ",".repeat(70 - n))))
        .collect();
        let mut dice = Dice(11);
        texts.extend(made_up(&mut dice, 3000, &[",", ",", ",", "\"", "\"", " ", "ab", "c", "\u{e9}", "\t", "\",\"", "\"\""]));
        texts.extend(["end,of,text".to_string(), "a,b".to_string(), "\"1\",2,\"3\"".to_string()]);
        let (rows, pooled) = same_each_way(&Splitter::new(Delimiter::Str(",".into())), 6, &texts);
        assert!(rows > 2000 && pooled > 100, "{rows} rows, {pooled} cells of the pool");
    }

    /// And so is a table of any other delimiter.
    #[test]
    fn every_table_is_split_the_same_each_way() {
        let mut dice = Dice(5);
        // one byte: a tab is cut at where it is the delimiter, and widened
        // in a cell where it is not; a quote is text
        for d in ["\t", "|", ";", " ", "\""] {
            let mut texts = made_up(&mut dice, 3000, &[d, d, d, "\"", " ", "  ", "ab", "c", "\u{e9}", "\t", ","]);
            texts.extend([format!("{0}a{0}b{0}", d), String::new(), "   ".into(), format!("{}{d}{}", "a".repeat(31), "b".repeat(40))]);
            let (rows, _) = same_each_way(&Splitter::new(Delimiter::Str(d.into())), 6, &texts);
            assert!(rows > 2000, "{d:?}: {rows} rows");
        }
        // a text of several bytes, one that can overlap itself among them
        for d in [", ", "||", " | ", "aa", "\u{2502}"] {
            let mut texts = made_up(&mut dice, 3000, &[d, d, d, "|", " ", "a", "bc", "\u{e9}", "\t", ","]);
            texts.extend([format!("{0}a{0}b{0}", d), String::new(), "aaa".into(), "aaaa".into(), " a ".into()]);
            let (rows, _) = same_each_way(&Splitter::new(Delimiter::Str(d.into())), 6, &texts);
            assert!(rows > 2000, "{d:?}: {rows} rows");
        }
        // spaces: any number, and two or more; a cap on the cells, where the
        // last takes what is left; rules under a header; other blank bytes
        let pieces = [" ", " ", "  ", "   ", "ab", "c", "ab", "c", "--", "==", "-", "+", "\t", "\u{a0}", "\u{e9}", "\u{1f}"];
        for d in [Delimiter::Space, Delimiter::DoubleSpace] {
            for max in [0, 1, 2, 3, 5] {
                let mut texts = made_up(&mut dice, 3000, &pieces);
                texts.extend(made_up(&mut dice, 2000, &[" ", "  ", "   ", "ab", "c", "defgh", "-"]));
                texts.extend(["---  ---  ---", "--- --- ---", "=== ==", "  a  b  ", " a b ", "a  b c  d   e", "", "    "].map(String::from));
                texts.extend((0..40).map(|n| format!("{} {}  {}", "x".repeat(n), "y".repeat(40 - n), "z".repeat(n % 5 + 1))));
                let mut sp = Splitter::new(d.clone());
                sp.max_fields = max;
                let (rows, _) = same_each_way(&sp, 6, &texts);
                assert!(rows > 2000, "{d:?} cap {max}: {rows} rows");
                // a table read by its header: a row short of cells is cut
                // where the columns start
                sp.aligned = Some(vec![0, 4, 9]);
                let (rows, _) = same_each_way(&sp, 6, &texts);
                assert!(rows > 1000, "{d:?} cap {max}, by its header: {rows} rows");
            }
        }
        // the line as it is
        let mut texts = made_up(&mut dice, 2000, &[" ", "ab", "\t", "\u{e9}", ",", "\r"]);
        texts.extend([String::new(), "   ".into(), "a\tb".into()]);
        let (rows, pooled) = same_each_way(&Splitter::new(Delimiter::Raw), 2, &texts);
        assert!(rows > 2000 && pooled > 100, "raw: {rows} rows, {pooled} cells of the pool");
        // the groups of a pattern: one that is not in the line, one with a tab
        let re = Delimiter::regex(r"(?P<a>\w+) (?P<b>[\w\t ]*?)(?P<c>-\w+)?(?P<d>,.*)?$").unwrap();
        let mut texts = made_up(&mut dice, 3000, &[" ", " ", "ab", "c", "\t", "-", ",", "\u{e9}"]);
        texts.extend(["ab c".into(), "ab c\td-e,f".into(), "ab ".into(), String::new()]);
        let (rows, pooled) = same_each_way(&Splitter::new(re), 5, &texts);
        assert!(rows > 200 && pooled > 30, "pattern: {rows} rows, {pooled} cells of the pool");
        // and what is not put straight into the table is split as it was
        let mut sp = Splitter::new(Delimiter::Str("|".into()));
        sp.bordered = true;
        let texts: Vec<String> = ["| a | b |", "+---+---+", "| 1 | 2 |", "|---|---|", "1 | 2"].map(String::from).into();
        assert_eq!(same_each_way(&sp, 3, &texts).0, 3);
        let mut sp = Splitter::new(Delimiter::Space);
        sp.column_positions = Some(vec![0, 4, 9]);
        let texts = made_up(&mut dice, 500, &[" ", "  ", "ab", "c", "defgh"]);
        assert!(same_each_way(&sp, 4, &texts).0 > 300);
        let texts: Vec<String> = [r#"{"a": 1, "b": "x"}"#, r#"{"a": 2}"#, "no", r#"[1, 2]"#].map(String::from).into();
        assert_eq!(same_each_way(&Splitter::new(Delimiter::Json), 2, &texts).0, 2);
    }

    /// Lines of JSON put together at random go straight into the table as
    /// the general way puts them: the same rows, the same lines left out.
    #[test]
    fn json_is_read_the_same_each_way() {
        let mut dice = Dice(3);
        let values = [
            "1", "-0", "12.5", "1.50", "0.05", "1e5", "true", "false", "null", "\"\"", "\"text\"", "\" two words \"", "\"a\\nb\"", "\"\u{e9}\"",
            "\"tab\\there\"", "[]", "[1, \"a\", null]", "{\"k\": [1.0, 2]}", "NaN", "01", "\"open", "\"a\tb\"",
        ];
        let mut texts = vec![];
        for _ in 0..4000 {
            let n = dice.roll(5);
            let mut line = String::from("{");
            for i in 0..n {
                let key = if dice.roll(15) == 0 { "a" } else { ["a", "b", "c", "d", "e"][i] };
                let pad = ["", " ", "  "][dice.roll(3)];
                line.push_str(&format!("\"{key}\":{pad}{}{}", values[dice.roll(values.len())], if i + 1 < n { ", " } else { "" }));
            }
            line.push_str(["}", "}", "}", "} ", "", "]"][dice.roll(6)]);
            texts.push(line);
        }
        texts.extend(["{}".into(), "[1]".into(), String::new(), "{\"a\": true, \"b\": true}".into(), "{\"a\": true}".into()]);
        let (rows, _) = same_each_way(&Splitter::new(Delimiter::Json), 4, &texts);
        assert!(rows > 1000, "{rows} rows");
    }

    /// A pattern is matched by its steps as by the regex engine: lines of
    /// ASCII and not, with a tab in a group, with a group left out.
    #[test]
    fn a_pattern_is_matched_the_same_each_way() {
        let mut dice = Dice(9);
        let pieces = ["ab", "c", "12", "7", " ", "  ", "\t", "-", ",", "[", "]", ": ", "\u{e9}", "INFO"];
        let texts = made_up(&mut dice, 4000, &pieces);
        for (pattern, width) in [
            (r"(\w+) +(\d+)(?: \[([^\]]*)\])?(.*)", 4),
            (r"(?P<a>\S+)\s(?P<b>.*?)[-,](?P<c>.*)", 3),
            (r"(\d+|ab)(,|-)?\s*(\S*)", 3),
            (r"(.*) (.*) (.*) (.*) (.*)x", 5),
        ] {
            let re = Delimiter::regex(pattern).unwrap();
            assert!(matches!(&re, Delimiter::Regex { quick: Some(_), .. }), "{pattern}");
            let (rows, _) = same_each_way(&Splitter::new(re), width, &texts);
            assert!(rows > 30 || pattern.ends_with('x'), "{pattern}: {rows} rows");
        }
    }

    #[test]
    fn spans_and_pool_cells() {
        let mut lines = Lines::default();
        lines.extend(["a,b", "1,\"x,y\"", "bad", "3,\t4"], 0.0, 0);
        let mut t = Table::new(Splitter::new(Delimiter::Str(",".into())), 2, 1);
        t.catch_up(&lines);
        assert_eq!(t.rows(), 2);
        assert_eq!(t.row(&lines, 0).collect::<Vec<_>>(), ["1", "x,y"]);
        assert_eq!(t.row(&lines, 1).collect::<Vec<_>>(), ["3", "4"]);
        assert_eq!(t.rejected, [(2, Some(1))]);
        lines.push("5,6", 0.0, 0);
        t.catch_up(&lines);
        assert_eq!(t.row(&lines, 2).collect::<Vec<_>>(), ["5", "6"]);
    }

    /// Everything a table of `texts` shows: its rows, and the lines it left out.
    fn all_of(t: &Table, lines: &Lines) -> (Vec<Vec<String>>, Vec<(u32, Option<usize>)>, Vec<u32>) {
        let rows = (0..t.rows()).map(|r| t.row(lines, r).map(|s| s.to_string()).collect()).collect();
        (rows, t.rejected.clone(), t.row_line.clone())
    }

    /// Take ranges of lines out of a table that is being added to: after
    /// each, the table is the one that the lines left would have made, and
    /// goes on with the lines that arrive.
    fn as_if_never_read(sp: &Splitter, width: usize, texts: &[String]) -> usize {
        let mut dice = Dice(texts.len() as u64);
        let (first, mut rest) = texts.split_at(texts.len() / 2);
        let mut left: Vec<String> = first.to_vec();
        let mut lines = Lines::default();
        lines.extend(first.iter().map(|s| s.as_str()), 0.0, 0);
        let mut t = Table::new(sp.clone(), width, 0);
        t.catch_up(&lines);
        let (mut gone, mut pooled) = (0, 0);
        for round in 0..40 {
            let n = lines.len();
            // from the start mostly, as a limit does; from the middle too, and all of it
            let lo = if round % 3 == 2 { dice.roll(n + 1) } else { 0 };
            let hi = if round == 20 { n } else { (lo + dice.roll(n / 6 + 2)).min(n) };
            let (rows, rejected) = (t.rows(), t.rejected.len());
            pooled += t.pool.len();
            lines.drop_range(lo, hi);
            let (went, unparsed) = t.drop_lines(lo as u32, hi as u32);
            lines.slim();
            t.slim();
            left.drain(lo..hi);
            gone += hi - lo;
            assert_eq!((t.rows(), t.rejected.len()), (rows - went.len(), rejected - unparsed));
            // some more arrive
            let more = dice.roll(rest.len().min(60) + 1);
            lines.extend(rest[..more].iter().map(|s| s.as_str()), 0.0, 0);
            left.extend_from_slice(&rest[..more]);
            rest = &rest[more..];
            t.catch_up(&lines);
            let mut fresh = Lines::default();
            fresh.extend(left.iter().map(|s| s.as_str()), 0.0, 0);
            let mut want = Table::new(sp.clone(), width, 0);
            want.catch_up(&fresh);
            assert_eq!((0..lines.len()).map(|i| lines.get(i)).collect::<Vec<_>>(), left, "round {round}: lines");
            assert_eq!(all_of(&t, &lines), all_of(&want, &fresh), "round {round}: lines {lo}..{hi} of {n}");
            assert_eq!((t.planned(), t.parsed_to, t.follow_from), (left.len(), left.len(), left.len()));
        }
        assert_eq!(lines.gone, gone);
        pooled
    }

    #[test]
    fn a_table_without_some_lines_is_as_if_they_were_never_read() {
        // cells in quotes are kept apart from their lines
        let mut dice = Dice(5);
        let mut texts: Vec<String> = (0..1500)
            .map(|n| match dice.roll(5) {
                0 => format!("\"{n}, x\",{},\"say \"\"{n}\"\"\"", n % 7),
                1 => format!("{n},only two"),
                2 => "not a row".to_string(),
                _ => format!("{n},{},plain {n}", n % 7),
            })
            .collect();
        assert!(as_if_never_read(&Splitter::new(Delimiter::Str(",".into())), 3, &texts) > 100);
        // and so are the words of JSON, which rows read together share
        texts = (0..1500)
            .map(|n| match dice.roll(6) {
                0 => format!("{{\"id\": {n}, \"ok\": true, \"at\": \"a\\nb {n}\"}}"),
                1 => format!("{{\"id\": {n}, \"ok\": null, \"at\": 1.50}}"),
                2 => "{\"id\": 1}".to_string(),
                3 => "no json".to_string(),
                _ => format!("{{\"id\": {n}, \"ok\": false, \"at\": \"plain\"}}"),
            })
            .collect();
        assert!(as_if_never_read(&Splitter::new(Delimiter::Json), 3, &texts) > 100);
        let texts: Vec<String> = (0..600).map(|n| format!("line {n}")).collect();
        as_if_never_read(&Splitter::new(Delimiter::Raw), 1, &texts);
    }

    #[test]
    fn a_place_moves_with_the_lines() {
        assert_eq!([3, 4, 6, 7, 9].map(|l| moved(l, 4, 7)), [Some(3), None, None, Some(4), Some(6)]);
        assert_eq!([3, 4, 6, 7, 9].map(|at| moved_to(at, 4, 7)), [3, 4, 4, 4, 6]);
    }
}
