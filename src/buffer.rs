//! One tab's view of the data: its columns and its query (filters, time
//! window, groups, aggregates, sort), ported from nless/buffer*.py and
//! spec/data-pipeline.md.
//!
//! The rows a view shows are defined by Python's full rebuild:
//!
//!   parsed rows → filters → time window → groups → types → sort
//!
//! `rebuild` runs exactly that.  `update` takes in the rows parsed since
//! the last call and gives the same result without starting over, as the
//! Python streaming paths are tested to.
//!
//! Deliberate differences from Python (spec §26), all in favour of
//! numbers that cannot be wrong:
//! - derived columns are worked out only for derived columns (§26.1), keep
//!   their source column and JSON path apart (§26.2) and never read
//!   `_source` in place of a data cell (§26.5);
//! - filters never drop lines from the source: a filtered tab is a query;
//! - filters on `count` and aggregate columns apply to the groups, not to
//!   the lines before grouping.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};

use ahash::RandomState;
use fancy_regex::{Captures, Regex as FRegex};
use rayon::prelude::*;
use regex::Regex;

use crate::aggregate::{Accumulator, Aggregate};
use crate::delimiter::{Delimiter, Splitter};
use crate::expr::{Expr, Value};
use crate::pyfmt::{py_json_cell, py_strip};
use crate::sortkeys::Keys;
use crate::store::{Dict, Lines, Table};
use crate::types::{
    ColumnType, DateHint, datetime_sort_value, detect_datetime_format, format_arrival,
    infer_column_type, sort_key,
};

/// The lines and every table parsed from them.  Buffers are queries over
/// one table each.
#[derive(Default)]
pub struct Data {
    pub lines: Lines,
    pub tables: Vec<Table>,
    /// The input has ended: no more lines come.
    pub done: bool,
    /// Tables that rows were taken out of, where another table starts
    /// under them: their views are to be made again.
    pub cut: Vec<usize>,
}

impl Data {
    pub fn catch_up(&mut self) {
        let Data { lines, tables, done, cut } = self;
        for (i, t) in tables.iter_mut().enumerate() {
            let rows = t.rows();
            t.catch_up(lines);
            // (rows that were there are gone only if fewer are left: an
            // end takes them from the last one up)
            if crate::ingest::end_table(lines, t, *done) && t.rows() < rows {
                cut.push(i);
            }
        }
    }

    /// Take lines `lo..hi` out to make room, and their rows out of every
    /// table: from here on it is as if they had never been read, but for
    /// the count of them (`Lines::gone`).  The lines after them move down,
    /// and so do the rows: what holds a number of either is to be told.
    /// Returns for each table the rows that went, and how many of its
    /// lines that did not parse.
    ///
    /// With `slim` the room they leave is given back where it is most of
    /// what there is.  Under a limit on the memory it is not: the room was
    /// taken for all the lines that fit, and a list that is given less is
    /// moved again when more of them come.
    pub fn drop_lines(&mut self, lo: usize, hi: usize, slim: bool) -> Vec<(std::ops::Range<usize>, usize)> {
        let hi = hi.min(self.lines.len());
        if lo >= hi {
            return self.tables.iter().map(|_| (0..0, 0)).collect();
        }
        self.catch_up();
        self.lines.drop_range(lo, hi);
        let went = self.tables.iter_mut().map(|t| t.drop_lines(lo as u32, hi as u32)).collect();
        if slim {
            self.lines.slim();
            self.tables.iter_mut().for_each(|t| t.slim());
        }
        went
    }

    /// Give back the room that is not in use, where it is most of what
    /// there is.
    pub fn slim(&mut self) {
        self.lines.slim();
        self.tables.iter_mut().for_each(|t| t.slim());
    }

    /// Give back the room that lines taken out have left.
    pub fn compact(&mut self) {
        for t in &mut self.tables {
            t.compact();
        }
        self.lines.compact();
    }

    /// Take room for `n` lines like the ones held, and their rows.
    pub fn room_for(&mut self, n: usize) {
        let lines = self.lines.len();
        self.lines.room_for(n);
        for t in &mut self.tables {
            t.room_for(lines, n);
        }
    }

    /// The lines like the ones held that there is room for, and for their
    /// rows, with no list moved to grow.
    pub fn room(&self) -> usize {
        let lines = self.lines.len();
        self.tables.iter().map(|t| t.room(lines)).fold(self.lines.room(), usize::min)
    }

    /// The memory the lines and the tables fill.
    pub fn filled(&self) -> usize {
        self.lines.filled() + self.tables.iter().map(|t| t.filled()).sum::<usize>()
    }

    /// The memory held: (the text of the lines, what is kept of each
    /// line, the tables).
    pub fn held(&self) -> (usize, usize, usize) {
        let (text, each) = self.lines.held();
        (text, each, self.tables.iter().map(|t| t.held()).sum())
    }
}

pub const COUNT: &str = "count";
pub const ARRIVAL: &str = "_arrival";
pub const SOURCE: &str = "_source";
pub const UNIQUE_LABEL: &str = "U";
pub const SPLIT_LABEL: &str = "⑃";
/// Render position of a column the `-c` filter leaves out.
pub const FAR_RIGHT: usize = 99_999;

pub fn is_metadata(name: &str) -> bool {
    matches!(name, COUNT | ARRIVAL | SOURCE)
}

/// How a derived column gets its cell from other cells of the row.
#[derive(Clone, Debug)]
pub enum Derive {
    /// `let name = expr`
    Expr(Arc<Expr>),
    /// A value inside the JSON of `column`, at `path`.
    Json { column: String, path: Vec<String> },
    /// `key=value` pairs in `column`.
    Kv { column: String, key: String },
    /// Group `group` (1-based) of `re.match` on `column`.
    Regex { column: String, re: Arc<FRegex>, group: usize, pattern: String },
    /// Part `index` of `column` split by a delimiter.
    Split { column: String, splitter: Arc<Splitter>, index: usize },
}

impl Derive {
    fn source_columns(&self) -> Vec<&str> {
        match self {
            Derive::Expr(e) => e.columns.iter().map(|s| s.as_str()).collect(),
            Derive::Json { column, .. }
            | Derive::Kv { column, .. }
            | Derive::Regex { column, .. }
            | Derive::Split { column, .. } => vec![column.as_str()],
        }
    }
}

#[derive(Clone, Debug)]
pub enum Src {
    /// Cell `i` of the table row.
    Data(usize),
    Count,
    Arrival,
    Source,
    Derived(Derive),
    Aggregate(Aggregate),
}

/// Cell text worked out once per row and kept.
type Cells = Arc<Vec<Box<str>>>;

#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    pub src: Src,
    /// Labels after the name in the header, other than the type label.
    pub labels: Vec<String>,
    pub render: usize,
    pub hidden: bool,
    pub pinned: bool,
    pub detected: Option<ColumnType>,
    pub type_override: Option<ColumnType>,
    pub hint: Option<DateHint>,
    /// `:sub` on this column: pattern and Python replacement text.
    pub substitution: Option<(Arc<FRegex>, String)>,
    /// `--format-timestamp` / `@` on this column.
    pub display_fmt: Option<String>,
    derived: Option<Cells>,
    post: Option<Cells>,
}

impl Column {
    pub fn new(name: impl Into<String>, src: Src, render: usize) -> Self {
        Column {
            name: name.into(),
            src,
            labels: vec![],
            render,
            hidden: false,
            pinned: false,
            detected: None,
            type_override: None,
            hint: None,
            substitution: None,
            display_fmt: None,
            derived: None,
            post: None,
        }
    }

    fn without_cells(&self) -> Column {
        Column {
            labels: self.labels.clone(),
            hidden: self.hidden,
            pinned: self.pinned,
            detected: self.detected,
            type_override: self.type_override,
            hint: self.hint.clone(),
            substitution: self.substitution.clone(),
            display_fmt: self.display_fmt.clone(),
            ..Column::new(self.name.clone(), self.src.clone(), self.render)
        }
    }

    pub fn effective_type(&self) -> Option<ColumnType> {
        self.type_override.or(self.detected)
    }

    pub fn is_metadata(&self) -> bool {
        matches!(self.src, Src::Count | Src::Arrival | Src::Source)
    }

    pub fn is_computed(&self) -> bool {
        !matches!(self.src, Src::Data(_))
    }

    /// `name #`, `name @ U`: the header text.
    pub fn header(&self) -> String {
        let mut parts: Vec<&str> = vec![];
        match self.effective_type() {
            Some(ColumnType::Numeric) => parts.push("#"),
            Some(ColumnType::Datetime) => parts.push("@"),
            _ => {}
        }
        parts.extend(self.labels.iter().map(|s| s.as_str()));
        format!("{} {}", self.name, parts.join(" ")).trim_end().to_string()
    }

    /// The table cell this column shows as it is, if it does: such a cell
    /// is a piece of its line unless the table keeps it apart.
    pub fn of_table(&self) -> Option<usize> {
        match (&self.src, &self.post) {
            (Src::Data(i), None) => Some(*i),
            _ => None,
        }
    }

    fn has_post(&self) -> bool {
        self.substitution.is_some() || self.display_fmt.is_some()
    }

    /// Clear the per-row cache after the column's rule changed.
    pub fn invalidate(&mut self) {
        self.derived = None;
        self.post = None;
    }
}

/// `_make_columns`: names stringified, repeats renamed `x_2`, `x_3`.
pub fn make_columns(names: &[String]) -> Vec<Column> {
    let mut seen: HashMap<&str, usize> = HashMap::new();
    names
        .iter()
        .enumerate()
        .map(|(i, n)| {
            let k = seen.entry(n).or_insert(0);
            *k += 1;
            let name = if *k == 1 { n.clone() } else { format!("{n}_{k}") };
            Column::new(name, Src::Data(i), i)
        })
        .collect()
}

#[derive(Clone, Debug)]
pub struct Filter {
    /// None: any column.
    pub column: Option<String>,
    pub pattern: Option<Arc<FRegex>>,
    pub exclude: bool,
    pub expr: Option<Arc<Expr>>,
    /// The pattern as typed, or the expression's source.
    pub text: String,
}

/// The filters again, for one thread to match with.  A regex keeps what it
/// works with for the thread that used it first; any other thread takes a
/// lock for each match, which costs more than matching a short cell does.
fn own_filters(fs: &[(&Filter, Vec<Option<usize>>)]) -> Vec<(Filter, Vec<Option<usize>>)> {
    fs.iter()
        .map(|(f, cols)| {
            let pattern = f.pattern.as_ref().map(|re| Arc::new(FRegex::clone(re)));
            (Filter { pattern, ..(*f).clone() }, cols.clone())
        })
        .collect()
}

impl Filter {
    /// A regex filter as `f`, `-f` and `F` make it: case ignored.
    pub fn regex(column: Option<String>, pattern: &str, exclude: bool) -> Result<Filter, String> {
        let re = FRegex::new(&format!("(?i){}", crate::delimiter::py_regex(pattern)))
            .map_err(|e| e.to_string())?;
        Ok(Filter { column, pattern: Some(Arc::new(re)), exclude, expr: None, text: pattern.to_string() })
    }

    pub fn expr(e: Expr) -> Filter {
        let text = e.source.clone();
        Filter { column: None, pattern: None, exclude: false, expr: Some(Arc::new(e)), text }
    }

    pub fn columns(&self) -> Vec<&str> {
        match (&self.expr, &self.column) {
            (Some(e), _) => e.columns.iter().map(|s| s.as_str()).collect(),
            (None, Some(c)) => vec![c.as_str()],
            _ => vec![],
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Window {
    pub seconds: f64,
    /// A date column; None: arrival time.
    pub column: Option<String>,
    /// `5m+`: the window moves with the clock.
    pub rolling: bool,
    /// Fixed windows end at the time they were set.
    pub ceiling: Option<f64>,
}

static DURATION_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)([0-9]+(?:\.[0-9]+)?)\s*([dhms])").unwrap());

/// `_parse_duration`: a bare number is minutes; else `1h30m`-style parts.
/// Unlike Python, `inf`, `nan` and negative numbers are refused (§26.8).
pub fn parse_duration(text: &str) -> Option<f64> {
    let t = py_strip(text);
    if let Ok(f) = t.replace('_', "").parse::<f64>() {
        // Python's float(text) * 60: inf and negatives pass too.
        return Some(f * 60.0);
    }
    let total: f64 = DURATION_RE
        .captures_iter(t)
        .map(|c| {
            let n: f64 = c[1].parse().unwrap_or(0.0);
            n * match c[2].to_ascii_lowercase().as_str() {
                "d" => 86400.0,
                "h" => 3600.0,
                "m" => 60.0,
                _ => 1.0,
            }
        })
        .sum();
    (total > 0.0).then_some(total)
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[derive(Clone, Debug, Default)]
pub struct Group {
    /// The latest row of the group: its cells are the ones shown.
    pub last: u32,
    pub count: u64,
    pub acc: Vec<Accumulator>,
    /// Changed by the latest update (shown green).
    pub fresh: bool,
}

/// A hasher for keys that are hashes already ([`Groups::parts`]): a map
/// that grows then moves its keys without reading what they were made of.
#[derive(Clone, Copy, Debug, Default)]
struct AsIs(u64);

impl std::hash::Hasher for AsIs {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.0 = self.0.rotate_left(8) ^ b as u64;
        }
    }
    fn write_u64(&mut self, n: u64) {
        self.0 = n;
    }
}

impl std::hash::BuildHasher for AsIs {
    type Hasher = AsIs;
    fn build_hasher(&self) -> AsIs {
        AsIs(0)
    }
}

/// How many maps the groups are kept in: rows are placed in them in
/// parallel, each map by one job.
const PARTS: usize = 64;

/// A view of this many rows has a [`Dict`] made for a column of few
/// values.  (the tests make one for any, so that every one of them asks
/// by it)
const DICT_ROWS: usize = if cfg!(test) { 0 } else { 65_536 };

#[cfg(test)]
thread_local! {
    /// Ask no column by its [`Dict`]: for checking that one changes nothing.
    pub(crate) static NO_DICT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The map a key with this hash is in.  (not the bits a map places it by)
fn part_of(hash: u64) -> usize {
    (hash >> 48) as usize % PARTS
}

/// Marks a group first seen in this call, in the map until it has its
/// place in the list.
const NEW: u32 = 1 << 31;

#[cfg(test)]
thread_local! {
    /// Tests: a key gets one of four hashes, so most are found some steps on.
    static WEAK_HASH: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[derive(Clone, Debug, Default)]
pub struct Groups {
    /// The group of each key, under the hash of the key's cells.  The
    /// cells are not kept: they are those of the group's latest row.  Two
    /// keys with one hash: the later is under the hash moved on by a step.
    parts: Vec<HashMap<u64, u32, AsIs>>,
    hasher: RandomState,
    pub list: Vec<Group>,
    /// The groups the latest update changed: those marked `fresh`.
    changed: Vec<u32>,
    key_cols: Vec<usize>,
    /// One accumulator per distinct source column: (column, keep values).
    plan: Vec<(usize, bool)>,
    /// Per aggregate column: index into `plan`, or None when its source
    /// is gone.
    targets: HashMap<usize, Option<usize>>,
}

/// What the view shows, in order.
#[derive(Clone, Debug, Default)]
pub struct View {
    /// Table rows, or group indexes when grouped.
    pub order: Vec<u32>,
    pub groups: Option<Groups>,
    /// Sort keys of `order`, ascending display order reversed for desc.
    keys: Option<Keys>,
    /// Ungrouped: table rows from here on arrived in the last update.
    pub fresh_from: u32,
}

#[derive(Clone, Debug, Default)]
pub struct Buffer {
    pub table: usize,
    /// In data order: count first, then the data, derived columns,
    /// `_arrival`, `_source`, aggregates.
    pub columns: Vec<Column>,
    pub filters: Vec<Filter>,
    /// Group keys, in the order they were added.
    pub unique: Vec<String>,
    pub sort: Option<(String, bool)>,
    pub window: Option<Window>,
    pivot_hidden: Vec<String>,
    pub view: View,
    /// Table rows taken in so far.
    pub seen: usize,
    /// Rows parsed and kept (before filters), for the status bar.
    pub skipped_by_window: usize,
    /// Bumped whenever the view may have changed (search matches follow it).
    pub version: u64,
    /// Bumped by every full rebuild (a search starts over from the top).
    pub generation: u64,
}

impl Buffer {
    pub fn new(table: usize, columns: Vec<Column>) -> Self {
        Buffer { table, columns, ..Default::default() }
    }

    /// `_ensure_arrival_column` and, for merged sources, `_ensure_source_column`.
    pub fn add_metadata_columns(&mut self, merged: bool) {
        let n = self.columns.len();
        let mut a = Column::new(ARRIVAL, Src::Arrival, n);
        a.hidden = true;
        self.columns.push(a);
        if merged {
            for c in self.columns.iter_mut() {
                if !c.hidden {
                    c.render += 1;
                }
            }
            let mut s = Column::new(SOURCE, Src::Source, 0);
            s.pinned = true;
            self.columns.push(s);
        }
    }

    // ------------------------------------------------------------ lookups

    /// The column called `name`; on a repeat the later one wins.
    pub fn col_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().rposition(|c| c.name == name)
    }

    pub fn names(&self) -> Vec<String> {
        self.columns.iter().map(|c| c.name.clone()).collect()
    }

    /// Visible columns in display order.
    pub fn visible(&self) -> Vec<usize> {
        let mut v: Vec<usize> = (0..self.columns.len()).filter(|&i| !self.columns[i].hidden).collect();
        v.sort_by_key(|&i| self.columns[i].render);
        v
    }

    pub fn grouped(&self) -> bool {
        !self.unique.is_empty()
    }

    pub fn len(&self) -> usize {
        self.view.order.len()
    }

    pub fn is_empty(&self) -> bool {
        self.view.order.is_empty()
    }

    /// Whether the shown rows are table rows in the order they came:
    /// not grouped, not sorted.
    pub fn in_table_order(&self) -> bool {
        self.view.groups.is_none() && self.sort.is_none()
    }

    /// Where a table row is shown, or the first row shown after it, in a
    /// view in table order.
    pub fn shown_at(&self, row: u32) -> usize {
        self.view.order.partition_point(|&r| r < row)
    }

    /// The table row behind a shown row.
    pub fn row_of(&self, i: usize) -> u32 {
        let o = self.view.order[i];
        match &self.view.groups {
            Some(g) => g.list[o as usize].last,
            None => o,
        }
    }

    pub fn is_fresh(&self, i: usize) -> bool {
        let o = self.view.order[i];
        match &self.view.groups {
            Some(g) => g.list[o as usize].fresh,
            None => o >= self.view.fresh_from,
        }
    }

    /// The text of column `c` in shown row `i`.
    pub fn cell<'a>(&'a self, d: &'a Data, i: usize, c: usize) -> Cow<'a, str> {
        let o = self.view.order[i];
        match &self.view.groups {
            Some(g) => self.group_cell(d, g, o as usize, c),
            None => self.row_cell(d, o as usize, c),
        }
    }

    /// The values of column `c` in the view that are not empty, the most
    /// common first, and those as common in the order they are first shown
    /// (`_get_column_values`).
    pub fn values_by_count(&self, d: &Data, c: usize) -> Vec<String> {
        // for each value: how many, and where it is first shown
        type Counts<'a> = std::collections::HashMap<Cow<'a, str>, (usize, u32), ahash::RandomState>;
        fn count<'a>(mut counts: Counts<'a>, v: Cow<'a, str>, at: u32) -> Counts<'a> {
            if !v.is_empty() {
                let e = counts.entry(v).or_insert((0, at));
                e.0 += 1;
                e.1 = e.1.min(at);
            }
            counts
        }
        fn join<'a>(x: Counts<'a>, y: Counts<'a>) -> Counts<'a> {
            let (mut all, few) = if x.len() >= y.len() { (x, y) } else { (y, x) };
            for (v, (n, at)) in few {
                let e = all.entry(v).or_insert((0, at));
                e.0 += n;
                e.1 = e.1.min(at);
            }
            all
        }
        let counts = match &self.view.groups {
            Some(g) => self
                .view
                .order
                .par_iter()
                .enumerate()
                .fold(Counts::default, |counts, (i, &gi)| count(counts, self.group_cell(d, g, gi as usize, c), i as u32))
                .reduce(Counts::default, join),
            None => {
                if let Some(dict) = self.dict_of(d, c, self.view.order.len()) {
                    return self.dict_values_by_count(&dict);
                }
                // read in the order of the table, which is the order the
                // cells are in memory, whatever the view is sorted by
                let mut shown = vec![u32::MAX; d.tables[self.table].rows()];
                for (i, &r) in self.view.order.iter().enumerate() {
                    shown[r as usize] = i as u32;
                }
                shown
                    .par_iter()
                    .enumerate()
                    .filter(|(_, at)| **at != u32::MAX)
                    .fold(Counts::default, |counts, (r, &at)| count(counts, self.row_cell(d, r, c), at))
                    .reduce(Counts::default, join)
            }
        };
        let mut v: Vec<(Cow<str>, (usize, u32))> = counts.into_iter().collect();
        v.par_sort_unstable_by(|(_, x), (_, y)| y.0.cmp(&x.0).then(x.1.cmp(&y.1)));
        v.into_iter().map(|(s, _)| s.into_owned()).collect()
    }

    /// [`Self::values_by_count`] of a column of few values: counted by
    /// the value each row has.
    fn dict_values_by_count(&self, dict: &Dict) -> Vec<String> {
        const CHUNK: usize = 65_536;
        let n = dict.values.len();
        // for each value: how many, and where it is first shown
        let (counts, first) = self
            .view
            .order
            .par_chunks(CHUNK)
            .enumerate()
            .map(|(k, chunk)| {
                let (mut counts, mut first) = (vec![0usize; n], vec![u32::MAX; n]);
                for (j, &r) in chunk.iter().enumerate() {
                    let v = dict.codes[r as usize] as usize;
                    if counts[v] == 0 {
                        first[v] = (k * CHUNK + j) as u32;
                    }
                    counts[v] += 1;
                }
                (counts, first)
            })
            .reduce(
                || (vec![0usize; n], vec![u32::MAX; n]),
                |(mut counts, mut first), (c, f)| {
                    for v in 0..n {
                        counts[v] += c[v];
                        first[v] = first[v].min(f[v]);
                    }
                    (counts, first)
                },
            );
        let mut v: Vec<usize> = (0..n).filter(|&v| counts[v] > 0 && !dict.values[v].is_empty()).collect();
        v.sort_unstable_by(|&x, &y| counts[y].cmp(&counts[x]).then(first[x].cmp(&first[y])));
        v.into_iter().map(|v| dict.values[v].clone()).collect()
    }

    /// The [`Dict`] of column `c`, where it is as the table has it and
    /// `rows` rows are to be asked about.  One is made for a good part of
    /// a table that is not small; one that is made already is used for
    /// any rows that have at least as many as it has values (asking each
    /// value once is then no more work than asking each row).
    fn dict_of(&self, d: &Data, c: usize, rows: usize) -> Option<Arc<Dict>> {
        #[cfg(test)]
        if NO_DICT.with(|n| n.get()) {
            return None;
        }
        if self.columns[c].post.is_some() {
            return None;
        }
        let Src::Data(i) = self.columns[c].src else { return None };
        let t = &d.tables[self.table];
        let dict = match rows >= DICT_ROWS && rows >= t.rows() / 4 {
            true => t.dict(&d.lines, i),
            false => t.dict_made(i),
        };
        dict.filter(|dict| dict.values.len() <= rows)
    }

    fn group_cell<'a>(&'a self, d: &'a Data, g: &'a Groups, gi: usize, c: usize) -> Cow<'a, str> {
        let grp = &g.list[gi];
        match &self.columns[c].src {
            Src::Count => Cow::Owned(grp.count.to_string()),
            Src::Aggregate(a) => match g.targets.get(&c).copied().flatten() {
                Some(p) => Cow::Owned(grp.acc[p].text(a.func)),
                None => Cow::Borrowed(""),
            },
            _ => self.row_cell(d, grp.last as usize, c),
        }
    }

    /// The final text of column `c` in table row `row` (after `:sub` and
    /// timestamp formatting).
    pub fn row_cell<'a>(&'a self, d: &'a Data, row: usize, c: usize) -> Cow<'a, str> {
        let col = &self.columns[c];
        if let Some(p) = &col.post {
            return Cow::Borrowed(&p[row]);
        }
        self.raw_cell(d, row, c)
    }

    /// The text before `:sub` and formatting: what derived columns read.
    fn raw_cell<'a>(&'a self, d: &'a Data, row: usize, c: usize) -> Cow<'a, str> {
        let t = &d.tables[self.table];
        match &self.columns[c].src {
            Src::Data(i) => Cow::Borrowed(t.cell(&d.lines, row, *i)),
            Src::Derived(_) => match &self.columns[c].derived {
                Some(v) if row < v.len() => Cow::Borrowed(&v[row]),
                _ => Cow::Borrowed(""),
            },
            Src::Arrival => Cow::Owned(format_arrival(d.lines.arrival[t.row_line[row] as usize])),
            Src::Source => {
                let l = t.row_line[row] as usize;
                Cow::Borrowed(d.lines.sources.get(d.lines.source[l] as usize).map_or("", |s| s.as_str()))
            }
            Src::Count | Src::Aggregate(_) => Cow::Borrowed(""),
        }
    }

    // ------------------------------------------------------ derived cells

    /// Table rows `rows` are gone and the rows after them have moved down
    /// (`Data::drop_lines`): the cells worked out for them go too.  The
    /// view is to be made again.
    pub fn rows_dropped(&mut self, rows: std::ops::Range<usize>) {
        for c in self.columns.iter_mut() {
            for cells in [&mut c.derived, &mut c.post].into_iter().flatten() {
                let v = Arc::make_mut(cells);
                v.drain(rows.start.min(v.len())..rows.end.min(v.len()));
                if v.capacity() > 2 * v.len() {
                    v.shrink_to_fit();
                }
            }
        }
    }

    /// The memory the view and its worked-out cells take, roughly.
    pub fn held(&self) -> usize {
        let cells = |c: &Option<Cells>| c.as_ref().map_or(0, |v| v.capacity() * 16 + v.iter().map(|s| s.len()).sum::<usize>());
        self.view.order.capacity() * 4 + self.columns.iter().map(|c| cells(&c.derived) + cells(&c.post)).sum::<usize>()
    }

    /// The memory the view and its worked-out cells fill: `held` without
    /// the room kept to grow into, and quickly (a thousand cells of a
    /// column stand for all of them).
    pub fn filled(&self) -> usize {
        let cells = |c: &Option<Cells>| {
            let Some(v) = c.as_ref().filter(|v| !v.is_empty()) else { return 0 };
            let step = (v.len() / 1024).max(1);
            let (n, bytes) = v.iter().step_by(step).fold((0usize, 0usize), |(n, b), s| (n + 1, b + s.len()));
            v.len() * 16 + bytes * v.len() / n
        };
        self.view.order.len() * 4 + self.columns.iter().map(|c| cells(&c.derived) + cells(&c.post)).sum::<usize>()
    }

    /// Forget the cells worked out for the rows: they are worked out again
    /// when the columns are used.
    pub fn forget_cells(columns: &mut [Column]) {
        for c in columns {
            (c.derived, c.post) = (None, None);
        }
    }

    /// Work out derived and post-processed cells for rows parsed since the
    /// last call.
    fn extend_caches(&mut self, d: &Data) {
        let n = d.tables[self.table].rows();
        for j in 0..self.columns.len() {
            if self.extend_regex_group(d, j, n) || self.extend_kv_group(d, j, n) {
                continue;
            }
            if let Src::Derived(der) = &self.columns[j].src {
                let have = self.columns[j].derived.as_ref().map_or(0, |v| v.len());
                if have < n {
                    let der = der.clone();
                    let refs: Vec<Option<usize>> =
                        der.source_columns().iter().map(|name| self.ref_column(j, name)).collect();
                    let new: Vec<Box<str>> = (have..n)
                        .into_par_iter()
                        .map(|r| self.derive(d, &der, &refs, r).into_boxed_str())
                        .collect();
                    let v = self.columns[j].derived.get_or_insert_with(Default::default);
                    Arc::make_mut(v).extend(new);
                }
            }
        }
        for j in 0..self.columns.len() {
            if !self.columns[j].has_post() {
                self.columns[j].post = None;
                continue;
            }
            let have = self.columns[j].post.as_ref().map_or(0, |v| v.len());
            if have < n {
                let col = &self.columns[j];
                let new: Vec<Box<str>> = (have..n)
                    .into_par_iter()
                    .map(|r| post_process(col, &self.raw_cell(d, r, j)).into_boxed_str())
                    .collect();
                let v = self.columns[j].post.get_or_insert_with(Default::default);
                Arc::make_mut(v).extend(new);
            }
        }
    }

    /// Work out column `j` together with the later ones that read other groups
    /// of the same match, so that the regex runs once per row and not once per
    /// column. False when there is nothing to share.
    fn extend_regex_group(&mut self, d: &Data, j: usize, n: usize) -> bool {
        let info = |i: usize| match &self.columns[i].src {
            Src::Derived(Derive::Regex { column, re, group, .. }) => {
                let have = self.columns[i].derived.as_ref().map_or(0, |v| v.len());
                Some((self.ref_column(i, column), re, *group, have))
            }
            _ => None,
        };
        let Some((Some(src), re, _, have)) = info(j) else { return false };
        if have >= n {
            return false;
        }
        let same: Vec<(usize, usize)> = (j..self.columns.len())
            .filter_map(|i| {
                let (s, r, g, h) = info(i)?;
                (s == Some(src) && h == have && r.as_str() == re.as_str()).then_some((i, g))
            })
            .collect();
        if same.len() < 2 {
            return false;
        }
        const CHUNK: usize = 4096;
        let chunks: Vec<Vec<Vec<Box<str>>>> = (have..n)
            .into_par_iter()
            .step_by(CHUNK)
            .map(|from| {
                let to = (from + CHUNK).min(n);
                let mut out: Vec<Vec<Box<str>>> = same.iter().map(|_| Vec::with_capacity(to - from)).collect();
                for r in from..to {
                    let cell = self.raw_cell(d, r, src);
                    let caps = re.captures(cell.as_ref()).ok().flatten();
                    for (v, &(_, g)) in out.iter_mut().zip(&same) {
                        v.push(caps.as_ref().map_or_else(String::new, |c| group_text(c, g)).into_boxed_str());
                    }
                }
                out
            })
            .collect();
        for chunk in chunks {
            for (new, &(i, _)) in chunk.into_iter().zip(&same) {
                Arc::make_mut(self.columns[i].derived.get_or_insert_with(Default::default)).extend(new);
            }
        }
        true
    }

    /// Work out column `j` together with the later ones that read other keys
    /// of the same column, so that a row is read once and not once per key.
    /// False when there is nothing to share.
    fn extend_kv_group(&mut self, d: &Data, j: usize, n: usize) -> bool {
        let info = |i: usize| match &self.columns[i].src {
            Src::Derived(Derive::Kv { column, key }) => {
                let have = self.columns[i].derived.as_ref().map_or(0, |v| v.len());
                Some((self.ref_column(i, column), key, have))
            }
            _ => None,
        };
        let Some((Some(src), _, have)) = info(j) else { return false };
        if have >= n {
            return false;
        }
        let same: Vec<(usize, String)> = (j..self.columns.len())
            .filter_map(|i| {
                let (s, key, h) = info(i)?;
                (s == Some(src) && h == have).then(|| (i, key.clone()))
            })
            .collect();
        if same.len() < 2 {
            return false;
        }
        const CHUNK: usize = 4096;
        let chunks: Vec<Vec<Vec<Box<str>>>> = (have..n)
            .into_par_iter()
            .step_by(CHUNK)
            .map(|from| {
                let to = (from + CHUNK).min(n);
                let mut out: Vec<Vec<Box<str>>> = same.iter().map(|_| Vec::with_capacity(to - from)).collect();
                for r in from..to {
                    let cell = self.raw_cell(d, r, src);
                    let mut found = vec![""; same.len()];
                    kv_pairs(&cell, |k, v| {
                        // (the same key may be asked for twice)
                        for (f, (_, key)) in found.iter_mut().zip(&same) {
                            if key == k {
                                *f = v;
                            }
                        }
                    });
                    for (v, f) in out.iter_mut().zip(found) {
                        v.push(kv_unquoted(f).into());
                    }
                }
                out
            })
            .collect();
        for chunk in chunks {
            for (new, &(i, _)) in chunk.into_iter().zip(&same) {
                Arc::make_mut(self.columns[i].derived.get_or_insert_with(Default::default)).extend(new);
            }
        }
        true
    }

    /// The column a derived column `j` reads by `name`: an earlier derived
    /// column of that name, else the first non-derived one.
    fn ref_column(&self, j: usize, name: &str) -> Option<usize> {
        if let Some(i) = (0..j)
            .rev()
            .find(|&i| self.columns[i].name == name && matches!(self.columns[i].src, Src::Derived(_)))
        {
            return Some(i);
        }
        self.columns
            .iter()
            .position(|c| c.name == name && !matches!(c.src, Src::Derived(_) | Src::Count | Src::Aggregate(_)))
    }

    fn derive(&self, d: &Data, der: &Derive, refs: &[Option<usize>], r: usize) -> String {
        derive_with(der, refs.len(), &|k: usize| refs[k].map(|c| self.raw_cell(d, r, c)))
    }

    /// For each column, the columns a derived one reads (`ref_column`).
    pub fn derive_refs(&self) -> Vec<Vec<Option<usize>>> {
        (0..self.columns.len())
            .map(|j| match &self.columns[j].src {
                Src::Derived(der) => der.source_columns().iter().map(|n| self.ref_column(j, n)).collect(),
                _ => vec![],
            })
            .collect()
    }

    /// Every cell of a row worked out again from a split line (`split_line`
    /// for the recount): data cells, derived cells, metadata, then `:sub`
    /// and formatting.  Count and aggregate cells are empty.
    pub fn recount_cells(&self, d: &Data, refs: &[Vec<Option<usize>>], parts: &[Cow<str>], line: usize) -> Vec<String> {
        let mut raw: Vec<String> = Vec::with_capacity(self.columns.len());
        for (j, c) in self.columns.iter().enumerate() {
            let v = match &c.src {
                Src::Data(i) => parts.get(*i).map(|s| s.to_string()).unwrap_or_default(),
                Src::Derived(der) => {
                    let r = &refs[j];
                    derive_with(der, r.len(), &|k: usize| r[k].map(|c| Cow::Borrowed(raw[c].as_str())))
                }
                Src::Arrival => format_arrival(d.lines.arrival[line]),
                Src::Source => d.lines.sources.get(d.lines.source[line] as usize).cloned().unwrap_or_default(),
                Src::Count | Src::Aggregate(_) => String::new(),
            };
            raw.push(v);
        }
        for (j, c) in self.columns.iter().enumerate() {
            if c.has_post() {
                raw[j] = post_process(c, &raw[j]);
            }
        }
        raw
    }

    /// The group plan's source columns, and the accumulator each aggregate
    /// column reads.
    pub fn group_plan(&self) -> (Vec<(usize, bool)>, Vec<(usize, Option<usize>)>) {
        let g = self.new_groups();
        let mut t: Vec<(usize, Option<usize>)> = g.targets.into_iter().collect();
        t.sort();
        (g.plan, t)
    }

    /// Each group's key cells, by group index.
    pub fn group_keys(&self, d: &Data) -> Vec<Vec<String>> {
        let Some(g) = &self.view.groups else { return vec![] };
        g.list
            .iter()
            .map(|grp| g.key_cols.iter().map(|&c| self.row_cell(d, grp.last as usize, c).into_owned()).collect())
            .collect()
    }

    /// The accumulator aggregate column `c` reads in the live groups.
    pub fn group_target(&self, c: usize) -> Option<usize> {
        self.view.groups.as_ref().and_then(|g| g.targets.get(&c).copied().flatten())
    }
}

/// The cell a regex group makes.
fn group_text(c: &fancy_regex::Captures<str>, group: usize) -> String {
    c.get(group).map(|m| m.as_str().replace('\t', "  ")).unwrap_or_default()
}

fn derive_with<'a>(der: &Derive, n: usize, cell: &dyn Fn(usize) -> Option<Cow<'a, str>>) -> String {
        match der {
            Derive::Expr(e) => {
                let cells: Vec<Option<Cow<str>>> = (0..n).map(cell).collect();
                let get = |i: usize| cells.get(i).and_then(|c| c.as_deref());
                crate::expr::format_value(&e.eval(&get))
            }
            Derive::Json { path, .. } => match cell(0) {
                Some(s) => json_path(&s, path),
                None => String::new(),
            },
            Derive::Kv { key, .. } => cell(0).map(|s| kv_value(&s, key)).unwrap_or_default(),
            Derive::Regex { re, group, .. } => {
                let Some(s) = cell(0) else { return String::new() };
                match re.captures(s.as_ref()) {
                    Ok(Some(c)) => group_text(&c, *group),
                    _ => String::new(),
                }
            }
            Derive::Split { splitter, index, .. } => {
                let Some(s) = cell(0) else { return String::new() };
                splitter
                    .split(&s)
                    .and_then(|p| p.get(*index).map(|c| c.replace('\t', "  ")))
                    .unwrap_or_default()
            }
        }
}

impl Buffer {

    /// Where a new derived column goes: before `_arrival`, `_source` and
    /// the aggregates (`trailing_columns`).
    pub fn trailing_position(&self) -> usize {
        self.columns
            .iter()
            .position(|c| matches!(c.src, Src::Arrival | Src::Source | Src::Aggregate(_)))
            .unwrap_or(self.columns.len())
    }

    /// Add a derived column at the trailing position, shown at `render`.
    pub fn add_derived(&mut self, name: &str, der: Derive, render: usize) -> Result<usize, String> {
        if self.col_index(name).is_some() {
            return Err(format!("a column named '{name}' already exists"));
        }
        for c in self.columns.iter_mut() {
            if c.render >= render && c.render != FAR_RIGHT {
                c.render += 1;
            }
        }
        let at = self.trailing_position();
        self.columns.insert(at, Column::new(name, Src::Derived(der), render));
        Ok(at)
    }

    // ------------------------------------------------------------ filters

    /// True when filter `f` applies to groups rather than lines.
    pub fn on_groups(&self, f: &Filter) -> bool {
        f.columns().iter().any(|n| {
            self.col_index(n)
                .is_some_and(|i| matches!(self.columns[i].src, Src::Count | Src::Aggregate(_)))
        })
    }

    fn passes<'a, F: std::borrow::Borrow<Filter>>(
        &self,
        d: &Data,
        filters: &[(F, Vec<Option<usize>>)],
        cell: &dyn Fn(usize) -> Cow<'a, str>,
    ) -> bool {
        let _ = d;
        for (f, cols) in filters {
            let f = f.borrow();
            let matched = if let Some(e) = &f.expr {
                let cells: Vec<Option<Cow<str>>> = cols.iter().map(|c| c.map(cell)).collect();
                let get = |i: usize| cells.get(i).and_then(|c| c.as_deref());
                matches!(e.matches(&get), Some(Value::Bool(true)))
            } else if let Some(re) = &f.pattern {
                match &f.column {
                    None => cols.iter().flatten().any(|&c| re.is_match(cell(c).as_ref()).unwrap_or(false)),
                    Some(_) => match cols[0] {
                        Some(c) => re.is_match(cell(c).as_ref()).unwrap_or(false),
                        None => false,
                    },
                }
            } else {
                true
            };
            if matched == f.exclude {
                return false;
            }
        }
        true
    }

    /// The columns each filter reads, looked up once.
    pub fn resolve_filters(&self, on_groups: bool) -> Vec<(&Filter, Vec<Option<usize>>)> {
        self.filters
            .iter()
            .filter(|f| self.on_groups(f) == on_groups)
            .map(|f| {
                let cols = if f.expr.is_none() && f.column.is_none() {
                    // any column: all but count, aggregates and hidden metadata
                    (0..self.columns.len())
                        .filter(|&i| {
                            let c = &self.columns[i];
                            match c.src {
                                Src::Count | Src::Aggregate(_) => false,
                                Src::Arrival | Src::Source => !c.hidden,
                                _ => true,
                            }
                        })
                        .map(Some)
                        .collect()
                } else {
                    f.columns().iter().map(|n| self.col_index(n)).collect()
                };
                (f, cols)
            })
            .collect()
    }

    /// For `:where` filters: how many rows each left out because its
    /// expression could not be evaluated (the first filter to reject a row
    /// is the one that counts, as in the row accounting).
    pub fn not_evaluated_by_filter(&self, d: &Data) -> Vec<(usize, usize)> {
        let fs = self.resolve_filters(false);
        if !fs.iter().any(|(f, _)| f.expr.is_some()) {
            return vec![];
        }
        let n = d.tables[self.table].rows();
        let counts = (0..n)
            .into_par_iter()
            .fold(
                || vec![0usize; fs.len()],
                |mut acc, r| {
                    let cell = |c: usize| self.row_cell(d, r, c);
                    for (i, (f, cols)) in fs.iter().enumerate() {
                        if self.passes(d, &fs[i..=i], &cell) {
                            continue;
                        }
                        if let Some(e) = &f.expr {
                            let cells: Vec<Option<Cow<str>>> = cols.iter().map(|c| c.map(cell)).collect();
                            let get = |k: usize| cells.get(k).and_then(|c| c.as_deref());
                            if e.matches(&get).is_none() {
                                acc[i] += 1;
                            }
                        }
                        break;
                    }
                    acc
                },
            )
            .reduce(|| vec![0usize; fs.len()], |a, b| a.iter().zip(&b).map(|(x, y)| x + y).collect());
        let index: Vec<usize> =
            fs.iter().map(|(f, _)| self.filters.iter().position(|g| std::ptr::eq(g, *f)).unwrap_or(0)).collect();
        counts.into_iter().enumerate().filter(|(_, n)| *n > 0).map(|(i, n)| (index[i], n)).collect()
    }

    /// Rows that pass the row filters (before grouping and the window).
    pub fn kept_rows(&self, d: &Data) -> Vec<u32> {
        self.filter_rows(d, 0, d.tables[self.table].rows())
    }

    pub fn filter_rows(&self, d: &Data, from: usize, to: usize) -> Vec<u32> {
        let fs = self.resolve_filters(false);
        if fs.is_empty() {
            return (from as u32..to as u32).collect();
        }
        // a filter on one column of few values is asked of each value
        // once: a row is then kept or not by the value it has
        let (mut by_code, mut rest) = (vec![], vec![]);
        for (f, cols) in &fs {
            let dict = match (&f.expr, &f.pattern, &f.column, cols.first()) {
                (None, Some(re), Some(_), Some(&Some(c))) => self.dict_of(d, c, to - from).map(|dict| (dict, re)),
                _ => None,
            };
            match dict {
                Some((dict, re)) => {
                    let keep: Vec<bool> = dict.values.iter().map(|v| re.is_match(v).unwrap_or(false) != f.exclude).collect();
                    by_code.push((dict, keep));
                }
                None => rest.push((*f, cols.clone())),
            }
        }
        if !by_code.is_empty() {
            let by_value = |r: usize| by_code.iter().all(|(dict, keep)| keep[dict.codes[r] as usize]);
            if to - from < 8192 {
                return (from..to)
                    .filter(|&r| by_value(r) && (rest.is_empty() || self.passes(d, &rest, &|c| self.row_cell(d, r, c))))
                    .map(|r| r as u32)
                    .collect();
            }
            const CHUNK: usize = 65_536;
            let kept: Vec<Vec<u32>> = (0..(to - from).div_ceil(CHUNK))
                .into_par_iter()
                .map_init(
                    || own_filters(&rest),
                    |rest, k| {
                        (from + k * CHUNK..(from + (k + 1) * CHUNK).min(to))
                            .filter(|&r| by_value(r) && (rest.is_empty() || self.passes(d, rest, &|c| self.row_cell(d, r, c))))
                            .map(|r| r as u32)
                            .collect()
                    },
                )
                .collect();
            return kept.concat();
        }
        if to - from < 8192 {
            // a batch of a stream: here, with the filters as they are.  A
            // copy of a regex for each job starts with nothing worked out,
            // and that costs more than these rows do.
            return (from..to).filter(|&r| self.passes(d, &fs, &|c| self.row_cell(d, r, c))).map(|r| r as u32).collect();
        }
        (from..to)
            .into_par_iter()
            .map_init(
                || own_filters(&fs),
                |fs, r| self.passes(d, fs, &|c| self.row_cell(d, r, c)).then_some(r as u32),
            )
            .flatten_iter()
            .collect()
    }

    // -------------------------------------------------------- time window

    fn apply_window(&self, d: &Data, rows: Vec<u32>) -> Vec<u32> {
        let Some(w) = &self.window else { return rows };
        let t = &d.tables[self.table];
        let col = w.column.as_deref().and_then(|n| self.col_index(n));
        // a column that is not a datetime (or not typed yet) falls back to arrival time
        match col.filter(|&c| self.columns[c].effective_type() == Some(ColumnType::Datetime)) {
            Some(c) => {
                let hint = self.columns[c].hint.clone();
                let ts: Vec<Option<f64>> = rows
                    .par_iter()
                    .map(|&r| datetime_sort_value(&self.row_cell(d, r as usize, c), hint.as_ref()))
                    .collect();
                let valid = ts.iter().flatten().copied();
                let ceiling = if w.rolling { Some(now()) } else { valid.reduce(f64::max) };
                let Some(ceiling) = ceiling else { return rows };
                let cutoff = ceiling - w.seconds;
                rows.into_iter()
                    .zip(ts)
                    .filter(|(_, t)| t.is_none_or(|t| cutoff <= t && t <= ceiling))
                    .map(|(r, _)| r)
                    .collect()
            }
            None => {
                let ceiling = if w.rolling { None } else { w.ceiling };
                let cutoff = ceiling.unwrap_or_else(now) - w.seconds;
                rows.into_iter()
                    .filter(|&r| {
                        let a = d.lines.arrival[t.row_line[r as usize] as usize];
                        a >= cutoff && ceiling.is_none_or(|c| a <= c)
                    })
                    .collect()
            }
        }
    }

    /// `_apply_initial_time_window` (`-w`): the column is taken on trust,
    /// as types are not known before data loads; a bad duration is ignored.
    pub fn set_initial_window(&mut self, value: &str) {
        let v = py_strip(value);
        let (column, dur) = match v.rsplit_once(char::is_whitespace) {
            Some((c, d)) => (Some(py_strip(c).to_string()), d),
            None => (None, v),
        };
        let rolling = dur.ends_with('+');
        if let Some(seconds) = parse_duration(py_strip(dur.trim_end_matches('+'))) {
            self.window = Some(Window { seconds, column, rolling, ceiling: None });
        }
    }

    /// `apply_time_window_setting`.  Returns a message for the user.
    pub fn set_window(&mut self, value: &str) -> Result<Option<Window>, String> {
        let v = py_strip(value);
        if matches!(v.to_lowercase().as_str(), "" | "0" | "off" | "clear" | "none") {
            self.window = None;
            return Ok(None);
        }
        let (column, dur) = match v.rsplit_once(char::is_whitespace) {
            Some((c, d)) if parse_duration(d.trim_end_matches('+')).is_some() => {
                let c = py_strip(c);
                let Some(i) = self.col_index(c) else {
                    return Err(format!("no column named '{c}'"));
                };
                if self.columns[i].effective_type() != Some(ColumnType::Datetime) {
                    return Err(format!("'{c}' is not a datetime column"));
                }
                (Some(c.to_string()), d)
            }
            _ => (None, v),
        };
        let rolling = dur.ends_with('+');
        let Some(seconds) = parse_duration(dur.trim_end_matches('+')) else {
            return Err(format!("'{dur}' is not a duration"));
        };
        let w = Window { seconds, column, rolling, ceiling: (!rolling).then(now) };
        self.window = Some(w.clone());
        Ok(Some(w))
    }

    // -------------------------------------------------------------- groups

    /// `handle_mark_unique`: make `name` a group key, or stop it being one.
    pub fn toggle_unique(&mut self, name: &str) {
        if name == COUNT {
            return;
        }
        let Some(ci) = self.columns.iter().position(|c| c.name == name) else { return };
        if matches!(self.columns[ci].src, Src::Aggregate(_)) {
            return;
        }
        let adding = !self.unique.iter().any(|u| u == name);
        if adding {
            self.unique.push(name.to_string());
            self.columns[ci].labels.push(UNIQUE_LABEL.into());
        } else {
            self.unique.retain(|u| u != name);
            if self.sort.as_ref().is_some_and(|(s, _)| is_metadata(s)) {
                self.sort = None;
            }
            self.columns[ci].labels.retain(|l| l != UNIQUE_LABEL);
            if self.unique.is_empty() {
                self.remove_aggregates();
            }
        }
        if self.unique.is_empty() {
            self.columns.retain(|c| !matches!(c.src, Src::Count));
            for c in self.columns.iter_mut() {
                c.render = c.render.saturating_sub(1);
            }
        } else if !self.columns.iter().any(|c| matches!(c.src, Src::Count)) {
            for c in self.columns.iter_mut() {
                c.render += 1;
            }
            let mut count = Column::new(COUNT, Src::Count, 0);
            count.pinned = true;
            self.columns.insert(0, count);
        }
        let ci = self.columns.iter().position(|c| c.name == name).unwrap();
        let mut n_pinned = self.columns.iter().filter(|c| c.pinned).count();
        let old = self.columns[ci].render;
        if adding {
            for (i, c) in self.columns.iter_mut().enumerate() {
                if i == ci {
                    c.render = n_pinned;
                    c.pinned = true;
                } else if c.render <= old && !is_metadata(&c.name) && !c.pinned {
                    c.render += 1;
                }
            }
        } else {
            n_pinned = n_pinned.saturating_sub(1);
            for (i, c) in self.columns.iter_mut().enumerate() {
                if i == ci {
                    c.pinned = false;
                    c.render = n_pinned;
                } else if c.pinned && c.render >= old {
                    c.render -= 1;
                }
            }
        }
        if !self.unique.is_empty() {
            for c in self.columns.iter_mut() {
                if !self.unique.contains(&c.name)
                    && !is_metadata(&c.name)
                    && !matches!(c.src, Src::Aggregate(_))
                    && !c.hidden
                {
                    c.hidden = true;
                    self.pivot_hidden.push(c.name.clone());
                }
            }
        } else {
            for c in self.columns.iter_mut() {
                if self.pivot_hidden.contains(&c.name) {
                    c.hidden = false;
                }
            }
            self.pivot_hidden.clear();
        }
    }

    /// Every key column of a composite key is shown.
    pub fn show_keys(&mut self) {
        for c in self.columns.iter_mut() {
            if self.unique.contains(&c.name) {
                c.hidden = false;
            }
        }
        let keys = self.unique.clone();
        self.pivot_hidden.retain(|n| !keys.contains(n));
    }

    /// The columns grouping hid (`_pivot_hidden_columns`).
    pub fn pivot_hidden(&self) -> &[String] {
        &self.pivot_hidden
    }

    /// What is hidden now was chosen: new data does not show it.
    pub fn keep_hidden(&mut self) {
        self.pivot_hidden.clear();
    }

    /// New data shows the columns grouping hid (`_pivot_hidden_columns`).
    pub fn reveal_pivot_hidden(&mut self) {
        if self.pivot_hidden.is_empty() {
            return;
        }
        for c in self.columns.iter_mut() {
            if self.pivot_hidden.contains(&c.name) {
                c.hidden = false;
            }
        }
        self.pivot_hidden.clear();
    }

    /// `check_group_aggregate` + `add_group_aggregate`.
    pub fn add_aggregate(&mut self, agg: Aggregate) -> Result<(), String> {
        let name = agg.name();
        if self.unique.is_empty() {
            return Err(format!("{name} needs groups: group the view by a column first"));
        }
        let Some(src) = self.columns.iter().rposition(|c| c.name == agg.column) else {
            return Err(format!("{name}: no column '{}'", agg.column));
        };
        if matches!(self.columns[src].src, Src::Aggregate(_)) || is_metadata(&self.columns[src].name) {
            return Err(format!("{name}: '{}' is a column nless adds, not one of the data", agg.column));
        }
        if self.col_index(&name).is_some() {
            return Err(format!("{name} is already shown"));
        }
        let render = self
            .columns
            .iter()
            .filter(|c| c.pinned || matches!(c.src, Src::Aggregate(_)))
            .map(|c| c.render as isize)
            .max()
            .unwrap_or(-1)
            + 1;
        let render = render as usize;
        for c in self.columns.iter_mut() {
            if c.render >= render {
                c.render += 1;
            }
        }
        let mut col = Column::new(name, Src::Aggregate(agg), render);
        col.type_override = Some(ColumnType::Numeric);
        self.columns.push(col);
        Ok(())
    }

    pub fn remove_aggregates(&mut self) {
        let gone: Vec<(usize, String)> = self
            .columns
            .iter()
            .filter(|c| matches!(c.src, Src::Aggregate(_)))
            .map(|c| (c.render, c.name.clone()))
            .collect();
        if gone.is_empty() {
            return;
        }
        self.columns.retain(|c| !matches!(c.src, Src::Aggregate(_)));
        let mut renders: Vec<usize> = gone.iter().map(|g| g.0).collect();
        renders.sort_unstable_by(|a, b| b.cmp(a));
        for r in renders {
            for c in self.columns.iter_mut() {
                if c.render > r {
                    c.render -= 1;
                }
            }
        }
        if self.sort.as_ref().is_some_and(|(s, _)| gone.iter().any(|g| &g.1 == s)) {
            self.sort = None;
        }
    }

    /// `left_out` + `left_out_messages` without the empty cells: what the
    /// numeric aggregates could not use, per aggregated column.
    pub fn aggregate_left_out(&self) -> Vec<String> {
        let Some(g) = self.view.groups.as_ref() else { return vec![] };
        let mut names: Vec<(usize, Vec<String>)> = vec![];
        for (i, c) in self.columns.iter().enumerate() {
            let Src::Aggregate(a) = &c.src else { continue };
            if a.func == crate::aggregate::Func::Distinct {
                continue;
            }
            let Some(Some(p)) = g.targets.get(&i) else { continue };
            match names.iter_mut().find(|(q, _)| q == p) {
                Some((_, v)) => v.push(c.name.clone()),
                None => names.push((*p, vec![c.name.clone()])),
            }
        }
        names.sort_by_key(|(p, _)| *p);
        let mut out = vec![];
        for (p, cols) in names {
            let (mut n, mut groups, mut example, mut rounded) = (0u64, 0u64, None, 0u64);
            for gr in &g.list {
                let acc = &gr.acc[p];
                n += acc.other;
                groups += (acc.other > 0) as u64;
                rounded += acc.inexact as u64;
                if example.is_none() {
                    example = acc.example.clone();
                }
            }
            let entry = serde_json::json!({
                "aggregates": cols,
                "empty": 0,
                "not_numbers": n,
                "groups": groups,
                "example": example,
                "rounded": rounded,
            });
            out.extend(crate::stats::left_out_messages(&entry));
        }
        out
    }

    fn new_groups(&self) -> Groups {
        let key_cols: Vec<usize> = self.unique.iter().filter_map(|n| self.col_index(n)).collect();
        let mut plan: Vec<(usize, bool)> = vec![];
        let mut targets = HashMap::new();
        for (i, c) in self.columns.iter().enumerate() {
            let Src::Aggregate(a) = &c.src else { continue };
            let distinct = a.func == crate::aggregate::Func::Distinct;
            let p = self
                .columns
                .iter()
                .rposition(|s| s.name == a.column && !matches!(s.src, Src::Aggregate(_) | Src::Count))
                .map(|s| match plan.iter().position(|(c, _)| *c == s) {
                    Some(p) => {
                        plan[p].1 |= distinct;
                        p
                    }
                    None => {
                        plan.push((s, distinct));
                        plan.len() - 1
                    }
                });
            targets.insert(i, p);
        }
        // (fixed: the same rows hash alike from run to run)
        let hasher = RandomState::with_seeds(0x243F_6A88, 0x85A3_08D3, 0x1319_8A2E, 0x0370_7344);
        Groups { parts: vec![], hasher, list: vec![], changed: vec![], key_cols, plan, targets }
    }

    /// Add rows to the groups (`_dedup_rows`, `_place_row`): a group keeps
    /// the place of its first row and shows its last.  Returns the groups
    /// that are new.
    fn group_rows(&self, d: &Data, g: &mut Groups, rows: &[u32]) -> usize {
        let before = g.list.len();
        for gi in g.changed.drain(..) {
            g.list[gi as usize].fresh = false;
        }
        if g.parts.is_empty() {
            g.parts = vec![HashMap::default(); PARTS];
        }
        // 1. each chunk of rows finds its own keys, in parallel.  Keys are
        //    compared by the cells of a row that has them: no key is kept.
        const CHUNK: usize = 32_768;
        const STEP: u64 = 0x9E37_79B9_7F4A_7C15;
        /// A key as a chunk saw it: where first and last, and how often.
        struct Seen {
            hash: u64,
            first: u32,
            last: u32,
            count: u32,
        }
        let (key_cols, hasher) = (&g.key_cols, &g.hasher);
        #[cfg(test)]
        let weak = WEAK_HASH.with(|w| w.get());
        #[cfg(not(test))]
        let weak = false;
        // a key of one column of few values: the hash of each value is
        // worked out once, and two rows have one key when they have one value
        let coded = (key_cols.len() == 1).then(|| self.dict_of(d, key_cols[0], rows.len())).flatten().map(|dict| {
                use std::hash::{BuildHasher, Hasher};
                let hashes: Vec<u64> = dict
                    .values
                    .iter()
                    .map(|v| {
                        let mut h = hasher.build_hasher();
                        h.write(v.as_bytes());
                        h.write_u8(0xff);
                        match weak {
                            true => h.finish() & 3,
                            false => h.finish(),
                        }
                    })
                    .collect();
            (dict, hashes)
        });
        let hash_of = |r: u32| {
            use std::hash::{BuildHasher, Hasher};
            if let Some((dict, hashes)) = &coded {
                return hashes[dict.codes[r as usize] as usize];
            }
            let mut h = hasher.build_hasher();
            for &c in key_cols {
                h.write(self.row_cell(d, r as usize, c).as_bytes());
                // (not a byte of any text: the cells end where they end)
                h.write_u8(0xff);
            }
            match weak {
                true => h.finish() & 3,
                false => h.finish(),
            }
        };
        let same_cells = |a: u32, b: u32| a == b || key_cols.iter().all(|&c| self.row_cell(d, a as usize, c) == self.row_cell(d, b as usize, c));
        let same = |a: u32, b: u32| {
            if let Some((dict, _)) = &coded {
                return dict.codes[a as usize] == dict.codes[b as usize];
            }
            same_cells(a, b)
        };
        let want_ids = !g.plan.is_empty();
        struct Chunk {
            /// Its keys, in the order first seen.
            seen: Vec<Seen>,
            /// Places in `seen`: the keys of each part, in order.
            by_part: Vec<u32>,
            /// Where each part's are in `by_part`.
            off: [u32; PARTS + 1],
            /// The key of each row, as a place in `seen`.  (kept only for
            /// aggregates)
            ids: Vec<u32>,
        }
        impl Chunk {
            fn of_part(&self, p: usize) -> &[u32] {
                &self.by_part[self.off[p] as usize..self.off[p + 1] as usize]
            }
        }
        let chunks: Vec<Chunk> = rows
            .par_chunks(CHUNK)
            .enumerate()
            .map(|(ci, chunk)| {
                use std::collections::hash_map::Entry;
                let mut map: HashMap<u64, u32, AsIs> = HashMap::default();
                let mut seen: Vec<Seen> = vec![];
                let mut ids = Vec::with_capacity(if want_ids { chunk.len() } else { 0 });
                // (where nearly every row has a key of its own, the rows
                // go on as they are: the parts find the few that do not)
                let mut apart = false;
                for (j, &r) in chunk.iter().enumerate() {
                    let k = (ci * CHUNK + j) as u32;
                    let hash = hash_of(r);
                    if j == 1024 {
                        apart = seen.len() > 768;
                    }
                    if apart {
                        if want_ids {
                            ids.push(seen.len() as u32);
                        }
                        seen.push(Seen { hash, first: k, last: k, count: 1 });
                        continue;
                    }
                    let mut h = hash;
                    let id = loop {
                        match map.entry(h) {
                            Entry::Occupied(e) => {
                                if same(r, rows[seen[*e.get() as usize].first as usize]) {
                                    break *e.get();
                                }
                                // another key with this hash: look a step on
                                h = h.wrapping_add(STEP);
                            }
                            Entry::Vacant(e) => {
                                e.insert(seen.len() as u32);
                                seen.push(Seen { hash, first: k, last: k, count: 0 });
                                break seen.len() as u32 - 1;
                            }
                        }
                    };
                    let s = &mut seen[id as usize];
                    (s.last, s.count) = (k, s.count + 1);
                    if want_ids {
                        ids.push(id);
                    }
                }
                let mut off = [0u32; PARTS + 1];
                for s in &seen {
                    off[part_of(s.hash) + 1] += 1;
                }
                for p in 0..PARTS {
                    off[p + 1] += off[p];
                }
                let mut fill = off;
                let mut by_part = vec![0u32; seen.len()];
                for (i, s) in seen.iter().enumerate() {
                    let p = part_of(s.hash);
                    by_part[fill[p] as usize] = i as u32;
                    fill[p] += 1;
                }
                Chunk { seen, by_part, off, ids }
            })
            .collect();
        // 2. each part finds the group of each of its keys, or starts one:
        //    chunk by chunk, so in the order the rows came.  The key of a
        //    group is in the cells of its latest row, or of its first
        //    where it starts here.
        struct Started {
            /// Its first row, and the place of that row's key in its chunk.
            first: u32,
            at: u32,
            last: u32,
            count: u64,
        }
        #[derive(Default)]
        struct Placed {
            /// The group of each key of the part: NEW with a place in
            /// `started`, for one that starts here.
            ids: Vec<u32>,
            started: Vec<Started>,
            /// What each group started is under in the map.
            under: Vec<u64>,
            /// Where each chunk's are in `ids`, and in `started`.
            key_runs: Vec<u32>,
            runs: Vec<u32>,
        }
        // (a batch of a stream is placed on this thread: handing a few
        // thousand keys to the others costs more than placing them)
        let many = chunks.iter().map(|c| c.seen.len()).sum::<usize>() >= 16_384;
        let list = &g.list;
        let place = |(p, map): (usize, &mut HashMap<u64, u32, AsIs>)| {
            use std::collections::hash_map::Entry;
            let mut out = Placed::default();
            for chunk in &chunks {
                out.key_runs.push(out.ids.len() as u32);
                out.runs.push(out.started.len() as u32);
                for &i in chunk.of_part(p) {
                    let key = &chunk.seen[i as usize];
                    let mut h = key.hash;
                    let id = loop {
                        match map.entry(h) {
                            Entry::Occupied(e) => {
                                let id = *e.get();
                                let shown = match id & NEW {
                                    0 => list[id as usize].last,
                                    _ => rows[out.started[(id & !NEW) as usize].first as usize],
                                };
                                if same(rows[key.first as usize], shown) {
                                    break id;
                                }
                                h = h.wrapping_add(STEP);
                            }
                            Entry::Vacant(e) => {
                                let id = NEW | out.started.len() as u32;
                                e.insert(id);
                                out.started.push(Started { first: key.first, at: i, last: key.last, count: 0 });
                                out.under.push(h);
                                break id;
                            }
                        }
                    };
                    if id & NEW != 0 {
                        let s = &mut out.started[(id & !NEW) as usize];
                        (s.last, s.count) = (key.last, s.count + key.count as u64);
                    }
                    out.ids.push(id);
                }
            }
            out.key_runs.push(out.ids.len() as u32);
            out.runs.push(out.started.len() as u32);
            out
        };
        let placed: Vec<Placed> = if many { g.parts.par_iter_mut().enumerate().map(place).collect() } else { g.parts.iter_mut().enumerate().map(place).collect() };
        // 3. the groups started take their places, first seen first: those
        //    of a chunk follow those of the chunks before it, in the order
        //    of its keys
        let mut base = vec![before as u32; chunks.len() + 1];
        for ci in 0..chunks.len() {
            base[ci + 1] = base[ci] + placed.iter().map(|pl| pl.runs[ci + 1] - pl.runs[ci]).sum::<u32>();
        }
        let plan = &g.plan;
        let number = |(ci, chunk): (usize, &Chunk)| {
            const NONE: u32 = u32::MAX;
            // the group each key of the chunk starts, as a place in its
            // part's `started`
            let mut starts = vec![NONE; chunk.seen.len()];
            for pl in &placed {
                for at in pl.runs[ci]..pl.runs[ci + 1] {
                    starts[pl.started[at as usize].at as usize] = at;
                }
            }
            let mut numbers: Vec<Vec<u32>> = placed.iter().map(|pl| vec![0; (pl.runs[ci + 1] - pl.runs[ci]) as usize]).collect();
            let mut groups = Vec::with_capacity((base[ci + 1] - base[ci]) as usize);
            for (key, &at) in chunk.seen.iter().zip(&starts) {
                if at == NONE {
                    continue;
                }
                let p = part_of(key.hash);
                let s = &placed[p].started[at as usize];
                numbers[p][(at - placed[p].runs[ci]) as usize] = base[ci] + groups.len() as u32;
                groups.push(Group {
                    last: rows[s.last as usize],
                    count: s.count,
                    acc: plan.iter().map(|&(_, track)| Accumulator::new(track)).collect(),
                    fresh: true,
                });
            }
            (groups, numbers)
        };
        let numbered: Vec<(Vec<Group>, Vec<Vec<u32>>)> = if many { chunks.par_iter().enumerate().map(number).collect() } else { chunks.iter().enumerate().map(number).collect() };
        g.list.reserve((base[chunks.len()] as usize) - before);
        let mut numbers = Vec::with_capacity(chunks.len());
        for (mut groups, of_chunk) in numbered {
            g.list.append(&mut groups);
            numbers.push(of_chunk);
        }
        g.changed.extend(before as u32..g.list.len() as u32);
        // (and the maps say where)
        let renumber = |(p, (map, pl)): (usize, (&mut HashMap<u64, u32, AsIs>, &Placed))| {
            let mut number: Vec<u32> = Vec::with_capacity(pl.started.len());
            for of_chunk in &numbers {
                number.extend_from_slice(&of_chunk[p]);
            }
            for (h, &gi) in pl.under.iter().zip(&number) {
                *map.get_mut(h).unwrap() = gi;
            }
            number
        };
        let number: Vec<Vec<u32>> = if many { g.parts.par_iter_mut().zip(&placed).enumerate().map(renumber).collect() } else { g.parts.iter_mut().zip(&placed).enumerate().map(renumber).collect() };
        // 4. the groups that were there take their rows.  (a group is in
        //    one part, and its keys there in the order they came)
        if before > 0 {
            for (p, pl) in placed.iter().enumerate() {
                let mut ids = pl.ids.iter();
                for chunk in &chunks {
                    for (&i, &id) in chunk.of_part(p).iter().zip(&mut ids) {
                        if id & NEW != 0 {
                            continue;
                        }
                        let key = &chunk.seen[i as usize];
                        let grp = &mut g.list[id as usize];
                        grp.last = rows[key.last as usize];
                        grp.count += key.count as u64;
                        if !grp.fresh {
                            grp.fresh = true;
                            g.changed.push(id);
                        }
                    }
                }
            }
        }
        // 5. the group of each row, for the aggregates
        let gids: Vec<u32> = match want_ids {
            false => vec![],
            true => chunks
                .par_iter()
                .enumerate()
                .flat_map_iter(|(ci, chunk)| {
                    let mut of = vec![0u32; chunk.seen.len()];
                    for (p, pl) in placed.iter().enumerate() {
                        let ids = &pl.ids[pl.key_runs[ci] as usize..pl.key_runs[ci + 1] as usize];
                        for (&i, &id) in chunk.of_part(p).iter().zip(ids) {
                            of[i as usize] = if id & NEW == 0 { id } else { number[p][(id & !NEW) as usize] };
                        }
                    }
                    chunk.ids.iter().map(move |&i| of[i as usize])
                })
                .collect(),
        };
        // 6. aggregates: each group adds its own rows in order, groups in
        //    parallel
        if !g.plan.is_empty() {
            let mut start = vec![0u32; g.list.len() + 1];
            for &gi in &gids {
                start[gi as usize + 1] += 1;
            }
            for i in 1..start.len() {
                start[i] += start[i - 1];
            }
            let mut fill = start.clone();
            let mut by_group = vec![0u32; rows.len()];
            for (&r, &gi) in rows.iter().zip(&gids) {
                by_group[fill[gi as usize] as usize] = r;
                fill[gi as usize] += 1;
            }
            let plan = &g.plan;
            g.list.par_iter_mut().enumerate().for_each(|(gi, grp)| {
                for &r in &by_group[start[gi] as usize..start[gi + 1] as usize] {
                    for (p, &(c, _)) in plan.iter().enumerate() {
                        grp.acc[p].add(&self.row_cell(d, r as usize, c));
                    }
                }
            });
        }
        g.list.len() - before
    }

    // --------------------------------------------------------------- types

    /// `_infer_all_column_types`: decide the type of every column still
    /// unknown from the first 100 shown rows.  Types stick once decided.
    fn infer_types(&mut self, d: &Data) {
        if self.view.order.is_empty() {
            return;
        }
        const DATE_NAMES: [&str; 7] =
            ["timestamp", "time", "date", "datetime", "ts", "created_at", "updated_at"];
        let n = self.view.order.len().min(100);
        for c in 0..self.columns.len() {
            let col = &self.columns[c];
            if col.is_metadata() {
                continue;
            }
            let needs_type = col.effective_type().is_none();
            let needs_hint = col.hint.is_none() && col.effective_type() != Some(ColumnType::String);
            if !needs_type && !needs_hint {
                continue;
            }
            let sample: Vec<Cow<str>> = (0..n).map(|i| self.cell(d, i, c)).collect();
            let sample: Vec<&str> = sample.iter().map(|s| s.as_ref()).collect();
            let col = &self.columns[c];
            let mut ty = col.effective_type();
            if ty.is_none() {
                ty = Some(if DATE_NAMES.contains(&col.name.to_lowercase().as_str()) {
                    ColumnType::Datetime
                } else {
                    infer_column_type(&sample, 0.8)
                });
            }
            let hint = if ty == Some(ColumnType::Datetime) && col.hint.is_none() {
                detect_datetime_format(&sample, 0.7)
            } else {
                col.hint.clone()
            };
            let col = &mut self.columns[c];
            if col.type_override.is_none() {
                col.detected = ty;
            }
            col.hint = hint;
        }
        self.detect_splittable(d, n);
    }

    /// `_detect_splittable_columns`: label text columns most of whose
    /// cells split on `|`, `;` or `=`.
    fn detect_splittable(&mut self, d: &Data, n: usize) {
        let own = match &d.tables[self.table].splitter.delim {
            Delimiter::Str(s) => Some(s.clone()),
            _ => None,
        };
        let probes: Vec<&str> = ["|", ";", "="].into_iter().filter(|p| own.as_deref() != Some(*p)).collect();
        for c in 0..self.columns.len() {
            let col = &self.columns[c];
            if col.is_metadata()
                || col.is_computed()
                || col.labels.iter().any(|l| l == SPLIT_LABEL)
                || col.effective_type().is_some_and(|t| t != ColumnType::String)
            {
                continue;
            }
            let cells: Vec<Cow<str>> = (0..n).map(|i| self.cell(d, i, c)).collect();
            let ne: Vec<&str> = cells.iter().map(|s| s.as_ref()).filter(|s| !py_strip(s).is_empty()).collect();
            if ne.len() < 3 {
                continue;
            }
            if probes.iter().any(|p| {
                ne.iter().filter(|v| v.split(p).count() >= 2).count() as f64 / ne.len() as f64 >= 0.8
            }) {
                self.columns[c].labels.push(SPLIT_LABEL.into());
            }
        }
    }

    // ---------------------------------------------------------------- sort

    fn sort_column(&mut self, d: &Data) -> Option<(usize, bool)> {
        let (name, desc) = self.sort.clone()?;
        let c = self.col_index(&name)?;
        if self.columns[c].effective_type().is_none() && !self.view.order.is_empty() {
            let n = self.view.order.len().min(100);
            let sample: Vec<Cow<str>> = (0..n).map(|i| self.cell(d, i, c)).collect();
            let sample: Vec<&str> = sample.iter().map(|s| s.as_ref()).collect();
            let ty = infer_column_type(&sample, 0.8);
            let hint = (ty == ColumnType::Datetime).then(|| detect_datetime_format(&sample, 0.7)).flatten();
            self.columns[c].detected = Some(ty);
            self.columns[c].hint = hint;
        }
        Some((c, desc))
    }

    fn keys_for(&self, d: &Data, c: usize, order: &[u32]) -> Keys {
        let col = &self.columns[c];
        let ty = col.effective_type();
        let hint = col.hint.as_ref();
        let cell = |k: usize| match &self.view.groups {
            Some(g) => self.group_cell(d, g, order[k] as usize, c),
            None => self.row_cell(d, order[k] as usize, c),
        };
        match (ty, &col.src, &self.view.groups) {
            (Some(ColumnType::String), ..) => Keys::natural(order.len(), cell),
            // a count is its own key: what `sort_key` reads back from its digits
            (Some(ColumnType::Datetime), ..) | (_, _, None) => Keys::typed(order.len(), |k| sort_key(&cell(k), ty, hint)),
            (_, Src::Count, Some(g)) => Keys::typed(order.len(), |k| crate::types::SortKey::Int(g.list[order[k] as usize].count as i128)),
            _ => Keys::typed(order.len(), |k| sort_key(&cell(k), ty, hint)),
        }
    }

    /// Stable sort of the view; ties keep first-seen order both ways.
    fn sort_view(&mut self, d: &Data) {
        let Some((c, desc)) = self.sort_column(d) else {
            self.view.keys = None;
            return;
        };
        let keys = self.keys_for(d, c, &self.view.order);
        let idx = keys.order(desc);
        self.view.order = idx.iter().map(|&i| self.view.order[i as usize]).collect();
        self.view.keys = Some(keys.in_order(&idx));
    }

    // ------------------------------------------------------------- refresh

    /// Python's full rebuild, from every parsed row.
    pub fn rebuild(&mut self, d: &Data) {
        self.version += 1;
        self.generation += 1;
        self.extend_caches(d);
        let n = d.tables[self.table].rows();
        let rows = self.filter_rows(d, 0, n);
        let before = rows.len();
        let rows = self.apply_window(d, rows);
        self.skipped_by_window = before - rows.len();
        self.view = View::default();
        if self.grouped() {
            let mut g = self.new_groups();
            self.group_rows(d, &mut g, &rows);
            for gi in g.changed.drain(..) {
                g.list[gi as usize].fresh = false;
            }
            self.view.order = (0..g.list.len() as u32).collect();
            self.view.groups = Some(g);
            self.filter_groups(d);
        } else {
            self.view.order = rows;
        }
        self.view.fresh_from = n as u32;
        self.seen = n;
        let untyped = self.window_column_untyped();
        self.infer_types(d);
        if untyped && !self.window_column_untyped() {
            // a -w column is only known to be a datetime once types are in
            return self.rebuild(d);
        }
        self.sort_view(d);
    }

    fn window_column_untyped(&self) -> bool {
        let Some(c) = self.window.as_ref().and_then(|w| w.column.as_deref()).and_then(|n| self.col_index(n)) else {
            return false;
        };
        self.columns[c].effective_type().is_none()
    }

    fn filter_groups(&mut self, d: &Data) {
        let fs = self.resolve_filters(true);
        if fs.is_empty() {
            return;
        }
        let g = self.view.groups.as_ref().unwrap();
        let order: Vec<u32> = self
            .view
            .order
            .par_iter()
            .copied()
            .filter(|&gi| self.passes(d, &fs, &|c| self.group_cell(d, g, gi as usize, c)))
            .collect();
        self.view.order = order;
    }

    /// Take in rows parsed since the last call.  Same result as `rebuild`.
    pub fn update(&mut self, d: &Data) {
        let n = d.tables[self.table].rows();
        if n == self.seen {
            return;
        }
        self.version += 1;
        if self.window.is_some() || n < self.seen {
            // a window moves with the clock or the newest row
            return self.rebuild(d);
        }
        self.extend_caches(d);
        let from = self.seen;
        let rows = self.filter_rows(d, from, n);
        self.seen = n;
        if !rows.is_empty() && !self.pivot_hidden.is_empty() {
            self.reveal_pivot_hidden();
        }
        let was_empty = self.view.order.is_empty();
        if self.grouped() {
            let mut g = self.view.groups.take().unwrap_or_else(|| self.new_groups());
            let had = g.list.len() as u32;
            self.group_rows(d, &mut g, &rows);
            let groups = g.list.len() as u32;
            self.view.groups = Some(g);
            if !was_empty && self.place_changed(d, had) {
                return;
            }
            self.view.order = (0..groups).collect();
            self.filter_groups(d);
            if was_empty {
                self.infer_types(d);
            }
            // groups change in place: sort them again
            self.sort_view(d);
            return;
        }
        self.view.fresh_from = from as u32;
        if was_empty {
            self.view.order = rows;
            self.infer_types(d);
            self.sort_view(d);
            return;
        }
        let Some(keys) = self.view.keys.take() else {
            self.view.order.extend(rows);
            return;
        };
        let (c, desc) = self.sort_column(d).unwrap();
        let new_keys = self.keys_for(d, c, &rows);
        // merge: on a tie the older row stays first
        match keys.merge(std::mem::take(&mut self.view.order), new_keys, &rows, desc) {
            Ok((order, keys)) => {
                self.view.order = order;
                self.view.keys = Some(keys);
            }
            Err(order) => {
                self.view.order = order;
                self.view.order.extend(rows);
                self.sort_view(d);
            }
        }
    }

    /// After an update of a grouped view that had `had` groups: put the
    /// groups it changed where they now go, and leave the rest where they
    /// are.  The same view as filtering and sorting every group again;
    /// false where that is what has to be done.
    fn place_changed(&mut self, d: &Data, had: u32) -> bool {
        let filtered = !self.resolve_filters(true).is_empty();
        let Some(keys) = self.view.keys.take() else {
            if filtered || self.sort_column(d).is_some() {
                return false;
            }
            // as they were first seen: the new ones are the last
            let groups = self.view.groups.as_ref().unwrap().list.len() as u32;
            self.view.order.extend(had..groups);
            return true;
        };
        let Some((c, desc)) = self.sort_column(d) else { return false };
        let g = self.view.groups.as_ref().unwrap();
        // the changed groups come out of the view, and those the filters
        // keep go back in by their new keys
        let mut changed = g.changed.clone();
        changed.sort_unstable();
        // (groups that are all new are not in the view: none comes out)
        let old = changed.first().is_some_and(|&gi| gi < had);
        let mut gone = vec![0u64; if old { g.list.len() / 64 + 1 } else { 0 }];
        if old {
            for &gi in &changed {
                gone[gi as usize / 64] |= 1 << (gi % 64);
            }
        }
        if filtered {
            let fs = self.resolve_filters(true);
            changed.retain(|&gi| self.passes(d, &fs, &|c| self.group_cell(d, g, gi as usize, c)));
        }
        let new = self.keys_for(d, c, &changed);
        if !keys.merge_by_row(&new) {
            return false;
        }
        let mut keys = keys;
        let mut order = std::mem::take(&mut self.view.order);
        if old {
            keys.drop_rows(&mut order, |gi| gone[gi as usize / 64] & 1 << (gi % 64) != 0);
        }
        match keys.merge(order, new, &changed, desc) {
            Ok((order, keys)) => {
                self.view.order = order;
                self.view.keys = Some(keys);
                true
            }
            Err(_) => false,
        }
    }

    /// Shown rows `from..to` as a buffer over a copy of just their lines,
    /// for a preview.  It stays as it is: `rebuild` would apply the query
    /// to these rows alone.
    pub fn excerpt(&self, d: &Data, from: usize, to: usize) -> Option<(Buffer, Data)> {
        let t = &d.tables[self.table];
        let mut lines = Lines::default();
        lines.sources = d.lines.sources.clone();
        for i in from..to {
            let l = t.row_line[self.row_of(i) as usize] as usize;
            lines.push(d.lines.get(l), d.lines.arrival[l], d.lines.source[l]);
        }
        let n = to - from;
        let plan = (0..n as u32).collect();
        let mut copy = Data { tables: vec![Table::with_plan(t.splitter.clone(), t.width, plan, n)], lines, ..Default::default() };
        copy.catch_up();
        if copy.tables[0].rows() != n {
            return None;
        }
        let mut b = Buffer {
            table: 0,
            columns: self.columns.iter().map(Column::without_cells).collect(),
            filters: self.filters.clone(),
            unique: self.unique.clone(),
            sort: self.sort.clone(),
            window: self.window.clone(),
            pivot_hidden: self.pivot_hidden.clone(),
            view: View { order: (0..n as u32).collect(), groups: None, keys: None, fresh_from: n as u32 },
            seen: n,
            ..Default::default()
        };
        if let Some(g) = &self.view.groups {
            let mut few = b.new_groups();
            few.list = (from..to)
                .enumerate()
                .map(|(k, i)| Group { last: k as u32, ..g.list[self.view.order[i] as usize].clone() })
                .collect();
            b.view.groups = Some(few);
        }
        b.columns_added(&copy);
        Some((b, copy))
    }

    /// Work out the cells and types of columns added to an `excerpt`.
    pub fn columns_added(&mut self, d: &Data) {
        self.version += 1;
        self.extend_caches(d);
        // aggregates are found by their place among the columns
        let g = self.new_groups();
        if let Some(old) = &mut self.view.groups {
            (old.key_cols, old.plan, old.targets) = (g.key_cols, g.plan, g.targets);
        }
        self.infer_types(d);
    }

    /// A copy for a derived tab: same columns and query, its own view.
    pub fn derive_tab(&self) -> Buffer {
        self.clone()
    }
}

/// `:sub` then timestamp formatting, as split_line post-processes.
fn post_process(col: &Column, cell: &str) -> String {
    let mut s = cell.to_string();
    if let Some((re, repl)) = &col.substitution {
        if let Ok(Some(c)) = re.captures(s.as_str()) {
            let m = c.get(0).unwrap();
            let mut out = String::with_capacity(s.len());
            out.push_str(&s[..m.start()]);
            out.push_str(&expand_py_repl(&c, repl));
            out.push_str(&s[m.end()..]);
            s = out;
        }
    }
    if let Some(fmt) = &col.display_fmt {
        s = crate::timefmt::format_datetime_value(&s, col.hint.as_ref(), fmt);
    }
    s
}

/// Python `re.sub` replacement text: `\1`, `\g<1>`, `\g<name>`, `\n`, `\\`.
pub fn expand_py_repl(c: &Captures<'_, str>, repl: &str) -> String {
    let mut out = String::new();
    let b = repl.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] != b'\\' || i + 1 == b.len() {
            let ch = repl[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        let n = b[i + 1];
        match n {
            b'0'..=b'9' => {
                let mut j = i + 1;
                while j < b.len() && j < i + 3 && b[j].is_ascii_digit() {
                    j += 1;
                }
                let g: usize = repl[i + 1..j].parse().unwrap_or(0);
                out.push_str(c.get(g).map_or("", |m| m.as_str()));
                i = j;
            }
            b'g' if b.get(i + 2) == Some(&b'<') => {
                let end = repl[i + 3..].find('>').map(|e| i + 3 + e).unwrap_or(b.len());
                let name = &repl[i + 3..end.min(b.len())];
                let m = match name.parse::<usize>() {
                    Ok(g) => c.get(g),
                    Err(_) => c.name(name),
                };
                out.push_str(m.map_or("", |m| m.as_str()));
                i = end + 1;
            }
            b'n' => {
                out.push('\n');
                i += 2;
            }
            b't' => {
                out.push('\t');
                i += 2;
            }
            b'\\' => {
                out.push('\\');
                i += 2;
            }
            _ => {
                out.push('\\');
                i += 1;
            }
        }
    }
    out
}

/// A value inside JSON text: dict keys, list indexes (negative from the
/// end), `""` when the path leads nowhere.
fn json_path(text: &str, path: &[String]) -> String {
    use serde_json::Value as J;
    let Ok(mut v) = serde_json::from_str::<J>(text) else { return String::new() };
    for k in path {
        v = match v {
            J::Object(mut o) => o.swap_remove(k).unwrap_or(J::String(String::new())),
            J::Array(mut a) => {
                let Ok(i) = k.trim().parse::<i64>() else { return String::new() };
                let i = if i < 0 { a.len() as i64 + i } else { i };
                if i < 0 || i as usize >= a.len() {
                    return String::new();
                }
                a.swap_remove(i as usize)
            }
            _ => return String::new(),
        };
    }
    py_json_cell(&v)
}

static KV_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(\w[\w.-]*)=("[^"]*"|'[^']*'|[^,|;\s]+)"#).unwrap());

/// Each `key=value` of `text` in turn, as `KV_RE` finds them.
///
/// Text that is all ASCII, as nearly every line is, is read by hand: a
/// key is the run of word characters, `.` and `-` in front of a `=` from
/// its first word character on, and a value runs to the next of `,|;`
/// or white space, and may hold a `=`.  (In `KV_RE` the bare value is
/// tried before the quoted ones, and takes whatever they would.)
pub fn kv_pairs<'a>(text: &'a str, mut each: impl FnMut(&'a str, &'a str)) {
    if !text.is_ascii() {
        for c in KV_RE.captures_iter(text) {
            each(c.get(1).unwrap().as_str(), c.get(2).unwrap().as_str());
        }
        return;
    }
    let b = text.as_bytes();
    let word = |c: u8| c.is_ascii_alphanumeric() || c == b'_';
    let ends = |c: u8| matches!(c, b',' | b'|' | b';' | b' ' | b'\t'..=b'\r');
    // where the last pair ended: a key does not reach back past it
    let mut pos = 0;
    while let Some(off) = memchr::memchr(b'=', &b[pos..]) {
        let eq = pos + off;
        let mut start = eq;
        while start > pos && (word(b[start - 1]) || matches!(b[start - 1], b'.' | b'-')) {
            start -= 1;
        }
        while start < eq && !word(b[start]) {
            start += 1;
        }
        let mut end = eq + 1;
        // a quoted value runs to its closing quote, spaces and all
        let closing = match b.get(end) {
            Some(&q @ (b'"' | b'\'')) => memchr::memchr(q, &b[end + 1..]).map(|i| end + 1 + i + 1),
            _ => None,
        };
        if let Some(c) = closing {
            end = c;
        } else {
            while end < b.len() && !ends(b[end]) {
                end += 1;
            }
        }
        if start == eq || end == eq + 1 {
            pos = eq + 1;
            continue;
        }
        each(&text[start..eq], &text[eq + 1..end]);
        pos = end;
    }
}

/// A value without the quotes around it.
pub fn kv_unquoted(v: &str) -> &str {
    let b = v.as_bytes();
    if b.len() >= 2 && (b[0] == b'"' || b[0] == b'\'') && b[b.len() - 1] == b[0] { &v[1..v.len() - 1] } else { v }
}

/// The keys of the pairs in `lines`, in the order they are first met.
pub fn kv_keys<'a>(lines: impl IntoIterator<Item = &'a str>) -> Vec<String> {
    let mut keys: Vec<String> = vec![];
    let mut seen: std::collections::HashSet<String> = Default::default();
    for l in lines {
        kv_pairs(l, |k, _| {
            if !seen.contains(k) {
                seen.insert(k.to_string());
                keys.push(k.to_string());
            }
        });
    }
    keys
}

/// The value of `key` in `text`: of the last, where there are several.
fn kv_value(text: &str, key: &str) -> String {
    let mut found = "";
    kv_pairs(text, |k, v| {
        if k == key {
            found = v;
        }
    });
    kv_unquoted(found).to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregate::parse_aggregate;

    fn setup(text: &str) -> (Data, Buffer) {
        let mut d = Data::default();
        let lines: Vec<&str> = text.lines().collect();
        d.lines.extend(lines.iter().copied(), 1000.0, 0);
        let names: Vec<String> = lines[0].split(',').map(String::from).collect();
        d.tables.push(Table::new(Splitter::new(Delimiter::Str(",".into())), names.len(), 1));
        d.catch_up();
        let mut b = Buffer::new(0, make_columns(&names));
        b.add_metadata_columns(false);
        (d, b)
    }

    fn shown(d: &Data, b: &Buffer) -> Vec<Vec<String>> {
        let vis = b.visible();
        (0..b.len()).map(|i| vis.iter().map(|&c| b.cell(d, i, c).into_owned()).collect()).collect()
    }

    const K8S: &str = "namespace,type,reason\nauth,Normal,Pulled\nargocd,Normal,Created\npayments,Warning,Failed\npayments,Normal,Started\npayments,Normal,Pulled\nauth,Warning,BackOff";

    #[test]
    fn group_filter_sort() {
        let (d, mut b) = setup(K8S);
        b.toggle_unique("namespace");
        b.filters.push(Filter::regex(Some("type".into()), "Normal", false).unwrap());
        b.sort = Some(("namespace".into(), false));
        b.rebuild(&d);
        assert_eq!(shown(&d, &b), [["1", "argocd"], ["1", "auth"], ["2", "payments"]]);
        assert_eq!(b.columns[1].header(), "namespace U");
    }

    #[test]
    fn streaming_equals_rebuild() {
        let text = "k,v\n".to_string()
            + &(0..500).map(|i| format!("{},{}", ["a", "b", "c", "dd"][i * 7 % 4], i * 13 % 37)).collect::<Vec<_>>().join("\n");
        for (unique, sort) in [(false, Some(("v", false))), (false, Some(("v", true))), (true, Some(("count", true))), (true, None)] {
            let (mut d, mut b) = setup("k,v");
            if unique {
                b.toggle_unique("k");
                b.add_aggregate(parse_aggregate("sum(v)").unwrap()).unwrap();
            }
            b.sort = sort.map(|(c, r)| (c.to_string(), r));
            let all: Vec<&str> = text.lines().skip(1).collect();
            for chunk in all.chunks(37) {
                d.lines.extend(chunk.iter().copied(), 1.0, 0);
                d.catch_up();
                b.update(&d);
            }
            let streamed = shown(&d, &b);
            b.rebuild(&d);
            assert_eq!(streamed, shown(&d, &b), "unique={unique} sort={sort:?}");
        }
    }

    /// The groups of `rows` (k, j, v) worked out the plain way: count, k,
    /// j, sum(v) and the last row's v, and which row that is, in the order
    /// first seen.
    fn groups_of(rows: &[(String, String, u64)]) -> (Vec<Vec<String>>, Vec<u32>) {
        let mut place: HashMap<(&str, &str), usize> = HashMap::new();
        let mut groups: Vec<(u64, &str, &str, u64, u32)> = vec![];
        for (i, (k, j, v)) in rows.iter().enumerate() {
            let at = *place.entry((k.as_str(), j.as_str())).or_insert_with(|| {
                groups.push((0, k.as_str(), j.as_str(), 0, 0));
                groups.len() - 1
            });
            let g = &mut groups[at];
            (g.0, g.3, g.4) = (g.0 + 1, g.3 + v, i as u32);
        }
        (
            groups
                .iter()
                .map(|g| vec![g.0.to_string(), g.1.to_string(), g.2.to_string(), g.3.to_string(), rows[g.4 as usize].2.to_string()])
                .collect(),
            groups.iter().map(|g| g.4).collect(),
        )
    }

    /// A grouped view the rows came to in batches of these sizes, over and
    /// over; and how many came last.
    fn grouped(rows: &[(String, String, u64)], batches: &[usize]) -> (Data, Buffer, usize) {
        let (mut d, mut b) = setup("k,j,v");
        b.toggle_unique("k");
        b.toggle_unique("j");
        b.add_aggregate(parse_aggregate("sum(v)").unwrap()).unwrap();
        let lines: Vec<String> = rows.iter().map(|(k, j, v)| format!("{k},{j},{v}")).collect();
        let mut from = 0;
        for &n in batches.iter().cycle() {
            let to = (from + n).min(lines.len());
            d.lines.extend(lines[from..to].iter().map(|l| l.as_str()), 1.0, 0);
            d.catch_up();
            b.update(&d);
            if to == lines.len() {
                return (d, b, to - from);
            }
            from = to;
        }
        unreachable!()
    }

    fn lasts(b: &Buffer) -> Vec<u32> {
        b.view.groups.as_ref().unwrap().list.iter().map(|g| g.last).collect()
    }

    #[test]
    fn groups_are_the_same_however_the_rows_come() {
        // some keys in every chunk of rows, some in one, and two that
        // differ only in where the first cell ends
        let mut rows: Vec<(String, String, u64)> = (0..150_000u64)
            .map(|i| (format!("n{}", i * 2_654_435_761 % 1_000_003 % 60_000), ["", "x", "y"][(i % 3) as usize].to_string(), i % 97))
            .collect();
        rows[70_000] = ("ab".into(), "".into(), 5);
        rows[70_001] = ("a".into(), "b".into(), 7);
        rows[140_000] = ("ab".into(), "".into(), 11);
        let (want, last) = groups_of(&rows);
        assert!(want.len() > 60_000 && want.len() < 150_000);
        // all at once, in two large parts, and as a stream
        for batches in [&[150_000][..], &[100_000, 50_000], &[5_000, 1, 300]] {
            let (d, mut b, came_last) = grouped(&rows, batches);
            assert_eq!(shown(&d, &b), want, "{batches:?}");
            assert_eq!(lasts(&b), last, "{batches:?}");
            assert_eq!(b.group_keys(&d), want.iter().map(|g| g[1..3].to_vec()).collect::<Vec<_>>());
            // marked: the groups the last rows are in, and no others
            let fresh: Vec<bool> = b.view.groups.as_ref().unwrap().list.iter().map(|g| g.fresh).collect();
            assert_eq!(fresh, last.iter().map(|&l| l as usize >= rows.len() - came_last).collect::<Vec<_>>(), "{batches:?}");
            b.rebuild(&d);
            assert_eq!(shown(&d, &b), want);
            assert_eq!(lasts(&b), last);
        }
    }

    #[test]
    fn groups_a_stream_changes_are_placed_as_a_sort_places_them() {
        // many groups with one count, so that ties are decided; counts,
        // sums and last values that go up and down as rows come
        let mixed: Vec<String> = (0..4_000u64)
            .map(|i| format!("{}{},{}", ["a", "B", "c"][(i % 3) as usize], i * 7_919 % 61, (i * 31 % 23) as i64 - 9))
            .collect();
        // and a group to each row: a batch then changes none that is in the view
        let all_new: Vec<String> = (0..4_000u64).map(|i| format!("n{},{}", i * 7_919 % 4_001, (i * 31 % 23) as i64 - 9)).collect();
        let sum = |b: &Buffer| b.columns.iter().find(|c| matches!(c.src, Src::Aggregate(_))).unwrap().name.clone();
        for (lines, filters) in [(&mixed, &[None, Some("count > 20"), Some("count < 40")][..]), (&all_new, &[None, Some("count < 40")])] {
            for sort in [Some("count"), Some("k"), Some("v"), Some("sum"), None] {
                for desc in [false, true] {
                    for &filter in filters {
                        let (mut d, mut b) = setup("k,v");
                        b.toggle_unique("k");
                        b.add_aggregate(parse_aggregate("sum(v)").unwrap()).unwrap();
                        b.sort = sort.map(|c| (if c == "sum" { sum(&b) } else { c.to_string() }, desc));
                        if let Some(f) = filter {
                            b.filters.push(Filter::expr(crate::expr::compile_condition(f, None).unwrap()));
                        }
                        for (at, batch) in lines.chunks(113).enumerate() {
                            d.lines.extend(batch.iter().map(|l| l.as_str()), 1.0, 0);
                            d.catch_up();
                            b.update(&d);
                            let mut again = b.clone();
                            again.rebuild(&d);
                            assert_eq!(b.view.order, again.view.order, "sort {sort:?} desc {desc} filter {filter:?} batch {at}");
                            assert_eq!(shown(&d, &b), shown(&d, &again), "sort {sort:?} desc {desc} filter {filter:?} batch {at}");
                        }
                        assert!(b.len() > 10, "sort {sort:?} filter {filter:?}: {} groups", b.len());
                    }
                }
            }
        }
    }

    #[test]
    fn keys_with_one_hash_are_told_apart() {
        let rows: Vec<(String, String, u64)> =
            (0..3_000u64).map(|i| (format!("n{}", i * 7_919 % 331), ["", "x"][(i % 2) as usize].to_string(), i % 13)).collect();
        let (want, last) = groups_of(&rows);
        WEAK_HASH.with(|w| w.set(true));
        for batches in [&[3_000][..], &[100, 7]] {
            let (d, mut b, _) = grouped(&rows, batches);
            assert_eq!(shown(&d, &b), want, "{batches:?}");
            assert_eq!(lasts(&b), last, "{batches:?}");
            b.rebuild(&d);
            assert_eq!(shown(&d, &b), want);
        }
        WEAK_HASH.with(|w| w.set(false));
    }

    #[test]
    fn aggregates_and_count_filter() {
        let (d, mut b) = setup("host,ms\na,1.5\nb,2\na,2.5\nc,x\na,");
        b.toggle_unique("host");
        b.add_aggregate(parse_aggregate("sum(ms)").unwrap()).unwrap();
        b.add_aggregate(parse_aggregate("avg(ms)").unwrap()).unwrap();
        b.add_aggregate(parse_aggregate("distinct(ms)").unwrap()).unwrap();
        b.rebuild(&d);
        assert_eq!(
            shown(&d, &b),
            [["3", "a", "4.0", "2", "3"], ["1", "b", "2", "2", "1"], ["1", "c", "", "", "1"]]
        );
        b.filters.push(Filter::expr(crate::expr::compile_condition("count > 1", None).unwrap()));
        b.rebuild(&d);
        assert_eq!(shown(&d, &b).len(), 1);
    }

    #[test]
    fn sort_is_stable_both_ways() {
        let (d, mut b) = setup("n,id\n2,a\n1,b\n2,c\n1,d");
        b.sort = Some(("n".into(), true));
        b.rebuild(&d);
        assert_eq!(shown(&d, &b), [["2", "a"], ["2", "c"], ["1", "b"], ["1", "d"]]);
        assert_eq!(b.columns[0].header(), "n #");
    }

    #[test]
    fn values_by_count_then_by_where_first_shown() {
        let (d, mut b) = setup("n,id\n2,c\n1,b\n3,\n2,a\n1,b\n9,d\n4,a");
        b.rebuild(&d);
        assert_eq!(b.values_by_count(&d, 1), ["b", "a", "c", "d"]);
        // as often, so in the order of the view: sorted, `d` is shown first
        b.sort = Some(("n".into(), true));
        b.rebuild(&d);
        assert_eq!(b.values_by_count(&d, 1), ["a", "b", "d", "c"]);
        // and only what a filter keeps
        b.filters.push(Filter::regex(Some("id".into()), "[a-c]", false).unwrap());
        b.rebuild(&d);
        assert_eq!(b.values_by_count(&d, 1), ["a", "b", "c"]);
        assert_eq!(b.values_by_count(&d, 0), ["2", "1", "4"]);
    }

    #[test]
    fn derived_columns() {
        let (mut d, mut b) = setup("a,b\nx,1-2\ny,3-4");
        let sp = Arc::new(Splitter::new(Delimiter::Str("-".into())));
        b.add_derived("b-1", Derive::Split { column: "b".into(), splitter: sp.clone(), index: 0 }, 2).unwrap();
        let e = crate::expr::compile_expr("`b-1` * 10", None).unwrap();
        b.add_derived("tens", Derive::Expr(Arc::new(e)), 3).unwrap();
        b.rebuild(&d);
        assert_eq!(shown(&d, &b), [["x", "1-2", "1", "10"], ["y", "3-4", "3", "30"]]);
        d.lines.push("z,5-6", 1.0, 0);
        d.catch_up();
        b.update(&d);
        assert_eq!(shown(&d, &b)[2], ["z", "5-6", "5", "50"]);
    }

    /// The keys of one column are worked out together, and come out as
    /// each would alone.
    #[test]
    fn keys_of_a_column_are_read_together() {
        let (mut d, mut b) = setup("id,pairs\n1,a=1 b=\"x\" a=3\n2,b=2 c='z'\n3,plain");
        let kv = |key: &str| Derive::Kv { column: "pairs".into(), key: key.into() };
        for (i, (name, key)) in [("a", "a"), ("b", "b"), ("c", "c"), ("again", "a")].into_iter().enumerate() {
            b.add_derived(name, kv(key), 2 + i).unwrap();
        }
        b.rebuild(&d);
        let rows = shown(&d, &b);
        assert_eq!(rows[0][2..], ["3", "x", "", "3"]);
        assert_eq!(rows[1][2..], ["", "2", "z", ""]);
        assert_eq!(rows[2][2..], ["", "", "", ""]);
        d.lines.push("4,c=9 a=8", 1.0, 0);
        d.catch_up();
        b.update(&d);
        assert_eq!(shown(&d, &b)[3][2..], ["8", "", "9", "8"]);
    }

    /// The pairs read by hand are the pairs the pattern finds.
    #[test]
    fn kv_pairs_are_those_of_the_pattern() {
        const ALPHABET: &[u8] = b"ab1_.-= ,|;\"'\t:=x";
        let mut x = 0x2545F4914F6CDD1Du64;
        for _ in 0..200_000 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let len = (x % 24) as usize;
            let mut y = x;
            let text: String = (0..len)
                .map(|_| {
                    y = y.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    ALPHABET[(y >> 33) as usize % ALPHABET.len()] as char
                })
                .collect();
            let want: Vec<(&str, &str)> =
                KV_RE.captures_iter(&text).map(|c| (c.get(1).unwrap().as_str(), c.get(2).unwrap().as_str())).collect();
            let mut got = vec![];
            kv_pairs(&text, |k, v| got.push((k, v)));
            assert_eq!(got, want, "{text:?}");
        }
    }

    #[test]
    fn helpers() {
        assert_eq!(json_path(r#"{"a": {"b": [1, {"c": null}]}}"#, &["a".into(), "b".into(), "-1".into(), "c".into()]), "None");
        assert_eq!(json_path(r#"{"a": 1}"#, &["z".into()]), "");
        assert_eq!(kv_value(r#"a=1 b="x y" a=3"#, "a"), "3");
        // Python took `"x`: its unquoted branch came first, so no quote ever held a space
        assert_eq!(kv_value(r#"a=1 b="x y""#, "b"), "x y");
        assert_eq!(kv_value(r#"a=1 b='xy'"#, "b"), "xy");
        assert_eq!(kv_value("a=b=c b=2", "b"), "2", "a value may hold a =");
        assert_eq!(kv_value("-x.y-=1,=2 z= w=3", "x.y-"), "1");
        assert_eq!(kv_value("-x.y-=1,=2 z= w=3", "z"), "");
        assert_eq!(kv_value("é=1 naïve=2", "naïve"), "2");
        assert_eq!(parse_duration("90"), Some(5400.0));
        assert_eq!(parse_duration("1h30m garbage"), Some(5400.0));
        // Python: float("inf") * 60
        assert_eq!(parse_duration("inf"), Some(f64::INFINITY));
        let re = FRegex::new(r"(?P<w>\w+)-(\d)").unwrap();
        let c = re.captures("ab-1").unwrap().unwrap();
        assert_eq!(expand_py_repl(&c, r"\2:\g<w>\\"), r"1:ab\");
    }
}

#[cfg(test)]
mod bench {
    use super::*;
    use std::time::Instant;

    /// cargo test --release bench_1m -- --ignored --nocapture
    #[test]
    #[ignore]
    fn bench_1m() {
        let path = "example_data/people-1000000.csv";
        let text = std::fs::read_to_string(path).unwrap();
        let t = Instant::now();
        let mut d = Data::default();
        d.lines.extend(text.lines(), 1.0, 0);
        let names: Vec<String> = crate::pyfmt::py_csv_row(d.lines.get(0));
        println!("lines {:?}", t.elapsed());
        d.tables.push(Table::new(Splitter::new(Delimiter::Str(",".into())), names.len(), 1));
        d.catch_up();
        println!("load+parse {:?} ({} rows)", t.elapsed(), d.tables[0].rows());
        let mut b = Buffer::new(0, make_columns(&names));
        b.add_metadata_columns(false);
        let t = Instant::now();
        b.rebuild(&d);
        println!("plain view {:?}", t.elapsed());
        let t = Instant::now();
        b.sort = Some(("Date of birth".into(), true));
        b.rebuild(&d);
        println!("sort by date {:?}", t.elapsed());
        let t = Instant::now();
        b.filters.push(Filter::regex(Some("Sex".into()), "^fe", false).unwrap());
        b.rebuild(&d);
        println!("filter+sort {:?} -> {}", t.elapsed(), b.len());
        let mut g0 = Buffer::new(0, make_columns(&names));
        g0.add_metadata_columns(false);
        g0.toggle_unique("Job Title");
        g0.toggle_unique("Sex");
        let t = Instant::now();
        g0.rebuild(&d);
        println!("group by 2 keys {:?}", t.elapsed());
        let mut g = Buffer::new(0, make_columns(&names));
        g.add_metadata_columns(false);
        g.toggle_unique("Job Title");
        g.toggle_unique("Sex");
        g.add_aggregate(crate::aggregate::parse_aggregate("distinct(First Name)").unwrap()).unwrap();
        g.sort = Some(("count".into(), true));
        let t = Instant::now();
        g.rebuild(&d);
        println!("group by 2 keys + aggregate + sort {:?} -> {} groups", t.elapsed(), g.len());
    }
}
