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
use crate::store::{Lines, Table};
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

#[derive(Clone, Debug, Default)]
pub struct Groups {
    map: HashMap<Box<[Box<str>]>, u32, RandomState>,
    pub list: Vec<Group>,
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
            if self.extend_regex_group(d, j, n) {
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
    pub fn group_keys(&self) -> Vec<Vec<String>> {
        let Some(g) = &self.view.groups else { return vec![] };
        let mut keys = vec![vec![]; g.list.len()];
        for (k, &i) in &g.map {
            keys[i as usize] = k.iter().map(|s| s.to_string()).collect();
        }
        keys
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
        Groups { map: HashMap::default(), list: vec![], key_cols, plan, targets }
    }

    /// Add rows to the groups (`_dedup_rows`, `_place_row`): a group keeps
    /// the place of its first row and shows its last.  Returns the groups
    /// that are new.
    fn group_rows(&self, d: &Data, g: &mut Groups, rows: &[u32]) -> usize {
        let before = g.list.len();
        for gr in g.list.iter_mut() {
            gr.fresh = false;
        }
        // 1. each chunk numbers its own keys in parallel
        const CHUNK: usize = 32_768;
        let key_cols = &g.key_cols;
        type Key = Box<[Box<str>]>;
        let locals: Vec<(Vec<Key>, Vec<u32>)> = rows
            .par_chunks(CHUNK)
            .map(|chunk| {
                let mut map: HashMap<Key, u32, RandomState> = HashMap::default();
                let mut keys: Vec<Key> = vec![];
                let ids = chunk
                    .iter()
                    .map(|&r| {
                        let probe: Key = key_cols
                            .iter()
                            .map(|&c| Box::from(self.row_cell(d, r as usize, c).as_ref()))
                            .collect();
                        if let Some(&i) = map.get(&probe) {
                            return i;
                        }
                        keys.push(probe.clone());
                        map.insert(probe, keys.len() as u32 - 1);
                        keys.len() as u32 - 1
                    })
                    .collect();
                (keys, ids)
            })
            .collect();
        // 2. in order, chunk keys become groups: first seen first
        let mut gids: Vec<u32> = Vec::with_capacity(rows.len());
        for (keys, ids) in locals {
            let global: Vec<u32> = keys
                .into_iter()
                .map(|k| match g.map.get(&k) {
                    Some(&gi) => gi,
                    None => {
                        g.list.push(Group {
                            acc: g.plan.iter().map(|&(_, track)| Accumulator::new(track)).collect(),
                            ..Default::default()
                        });
                        g.map.insert(k, g.list.len() as u32 - 1);
                        g.list.len() as u32 - 1
                    }
                })
                .collect();
            gids.extend(ids.into_iter().map(|i| global[i as usize]));
        }
        for (&r, &gi) in rows.iter().zip(&gids) {
            let grp = &mut g.list[gi as usize];
            grp.last = r;
            grp.count += 1;
            grp.fresh = true;
        }
        // 3. aggregates: each group adds its own rows in order, groups in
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
        match ty {
            Some(ColumnType::String) => Keys::natural(order.len(), cell),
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
            for gr in g.list.iter_mut() {
                gr.fresh = false;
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
            self.group_rows(d, &mut g, &rows);
            self.view.order = (0..g.list.len() as u32).collect();
            self.view.groups = Some(g);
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
    LazyLock::new(|| Regex::new(r#"(\w[\w.-]*)=([^,|;\s]+|"[^"]*"|'[^']*')"#).unwrap());

fn kv_value(text: &str, key: &str) -> String {
    let mut found = None;
    for c in KV_RE.captures_iter(text) {
        if &c[1] == key {
            found = Some(c.get(2).unwrap().as_str());
        }
    }
    let v = found.unwrap_or("");
    let b = v.as_bytes();
    if b.len() >= 2 && (b[0] == b'"' || b[0] == b'\'') && b[b.len() - 1] == b[0] {
        v[1..v.len() - 1].to_string()
    } else {
        v.to_string()
    }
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

    #[test]
    fn helpers() {
        assert_eq!(json_path(r#"{"a": {"b": [1, {"c": null}]}}"#, &["a".into(), "b".into(), "-1".into(), "c".into()]), "None");
        assert_eq!(json_path(r#"{"a": 1}"#, &["z".into()]), "");
        assert_eq!(kv_value(r#"a=1 b="x y" a=3"#, "a"), "3");
        assert_eq!(kv_value(r#"a=1 b="x y""#, "b"), "\"x"); // Python: the unquoted branch wins
        assert_eq!(kv_value(r#"a=1 b='xy'"#, "b"), "xy");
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
