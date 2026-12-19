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
}

impl Lines {
    pub fn len(&self) -> usize {
        self.starts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.starts.is_empty()
    }

    #[inline]
    pub fn get(&self, i: usize) -> &str {
        let end = self.starts.get(i + 1).copied().unwrap_or(self.text.len());
        &self.text[self.starts[i]..end]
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
        }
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
            .map(|ids| parse_chunk(splitter, width, lines, ids))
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
}

fn parse_chunk(splitter: &Splitter, width: usize, lines: &Lines, ids: &[u32]) -> Chunk {
    let mut c = Chunk {
        cells: Vec::with_capacity(ids.len() * width),
        row_line: Vec::with_capacity(ids.len()),
        pool: Vec::new(),
        rejected: Vec::new(),
    };
    for &i in ids {
        let i = i as usize;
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
}
