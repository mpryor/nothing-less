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

    #[inline]
    fn start(&self, i: usize) -> usize {
        self.starts[i]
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
    /// Lines `0..parsed_to` have been split.
    pub parsed_to: usize,
    /// Lines before this one are skipped (header and preamble).
    pub first_line: usize,
}

/// One parsed chunk, built off the main thread and appended in order.
struct Chunk {
    cells: Vec<CellRef>,
    row_line: Vec<u32>,
    pool: Vec<String>,
    rejected: Vec<(u32, Option<usize>)>,
}

impl Table {
    pub fn new(splitter: Splitter, width: usize, first_line: usize) -> Self {
        Table {
            splitter,
            width,
            cells: Vec::new(),
            row_line: Vec::new(),
            pool: Vec::new(),
            rejected: Vec::new(),
            parsed_to: first_line,
            first_line,
        }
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

    pub fn row<'a>(&'a self, lines: &'a Lines, row: usize) -> impl Iterator<Item = &'a str> + 'a {
        (0..self.width).map(move |c| self.cell(lines, row, c))
    }

    /// Split every line that arrived since the last call, in parallel.
    pub fn catch_up(&mut self, lines: &Lines) {
        let from = self.parsed_to.max(self.first_line);
        let to = lines.len();
        if from >= to {
            return;
        }
        const CHUNK: usize = 16_384;
        let ranges: Vec<(usize, usize)> =
            (from..to).step_by(CHUNK).map(|s| (s, (s + CHUNK).min(to))).collect();
        let splitter = &self.splitter;
        let width = self.width;
        let chunks: Vec<Chunk> = ranges
            .par_iter()
            .map(|&(a, b)| parse_chunk(splitter, width, lines, a, b))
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
        self.parsed_to = to;
    }

    pub fn reset(&mut self) {
        self.cells.clear();
        self.row_line.clear();
        self.pool.clear();
        self.rejected.clear();
        self.parsed_to = self.first_line;
    }
}

fn parse_chunk(splitter: &Splitter, width: usize, lines: &Lines, a: usize, b: usize) -> Chunk {
    let mut c = Chunk {
        cells: Vec::with_capacity((b - a) * width),
        row_line: Vec::with_capacity(b - a),
        pool: Vec::new(),
        rejected: Vec::new(),
    };
    for i in a..b {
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
    let _ = lines.start(a);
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
