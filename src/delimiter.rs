//! Delimiter inference and line splitting, ported from nless/delimiter.py.
//!
//! Splitting returns `Cow` cells: borrowed slices of the line wherever the
//! cell is a substring of it (nearly always), owned strings only where
//! Python's cell differs from any substring (CSV escapes, tabs widened,
//! JSON values).

use std::borrow::Cow;

use fancy_regex::Regex;
use serde_json::Value;

use crate::pyfmt::{
    is_py_space, py_expandtabs, py_json_cell, py_rstrip_chars, py_split_ws,
    py_strip,
};

#[derive(Clone, Debug)]
pub enum Delimiter {
    /// Split on a literal string (`,` is special: CSV quoting).
    Str(String),
    /// `" "`: runs of whitespace.
    Space,
    /// `"  "`: runs of two or more spaces; single spaces stay in cells.
    DoubleSpace,
    /// One cell, the whole line.
    Raw,
    /// One JSON object per line; its values in key order.
    Json,
    /// `key=value` pairs, the value of each key in [`Splitter::keys`] a cell.
    Kv,
    /// `re.match` from the line start; every group is a cell.  `re` is
    /// the pattern anchored at the start, as re.match reads it.
    /// `quick` is the same pattern as steps that need no regex engine,
    /// when it can be written so (`pattern.rs`).
    Regex { pattern: String, re: Box<Regex>, quick: Option<std::sync::Arc<crate::pattern::Program>> },
}

impl Delimiter {
    pub fn from_name(s: &str) -> anyhow::Result<Delimiter> {
        Ok(match s {
            " " | "space" | "\\s+" => Delimiter::Space,
            "  " | "space+" | "\\s{2,}" | "\\s\\s+" => Delimiter::DoubleSpace,
            "raw" => Delimiter::Raw,
            "json" => Delimiter::Json,
            "kv" => Delimiter::Kv,
            "\\t" | "tab" | "\t" => Delimiter::Str("\t".into()),
            "comma" => Delimiter::Str(",".into()),
            "pipe" => Delimiter::Str("|".into()),
            _ if s.contains("(?P<") || s.contains("(?<") => {
                Delimiter::regex(s)?
            }
            _ => Delimiter::Str(s.to_string()),
        })
    }

    /// How the status bar and prompts name it.
    pub fn label(&self) -> String {
        match self {
            Delimiter::Str(s) if s == "\t" => "\\t".into(),
            Delimiter::Str(s) => s.clone(),
            Delimiter::Space => "' '".into(),
            Delimiter::DoubleSpace => "'  '".into(),
            Delimiter::Raw => "raw".into(),
            Delimiter::Json => "json".into(),
            Delimiter::Kv => "kv".into(),
            Delimiter::Regex { pattern, .. } => pattern.clone(),
        }
    }

    /// `_format_delimiter_label`: the status bar's and messages' name.
    pub fn display(&self) -> String {
        match self {
            Delimiter::Str(s) if s == "," => "csv".into(),
            Delimiter::Str(s) if s == "\t" => "tab".into(),
            Delimiter::Str(s) => s.clone(),
            Delimiter::Space => "space".into(),
            Delimiter::DoubleSpace => "space+".into(),
            Delimiter::Raw => "raw".into(),
            Delimiter::Json => "json".into(),
            Delimiter::Kv => "kv".into(),
            Delimiter::Regex { pattern, .. } => format!("regex({pattern})"),
        }
    }

    pub fn regex(pattern: &str) -> anyhow::Result<Delimiter> {
        let rust = to_rust_regex(pattern);
        let re = Regex::new(&format!("^(?:{rust})"))?;
        // the steps only if they have the groups the engine has
        let quick = crate::pattern::Program::new(&rust).filter(|p| p.groups() + 1 == re.captures_len()).map(std::sync::Arc::new);
        Ok(Delimiter::Regex { pattern: pattern.to_string(), re: Box::new(re), quick })
    }

    pub fn is_space(&self) -> bool {
        matches!(self, Delimiter::Space | Delimiter::DoubleSpace)
    }

    /// Column names for a regex delimiter: named groups by name, the rest
    /// by number, as Python's groupindex leaves them.
    pub fn regex_names(&self) -> Option<Vec<String>> {
        let Delimiter::Regex { re: r, .. } = self else {
            return None;
        };
        Some(
            r.capture_names()
                .skip(1)
                .enumerate()
                .map(|(i, n)| n.map(str::to_string).unwrap_or_else(|| format!("{}", i + 1)))
                .collect(),
        )
    }
}

/// Python spells named groups `(?P<name>...)`; so does Rust, but Python
/// also allows `(?P=name)` backreferences, which fancy-regex spells `\k<name>`.
pub fn py_regex(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find("(?P=") {
        out.push_str(&rest[..i]);
        let after = &rest[i + 4..];
        match after.find(')') {
            Some(j) => {
                out.push_str(&format!("\\k<{}>", &after[..j]));
                rest = &after[j + 1..];
            }
            None => {
                out.push_str(&rest[i..]);
                rest = "";
            }
        }
    }
    out.push_str(rest);
    out
}

/// Python spellings Rust's parsers reject: `re.escape` writes `\ ` and a
/// backslash before a raw tab/newline/etc.; `\Z` is Rust's `\z`.
pub fn to_rust_regex(p: &str) -> String {
    let p = py_regex(p);
    let mut out = String::with_capacity(p.len());
    let mut it = p.chars();
    while let Some(c) = it.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match it.next() {
            Some(' ') => out.push_str(r"\x20"),
            Some('\t') => out.push_str(r"\t"),
            Some('\n') => out.push_str(r"\n"),
            Some('\r') => out.push_str(r"\r"),
            Some('\x0b') => out.push_str(r"\x0B"),
            Some('\x0c') => out.push_str(r"\x0C"),
            Some('Z') => out.push_str(r"\z"),
            Some(n) => {
                out.push('\\');
                out.push(n);
            }
            None => out.push('\\'),
        }
    }
    out
}

// ---------------------------------------------------------------- splitting

/// `split_aligned_row`: `line.split(None, max_fields - 1)`.
pub fn split_aligned_row(line: &str, max_fields: usize) -> Vec<&str> {
    let max = if max_fields > 0 { Some(max_fields - 1) } else { None };
    py_split_ws(line, max)
}

/// `split_aligned_row_preserve_single_spaces`: `re.split(" {2,}")`, with
/// the empty fields dropped after the split cap applies.
///
/// An indent is no split (Python counts it as one, and then finds a column
/// too few).
pub fn split_double_space(line: &str, max_fields: usize) -> Vec<&str> {
    let line = if line.starts_with("  ") { line.trim_start_matches(' ') } else { line };
    let mut parts = Vec::new();
    let b = line.as_bytes();
    let mut start = 0;
    let mut i = 0;
    let max_splits = if max_fields > 0 { max_fields - 1 } else { usize::MAX };
    let mut splits = 0;
    while i < b.len() {
        if splits < max_splits && b[i] == b' ' && i + 1 < b.len() && b[i + 1] == b' ' {
            let mut j = i;
            while j < b.len() && b[j] == b' ' {
                j += 1;
            }
            parts.push(&line[start..i]);
            splits += 1;
            start = j;
            i = j;
        } else {
            i += 1;
        }
    }
    parts.push(&line[start..]);
    parts.retain(|p| !p.is_empty());
    parts
}

/// `split_csv_row`: strip, then plain split unless there is a quote.
pub fn split_csv_row(line: &str) -> Vec<Cow<'_, str>> {
    let s = py_strip(line);
    // one pass finds the commas, and stops at a quote
    let mut cells = Vec::with_capacity(16);
    let mut start = 0;
    for i in memchr::memchr2_iter(b',', b'"', s.as_bytes()) {
        if s.as_bytes()[i] == b'"' {
            return crate::pyfmt::py_csv_row_cow(s);
        }
        cells.push(Cow::Borrowed(&s[start..i]));
        start = i + 1;
    }
    cells.push(Cow::Borrowed(&s[start..]));
    cells
}

/// Character positions where columns start in space-aligned output.
pub fn detect_column_positions(sample: &[&str]) -> Vec<usize> {
    let mut lines: Vec<Vec<char>> = sample
        .iter()
        .filter(|l| !py_strip(l).is_empty())
        .map(|l| l.trim_end_matches(is_py_space).chars().collect())
        .collect();
    if lines.is_empty() {
        return vec![];
    }
    let max_len = lines.iter().map(Vec::len).max().unwrap_or(0) as f64;
    lines.retain(|l| l.len() as f64 >= max_len * 0.5);
    if lines.is_empty() {
        return vec![];
    }
    let min_len = lines.iter().map(Vec::len).min().unwrap_or(0);
    let mut positions = vec![];
    for i in 0..min_len {
        if !lines.iter().any(|l| l[i] != ' ') {
            continue;
        }
        if i == 0 {
            positions.push(0);
        } else if lines.iter().all(|l| l[i - 1] == ' ') {
            positions.push(i);
        }
    }
    positions
}

/// `split_by_positions`: fixed character spans, each stripped.
pub fn split_by_positions<'a>(line: &'a str, positions: &[usize]) -> Vec<&'a str> {
    // Byte offset of each character index; ASCII lines index directly
    let ascii = line.is_ascii();
    let char_starts: Vec<usize> = if ascii {
        vec![]
    } else {
        line.char_indices().map(|(b, _)| b).collect()
    };
    let n_chars = if ascii { line.len() } else { char_starts.len() };
    let byte_at = |ci: usize| -> usize {
        if ascii {
            ci
        } else if ci >= char_starts.len() {
            line.len()
        } else {
            char_starts[ci]
        }
    };
    positions
        .iter()
        .enumerate()
        .map(|(i, &start)| {
            let end = positions.get(i + 1).copied().unwrap_or(n_chars).min(n_chars);
            if start < n_chars && start <= end {
                py_strip(&line[byte_at(start)..byte_at(end)])
            } else {
                ""
            }
        })
        .collect()
}

/// How a buffer splits its lines: the delimiter plus what inference
/// learned about space-aligned layouts.
#[derive(Clone, Debug)]
pub struct Splitter {
    pub delim: Delimiter,
    pub column_positions: Option<Vec<usize>>,
    /// Cap on fields for space delimiters (0: none); Python takes it from
    /// the number of non-computed columns.
    pub max_fields: usize,
    /// Where the columns start in a table read by its header
    /// ([`aligned_columns`]), however its rows are split.
    pub aligned: Option<Vec<usize>>,
    /// Where the names start in the header, when the rows are not written
    /// under them ([`names_at`]).
    pub names_at: Option<Vec<usize>>,
    /// Whether the rows stand between two of the delimiter ([`bordered`]):
    /// what is outside them is no column, and the lines drawn between
    /// them are no rows.
    pub bordered: bool,
    /// Which columns are written to the right ([`right_edges`]): what a
    /// row with a value wider than its column is read by.
    pub right: Vec<(usize, bool)>,
    /// Whether the table has no header ([`first_is_a_row`]): its first line
    /// is a row, and its columns are numbered.
    pub headless: bool,
    /// For `kv`: the keys that are columns, found in the lines when the
    /// delimiter was chosen.
    pub keys: std::sync::Arc<Vec<String>>,
}

impl Splitter {
    pub fn new(delim: Delimiter) -> Self {
        Splitter {
            delim,
            column_positions: None,
            max_fields: 0,
            aligned: None,
            names_at: None,
            bordered: false,
            right: vec![],
            headless: false,
            keys: Default::default(),
        }
    }

    /// Whether a line is laid out as the rows of the table are: nothing
    /// written across the start of a column, and something in two of them.
    /// True of any line when the table was not read by its header.
    pub fn laid_out(&self, line: &str) -> bool {
        self.aligned.as_ref().is_none_or(|p| fits(p, line))
    }

    /// Look in the sample for the columns written to the right, once it is
    /// known where the columns start.
    pub fn measure(&mut self, sample: &[&str]) {
        let positions = self.column_positions.as_ref().or(self.aligned.as_ref());
        self.right = positions.map(|p| right_edges(sample, p)).unwrap_or_default();
    }

    /// How many lines stand above the header in `lines`: none above a table
    /// read by its header, which is found as its first line.
    pub fn header_index(&self, lines: &[&str]) -> usize {
        if self.aligned.is_some() {
            0
        } else if self.column_positions.is_some() {
            find_preamble_end(lines)
        } else {
            find_header_index(lines, &self.delim, self.max_fields)
        }
    }

    /// The cells of one line, cleaned as split_line cleans them: tabs
    /// widened to two spaces, then stripped (raw keeps the line).
    /// `None` when the line does not parse (bad JSON, regex no match).
    pub fn split<'a>(&self, line: &'a str) -> Option<Vec<Cow<'a, str>>> {
        if self.delim.is_space() && is_rule(line) {
            return None;
        }
        let mut line = line;
        if let (true, Delimiter::Str(bar)) = (self.bordered, &self.delim) {
            if border_rule(line) {
                return None;
            }
            let inside = py_strip(line).strip_prefix(bar.as_str()).and_then(|t| t.strip_suffix(bar.as_str()));
            line = inside.unwrap_or(line);
        }
        // a cell is cut from its line: no tab in the one, none in the other
        // (but for JSON, which writes a tab as \t)
        let no_tab = !matches!(self.delim, Delimiter::Json) && memchr::memchr(b'\t', line.as_bytes()).is_none();
        let mut raw: Vec<Cow<'a, str>> = match &self.delim {
            d if d.is_space() && self.column_positions.as_ref().is_some_and(|p| !p.is_empty()) => {
                if py_strip(line).is_empty() {
                    // cut where the columns start, a blank line would be a
                    // row of empty cells
                    return None;
                }
                let positions = self.column_positions.as_ref().unwrap();
                let cells = if across(line, positions) { place(line, positions, &self.right) } else { split_by_positions(line, positions) };
                cells.into_iter().map(Cow::Borrowed).collect()
            }
            Delimiter::Space => split_aligned_row(line, self.max_fields)
                .into_iter()
                .map(Cow::Borrowed)
                .collect(),
            Delimiter::DoubleSpace => {
                let mut cells = split_double_space(line, self.max_fields);
                // a value as wide as its column has one space after it: the
                // row is cut where the columns start, when that fills each
                if let Some(p) = self.aligned.as_ref().filter(|_| cells.len() < self.max_fields) {
                    let cut = split_by_positions(line, p);
                    let cut = if across(line, p) { place(line, p, &self.right) } else { cut };
                    if (self.laid_out(line) || across(line, p)) && cut.len() == self.max_fields && cut.iter().all(|c| !c.is_empty()) {
                        cells = cut;
                    }
                }
                cells.into_iter().map(Cow::Borrowed).collect()
            }
            Delimiter::Str(s) if s == "," => split_csv_row(line),
            Delimiter::Raw => {
                let s = py_rstrip_chars(line, &['\n', '\r']);
                return Some(vec![if s.contains('\t') {
                    Cow::Owned(py_expandtabs(s))
                } else {
                    Cow::Borrowed(s)
                }]);
            }
            Delimiter::Json => {
                let v: Value = crate::pyfmt::json_loads(line).ok()?;
                let Value::Object(o) = v else {
                    // .values() on a non-dict raises: the line is skipped
                    return None;
                };
                o.values().map(|v| Cow::Owned(py_json_cell(v))).collect()
            }
            Delimiter::Kv => {
                // a line with no pair is not a row; of a key twice, the last
                let mut found: Vec<Option<&'a str>> = vec![None; self.keys.len()];
                let mut any = false;
                crate::buffer::kv_pairs(line, |k, v| {
                    any = true;
                    if let Some(i) = self.keys.iter().position(|x| x == k) {
                        found[i] = Some(crate::buffer::kv_unquoted(v));
                    }
                });
                if !any {
                    return None;
                }
                found.into_iter().map(|v| Cow::Borrowed(v.unwrap_or(""))).collect()
            }
            Delimiter::Regex { re, .. } => {
                let caps = re.captures(line).ok()??;
                (1..caps.len())
                    .map(|i| Cow::Borrowed(caps.get(i).map(|m| m.as_str()).unwrap_or("")))
                    .collect()
            }
            Delimiter::Str(s) => line.split(s.as_str()).map(Cow::Borrowed).collect(),
        };
        if !no_tab {
            return Some(raw.into_iter().map(clean_cell).collect());
        }
        for c in &mut raw {
            match c {
                Cow::Borrowed(b) => *b = py_strip(b),
                Cow::Owned(o) => {
                    let s = py_strip(o);
                    if s.len() != o.len() {
                        *o = s.to_string();
                    }
                }
            }
        }
        Some(raw)
    }
}

/// `txt.replace("\t", "  ").strip()`
#[inline]
pub fn clean_cell(c: Cow<'_, str>) -> Cow<'_, str> {
    if c.contains('\t') {
        Cow::Owned(py_strip(&c.replace('\t', "  ")).to_string())
    } else {
        match c {
            Cow::Borrowed(b) => Cow::Borrowed(py_strip(b)),
            Cow::Owned(o) => {
                let s = py_strip(&o);
                if s.len() == o.len() { Cow::Owned(o) } else { Cow::Owned(s.to_string()) }
            }
        }
    }
}

// ----------------------------------------------------------------- inference

fn field_count(line: &str, d: &str, max_fields: usize) -> usize {
    match d {
        "," => split_csv_row(line).len(),
        " " => split_aligned_row(line, max_fields).len(),
        "  " => split_double_space(line, max_fields).len(),
        _ => line.split(d).count(),
    }
}

/// `max(set(counts), key=counts.count)`: the most common value.  Ties go
/// to the smallest value, which is CPython's set order for small ints.
fn consensus(counts: &[usize]) -> usize {
    let mut best = (0usize, 0usize); // (count, value)
    let mut vals: Vec<usize> = counts.to_vec();
    vals.sort_unstable();
    vals.dedup();
    for v in vals {
        let c = counts.iter().filter(|&&x| x == v).count();
        if c > best.0 {
            best = (c, v);
        }
    }
    best.1
}

fn delim_str(d: &Delimiter) -> &str {
    match d {
        Delimiter::Space => " ",
        Delimiter::DoubleSpace => "  ",
        Delimiter::Str(s) => s,
        _ => "",
    }
}

/// `find_header_index`: skip leading lines that are not the table.
pub fn find_header_index(lines: &[&str], d: &Delimiter, max_fields: usize) -> usize {
    let d = delim_str(d);
    if d.is_empty() {
        return 0;
    }
    let counts: Vec<usize> = lines
        .iter()
        .take(15)
        .filter(|l| !py_strip(l).is_empty())
        .map(|l| field_count(l, d, max_fields))
        .filter(|&c| c > 1)
        .collect();
    if counts.is_empty() {
        return 0;
    }
    let cons = consensus(&counts);
    if cons <= 1 {
        return 0;
    }
    if let Some(first) = lines.first() {
        let fc = field_count(first, d, max_fields);
        if fc == cons {
            return 0;
        }
        if (d == " " || d == "  ") && fc + 1 == cons {
            return 0;
        }
    }
    for (i, l) in lines.iter().enumerate() {
        if py_strip(l).is_empty() {
            continue;
        }
        if field_count(l, d, max_fields) == cons {
            return i;
        }
    }
    0
}

/// `infer_delimiter`, step for step.
pub fn infer_delimiter(sample: &[&str]) -> Delimiter {
    // the lines drawn in a table say nothing of how its rows are split
    let rows: Vec<&str> = sample.iter().copied().filter(|l| !border_rule(l)).collect();
    let sample = if rows.is_empty() || border_bar(sample).is_some() { sample } else { &rows[..] };
    let d = infer_from(sample);
    if matches!(d, Delimiter::Raw) {
        // a legend or a count under a short table is half of what there is
        // to look at: the table is what stands above the blank line
        let table = table_lines(sample);
        let filled: Vec<&str> = sample.iter().copied().filter(|l| !py_strip(l).is_empty()).collect();
        // under it, not above: a table under title lines is found elsewhere
        if table.len() < filled.len() && filled[..table.len()] == table[..] {
            let t = infer_from(&table);
            if aligned_columns(&table, &t).is_some() {
                return t;
            }
        }
        // rows of different numbers of words, each word in a column the
        // first line names (`free`: its first column has no name)
        let whole = filled.len() == table.len();
        let columns = aligned_columns(&table, &Delimiter::Space).filter(|_| whole && table.len() > 2);
        // (a row that a value too wide pushed out of them is no other kind of line)
        if columns.is_some_and(|p| table.iter().all(|l| fits(&p, l) || pushed(l, &p))) {
            return Delimiter::Space;
        }
    }
    // one line of words is a sentence (`uptime`, `date`), not the header of
    // a table with no rows
    if matches!(d, Delimiter::Space) && sample.iter().filter(|l| !py_strip(l).is_empty()).count() == 1 {
        return Delimiter::Raw;
    }
    d
}

fn infer_from(sample: &[&str]) -> Delimiter {
    // JSON lines first
    if !sample.is_empty() {
        let mut json_count = 0i64;
        let mut non_empty = 0i64;
        for line in sample {
            let s = py_strip(line);
            if s.is_empty() {
                continue;
            }
            non_empty += 1;
            if s.starts_with('{') {
                let cand = s.trim_end_matches(',');
                if let Ok(Value::Object(_)) = crate::pyfmt::json_loads(cand) {
                    json_count += 1;
                }
            } else if matches!(s, "[]" | "[" | "]") {
                non_empty -= 1;
            }
        }
        if non_empty > 0 && json_count == non_empty {
            return Delimiter::Json;
        }
    }

    // a table drawn with bars: the lines between its rows have none
    if let Some(bar) = border_bar(sample) {
        return Delimiter::Str(bar.into());
    }

    const DELIMS: [&str; 6] = [",", "\t", "|", ";", " ", "  "];
    let mut scores = [0f64; 6];
    let mut field_counts: [Vec<usize>; 6] = Default::default();
    let mut first_splits = [false; 6];
    let mut non_empty_lines = 0usize;

    for line in sample {
        if py_strip(line).is_empty() {
            continue;
        }
        non_empty_lines += 1;
        for (di, d) in DELIMS.iter().enumerate() {
            let parts: Vec<Cow<str>> = match *d {
                " " => split_aligned_row(line, 0).into_iter().map(Cow::Borrowed).collect(),
                "  " => split_double_space(line, 0).into_iter().map(Cow::Borrowed).collect(),
                "," => split_csv_row(line),
                _ => line.split(d).map(Cow::Borrowed).collect(),
            };
            let n = parts.len();
            if n > 1 {
                field_counts[di].push(n);
                if non_empty_lines == 1 {
                    first_splits[di] = true;
                }
                scores[di] += n as f64;
                let non_empty = parts.iter().filter(|p| !py_strip(p).is_empty()).count();
                if non_empty == n {
                    scores[di] += 2.0;
                }
                let lengths: Vec<f64> =
                    parts.iter().map(|p| py_strip(p).chars().count() as f64).collect();
                let avg = lengths.iter().sum::<f64>() / lengths.len() as f64;
                if lengths.iter().all(|l| (l - avg).abs() < avg) {
                    scores[di] += 1.0;
                }
                if *d == "\t" && non_empty == n {
                    scores[di] += 3.0;
                }
            }
        }
    }

    let mut dbl_raw_agreement = 0.0;
    for (di, d) in DELIMS.iter().enumerate() {
        let mut counts = field_counts[di].clone();
        if non_empty_lines >= 2 {
            if !first_splits[di] && !counts.is_empty() {
                scores[di] = 0.0;
                continue;
            }
            if counts.len() as f64 <= non_empty_lines as f64 * 0.5 {
                scores[di] = 0.0;
                continue;
            }
            if counts.len() >= 2 {
                let mc = consensus(&counts);
                let mut agreement =
                    counts.iter().filter(|&&c| c == mc).count() as f64 / counts.len() as f64;
                if *d == "  " {
                    dbl_raw_agreement = agreement;
                }
                if agreement < 0.8 && (*d == " " || *d == "  ") && mc > 2 {
                    let mut adjusted = vec![];
                    let mut n_below = 0;
                    for (i, &c) in counts.iter().enumerate() {
                        if i == 0 && (c as f64) < mc as f64 * 0.5 {
                            continue;
                        }
                        if c < mc {
                            n_below += 1;
                        }
                        if mc < c && c <= mc + 4 {
                            adjusted.push(mc);
                        } else {
                            adjusted.push(c);
                        }
                    }
                    let range = counts.iter().max().unwrap() - counts.iter().min().unwrap();
                    let rel = if mc > 0 { range as f64 / mc as f64 } else { 1.0 };
                    if !adjusted.is_empty() && n_below <= 1 && rel <= 0.35 {
                        let adj = adjusted.iter().filter(|&&c| c == mc).count() as f64
                            / adjusted.len() as f64;
                        if adj >= 0.8 {
                            agreement = adj;
                            counts = adjusted;
                        }
                    }
                }
                if agreement >= 0.8 {
                    scores[di] += counts.len() as f64 * 2.0;
                } else {
                    scores[di] = 0.0;
                }
            }
        }
    }

    // Prefer "  " over " " when its raw agreement is strictly better, or when
    // both split alike and the gaps are plainly columns
    if scores[4] > 0.0 && scores[5] > 0.0 {
        let agree = |c: &Vec<usize>| {
            let m = consensus(c);
            c.iter().filter(|&&x| x == m).count() as f64 / c.len() as f64
        };
        if !field_counts[4].is_empty()
            && !field_counts[5].is_empty()
            && (agree(&field_counts[5]) > agree(&field_counts[4])
                || field_counts[4] == field_counts[5] && double_spaced(sample))
        {
            scores[4] = 0.0;
        }
    }

    // `ps`: one space between some columns, so "  " finds too few, and a last
    // column of many words, so " " finds too many
    if scores[5] > 0.0 && aligned_words(sample, 1.0) > consensus(&field_counts[5]) {
        scores[4] = scores[4].max(scores[5]);
        scores[5] = 0.0;
    }

    // Fixed-width positions as a last resort for " "
    if scores[4] == 0.0 && dbl_raw_agreement < 0.8 && first_splits[4] && non_empty_lines >= 2 {
        let positions = detect_column_positions(sample);
        if positions.len() > 2 {
            let n = positions.len();
            let consistent = sample
                .iter()
                .filter(|l| !py_strip(l).is_empty())
                .all(|l| split_by_positions(l, &positions).len() == n);
            let max_len = sample
                .iter()
                .filter(|l| !py_strip(l).is_empty())
                .map(|l| l.trim_end_matches(is_py_space).chars().count())
                .max()
                .unwrap_or(0);
            let span = positions[n - 1] - positions[0];
            if consistent && span as f64 >= max_len as f64 * 0.5 {
                scores[4] = (n * non_empty_lines * 3) as f64;
            }
        }
    }

    // `a | b | c`: the spaces only stand around the pipes (a count under the
    // rows, `(3 rows)`, has none)
    if scores[2] > 0.0 && sample.iter().filter(|l| l.contains('|')).all(|l| l.contains(" | ")) {
        scores[4] = 0.0;
        scores[5] = 0.0;
    }

    // A CSV whose cells hold many words can split into more pieces on spaces
    // than on commas; a header row settles it.
    if scores[0] > 0.0
        && scores[4].max(scores[5]) >= scores[0]
        && crate::logformats::header_columns(sample, &Delimiter::Str(",".into())).is_some()
    {
        scores[4] = 0.0;
        scores[5] = 0.0;
    }

    // a comma in most lines, and after each a space: a sentence or a name
    // (`Red Hat, Inc.` in `lspci`), when it makes two columns and some lines
    // have none
    if scores[0] > 0.0 && field_counts[0].len() < non_empty_lines && consensus(&field_counts[0]) == 2 {
        let spaced = |l: &&str| l.match_indices(',').all(|(i, _)| l[i + 1..].starts_with(' '));
        if sample.iter().all(spaced) {
            scores[0] = 0.0;
        }
    }

    // `key: value` lines with the keys set against their colons
    // (`timedatectl`, `hostnamectl`): one column of names, one of values
    let colon = |l: &&str| l.find(": ").or_else(|| l.trim_end().strip_suffix(':').map(str::len));
    let mut colons = sample.iter().filter(|l| !py_strip(l).is_empty()).map(|l| colon(l));
    if let Some(Some(at)) = colons.next() {
        let indented = sample.iter().any(|l| l.starts_with(' ') && !py_strip(l).is_empty());
        if non_empty_lines > 1 && indented && colons.all(|c| c == Some(at)) {
            return Delimiter::Raw;
        }
    }

    // a tree (`cargo tree`, `tree`, `pstree`): its branches are not columns
    let branches = sample.iter().filter(|l| py_strip(l).starts_with(['├', '└', '│'])).count();
    if branches * 2 > non_empty_lines {
        return Delimiter::Raw;
    }

    // `[    0.000000] Linux version` (`dmesg`): the spaces pad a number in
    // its brackets, and a column of nothing but `[` is none
    let padded = |l: &&str| {
        let mut c = py_strip(l).chars();
        matches!(c.next(), Some('[' | '(' | '<')) && c.next() == Some(' ')
    };
    if non_empty_lines > 0 && sample.iter().filter(|l| !py_strip(l).is_empty()).all(padded) {
        scores[4] = 0.0;
        scores[5] = 0.0;
        if scores.iter().all(|&s| s <= 0.0) {
            return Delimiter::Raw;
        }
    }

    let best = scores.iter().cloned().fold(0.0, f64::max);
    if best <= 0.0 {
        // rows of very different numbers of words (command lines in `ps`)
        // under a header whose every name stands over a word of most rows
        return if aligned_words(sample, 0.6) > 2 { Delimiter::Space } else { Delimiter::Raw };
    }
    let di = scores.iter().position(|&s| s == best).unwrap();
    match DELIMS[di] {
        " " => Delimiter::Space,
        "  " => Delimiter::DoubleSpace,
        s => Delimiter::Str(s.into()),
    }
}

/// How many words the first line has, when each stands right above a word of
/// that `share` of the other lines, starting or ending where that does; else 0.
fn aligned_words(sample: &[&str], share: f64) -> usize {
    let words = |l: &str, n: usize| -> Vec<(usize, usize)> {
        let at = |b: usize| l[..b].chars().count();
        let base = l.as_ptr() as usize;
        split_aligned_row(l, 0)
            .into_iter()
            .take(n)
            .map(|w| { let b = w.as_ptr() as usize - base; (at(b), at(b + w.len())) })
            .collect()
    };
    let mut lines = sample.iter().filter(|l| !py_strip(l).is_empty());
    let Some(head) = lines.next().map(|l| words(l, usize::MAX)) else { return 0 };
    let rows: Vec<_> = lines.map(|l| words(l, head.len())).collect();
    let most = |n: usize| n as f64 >= rows.len() as f64 * share;
    let aligned = |(i, h): (usize, &(usize, usize))| {
        most(rows.iter().filter(|r| r.get(i).is_some_and(|w| w.0 == h.0)).count())
            || most(rows.iter().filter(|r| r.get(i).is_some_and(|w| w.1 == h.1)).count())
    };
    if rows.len() >= 2 && head.iter().enumerate().all(aligned) { head.len() } else { 0 }
}

/// Whether the lines, with no single space in them, are meant to be split at
/// two or more: every gap is exactly two, or every column starts at the same
/// place.  Columns aligned to the right are neither, and a longer number
/// further down can leave one space between them.
fn double_spaced(sample: &[&str]) -> bool {
    let lines = || sample.iter().filter(|l| !py_strip(l).is_empty());
    let exact = lines().all(|l| !py_strip(l).contains("   "));
    let starts = |l: &str| -> Vec<usize> {
        let cells = split_double_space(l, 0);
        cells.iter().map(|c| l[..c.as_ptr() as usize - l.as_ptr() as usize].chars().count()).collect()
    };
    let mut all = lines().map(|l| starts(l));
    let first = all.next();
    exact || all.all(|s| Some(&s) == first.as_ref())
}

/// `detect_space_max_fields`
pub fn detect_space_max_fields(sample: &[&str], d: &Delimiter) -> usize {
    if !d.is_space() {
        return 0;
    }
    let split = |l: &str| match d {
        Delimiter::Space => split_aligned_row(l, 0).len(),
        _ => split_double_space(l, 0).len(),
    };
    let all: Vec<usize> = sample
        .iter()
        .filter(|l| !py_strip(l).is_empty())
        .map(|l| split(l))
        .filter(|&n| n > 1)
        .collect();
    if all.len() < 2 {
        return 0;
    }
    let cons = consensus(&all);
    if cons <= 2 {
        return 0;
    }
    let relevant: Vec<usize> =
        all.iter().copied().filter(|&c| c as f64 >= cons as f64 * 0.5).collect();
    if relevant.iter().any(|&c| c != cons) {
        return cons;
    }
    0
}

/// `detect_space_splitting_strategy`: (column_positions, max_fields).
pub fn detect_space_splitting_strategy(
    sample: &[&str],
    d: &Delimiter,
) -> (Option<Vec<usize>>, usize) {
    if !d.is_space() {
        return (None, 0);
    }
    if let Some(found) = by_header(sample, d) {
        return found;
    }
    if matches!(d, Delimiter::Space) {
        // a header whose every name stands over a word of most of the lines:
        // as many columns as it has words, and the last takes the rest.
        // Where the columns start says less: a number too wide for its own
        // (VSZ in `ps aux`) stands in the next one as well
        let n = aligned_words(sample, 0.6);
        if n > 2 {
            return (None, n);
        }
    }
    let positions = detect_column_positions(sample);
    if positions.len() > 2 {
        let expected = positions.len();
        // Python measures len(ln) here without rstrip
        let max_len = sample
            .iter()
            .filter(|l| !py_strip(l).is_empty())
            .map(|l| l.chars().count())
            .max()
            .unwrap_or(0);
        let long: Vec<&str> = sample
            .iter()
            .copied()
            .filter(|l| !py_strip(l).is_empty() && l.chars().count() as f64 >= max_len as f64 * 0.5)
            .collect();
        let split = |l: &str, m: usize| match d {
            Delimiter::Space => split_aligned_row(l, m).len(),
            _ => split_double_space(l, m).len(),
        };
        let normal: Vec<usize> = long.iter().map(|l| split(l, 0)).collect();
        let mut uniq = normal.clone();
        uniq.sort_unstable();
        uniq.dedup();
        if uniq.len() > 1 {
            let pos_consistent =
                long.iter().all(|l| split_by_positions(l, &positions).len() == expected);
            let first = normal.first().copied().unwrap_or(0);
            let cons = consensus(&normal);
            let header_overflow = first > cons;
            let has_empty_header = long
                .first()
                .map(|l| split_by_positions(l, &positions).iter().any(|f| f.is_empty()))
                .unwrap_or(false);
            if pos_consistent && !has_empty_header && header_overflow {
                return (Some(positions), 0);
            }
            if pos_consistent && !has_empty_header && !header_overflow {
                let mut ms: Vec<usize> = long.iter().map(|l| split(l, expected)).collect();
                ms.sort_unstable();
                ms.dedup();
                if ms.len() > 1 {
                    return (Some(positions), 0);
                }
            }
        }
    }
    (None, detect_space_max_fields(sample, d))
}

/// Whether a line is laid out in the columns that start at `positions`:
/// nothing written across the start of one, and something in two of them.
pub fn fits(positions: &[usize], line: &str) -> bool {
    let chars: Vec<char> = line.trim_end_matches(is_py_space).chars().collect();
    let across = positions.iter().any(|&s| s > 0 && s < chars.len() && chars[s - 1] != ' ');
    !across && split_by_positions(line, positions).iter().filter(|c| !c.is_empty()).count() >= 2
}

/// Whether a word of the line is written across the start of a column: a
/// value wider than its column, in a row the columns were not taken from.
pub fn across(line: &str, positions: &[usize]) -> bool {
    if line.is_ascii() {
        let b = line.as_bytes();
        return positions.iter().any(|&p| p > 0 && p < b.len() && b[p - 1] != b' ' && b[p] != b' ');
    }
    let c: Vec<char> = line.chars().collect();
    positions.iter().any(|&p| p > 0 && p < c.len() && c[p - 1] != ' ' && c[p] != ' ')
}

/// For each column, where its text ends when the sampled rows all end
/// theirs at one character, as numbers written to the right do (0 when they
/// do not), and whether the column is surely written so: its rows start at
/// different characters, or its name ends with them and starts elsewhere.
/// It is not when the name starts with them and ends elsewhere.
pub fn right_edges(sample: &[&str], positions: &[usize]) -> Vec<(usize, bool)> {
    let lines: Vec<Vec<char>> = sample
        .iter()
        .filter(|l| !py_strip(l).is_empty() && !across(l, positions))
        .map(|l| l.trim_end_matches(is_py_space).chars().collect())
        .collect();
    let text = |l: &[char], i: usize| -> Option<(usize, usize)> {
        let e = positions.get(i + 1).copied().unwrap_or(l.len()).min(l.len());
        let first = (positions[i]..e).find(|&j| l[j] != ' ')?;
        Some((first, (positions[i]..e).rfind(|&j| l[j] != ' ')?))
    };
    (0..positions.len())
        .map(|i| {
            let Some((head, rows)) = lines.split_first() else { return (0, false) };
            let rows: Vec<(usize, usize)> = rows.iter().filter_map(|l| text(l, i)).collect();
            let Some(&(first, last)) = rows.first() else { return (0, false) };
            if rows.len() < 2 || rows.iter().any(|r| r.1 != last) {
                return (0, false);
            }
            if rows.iter().any(|r| r.0 != first) {
                return (last + 1, true);
            }
            match text(head, i) {
                Some((f, l)) if l == last && f != first => (last + 1, true),
                Some((f, l)) if f == first && l != last => (0, false),
                _ => (last + 1, false),
            }
        })
        .collect()
}

/// The cells of a row with a word written across the start of a column
/// ([`across`]), which cutting it where the columns start would cut in two.
/// Each such word is kept whole:
/// - it is the value of the column it runs into when that column is written
///   to the right and the word ends where its values end (`931.5G` under
///   `SIZE`, wider than the sizes sampled): surely so ([`right_edges`]), or
///   with the column before it filled already;
/// - or else the value of the column it starts in, too wide for it (an IPv6
///   address in `netstat`), and what follows in the row stands as much
///   further right as that pushed it, one space after the word: unless it
///   is then across a column itself, and is not where the columns start.
pub fn place<'a>(line: &'a str, positions: &[usize], right: &[(usize, bool)]) -> Vec<&'a str> {
    let at: Vec<(usize, char)> = line.trim_end_matches(is_py_space).char_indices().collect();
    let n = at.len();
    let filled = |i: usize| at[i].1 != ' ';
    let cut = |from: usize, to: usize| py_strip(&line[at.get(from).map_or(line.len(), |c| c.0)..at.get(to).map_or(line.len(), |c| c.0)]);
    let mut cells = Vec::with_capacity(positions.len());
    let (mut start, mut shift) = (0, 0);
    for i in 0..positions.len() {
        let end = positions.get(i + 1).map_or(n, |p| (p + shift).min(n)).max(start);
        if i + 1 == positions.len() || end >= n || end == 0 || !filled(end - 1) || !filled(end) {
            cells.push(cut(start, end));
            start = end;
            continue;
        }
        // the word across the start of the next column
        let a = (start..end).rev().take_while(|&j| filled(j)).last().unwrap_or(end);
        let b = (end..n).take_while(|&j| filled(j)).last().unwrap_or(end);
        let (edge, sure) = right.get(i + 1).copied().unwrap_or((0, false));
        if edge > 0 && b + 1 == edge + shift && (sure || (start..a).any(filled)) {
            cells.push(cut(start, a));
            start = a;
        } else {
            cells.push(cut(start, b + 1));
            let pushed = shift + b + 2 - end;
            let clear = |by: usize| positions[i + 2..].iter().all(|p| p + by >= n || !filled(p + by - 1) || !filled(p + by));
            if clear(pushed) || !clear(shift) {
                shift = pushed;
            }
            start = b + 1;
        }
    }
    cells
}

/// A line drawn between the rows of a bordered table: `+----+----+`,
/// `|----|:---:|`, `├────┼────┤`.
pub fn border_rule(line: &str) -> bool {
    let t = py_strip(line);
    let ascii = t.chars().all(|c| matches!(c, '+' | '-' | '=' | '|' | ':' | ' ')) && (t.contains("--") || t.contains("=="));
    let drawn = t.chars().all(|c| c == ' ' || ('\u{2500}'..='\u{257f}').contains(&c)) && t.contains(['─', '━', '═']);
    !t.is_empty() && (ascii || drawn)
}

/// The bar a table is drawn with, when each of its rows stands between two
/// of them: `| a | b |` under `+---+---+` or over `|---|---|`, `│ a │ b │`.
pub fn border_bar(sample: &[&str]) -> Option<&'static str> {
    let filled = || sample.iter().map(|l| py_strip(l)).filter(|l| !l.is_empty());
    let rows: Vec<&str> = filled().filter(|l| !border_rule(l)).collect();
    let ruled = filled().count() > rows.len();
    ["|", "│"].into_iter().find(|bar| {
        let n = rows.first().map_or(0, |l| l.matches(bar).count());
        let between = |l: &&str| l.starts_with(bar) && l.ends_with(bar) && l.matches(bar).count() == n;
        n >= 3 && (rows.len() >= 2 || ruled) && rows.iter().all(between)
    })
}

/// Whether `d` is the bar of a bordered table: every sampled line it splits
/// starts and ends with it.
pub fn bordered(sample: &[&str], d: &Delimiter) -> bool {
    let Delimiter::Str(bar) = d else { return false };
    if bar != "|" && bar != "│" {
        return false;
    }
    let mut rows = sample.iter().map(|l| py_strip(l)).filter(|l| l.contains(bar.as_str()) && !border_rule(l)).peekable();
    rows.peek().is_some() && rows.all(|l| l.len() > bar.len() && l.starts_with(bar.as_str()) && l.ends_with(bar.as_str()))
}

/// A line drawn under a header: `----- ---` or `+++-====-====`.
pub fn is_rule(line: &str) -> bool {
    let mut words = line.split(' ').filter(|w| !w.is_empty()).peekable();
    words.peek().is_some()
        && words.all(|w| w.chars().count() >= 2 && w.contains(['-', '=']) && w.chars().all(|c| matches!(c, '-' | '=' | '+')))
}

/// The table a sample starts with, its first line the header: not the rule
/// under that, nor lines much shorter than the others, nor what follows a
/// blank line under it (`7 timers listed.`).
fn table_lines<'a>(sample: &[&'a str]) -> Vec<&'a str> {
    let len = |l: &str| l.trim_end_matches(is_py_space).chars().count();
    let mut filled = sample.iter().copied().filter(|l| !py_strip(l).is_empty());
    let Some(head) = filled.next() else { return vec![] };
    // a header can be short next to its rows (command lines in `ps -ef`)
    let usual = usual_length(sample).min(len(head));
    let mut table = vec![];
    for &l in sample {
        if py_strip(l).is_empty() {
            if table.len() >= 2 {
                break;
            }
        } else if table.is_empty() || len(l) * 2 >= usual && !is_rule(l) {
            table.push(l);
        }
    }
    table
}

/// Where the columns of an aligned table start, going by its header (the
/// first line).  A column is what stands between two places that are blank in
/// every line, and each has to have a name:
///
/// - words under no name (`Virtual Disk` under `MODEL`, a date under
///   `STARTED`) go to the name whose cells they stand one space from;
/// - a name over nothing goes to the name one space before it (`on` to
///   `Mounted`, `ID` to `CONTAINER`), or to the one after it when no two
///   columns are that close (`Peer` to `Address:Port`); it is a column left
///   empty when that could be either one (`SEAT` in `USER SEAT TTY`).
///
/// A column that no row fills and that is named one space after another
/// (`Mask` in `arp -n`) cannot be told from the second word of a name, and
/// is read as one.
fn header_positions(table: &[&str]) -> Vec<usize> {
    let lines: Vec<Vec<char>> =
        table.iter().map(|l| l.trim_end_matches(is_py_space).chars().collect()).collect();
    if lines.len() < 2 {
        return vec![];
    }
    let width = lines.iter().map(Vec::len).max().unwrap_or(0);
    let blank = |i: usize| lines.iter().all(|l| l.get(i).is_none_or(|&c| c == ' '));
    let mut columns: Vec<(usize, usize)> = vec![];
    let mut i = 0;
    while i < width {
        if blank(i) {
            i += 1;
            continue;
        }
        let start = i;
        while i < width && !blank(i) {
            i += 1;
        }
        columns.push((start, i));
    }
    // where a line's text in a column starts, and its last character
    let text = |l: &[char], (s, e): (usize, usize)| -> Option<(usize, usize)> {
        let e = e.min(l.len());
        let first = (s..e).find(|&i| l[i] != ' ')?;
        let last = (s..e).rfind(|&i| l[i] != ' ')?;
        Some((first, last))
    };
    let (head, rows) = (&lines[0], &lines[1..]);
    // the share of rows with one space between their text in two columns
    let close = |a: (usize, usize), b: (usize, usize)| -> f64 {
        let both: Vec<bool> = rows
            .iter()
            .filter_map(|r| Some(text(r, b)?.0 - text(r, a)?.1 == 2))
            .collect();
        if both.is_empty() { 0.0 } else { both.iter().filter(|&&c| c).count() as f64 / both.len() as f64 }
    };
    // the first column may have no name (`Mem:` and `Swap:` in `free`)
    while columns.len() > 1 {
        let Some(k) = (1..columns.len()).find(|&k| text(head, columns[k]).is_none()) else { break };
        let left = k > 0
            && (k + 1 == columns.len() || close(columns[k - 1], columns[k]) >= close(columns[k], columns[k + 1]));
        let k = if left { k - 1 } else { k };
        columns[k].1 = columns[k + 1].1;
        columns.remove(k + 1);
    }
    loop {
        let one_space = |a: usize, b: usize| {
            matches!((text(head, columns[a]), text(head, columns[b])), (Some(x), Some(y)) if y.0 - x.1 == 2)
        };
        let filled = |k: usize| rows.iter().any(|r| text(r, columns[k]).is_some());
        // values written to the right end where their whole name does: the
        // next word is of another (`Send-Q Local Address`)
        let to_the_right = |k: usize| {
            let Some(name) = text(head, columns[k]) else { return false };
            let mut values = rows.iter().filter_map(|r| text(r, columns[k])).peekable();
            values.peek().is_some() && values.all(|v| v.1 == name.1 && v.0 > name.0)
        };
        // where two columns are one space apart, a space says nothing of
        // which name a word is part of: `NODE NAME` in `lsof` is two
        let apart = (1..columns.len()).any(|k| filled(k - 1) && filled(k) && one_space(k - 1, k));
        let join = (0..columns.len()).find_map(|k| {
            if filled(k) || text(head, columns[k]).is_none() {
                return None;
            }
            let left = k > 0 && one_space(k - 1, k) && !to_the_right(k - 1);
            let right = k + 1 < columns.len() && one_space(k, k + 1);
            match (left, right) {
                (true, false) => Some(k - 1),
                (false, true) if !apart => Some(k),
                _ => None,
            }
        });
        let Some(k) = join else { break };
        columns[k].1 = columns[k + 1].1;
        columns.remove(k + 1);
    }
    // the last name set one character left of its values (`WHAT` in `w`)
    // leaves no blank between it and the column before, whose values are a
    // character longer than its name: the rows say where the two part
    if let Some(&(s, e)) = columns.last() {
        let gaps: Vec<usize> = (s + 1..e.min(head.len()).saturating_sub(1))
            .filter(|&i| head[i] == ' ' && head[i - 1] != ' ' && head[i + 1] != ' ')
            .collect();
        if let [g] = gaps[..] {
            let word = |r: &Vec<char>| {
                let first = (s..=g).find(|&i| r.get(i).is_some_and(|&c| c != ' '));
                first.is_some_and(|f| (f..=g).all(|i| r.get(i).is_some_and(|&c| c != ' '))) && r.get(g + 1) == Some(&' ') && text(r, (g + 1, e)).is_some()
            };
            let filled = rows.iter().filter(|r| text(r, (s, e)).is_some()).count();
            if filled >= 2 && rows.iter().filter(|r| text(r, (s, e)).is_some()).all(word) {
                columns.last_mut().unwrap().1 = g + 1;
                columns.push((g + 1, e));
            }
        }
    }
    // two names in one column that each stand over a word of most rows are
    // two columns run together by a value too wide for its own (a large VSZ
    // in `ps aux`): where they start says nothing then.  (One row alone can
    // end where a name does by chance.)
    let over_a_word = |(s, e): (usize, usize)| {
        let n = rows
            .iter()
            .filter(|r| {
                let at = |i: usize| r.get(i).is_some_and(|&c| c != ' ');
                at(s) && (s == 0 || !at(s - 1)) || at(e) && !at(e + 1)
            })
            .count();
        rows.len() > 1 && n * 2 > rows.len()
    };
    for &(s, e) in &columns {
        let mut names = vec![];
        let mut i = s;
        while i < e.min(head.len()) {
            if head[i] == ' ' {
                i += 1;
                continue;
            }
            let start = i;
            while i < e.min(head.len()) && head[i] != ' ' {
                i += 1;
            }
            names.push((start, i - 1));
        }
        if names.iter().filter(|&&n| over_a_word(n)).count() > 1 {
            return vec![];
        }
    }
    columns.iter().map(|c| c.0).collect()
}

/// A name a column can have in a header: as [`crate::logformats::is_column_name`],
/// and a colon between two letters (`Address:Port`).  Not half of what a
/// sentence puts in brackets: `(servers`, `established)`.
fn heading(cell: &str, first: bool) -> bool {
    let c: Vec<char> = cell.chars().collect();
    let count = |ch: char| c.iter().filter(|&&x| x == ch).count();
    if count('(') != count(')') || count('[') != count(']') {
        return false;
    }
    let between_letters = |i: usize| i > 0 && c[i - 1].is_alphabetic() && c.get(i + 1).is_some_and(|n| n.is_alphabetic());
    let plain: String = c.iter().enumerate().filter(|&(i, &ch)| !(ch == ':' && between_letters(i))).map(|(_, &ch)| ch).collect();
    crate::logformats::is_column_name(&plain, first)
}

/// Where the columns of the sample start, when it is an aligned table whose
/// first line names each of them.
pub fn aligned_columns(sample: &[&str], d: &Delimiter) -> Option<Vec<usize>> {
    if !d.is_space() {
        return None;
    }
    let table = table_lines(sample);
    let positions = named_columns(&table, d)?;
    Some(rows_at(&table, &positions).unwrap_or(positions))
}

/// Where the names of an aligned table start in its header, when its rows
/// are laid out in columns of their own ([`rows_at`]).
pub fn names_at(sample: &[&str], d: &Delimiter) -> Option<Vec<usize>> {
    if !d.is_space() {
        return None;
    }
    let table = table_lines(sample);
    named_columns(&table, d).filter(|p| rows_at(&table, p).is_some())
}

/// Where the columns of the rows start, when the header is written wider
/// than they are: `netstat` on macOS leaves room for IPv6 addresses between
/// its names, and none in its rows, so that two values stand under one name
/// and none under the last.
///
/// The rows have as many columns as there are names, or one less when the
/// last is empty in each; from some column on they start left of their
/// names, and most rows have a wide gap there, which no value would.
fn rows_at(table: &[&str], names: &[usize]) -> Option<Vec<usize>> {
    let rows: Vec<Vec<char>> = table.iter().skip(1).map(|l| l.trim_end_matches(is_py_space).chars().collect()).collect();
    let filled = |r: &Vec<char>, i: usize| r.get(i).is_some_and(|&c| c != ' ');
    let any = |i: usize| rows.iter().any(|r| filled(r, i));
    let width = rows.iter().map(Vec::len).max().unwrap_or(0);
    let n = names.len();
    let mut at: Vec<usize> = (0..width).filter(|&i| any(i) && (i == 0 || !any(i - 1))).collect();
    if rows.len() < 2 || n < 3 || at.len() > n || at.len() + 1 < n {
        return None;
    }
    let first = at.iter().zip(names).position(|(r, h)| r < h)?;
    let under = |i: usize| at[i] >= names[i] && names.get(i + 1).is_none_or(|&h| at[i] < h);
    if first == 0 || !(0..first).all(under) || !(first..at.len()).all(|i| at[i] < names[i]) {
        return None;
    }
    let least = if at.len() == n { 2 } else { 4 };
    let gap = |r: &&Vec<char>| at[first] >= least && filled(r, at[first]) && (1..=least).all(|k| !filled(r, at[first] - k));
    if rows.iter().filter(gap).count() * 2 <= rows.len() {
        return None;
    }
    at[..first].copy_from_slice(&names[..first]);
    if at.len() < n {
        // the empty one: as wide a step as the one before, when the names are
        let k = at.len();
        let even = names[k] - names[k - 1] == names[k - 1] - names[k - 2];
        at.push(if even { 2 * at[k - 1] - at[k - 2] } else { names[k] });
    }
    Some(at)
}

fn named_columns(table: &[&str], d: &Delimiter) -> Option<Vec<usize>> {
    // a value too wide for its column pushes the rest of its row out of
    // theirs: the columns are then those of the other rows
    columns_of(table, d).or_else(|| {
        let (kept, out) = unpushed(table)?;
        let positions = columns_of(&kept, d)?;
        out.iter().all(|l| pushed(l, &positions)).then_some(positions)
    })
}

/// The table without the rows that have a word across where the others have
/// none, and those rows, when they are one in four or fewer.  Between two
/// columns is where the header has nothing written and no more rows than
/// that have.
fn unpushed<'a>(table: &[&'a str]) -> Option<(Vec<&'a str>, Vec<&'a str>)> {
    let lines: Vec<Vec<char>> = table.iter().map(|l| l.trim_end_matches(is_py_space).chars().collect()).collect();
    let (head, rows) = lines.split_first()?;
    let filled = |l: &Vec<char>, i: usize| l.get(i).is_some_and(|&c| c != ' ');
    let open = |i: usize| !filled(head, i) && rows.iter().filter(|r| filled(r, i)).count() * 4 <= rows.len();
    let width = lines.iter().map(Vec::len).max().unwrap_or(0);
    let starts: Vec<usize> = (0..width).filter(|&i| !open(i) && (i == 0 || open(i - 1))).collect();
    let (out, kept): (Vec<_>, Vec<_>) = table.iter().enumerate().partition(|&(k, l)| k > 0 && across(l, &starts));
    let lines = |v: Vec<(usize, &&'a str)>| -> Vec<&'a str> { v.into_iter().map(|(_, &l)| l).collect() };
    (!out.is_empty() && out.len() * 4 <= rows.len()).then(|| (lines(kept), lines(out)))
}

/// Whether values too wide for their columns have pushed what follows them
/// in the row right, one space after each: such a value is one word that
/// starts where its column does, and without the part of each that runs
/// over, the row is laid out in the columns.
pub fn pushed(line: &str, positions: &[usize]) -> bool {
    let mut c: Vec<char> = line.trim_end_matches(is_py_space).chars().collect();
    let mut any = false;
    while let Some(k) = positions.iter().position(|&p| p > 0 && p < c.len() && c[p - 1] != ' ' && c[p] != ' ') {
        let (start, p) = (if k == 0 { return false } else { positions[k - 1] }, positions[k]);
        if c[start..p].contains(&' ') || start > 0 && c[start - 1] != ' ' {
            return false;
        }
        let end = (p..c.len()).find(|&j| c[j] == ' ').unwrap_or(c.len());
        c.drain(p - 1..end);
        any = true;
    }
    any && fits(positions, &c.iter().collect::<String>())
}

/// Whether the cell is a word in brackets that names the last column of a
/// header, set apart from the name before it: `(state)` in `netstat` on
/// macOS.  Not the end of a title: `Active Internet connections (servers)`.
/// `cell` is a slice of `line`.
fn bracketed_name(line: &str, cell: &str) -> bool {
    let cell = py_strip(cell);
    let word = cell.strip_prefix('(').and_then(|c| c.strip_suffix(')'));
    let at = (cell.as_ptr() as usize).wrapping_sub(line.as_ptr() as usize);
    word.is_some_and(|w| !w.is_empty() && w.chars().all(char::is_alphabetic))
        && line.get(..at).is_some_and(|l| l.ends_with("  ") && !py_strip(l).is_empty())
        && line.get(at + cell.len()..).is_some_and(|l| py_strip(l).is_empty())
}

fn columns_of(table: &[&str], d: &Delimiter) -> Option<Vec<usize>> {
    let positions = header_positions(table);
    let n = positions.len();
    // the first column may have no name, or marks for one (`||/` in `dpkg -l`)
    let named = |(i, c): (usize, &&str)| if i == 0 { c.is_empty() || mark(c) || heading(c, true) } else { !c.is_empty() && (heading(c, false) || bracketed_name(table[0], c)) };
    if n <= 2 || !split_by_positions(table[0], &positions).iter().enumerate().all(named) {
        return None;
    }
    let split = space_split;
    if matches!(d, Delimiter::DoubleSpace) && split(table[0], d).len() < 2 {
        // nothing in the header is two spaces apart: not this delimiter's
        return None;
    }
    // lines the delimiter splits alike, into as many cells as there are
    // columns or more, are a table without it: columns that would cut them
    // otherwise are not theirs (rows shorter than the header, two spaces
    // apart; numbers wider than their column in `vmstat`)
    let m = split(table[0], d).len();
    let alike = m >= n && table.iter().all(|l| split(l, d).len() == m);
    let agree = |l: &&str| split(l, d).iter().zip(split_by_positions(l, &positions)).all(|(a, b)| py_strip(a) == py_strip(b));
    (!alike || m == n && table.iter().all(agree)).then_some(positions)
}

fn space_split<'a>(l: &'a str, d: &Delimiter) -> Vec<&'a str> {
    match d {
        Delimiter::Space => split_aligned_row(l, 0),
        _ => split_double_space(l, 0),
    }
}

/// Marks in place of a name: no letter or digit in them.
fn mark(cell: &str) -> bool {
    !cell.chars().any(char::is_alphanumeric)
}

/// Whether every cell `d` splits the line into can name a column.
pub fn heading_line(line: &str, d: &Delimiter) -> bool {
    space_split(line, d).iter().enumerate().all(|(i, c)| heading(c, i == 0) || bracketed_name(line, c))
}

/// What a cell holds, as far as telling a row from a header needs.
#[derive(PartialEq, Debug)]
enum Kind {
    Empty,
    /// What could name a column.
    Word,
    /// Several words that could not.
    Text,
    /// Digits only: a count, or a year over a column.
    Whole,
    /// A value, by how it is written: `9:9` a time, `/` a path.
    Shape(String),
}

fn kind(cell: &str) -> Kind {
    let c = py_strip(cell);
    let Some(first) = c.chars().next() else { return Kind::Empty };
    let shape = |s: &str| Kind::Shape(s.to_string());
    let b = c.as_bytes();
    if b.iter().all(u8::is_ascii_digit) {
        return Kind::Whole;
    }
    // what `ls -l` starts a line with
    if (10..=11).contains(&b.len()) && b"-dlbcps".contains(&b[0]) && b[1..10].iter().all(|x| b"-rwxsStT".contains(x)) {
        return shape("mode");
    }
    // a commit, a checksum
    if b.len() >= 7 && b.iter().all(u8::is_ascii_hexdigit) && b.iter().any(u8::is_ascii_digit) {
        return shape("hex");
    }
    if heading(c, false) {
        return Kind::Word;
    }
    // what a line of `key: value` starts with
    if c.ends_with(':') && first.is_alphabetic() {
        return shape(":");
    }
    if c.contains(is_py_space) {
        return Kind::Text;
    }
    if matches!(first, '/' | '~') || c.starts_with("./") || c.starts_with("../") {
        return shape("/");
    }
    let signed = matches!(first, '-' | '+') && c[1..].starts_with(|x: char| x.is_ascii_digit());
    if first.is_ascii_digit() || signed {
        return Kind::Shape(outline(c.trim_start_matches(['-', '+']), false));
    }
    if first.is_alphabetic() {
        return Kind::Shape(outline(c, true));
    }
    // what it opens with, and whether letters or digits are in it: `(rw)`
    // is not `(12)`
    let letters = if c.chars().any(char::is_alphabetic) { "a" } else { "" };
    let digits = if c.chars().any(|x| x.is_ascii_digit()) { "9" } else { "" };
    Kind::Shape(format!("{first}{letters}{digits}"))
}

/// A value with its digits as one `9` and its letters as one `a`: `9:9`
/// for a time, `9a` for `4.0K`, `a:` for `MemTotal:`.  A number is one `9`
/// with its point; `loose` takes what a name is written with (`. _ - /`)
/// as its letters.
fn outline(c: &str, loose: bool) -> String {
    let mut out = String::new();
    for ch in c.chars() {
        let k = if loose && (ch.is_alphanumeric() || matches!(ch, '.' | '_' | '-' | '/')) || ch.is_alphabetic() {
            'a'
        } else if ch.is_ascii_digit() {
            '9'
        } else {
            ch
        };
        if !(matches!(k, 'a' | '9') && out.ends_with(k)) {
            out.push(k);
        }
    }
    while out.contains("9.9") {
        out = out.replace("9.9", "9");
    }
    out
}

/// Whether a column can hold both: words and text, or two numbers written
/// differently (a time and a year, two versions), but not a number and one
/// with letters in it (`1K-blocks` over sizes in digits).
fn akin(a: &Kind, b: &Kind) -> bool {
    let number = |k: &Kind| match k {
        Kind::Whole => Some(false),
        Kind::Shape(s) if s.starts_with('9') => Some(s.contains('a')),
        _ => None,
    };
    matches!((a, b), (Kind::Word | Kind::Text, Kind::Word | Kind::Text)) || number(a).is_some() && number(a) == number(b)
}

/// How many rows the first line is held against.
const ROWS_BELOW: usize = 30;

/// Whether the first line of a table is a row like those under it, and not
/// the names of its columns: `mount`, `du` and `ls -l` write no header.
///
/// It is a row when each of its cells is the kind of thing found under it
/// in its column ([`akin`]), and one of them tells: a value that names no column and
/// is written as a third of those under it are (a path, a time, a size),
/// or a word that every row has in that column (`on` in `mount`).
/// Between commas or tabs, where a header is the rule, the value has to be
/// the first cell.  A header has a name over a column of something else
/// (`PID` over numbers), and that settles it.
///
/// `first` is the line as `sp` splits it, and `sp` reads the rows.  A table
/// read by its header or drawn with borders has one.
pub fn first_is_a_row<'a>(sp: &Splitter, first: &[String], below: impl Iterator<Item = &'a str>) -> bool {
    if !(sp.delim.is_space() || matches!(sp.delim, Delimiter::Str(_))) || sp.aligned.is_some() || sp.bordered {
        return false;
    }
    let n = first.len();
    let rows: Vec<Vec<Cow<str>>> = below
        .filter(|l| !py_strip(l).is_empty())
        .take(ROWS_BELOW)
        .filter_map(|l| sp.split(l))
        .filter(|r| r.len() == n)
        .collect();
    if n < 2 || rows.len() < 2 {
        return false;
    }
    // the header over again, where files with the same one were joined
    if rows.iter().any(|r| r.iter().zip(first).all(|(a, b)| py_strip(a) == py_strip(b))) {
        return false;
    }
    let mut told = false;
    for (j, cell) in first.iter().enumerate() {
        let (f, k) = (py_strip(cell), kind(cell));
        let (mut like, mut near, mut same) = (0, 0, 0);
        for r in &rows {
            let v = kind(&r[j]);
            like += usize::from(v == k);
            near += usize::from(v == k || akin(&v, &k));
            same += usize::from(py_strip(&r[j]) == f);
        }
        if near == 0 {
            return false;
        }
        let value = match k {
            Kind::Shape(_) => true,
            Kind::Whole => j == 0,
            _ => false,
        };
        let constant = f.chars().count() > 1 && rows.len() >= 3 && same * 10 >= rows.len() * 9;
        told |= constant || value && like * 3 >= rows.len() && (j == 0 || sp.delim.is_space());
    }
    told
}

/// How many cells `d` splits the line into.
pub fn space_cells(line: &str, d: &Delimiter) -> usize {
    space_split(line, d).len()
}

/// Whether the first line of the sample is told from its rows as a header
/// is: no name twice, and no row with two of them as the values of their
/// own columns (one can be: `S` for sleeping under `S` in `top`), a row that
/// is the header over again aside.  A listing without a header (`ls -l`)
/// has a first row like any other.
pub fn names_apart(sample: &[&str], d: &Delimiter, columns: Option<&[usize]>) -> bool {
    let table = table_lines(sample);
    let cells = |l: &str| -> Vec<String> {
        let c = match columns {
            Some(p) => split_by_positions(l, p),
            None => space_split(l, d),
        };
        c.iter().map(|c| py_strip(c).to_string()).collect()
    };
    let Some(head) = table.first().map(|l| cells(l)) else { return false };
    let names: std::collections::HashSet<&String> = head.iter().filter(|c| !c.is_empty()).collect();
    let back = |l: &&str| {
        let row = cells(l);
        row != head && row.iter().zip(&head).filter(|(v, h)| !h.is_empty() && v == h).count() > 1
    };
    names.len() == head.iter().filter(|c| !c.is_empty()).count() && !table[1..].iter().any(back)
}

/// A table split on spaces whose first line names its columns, three or
/// more, and whose rows each have a cell for every one: how many, and
/// whether a row has more (the last column is then the rest of the line).
pub fn named_words(sample: &[&str], d: &Delimiter) -> Option<(usize, bool)> {
    if !d.is_space() {
        return None;
    }
    let table = table_lines(sample);
    let n = space_cells(table.first()?, d);
    if n < 3 || table.len() < 2 || !heading_line(table[0], d) {
        return None;
    }
    let mut widths = table[1..].iter().map(|l| space_cells(l, d));
    widths.clone().all(|w| w >= n).then(|| (n, widths.any(|w| w > n)))
}

/// What to call the delimiter of a table that is cut where its columns
/// start, and so by neither: two spaces when they split the header into its
/// names, else one.  What was inferred depends on the rows looked at.
pub fn aligned_delimiter(sample: &[&str], columns: &[usize]) -> Delimiter {
    let table = table_lines(sample);
    let head = table.first().copied().unwrap_or("");
    if split_double_space(head, 0) == split_by_positions(head, columns) { Delimiter::DoubleSpace } else { Delimiter::Space }
}

/// `d` as it was inferred, or what to call it if the table is cut where its
/// columns start.
pub fn named_by_header(sample: &[&str], d: Delimiter) -> Delimiter {
    match (aligned_columns(sample, &d), detect_space_splitting_strategy(sample, &d).0) {
        (Some(at), Some(_)) => aligned_delimiter(sample, &at),
        _ => d,
    }
}

/// How to split an aligned table whose first line names every column: by
/// where the columns start when splitting at the spaces gives other cells (a
/// cell of several words, or one left empty), else at the spaces with the
/// last column taking the rest, which a later and wider row does not break.
fn by_header(sample: &[&str], d: &Delimiter) -> Option<(Option<Vec<usize>>, usize)> {
    let positions = aligned_columns(sample, d)?;
    let table = table_lines(sample);
    let n = positions.len();
    // a row pushed out of the columns says nothing of how the others split
    let same = table.iter().filter(|l| !across(l, &positions)).all(|l| {
        let c = split_by_positions(l, &positions);
        let w = match d {
            Delimiter::Space => split_aligned_row(l, n),
            _ => split_double_space(l, n),
        };
        w.len() == c.len() && w.iter().zip(&c).all(|(a, b)| py_strip(a) == py_strip(b))
    });
    Some(if same { (None, n) } else { (Some(positions), 0) })
}

/// How long the lines of a table are: the length that three in four of the
/// lines reach.  The longest says little, as one command line in `ps -ef`
/// can be a hundred times the others, and next to it the header is short.
fn usual_length(lines: &[&str]) -> usize {
    let mut lengths: Vec<usize> = lines
        .iter()
        .filter(|l| !py_strip(l).is_empty())
        .map(|l| l.trim_end_matches(is_py_space).chars().count())
        .collect();
    lengths.sort_unstable();
    lengths.get(lengths.len() / 4).copied().unwrap_or(0)
}

/// `find_preamble_end`: the lines above a table are those less than half as
/// long as its lines.
pub fn find_preamble_end(lines: &[&str]) -> usize {
    let max_len = usual_length(lines);
    let mut end = 0;
    for (i, l) in lines.iter().enumerate() {
        if !py_strip(l).is_empty() && (l.chars().count() as f64) < max_len as f64 * 0.5 {
            end = i + 1;
        } else {
            break;
        }
    }
    end
}

/// `flatten_json_lines`: pretty-printed JSON (an object or an array of
/// objects) becomes one object per line; JSON lines are left alone.
pub fn flatten_json_lines(lines: &[String]) -> Option<Vec<String>> {
    let first = lines.iter().map(|l| py_strip(l)).find(|l| !l.is_empty())?;
    let cand = first.trim_end_matches(',');
    if cand.starts_with('{') && crate::pyfmt::json_loads(cand).is_ok() {
        return None;
    }
    if first != "{" && first != "[" {
        return None;
    }
    let joined = lines.join("\n");
    match crate::pyfmt::json_loads(&joined).ok()? {
        v @ Value::Object(_) => Some(vec![crate::pyfmt::py_json_dumps(&v)]),
        Value::Array(a) => Some(a.iter().map(crate::pyfmt::py_json_dumps).collect()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn infer(lines: &[&str]) -> String {
        infer_delimiter(lines).label()
    }

    #[test]
    fn infers_common_delimiters() {
        assert_eq!(infer(&["a,b,c", "1,2,3", "4,5,6"]), ",");
        assert_eq!(infer(&["a\tb\tc", "1\t2\t3"]), "\\t");
        assert_eq!(infer(&["a|b|c", "1|2|3"]), "|");
        assert_eq!(infer(&[r#"{"a":1}"#, r#"{"a":2}"#]), "json");
        assert_eq!(infer(&["hello world this is prose", "no table here"]), "raw");
    }

    #[test]
    fn double_space_keeps_single_spaces() {
        assert_eq!(split_double_space("NAME  LAST SEEN   AGE", 0), ["NAME", "LAST SEEN", "AGE"]);
        assert_eq!(split_double_space("  a  b", 0), ["a", "b"]);
        assert_eq!(split_double_space("a  b  c  d", 2), ["a", "b  c  d"]);
    }

    #[test]
    fn two_spaces_win_a_tie_when_they_are_meant() {
        let label = |l: &[&str]| infer_delimiter(l).display().to_string();
        assert_eq!(label(&["ab  cde  f"; 4]), Delimiter::DoubleSpace.display());
        assert_eq!(label(&["a  bcd  e", "abc  d  efg"]), Delimiter::DoubleSpace.display());
        assert_eq!(label(&["NAME   READY   AGE", "ab     1/1     3d"]), Delimiter::DoubleSpace.display());
        // a longer number would leave one space
        assert_eq!(label(&["abc    12   345", "abc   123    45"]), Delimiter::Space.display());
        assert_eq!(label(&["a b  c", "d e  f"]), Delimiter::Space.display());
    }

    #[test]
    fn splits_clean_cells() {
        let s = Splitter::new(Delimiter::Str(",".into()));
        let cells = s.split(" a , b\t,c ").unwrap();
        assert_eq!(cells, ["a", "b", "c"]);
        let j = Splitter::new(Delimiter::Json);
        let cells = j.split(r#"{"x": 1.50, "y": {"z": [1]}, "n": null}"#).unwrap();
        assert_eq!(cells, ["1.5", r#"{"z": [1]}"#, "None"]);
    }

    /// Every way to split a line, with the lines that are easy to get wrong.
    #[test]
    fn each_delimiter_splits() {
        let named = r"(?P<a>\w+)=(?P<b>\w*)(?:;(.*))?";
        for (d, line, want) in [
            (",", "a,b,c", &["a", "b", "c"][..]),
            (",", "a,,", &["a", "", ""]),
            (",", "", &[""]),
            (",", r#"1,"x, y","say ""hi""""#, &["1", "x, y", r#"say "hi""#]),
            (",", r#"1,"",3"#, &["1", "", "3"]),
            ("comma", "a,b", &["a", "b"]),
            ("\t", "a b\t\tc", &["a b", "", "c"]),
            ("tab", "a\tb", &["a", "b"]),
            ("|", "a | b |", &["a", "b", ""]),
            ("|", r#""a|b""#, &["\"a", "b\""]),
            ("pipe", "a|b", &["a", "b"]),
            (";", "1,5;2,5", &["1,5", "2,5"]),
            ("::", "a::b:c", &["a", "b:c"]),
            (" ", "  a   b c  ", &["a", "b", "c"]),
            (" ", "a\tb", &["a", "b"]),
            (" ", "", &[]),
            ("  ", "a b   c  d e", &["a b", "c", "d e"]),
            ("  ", "   a  b  ", &["a", "b"]),
            ("  ", "é ü  日本  x", &["é ü", "日本", "x"]),
            ("raw", "  a,b  c ", &["  a,b  c "]),
            ("raw", "ab\tc", &["ab      c"]),
            ("raw", "", &[""]),
            ("json", r#"{"a": "x, y", "b": true, "c": 2}"#, &["x, y", "True", "2"]),
            ("json", "{}", &[]),
            (named, "k=v;rest of it", &["k", "v", "rest of it"]),
            // a group that took no part is an empty cell
            (named, "k=", &["k", "", ""]),
        ] {
            let s = Splitter::new(Delimiter::from_name(d).unwrap());
            assert_eq!(s.split(line).unwrap(), want, "{d:?} on {line:?}");
        }
        for (d, line) in [("json", "[1, 2]"), ("json", "3"), ("json", r#"{"a": "#), ("json", ""), (named, "nothing"), (named, " k=v")] {
            let s = Splitter::new(Delimiter::from_name(d).unwrap());
            assert!(s.split(line).is_none(), "{d:?} does not read {line:?}");
        }
        assert_eq!(Delimiter::from_name(named).unwrap().regex_names().unwrap(), ["a", "b", "3"]);
        assert!(Delimiter::from_name("(?P<a>").is_err());
    }

    /// The last column keeps its spaces, and columns found by where they
    /// start may be empty.
    #[test]
    fn space_layouts_split() {
        let mut s = Splitter::new(Delimiter::Space);
        s.max_fields = 3;
        assert_eq!(s.split("1 zsh  -l  x y").unwrap(), ["1", "zsh", "-l  x y"]);
        assert_eq!(s.split("1 zsh").unwrap(), ["1", "zsh"]);
        let mut s = Splitter::new(Delimiter::DoubleSpace);
        s.max_fields = 2;
        assert_eq!(s.split("a b  c d  e").unwrap(), ["a b", "c d  e"]);
        s.column_positions = Some(vec![0, 5, 9]);
        assert_eq!(s.split("ab   cd  ef gh").unwrap(), ["ab", "cd", "ef gh"]);
        assert_eq!(s.split("ab       ef").unwrap(), ["ab", "", "ef"]);
        assert_eq!(s.split("ab").unwrap(), ["ab", "", ""]);
        assert_eq!(s.split("日本   cd  é").unwrap(), ["日本", "cd", "é"]);
    }

    #[test]
    fn a_value_too_wide_for_its_column_is_kept_whole() {
        // NAME 0, STATUS 10, NOTE 20, AGE 34; no column written to the right
        let at = [0, 10, 20, 34];
        let left = [(0, false); 4];
        assert!(!across("web-1     Running   first boot    10d", &at));
        assert_eq!(place("a-long-name-25 Running   boot          10d", &at, &left), ["a-long-name-25", "Running", "boot", "10d"]);
        // pushed right, past an empty cell and through a value of two words
        assert_eq!(place("web-20    Terminating               10d", &at, &left), ["web-20", "Terminating", "", "10d"]);
        assert_eq!(place("a-long-name-25 Running   first boot    10d", &at, &left), ["a-long-name-25", "Running", "first boot", "10d"]);
        // the rest of the row where it would have been anyway
        assert_eq!(place("web-20    Terminating             10d", &at, &left), ["web-20", "Terminating", "", "10d"]);
        // two of them in one row
        assert_eq!(place("a-long-name-25 Terminating first boot    10d", &at, &left), ["a-long-name-25", "Terminating", "first boot", "10d"]);
        // é is one character
        assert_eq!(place("wéb-20    Terminating               10d", &at, &left), ["wéb-20", "Terminating", "", "10d"]);

        // NAME 0, RM 7, SIZE 12, TYPE 17, MOUNT 22: sizes end at 16
        let sample = ["NAME   RM   SIZE TYPE MOUNT", "sda     0    10G disk", "sdb     1    20G part /mnt/a b", "sdc     0     8G part /"];
        let at = vec![0, 7, 12, 17, 22];
        let right = right_edges(&sample, &at);
        // (`disk` and `part` end with `TYPE` and start with it: either way)
        assert_eq!(right, [(0, false), (9, true), (16, true), (21, false), (0, false)]);
        // a size wider than those sampled is the size, not half of the cell before it
        assert_eq!(place("sdd     0 931.5G disk", &at, &right), ["sdd", "0", "931.5G", "disk", ""]);
        // (five words in five columns, and not one in each)
        assert_eq!(place("sdd       931.5G part /mnt/a b", &at, &right), ["sdd", "", "931.5G", "part", "/mnt/a b"]);
        // sizes all as wide as their name: one wider is the size when the cell before it is filled
        let unsure = [(0, false), (9, true), (16, false), (0, false), (0, false)];
        assert_eq!(place("sdd     0 931.5G part /mnt/a b", &at, &unsure), ["sdd", "0", "931.5G", "part", "/mnt/a b"]);
        // the splitter does so for a row with a word across a column, and cuts the others as before
        let mut s = Splitter::new(Delimiter::Space);
        s.column_positions = Some(at.clone());
        s.measure(&sample);
        let cells = |l: &str| s.split(l).unwrap().into_iter().map(Cow::into_owned).collect::<Vec<_>>();
        assert_eq!(cells("sdd     0 931.5G part /mnt/a b"), ["sdd", "0", "931.5G", "part", "/mnt/a b"]);
        assert_eq!(cells("sde     0    10G part /mnt/a b"), ["sde", "0", "10G", "part", "/mnt/a b"]);
    }

    /// A row with a value too wide among the lines looked at is told from
    /// a line of some other kind, and the columns are those of the rest.
    #[test]
    fn a_pushed_row_is_left_out_of_finding_the_columns() {
        let head = "Proto Recv-Q Send-Q Local Address           Foreign Address         State";
        let row = "tcp        0      0 127.0.0.1:8001          0.0.0.0:*               LISTEN";
        let quiet = "udp        0      0 127.0.0.2:5002          0.0.0.0:*";
        let one = "tcp6       0      0 2001:db8:85a3::8a2e:370:7334:8443 :::*                    LISTEN";
        let two = "tcp6       0      0 2001:db8:85a3::8a2e:370:7334:8443 2001:db8:85a3::8a2e:370:7335:51234 ESTABLISHED";
        let at = vec![0, 6, 13, 20, 44, 68];
        let sample = [head, row, quiet, one, row, quiet, row, two, row];
        assert_eq!(aligned_columns(&sample, &Delimiter::Space), Some(at.clone()));
        assert!(matches!(infer_delimiter(&sample), Delimiter::Space));
        assert!(pushed(one, &at) && pushed(two, &at));
        // not a row that is in its columns
        assert!(!pushed(row, &at) && !pushed(quiet, &at));
        // a word that starts further on than its column is no value too wide
        // for it: the header is not a row pushed out of the title's columns
        let title = "Active Internet connections (only servers)";
        assert!(!pushed(head, &[0, 7, 16, 44, 68]));
        let titled = [title, head, row, quiet, one, row, quiet, row, row];
        assert_eq!(aligned_columns(&titled, &Delimiter::Space), None);
        assert!(matches!(infer_delimiter(&titled), Delimiter::Raw));
        // the rows pushed are those with a word where the others have none
        assert_eq!(unpushed(&sample).map(|(_, out)| out), Some(vec![one, two]));
        assert_eq!(unpushed(&[head, row, quiet, row]), None);
    }

    #[test]
    fn columns_are_found_by_where_they_start() {
        assert_eq!(detect_column_positions(&["ab  cd  e", "a   c   ef"]), [0, 4, 8]);
        // an empty cell does not hide its column
        assert_eq!(detect_column_positions(&["ab  cd  e", "a       e", "a   c   e"]), [0, 4, 8]);
        assert!(detect_column_positions(&["", "  "]).is_empty());
        assert!(detect_column_positions(&[]).is_empty());
    }

    #[test]
    fn the_header_is_the_first_line_like_the_others() {
        let comma = Delimiter::Str(",".into());
        assert_eq!(find_header_index(&["a,b,c", "1,2,3"], &comma, 0), 0);
        assert_eq!(find_header_index(&["title", "", "x,y", "a,b,c", "1,2,3", "4,5,6"], &comma, 0), 3);
        assert_eq!(find_header_index(&["no", "table"], &comma, 0), 0);
        // a name with a space in it, or one missing, is still the header
        assert_eq!(find_header_index(&["a b", "1 2 3", "4 5 6"], &Delimiter::Space, 0), 0);
        assert_eq!(find_header_index(&[], &comma, 0), 0);
        // of two counts as common the smaller is the usual one
        assert_eq!(consensus(&[3, 2, 2, 3]), 2);
        assert_eq!(consensus(&[]), 0);
    }
}
