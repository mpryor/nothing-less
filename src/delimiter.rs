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
    /// `re.match` from the line start; every group is a cell.  `re` is
    /// the pattern anchored at the start, as re.match reads it.
    Regex { pattern: String, re: Box<Regex> },
}

impl Delimiter {
    pub fn from_name(s: &str) -> anyhow::Result<Delimiter> {
        Ok(match s {
            " " | "space" => Delimiter::Space,
            "  " | "space+" => Delimiter::DoubleSpace,
            "raw" => Delimiter::Raw,
            "json" => Delimiter::Json,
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
            Delimiter::Regex { pattern, .. } => format!("regex({pattern})"),
        }
    }

    pub fn regex(pattern: &str) -> anyhow::Result<Delimiter> {
        let re = Regex::new(&format!("^(?:{})", to_rust_regex(pattern)))?;
        Ok(Delimiter::Regex { pattern: pattern.to_string(), re: Box::new(re) })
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
    if !s.contains('"') {
        return s.split(',').map(Cow::Borrowed).collect();
    }
    crate::pyfmt::py_csv_row_cow(s)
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
}

impl Splitter {
    pub fn new(delim: Delimiter) -> Self {
        Splitter { delim, column_positions: None, max_fields: 0 }
    }

    /// The cells of one line, cleaned as split_line cleans them: tabs
    /// widened to two spaces, then stripped (raw keeps the line).
    /// `None` when the line does not parse (bad JSON, regex no match).
    pub fn split<'a>(&self, line: &'a str) -> Option<Vec<Cow<'a, str>>> {
        let raw: Vec<Cow<'a, str>> = match &self.delim {
            d if d.is_space() && self.column_positions.as_ref().is_some_and(|p| !p.is_empty()) => {
                split_by_positions(line, self.column_positions.as_ref().unwrap())
                    .into_iter()
                    .map(Cow::Borrowed)
                    .collect()
            }
            Delimiter::Space => split_aligned_row(line, self.max_fields)
                .into_iter()
                .map(Cow::Borrowed)
                .collect(),
            Delimiter::DoubleSpace => split_double_space(line, self.max_fields)
                .into_iter()
                .map(Cow::Borrowed)
                .collect(),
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
            Delimiter::Regex { re, .. } => {
                let caps = re.captures(line).ok()??;
                (1..caps.len())
                    .map(|i| Cow::Borrowed(caps.get(i).map(|m| m.as_str()).unwrap_or("")))
                    .collect()
            }
            Delimiter::Str(s) => line.split(s.as_str()).map(Cow::Borrowed).collect(),
        };
        Some(raw.into_iter().map(clean_cell).collect())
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
    if scores[5] > 0.0 && aligned_words(sample) > consensus(&field_counts[5]) {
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

    // `a | b | c`: the spaces only stand around the pipes
    if scores[2] > 0.0 && sample.iter().filter(|l| !py_strip(l).is_empty()).all(|l| l.contains(" | ")) {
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

    let best = scores.iter().cloned().fold(0.0, f64::max);
    if best <= 0.0 {
        return Delimiter::Raw;
    }
    let di = scores.iter().position(|&s| s == best).unwrap();
    match DELIMS[di] {
        " " => Delimiter::Space,
        "  " => Delimiter::DoubleSpace,
        s => Delimiter::Str(s.into()),
    }
}

/// How many words the first line has, when each stands right above a word of
/// every other line, starting or ending where that does; else 0.
fn aligned_words(sample: &[&str]) -> usize {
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
    let aligned = |(i, h): (usize, &(usize, usize))| {
        rows.iter().all(|r| r.get(i).is_some_and(|w| w.0 == h.0)) || rows.iter().all(|r| r.get(i).is_some_and(|w| w.1 == h.1))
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
            // a header that names a column in two words (`Date Modified`
            // over `18 Dec 17:53`) has more words than there are columns and
            // fewer than the rows: only where the columns start says which
            // words go together
            let named_in_words = first > expected
                && long.first().is_some_and(|l| {
                    let cells = split_by_positions(l, &positions);
                    cells.iter().enumerate().all(|(i, c)| crate::logformats::is_column_name(c, i == 0))
                });
            if pos_consistent && !has_empty_header && (header_overflow || named_in_words) {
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

/// `find_preamble_end`
pub fn find_preamble_end(lines: &[&str]) -> usize {
    let max_len = lines
        .iter()
        .filter(|l| !py_strip(l).is_empty())
        .map(|l| l.chars().count())
        .max()
        .unwrap_or(0);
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
