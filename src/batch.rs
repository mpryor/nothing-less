//! Headless batch mode: `nless --no-tui` or piped stdout with transforms
//! (nless/batch.py, spec/config-cli.md §3).

use std::borrow::Cow;
use std::io::{self, Read, Write};

use fancy_regex::Regex;
use rayon::prelude::*;

use crate::cli::Options;
use crate::delimiter::{
    Delimiter, Splitter, aligned_columns, detect_space_splitting_strategy, find_header_index, find_preamble_end,
    infer_delimiter, split_aligned_row, split_by_positions, split_double_space,
};
use crate::input::LineSplitter;
use crate::output::{self, Format};
use crate::pyfmt::py_strip;
use crate::types::{
    ColumnType, detect_datetime_format, infer_column_type, match_column_name, sort_key,
};

/// Column names with repeats renamed `name_2`, `name_3`, … (`_make_columns`).
pub fn dedup_names(names: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut seen: ahash::AHashMap<String, usize> = Default::default();
    names
        .into_iter()
        .map(|n| {
            let c = seen.entry(n.clone()).or_insert(0);
            *c += 1;
            if *c > 1 { format!("{n}_{c}") } else { n }
        })
        .collect()
}

/// Read everything as Python's `readlines()` does (newline left off), BOM dropped.
pub(crate) fn read_lines(opts: &Options) -> io::Result<Vec<String>> {
    let mut data = Vec::new();
    match &opts.filename {
        Some(f) if f != "-" => {
            std::fs::File::open(f)?.read_to_end(&mut data)?;
        }
        _ => {
            io::stdin().lock().read_to_end(&mut data)?;
        }
    }
    let mut out = Vec::new();
    if opts.filename.as_deref().is_some_and(|f| f != "-") {
        // open() reads with universal newlines: \n, \r\n and \r end lines
        let mut s = LineSplitter::new();
        s.feed(&data, &mut out);
        s.finish(&mut out);
    } else {
        // sys.stdin ends lines at \n only and keeps any \r
        let text = crate::input::decode_ignore(&data);
        let text = text.strip_prefix('\u{feff}').unwrap_or(&text);
        out = text.split_inclusive('\n').map(|l| l.strip_suffix('\n').unwrap_or(l).to_string()).collect();
    }
    Ok(out)
}

/// A fatal batch error: the message goes to stderr, exit code 1.
pub struct Fatal(pub String);

pub fn run(opts: &Options) -> Result<(), Fatal> {
    let lines = read_lines(opts).map_err(|e| Fatal(format!("nless: {e}")))?;
    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    let r = run_inner(opts, &lines, &mut out);
    match r {
        Err(Fatal(m)) if m == "broken pipe" => Ok(()),
        r => r,
    }
}

/// The lines the TUI has when it tells how a file is laid out: its first
/// batch, which is what one read of a file holds.
fn first_read<'s, 'a>(lines: &'s [&'a str]) -> &'s [&'a str] {
    let mut bytes = 0;
    let read = lines.iter().take_while(|l| {
        bytes += l.len() + 1;
        bytes <= 1 << 20
    });
    &lines[..read.count().max(1).min(lines.len())]
}

/// The lines the TUI looks at of those: some from the start, the middle and
/// the end.
fn first_lines<'a>(read: &[&'a str]) -> Vec<&'a str> {
    crate::ingest::sample_lines(read, crate::ingest::FIRST_BATCH_LINES)
}

/// The log format the TUI reads these lines by when it opens them
/// (`ingest::setup`, step 2), and its name.
fn log_format(inferred: &Delimiter, sample: &[&str]) -> Option<(Delimiter, Option<String>)> {
    use crate::ingest::LogDetection;
    let named = crate::delimiter::named_by_header(sample, inferred.clone());
    if !crate::ingest::may_be_a_log(&named) {
        return None;
    }
    match crate::logformats::on_load_detector(sample, &named) {
        LogDetection::Apply { pattern, name } => Delimiter::regex(&pattern).ok().map(|d| (d, name)),
        _ => None,
    }
}

fn echo(lines: &[String], w: &mut impl Write) -> Result<(), Fatal> {
    for l in lines {
        writeln!(w, "{l}").map_err(|_| Fatal("broken pipe".into()))?;
    }
    w.flush().map_err(|_| Fatal("broken pipe".into()))
}

pub fn run_inner(opts: &Options, lines: &[String], w: &mut impl Write) -> Result<(), Fatal> {
    if lines.is_empty() {
        return Ok(());
    }
    if opts.args.output_format == "raw" || opts.args.raw {
        return echo(lines, w);
    }
    // a JSON document over many lines (an array, pretty-printed objects)
    // becomes a line per object, as the TUI's reader regroups it
    let regrouped;
    let raw_lines = if matches!(opts.delimiter.as_deref(), None | Some("json"))
        && crate::input::looks_like_json(lines.iter().map(String::as_str))
        && crate::pyfmt::json_loads(&lines[0]).is_err()
    {
        let mut held = lines.to_vec();
        regrouped = crate::input::json_batch(&mut held, true).unwrap_or_else(|| lines.to_vec());
        &regrouped[..]
    } else {
        lines
    };
    let lines: Vec<&str> = raw_lines.iter().map(|l| crate::pyfmt::py_rstrip_chars(l, &['\n', '\r'])).collect();
    let lines = &lines[..];
    // --table: the lines from that table on, numbered as in the input
    let nth = opts.args.table.map_or(1, |n| n as usize);
    let (lines, above) = crate::ingest::nth_table(lines, nth).map_err(|has| {
        Fatal(format!("nless: --table {nth}: the input has {has} table{}", if has == 1 { "" } else { "s" }))
    })?;
    let read = first_read(lines);
    // (the lines of the first table, as the TUI tells its layout)
    let spaces = opts.delimiter.as_deref().is_none_or(|f| crate::ingest::parse_delimiter_input(f).is_ok_and(|d| d.is_space()));
    let read = if spaces { crate::ingest::first_table(read) } else { read };
    let mut sample = first_lines(read);
    let mut title = 0;
    let delim = match &opts.delimiter {
        Some(d) => Delimiter::from_name(d).map_err(|e| Fatal(format!("nless: bad delimiter {d:?}: {e}")))?,
        None => {
            let inferred = infer_delimiter(&sample);
            let d = match crate::ingest::table_below_title(&inferred, read) {
                Some((d, k)) => {
                    title = k;
                    sample = first_lines(&read[k..]);
                    d
                }
                None => inferred,
            };
            match log_format(&d, &sample) {
                Some((format, name)) => {
                    eprintln!("nless: detected log format: {}", name.as_deref().unwrap_or("auto-detected"));
                    format
                }
                None => d,
            }
        }
    };
    if matches!(delim, Delimiter::Raw) {
        return echo(raw_lines, w);
    }

    let (names, rows): (Vec<String>, Vec<Vec<String>>) = match &delim {
        Delimiter::Json => {
            let splitter = Splitter::new(Delimiter::Json);
            let mut names = None;
            let mut rows = vec![];
            for l in lines.iter().filter(|l| !l.is_empty()) {
                let Some(cells) = splitter.split(l) else { continue };
                if names.is_none() {
                    let v: serde_json::Value = crate::pyfmt::json_loads(l).unwrap_or_default();
                    if let Some(o) = v.as_object() {
                        names = Some(o.keys().cloned().collect::<Vec<_>>());
                    }
                }
                rows.push(cells.into_iter().map(Cow::into_owned).collect());
            }
            let Some(names) = names else { return Ok(()) };
            (dedup_names(names), rows)
        }
        _ => {
            // A regex names its columns by its groups; every line is data.
            let mut aligned = None;
            let (header_idx, header) = if let Some(n) = delim.regex_names() {
                (None, n)
            } else {
                let (positions, max_fields) = detect_space_splitting_strategy(&sample, &delim);
                aligned = aligned_columns(&sample, &delim);
                let idx = title + if aligned.is_some() {
                    0
                } else if positions.is_some() {
                    find_preamble_end(&read[title..])
                } else {
                    find_header_index(&read[title..], &delim, max_fields)
                };
                if idx > 0 && opts.delimiter.is_none() {
                    eprintln!("nless: {idx} line{} above the table left out", if idx == 1 { "" } else { "s" });
                }
                let hl = lines[idx];
                let cells: Vec<String> = if let Some(p) = &positions {
                    split_by_positions(hl, p).iter().map(|c| clean(c)).collect()
                } else if max_fields > 0 && delim.is_space() {
                    let parts = if matches!(delim, Delimiter::Space) {
                        split_aligned_row(hl, max_fields)
                    } else {
                        split_double_space(hl, max_fields)
                    };
                    parts.iter().map(|c| clean(c)).collect()
                } else {
                    let mut sp = Splitter::new(delim.clone());
                    sp.max_fields = 0;
                    sp.bordered = crate::delimiter::bordered(&sample, &delim);
                    sp.split(hl).unwrap_or_default().into_iter().map(Cow::into_owned).collect()
                };
                (Some((idx, positions)), cells)
            };
            let mut names = dedup_names(header.clone());
            let mut sp = Splitter::new(delim.clone());
            sp.max_fields = names.len();
            sp.aligned = aligned;
            sp.bordered = crate::delimiter::bordered(&sample, &delim);
            let mut start = match &header_idx {
                Some((idx, p)) => {
                    sp.column_positions = p.clone();
                    idx + 1
                }
                None => 0,
            };
            sp.measure(&sample);
            // a first line that is a row like the rest: the columns are numbered
            let row = |sp: &Splitter| match opts.header {
                Some(header) => !header,
                None => crate::delimiter::first_is_a_row(sp, &header, lines[start..].iter().copied()),
            };
            if header_idx.is_some() && row(&sp) {
                sp.headless = true;
                names = (1..=names.len()).map(|i| format!("col{i}")).collect();
                start -= 1;
            }
            let parsed: Vec<Result<Option<Vec<String>>, usize>> = lines[start.min(lines.len())..]
                .par_iter()
                .enumerate()
                .map(|(i, l)| {
                    if py_strip(l).is_empty() {
                        return Ok(None);
                    }
                    match sp.split(l) {
                        Some(c) if c.len() == names.len() => Ok(Some(c.into_iter().map(Cow::into_owned).collect())),
                        _ => Err(start + i + 1),
                    }
                })
                .collect();
            // a table read by its header ends at a blank line with something
            // under it that is not laid out as its rows are, or where
            // another table starts
            let end = match (&sp.aligned, &header_idx) {
                (Some(columns), Some((idx, _))) => crate::ingest::end_of_table(lines, *idx, columns),
                _ => None,
            };
            let ended = end.map(|e| e + 1);
            let (mut rows, mut left_out, mut first) = (Vec::with_capacity(parsed.len()), 0usize, 0usize);
            for (i, p) in parsed.into_iter().enumerate() {
                let p = match p {
                    Ok(Some(_)) if ended.is_some_and(|e| start + i + 1 >= e) => Err(start + i + 1),
                    p => p,
                };
                match p {
                    Ok(Some(r)) => rows.push(r),
                    Ok(None) => {}
                    Err(line) => {
                        left_out += 1;
                        if first == 0 {
                            first = line;
                        }
                    }
                }
            }
            let under = end.filter(|&e| matches!(crate::ingest::below(|k| lines[k], lines.len(), e, true), crate::ingest::Below::Table(_)));
            if let Some(e) = under {
                let n = lines[e..].iter().filter(|l| !py_strip(l).is_empty()).count();
                left_out -= n.min(left_out);
                eprintln!(
                    "nless: the table ends at line {}: the {n} line{} under it {} another table, left out (--table {} reads it)",
                    above + crate::ingest::last_line(|k| lines[k], e),
                    if n != 1 { "s" } else { "" },
                    if n != 1 { "are" } else { "is" },
                    nth + 1,
                );
            }
            if left_out > 0 {
                eprintln!(
                    "nless: {left_out} line{} left out: not {} column{} like the header (first: line {})",
                    if left_out != 1 { "s" } else { "" },
                    names.len(),
                    if names.len() != 1 { "s" } else { "" },
                    first + above,
                );
            }
            (names, rows)
        }
    };
    let rows = transform(opts, &names, rows)?;
    let (headers, rows) = visible(opts, &names, rows)?;
    output::write(w, &headers, &rows, Format::from_name(&opts.args.output_format))
        .map_err(|_| Fatal("broken pipe".into()))
}

fn clean(c: &str) -> String {
    py_strip(&c.replace('\t', "  ")).to_string()
}

/// Python's `repr()` of a string, for error messages.
pub fn py_repr(s: &str) -> String {
    let q = if s.contains('\'') && !s.contains('"') { '"' } else { '\'' };
    let mut out = String::from(q);
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c == q => {
                out.push('\\');
                out.push(c);
            }
            c if (c as u32) < 0x20 || c as u32 == 0x7f => out.push_str(&format!("\\x{:02x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push(q);
    out
}

fn transform(opts: &Options, names: &[String], mut rows: Vec<Vec<String>>) -> Result<Vec<Vec<String>>, Fatal> {
    let col = |name: &str| -> Result<usize, Fatal> {
        match match_column_name(name, names) {
            Some(m) => Ok(names.iter().position(|n| n == m).unwrap()),
            None => Err(Fatal(format!(
                "nless: no column named {} (columns: {})",
                py_repr(name),
                names.join(", ")
            ))),
        }
    };
    let mut filters = vec![];
    for f in &opts.filters {
        let idx = f.column.as_deref().map(col).transpose()?;
        let re = Regex::new(&format!("(?i){}", crate::delimiter::py_regex(&f.pattern)))
            .map_err(|e| Fatal(format!("nless: bad pattern {}: {e}", py_repr(&f.pattern))))?;
        filters.push((idx, re, f.exclude));
    }
    let keys: Vec<usize> = opts.unique_keys.iter().map(|k| col(k)).collect::<Result<_, _>>()?;
    let sort = opts.sort_by.as_ref().map(|(n, d)| col(n).map(|i| (i, *d))).transpose()?;

    if !filters.is_empty() {
        let keep: Vec<bool> = rows.par_iter().map(|r| {
            filters.iter().all(|(idx, re, exclude)| {
                let hit = |c: &String| re.is_match(c).unwrap_or(false);
                let m = match idx {
                    Some(i) => r.get(*i).is_some_and(hit),
                    None => r.iter().any(hit),
                };
                m != *exclude
            })
        }).collect();
        let mut it = keep.into_iter();
        rows.retain(|_| it.next().unwrap_or(false));
    }
    if !keys.is_empty() {
        let mut seen = ahash::AHashSet::new();
        rows.retain(|r| {
            let k: Vec<&str> = keys.iter().filter_map(|&i| r.get(i).map(String::as_str)).collect();
            seen.insert(k.join("\u{0}"))
        });
    }
    if let Some((i, desc)) = sort {
        let sample: Vec<&str> = rows.iter().take(100).filter_map(|r| r.get(i).map(String::as_str)).collect();
        let ty = infer_column_type(&sample, 0.8);
        let hint = if ty == ColumnType::Datetime { detect_datetime_format(&sample, 0.7) } else { None };
        let mut keyed: Vec<_> = rows
            .into_par_iter()
            .map(|r| (sort_key(r.get(i).map(String::as_str).unwrap_or(""), Some(ty), hint.as_ref()), r))
            .collect();
        // sorted(reverse=True) keeps equal keys in their first order.
        if desc {
            keyed.par_sort_by(|a, b| b.0.cmp(&a.0));
        } else {
            keyed.par_sort_by(|a, b| a.0.cmp(&b.0));
        }
        rows = keyed.into_iter().map(|(_, r)| r).collect();
    }
    if let Some(ft) = &opts.args.format_timestamp {
        if let Some((c, target)) = ft.split_once(" -> ") {
            let (c, target) = (py_strip(c), py_strip(target));
            if let Some(i) = names.iter().position(|n| n == c) {
                if !target.is_empty() && !rows.is_empty() {
                    let sample: Vec<&str> =
                        rows.iter().take(100).filter_map(|r| r.get(i).map(String::as_str)).collect();
                    let hint = detect_datetime_format(&sample, 0.7);
                    for r in rows.iter_mut() {
                        if let Some(v) = r.get_mut(i) {
                            *v = crate::timefmt::format_datetime_value(v, hint.as_ref(), target);
                        }
                    }
                }
            }
        }
    }
    Ok(rows)
}

fn visible(opts: &Options, names: &[String], rows: Vec<Vec<String>>) -> Result<(Vec<String>, Vec<Vec<String>>), Fatal> {
    let idx: Vec<usize> = match &opts.args.columns {
        Some(pat) => {
            let re = Regex::new(&format!("(?i){}", crate::delimiter::py_regex(pat)))
                .map_err(|e| Fatal(format!("nless: bad column pattern {}: {e}", py_repr(pat))))?;
            (0..names.len()).filter(|&i| re.is_match(&names[i]).unwrap_or(false)).collect()
        }
        None => (0..names.len()).collect(),
    };
    let headers = idx.iter().map(|&i| names[i].clone()).collect();
    let rows = rows
        .into_iter()
        .map(|r| idx.iter().map(|&i| r.get(i).cloned().unwrap_or_default()).collect())
        .collect();
    Ok((headers, rows))
}
