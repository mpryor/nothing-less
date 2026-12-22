//! Turning a stream's lines into a tab's table: delimiter inference, the
//! preamble, the header, CLI column names, skipped lines, the automatic
//! delimiter switch and `D` (spec/data-pipeline.md §3.6, §5, §6, §7, §12).
//!
//! Python keeps a list of the buffer's data lines (`raw_rows`).  Here the
//! lines live once in the stream's `Lines`, and a tab's table holds the
//! indexes of the lines it reads, in order (`Table::plan`).  Moving a line
//! between header, preamble and data is a change to that list only.

use std::borrow::Cow;

use crate::buffer::{Buffer, Column, Data, FAR_RIGHT, Filter, make_columns};
use crate::cli::Options;
use crate::delimiter::{
    Delimiter, Splitter, aligned_columns, detect_space_splitting_strategy,
    infer_delimiter, py_regex, split_aligned_row, split_by_positions, split_double_space,
};
use crate::pyfmt::py_strip;
use crate::store::{Lines, Table};
use crate::types::match_column_name;

/// Python infers from its first batch: 15 lines, or what came in 500 ms.
pub const FIRST_BATCH_LINES: usize = 15;
pub const FIRST_BATCH_SECS: f64 = 0.5;
/// `MAX_SKIPPED_LINES_SAMPLE`
pub const SKIPPED_SAMPLE: usize = 200;

/// A log-format detector: given the sample and the delimiter inferred from
/// it, the regex delimiter to use instead and
/// its name (None for an inferred pattern), or a hint for the user.
pub type LogDetector = fn(&[&str], &Delimiter) -> LogDetection;

pub enum LogDetection {
    None,
    Apply { pattern: String, name: Option<String> },
    /// Several formats fit and none is named: the user picks with `P`.
    Hint(usize),
}

/// Whether lines inferred to split so are looked at for a log format: raw
/// lines, and those that spaces or commas happen to split.
pub fn may_be_a_log(inferred: &Delimiter) -> bool {
    matches!(inferred, Delimiter::Raw | Delimiter::Space | Delimiter::DoubleSpace)
        || matches!(inferred, Delimiter::Str(s) if s == ",")
}

/// What a tab knows about how its lines split (Python's `DelimiterState`
/// plus `first_log_line`).
#[derive(Clone, Debug, Default)]
pub struct Parse {
    pub splitter: Option<Splitter>,
    /// The log format's name, shown in place of the pattern.
    pub name: Option<String>,
    pub inferred: bool,
    pub log_checked: bool,
    pub suggestion_shown: bool,
    pub mismatch_warned: bool,
    /// The line the column names came from.
    pub header: Option<u32>,
    /// What the user said of that line: a header (`true`) or a row; `None`
    /// leaves it to be found ([`without_header`]).
    pub header_given: Option<bool>,
    /// Lines before the header that were left out.
    pub preamble: Vec<u32>,
    /// The first stream line this tab reads.
    pub start: usize,
    /// The tab is named by the title over its table (a table under another
    /// one): the title is not a line left out to tell of.
    pub titled: bool,
    /// Rows from here on in the stream are history being read, not new.
    pub initial_load_done: bool,
    /// For a merged stream: drop a later source's repeated header.
    pub merged: bool,
}

/// What setting up a tab produced, for the app to show.
#[derive(Debug, Default)]
pub struct Notes {
    pub info: Vec<String>,
    pub warnings: Vec<String>,
    pub errors: Vec<String>,
    /// A message for the status bar flash.
    pub flash: Option<String>,
}

impl Parse {
    pub fn ready(&self) -> bool {
        self.splitter.is_some()
    }

    /// The first line of the stream that may be taken out of it
    /// ([`Data::drop_lines`]): the lines before it are what the tab was read
    /// from, its header and what was left out above it.  Where the first
    /// line is a row like the others (JSON, a table with no header) it may
    /// go too: the next one is as good to read the tab from again.
    pub fn head(&self) -> usize {
        let header = match (self.header, self.splitter.as_ref()) {
            (Some(h), Some(sp)) if no_header(sp) => h as usize,
            (Some(h), _) => h as usize + 1,
            (None, _) => 0,
        };
        let above = self.preamble.iter().map(|&i| i as usize + 1).max().unwrap_or(0);
        self.start.max(header).max(above)
    }

    /// Lines `lo..hi` were taken out of the stream, and the ones after
    /// them moved down.
    pub fn lines_dropped(&mut self, lo: usize, hi: usize) {
        let (l, h) = (lo as u32, hi as u32);
        // (a first row that went: the row now in its place)
        self.header = self.header.map(|x| crate::store::moved(x, l, h).unwrap_or(l));
        self.preamble = self.preamble.iter().filter_map(|&i| crate::store::moved(i, l, h)).collect();
        self.start = crate::store::moved_to(self.start, lo, hi);
    }

    pub fn delimiter(&self) -> Option<&Delimiter> {
        self.splitter.as_ref().map(|s| &s.delim)
    }

    /// How the status bar names the delimiter.
    pub fn label(&self) -> Option<String> {
        let d = self.delimiter()?;
        Some(self.name.clone().unwrap_or_else(|| d.display()))
    }

    pub fn raw_mode(&self) -> bool {
        matches!(self.delimiter(), Some(Delimiter::Raw))
    }
}

/// `_sample_lines`: the first, middle and last 5 of more than 15 lines.
pub fn sample_lines<'a>(lines: &[&'a str], max_total: usize) -> Vec<&'a str> {
    let n = lines.len();
    if n <= max_total {
        return lines.to_vec();
    }
    let chunk = max_total / 3;
    let mid = (n - chunk) / 2;
    let mut v = lines[..chunk].to_vec();
    v.extend_from_slice(&lines[mid..mid + chunk]);
    v.extend_from_slice(&lines[n - chunk..]);
    v
}

/// `_majority_sample`: the lines of the most common word count (the first
/// such group on a tie), at most `max_total`.
pub fn majority_sample<'a>(lines: &[&'a str], max_total: usize) -> Vec<&'a str> {
    if lines.len() <= 1 {
        return lines.iter().take(max_total).copied().collect();
    }
    let mut groups: Vec<(usize, Vec<&'a str>)> = vec![];
    for &l in lines {
        let wc = l.split_whitespace().count();
        match groups.iter_mut().find(|(k, _)| *k == wc) {
            Some((_, g)) => g.push(l),
            None => groups.push((wc, vec![l])),
        }
    }
    // max() keeps the first of equal maxima
    let mut best = 0;
    for (i, (_, g)) in groups.iter().enumerate() {
        if g.len() > groups[best].1.len() {
            best = i;
        }
    }
    groups.swap_remove(best).1.into_iter().take(max_total).collect()
}

/// `_parse_delimiter_input`: what `D` and `-d` accept.
pub fn parse_delimiter_input(value: &str) -> Result<Delimiter, String> {
    if !matches!(value, "raw" | "json" | "kv") {
        if let Ok(re) = regex_groups(value) {
            if re > 0 {
                return Delimiter::regex(value).map_err(|e| e.to_string());
            }
        }
    }
    Ok(match value {
        "\\t" => Delimiter::Str("\t".into()),
        // (whitespace written as a regex is no four characters to split at)
        "space" | " " | "\\s+" => Delimiter::Space,
        "space+" | "  " | "\\s{2,}" | "\\s\\s+" => Delimiter::DoubleSpace,
        "raw" => Delimiter::Raw,
        "json" => Delimiter::Json,
        "kv" => Delimiter::Kv,
        _ => Delimiter::Str(value.to_string()),
    })
}

fn regex_groups(p: &str) -> Result<usize, ()> {
    let re = fancy_regex::Regex::new(&py_regex(p)).map_err(|_| ())?;
    Ok(re.captures_len() - 1)
}

/// `_parse_first_line_columns` (§7.1).
pub fn first_line_columns(sp: &Splitter, line: &str) -> Vec<String> {
    if sp.headless {
        // the first line is a row: it gives the number of columns only
        let mut named = sp.clone();
        named.headless = false;
        return (1..=first_line_columns(&named, line).len()).map(|i| format!("col{i}")).collect();
    }
    let clean = |c: &str| py_strip(&c.replace('\t', "  ")).to_string();
    match &sp.delim {
        Delimiter::Raw => vec!["log".into()],
        Delimiter::Kv => sp.keys.to_vec(),
        d @ Delimiter::Regex { .. } => d.regex_names().unwrap_or_default(),
        Delimiter::Json => match crate::pyfmt::json_loads(line) {
            Ok(serde_json::Value::Object(o)) => o.keys().cloned().collect(),
            Ok(serde_json::Value::Array(a)) if !a.is_empty() => {
                (0..a.len()).map(|i| i.to_string()).collect()
            }
            _ => vec!["value".into()],
        },
        d if d.is_space() && sp.column_positions.as_ref().is_some_and(|p| !p.is_empty()) => {
            split_by_positions(line, sp.names_at.as_ref().or(sp.column_positions.as_ref()).unwrap())
                .iter()
                .map(|c| clean(c))
                .collect()
        }
        d if d.is_space() && sp.max_fields > 0 => {
            let parts = if matches!(d, Delimiter::Space) {
                split_aligned_row(line, sp.max_fields)
            } else {
                split_double_space(line, sp.max_fields)
            };
            parts.iter().map(|c| clean(c)).collect()
        }
        _ => {
            let mut s = sp.clone();
            s.max_fields = 0;
            s.split(line).unwrap_or_default().into_iter().map(Cow::into_owned).collect()
        }
    }
}

/// Lines the delimiter reads with no header line: every line is data.
pub fn headerless(d: &Delimiter) -> bool {
    matches!(d, Delimiter::Raw | Delimiter::Json | Delimiter::Kv | Delimiter::Regex { .. })
}

/// Whether every line the splitter reads is data: by its delimiter, or in
/// a table found to have no header ([`without_header`]).
pub fn no_header(sp: &Splitter) -> bool {
    sp.headless || headerless(&sp.delim)
}

/// Whether the line the names would come from is a row like those after it
/// ([`crate::delimiter::first_is_a_row`]).
pub fn without_header<'a>(sp: &Splitter, line: &str, below: impl Iterator<Item = &'a str>) -> bool {
    if headerless(&sp.delim) {
        return false;
    }
    let mut named = sp.clone();
    named.headless = false;
    let first = first_line_columns(&named, line);
    crate::delimiter::first_is_a_row(&data_splitter(named, first.len()), &first, below)
}

/// Whether the line is a row: as the user said of it, or as found.  Says so
/// when it was found.
fn first_line_is_a_row<'a>(
    given: Option<bool>,
    sp: &Splitter,
    line: &str,
    below: impl Iterator<Item = &'a str>,
    notes: &mut Notes,
) -> bool {
    match given {
        Some(header) => !header && !headerless(&sp.delim),
        None => {
            let row = without_header(sp, line, below);
            if row {
                notes.info.push(NO_HEADER.into());
            }
            row
        }
    }
}

/// What the tab says when its table has no header.
pub const NO_HEADER: &str = "No header found: the first line is a row, the columns are numbered";

/// The splitter that reads data lines once the names are known.
pub fn data_splitter(mut sp: Splitter, names: usize) -> Splitter {
    if sp.delim.is_space() && sp.column_positions.is_none() {
        // split_line caps space splits at the number of data columns
        sp.max_fields = names;
    }
    sp
}

/// Whether the first batch is in: enough lines, enough time, or the end.
pub fn first_batch_ready(lines: &Lines, start: usize, first_at: Option<f64>, now: f64, eof: bool) -> bool {
    let n = lines.len().saturating_sub(start);
    if n == 0 {
        return false;
    }
    eof || n >= FIRST_BATCH_LINES || first_at.is_some_and(|t| now - t >= FIRST_BATCH_SECS)
}

/// Set a tab up from its first batch (`_add_logs_inner` steps 1–4 and
/// `_parse_first_row`).  Returns the buffer; its table is added to `data`.
pub fn setup(
    data: &mut Data,
    p: &mut Parse,
    opts: Option<&Options>,
    forced: Option<&str>,
    detect: Option<LogDetector>,
    notes: &mut Notes,
) -> Result<Buffer, String> {
    let lines = &data.lines;
    let batch: Vec<&str> = (p.start..lines.len()).map(|i| lines.get(i)).collect();
    // (another delimiter that was asked for is not told by a table's lines)
    let spaces = forced.is_none_or(|f| parse_delimiter_input(f).is_ok_and(|d| d.is_space()));
    let batch = if spaces { first_table(&batch) } else { &batch[..] };
    let mut sample = sample_lines(batch, FIRST_BATCH_LINES);
    let mut title = 0;
    p.header_given = p.header_given.or(opts.and_then(|o| o.header));

    // 1. delimiter
    let mut sp = match forced {
        Some(d) => {
            p.inferred = false;
            Splitter::new(parse_delimiter_input(d)?)
        }
        None => {
            p.inferred = true;
            let mut d = infer_delimiter(&sample);
            if let Some((below, k)) = table_below_title(&d, batch) {
                (d, title) = (below, k);
                sample = sample_lines(&batch[k..], FIRST_BATCH_LINES);
            }
            Splitter::new(d)
        }
    };
    if matches!(sp.delim, Delimiter::Kv) {
        sp.keys = std::sync::Arc::new(crate::buffer::kv_keys(batch.iter().copied()));
    }
    // columns by where they start, or a last one that takes the rest: for
    // spaces that were asked for too, as `--no-tui` reads them
    (sp.column_positions, sp.max_fields) = detect_space_splitting_strategy(&sample, &sp.delim);
    sp.aligned = aligned_columns(&sample, &sp.delim);
    sp.names_at = crate::delimiter::names_at(&sample, &sp.delim);
    sp.measure(&sample);
    sp.bordered = crate::delimiter::bordered(&sample, &sp.delim);
    if let (true, Some(at), true) = (p.inferred, &sp.aligned, sp.column_positions.is_some()) {
        sp.delim = crate::delimiter::aligned_delimiter(&sample, at);
    }

    // 2. log formats
    if p.inferred && !p.log_checked && may_be_a_log(&sp.delim) {
        p.log_checked = true;
        if let Some(det) = detect {
            match det(&sample, &sp.delim) {
                LogDetection::Apply { pattern, name } => {
                    if let Ok(d) = Delimiter::regex(&pattern) {
                        sp = Splitter::new(d);
                        if !crate::app::demo() {
                            notes.info.push(match &name {
                                Some(name) => format!("Detected log format: {name}"),
                                // `P` lists it as the current one, where Enter names and saves it
                                None => "Columns guessed from the lines — press P to choose a format, or to name and save this one".into(),
                            });
                        }
                        p.name = name;
                    }
                }
                LogDetection::Hint(n) => {
                    notes.info.push(format!("{n} log formats detected — press P to choose"))
                }
                LogDetection::None => {}
            }
        }
    }

    // 3. preamble
    let mut first = p.start;
    if p.inferred && !headerless(&sp.delim) {
        let n = title + sp.header_index(&batch[title..]);
        p.preamble = (p.start..p.start + n).map(|i| i as u32).collect();
        first += n;
    }

    if title > 0 && !p.preamble.is_empty() && !(p.titled && p.preamble.len() == 1) {
        let n = p.preamble.len();
        let s = if n == 1 { "" } else { "s" };
        notes.info.push(format!("{n} line{s} above the table left out (press ~ to view)"));
    }

    // 4. the first row
    let header_line = data.lines.get(first).to_string();
    let below = batch.iter().skip(first - p.start + 1).copied();
    sp.headless = first_line_is_a_row(p.header_given, &sp, &header_line, below, notes);
    let names = first_line_columns(&sp, &header_line);
    p.header = Some(first as u32);
    let data_from = if no_header(&sp) { first } else { first + 1 };
    let sp = data_splitter(sp, names.len());
    let mut table = Table::with_plan(sp.clone(), names.len(), vec![], data_from);
    table.header = p.header.filter(|_| !p.merged);
    if p.merged && !sp.headless {
        table.repeat_header = Some(header_line);
    }
    p.splitter = Some(sp);
    data.tables.push(table);
    let mut buf = Buffer::new(data.tables.len() - 1, make_columns(&names));
    buf.add_metadata_columns(p.merged);
    if let Some(o) = opts {
        apply_cli(&mut buf, o, notes);
    }
    Ok(buf)
}

/// `_resolve_cli_column_names`, then the unique keys, `-c`, `-w`, `-F`.
pub fn apply_cli(buf: &mut Buffer, o: &Options, notes: &mut Notes) {
    let names = buf.names();
    let shown: Vec<String> =
        buf.columns.iter().filter(|c| !c.hidden).map(|c| c.name.clone()).collect();
    let mut missing: Vec<String> = vec![];
    let mut resolve = |name: &str| -> Option<String> {
        let m = match_column_name(name, &names).map(str::to_string);
        if m.is_none() && !missing.iter().any(|x| x == name) {
            missing.push(name.to_string());
        }
        m
    };
    for f in &o.filters {
        let col = f.column.as_ref().map(|c| resolve(c).unwrap_or_else(|| c.clone()));
        if let Ok(f) = Filter::regex(col, &f.pattern, f.exclude) {
            buf.filters.push(f);
        }
    }
    let keys: Vec<String> = o.unique_keys.iter().filter_map(|k| resolve(k)).collect();
    let sort = o.sort_by.as_ref().and_then(|(c, desc)| {
        if c == crate::buffer::COUNT && !keys.is_empty() {
            Some((c.clone(), *desc))
        } else {
            resolve(c).map(|c| (c, *desc))
        }
    });
    for name in &missing {
        notes.errors.push(format!("No column named {} (columns: {})", crate::batch::py_repr(name), shown.join(", ")));
    }
    for k in &keys {
        buf.toggle_unique(k);
    }
    // Python adds every key to the set before marking each, so no key
    // hides a later one.
    buf.show_keys();
    // The initial load is new data: it shows the columns grouping hid.
    buf.reveal_pivot_hidden();
    buf.sort = sort;
    if let Some(spec) = &o.args.columns {
        apply_column_filter(&mut buf.columns, spec);
    }
    if let Some(w) = &o.args.time_window {
        buf.set_initial_window(w);
    }
    if let Some(spec) = &o.args.format_timestamp {
        if let Some((c, f)) = spec.split_once(" -> ") {
            let (c, f) = (py_strip(c), py_strip(f));
            if !f.is_empty() {
                if let Some(col) = buf.columns.iter_mut().find(|x| x.name == c && x.display_fmt.is_none()) {
                    col.display_fmt = Some(f.to_string());
                    col.invalidate();
                }
            }
        }
    }
}

/// `_apply_initial_column_filter` (`-c`).
pub fn apply_column_filter(columns: &mut [Column], spec: &str) {
    let regexes: Vec<Option<fancy_regex::Regex>> = spec
        .split('|')
        .map(|n| fancy_regex::Regex::new(&format!("(?i){}", py_regex(py_strip(n)))).ok())
        .collect();
    for col in columns.iter_mut() {
        if col.is_metadata() || col.pinned {
            continue;
        }
        let hit = regexes
            .iter()
            .position(|r| r.as_ref().is_some_and(|r| r.is_match(&col.name).unwrap_or(false)));
        match hit {
            Some(i) => {
                col.hidden = false;
                col.render = i;
            }
            None => {
                col.hidden = true;
                col.render = FAR_RIGHT;
            }
        }
    }
}

/// Lines a table left out, how many, and up to 200 of them.
pub fn skipped<'a>(data: &'a Data, table: usize) -> (usize, Vec<&'a str>) {
    let t = &data.tables[table];
    let n = t.rejected.len();
    let sample = t.rejected.iter().take(SKIPPED_SAMPLE).map(|(i, _)| data.lines.get(*i as usize)).collect();
    (n, sample)
}

// ── tables one under another ────────────────────────────────────────

/// How lines read that start with a table naming its columns: the lines
/// above its header, the delimiter, and where its columns start.  As
/// [`setup`] reads them.
///
/// Where the lines do not read as one table, or as one further down, those
/// above the next title over a header may: a short table with another close
/// under it.
pub fn headed_table(lines: &[&str]) -> Option<(usize, Delimiter, Vec<usize>)> {
    let whole = one_headed_table(lines);
    match (&whole, next_title(lines)) {
        (Some((title, ..)), Some(k)) if *title < k => whole,
        (_, Some(k)) => one_headed_table(&lines[..k]).or(whole),
        _ => whole,
    }
}

/// The next title over a header, under a title, a header and a row or more;
/// or the last line, when it reads as a title and what is under it is not in.
fn next_title(lines: &[&str]) -> Option<usize> {
    let n = lines.len().min(FIRST_BATCH_LINES);
    (3..n).find(|&k| match lines[..n].get(k + 1) {
        Some(header) => titled_header(lines[k], header),
        None => title_words(lines[k]) && !lines[k].split_whitespace().any(|w| w.chars().all(|c| c.is_ascii_digit())),
    })
}

/// Whether the line is two words or more, one space apart.
fn title_words(line: &str) -> bool {
    let t = py_strip(line);
    !t.contains("  ") && crate::delimiter::space_cells(t, &Delimiter::Space) >= 2
}

fn one_headed_table(lines: &[&str]) -> Option<(usize, Delimiter, Vec<usize>)> {
    let d = infer_delimiter(&sample_lines(lines, FIRST_BATCH_LINES));
    let (d, title) = table_below_title(&d, lines).unwrap_or((d, 0));
    let columns = aligned_columns(&sample_lines(&lines[title..], FIRST_BATCH_LINES), &d)?;
    Some((title, d, columns))
}

/// How many of the lines, from the first on, are tables without a row: a
/// title and a header, with the title of another table right under them
/// (`Active Multipath Internet connections` in `netstat -an` on macOS), or
/// nothing (`ended`: the last of the lines is the last of the input).
fn empty_tables(lines: &[&str], ended: bool) -> usize {
    let mut at = 0;
    while let [title, header, rest @ ..] = &lines[at..] {
        let over = match rest.iter().all(|l| py_strip(l).is_empty()) {
            true => ended,
            false => empty_tables(rest, ended) > 0 || headed_table(rest).is_some_and(|(t, ..)| t == 1),
        };
        if !titled_header(title, header) || !over {
            break;
        }
        at += 2;
    }
    at
}

/// What a line of a table that does not fit its columns says of the lines
/// from it on.
#[derive(Debug, PartialEq)]
pub enum Under {
    /// Not enough of them are in to tell.
    Wait,
    /// Rows of the table, however they are written.
    No,
    /// Another table, which starts at this line.
    At(usize),
}

/// Lines of one table that are looked at closely for the start of another
/// ([`table_under`]), at most: rows of words that are pushed out of their
/// columns line after line each read as a header could.
pub const TABLE_CHECKS: u32 = 1000;

/// Whether another table starts where a line of an aligned table has a word
/// across the start of one of its columns (`suspect`): a title that is no
/// row of this table, and under it a header of other names with rows in
/// columns of their own.  The line is the title, or the header (the title
/// is above it), or the first row (the header fits these columns by chance).
///
/// The lines looked at are the [`FIRST_BATCH_LINES`] from there on, so that
/// the answer is the same however the lines arrive; until they are in, or
/// the input has ended (`done`), there is none.  `checks` is how many times
/// the lines may still be read as a table: [`TABLE_CHECKS`] for a table.
pub fn table_under<'a>(
    line: impl Fn(usize) -> &'a str,
    n: usize,
    header: usize,
    columns: &[usize],
    suspect: usize,
    done: bool,
    checks: &mut u32,
) -> Under {
    use crate::delimiter::{fits, heading_line, pushed, space_cells};
    if suspect + FIRST_BATCH_LINES > n && !done {
        return Under::Wait;
    }
    let head = py_strip(line(header));
    // (most lines that do not fit are rows with a long value: cheap to tell)
    let names = |i: usize| {
        let (l, d) = (py_strip(line(i)), Delimiter::Space);
        l != head && space_cells(l, &d) >= 3 && heading_line(l, &d)
    };
    // a line that is no row of this table, nor one with a value too long
    let title = |i: usize| {
        let l = line(i);
        i > header && !py_strip(l).is_empty() && !fits(columns, l) && !pushed(l, columns)
    };
    // where the title would be, and the header under it
    for (t, h) in [(suspect, suspect + 1), (suspect.saturating_sub(1), suspect), (suspect.saturating_sub(2), suspect.saturating_sub(1))] {
        // (a row with a number in it names no columns: most are told here;
        // nor does a title, under a row that does not fit)
        if h >= n || !names(h) || h + 1 < n && titled_header(line(h), line(h + 1)) {
            continue;
        }
        if *checks == 0 {
            return Under::No;
        }
        *checks -= 1;
        if !title(t) {
            continue;
        }
        let window: Vec<&str> = (t..n.min(t + FIRST_BATCH_LINES)).map(&line).collect();
        match headed_table(&window) {
            Some((1, _, own)) if own != columns => return Under::At(t),
            _ if empty_tables(&window, done && t + window.len() == n) > 0 => return Under::At(t),
            _ => {}
        }
    }
    Under::No
}

/// Where a table read by its header (line `header`, columns starting at
/// `columns`) ends, when it does before the last line: at a blank line with
/// something under it that is not laid out as its rows are, or where another
/// table starts ([`table_under`]).  No line from there on is a row.
pub fn end_of_table(lines: &[&str], header: usize, columns: &[usize]) -> Option<usize> {
    use crate::delimiter::{across, fits};
    let (mut after_blank, mut checks) = (false, TABLE_CHECKS);
    for (i, l) in lines.iter().enumerate().skip(header + 1) {
        let blank = py_strip(l).is_empty();
        if after_blank && !blank && !fits(columns, l) {
            return Some(i);
        }
        if !blank && checks > 0 && across(l, columns) {
            if let Under::At(s) = table_under(|k| lines.get(k).copied().unwrap_or(""), lines.len(), header, columns, i, true, &mut checks) {
                return Some(s);
            }
        }
        after_blank = blank;
    }
    None
}

/// The lines to tell the layout of a batch by: those of its first table,
/// when it names its columns and ends above the last line.  What is under
/// it would be read as rows of it, or make text of all of it.
///
/// A batch can end on the title of the next table, with nothing under it to
/// tell it by: a last line of words that is no row is left out too.
pub fn first_table<'s, 'a>(batch: &'s [&'a str]) -> &'s [&'a str] {
    if let Some(end) = first_table_end(batch) {
        return &batch[..end];
    }
    if let Some((last, above)) = batch.split_last().filter(|(l, above)| above.len() > 2 && title_words(l) && words_for_names(l)) {
        let first = headed_table(&above[..above.len().min(FIRST_BATCH_LINES)]);
        if first.is_some_and(|(t, _, columns)| t + 2 <= above.len() && !crate::delimiter::fits(&columns, last)) {
            return above;
        }
    }
    batch
}

/// Where the table a batch starts with ends, when it names its columns and
/// ends above the last line.
///
/// A short table with another close under it reads as lines above that one
/// (`netstat -an` where little is connected): the lines above a table found
/// further down are the first, when they read as a table alone.
pub fn first_table_end(batch: &[&str]) -> Option<usize> {
    let (title, _, columns) = headed_table(&batch[..batch.len().min(FIRST_BATCH_LINES)])?;
    // (with the line over the header, when it is the title of the one below)
    for cut in [title.saturating_sub(1), title] {
        let upper = &batch[..cut];
        if let Some((t, _, own)) = headed_table(upper).filter(|(t, ..)| title > 1 && *t <= 1 && t + 2 <= cut) {
            return Some(end_of_table(upper, t, &own).unwrap_or(cut));
        }
    }
    end_of_table(batch, title, &columns)
}

/// The lines from the `n`th table of an output on (counted from 1), and how
/// many lines are above them; or how many tables there are, when fewer.
pub fn nth_table<'s, 'a>(lines: &'s [&'a str], n: usize) -> Result<(&'s [&'a str], usize), usize> {
    let mut at = 0;
    for k in 1..n {
        let rest = &lines[at..];
        let next = first_table_end(rest).and_then(|e| match below(&|i| rest[i], rest.len(), e, true) {
            Below::Table(start, _) => Some(start),
            _ => None,
        });
        at += next.ok_or(k)?;
    }
    Ok((&lines[at..], at))
}

/// What is under the end of a table.
#[derive(Debug, PartialEq)]
pub enum Below {
    Wait,
    /// Lines that are no table: a note, a total.
    Text,
    /// A table, the line it starts at (under any that have no rows), and
    /// the first line of its title when it has one.
    Table(usize, Option<String>),
}

/// What the lines from `at` on are, where a table ended.
pub fn below<'a>(line: &dyn Fn(usize) -> &'a str, n: usize, at: usize, done: bool) -> Below {
    if at + FIRST_BATCH_LINES > n && !done {
        return Below::Wait;
    }
    let window: Vec<&str> = (at..n.min(at + FIRST_BATCH_LINES)).map(line).collect();
    let empty = empty_tables(&window, done && at + window.len() == n);
    if empty > 0 {
        return below(line, n, at + empty, done);
    }
    match headed_table(&window) {
        Some((title, ..)) => Below::Table(at, window[..title].iter().map(|l| py_strip(l)).find(|l| !l.is_empty()).map(str::to_string)),
        None => Below::Text,
    }
}

/// The number of the last line of a table that ended at `end`, counted
/// from 1: the blank lines above its end are not of it.
pub fn last_line<'a>(line: impl Fn(usize) -> &'a str, end: usize) -> usize {
    (0..end).rev().find(|&i| !py_strip(line(i)).is_empty()).map_or(end, |i| i + 1)
}

/// A title as the name of a tab: without what it says in brackets at its
/// end, and no longer than a tab's name should be.
pub fn short_title(title: &str) -> String {
    const MOST: usize = 32;
    let t = match title.rfind('(') {
        Some(i) if i > 0 && title.ends_with(')') => py_strip(&title[..i]),
        _ => title,
    };
    let t = py_strip(t.trim_end_matches(':'));
    if t.chars().count() > MOST {
        format!("{}…", t.chars().take(MOST - 1).collect::<String>().trim_end())
    } else {
        t.to_string()
    }
}

/// Look at the lines of a table that did not fit its columns
/// ([`Table::suspects`]) and end it where another table starts.  Returns
/// whether it ended there.
pub fn end_table(lines: &Lines, t: &mut Table, done: bool) -> bool {
    if t.suspects.is_empty() {
        return false;
    }
    let (Some(header), Some(columns)) = (t.header, t.splitter.aligned.as_ref()) else {
        t.suspects.clear();
        return false;
    };
    let mut looked = 0;
    let mut end = None;
    for &i in &t.suspects {
        match table_under(|k| lines.get(k), lines.len(), header as usize, columns, i as usize, done, &mut t.checks) {
            Under::Wait => break,
            Under::No => looked += 1,
            Under::At(s) => {
                end = Some(s);
                break;
            }
        }
    }
    match end {
        Some(s) => t.end_at(s as u32),
        None => drop(t.suspects.drain(..looked)),
    }
    end.is_some()
}

/// §12.7: after a batch, switch an inferred delimiter that most lines do
/// not fit.  Returns the new buffer when it switched; else may warn once.
pub fn try_auto_switch(data: &mut Data, p: &mut Parse, buf: &Buffer, notes: &mut Notes) -> Option<Buffer> {
    let Data { lines, tables, .. } = data;
    tables[buf.table].follow_lines(lines);
    let t = &data.tables[buf.table];
    let n_bad = match (t.end, t.under_table) {
        // what is under its end is not known yet
        (Some(_), None) if p.inferred && !p.merged => return None,
        // another table, which the tab has said: no rows that were left out
        (Some(end), Some(true)) => t.rejected.iter().filter(|r| r.0 < end).count(),
        _ => t.rejected.len(),
    };
    if n_bad == 0 {
        return None;
    }
    let n_total = t.planned();
    // a log format's regex expects lines it does not match (stack traces)
    let regex = p.splitter.as_ref().is_some_and(|s| matches!(s.delim, Delimiter::Regex { .. }));
    // an aligned table that ended leaves out what is under it, which is
    // not its rows read wrongly: `kubectl get all` prints other tables
    // there, and the header of one would be put over the rows of this one
    let eligible = p.inferred
        && !regex
        && !t.ended
        && !p.suggestion_shown
        && !p.initial_load_done
        && n_bad >= 3
        && n_total > 0
        && n_bad as f64 / n_total as f64 > 0.3;
    let bad: Vec<&str> =
        t.rejected.iter().take(SKIPPED_SAMPLE).map(|(i, _)| data.lines.get(*i as usize)).collect();
    let cur = p.splitter.clone()?;
    let candidate = if eligible {
        let majority = majority_sample(&bad, 10);
        let c = infer_delimiter(&majority);
        (c.label() != cur.delim.label() && !matches!(c, Delimiter::Raw)).then(|| (c, majority[0]))
    } else {
        None
    };
    let Some((cand, new_header)) = candidate else {
        warn_mismatch_once(p, n_bad, notes);
        return None;
    };
    // the line index of the new header: the first bad line with its text
    let new_header_ix = t.rejected.iter().map(|(i, _)| *i).find(|&i| data.lines.get(i as usize) == new_header)?;
    let old_label = cur.delim.display();
    let mut plan: Vec<u32> = t.plan.clone();
    let follow_from = t.follow_from;
    let repeat = t.repeat_header.clone();
    // the old header becomes data, at the end
    if let Some(h) = p.header {
        if !plan.contains(&h) {
            plan.push(h);
        }
    }
    if let Some(i) = plan.iter().position(|&x| x == new_header_ix) {
        plan.remove(i);
    }
    // column_positions and max_fields stay, as in Python (§12.7 quirk)
    let mut sp = cur.clone();
    sp.delim = cand;
    sp.names_at = None;
    sp.headless = false;
    let header_text = data.lines.get(new_header_ix as usize).to_string();
    let names = first_line_columns(&sp, &header_text);
    let sp = data_splitter(sp, names.len());
    p.splitter = Some(sp.clone());
    p.name = None;
    p.inferred = true;
    p.suggestion_shown = true;
    p.mismatch_warned = false;
    p.header = Some(new_header_ix);
    let mut table = Table::with_plan(sp.clone(), names.len(), plan, follow_from);
    table.header = p.header.filter(|_| !p.merged);
    table.repeat_header = repeat;
    data.tables.push(table);
    let mut nb = Buffer::new(data.tables.len() - 1, make_columns(&names));
    nb.add_metadata_columns(p.merged);
    notes.flash = Some(format!(
        "Switched delimiter to {} ({n_bad} rows failed with {old_label})",
        sp.delim.display()
    ));
    Some(nb)
}

fn warn_mismatch_once(p: &mut Parse, count: usize, notes: &mut Notes) {
    if p.mismatch_warned {
        return;
    }
    p.mismatch_warned = true;
    if crate::app::demo() {
        return;
    }
    notes.warnings.push(format!(
        "{count} rows not matching columns, skipped. Use 'raw' delimiter (press D) to disable parsing."
    ));
}

/// The delimiter of a table under title lines, and how many of those there
/// are.  `infer_delimiter` takes lines for text when the first one does not
/// split; here the rest must be a plain table: at least three rows looked at,
/// all of the same three or more columns.
///
/// A title of several words is no text to `infer_delimiter`: its words split
/// on spaces, as columns do, and it is taken for the header of a table read
/// as `space`.  It is a title when the line below it names columns two
/// spaces apart, and not as many of them as it has words.
pub fn table_below_title(inferred: &Delimiter, lines: &[&str]) -> Option<(Delimiter, usize)> {
    one_row_below_title(inferred, lines)
        .or_else(|| plain_below_title(inferred, lines))
        .or_else(|| headed_below_title(inferred, lines, None))
}

/// A title, a header and one row: too little to infer a delimiter from, but
/// the row stands in the columns the header names.
fn one_row_below_title(inferred: &Delimiter, lines: &[&str]) -> Option<(Delimiter, usize)> {
    let spaces = matches!(inferred, Delimiter::Raw | Delimiter::Space | Delimiter::DoubleSpace);
    let [title, header, row] = lines else { return None };
    if !spaces || !titled_header(title, header) || words_for_names(row) {
        return None;
    }
    let columns = aligned_columns(&lines[1..], &Delimiter::Space)?;
    (crate::delimiter::fits(&columns, row) && !crate::delimiter::fits(&columns, title)).then_some((Delimiter::Space, 1))
}

/// How far down a table may start under lines that are not part of it (the
/// summary of `top` is six lines and a blank one).
const TITLE_LINES: usize = 12;

/// A table that names its columns in its first line ([`aligned_columns`]),
/// under lines that are not laid out in those columns: a title (`netstat`,
/// `w`), a summary (`top`) or a legend (`dpkg -l`).
///
/// `given` is the delimiter to read the table with, when it was chosen.
fn headed_below_title(inferred: &Delimiter, lines: &[&str], given: Option<&Delimiter>) -> Option<(Delimiter, usize)> {
    let spaces = matches!(inferred, Delimiter::Raw | Delimiter::Space | Delimiter::DoubleSpace);
    use crate::delimiter::{fits, heading_line, named_words, names_apart, space_cells};
    let headed = |sample: &[&str], d: &Delimiter| aligned_columns(sample, d).is_some() || named_words(sample, d).is_some();
    if !spaces || headed(&sample_lines(lines, FIRST_BATCH_LINES), inferred) && !title_of_words(lines) {
        return None;
    }
    (1..lines.len().min(TITLE_LINES + 1)).filter(|&k| !py_strip(lines[k]).is_empty()).find_map(|k| {
        let below = sample_lines(&lines[k..], FIRST_BATCH_LINES);
        let d = given.cloned().unwrap_or_else(|| infer_delimiter(&below));
        let mut above = lines[..k].iter().filter(|l| !py_strip(l).is_empty());
        if let Some(columns) = aligned_columns(&below, &d) {
            let header = names_apart(&below, &d, Some(&columns));
            return (header && above.all(|l| !fits(&columns, l))).then_some((d, k));
        }
        if !names_apart(&below, &d, None) {
            return None;
        }
        // split on spaces alone, a line above is told from a row by how
        // many words it has; where the last column takes the rest of each
        // row, only one line that cannot name columns is taken for a title
        let (n, rest) = named_words(&below, &d)?;
        let apart = |l: &&str| {
            let w = space_cells(l, &d);
            w < n || (w > n && !rest) || (k == 1 && !heading_line(l, &d))
        };
        above.all(apart).then_some((d, k))
    })
}

/// Whether the first line is a title whose words could each name a column
/// (`Registered kernel control modules` in `netstat` on macOS): one space
/// apart, over a header of another number of names set further apart, which
/// no line under that could be, down to the title of the next table.
fn title_of_words(lines: &[&str]) -> bool {
    use crate::delimiter::space_cells;
    let end = next_title(lines).unwrap_or(lines.len().min(FIRST_BATCH_LINES));
    let [title, header, rows @ ..] = &lines[..end] else { return false };
    let mut rows = rows.iter().filter(|l| !py_strip(l).is_empty()).peekable();
    titled_header(title, header)
        && space_cells(title, &Delimiter::Space) != space_cells(header, &Delimiter::Space)
        && rows.peek().is_some()
        && !rows.any(|l| words_for_names(l))
}

/// Whether a line of words one space apart stands over one that could name
/// three columns or more, set further apart.
fn titled_header(title: &str, header: &str) -> bool {
    use crate::delimiter::space_cells;
    let h = py_strip(header);
    title_words(title) && h.contains("  ") && space_cells(h, &Delimiter::Space) >= 3 && words_for_names(h)
}

/// Whether each word of the line could name a column, and none is a number:
/// one could be a year in a header, but `kevt 0 0 1` is a row.
fn words_for_names(line: &str) -> bool {
    let number = |w: &str| w.chars().all(|c| c.is_ascii_digit());
    crate::delimiter::heading_line(line, &Delimiter::Space) && !line.split_whitespace().any(number)
}

fn plain_below_title(inferred: &Delimiter, lines: &[&str]) -> Option<(Delimiter, usize)> {
    match inferred {
        Delimiter::Raw => {
            let delims = [",", "\t", "|", ";"].map(|d| Delimiter::Str(d.into()));
            let mut all = delims.into_iter().chain([Delimiter::DoubleSpace, Delimiter::Space]);
            all.find_map(|d| plain_table(&d, lines).map(|(k, _)| (d, k)))
        }
        Delimiter::Space => {
            let d = Delimiter::DoubleSpace;
            let (k, n) = plain_table(&d, lines)?;
            let below = sample_lines(&lines[k..], FIRST_BATCH_LINES);
            let named = crate::logformats::header_columns(&below, &d) == Some(n);
            let words = |l: &&str| crate::delimiter::split_aligned_row(l, 0).len();
            (named && lines[..k].iter().all(|l| words(l) != n)).then_some((d, k))
        }
        _ => None,
    }
}

/// Where the lines `d` splits start, if lines it does not split stand above
/// them, and how many columns they have: at least three rows looked at, all
/// of the same three or more columns, and `d` what is inferred from them.
fn plain_table(d: &Delimiter, lines: &[&str]) -> Option<(usize, usize)> {
    let sp = Splitter::new(d.clone());
    let width = |l: &str| sp.split(l).map_or(0, |c| c.len());
    let k = lines.iter().take(200).position(|l| width(l) > 1).filter(|&k| k > 0)?;
    let below = &lines[k..];
    let sample = sample_lines(below, FIRST_BATCH_LINES);
    let rows: Vec<&str> = below[..below.len().min(FIRST_BATCH_LINES)]
        .iter()
        .chain(&sample)
        .copied()
        .filter(|l| !py_strip(l).is_empty())
        .collect();
    let n = width(rows[0]);
    let plain = n >= 3 && below.len() >= 3 && rows.iter().all(|l| width(l) == n);
    (plain && infer_delimiter(&sample).label() == d.label()).then_some((k, n))
}

/// How many lines stand above a table: those `d` does not split, when it
/// splits most of the lines below them alike.
fn title_lines(ids: &[u32], lines: &crate::store::Lines, d: &Delimiter) -> usize {
    let sp = Splitter::new(d.clone());
    let width = |i: &u32| sp.split(lines.get(*i as usize)).map_or(0, |c| c.len());
    let Some(k) = ids.iter().take(200).position(|i| width(i) > 1) else { return 0 };
    let below = &ids[k..ids.len().min(k + 15)];
    let widths: Vec<usize> = below.iter().map(width).collect();
    let alike = widths.iter().filter(|&&n| n == widths[0]).count();
    if alike > 1 && alike * 2 > below.len() { k } else { 0 }
}

/// `switch_delimiter` (§12.8): a new table and buffer for `value`.
/// The caller replaces the tab's buffer; the query is cleared.
pub fn switch_delimiter(data: &mut Data, p: &mut Parse, buf: &Buffer, value: &str, notes: &mut Notes) -> Option<Buffer> {
    if value.is_empty() {
        return None;
    }
    let had_filters = !buf.filters.is_empty();
    let new = match parse_delimiter_input(value) {
        Ok(d) => d,
        Err(e) => {
            notes.errors.push(e);
            return None;
        }
    };
    let old = p.splitter.clone()?;
    let Data { lines, tables, .. } = data;
    tables[buf.table].follow_lines(lines);
    let t = &data.tables[buf.table];
    let mut plan = t.plan.clone();
    let follow_from = t.follow_from;
    let repeat = t.repeat_header.clone();
    let prev_headerless = no_header(&old);
    let mut header = p.header?;
    let above = p.preamble.clone();

    // restore the preamble to the front
    if !p.preamble.is_empty() {
        let new_headerless = headerless(&new);
        let old_first = header;
        header = p.preamble[0];
        let already = plan.first() == Some(&old_first);
        let mut restore: Vec<u32> =
            if new_headerless { p.preamble.clone() } else { p.preamble[1..].to_vec() };
        if !already {
            restore.push(old_first);
        }
        restore.extend(plan);
        plan = restore;
        p.preamble.clear();
    }

    let mut sp = Splitter::new(new.clone());
    let lines = &data.lines;
    let names: Vec<String>;
    match &new {
        Delimiter::Regex { .. } => {
            names = new.regex_names().unwrap_or_default();
            if !prev_headerless || matches!(old.delim, Delimiter::Json) {
                if !plan.contains(&header) {
                    plan.insert(0, header);
                }
            }
        }
        Delimiter::Raw => {
            names = vec!["log".into()];
            if !prev_headerless && !plan.contains(&header) {
                plan.insert(0, header);
            }
        }
        Delimiter::Kv => {
            if !plan.contains(&header) {
                plan.insert(0, header);
            }
            // every key in the lines read so far is a column
            sp.keys = std::sync::Arc::new(crate::buffer::kv_keys(plan.iter().map(|&i| lines.get(i as usize))));
            if sp.keys.is_empty() {
                notes.errors.push("No key=value pairs in these lines".into());
                p.preamble = above;
                return None;
            }
            names = sp.keys.to_vec();
        }
        Delimiter::Json => {
            // the first line that is a JSON object names the columns
            let mut cands: Vec<u32> = vec![];
            if plan.first() != Some(&header) {
                cands.push(header);
            }
            cands.extend(plan.iter().copied());
            let found = cands.iter().position(|&i| {
                matches!(crate::pyfmt::json_loads(lines.get(i as usize)), Ok(serde_json::Value::Object(_)))
            });
            let Some(k) = found else {
                notes.errors.push("Failed to parse JSON logs: no valid JSON found".into());
                p.preamble = above;
                return None;
            };
            p.preamble.extend_from_slice(&cands[..k]);
            header = cands[k];
            names = first_line_columns(&sp, lines.get(header as usize));
            plan = cands[k..].to_vec();
        }
        _ => {
            let mut cands = plan;
            if !(prev_headerless && cands.contains(&header)) {
                cands.retain(|&x| x != header);
                cands.insert(0, header);
            }
            // the first line is the header, below any title lines
            let mut k = title_lines(&cands, lines, &new);
            let below: Vec<&str> = cands[k..].iter().take(200).map(|&i| lines.get(i as usize)).collect();
            sp.bordered = crate::delimiter::bordered(&sample_lines(&below, FIRST_BATCH_LINES), &new);
            if new.is_space() {
                // spaces are read as they are when a file opens with them,
                // or going to another delimiter and back would lose rows
                let mut below = first_table(&below).to_vec();
                if let Some((_, t)) = headed_below_title(&new, &below, Some(&new)) {
                    k += t;
                    below.drain(..t);
                }
                let sample = sample_lines(&below, FIRST_BATCH_LINES);
                (sp.column_positions, sp.max_fields) = detect_space_splitting_strategy(&sample, &new);
                sp.aligned = aligned_columns(&sample, &new);
                sp.names_at = crate::delimiter::names_at(&sample, &new);
                sp.measure(&sample);
                k += sp.header_index(&below);
            }
            p.preamble.extend_from_slice(&cands[..k]);
            header = cands[k];
            let under = cands[k + 1..].iter().map(|&i| lines.get(i as usize));
            sp.headless = first_line_is_a_row(p.header_given, &sp, lines.get(header as usize), under, notes);
            names = first_line_columns(&sp, lines.get(header as usize));
            plan = cands.split_off(if sp.headless { k } else { k + 1 });
        }
    }
    sp = data_splitter(sp, names.len());
    p.splitter = Some(sp.clone());
    p.name = None;
    p.inferred = false;
    p.suggestion_shown = false;
    p.mismatch_warned = false;
    p.header = Some(header);
    let headless = sp.headless;
    let mut table = Table::with_plan(sp, names.len(), plan, follow_from);
    table.header = p.header.filter(|_| !p.merged);
    table.repeat_header = repeat.filter(|_| !headless);
    data.tables.push(table);
    let mut nb = Buffer::new(data.tables.len() - 1, make_columns(&names));
    nb.add_metadata_columns(p.merged);
    if had_filters {
        notes.flash = Some("Filters cleared — delimiter changed".into());
    }
    let n = p.preamble.len();
    if n > 0 {
        notes.warnings.push(format!(
            "{n} line{} not matching delimiter, skipped (press ~ to view)",
            if n == 1 { "" } else { "s" }
        ));
    }
    Some(nb)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Lines;

    fn data_of(lines: &[&str]) -> Data {
        let mut l = Lines::default();
        l.extend(lines.iter().copied(), 1.0, 0);
        Data { lines: l, tables: vec![], ..Default::default() }
    }

    fn rows(d: &Data, b: &Buffer) -> Vec<Vec<String>> {
        (0..b.len())
            .map(|i| b.visible().iter().map(|&c| b.cell(d, i, c).into_owned()).collect())
            .collect()
    }

    #[test]
    fn csv_with_a_bad_row() {
        let mut d = data_of(&["name,age", "Alice,30", "BadRow", "Bob,25"]);
        let mut p = Parse::default();
        let mut n = Notes::default();
        let mut b = setup(&mut d, &mut p, None, None, None, &mut n).unwrap();
        d.catch_up();
        b.rebuild(&d);
        assert_eq!(rows(&d, &b), [["Alice", "30"], ["Bob", "25"]]);
        assert_eq!(skipped(&d, b.table).0, 1);
    }

    #[test]
    fn preamble_is_skipped_and_restored() {
        // tests/test_delimiter.py test_preamble_still_skipped
        let mut d = data_of(&[
            "System Report",
            "USER   PID  %CPU  %MEM    VSZ   RSS  TTY   STAT  START  TIME  COMMAND",
            "root     1   0.0   0.0   2616  1752  ?     Sl    07:17  0:00  /init",
            "matt   100   0.0   0.0  15240  9080  pts/0 Ss    07:17  0:00  -zsh",
        ]);
        let mut p = Parse::default();
        let mut n = Notes::default();
        let mut b = setup(&mut d, &mut p, None, None, None, &mut n).unwrap();
        assert_eq!(b.names()[..3], ["USER", "PID", "%CPU"]);
        assert_eq!(p.preamble, [0]);
        d.catch_up();
        b.rebuild(&d);
        assert_eq!(b.len(), 2);
        let mut r = switch_delimiter(&mut d, &mut p, &b, "raw", &mut n).unwrap();
        d.catch_up();
        r.rebuild(&d);
        assert_eq!(rows(&d, &r).len(), 4);
        assert_eq!(rows(&d, &r)[0], ["System Report"]);
    }

    #[test]
    fn cli_names_resolve_and_ambiguous_ones_are_dropped() {
        let mut d = data_of(&["id,ID,Team,TEAM", "1,2,a,b"]);
        let mut p = Parse::default();
        let mut n = Notes::default();
        let args = <crate::cli::Args as clap::Parser>::parse_from(["nless", "-u", "ID", "-u", "team"]);
        let o = crate::cli::validate(args).unwrap();
        let b = setup(&mut d, &mut p, Some(&o), None, None, &mut n).unwrap();
        assert_eq!(b.unique, ["ID"]);
        assert_eq!(n.errors.len(), 1);
        assert!(n.errors[0].contains("'team'"));
    }

    #[test]
    fn raw_to_csv_takes_the_first_line_as_header() {
        let mut d = data_of(&["a,b", "1,2", "3,4"]);
        let mut p = Parse::default();
        let mut n = Notes::default();
        let b = setup(&mut d, &mut p, None, Some("raw"), None, &mut n).unwrap();
        let mut c = switch_delimiter(&mut d, &mut p, &b, ",", &mut n).unwrap();
        d.catch_up();
        c.rebuild(&d);
        assert_eq!(c.names()[..2], ["a", "b"]);
        assert_eq!(rows(&d, &c), [["1", "2"], ["3", "4"]]);
    }

    #[test]
    fn auto_switch_to_the_majority_delimiter() {
        // two lines look like CSV, the rest are tab separated
        let mut lines = vec!["x,y", "1,2"];
        let tsv: Vec<String> = (0..10).map(|i| format!("a{i}\tb{i}\tc{i}")).collect();
        lines.extend(tsv.iter().map(|s| s.as_str()));
        let mut d = data_of(&lines[..2]);
        let mut p = Parse::default();
        let mut n = Notes::default();
        let b = setup(&mut d, &mut p, None, None, None, &mut n).unwrap();
        d.lines.extend(lines[2..].iter().copied(), 2.0, 0);
        d.catch_up();
        let mut nb = try_auto_switch(&mut d, &mut p, &b, &mut n).expect("switched");
        d.catch_up();
        nb.rebuild(&d);
        assert_eq!(nb.names()[..3], ["a0", "b0", "c0"]);
        assert_eq!(nb.len(), 9);
        assert!(n.flash.unwrap().starts_with("Switched delimiter to tab"));
    }

    #[test]
    fn majority_ties_go_to_the_first_group() {
        assert_eq!(majority_sample(&["a b", "c", "d e", "f"], 10), ["a b", "d e"]);
    }

    #[test]
    fn merged_header_repeats_are_dropped() {
        let mut l = Lines::default();
        l.extend(["h,v", "1,2"], 1.0, 0);
        let mut d = Data { lines: l, tables: vec![], ..Default::default() };
        let mut p = Parse { merged: true, ..Default::default() };
        let mut n = Notes::default();
        let mut b = setup(&mut d, &mut p, None, None, None, &mut n).unwrap();
        d.lines.extend(["h,v", "3,4"], 2.0, 1);
        d.catch_up();
        b.rebuild(&d);
        assert_eq!(b.len(), 2);
        assert_eq!(skipped(&d, b.table).0, 0);
    }
}
