//! `P`: the list of ways to split the lines, likeliest first, and the
//! preview of the highlighted one.
//!
//! The preview is a tab of its own over a copy of the first lines, drawn in
//! place of the current tab. The tab itself is not touched until Enter.
//! The `D` prompt shows its delimiters the same way, and the `d` prompt the
//! columns it would split one into, over the rows around the cursor.

use std::collections::HashMap;

use crate::app::{App, Tab};
use crate::buffer::{Buffer, Data};
use crate::delimiter::{self, Delimiter};
use crate::ingest;
use crate::logformats as lf;
use crate::store::{Lines, Table};

/// Lines looked at to rate the formats, taken from all over the buffer.
const SAMPLE: usize = 200;
/// Lines shown in the preview, from the top: where Enter leads.
const PREVIEW: usize = 200;

pub struct Preview {
    key: (usize, String, usize),
    /// None: the highlighted one is in use already, or cannot read the lines.
    pub shown: Option<(Tab, Data)>,
}

/// A tab's lines as they came, how they were split, and into which table.
type Source<'a> = (&'a Data, &'a ingest::Parse, usize);

/// The tab's lines: those before the header, the header, then the rest.
fn line_ids((d, p, table): Source) -> (Vec<u32>, usize) {
    let plan = &d.tables[table].plan;
    let mut lead = p.preamble.clone();
    lead.extend(p.header.filter(|h| plan.first() != Some(h)));
    let n = lead.len() + plan.len();
    (lead, n)
}

/// Up to `SAMPLE` lines: the first ones, then blocks spread evenly.
fn sample(s: Source<'_>) -> Vec<&str> {
    let (lead, n) = line_ids(s);
    let (d, _, table) = s;
    let plan = &d.tables[table].plan;
    // (a table that ended is rated by its own lines, as it was read: what
    // is under it is another table, or a note)
    let n = match d.tables[table].end {
        Some(end) => lead.len() + plan.partition_point(|&l| l < end),
        None => n,
    };
    let at = |i: usize| d.lines.get(*lead.get(i).unwrap_or_else(|| &plan[i - lead.len()]) as usize);
    if n <= SAMPLE {
        return (0..n).map(at).collect();
    }
    const BLOCKS: usize = 10;
    let size = SAMPLE / BLOCKS;
    (0..BLOCKS).flat_map(|b| { let s = b * (n - size) / (BLOCKS - 1); s..s + size }).map(at).collect()
}

/// The delimiter as a file is opened with it, and the lines to rate: without
/// the title lines, if it is a table under some.
fn infer(mut lines: Vec<&str>) -> (Vec<&str>, Delimiter) {
    let d = delimiter::infer_delimiter(&ingest::sample_lines(&lines, 15));
    let (lines, d) = match ingest::table_below_title(&d, &lines) {
        Some((below, k)) => (lines.split_off(k), below),
        None => (lines, d),
    };
    let d = delimiter::named_by_header(&ingest::sample_lines(&lines, 15), d);
    (lines, d)
}

/// How far a match of a format can be trusted, 0 to 1: less for the kinds
/// that match by accident.
pub fn format_kind(f: &lf::LogFormat, saved: bool) -> f64 {
    if f.name == lf::AUTO_DETECTED {
        0.75
    } else if saved {
        // of two that match, the one that takes the lines further apart
        // says more: `(.*),(.*)` also matches a line with four fields
        1.0 - 0.12 / f.group_count().max(1) as f64
    } else {
        0.85 + f.priority.clamp(0.0, 10.0) / 100.0
    }
}

/// How sure nless is of a format, 0 to 1: the share of the lines it matches,
/// less for the kinds of format that match by accident.
fn format_confidence(f: &lf::LogFormat, saved: bool, lines: &[&str], inferred: &Delimiter) -> f64 {
    let broad = if lf::table_fits_better(f, lines, inferred) { 0.5 } else { 1.0 };
    lf::matched(f, lines) * format_kind(f, saved) * broad
}

/// The same for a delimiter: the share of the lines it splits into the usual
/// number of columns, less when nothing else speaks for it, as nearly any
/// character splits some logs evenly.
fn delimiter_confidence(d: &Delimiter, lines: &[&str], inferred: &Delimiter) -> f64 {
    let is_inferred = d.label() == inferred.label();
    if matches!(d, Delimiter::Raw) {
        return if is_inferred { 0.5 } else { 0.2 };
    }
    let (share, columns) = lf::even_columns(lines, d);
    let kind = if matches!(d, Delimiter::Json) {
        0.98
    } else if matches!(d, Delimiter::Kv) {
        // above the spaces between the pairs, below a delimiter with a header
        0.95
    } else if lf::header_columns(lines, d).is_some() || is_inferred && d.is_space() && spaced_header(lines) {
        if is_inferred { 0.98 } else { 0.9 }
    } else if is_inferred {
        0.85
    } else if columns > 2 {
        0.7
    } else {
        0.5
    };
    share * kind
}

/// A header over columns set apart by spaces, however its rows are split: by
/// one space or two, or by where the names stand.
fn spaced_header(lines: &[&str]) -> bool {
    [Delimiter::Space, Delimiter::DoubleSpace].iter().any(|d| lf::header_columns(lines, d).is_some())
}

/// Every plain delimiter as (typed, delimiter, confidence).
fn rated_delimiters(src: Source, lines: &[&str], inferred: &Delimiter) -> Vec<(&'static str, Delimiter, f64)> {
    let spread_json = crate::joined::preview(src.1, &src.0.tables[src.2], &src.0.lines).is_some();
    // space+ first: of two that split alike it says more
    // the bar of a table drawn with box lines is offered only where it is
    let bar = matches!(inferred, Delimiter::Str(b) if b == "│").then_some("│");
    [",", "\\t", "space+", "space", "|", ";", ":", "json", "kv", "raw"]
        .into_iter()
        .chain(bar)
        .filter_map(|v| Some((v, ingest::parse_delimiter_input(v).ok()?)))
        .map(|(v, d)| {
            let conf = match &d {
                // objects over several lines: no line says so by itself
                Delimiter::Json if spread_json => 0.98,
                d => delimiter_confidence(d, lines, inferred),
            };
            (v, d, conf)
        })
        .collect()
}

/// The delimiters of the `D` prompt and those typed there before, without its
/// log formats, as (typed, description), sorted by confidence.
#[cfg(test)]
pub fn line_delimiters(app: &App, history: &[String]) -> Vec<(String, String)> {
    let Some((t, src)) = app.cur_tab().and_then(|t| Some((t, crate::joined::source(app, t)?))) else { return vec![] };
    let (lines, inferred) = infer(sample(src));
    delimiter_entries(src, &lines, &inferred, history)
        .into_iter()
        .map(|(conf, v, columns)| {
            let current = if in_use(t, &v) { " (current)" } else { "" };
            (v, format!("{:.0}%{columns}{current}", conf * 100.0))
        })
        .collect()
}

/// The delimiters and those typed before as (confidence, typed, columns),
/// surest first.
fn delimiter_entries(src: Source, lines: &[&str], inferred: &Delimiter, history: &[String]) -> Vec<(f64, String, String)> {
    let rated = rated_delimiters(src, lines, inferred);
    let mut seen: std::collections::HashSet<String> = rated.iter().map(|(_, d, _)| d.label()).collect();

    let mut all: Vec<(f64, String, String)> = vec![];
    for h in history.iter().rev() {
        let Ok(d) = ingest::parse_delimiter_input(h) else { continue };
        if h.is_empty() || !seen.insert(d.label()) {
            continue;
        }
        let (conf, n) = match &d {
            // typed once is not saved: `(.*) (.*)` matches nearly anything,
            // and should not stand above the delimiter of the lines
            Delimiter::Regex { pattern, .. } => lf::LogFormat::new("", pattern, 0.0).map_or((0.0, 0), |f| {
                let n = f.group_total();
                let kind = match n {
                    1 => 0.2,
                    2 => 0.5,
                    _ => 0.7,
                };
                let broad = if lf::table_fits_better(&f, lines, inferred) { 0.5 } else { 1.0 };
                (lf::matched(&f, lines) * kind * broad, n)
            }),
            d => (delimiter_confidence(d, lines, inferred), lf::even_columns(lines, d).1),
        };
        all.push((conf, h.clone(), columns_text(n)));
    }
    for (v, d, conf) in rated {
        let n = if matches!(d, Delimiter::Raw | Delimiter::Json) { 0 } else { lf::even_columns(lines, &d).1 };
        all.push((conf, v.to_string(), columns_text(n)));
    }
    all.sort_by(|a, b| b.0.total_cmp(&a.0));
    all
}

fn columns_text(n: usize) -> String {
    match n {
        0 => String::new(),
        1 => ": 1 column".into(),
        n => format!(": {n} columns"),
    }
}

/// Up to `SAMPLE` values of column `c` of the current view.
pub fn column_sample(t: &Tab, d: &Data, c: usize) -> Vec<String> {
    let Some(b) = t.buf.as_ref() else { return vec![] };
    let n = b.view.order.len();
    let k = n.min(SAMPLE);
    (0..k).map(|i| b.cell(d, i * n / k, c).into_owned()).collect()
}

/// The log formats for the `d` prompt as (name, description), rated on the
/// values of the cursor column, and how many of them match any.
pub fn column_formats(app: &App) -> (Vec<(String, String)>, usize) {
    let Some(t) = app.cur_tab() else { return (vec![], 0) };
    let Some(c) = t.cursor_column() else { return (vec![], 0) };
    let values = column_sample(t, app.data_of(t), c);
    let lines: Vec<&str> = values.iter().map(|s| s.as_str()).collect();
    let inferred = delimiter::infer_delimiter(&ingest::sample_lines(&lines, 15));
    let all = rated_column_formats(&lines, &inferred);
    let matching = all.iter().filter(|a| a.0 >= 0.005).count();
    (all.into_iter().map(|a| (a.2, a.3)).collect(), matching)
}

/// The delimiters `d` tries on a column, beside what is typed.
const COLUMN_DELIMITERS: [&str; 8] = ["json", "kv", "|", ";", ",", ":", ".", "\\t"];

/// `d`: each way to split the cursor column, rated on its values. First the
/// delimiters and log formats that split some, surest first, as (typed,
/// description); then the formats that match none, offered once typed.
pub fn column_choices(app: &App) -> (Vec<(String, String)>, Vec<(String, String)>) {
    let Some(t) = app.cur_tab() else { return Default::default() };
    let Some(c) = t.cursor_column() else { return Default::default() };
    let cell = app.cell_at_cursor().unwrap_or_default();
    let mut values = column_sample(t, app.data_of(t), c);
    // the cell under the cursor speaks first: its parts are the ones shown
    values.insert(0, cell);
    let lines: Vec<&str> = values.iter().map(|s| s.as_str()).filter(|s| !s.trim().is_empty()).collect();
    let inferred = delimiter::infer_delimiter(&ingest::sample_lines(&lines, 15));
    let mut all = rated_column_formats(&lines, &inferred);
    let rest = all.split_off(all.iter().take_while(|a| a.0 >= 0.005).count());
    for v in COLUMN_DELIMITERS {
        let Ok(d) = ingest::parse_delimiter_input(v) else { continue };
        let conf = delimiter_confidence(&d, &lines, &inferred);
        if conf < 0.005 {
            continue;
        }
        let (n, parts) = match v {
            "json" => (0, crate::actions::json_keys(&lines).map(|k| format!("JSON keys: {}", short_list(&k)))),
            "kv" => (0, Some(crate::buffer::kv_keys(lines.iter().copied())).filter(|k| k.len() > 1).map(|k| format!("key=value: {}", short_list(&k)))),
            _ => {
                let sp = delimiter::Splitter::new(d);
                lines.iter().find_map(|l| sp.split(l).filter(|p| p.len() > 1)).map_or((0, None), |p| {
                    let mut s = p.iter().take(4).map(|c| c.trim()).collect::<Vec<_>>().join(", ");
                    if p.len() > 4 {
                        s += ", \u{2026}";
                    }
                    (p.len(), Some(format!("{} parts: {s}", p.len())))
                })
            }
        };
        let Some(parts) = parts else { continue };
        all.push((conf, n, v.to_string(), format!("{:.0}%: {parts}", conf * 100.0)));
    }
    all.sort_by(|a, b| b.0.total_cmp(&a.0).then(b.1.cmp(&a.1)));
    let pairs = |v: Vec<(f64, usize, String, String)>| v.into_iter().map(|a| (a.2, a.3)).collect();
    (pairs(all), pairs(rest))
}

/// The log formats rated on a column's values as (confidence, columns,
/// name, description), surest first.
fn rated_column_formats(lines: &[&str], inferred: &Delimiter) -> Vec<(f64, usize, String, String)> {
    let saved = lf::load_custom_formats();
    let mut all: Vec<(f64, usize, String, String)> = vec![];
    for (f, is_saved) in saved.iter().map(|f| (f, true)).chain(lf::LOG_FORMATS.iter().map(|f| (f, false))) {
        if lf::is_delimiter_word(&f.name) || all.iter().any(|a| a.2.eq_ignore_ascii_case(&f.name)) {
            continue;
        }
        let names = f.column_names();
        let conf = format_confidence(f, is_saved, lines, inferred);
        all.push((conf, names.len(), f.name.clone(), format!("{:.0}%: {}", conf * 100.0, short_list(&names))));
    }
    all.sort_by(|a, b| b.0.total_cmp(&a.0).then(b.1.cmp(&a.1)));
    all
}

/// Whether `f` matches any of the sampled values of the cursor column.
pub fn matches_column(app: &App, f: &lf::LogFormat) -> bool {
    let Some(t) = app.cur_tab() else { return false };
    t.cursor_column().is_some_and(|c| lf::matched(f, &column_sample(t, app.data_of(t), c)) > 0.0)
}

fn short_list(names: &[String]) -> String {
    let mut s = names.iter().take(5).cloned().collect::<Vec<_>>().join(", ");
    if names.len() > 5 {
        s.push_str(&format!(" +{}", names.len() - 5));
    }
    s
}

/// `D`: every way to split the lines, delimiters and log formats and what
/// was typed before, surest first, as (typed, description); and what the
/// formats among them stand for, as `"{name}\0{pattern}"`.
pub fn line_choices(app: &App, history: &[String]) -> (Vec<(String, String)>, HashMap<String, String>) {
    let Some((t, src)) = app.cur_tab().and_then(|t| Some((t, crate::joined::source(app, t)?))) else {
        return Default::default();
    };
    let (lines, inferred) = infer(sample(src));
    if lines.is_empty() {
        return Default::default();
    }
    let current = t.parse.delimiter().map(|d| d.label()).unwrap_or_default();
    let unnamed = t.parse.name.is_none();

    // (confidence, columns, typed, description, what it stands for)
    let mut all: Vec<(f64, usize, String, String, Option<String>)> = vec![];
    let saved = lf::load_custom_formats();
    let auto = lf::infer_log_pattern(&lines);
    let formats = saved.iter().map(|f| (f, true)).chain(lf::LOG_FORMATS.iter().chain(&auto).map(|f| (f, false)));
    let mut rated: Vec<_> =
        formats.map(|(f, is_saved)| (f.clone(), format_confidence(f, is_saved, &lines, &inferred))).collect();
    rated.extend(crate::wrappers::candidates(&lines, &saved, format_kind));
    for (f, conf) in rated {
        if lf::is_delimiter_word(&f.name) {
            continue;
        }
        // the name is what is typed: two of a name are told apart by number
        let mut name = f.name.clone();
        for i in 2.. {
            if !all.iter().any(|a| a.2.eq_ignore_ascii_case(&name)) {
                break;
            }
            name = format!("{} ({i})", f.name);
        }
        let names = f.column_names();
        let mark = match f.pattern == current {
            true if unnamed && f.name == lf::AUTO_DETECTED => " (current, Enter to save)",
            true => " (current)",
            false => "",
        };
        let desc = format!("{:.0}%: {}{mark}", conf * 100.0, short_list(&names));
        all.push((conf, names.len(), name, desc, Some(format!("{}\u{0}{}", f.name, f.pattern))));
    }
    for (conf, v, columns) in delimiter_entries(src, &lines, &inferred, history) {
        // a format chosen by name is in the history by its name
        if all.iter().any(|a| a.2.eq_ignore_ascii_case(&v)) {
            continue;
        }
        let mark = if in_use(t, &v) { " (current)" } else { "" };
        all.push((conf, 0, v, format!("{:.0}%{columns}{mark}", conf * 100.0), None));
    }
    all.sort_by(|a, b| b.0.total_cmp(&a.0).then(b.1.cmp(&a.1)));

    let values = all.iter().filter_map(|a| Some((a.2.clone(), a.4.clone()?))).collect();
    (all.into_iter().map(|a| (a.2, a.3)).collect(), values)
}

/// Whether the tab is split this way already.
pub fn in_use(t: &Tab, value: &str) -> bool {
    ingest::parse_delimiter_input(value).is_ok_and(|d| t.parse.delimiter().is_some_and(|c| c.label() == d.label()))
}

pub fn chosen(app: &mut App, v: &str) {
    let Some((name, value)) = v.split_once('\u{0}') else { return };
    if let Some(t) = app.cur_tab().filter(|t| in_use(t, value)) {
        // a guessed format in use can still be saved, with better names
        if name == lf::AUTO_DETECTED && t.parse.name.is_none() {
            crate::actions::offer_save(app, value);
        }
        return;
    }
    if name.is_empty() {
        crate::actions::switch_delimiter(app, value);
    } else {
        crate::actions::apply_log_format(app, name, value);
    }
}

/// What the `D` or `d` prompt would split by on Enter.
struct Typed {
    value: String,
    /// The log format it is, if one: `D` lists them by name.
    name: String,
    /// A suggestion or a whole delimiter, not a part of a regex or name:
    /// worth a message when it splits nothing.
    highlighted: bool,
    /// `d`: split the cursor column, not the lines.
    column: bool,
}

/// While the groups of a regex are being named, it is the regex with the
/// names so far.
fn typed(app: &App) -> Option<Typed> {
    let p = app.prompt.as_ref()?;
    if p.id == "regex_wizard_name_input" {
        let w = app.wizard.as_ref()?;
        let value = crate::screens::inject_group_names(&w.original, &w.names);
        return Some(Typed { value, name: String::new(), highlighted: false, column: w.context == "column_delimiter" });
    }
    let column = p.id == "column_delimiter_input";
    if !column && p.id != "delimiter_input" {
        return None;
    }
    let format = |v: &str| p.input.value_of(v).and_then(|f| f.split_once('\u{0}').map(|(n, v)| (n.to_string(), v.to_string())));
    if let Some(item) = p.input.highlight().and_then(|i| p.input.items().get(i)) {
        let (name, value) = format(item).unwrap_or_else(|| (String::new(), item.clone()));
        return Some(Typed { value, name, highlighted: true, column });
    }
    let v = p.input.text();
    if let Some((name, value)) = format(v) {
        return Some(Typed { value, name, highlighted: true, column });
    }
    // Letters are the start of a format's name more often than a delimiter:
    // do not split on the `h` of `haproxy`.
    let word = v.chars().any(char::is_alphanumeric) && v.chars().all(|c| c.is_alphanumeric() || c == ' ');
    let known = || lf::is_delimiter_word(v) || column && lf::by_name(v.trim()).is_some();
    (!v.is_empty() && (!word || known())).then(|| Typed {
        value: v.to_string(),
        name: String::new(),
        highlighted: lf::is_delimiter_word(v) || v.trim().is_empty(),
        column,
    })
}

/// Show the column split that the `d` prompt would make.
fn refresh_column(app: &mut App, value: String, highlighted: bool) {
    let Some(t) = app.cur_tab() else { return };
    let n = t.buf.as_ref().map_or(0, |b| b.len()).min(PREVIEW);
    let key = (t.pane_id, format!("\u{1}{value}"), n);
    if app.preview.as_ref().is_some_and(|p| p.key == key) {
        return;
    }
    let shown = match build_column(app, &value) {
        Ok(s) => Some(s),
        Err(e) => {
            // half a regex is no news to who is typing it
            if let Some(e) = e.filter(|_| highlighted) {
                app.cur_tab_mut().unwrap().flash(e);
            }
            None
        }
    };
    put(app, key, shown);
}

/// Show a preview, scrolled as before if it is the same one with more rows.
fn put(app: &mut App, key: (usize, String, usize), mut shown: Option<(Tab, Data)>) {
    if let (Some(Preview { key: was, shown: Some((old, _)) }), Some((new, _))) = (&app.preview, &mut shown) {
        if (was.0, &was.1) == (key.0, &key.1) {
            (new.row, new.col, new.into) = (old.row, old.col, old.into);
            (new.scroll_x, new.scroll_y, new.free_scroll) = (old.scroll_x, old.scroll_y, old.free_scroll);
            (new.view_w, new.show_from_cursor) = (old.view_w, old.show_from_cursor);
        }
    }
    app.preview = Some(Preview { key, shown });
}

/// The split on a copy of the rows around the cursor, or why there is none.
fn build_column(app: &App, value: &str) -> Result<(Tab, Data), Option<String>> {
    let cols = crate::actions::column_split(app, value)?;
    let t = app.cur_tab().ok_or(None)?;
    let buf = t.buf.as_ref().ok_or(None)?;
    let total = buf.len();
    let from = t.row.saturating_sub(PREVIEW / 2).min(total.saturating_sub(PREVIEW));
    let to = total.min(from + PREVIEW);
    let (b, d) = buf.excerpt(app.data_of(t), from, to).ok_or(None)?;

    let mut tab = Tab::new_pub(t.pane_id, t.name.clone(), t.stream, 0, t.parse.merged);
    tab.parse = t.parse.clone();
    tab.buf = Some(b);
    (tab.row, tab.col) = (t.row.saturating_sub(from), t.col);
    (tab.scroll_y, tab.scroll_x) = (t.scroll_y.saturating_sub(from), t.scroll_x);
    tab.highlights = t.highlights.clone();
    tab.agent_created = t.agent_created;
    let names = crate::actions::insert_derived(&mut tab, cols)?;
    let b = tab.buf.as_mut().unwrap();
    b.columns_added(&d);
    let new: Vec<usize> = names.iter().filter_map(|n| b.col_index(n)).collect();
    if !(0..b.len()).any(|i| new.iter().any(|&c| !b.cell(&d, i, c).is_empty())) {
        return Err(Some("It matches none of the rows around the cursor".into()));
    }
    let what = if new.len() == 1 { "1 new column".to_string() } else { format!("{} new columns", new.len()) };
    tab.flash(if total > PREVIEW { format!("Preview of {PREVIEW} rows: {what}") } else { format!("Preview: {what}") });
    Ok((tab, d))
}

/// Bring the preview in line with the highlighted option.
pub fn refresh(app: &mut App) {
    let typed = typed(app);
    if let Some(Typed { value, highlighted, column: true, .. }) = typed {
        return refresh_column(app, value, highlighted);
    }
    // the text of a prompt may not be a delimiter, or not one of these lines
    let quiet = typed.as_ref().is_some_and(|t| !t.highlighted);
    let value = typed.map(|t| format!("{}\u{0}{}", t.name, t.value));
    let key = value.and_then(|v| {
        let t = app.cur_tab()?;
        // more lines coming in matter until the preview is full
        let n = line_ids(crate::joined::source(app, t)?).1.min(PREVIEW);
        Some((t.pane_id, v, n))
    });
    let Some(key) = key else {
        app.preview = None;
        return;
    };
    if app.preview.as_ref().is_some_and(|p| p.key == key) {
        return;
    }
    let (name, value) = key.1.split_once('\u{0}').unwrap_or_default();
    let t = app.cur_tab().unwrap();
    let mut shown = None;
    if !in_use(t, value) {
        if delimiter_compiles(value) {
            shown = crate::joined::source(app, t).and_then(|s| build(t, s, name, value)).filter(splits);
        }
        if shown.is_none() && !quiet {
            // spaces would not show in the message
            let spaces = ingest::parse_delimiter_input(value).ok().filter(Delimiter::is_space);
            let name = spaces.map_or(value.to_string(), |d| d.display());
            let msg = match value {
                "json" => "No complete JSON object in these lines".to_string(),
                _ => format!("{name} does not split these lines"),
            };
            app.cur_tab_mut().unwrap().flash(msg);
        }
    }
    put(app, key, shown);
}

/// `D` refuses what is not a regex, even for a plain delimiter.
fn delimiter_compiles(v: &str) -> bool {
    lf::is_delimiter_word(v) || fancy_regex::Regex::new(&crate::delimiter::to_rust_regex(v)).is_ok()
}

/// Whether the delimiter made anything of the lines.
fn splits((t, _): &(Tab, Data)) -> bool {
    let Some(b) = &t.buf else { return false };
    let whole = matches!(t.parse.delimiter(), Some(Delimiter::Raw | Delimiter::Json | Delimiter::Regex { .. }));
    b.len() > 0 && (whole || b.visible().len() > 1)
}

/// What choosing `value` would show: the same switch, on a copy of the first lines.
fn build(t: &Tab, src: Source, name: &str, value: &str) -> Option<(Tab, Data)> {
    let total = line_ids(src).1;
    let joined = (value == "json").then(|| crate::joined::preview(src.1, &src.0.tables[src.2], &src.0.lines)).flatten();
    let objects = joined.is_some();
    let (mut d, mut p) = joined.unwrap_or_else(|| first_lines(src));

    let mut b = ingest::switch_delimiter(&mut d, &mut p, &Buffer::new(0, vec![]), value, &mut Default::default())?;
    d.catch_up();
    b.rebuild(&d);
    if !name.is_empty() && name != lf::AUTO_DETECTED {
        p.name = Some(name.to_string());
    }
    let mut tab = Tab::new_pub(t.pane_id, t.name.clone(), t.stream, 0, p.merged);
    tab.parse = p;
    tab.buf = Some(b);
    tab.highlights = t.highlights.clone();
    tab.agent_created = t.agent_created;
    let lines = d.lines.len();
    let fit = tab.rows() + usize::from(tab.parse.splitter.as_ref().is_some_and(|s| !ingest::no_header(s)));
    tab.flash(if objects && total > crate::joined::PREVIEW {
        format!("Preview of the first {} rows", crate::app::commas(tab.rows()))
    } else if objects {
        "Preview".to_string()
    } else if fit * 2 < lines {
        // few rows: say where the others went
        format!("Preview: only {fit} of the {}{lines} lines fit", if total > PREVIEW { "first " } else { "" })
    } else if total > PREVIEW {
        format!("Preview of the first {PREVIEW} lines")
    } else {
        "Preview".to_string()
    });
    Some((tab, d))
}

/// A copy of the first lines, split as they are now.
fn first_lines(src: Source) -> (Data, ingest::Parse) {
    let (d, p, table) = src;
    let table = &d.tables[table];
    let lead = line_ids(src).0;
    let plan = &table.plan[..table.plan.len().min(PREVIEW.saturating_sub(lead.len()).max(1))];

    let mut lines = Lines::default();
    lines.sources = d.lines.sources.clone();
    let mut at: HashMap<u32, u32> = HashMap::new();
    for &i in lead.iter().chain(plan) {
        at.entry(i).or_insert_with(|| {
            let k = i as usize;
            lines.push(d.lines.get(k), d.lines.arrival[k], d.lines.source[k]);
            lines.len() as u32 - 1
        });
    }
    let map = |v: &[u32]| v.iter().map(|i| at[i]).collect::<Vec<_>>();
    let mut p = p.clone();
    p.start = 0;
    p.preamble = map(&p.preamble);
    p.header = p.header.map(|h| at[&h]);
    let old = Table::with_plan(table.splitter.clone(), table.width, map(plan), lines.len());
    (Data { lines, tables: vec![old], ..Default::default() }, p)
}

/// Draw with the preview standing in for the current tab.
pub fn with_preview(app: &mut App, draw: impl FnOnce(&mut App)) {
    refresh(app);
    let mut pv = app.preview.take();
    swap(app, &mut pv);
    if pv.as_ref().is_some_and(|p| p.shown.is_some()) {
        app.ensure_widths();
    }
    draw(app);
    swap(app, &mut pv);
    app.preview = pv;
}

/// Act on the preview as if it were the current tab.  Returns whether there is one.
pub fn on_preview(app: &mut App, act: impl FnOnce(&mut App)) -> bool {
    if !app.preview.as_ref().is_some_and(|p| p.shown.is_some()) {
        return false;
    }
    let mut pv = app.preview.take();
    swap(app, &mut pv);
    act(app);
    swap(app, &mut pv);
    app.preview = pv;
    true
}

fn swap(app: &mut App, pv: &mut Option<Preview>) {
    let Some((tab, data)) = pv.as_mut().and_then(|p| p.shown.as_mut()) else { return };
    if let Some((_, at)) = &mut tab.flash {
        *at = std::time::Instant::now();
    }
    let g = &mut app.groups[app.cur_group];
    let stream = tab.stream;
    std::mem::swap(&mut g.tabs[g.cur], tab);
    std::mem::swap(&mut app.streams[stream].data, data);
}
