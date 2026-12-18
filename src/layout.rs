//! `P`: the list of ways to split the lines, likeliest first, and the
//! preview of the highlighted one.
//!
//! The preview is a tab of its own over a copy of the first lines, drawn in
//! place of the current tab. The tab itself is not touched until Enter.

use std::collections::HashMap;

use crate::app::{App, Severity, Tab};
use crate::buffer::{Buffer, Data};
use crate::delimiter::{self, Delimiter, Splitter};
use crate::ingest;
use crate::logformats as lf;
use crate::store::{Lines, Table};

pub const SELECT: &str = "log_format_select";
/// Lines looked at to rate the formats, taken from all over the buffer.
const SAMPLE: usize = 200;
/// Lines shown in the preview, from the top: where Enter leads.
const PREVIEW: usize = 200;

pub struct Preview {
    key: (usize, String, usize),
    /// None: the highlighted one is in use already, or cannot read the lines.
    pub shown: Option<(Tab, Data)>,
}

/// The tab's lines: those before the header, the header, then the rest.
fn line_ids(t: &Tab, d: &Data) -> Option<(Vec<u32>, usize)> {
    let plan = &d.tables[t.buf.as_ref()?.table].plan;
    let mut lead = t.parse.preamble.clone();
    lead.extend(t.parse.header.filter(|h| plan.first() != Some(h)));
    Some((lead.clone(), lead.len() + plan.len()))
}

/// Up to `SAMPLE` lines: the first ones, then blocks spread evenly.
fn sample<'a>(t: &Tab, d: &'a Data) -> Vec<&'a str> {
    let Some((lead, n)) = line_ids(t, d) else { return vec![] };
    let plan = &d.tables[t.buf.as_ref().unwrap().table].plan;
    let at = |i: usize| d.lines.get(*lead.get(i).unwrap_or_else(|| &plan[i - lead.len()]) as usize);
    if n <= SAMPLE {
        return (0..n).map(at).collect();
    }
    const BLOCKS: usize = 10;
    let size = SAMPLE / BLOCKS;
    (0..BLOCKS).flat_map(|b| { let s = b * (n - size) / (BLOCKS - 1); s..s + size }).map(at).collect()
}

/// The share of the lines that `d` splits into the usual number of columns,
/// if that is more than one.
fn share(d: &Delimiter, lines: &[&str]) -> f64 {
    let mut sp = Splitter::new(d.clone());
    (sp.column_positions, sp.max_fields) = delimiter::detect_space_splitting_strategy(lines, d);
    let lines: Vec<_> = lines.iter().filter(|l| !l.trim().is_empty()).collect();
    let mut widths: HashMap<usize, usize> = HashMap::new();
    for l in &lines {
        let n = match d {
            Delimiter::Json => matches!(crate::pyfmt::json_loads(l), Ok(serde_json::Value::Object(_))) as usize * 2,
            _ => sp.split(l).map_or(0, |c| c.len()),
        };
        if n > 1 {
            *widths.entry(n).or_default() += 1;
        }
    }
    widths.values().max().map_or(0.0, |&m| m as f64 / lines.len() as f64)
}

/// `P`: every way to split the lines, the likeliest first.
pub fn choose(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    let lines = sample(t, app.data_of(t));
    if lines.is_empty() {
        app.notify("No data to analyze", Severity::Warning);
        return;
    }
    let current = t.parse.delimiter().map(|d| d.label()).unwrap_or_default();
    let inferred = delimiter::infer_delimiter(&ingest::sample_lines(&lines, 15));
    let mark = |pattern: &str| if pattern == current { " [dim](current)[/dim]" } else { "" };
    // rounded down, so that 100% means every line
    let pct = |r: f64| format!(" [dim]{}% of lines[/dim]", (r * 100.0).floor());
    let format = |f: &lf::LogFormat| {
        let names = f.column_names();
        let mut cols = names.iter().take(5).cloned().collect::<Vec<_>>().join(", ");
        if names.len() > 5 {
            cols.push_str(&format!(" +{}", names.len() - 5));
        }
        let label = crate::markup::escape(&format!("{} ({cols})", f.name));
        let label = format!("{label}{}{}", pct(lf::matched(f, &lines)), mark(&f.pattern));
        (label, format!("{}\u{0}{}", f.name, f.pattern))
    };

    let saved = lf::load_custom_formats();
    let mut fits = lf::detect_with_inferred_from(&saved, &lines, 0.6);
    fits.retain(|(f, _)| !lf::table_fits_better(f, &lines, &inferred));
    // (score, option); a saved format gets a head start, but one that leaves
    // out many lines does not pass a better match
    let mut likely: Vec<(f64, (String, String))> = fits
        .iter()
        .map(|(f, score)| (score - f.priority + f.priority.min(30.0), format(f)))
        .collect();

    let mut delims: Vec<(String, String)> = vec![];
    for (value, d) in [
        (",", Delimiter::Str(",".into())),
        ("\\t", Delimiter::Str("\t".into())),
        ("space", Delimiter::Space),
        ("space+", Delimiter::DoubleSpace),
        ("|", Delimiter::Str("|".into())),
        (";", Delimiter::Str(";".into())),
        (":", Delimiter::Str(":".into())),
        ("json", Delimiter::Json),
        ("raw", Delimiter::Raw),
    ] {
        let value = format!("\u{0}{value}");
        let label = |r: &str| format!("{}{r}{}", d.display(), mark(&d.label()));
        let r = if matches!(d, Delimiter::Raw) { 0.0 } else { share(&d, &lines) };
        let is_inferred = d.label() == inferred.label();
        let header = if matches!(d, Delimiter::Json) { None } else { lf::header_columns(&lines, &d) };
        // nearly any character splits some logs evenly, so ask for more than that
        if r >= 0.6 && (is_inferred || header.is_some() || matches!(d, Delimiter::Json)) {
            let bonus = if matches!(d, Delimiter::Json) { 50 } else { header.unwrap_or(0) * 2 + is_inferred as usize };
            likely.push((r * 100.0 + bonus as f64, (label(&pct(r)), value)));
        } else {
            delims.push((label(""), value));
        }
    }
    likely.sort_by(|a, b| b.0.total_cmp(&a.0));

    let listed = |f: &&lf::LogFormat| !fits.iter().any(|(g, _)| g.name == f.name && g.pattern == f.pattern);
    let sections: [(&str, Vec<(String, String)>); 4] = [
        ("Most likely", likely.into_iter().map(|(_, o)| o).collect()),
        ("Delimiters", delims),
        ("Saved formats", saved.iter().filter(listed).map(format).collect()),
        ("Built-in formats", lf::LOG_FORMATS.iter().filter(listed).map(format).collect()),
    ];
    let mut opts = vec![];
    for (title, items) in sections {
        if !items.is_empty() {
            opts.push((format!("[dim]── {title} ──[/dim]"), "separator".to_string()));
            opts.extend(items);
        }
    }
    app.open_select(SELECT, "Choose a log format or delimiter", opts, None);
}

/// Whether the tab is split this way already.
fn in_use(t: &Tab, value: &str) -> bool {
    ingest::parse_delimiter_input(value).is_ok_and(|d| t.parse.delimiter().is_some_and(|c| c.label() == d.label()))
}

pub fn chosen(app: &mut App, v: &str) {
    let Some((name, value)) = v.split_once('\u{0}') else { return };
    if app.cur_tab().is_some_and(|t| in_use(t, value)) {
        return;
    }
    if name.is_empty() {
        crate::actions::switch_delimiter(app, value);
    } else {
        crate::actions::apply_log_format(app, name, value);
    }
}

/// Bring the preview in line with the highlighted option.
pub fn refresh(app: &mut App) {
    let value = app.select.as_ref().filter(|s| s.id == SELECT).and_then(|s| {
        let i = *s.shown().get(s.sel)?;
        (!s.is_sep(i)).then(|| s.options[i].1.clone())
    });
    let key = value.and_then(|v| {
        let t = app.cur_tab()?;
        // more lines coming in matter until the preview is full
        let n = line_ids(t, app.data_of(t))?.1.min(PREVIEW);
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
        shown = build(t, app.data_of(t), name, value);
        if shown.is_none() {
            let msg = format!("These lines cannot be read as {value}");
            app.cur_tab_mut().unwrap().flash(msg);
        }
    }
    app.preview = Some(Preview { key, shown });
}

/// What choosing `value` would show: the same switch, on a copy of the first lines.
fn build(t: &Tab, d: &Data, name: &str, value: &str) -> Option<(Tab, Data)> {
    let table = &d.tables[t.buf.as_ref()?.table];
    let (lead, total) = line_ids(t, d)?;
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
    let mut p = t.parse.clone();
    p.start = 0;
    p.preamble = map(&p.preamble);
    p.header = p.header.map(|h| at[&h]);
    let old = Table::with_plan(table.splitter.clone(), table.width, map(plan), lines.len());
    let mut d = Data { lines, tables: vec![old] };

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
    tab.flash(if total > PREVIEW { format!("Preview of the first {PREVIEW} lines") } else { "Preview".to_string() });
    Some((tab, d))
}

/// Draw with the preview standing in for the current tab.
pub fn with_preview(app: &mut App, draw: impl FnOnce(&mut App)) {
    refresh(app);
    let mut pv = app.preview.take();
    swap(app, &mut pv);
    draw(app);
    swap(app, &mut pv);
    app.preview = pv;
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
