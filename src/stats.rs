//! Column aggregations (`a`) and row accounting (`=`, accounting.py).

use std::borrow::Cow;
use std::collections::HashMap;

use rayon::prelude::*;
use serde_json::{Map, Value as J, json};

use crate::aggregate::{Accumulator, Func};
use crate::app::{App, Severity, commas};
use crate::buffer::{ARRIVAL, Buffer, COUNT, Data, Derive, Filter, SOURCE, Src, is_metadata};
use crate::delimiter::Delimiter;
use crate::expr::{Kind, Value};
use crate::ingest::Parse;
use crate::pyfmt::{py_repr, py_strip};
use crate::types::ColumnType;

/// `a`: stats over the cursor column's displayed values.
pub fn column_aggregations(b: &Buffer, d: &Data, c: usize) -> Option<String> {
    let n = b.len();
    if n == 0 {
        return None;
    }
    let vals: Vec<String> = (0..n).into_par_iter().map(|i| b.cell(d, i, c).into_owned()).collect();
    let mut distinct: ahash::AHashSet<&str> = ahash::AHashSet::new();
    for v in &vals {
        distinct.insert(v.as_str());
    }
    let mut parts = vec![format!("Count: {}", commas(n)), format!("Distinct: {}", commas(distinct.len()))];
    if b.columns[c].effective_type() == Some(ColumnType::Datetime) {
        let hint = b.columns[c].hint.as_ref();
        let mut lo: Option<(f64, &str)> = None;
        let mut hi: Option<(f64, &str)> = None;
        let mut skipped = 0usize;
        for v in &vals {
            match crate::types::datetime_sort_value(v, hint).or_else(|| crate::types::try_parse_datetime(v)) {
                Some(t) => {
                    if lo.is_none_or(|(x, _)| t < x) {
                        lo = Some((t, v));
                    }
                    if hi.is_none_or(|(x, _)| t > x) {
                        hi = Some((t, v));
                    }
                }
                None => skipped += 1,
            }
        }
        if let (Some(l), Some(h)) = (lo, hi) {
            parts.push(format!("Earliest: {}", l.1));
            parts.push(format!("Latest: {}", h.1));
        }
        if skipped > 0 {
            parts.push(format!("({} non-date skipped)", commas(skipped)));
        }
    } else {
        let mut acc = vals
            .par_chunks(65_536)
            .map(|ch| {
                let mut a = Accumulator::new(false);
                for v in ch {
                    a.add(v);
                }
                a
            })
            .collect::<Vec<_>>()
            .into_iter()
            .fold(Accumulator::new(false), |mut a, b| {
                a.merge(b);
                a
            });
        if acc.inexact {
            // a rounded sum depends on the order: add as Python does, in turn
            acc = Accumulator::new(false);
            vals.iter().for_each(|v| acc.add(v));
        }
        if acc.numbers > 0 {
            let mean = acc.mean();
            let avg = crate::aggregate::round_average(&mean, acc.places());
            let avg_exact = !acc.inexact && avg == mean;
            parts.push(format!("Sum: {}", format_statistic(acc.total(), !acc.inexact)));
            parts.push(format!("Avg: {}", format_statistic(&avg, avg_exact)));
            parts.push(format!("Min: {}", format_statistic(acc.minimum().unwrap(), true)));
            parts.push(format!("Max: {}", format_statistic(acc.maximum().unwrap(), true)));
            let skipped = acc.other + acc.blank;
            if skipped > 0 {
                parts.push(format!("({} non-numeric skipped)", commas(skipped as usize)));
            }
        }
    }
    Some(parts.join(" | "))
}

/// operations.py `format_statistic`: every digit with thousands
/// separators, E notation past 1E+30, `≈` when rounded.
pub fn format_statistic(v: &crate::dec::Dec, exact: bool) -> String {
    let a = v.adjusted();
    let t = if !v.is_zero() && !(-30 < a && a < 30) { v.normalize().to_sci() } else { v.to_plain_grouped() };
    if exact { t } else { format!("≈{t}") }
}

/// Rows the expression filters or `let` columns could not evaluate.
/// `_warn_not_evaluated`'s sentences: per `:where` filter, the rows it
/// left out because it could not be evaluated; per `:let` column, the kept
/// rows it gave an empty value.
pub fn expression_warnings(b: &Buffer, d: &Data) -> Vec<String> {
    let mut out = vec![];
    for (fi, n) in b.not_evaluated_by_filter(d) {
        out.push(format!(
            "{}: {} row{} could not be evaluated and were left out",
            filter_label(&b.filters[fi]),
            commas(n),
            if n != 1 { "s" } else { "" }
        ));
    }
    let exprs: Vec<(&str, &crate::expr::Expr, Vec<Option<usize>>)> = b
        .columns
        .iter()
        .filter_map(|c| match &c.src {
            Src::Derived(crate::buffer::Derive::Expr(e)) => {
                Some((c.name.as_str(), &**e, e.columns.iter().map(|c| b.col_index(c)).collect()))
            }
            _ => None,
        })
        .collect();
    if exprs.is_empty() {
        return out;
    }
    let kept = b.kept_rows(d);
    let empty: Vec<usize> = kept
        .par_iter()
        .fold(
            || vec![0usize; exprs.len()],
            |mut acc, &r| {
                for (i, (_, e, cols)) in exprs.iter().enumerate() {
                    let cells: Vec<Option<String>> =
                        cols.iter().map(|c| c.map(|c| b.row_cell(d, r as usize, c).into_owned())).collect();
                    let get = |k: usize| cells.get(k).and_then(|c| c.as_deref());
                    if e.eval(&get).is_none() {
                        acc[i] += 1;
                    }
                }
                acc
            },
        )
        .reduce(|| vec![0usize; exprs.len()], |a, b| a.iter().zip(&b).map(|(x, y)| x + y).collect());
    for ((name, e, _), n) in exprs.iter().zip(empty) {
        if n > 0 {
            out.push(format!(
                "column '{name}' = {}: could not be evaluated for {} of {} rows, which have an empty value",
                e.source,
                commas(n),
                commas(kept.len())
            ));
        }
    }
    out
}


pub const SOURCE_INPUT: &str = "input";
pub const SOURCE_VIEW: &str = "view";
const HEADER_SEARCH_LINES: usize = 1000;
const MAX_EXAMPLES: usize = 3;
/// aggregates.py SUM_DIGITS: sums longer than this are rounded.
const SUM_DIGITS: u32 = crate::aggregate::SUM_DIGITS;
const EXAMPLE_WIDTH: usize = 120;

/// Where a view's rows come from: (kind, segments of line indexes).
/// Must agree with accounting's `_source_segments`.
pub fn source_segments(b: &Buffer, d: &Data, merged: bool) -> (&'static str, Vec<Vec<u32>>) {
    let t = &d.tables[b.table];
    if !t.follow {
        return (SOURCE_VIEW, vec![t.plan.clone()]);
    }
    let n = d.lines.len() as u32;
    if merged && d.lines.sources.len() > 1 {
        let mut segs: Vec<Vec<u32>> = vec![vec![]; d.lines.sources.len()];
        for i in 0..n {
            segs[d.lines.source[i as usize] as usize].push(i);
        }
        return (SOURCE_INPUT, segs);
    }
    (SOURCE_INPUT, vec![(0..n).collect()])
}

fn delimiter_label(d: Option<&Delimiter>) -> String {
    match d {
        Some(Delimiter::Regex { .. }) => "regex".into(),
        Some(Delimiter::Str(s)) if s == "," => "comma".into(),
        Some(Delimiter::Str(s)) if s == "\t" => "tab".into(),
        Some(Delimiter::Str(s)) => s.clone(),
        Some(Delimiter::Space) => "space".into(),
        Some(Delimiter::DoubleSpace) => "space-aligned".into(),
        Some(Delimiter::Raw) => "raw".into(),
        Some(Delimiter::Json) => "json".into(),
        None => "None".into(),
    }
}

pub fn filter_label(f: &Filter) -> String {
    if f.expr.is_some() {
        return format!("where {}", f.text);
    }
    let w = f.column.as_deref().unwrap_or("any column");
    format!("{w} {} /{}/", if f.exclude { "!~" } else { "=~" }, f.text)
}

fn example(line: &str) -> String {
    let l = line.trim_end_matches(['\r', '\n']);
    if l.chars().count() <= EXAMPLE_WIDTH {
        l.to_string()
    } else {
        format!("{}…", l.chars().take(EXAMPLE_WIDTH - 1).collect::<String>())
    }
}

fn some(parts: Vec<String>) -> String {
    let n = parts.len();
    let mut s = parts.into_iter().take(5).collect::<Vec<_>>().join("; ");
    if n > 5 {
        s.push_str(&format!("; and {} more", commas(n - 5)));
    }
    s
}

/// The data lines of the source: (lines, preamble lines, header lines, notes).
fn strip_non_data(
    kind: &str,
    segs: Vec<Vec<u32>>,
    d: &Data,
    p: &Parse,
) -> (Vec<u32>, usize, usize, Vec<String>) {
    if kind != SOURCE_INPUT {
        return (segs.into_iter().flatten().collect(), 0, 0, vec![]);
    }
    let headered = p.splitter.as_ref().is_some_and(|s| !crate::ingest::no_header(s));
    let header = p.header.map(|h| py_strip(d.lines.get(h as usize)).to_string()).unwrap_or_default();
    let (mut data, mut n_pre, mut n_head, mut notes) = (vec![], 0, 0, vec![]);
    for (i, mut seg) in segs.into_iter().enumerate() {
        let pre = &p.preamble;
        if i == 0 && !pre.is_empty() && seg.len() >= pre.len() && seg[..pre.len()] == pre[..] {
            seg.drain(..pre.len());
            n_pre = pre.len();
        }
        if headered && !seg.is_empty() {
            let at = seg
                .iter()
                .take(HEADER_SEARCH_LINES)
                .position(|&l| py_strip(d.lines.get(l as usize)) == header);
            match at {
                Some(a) => {
                    seg.remove(a);
                    n_head += 1;
                }
                None if i == 0 => notes.push(
                    "the header line was not found in the input, so every line was counted as data".to_string(),
                ),
                None => {}
            }
        }
        data.extend(seg);
    }
    (data, n_pre, n_head, notes)
}

type Key = Vec<String>;

#[derive(Default)]
struct Part {
    unparsed: usize,
    blank: usize,
    examples: Vec<String>,
    drops: Vec<usize>,
    not_eval: Vec<usize>,
    not_eval_ex: Vec<Vec<String>>,
    kept: usize,
    expr_empty: Vec<usize>,
    extract_n: Vec<usize>,
    keys: Vec<Key>,
    groups: HashMap<Key, (u64, Vec<Accumulator>)>,
}

/// `account`: recount the view from its source lines and compare with what
/// it shows (accounting.py `_recount`), as the JSON-ready dict Python
/// returns.  `streaming`: the input has not reached its end.
pub fn account(b: &Buffer, d: &Data, p: &Parse, streaming: bool) -> J {
    let t = &d.tables[b.table];
    let (kind, segs) = source_segments(b, d, p.merged);
    let source_lines: usize = segs.iter().map(|s| s.len()).sum();
    let (data, n_pre, n_head, mut notes) = strip_non_data(kind, segs, d, p);
    let mut steps: Vec<J> = vec![];
    let mut unverified: Vec<String> = vec![];
    let mut problems: Vec<String> = vec![];
    let mut remaining = source_lines as i64;
    let mut drop = |steps: &mut Vec<J>, step: &str, detail: String, dropped: usize, extra: Map<String, J>| {
        let mut m = Map::new();
        m.insert("step".into(), json!(step));
        m.insert("detail".into(), json!(detail));
        m.insert("rows_in".into(), json!(remaining));
        m.insert("rows_out".into(), json!(remaining - dropped as i64));
        m.insert("dropped".into(), json!(dropped));
        m.extend(extra);
        steps.push(J::Object(m));
        remaining -= dropped as i64;
    };
    if n_pre > 0 {
        drop(&mut steps, "preamble", "lines before the header".into(), n_pre, Map::new());
    }
    if n_head > 0 {
        drop(&mut steps, "header", "column names".into(), n_head, Map::new());
    }

    // Filters on what nless adds are reported, not recounted.
    let filter_meta = |f: &Filter| -> bool {
        f.expr.is_none() && f.column.as_deref().is_some_and(|c| is_metadata(c) || b.col_index(c).is_some_and(|i| matches!(b.columns[i].src, Src::Aggregate(_))))
    };
    let mut countable: Vec<&Filter> = b.filters.iter().filter(|f| !filter_meta(f)).collect();
    for f in &b.filters {
        if filter_meta(f) {
            unverified.push(format!(
                "a filter on '{}' cannot be recounted from the source lines",
                f.column.as_deref().unwrap_or("")
            ));
        } else if f.expr.is_some() && b.on_groups(f) {
            unverified.push(format!("a filter on '{}' cannot be recounted from the source lines", f.text));
        }
    }
    countable.retain(|f| f.expr.is_none() || !b.on_groups(f));
    let meta_on_screen: Vec<&str> = b
        .columns
        .iter()
        .filter(|c| (c.name == ARRIVAL || c.name == SOURCE) && !c.hidden)
        .map(|c| c.name.as_str())
        .collect();
    let is_any = |f: &Filter| f.expr.is_none() && f.column.is_none();
    if !meta_on_screen.is_empty() && b.filters.iter().any(is_any) {
        countable.retain(|f| !is_any(f));
        unverified.push(format!(
            "an any-column filter also searches {}, which cannot be recounted from the source lines",
            meta_on_screen.iter().map(|m| format!("'{m}'")).collect::<Vec<_>>().join(" and ")
        ));
    }
    if b.window.is_some() {
        unverified.push("a time window is active, and arrival times are not part of the source lines".into());
    }

    let resolved = b.resolve_filters(false);
    let fcols: Vec<(&Filter, Vec<Option<usize>>)> = countable
        .iter()
        .map(|f| {
            let cols = resolved
                .iter()
                .find(|(g, _)| std::ptr::eq(*g, *f))
                .map(|(_, c)| c.clone())
                .unwrap_or_else(|| f.columns().iter().map(|n| b.col_index(n)).collect());
            (*f, cols)
        })
        .collect();
    let refs = b.derive_refs();
    // computed columns: (name, expr, column, ask again when empty)
    let exprs: Vec<(&str, &crate::expr::Expr, usize, bool)> = b
        .columns
        .iter()
        .enumerate()
        .filter_map(|(j, c)| match &c.src {
            Src::Derived(Derive::Expr(e)) => Some((c.name.as_str(), &**e, j, !matches!(e.kind, Kind::Num | Kind::Bool))),
            _ => None,
        })
        .collect();
    // extracts, one per (pattern, source column)
    let mut extracts: Vec<(String, String, usize, Vec<String>, fancy_regex::Regex)> = vec![];
    for (j, c) in b.columns.iter().enumerate() {
        if let Src::Derived(Derive::Regex { column, pattern, re, .. }) = &c.src {
            let Some(src) = refs[j].first().copied().flatten() else { continue };
            // as compiled: the pattern with its flags
            let anchored = format!("^(?:{})", re.as_str());
            match extracts.iter_mut().find(|e| e.4.as_str() == anchored && &e.1 == column) {
                Some(e) => e.3.push(c.name.clone()),
                None => {
                    let Ok(re) = fancy_regex::Regex::new(&anchored) else { continue };
                    extracts.push((pattern.clone(), column.clone(), src, vec![c.name.clone()], re));
                }
            }
        }
    }
    let unique = !b.unique.is_empty();
    let key_cols: Vec<usize> = b.unique.iter().filter_map(|n| b.col_index(n)).collect();
    let (plan, targets) = if unique { b.group_plan() } else { (vec![], vec![]) };
    let nf = fcols.len();
    let width = t.width;
    let splitter = &t.splitter;

    let parts: Vec<Part> = data
        .par_chunks(16_384)
        .map(|ch| {
            let mut pt = Part {
                drops: vec![0; nf],
                not_eval: vec![0; nf],
                not_eval_ex: vec![vec![]; nf],
                expr_empty: vec![0; exprs.len()],
                extract_n: vec![0; extracts.len()],
                ..Default::default()
            };
            for &l in ch {
                let line = d.lines.get(l as usize);
                let parts = match splitter.split(line) {
                    Some(c) if c.len() == width => c,
                    _ => {
                        pt.unparsed += 1;
                        if py_strip(line).is_empty() {
                            pt.blank += 1;
                        } else if pt.examples.len() < MAX_EXAMPLES {
                            pt.examples.push(example(line));
                        }
                        continue;
                    }
                };
                let cells = b.recount_cells(d, &refs, &parts, l as usize);
                let cell = |c: usize| -> Cow<str> { Cow::Borrowed(cells[c].as_str()) };
                let mut rejected = None;
                for (fi, (f, cols)) in fcols.iter().enumerate() {
                    let matched = if let Some(e) = &f.expr {
                        let get = |i: usize| cols.get(i).copied().flatten().map(|c| cells[c].as_str());
                        matches!(e.matches(&get), Some(Value::Bool(true)))
                    } else if let Some(re) = &f.pattern {
                        match &f.column {
                            None => cols.iter().flatten().any(|&c| re.is_match(cell(c).as_ref()).unwrap_or(false)),
                            Some(_) => cols[0].is_some_and(|c| re.is_match(cell(c).as_ref()).unwrap_or(false)),
                        }
                    } else {
                        true
                    };
                    if matched == f.exclude {
                        rejected = Some(fi);
                        break;
                    }
                }
                if let Some(fi) = rejected {
                    pt.drops[fi] += 1;
                    let (f, cols) = &fcols[fi];
                    if let Some(e) = &f.expr {
                        let get = |i: usize| cols.get(i).copied().flatten().map(|c| cells[c].as_str());
                        if e.matches(&get).is_none() {
                            pt.not_eval[fi] += 1;
                            if pt.not_eval_ex[fi].len() < MAX_EXAMPLES {
                                pt.not_eval_ex[fi].push(example(line));
                            }
                        }
                    }
                    continue;
                }
                pt.kept += 1;
                for (n, (_, e, j, ask)) in exprs.iter().enumerate() {
                    if cells[*j].is_empty() && {
                        let r = &refs[*j];
                        let get = |i: usize| r.get(i).copied().flatten().map(|c| cells[c].as_str());
                        !*ask || e.eval(&get).is_none()
                    } {
                        pt.expr_empty[n] += 1;
                    }
                }
                for (n, e) in extracts.iter().enumerate() {
                    if !matches!(e.4.find(&cells[e.2]), Ok(Some(_))) {
                        pt.extract_n[n] += 1;
                    }
                }
                if unique {
                    let key: Key = key_cols.iter().map(|&c| cells[c].clone()).collect();
                    let entry = match pt.groups.get_mut(&key) {
                        Some(e) => e,
                        None => {
                            pt.keys.push(key.clone());
                            pt.groups
                                .entry(key)
                                .or_insert_with(|| (0, plan.iter().map(|&(_, track)| Accumulator::new(track)).collect()))
                        }
                    };
                    entry.0 += 1;
                    for (acc, &(c, _)) in entry.1.iter_mut().zip(&plan) {
                        acc.add(&cells[c]);
                    }
                }
            }
            pt
        })
        .collect();

    // fold the chunks in order
    let mut tot = Part {
        drops: vec![0; nf],
        not_eval: vec![0; nf],
        not_eval_ex: vec![vec![]; nf],
        expr_empty: vec![0; exprs.len()],
        extract_n: vec![0; extracts.len()],
        ..Default::default()
    };
    for pt in parts {
        tot.unparsed += pt.unparsed;
        tot.blank += pt.blank;
        for e in pt.examples {
            if tot.examples.len() < MAX_EXAMPLES {
                tot.examples.push(e);
            }
        }
        for i in 0..nf {
            tot.drops[i] += pt.drops[i];
            tot.not_eval[i] += pt.not_eval[i];
            for e in &pt.not_eval_ex[i] {
                if tot.not_eval_ex[i].len() < MAX_EXAMPLES {
                    tot.not_eval_ex[i].push(e.clone());
                }
            }
        }
        tot.kept += pt.kept;
        for (a, b) in tot.expr_empty.iter_mut().zip(pt.expr_empty) {
            *a += b;
        }
        for (a, b) in tot.extract_n.iter_mut().zip(pt.extract_n) {
            *a += b;
        }
        let mut g = pt.groups;
        for k in pt.keys {
            let (n, accs) = g.remove(&k).unwrap();
            match tot.groups.get_mut(&k) {
                Some(e) => {
                    e.0 += n;
                    for (a, o) in e.1.iter_mut().zip(accs) {
                        a.merge(o);
                    }
                }
                None => {
                    tot.keys.push(k.clone());
                    tot.groups.insert(k, (n, accs));
                }
            }
        }
    }
    let kept = tot.kept;

    let mut extra = Map::new();
    if tot.blank > 0 {
        extra.insert("blank".into(), json!(tot.blank));
    }
    if !tot.examples.is_empty() {
        extra.insert("examples".into(), json!(tot.examples));
    }
    drop(&mut steps, "parse", format!("split on {}", delimiter_label(p.delimiter())), tot.unparsed, extra);
    for (i, (f, _)) in fcols.iter().enumerate() {
        let mut extra = Map::new();
        if tot.not_eval[i] > 0 {
            extra.insert("not_evaluated".into(), json!(tot.not_eval[i]));
            extra.insert("examples".into(), json!(tot.not_eval_ex[i]));
        }
        drop(&mut steps, "filter", filter_label(f), tot.drops[i], extra);
    }
    for ((name, e, _, _), n) in exprs.iter().zip(&tot.expr_empty) {
        if *n > 0 {
            notes.push(format!(
                "column '{name}' = {}: could not be evaluated for {} of {} rows, which have an empty value",
                e.source,
                commas(*n),
                commas(kept)
            ));
        }
    }
    for (e, n) in extracts.iter().zip(&tot.extract_n) {
        if *n > 0 {
            let cols: Vec<String> = e.3.iter().map(|c| format!("'{c}'")).collect();
            notes.push(format!(
                "extract {}: {} of {} rows did not match the pattern and have an empty value",
                cols.join(", "),
                commas(*n),
                commas(kept)
            ));
        }
    }

    let shown_rows = b.len();
    let count_col = b.visible().into_iter().find(|&c| b.columns[c].name == COUNT && matches!(b.columns[c].src, Src::Count));
    let shown_count_sum: Option<u64> = if unique {
        count_col.map(|_| match &b.view.groups {
            Some(g) => b.view.order.iter().map(|&o| g.list[o as usize].count).sum(),
            None => 0,
        })
    } else {
        None
    };
    let mut expected_rows = kept;
    if b.window.is_some() {
        let after = if unique { shown_count_sum.map(|s| s as usize) } else { Some(shown_rows) };
        if let Some(after) = after {
            steps.push(json!({
                "step": "time_window",
                "detail": "rows outside the window",
                "rows_in": kept,
                "rows_out": after,
                "dropped": kept as i64 - after as i64,
                "verified": false,
            }));
        }
    }
    let live_keys = b.group_keys(d);
    let live: HashMap<&Key, u64> = match &b.view.groups {
        Some(g) => live_keys.iter().zip(&g.list).filter(|(_, gr)| gr.count > 0).map(|(k, gr)| (k, gr.count)).collect(),
        None => HashMap::new(),
    };
    if unique {
        expected_rows = tot.groups.len();
        steps.push(json!({
            "step": "group",
            "detail": format!("by {}", b.unique.join(", ")),
            "rows_in": kept,
            "groups": tot.groups.len(),
        }));
    }
    if unverified.is_empty() {
        if shown_rows != expected_rows {
            problems.push(format!(
                "the view shows {} {}, the recount gives {}",
                commas(shown_rows),
                if unique { "groups" } else { "rows" },
                commas(expected_rows)
            ));
        }
        if unique {
            if let Some(s) = shown_count_sum {
                if s as usize != kept {
                    problems.push(format!(
                        "the counts on screen sum to {}, but {} rows reached the grouping step",
                        commas(s as usize),
                        commas(kept)
                    ));
                }
            }
            let mut all: Vec<&Key> = live.keys().copied().chain(tot.groups.keys()).collect();
            all.sort();
            all.dedup();
            let differing: Vec<String> = all
                .into_iter()
                .filter(|k| live.get(k).copied().unwrap_or(0) != tot.groups.get(*k).map_or(0, |g| g.0))
                .map(|k| {
                    format!(
                        "'{}': view {}, recount {}",
                        k.join(", "),
                        commas(live.get(k).copied().unwrap_or(0) as usize),
                        commas(tot.groups.get(k).map_or(0, |g| g.0) as usize)
                    )
                })
                .collect();
            if !differing.is_empty() {
                problems.push(format!("group counts differ: {}", some(differing)));
            }
        }
    }

    let mut aggregates: Vec<J> = vec![];
    if unique && !targets.is_empty() {
        // numeric aggregates by plan index, in column order
        let mut by_plan: Vec<(usize, Vec<String>)> = vec![];
        for (c, p) in &targets {
            let Src::Aggregate(a) = &b.columns[*c].src else { continue };
            if a.func == Func::Distinct {
                continue;
            }
            let Some(p) = p else { continue };
            match by_plan.iter_mut().find(|e| e.0 == *p) {
                Some(e) => e.1.push(b.columns[*c].name.clone()),
                None => by_plan.push((*p, vec![b.columns[*c].name.clone()])),
            }
        }
        for (p, names) in by_plan {
            let (mut empty, mut other, mut groups, mut ex) = (0u64, 0u64, 0u64, None::<String>);
            let mut rounded = 0u64;
            for k in &tot.keys {
                let acc = &tot.groups[k].1[p];
                rounded += u64::from(acc.inexact);
                empty += acc.blank;
                other += acc.other;
                groups += u64::from(acc.other > 0);
                if ex.is_none() {
                    ex = acc.example.clone();
                }
            }
            if empty > 0 || other > 0 || rounded > 0 {
                let entry = json!({
                    "aggregates": names,
                    "empty": empty,
                    "not_numbers": other,
                    "groups": groups,
                    "example": ex,
                    "rounded": rounded,
                });
                notes.extend(left_out_messages(&entry));
                aggregates.push(entry);
            }
        }
        if unverified.is_empty() {
            let g = b.view.groups.as_ref();
            for (c, p) in &targets {
                let Src::Aggregate(a) = &b.columns[*c].src else { continue };
                let shown: HashMap<&Key, String> = match g {
                    Some(g) => live_keys
                        .iter()
                        .zip(&g.list)
                        .map(|(k, gr)| (k, b.group_target(*c).map(|t| gr.acc[t].text(a.func)).unwrap_or_default()))
                        .collect(),
                    None => HashMap::new(),
                };
                let recount: HashMap<&Key, String> = tot
                    .groups
                    .iter()
                    .map(|(k, (_, accs))| (k, p.map(|p| accs[p].text(a.func)).unwrap_or_default()))
                    .collect();
                let mut all: Vec<&Key> = shown.keys().chain(recount.keys()).copied().collect();
                all.sort();
                all.dedup();
                let differing: Vec<String> = all
                    .into_iter()
                    .filter(|k| shown.get(k) != recount.get(k))
                    .map(|k| {
                        format!(
                            "'{}': view {}, recount {}",
                            k.join(", "),
                            py_repr(shown.get(k).map_or("", |s| s)),
                            py_repr(recount.get(k).map_or("", |s| s))
                        )
                    })
                    .collect();
                if !differing.is_empty() {
                    problems.push(format!("{} differs: {}", b.columns[*c].name, some(differing)));
                }
            }
        }
    }
    if kind == SOURCE_VIEW {
        notes.push(
            "this view is not tied to an input, so only the rows it still holds were recounted; rows removed before it was built are not traced".into(),
        );
    }
    let mut reconciles = if unverified.is_empty() { json!(problems.is_empty()) } else { J::Null };
    if reconciles == json!(false) && streaming {
        reconciles = J::Null;
        unverified = vec![format!("input was still arriving while counting ({})", problems.join("; "))];
        problems.clear();
    }
    if d.lines.gone > 0 {
        notes.push(format!(
            "{} older lines were dropped (row limit or :drop) and are in no count here",
            commas(d.lines.gone)
        ));
    }
    let mut r = json!({
        "source": {"kind": kind, "lines": source_lines, "dropped_lines": d.lines.gone},
        "steps": steps,
        "expected": {"rows": expected_rows},
        "shown": {"rows": shown_rows},
        "reconciles": reconciles,
        "problems": problems,
        "unverified": unverified,
        "notes": notes,
    });
    if !aggregates.is_empty() {
        r["aggregates"] = J::Array(aggregates);
    }
    if unique {
        r["expected"]["sum_of_counts"] = json!(kept);
        r["shown"]["sum_of_counts"] = json!(shown_count_sum);
    }
    r
}

/// `left_out_messages`: what an aggregate could not use.
pub fn left_out_messages(e: &J) -> Vec<String> {
    let names: Vec<&str> = e["aggregates"].as_array().map(|a| a.iter().filter_map(|x| x.as_str()).collect()).unwrap_or_default();
    let names = names.join(", ");
    let mut out = vec![];
    let n = e["not_numbers"].as_u64().unwrap_or(0) as usize;
    if n > 0 {
        let groups = e["groups"].as_u64().unwrap_or(0) as usize;
        let cells = if n == 1 { "1 cell is not a number".to_string() } else { format!("{} cells are not numbers", commas(n)) };
        out.push(format!(
            "{names}: {cells} and {} left out (in {} group{}, e.g. '{}')",
            if n == 1 { "is" } else { "are" },
            commas(groups),
            if groups != 1 { "s" } else { "" },
            e["example"].as_str().unwrap_or("None")
        ));
    }
    let rounded = e["rounded"].as_u64().unwrap_or(0) as usize;
    if rounded > 0 {
        out.push(format!(
            "{names}: the sum of {} group{} has more than {} digits and is rounded",
            commas(rounded),
            if rounded != 1 { "s" } else { "" },
            SUM_DIGITS
        ));
    }
    let empty = e["empty"].as_u64().unwrap_or(0) as usize;
    if empty > 0 {
        out.push(format!("{names}: {} empty cell{} left out", commas(empty), if empty != 1 { "s" } else { "" }));
    }
    out
}

fn n_of(c: u64, w: &str) -> String {
    if c == 1 { format!("{} {w}", commas(c as usize)) } else { format!("{} {w}s", commas(c as usize)) }
}

fn int(v: &J) -> i64 {
    v.as_i64().unwrap_or(0)
}

fn fmt_i(n: i64) -> String {
    if n < 0 { format!("-{}", commas((-n) as usize)) } else { commas(n as usize) }
}

/// `summary`: one line.
pub fn summary(r: &J) -> String {
    let shown = &r["shown"];
    let rows = shown["rows"].as_u64().unwrap_or(0);
    let what = match shown.get("sum_of_counts") {
        Some(J::Number(s)) => format!("{}, counts sum to {}", n_of(rows, "group"), fmt_i(s.as_i64().unwrap_or(0))),
        _ => n_of(rows, "row"),
    };
    let strs = |k: &str| -> Vec<String> {
        r[k].as_array().map(|a| a.iter().filter_map(|x| x.as_str().map(str::to_string)).collect()).unwrap_or_default()
    };
    match &r["reconciles"] {
        J::Bool(true) => format!("✓ reconciles: view shows {what}"),
        J::Bool(false) => format!("✗ DOES NOT RECONCILE: {}", strs("problems").join("; ")),
        _ => format!("? not verified ({what}): {}", strs("unverified").join("; ")),
    }
}

/// `format_accounting`: the breakdown, one string per line.
pub fn format_accounting(r: &J) -> Vec<String> {
    let lines = int(&r["source"]["lines"]);
    let mut origin = match r["source"]["kind"].as_str() {
        Some("input") => "lines read from the input".to_string(),
        Some("parent") => "rows in the parent view".to_string(),
        _ => "rows held by this view".to_string(),
    };
    if lines == 1 {
        origin = origin.replace("lines", "line").replace("rows", "row");
    }
    let mut out = vec![format!("{} {origin}", fmt_i(lines))];
    for s in r["steps"].as_array().cloned().unwrap_or_default() {
        let step = s["step"].as_str().unwrap_or("");
        let detail = s["detail"].as_str().unwrap_or("");
        if step == "group" {
            out.push(format!(
                "  {} → {} {detail}",
                n_of(int(&s["rows_in"]) as u64, "row"),
                n_of(int(&s["groups"]) as u64, "group")
            ));
            continue;
        }
        if step == "parse" && int(&s["dropped"]) == 0 {
            continue;
        }
        let mut label = match step {
            "preamble" => "preamble".to_string(),
            "header" => "header".to_string(),
            "parse" => "not parsed into columns".to_string(),
            "filter" => format!("filter {detail}"),
            "time_window" => "outside the time window (not verified)".to_string(),
            _ => detail.to_string(),
        };
        if let Some(n) = s.get("blank") {
            label.push_str(&format!(", {} of them blank", fmt_i(int(n))));
        }
        if let Some(n) = s.get("not_evaluated") {
            label.push_str(&format!(", {} of them could not be evaluated", fmt_i(int(n))));
        }
        out.push(format!("  −{} {label}  → {} left", fmt_i(int(&s["dropped"])), fmt_i(int(&s["rows_out"]))));
        for ex in s["examples"].as_array().cloned().unwrap_or_default() {
            out.push(format!("      e.g. {}", ex.as_str().unwrap_or("")));
        }
    }
    for n in r["notes"].as_array().cloned().unwrap_or_default() {
        out.push(format!("  note: {}", n.as_str().unwrap_or("")));
    }
    out.push(summary(r));
    out
}

/// `_show_accounting`.
pub fn show_accounting(app: &mut App, r: &J, full: bool) {
    let breakdown = format_accounting(r).join("\n");
    match &r["reconciles"] {
        J::Bool(false) => app.notify_titled("Row accounting: numbers do not add up", &breakdown, Severity::Error, 30.0),
        rec => {
            let sev = if *rec == J::Bool(true) { Severity::Info } else { Severity::Warning };
            let text = if full { breakdown } else { summary(r) };
            app.notify_titled("Row accounting", &text, sev, if full { 20.0 } else { 8.0 });
        }
    }
}

/// The accounting of the current tab.
pub fn account_tab(app: &App, t: &crate::app::Tab) -> Option<J> {
    let b = t.buf.as_ref()?;
    let streaming = !app.streams[t.stream].done;
    Some(account(b, app.data_of(t), &t.parse, streaming))
}

/// `=`: the breakdown for the current view.
pub fn row_accounting(app: &mut App) {
    if let Some(t) = app.cur_tab_mut() {
        t.flash("Counting rows…");
    }
    let Some(r) = app.cur_tab().and_then(|t| account_tab(app, t)) else { return };
    show_accounting(app, &r, true);
}
