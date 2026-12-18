//! Column aggregations (`a`), row accounting (`=`) and the view recipe (`V`).

use rayon::prelude::*;

use crate::aggregate::{Accumulator, Func};
use crate::app::{App, Severity, commas};
use crate::buffer::{Buffer, Data, Src};
use crate::expr::Value;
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
        let acc = vals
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
        if acc.numbers > 0 {
            for (label, f) in [("Sum", Func::Sum), ("Avg", Func::Avg), ("Min", Func::Min), ("Max", Func::Max)] {
                parts.push(format!("{label}: {}", acc.text(f)));
            }
            let skipped = acc.other + acc.blank;
            if skipped > 0 {
                parts.push(format!("({} non-numeric skipped)", commas(skipped as usize)));
            }
        }
    }
    Some(parts.join(" | "))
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
            accounting_label(&b.filters[fi]),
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

/// `_filter_label`.
pub fn accounting_label(f: &crate::buffer::Filter) -> String {
    if let Some(e) = &f.expr {
        return format!("where {}", e.source);
    }
    let p = f.pattern.as_ref().map(|p| p.as_str().trim_start_matches("(?i)").to_string()).unwrap_or_default();
    format!(
        "{} {} /{p}/",
        f.column.as_deref().unwrap_or("any column"),
        if f.exclude { "!~" } else { "=~" }
    )
}

/// The witness recount (data spec §24): split every source line again,
/// apply the filters in order, and compare with what the view holds.
pub struct Accounting {
    pub lines: usize,
    pub preamble: usize,
    pub header: usize,
    pub unparsed: usize,
    pub blank: usize,
    pub examples: Vec<String>,
    pub dropped: Vec<(String, usize)>,
    pub not_evaluated: usize,
    pub window: usize,
    pub kept: usize,
    pub shown: usize,
    pub sum_counts: Option<u64>,
    pub unverified: Vec<String>,
    pub problems: Vec<String>,
}

pub fn account(b: &Buffer, d: &Data, p: &crate::ingest::Parse) -> Accounting {
    let t = &d.tables[b.table];
    let lines = d.lines.len();
    let first = p.start;
    let preamble = p.preamble.len();
    let header = usize::from(p.header.is_some());
    let mut unverified = vec![];
    // the table's lines, independent of its parse
    let ids: Vec<u32> = t.plan.clone();
    let width = t.width;
    let splitter = &t.splitter;
    let data_cols: Vec<Option<usize>> = b
        .columns
        .iter()
        .map(|c| if let Src::Data(i) = c.src { Some(i) } else { None })
        .collect();
    let any_derived = b.columns.iter().any(|c| matches!(c.src, Src::Derived(_)));
    for f in &b.filters {
        let cols: Vec<&str> = match (&f.expr, &f.column) {
            (Some(e), _) => e.columns.iter().map(String::as_str).collect(),
            (None, Some(c)) => vec![c.as_str()],
            _ => vec![],
        };
        for c in cols {
            if b.col_index(c).is_some_and(|i| data_cols[i].is_none() || b.columns[i].substitution.is_some()) {
                unverified.push(format!("the filter on '{c}' reads a column nless works out"));
            }
        }
        if f.column.is_none() && f.expr.is_none() && any_derived {
            unverified.push("an any-column filter reads columns nless works out".into());
        }
    }
    if b.window.is_some() {
        unverified.push("a time window is set".into());
    }
    struct Part {
        unparsed: usize,
        blank: usize,
        examples: Vec<String>,
        dropped: Vec<usize>,
        not_eval: usize,
        kept: usize,
    }
    let nf = b.filters.len();
    let parts: Vec<Part> = ids
        .par_chunks(16_384)
        .map(|ch| {
            let mut p = Part { unparsed: 0, blank: 0, examples: vec![], dropped: vec![0; nf], not_eval: 0, kept: 0 };
            for &id in ch {
                let line = d.lines.get(id as usize);
                let cells = match splitter.split(line) {
                    Some(c) if c.len() == width => c,
                    _ => {
                        if line.trim().is_empty() {
                            p.blank += 1;
                        } else {
                            p.unparsed += 1;
                            if p.examples.len() < 3 {
                                p.examples.push(example(line));
                            }
                        }
                        continue;
                    }
                };
                let get_col = |name: &str| -> Option<&str> {
                    let i = b.col_index(name)?;
                    data_cols[i].and_then(|k| cells.get(k)).map(|c| c.as_ref())
                };
                let mut dropped = None;
                for (fi, f) in b.filters.iter().enumerate() {
                    let keep = if let Some(e) = &f.expr {
                        let vals: Vec<Option<&str>> = e.columns.iter().map(|c| get_col(c)).collect();
                        let v = e.matches(&|i| vals.get(i).copied().flatten());
                        if v.is_none() {
                            p.not_eval += 1;
                        }
                        matches!(v, Some(Value::Bool(true)))
                    } else if let Some(re) = &f.pattern {
                        let hit = match &f.column {
                            Some(c) => get_col(c).is_some_and(|v| re.is_match(v).unwrap_or(false)),
                            None => cells.iter().any(|v| re.is_match(v.as_ref()).unwrap_or(false)),
                        };
                        hit != f.exclude
                    } else {
                        true
                    };
                    if !keep {
                        dropped = Some(fi);
                        break;
                    }
                }
                match dropped {
                    Some(fi) => p.dropped[fi] += 1,
                    None => p.kept += 1,
                }
            }
            p
        })
        .collect();
    let mut a = Accounting {
        lines,
        preamble,
        header,
        unparsed: 0,
        blank: 0,
        examples: vec![],
        dropped: b.filters.iter().map(|f| (accounting_label(f), 0)).collect(),
        not_evaluated: 0,
        window: b.skipped_by_window,
        kept: 0,
        shown: b.len(),
        sum_counts: None,
        unverified,
        problems: vec![],
    };
    for p in parts {
        a.unparsed += p.unparsed;
        a.blank += p.blank;
        for e in p.examples {
            if a.examples.len() < 3 {
                a.examples.push(e);
            }
        }
        for (i, n) in p.dropped.into_iter().enumerate() {
            a.dropped[i].1 += n;
        }
        a.not_evaluated += p.not_eval;
        a.kept += p.kept;
    }
    let _ = first;
    if a.unverified.is_empty() {
        let after_window = a.kept.saturating_sub(a.window);
        if let Some(g) = &b.view.groups {
            let sum: u64 = b.view.order.iter().map(|&o| g.list[o as usize].count).sum();
            a.sum_counts = Some(sum);
            let has_group_filter = b.filters.iter().any(|f| {
                f.column.as_ref().and_then(|c| b.col_index(c)).is_some_and(|i| crate::app::per_group(&b.columns[i]))
            });
            if !has_group_filter && sum as usize != after_window {
                a.problems.push(format!(
                    "the group counts sum to {} but {} rows were kept",
                    commas(sum as usize),
                    commas(after_window)
                ));
            }
        } else if a.shown != after_window {
            a.problems.push(format!(
                "the view shows {} rows but {} were kept",
                commas(a.shown),
                commas(after_window)
            ));
        }
        let accounted = a.unparsed + a.blank + a.kept + a.dropped.iter().map(|d| d.1).sum::<usize>();
        if accounted != ids.len() {
            a.problems.push(format!("{} lines were not accounted for", commas(ids.len().abs_diff(accounted))));
        }
    }
    a
}

fn example(line: &str) -> String {
    let l = line.trim_end_matches(['\r', '\n']);
    if l.chars().count() > 120 {
        format!("{}…", l.chars().take(119).collect::<String>())
    } else {
        l.to_string()
    }
}

impl Accounting {
    pub fn what(&self) -> String {
        match self.sum_counts {
            Some(s) => format!("{} group(s), counts sum to {}", commas(self.shown), commas(s as usize)),
            None => format!("{} row(s)", commas(self.shown)),
        }
    }

    pub fn summary(&self) -> String {
        if !self.problems.is_empty() {
            format!("✗ DOES NOT RECONCILE: {}", self.problems.join("; "))
        } else if !self.unverified.is_empty() {
            format!("? not verified ({}): {}", self.what(), self.unverified.join("; "))
        } else {
            format!("✓ reconciles: view shows {}", self.what())
        }
    }

    pub fn body(&self) -> String {
        let mut out = vec![self.summary(), String::new(), format!("{} input lines", commas(self.lines))];
        if self.preamble > 0 {
            out.push(format!("  − {} preamble line(s)", commas(self.preamble)));
        }
        if self.header > 0 {
            out.push("  − 1 header line".into());
        }
        if self.unparsed > 0 {
            out.push(format!("  − {} line(s) did not parse", commas(self.unparsed)));
            for e in &self.examples {
                out.push(format!("      {}", crate::markup::escape(e)));
            }
        }
        if self.blank > 0 {
            out.push(format!("  − {} blank line(s)", commas(self.blank)));
        }
        for (label, n) in &self.dropped {
            out.push(format!("  − {} filtered out by {}", commas(*n), crate::markup::escape(label)));
        }
        if self.not_evaluated > 0 {
            out.push(format!("      ({} of them could not be evaluated)", commas(self.not_evaluated)));
        }
        if self.window > 0 {
            out.push(format!("  − {} outside the time window", commas(self.window)));
        }
        out.push(format!("= {} kept → view shows {}", commas(self.kept.saturating_sub(self.window)), self.what()));
        out.join("\n")
    }
}

pub fn row_accounting(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    let Some(b) = t.buf.as_ref() else { return };
    let a = account(b, app.data_of(t), &t.parse);
    let (sev, secs) = if !a.problems.is_empty() {
        (Severity::Error, 30.0)
    } else if !a.unverified.is_empty() {
        (Severity::Warning, 20.0)
    } else {
        (Severity::Info, 20.0)
    };
    let title = if a.problems.is_empty() { "Row accounting" } else { "Row accounting: numbers do not add up" };
    app.notify_titled(title, a.body(), sev, secs);
}

/// The steps that built the current view, in order.
pub fn recipe_steps(app: &App) -> Vec<String> {
    let Some(t) = app.cur_tab() else { return vec![] };
    let Some(b) = t.buf.as_ref() else { return vec![] };
    let mut steps = vec![];
    let src = &app.group().name;
    steps.push(format!("Read {src}"));
    if let Some(n) = &t.parse.name {
        steps.push(format!("Parse as {n}"));
    } else {
        steps.push(format!("Split on {}", t.parse.label().unwrap_or_default()));
    }
    for c in &b.columns {
        match &c.src {
            Src::Derived(d) => steps.push(format!("Add column {} = {}", c.name, describe_derive(d))),
            Src::Aggregate(a) => steps.push(format!("Aggregate {}", a.name())),
            _ => {}
        }
        if let Some((re, r)) = &c.substitution {
            steps.push(format!("Substitute s/{}/{}/ in {}", re.as_str(), r, c.name));
        }
        if let Some(ty) = c.type_override {
            steps.push(format!("Treat {} as {}", c.name, ty.name()));
        }
    }
    for f in &b.filters {
        steps.push(format!("Keep {}", crate::actions::filter_label(f)));
    }
    if let Some(w) = &b.window {
        steps.push(format!("Time window {}", crate::actions::format_window(Some(w))));
    }
    if !b.unique.is_empty() {
        steps.push(format!("Group by {}", b.unique.join(", ")));
    }
    if let Some((c, desc)) = &b.sort {
        steps.push(format!("Sort by {c} {}", if *desc { "descending" } else { "ascending" }));
    }
    let hidden: Vec<&str> = b.columns.iter().filter(|c| c.hidden && !c.is_metadata()).map(|c| c.name.as_str()).collect();
    if !hidden.is_empty() {
        steps.push(format!("Hide {}", hidden.join(", ")));
    }
    steps
}

fn describe_derive(d: &crate::buffer::Derive) -> String {
    use crate::buffer::Derive::*;
    match d {
        Expr(e) => e.source.clone(),
        Json { column, path } => format!("{column}.{}", path.join(".")),
        Kv { column, key } => format!("{column}[{key}]"),
        Regex { column, re, group } => format!("{column} =~ {} ({group})", re.as_str()),
        Split { column, index, .. } => format!("{column} part {}", index + 1),
    }
}

pub fn view_recipe(app: &mut App) {
    let name = app.cur_tab().map(|t| t.name.clone()).unwrap_or_default();
    let steps = recipe_steps(app);
    let body: Vec<String> =
        steps.iter().enumerate().map(|(i, s)| format!("{}. {}", i + 1, crate::markup::escape(s))).collect();
    let acc = app
        .cur_tab()
        .and_then(|t| t.buf.as_ref().map(|b| account(b, app.data_of(t), &t.parse).summary()))
        .unwrap_or_default();
    app.notify_for(
        format!("[bold]How this view was built[/bold]  {}\n{}\n\n{}", crate::markup::escape(&name), body.join("\n"), acc),
        Severity::Info,
        20.0,
    );
}
