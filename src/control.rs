//! View specs for agents (control.py, spec/ui-and-interfaces.md §6.4):
//! parse a JSON spec, apply it to a copy of a view, describe views and
//! their rows as plain data.

use std::collections::BTreeSet;
use std::sync::Arc;

use fancy_regex::Regex as FRegex;
use serde_json::{Map, Value as J, json};

use crate::aggregate::{Aggregate, parse_aggregate};
use crate::app::{App, Highlight, Tab};
use crate::buffer::{Buffer, COUNT, Column, Derive, Filter, SOURCE, Src};
use crate::delimiter::Delimiter;
use crate::expr::{Expr, compile_condition, compile_expr};
pub use crate::pyfmt::py_repr;
use crate::pyfmt::py_strip;

pub const DEFAULT_ROW_LIMIT: i64 = 50;
pub const MAX_ROW_LIMIT: i64 = 1000;
pub const AGENT_TAB_PREFIX: &str = "✦ ";

#[derive(Clone, Debug, PartialEq)]
pub struct FilterSpec {
    pub pattern: String,
    pub column: Option<String>,
    pub exclude: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ExtractSpec {
    pub column: String,
    pub pattern: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ComputeSpec {
    pub name: String,
    pub expr: String,
}

#[derive(Clone, Debug)]
pub struct ViewSpec {
    pub name: Option<String>,
    pub extract: Vec<ExtractSpec>,
    pub compute: Vec<ComputeSpec>,
    pub filters: Vec<FilterSpec>,
    pub where_: Vec<String>,
    pub unique: Vec<String>,
    pub aggregates: Vec<Aggregate>,
    pub sort: Option<String>,
    pub sort_desc: bool,
    pub columns: Option<Vec<String>>,
    pub search: Option<String>,
    /// Sort a new grouping by count when no sort is given.  A recipe turns
    /// this off: it records exactly how a view is sorted.
    pub default_sort: bool,
}

impl Default for ViewSpec {
    fn default() -> Self {
        ViewSpec {
            name: None,
            extract: vec![],
            compute: vec![],
            filters: vec![],
            where_: vec![],
            unique: vec![],
            aggregates: vec![],
            sort: None,
            sort_desc: false,
            columns: None,
            search: None,
            default_sort: true,
        }
    }
}

/// Python truthiness of a JSON value.
pub fn truthy(v: &J) -> bool {
    match v {
        J::Null => false,
        J::Bool(b) => *b,
        J::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        J::String(s) => !s.is_empty(),
        J::Array(a) => !a.is_empty(),
        J::Object(o) => !o.is_empty(),
    }
}

/// `isinstance(v, int)`: JSON integers, and booleans as Python has them.
pub fn py_int(v: Option<&J>) -> Option<i64> {
    match v? {
        J::Number(n) => n.as_i64(),
        J::Bool(b) => Some(*b as i64),
        _ => None,
    }
}

/// A pattern compiled as filters, searches and highlights are: case ignored.
pub fn compile_ci(pattern: &str, what: &str) -> Result<FRegex, String> {
    FRegex::new(&format!("(?i){}", crate::delimiter::py_regex(pattern)))
        .map_err(|e| format!("invalid regex for {what}: {} ({e})", py_repr(pattern)))
}

/// An extract pattern as `re.match` reads it, and its group names.
pub fn extract_regex(pattern: &str) -> Result<(FRegex, Vec<String>), String> {
    let re = FRegex::new(&format!("^(?:{})", crate::delimiter::to_rust_regex(pattern)))
        .map_err(|e| format!("invalid regex for extract: {} ({e})", py_repr(pattern)))?;
    let names: Vec<String> = re.capture_names().flatten().map(str::to_string).collect();
    Ok((re, names))
}

pub fn group_names(pattern: &str) -> Vec<String> {
    extract_regex(pattern).map(|(_, n)| n).unwrap_or_default()
}

fn str_list(v: Option<&J>, key: &str) -> Result<Vec<String>, String> {
    match v {
        None | Some(J::Null) => Ok(vec![]),
        Some(J::String(s)) => Ok(vec![s.clone()]),
        Some(J::Array(a)) if a.iter().all(|x| x.is_string()) => {
            Ok(a.iter().map(|x| x.as_str().unwrap().to_string()).collect())
        }
        _ => Err(format!("'{key}' must be a string or list of strings")),
    }
}

/// `data.get(key) or []` that must be a list.
fn list_field<'a>(data: &'a Map<String, J>, key: &str) -> Result<Vec<&'a J>, String> {
    match data.get(key) {
        None => Ok(vec![]),
        Some(v) if !truthy(v) => Ok(vec![]),
        Some(J::Array(a)) => Ok(a.iter().collect()),
        Some(_) => Err(format!("'{key}' must be a list")),
    }
}

const KNOWN: [&str; 11] =
    ["name", "extract", "compute", "filters", "where", "unique", "aggregates", "sort", "sort_desc", "columns", "search"];

/// `parse_view_spec`: validate a JSON-decoded view spec.
pub fn parse_view_spec(data: &J) -> Result<ViewSpec, String> {
    let J::Object(data) = data else { return Err("view spec must be an object".into()) };
    let unknown: BTreeSet<&str> = data.keys().map(|k| k.as_str()).filter(|k| !KNOWN.contains(k)).collect();
    if !unknown.is_empty() {
        let mut known: Vec<&str> = KNOWN.to_vec();
        known.sort();
        return Err(format!(
            "unknown view spec field(s): {}; expected: {}",
            unknown.into_iter().collect::<Vec<_>>().join(", "),
            known.join(", ")
        ));
    }

    let mut extract = vec![];
    for e in list_field(data, "extract")? {
        let (Some(col), Some(pat)) = (e.get("column").and_then(J::as_str), e.get("pattern").and_then(J::as_str)) else {
            return Err("each extract needs string 'column' and 'pattern'".into());
        };
        if !e.is_object() {
            return Err("each extract needs string 'column' and 'pattern'".into());
        }
        let (re, names) = extract_regex(pat)?;
        if names.is_empty() {
            return Err(format!("extract pattern {} needs named groups, e.g. '.*@(?P<domain>.+)'", py_repr(pat)));
        }
        if re.captures_len() - 1 != names.len() {
            return Err(format!(
                "extract pattern {} has unnamed groups; name them or make them non-capturing with (?:...)",
                py_repr(pat)
            ));
        }
        extract.push(ExtractSpec { column: col.to_string(), pattern: pat.to_string() });
    }

    let mut filters = vec![];
    for f in list_field(data, "filters")? {
        let Some(pat) = f.as_object().and_then(|o| o.get("pattern")).and_then(J::as_str) else {
            return Err("each filter needs a string 'pattern'".into());
        };
        let mut column = match f.get("column") {
            None | Some(J::Null) => None,
            Some(J::String(s)) => Some(s.clone()),
            Some(_) => return Err("filter 'column' must be a string".into()),
        };
        if column.as_deref() == Some("any") {
            column = None;
        }
        compile_ci(pat, &format!("filter on {}", column.as_deref().filter(|c| !c.is_empty()).unwrap_or("any column")))?;
        filters.push(FilterSpec { pattern: pat.to_string(), column, exclude: f.get("exclude").is_some_and(truthy) });
    }

    let mut compute = vec![];
    for c in list_field(data, "compute")? {
        let name = c.as_object().and_then(|o| o.get("name")).and_then(J::as_str);
        let expr = c.as_object().and_then(|o| o.get("expr")).and_then(J::as_str);
        let (Some(name), Some(expr)) = (name, expr) else {
            return Err("each compute needs string 'name' and 'expr'".into());
        };
        if py_strip(name).is_empty() {
            return Err("each compute needs string 'name' and 'expr'".into());
        }
        if let Err(err) = compile_expr(expr, None) {
            return Err(format!("compute '{name}': {err}"));
        }
        compute.push(ComputeSpec { name: py_strip(name).to_string(), expr: expr.to_string() });
    }

    let where_ = str_list(data.get("where"), "where")?;
    for w in &where_ {
        if let Err(err) = compile_condition(w, None) {
            return Err(format!("where {}: {err}", py_repr(w)));
        }
    }

    let mut aggregates: Vec<Aggregate> = vec![];
    for text in str_list(data.get("aggregates"), "aggregates")? {
        aggregates.push(parse_aggregate(&text).map_err(|e| format!("aggregates: {e}"))?);
    }
    let names: BTreeSet<String> = aggregates.iter().map(|a| a.name()).collect();
    if names.len() != aggregates.len() {
        return Err("aggregates: the same aggregate is listed twice".into());
    }

    let sort = match data.get("sort") {
        None | Some(J::Null) => None,
        Some(J::String(s)) => Some(s.clone()),
        Some(_) => return Err("'sort' must be a column name".into()),
    };
    let search = match data.get("search") {
        None | Some(J::Null) => None,
        Some(J::String(s)) => {
            compile_ci(s, "search")?;
            Some(s.clone())
        }
        Some(_) => return Err("'search' must be a string".into()),
    };
    let name = match data.get("name") {
        None | Some(J::Null) => None,
        Some(J::String(s)) => Some(s.clone()),
        Some(_) => return Err("'name' must be a string".into()),
    };
    let unique = str_list(data.get("unique"), "unique")?;
    let columns = match data.get("columns") {
        None | Some(J::Null) => None,
        v => Some(str_list(v, "columns")?),
    };
    Ok(ViewSpec {
        name,
        extract,
        compute,
        filters,
        where_,
        unique,
        aggregates,
        sort,
        sort_desc: data.get("sort_desc").is_some_and(truthy),
        columns,
        search,
        default_sort: true,
    })
}

/// `parse_highlight`: a highlight request for a view showing `visible`.
pub fn parse_highlight(params: &Map<String, J>, visible: &[String]) -> Result<Highlight, String> {
    let pattern = match params.get("pattern") {
        Some(J::String(s)) if !s.is_empty() => s.clone(),
        _ => return Err("'pattern' is required".into()),
    };
    let column = match params.get("column") {
        None | Some(J::Null) => None,
        Some(J::String(s)) if s == "any" => None,
        Some(J::String(s)) => match crate::types::match_column_name(s, visible) {
            Some(m) => Some(m.to_string()),
            None => return Err(format!("no column '{s}' on screen; visible: {}", visible.join(", "))),
        },
        Some(_) => return Err("'column' must be a column name".into()),
    };
    let colors = crate::actions::HIGHLIGHT_COLORS;
    let color = match params.get("color") {
        None => Some("#ff5555"),
        Some(J::String(s)) => colors.iter().find(|(n, _)| n == s).map(|(_, c)| *c),
        Some(_) => None,
    };
    let Some(color) = color else {
        let names: Vec<&str> = colors.iter().map(|(n, _)| *n).collect();
        return Err(format!("'color' must be one of: {}", names.join(", ")));
    };
    let whole_row = match params.get("scope") {
        None => true,
        Some(J::String(s)) if s == "row" => true,
        Some(J::String(s)) if s == "match" => false,
        _ => return Err("'scope' must be 'row' or 'match'".into()),
    };
    compile_ci(&pattern, "highlight")?;
    Ok(Highlight { pattern, color: color.to_string(), column, whole_row })
}

pub fn describe_highlight(h: &Highlight) -> J {
    let name = crate::actions::HIGHLIGHT_COLORS
        .iter()
        .find(|(_, c)| *c == h.color)
        .map_or(h.color.clone(), |(n, _)| n.to_string());
    json!({
        "pattern": h.pattern,
        "column": h.column.clone().unwrap_or_else(|| "any".into()),
        "color": name,
        "scope": if h.whole_row { "row" } else { "match" },
    })
}

/// Whether a highlight matches any of `row`'s cells (`_highlighted_cells`).
pub fn highlight_matches(h: &Highlight, re: &FRegex, row: &[String], names: &[String]) -> bool {
    match &h.column {
        Some(c) => names
            .iter()
            .position(|n| n == c)
            .is_some_and(|i| i < row.len() && re.is_match(&row[i]).unwrap_or(false)),
        None => row.iter().any(|cell| re.is_match(cell).unwrap_or(false)),
    }
}

/// `default_view_name`: a short tab label for a spec.
pub fn default_view_name(spec: &ViewSpec) -> String {
    let mut parts = vec![];
    for e in &spec.extract {
        parts.push(format!("+x:{}", group_names(&e.pattern).join(",")));
    }
    for c in &spec.compute {
        parts.push(format!("+c:{}", c.name));
    }
    for f in &spec.filters {
        let prefix = if f.exclude { "!f" } else { "+f" };
        parts.push(format!("{prefix}:{}={}", f.column.as_deref().filter(|c| !c.is_empty()).unwrap_or("any"), f.pattern));
    }
    for w in &spec.where_ {
        parts.push(format!("+w:{w}"));
    }
    if !spec.unique.is_empty() {
        parts.push(format!("+u:{}", spec.unique.join(",")));
    }
    if !spec.aggregates.is_empty() {
        parts.push(format!("+a:{}", spec.aggregates.iter().map(|a| a.name()).collect::<Vec<_>>().join(",")));
    }
    if let Some(s) = spec.sort.as_deref().filter(|s| !s.is_empty()) {
        parts.push(format!("{}{s}", if spec.sort_desc { "▼" } else { "▲" }));
    }
    if parts.is_empty() { "view".into() } else { parts.join(" ") }
}

pub fn filter_step(column: Option<&str>, pattern: &str, exclude: bool) -> String {
    let verb = if exclude { "exclude" } else { "filter" };
    format!("{verb} {} ~ /{pattern}/", column.filter(|c| !c.is_empty()).unwrap_or("any column"))
}

pub fn where_step(condition: &str) -> String {
    format!("where {condition}")
}

/// `describe_spec`: the steps that build a view, in the order applied.
pub fn describe_spec(spec: &ViewSpec) -> Vec<String> {
    let mut steps = vec![];
    for e in &spec.extract {
        steps.push(format!("extract {} from {} via /{}/", group_names(&e.pattern).join(", "), e.column, e.pattern));
    }
    for c in &spec.compute {
        steps.push(format!("compute {} = {}", c.name, c.expr));
    }
    for f in &spec.filters {
        steps.push(filter_step(f.column.as_deref(), &f.pattern, f.exclude));
    }
    for w in &spec.where_ {
        steps.push(where_step(w));
    }
    if !spec.unique.is_empty() {
        steps.push(format!("group by {}", spec.unique.join(", ")));
    }
    if !spec.aggregates.is_empty() {
        steps.push(format!("aggregate {}", spec.aggregates.iter().map(|a| a.name()).collect::<Vec<_>>().join(", ")));
    }
    let given = spec.sort.as_deref().filter(|s| !s.is_empty());
    let sort = given.or(if spec.unique.is_empty() { None } else { Some(COUNT) });
    if let Some(sort) = sort {
        let desc = if given.is_some() { spec.sort_desc } else { true };
        steps.push(format!("sort by {sort} {}", if desc { "▼" } else { "▲" }));
    }
    if let Some(cols) = spec.columns.as_ref().filter(|c| !c.is_empty()) {
        steps.push(format!("show only {}", cols.join(", ")));
    }
    if let Some(s) = spec.search.as_deref().filter(|s| !s.is_empty()) {
        steps.push(format!("search /{s}/"));
    }
    steps
}

fn column_names(b: &Buffer) -> BTreeSet<String> {
    b.columns.iter().map(|c| c.name.clone()).collect()
}

/// Compile an expression over the buffer's columns (`expr_resolver`):
/// exact names first, then ignoring case; the count, `_source` and the
/// per-group columns are refused.
pub fn compile_for(b: &Buffer, src: &str, condition: bool) -> Result<Expr, String> {
    let names: Vec<String> = b.columns.iter().map(|c| c.name.clone()).collect();
    let mut sorted = names.clone();
    sorted.sort();
    sorted.dedup();
    let per_group: Vec<String> =
        b.columns.iter().filter(|c| matches!(c.src, Src::Aggregate(_))).map(|c| c.name.clone()).collect();
    let err = std::cell::RefCell::new(None::<String>);
    let resolve = |n: &str| -> Option<String> {
        let found = if names.iter().any(|c| c == n) {
            Some(n.to_string())
        } else {
            let l = n.to_lowercase();
            // `folded.setdefault` over sorted names: the first one wins
            sorted.iter().find(|c| c.to_lowercase() == l).cloned()
        };
        if let Some(f) = &found {
            if per_group.contains(f) {
                err.borrow_mut().get_or_insert(format!(
                    "'{f}' is worked out per group, after the rows have been filtered, and cannot be used in an expression"
                ));
            } else if f == COUNT || f == SOURCE {
                err.borrow_mut()
                    .get_or_insert(format!("'{f}' is added by nless and cannot be used in an expression"));
            }
        }
        found
    };
    let r = if condition { compile_condition(src, Some(&resolve)) } else { compile_expr(src, Some(&resolve)) };
    if let Some(e) = err.into_inner() {
        return Err(e);
    }
    r
}

/// `apply_view_spec`: apply a spec on top of a copy of a view.  Returns
/// warnings for the parts that could not be applied.  The search is the
/// tab's, so the caller sets it.
pub fn apply_view_spec(b: &mut Buffer, spec: &ViewSpec) -> Result<Vec<String>, String> {
    let mut warnings = vec![];
    for e in &spec.extract {
        if b.col_index(&e.column).is_none() {
            warnings.push(format!("extract skipped: no column '{}'", e.column));
            continue;
        }
        let (re, groups) = extract_regex(&e.pattern)?;
        let re = Arc::new(re);
        let existing = column_names(b);
        for (i, name) in groups.iter().enumerate() {
            if existing.contains(name) {
                warnings.push(format!("extract: column '{name}' already exists, kept the existing one"));
                continue;
            }
            let der = Derive::Regex { column: e.column.clone(), re: re.clone(), group: i + 1, pattern: e.pattern.clone() };
            let at = b.trailing_position();
            b.add_derived(name, der, at)?;
        }
    }
    for c in &spec.compute {
        let name = py_strip(&c.name).to_string();
        let res = (|| {
            if name.is_empty() {
                return Err("the new column needs a name".to_string());
            }
            if b.columns.iter().any(|col| col.name.to_lowercase() == name.to_lowercase()) {
                return Err(format!("column '{name}' already exists"));
            }
            compile_for(b, &c.expr, false)
        })();
        let e = res.map_err(|err| format!("compute '{}': {err}", c.name))?;
        // `_add_computed_columns`: shown where its data goes, before `_arrival`
        let at = b.trailing_position();
        b.add_derived(&name, Derive::Expr(Arc::new(e)), at)?;
    }
    let names = column_names(b);

    let mut per_group: BTreeSet<String> =
        b.columns.iter().filter(|c| matches!(c.src, Src::Aggregate(_))).map(|c| c.name.clone()).collect();
    per_group.extend(spec.aggregates.iter().map(|a| a.name()));
    if !spec.unique.is_empty() || !b.unique.is_empty() {
        per_group.insert(COUNT.into());
    }
    for f in &spec.filters {
        if let Some(col) = &f.column {
            if per_group.contains(col) {
                return Err(format!(
                    "cannot filter on '{col}': it is worked out per group, after the rows have been filtered"
                ));
            }
            if !names.contains(col) {
                warnings.push(format!("filter skipped: no column '{col}'"));
                continue;
            }
            if !col.is_empty() && b.unique.contains(col) {
                b.toggle_unique(col);
                warnings.push(format!("removed unique key '{col}' to allow filtering"));
            }
        }
        b.filters.push(Filter::regex(f.column.clone(), &f.pattern, f.exclude)?);
    }

    for w in &spec.where_ {
        let e = compile_for(b, w, true).map_err(|err| format!("where {}: {err}", py_repr(w)))?;
        b.filters.push(Filter::expr(e));
    }

    let mut added_unique = false;
    for name in &spec.unique {
        if name == COUNT {
            warnings.push("unique skipped: 'count' cannot be a unique key".into());
        } else if per_group.contains(name) {
            warnings.push(format!("unique skipped: '{name}' is worked out per group"));
        } else if !names.contains(name) {
            warnings.push(format!("unique skipped: no column '{name}'"));
        } else if !b.unique.contains(name) {
            b.toggle_unique(name);
            added_unique = true;
        }
    }
    b.show_keys();

    for agg in &spec.aggregates {
        b.add_aggregate(agg.clone()).map_err(|e| format!("aggregates: {e}"))?;
    }

    let (mut sort_col, mut sort_desc) = (spec.sort.clone(), spec.sort_desc);
    if sort_col.is_none() && added_unique && spec.default_sort {
        sort_col = Some(COUNT.into());
        sort_desc = true;
    }
    if let Some(c) = sort_col {
        if b.col_index(&c).is_some() {
            crate::actions::set_sort(b, Some((c, sort_desc)));
        } else {
            warnings.push(format!("sort skipped: no column '{c}'"));
        }
    }

    if let Some(cols) = &spec.columns {
        let wanted: BTreeSet<&str> = cols.iter().map(|s| s.as_str()).collect();
        let have = column_names(b);
        for m in wanted.iter().filter(|w| !have.contains(**w)) {
            warnings.push(format!("column '{m}' not found"));
        }
        let mut keep: BTreeSet<String> = wanted.iter().map(|s| s.to_string()).collect();
        keep.insert(COUNT.into());
        keep.extend(b.columns.iter().filter(|c| matches!(c.src, Src::Aggregate(_))).map(|c| c.name.clone()));
        if !wanted.iter().any(|w| have.contains(*w)) {
            warnings.push("columns skipped: none of the requested columns exist".into());
        } else {
            for c in b.columns.iter_mut() {
                c.hidden = !keep.contains(&c.name);
            }
            // (chosen by name, they stay so when new rows arrive)
            b.keep_hidden();
        }
    }
    Ok(warnings)
}

/// The delimiter as Python keeps it: `" "`, `","`, `"json"`, a pattern.
pub fn delimiter_value(d: &Delimiter) -> String {
    match d {
        Delimiter::Str(s) => s.clone(),
        Delimiter::Space => " ".into(),
        Delimiter::DoubleSpace => "  ".into(),
        Delimiter::Raw => "raw".into(),
        Delimiter::Json => "json".into(),
        Delimiter::Kv => "kv".into(),
        Delimiter::Regex { pattern, .. } => pattern.clone(),
    }
}

/// `_derivation`: how a computed column is made from other columns.
pub fn derivation(col: &Column) -> Option<J> {
    match &col.src {
        Src::Aggregate(a) => Some(json!({"source": a.column, "via": "aggregate", "function": a.func.name()})),
        Src::Derived(Derive::Expr(e)) => Some(json!({"via": "expr", "expr": e.source, "columns": e.columns})),
        Src::Derived(Derive::Json { column, path }) => {
            let key = std::iter::once(column.as_str()).chain(path.iter().map(|s| s.as_str())).collect::<Vec<_>>().join(".");
            let source = key.rsplit_once('.').map_or(key.as_str(), |(a, _)| a).to_string();
            Some(json!({"source": source, "via": "json", "key": key}))
        }
        Src::Derived(Derive::Kv { column, key }) => Some(json!({"source": column, "via": "kv", "key": key})),
        Src::Derived(Derive::Regex { column, pattern, .. }) => {
            Some(json!({"source": column, "via": "regex", "pattern": pattern}))
        }
        Src::Derived(Derive::Split { column, splitter, index }) => Some(json!({
            "source": column, "via": "split", "delimiter": delimiter_value(&splitter.delim), "part": index,
        })),
        _ => None,
    }
}

/// Column indexes in render order, hidden ones included.
pub fn render_order(b: &Buffer) -> Vec<usize> {
    let mut v: Vec<usize> = (0..b.columns.len()).collect();
    v.sort_by_key(|&i| b.columns[i].render);
    v
}

pub fn visible_names(b: &Buffer) -> Vec<String> {
    b.visible().iter().map(|&c| b.columns[c].name.clone()).collect()
}

/// The tab's delimiter as `describe_buffer` gives it.
pub fn tab_delimiter(t: &Tab) -> J {
    if let Some(n) = &t.parse.name {
        return J::String(n.clone());
    }
    if t.raw() {
        return J::String("raw".into());
    }
    match &t.parse.splitter {
        Some(s) => J::String(delimiter_value(&s.delim)),
        None => J::Null,
    }
}

/// `describe_buffer`: a view's state as plain data (no rows).
pub fn describe_buffer(app: &App, t: &Tab) -> J {
    let Some(b) = t.buf.as_ref() else {
        return json!({"columns": [], "filters": [], "unique": [], "aggregates": [], "sort": null,
            "sort_desc": false, "search": null, "highlights": [], "delimiter": tab_delimiter(t),
            "row_count": 0, "tailing": t.tailing});
    };
    let _ = app;
    let columns: Vec<J> = render_order(b)
        .into_iter()
        .map(|i| {
            let c = &b.columns[i];
            let mut m = Map::new();
            m.insert("name".into(), J::String(c.name.clone()));
            m.insert("type".into(), J::String(c.effective_type().map_or("auto", |t| t.name()).into()));
            m.insert("hidden".into(), J::Bool(c.hidden));
            m.insert("pinned".into(), J::Bool(c.pinned));
            if let Some(d) = derivation(c) {
                m.insert("derived_from".into(), d);
            }
            J::Object(m)
        })
        .collect();
    let filters: Vec<J> = b
        .filters
        .iter()
        .map(|f| match &f.expr {
            Some(e) => json!({"where": e.source}),
            None => json!({"column": f.column.clone().unwrap_or_else(|| "any".into()), "pattern": f.text, "exclude": f.exclude}),
        })
        .collect();
    let mut unique = b.unique.clone();
    unique.sort();
    let aggregates: Vec<&str> =
        b.columns.iter().filter(|c| matches!(c.src, Src::Aggregate(_))).map(|c| c.name.as_str()).collect();
    let sort = b.sort.as_ref().map(|(s, _)| s.clone());
    let mut r = Map::new();
    r.insert("columns".into(), J::Array(columns));
    r.insert("filters".into(), J::Array(filters));
    r.insert("unique".into(), json!(unique));
    r.insert("aggregates".into(), json!(aggregates));
    r.insert("sort_desc".into(), J::Bool(b.sort.as_ref().is_some_and(|(s, d)| !s.is_empty() && *d)));
    r.insert("sort".into(), json!(sort));
    // keep Python's key order: sort before sort_desc
    let sd = r.remove("sort_desc").unwrap();
    r.insert("sort_desc".into(), sd);
    r.insert("search".into(), json!(t.search.as_ref().map(|s| s.pattern.clone())));
    r.insert("highlights".into(), J::Array(t.highlights.iter().map(describe_highlight).collect()));
    r.insert("delimiter".into(), tab_delimiter(t));
    r.insert("row_count".into(), json!(b.len()));
    r.insert("tailing".into(), J::Bool(t.tailing));
    if let Some(rec) = t.agent_recipe.as_ref().filter(|r| !r.is_empty()) {
        r.insert("recipe".into(), json!(rec));
    }
    J::Object(r)
}

/// `buffer_rows`: shown rows as plain strings.
pub fn buffer_rows(app: &App, t: &Tab, offset: i64, limit: i64, columns: Option<&[String]>) -> Result<J, String> {
    if offset < 0 {
        return Err("offset must be >= 0".into());
    }
    let limit = limit.clamp(0, MAX_ROW_LIMIT) as usize;
    let offset = offset as usize;
    let Some(b) = t.buf.as_ref() else {
        return Ok(json!({"columns": [], "rows": [], "offset": offset, "total": 0, "truncated": false}));
    };
    let vis = b.visible();
    let visible: Vec<String> = vis.iter().map(|&c| b.columns[c].name.clone()).collect();
    let idxs: Vec<usize> = match columns.filter(|c| !c.is_empty()) {
        Some(cols) => {
            let missing: Vec<&str> = cols.iter().filter(|c| !visible.contains(c)).map(|s| s.as_str()).collect();
            if !missing.is_empty() {
                return Err(format!(
                    "column(s) not visible: {}; visible: {}",
                    missing.join(", "),
                    visible.join(", ")
                ));
            }
            cols.iter().map(|c| visible.iter().position(|v| v == c).unwrap()).collect()
        }
        None => (0..visible.len()).collect(),
    };
    let d = app.data_of(t);
    let total = b.len();
    let end = offset.saturating_add(limit).min(total);
    let rows: Vec<Vec<String>> = (offset.min(total)..end)
        .map(|i| idxs.iter().map(|&k| b.cell(d, i, vis[k]).into_owned()).collect())
        .collect();
    let n = rows.len();
    Ok(json!({
        "columns": idxs.iter().map(|&i| visible[i].clone()).collect::<Vec<_>>(),
        "rows": rows,
        "offset": offset,
        "total": total,
        "truncated": offset + n < total,
    }))
}

/// What an agent may give as a delimiter: (what `D` takes, the name of the
/// log format).
fn read_delimiter(given: &str) -> Result<(String, Option<String>), String> {
    if let Some(f) = crate::logformats::by_name(given) {
        return Ok((f.pattern, Some(f.name)));
    }
    let value = match given.to_lowercase().as_str() {
        "" => return Err("'delimiter' is empty".into()),
        "csv" | "comma" => ",",
        "tsv" | "tab" => "\\t",
        "pipe" | "\\|" => "|",
        "semicolon" => ";",
        "space-aligned" => "space+",
        _ => given,
    };
    match FRegex::new(&crate::delimiter::to_rust_regex(value)) {
        Err(e) if value.contains('(') => return Err(format!("invalid regex in 'delimiter': {e}")),
        Ok(re) if re.captures_len() > 1 && re.capture_names().skip(1).any(|n| n.is_none()) => {
            return Err("the regex in 'delimiter' has unnamed groups; name them, (?P<name>...), or make them non-capturing with (?:...)".into());
        }
        _ => {}
    }
    Ok((value.to_string(), None))
}

impl App {
    /// A new tab at the end of group `into` with every line of the input of
    /// tab `source`, split at `delimiter`, or read with or without a header
    /// line.  The source is left as it is.
    pub fn reparsed_tab(
        &mut self,
        (from, source): (usize, usize),
        into: usize,
        delimiter: Option<&str>,
        header: Option<bool>,
    ) -> Result<usize, String> {
        let pane = self.alloc_pane();
        let t = &self.groups[from].tabs[source];
        let (Some(b), Some(now)) = (t.buf.as_ref(), t.parse.splitter.as_ref()) else {
            return Err("the source tab is still loading".into());
        };
        if t.unparsed_of.is_some() {
            return Err("a tab of excluded lines (~) cannot be split another way; name the tab its lines came from".into());
        }
        let (value, format) = match delimiter {
            Some(d) => read_delimiter(d)?,
            None => (delimiter_value(&now.delim), None),
        };
        let new = crate::ingest::parse_delimiter_input(&value)?;
        if header.is_some() && crate::ingest::headerless(&new) {
            return Err("'header' is for delimited text: raw lines, JSON, log formats and regexes have no header line".into());
        }
        if let Delimiter::Str(s) = &new {
            let lines = &self.streams[t.stream].data.lines;
            if !(0..lines.len()).any(|i| lines.get(i).contains(s.as_str())) {
                return Err(format!(
                    "no line has the delimiter {} in it; it is taken as plain text unless it is a regex with named groups",
                    py_repr(s)
                ));
            }
        }
        let mut nt = t.derive(pane, String::new(), Buffer::new(b.table, vec![]));
        nt.search = None;
        nt.redetect = None;
        nt.column_history = Default::default();
        (nt.row, nt.col, nt.scroll_x, nt.scroll_y) = (0, 0, 0, 0);
        if header.is_some() {
            nt.parse.header_given = header;
        }
        self.groups[into].tabs.push(nt);
        let ti = self.groups[into].tabs.len() - 1;
        crate::joined::prepare(self, into, ti, &value);
        let App { groups, streams, .. } = self;
        let t = &mut groups[into].tabs[ti];
        let d = &mut streams[t.stream].data;
        let tables = d.tables.len();
        let mut notes = crate::ingest::Notes::default();
        let old = t.buf.take().unwrap();
        let failed = match crate::ingest::switch_delimiter(d, &mut t.parse, &old, &value, &mut notes) {
            Some(mut b) => {
                d.catch_up();
                b.rebuild(d);
                let none = b.len() == 0 && matches!(new, Delimiter::Regex { .. });
                t.buf = Some(b);
                none.then(|| "no line matches the regex in 'delimiter'; it has to match from the start of a line".to_string())
            }
            None => Some(notes.errors.pop().unwrap_or_else(|| "the source tab is still loading".into())),
        };
        if let Some(e) = failed {
            d.tables.truncate(tables);
            groups[into].tabs.pop();
            return Err(e);
        }
        t.parse.name = format;
        Ok(ti)
    }

    /// `_create_view_from_spec`: a new tab in group `into`, derived from
    /// tab `source` (its group, its index).  Returns the new tab's index
    /// and the warnings.
    pub fn create_view_from_spec(
        &mut self,
        (from, source): (usize, usize),
        into: usize,
        spec: &ViewSpec,
        name: &str,
        activate: bool,
    ) -> Result<(usize, Vec<String>), String> {
        let recipe = describe_spec(spec);
        let pane = self.alloc_pane();
        let t = &self.groups[from].tabs[source];
        let Some(src) = t.buf.as_ref() else {
            return Err("failed to build view: the source tab is still loading".into());
        };
        let src_rows = src.len();
        let data = &self.streams[t.stream].data;
        let mut nb = src.derive_tab();
        let warnings = match apply_view_spec(&mut nb, spec) {
            Ok(w) => w,
            Err(e) => return Err(format!("failed to build view: {e}")),
        };
        nb.rebuild(data);
        let rows = nb.len();
        let fresh = data.tables[nb.table].rows() as u32;
        let skip = (nb.table, data.tables[nb.table].rejected.len(), 0);
        let mut nt = t.derive(pane, name.to_string(), nb);
        nt.fresh_since = Some(fresh);
        nt.skip = Some(skip);
        nt.agent_created = true;
        nt.agent_recipe = Some(recipe);
        nt.row = nt.row.min(rows.saturating_sub(1));
        nt.widths_valid = false;
        nt.flash(format!("Agent view {} → {} rows", crate::app::commas(src_rows), crate::app::commas(rows)));
        if let Some(s) = spec.search.as_deref().filter(|s| !s.is_empty()) {
            if let Ok(re) = FRegex::new(&format!("(?i){}", crate::delimiter::py_regex(s))) {
                let b = nt.buf.as_ref().unwrap();
                nt.search = Some(crate::app::Search::new(s, re, b, data));
            }
        }
        let g = &mut self.groups[into];
        g.tabs.push(nt);
        let idx = g.tabs.len() - 1;
        if activate {
            g.cur = idx;
            self.cur_group = into;
        }
        self.dirty = true;
        Ok((idx, warnings))
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    fn people() -> (Buffer, crate::buffer::Data) {
        let mut d = crate::buffer::Data::default();
        let lines = ["name,email,age", "ann,ann@a.com,30", "bob,bob@b.org,40", "cy,cy@a.com,50"];
        let mut parse = crate::ingest::Parse::default();
        d.lines.extend(lines.iter().copied(), 0.0, 0);
        let mut notes = crate::ingest::Notes::default();
        let mut b = crate::ingest::setup(&mut d, &mut parse, None, Some(","), None, &mut notes).unwrap();
        d.catch_up();
        b.rebuild(&d);
        (b, d)
    }

    #[test]
    fn spec_parse_errors() {
        assert_eq!(parse_view_spec(&json!([])).unwrap_err(), "view spec must be an object");
        assert_eq!(
            parse_view_spec(&json!({"bogus": 1})).unwrap_err(),
            "unknown view spec field(s): bogus; expected: aggregates, columns, compute, extract, filters, name, search, sort, sort_desc, unique, where"
        );
        assert_eq!(
            parse_view_spec(&json!({"extract": [{"column": "a", "pattern": "(x)"}]})).unwrap_err(),
            "extract pattern '(x)' needs named groups, e.g. '.*@(?P<domain>.+)'"
        );
        assert_eq!(
            parse_view_spec(&json!({"aggregates": ["sum(a)", "sum(a)"]})).unwrap_err(),
            "aggregates: the same aggregate is listed twice"
        );
        assert_eq!(parse_view_spec(&json!({"unique": 3})).unwrap_err(), "'unique' must be a string or list of strings");
    }

    #[test]
    fn spec_apply_and_describe() {
        let (b0, d) = people();
        let spec = parse_view_spec(&json!({
            "extract": [{"column": "email", "pattern": ".*@(?P<domain>.+)"}],
            "filters": [{"column": "age", "pattern": "^[34]", "exclude": false}],
            "unique": "domain",
        }))
        .unwrap();
        assert_eq!(
            describe_spec(&spec),
            vec!["extract domain from email via /.*@(?P<domain>.+)/", "filter age ~ /^[34]/", "group by domain", "sort by count ▼"]
        );
        assert_eq!(default_view_name(&spec), "+x:domain +f:age=^[34] +u:domain");
        let mut b = b0.derive_tab();
        let w = apply_view_spec(&mut b, &spec).unwrap();
        assert!(w.is_empty(), "{w:?}");
        b.rebuild(&d);
        let vis = visible_names(&b);
        assert_eq!(vis, vec!["count", "domain"]);
        let rows: Vec<Vec<String>> =
            (0..b.len()).map(|i| b.visible().iter().map(|&c| b.cell(&d, i, c).into_owned()).collect()).collect();
        assert_eq!(rows, vec![vec!["1".to_string(), "a.com".into()], vec!["1".into(), "b.org".into()]]);
    }

    #[test]
    fn spec_apply_warnings() {
        let (b0, _) = people();
        let spec = parse_view_spec(&json!({"filters": [{"column": "nope", "pattern": "x"}], "sort": "zzz",
            "columns": ["name", "ghost"]}))
        .unwrap();
        let mut b = b0.derive_tab();
        let w = apply_view_spec(&mut b, &spec).unwrap();
        assert_eq!(w, vec!["filter skipped: no column 'nope'", "sort skipped: no column 'zzz'", "column 'ghost' not found"]);
        assert_eq!(visible_names(&b), vec!["name"]);
    }
}
