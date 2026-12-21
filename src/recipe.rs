//! Export a view as a recipe, and replay a recipe without the TUI
//! (recipe.py, recipepanel.py; spec/config-cli.md §9).
//!
//! A recipe is a JSON file holding everything needed to rebuild one view
//! from its input: how the input is parsed, the view spec (the shape the
//! control API takes), what the input was (line count and hash) and what
//! came out (row count and hash).  It holds no rows from the data.

use std::collections::HashMap;
use std::io::{IsTerminal, Write};

use serde_json::{Map, Value as J, json};
use sha2::{Digest, Sha256};

use crate::app::{App, Severity, Tab};
use crate::buffer::{ARRIVAL, Buffer, COUNT, Data, Derive, Src, is_metadata};
use crate::control::{self, derivation, describe_spec, filter_step, parse_view_spec, where_step};
use crate::delimiter::Delimiter;
use crate::pyfmt::py_repr;
use crate::stats::{SOURCE_INPUT, format_accounting, source_segments, summary};

pub const KIND: &str = "nless-recipe";
pub const FORMAT: i64 = 1;

// Exit codes for replay
pub const OK: i32 = 0;
/// The recipe could not be read or applied.
pub const FAILED: i32 = 1;
/// It ran, but the result could not be stood behind.
pub const UNVERIFIED: i32 = 2;

/// What a recipe needs from a tab.
pub struct Capture {
    pub view: String,
    pub spec: J,
    pub delimiter: J,
    /// Whether the first line names the columns; null where no line does.
    pub header: J,
    pub source_path: Option<String>,
    pub source_lines: Vec<String>,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    pub unsupported: Vec<String>,
}

// ── hashing ──────────────────────────────────────────────────────────

/// sha256 of the lines as read, each followed by a newline.
pub fn hash_lines<'a>(lines: impl IntoIterator<Item = &'a str>) -> String {
    let mut h = Sha256::new();
    for line in lines {
        h.update(line.trim_end_matches(['\r', '\n']).as_bytes());
        h.update(b"\n");
    }
    hex(&h.finalize())
}

/// sha256 of the output table: one JSON array per line, header first.
pub fn hash_table(columns: &[String], rows: &[Vec<String>]) -> String {
    let mut h = Sha256::new();
    for row in std::iter::once(columns).chain(rows.iter().map(|r| r.as_slice())) {
        h.update(crate::pyjson::dumps(&json!(row), crate::pyjson::COMPACT).as_bytes());
        h.update(b"\n");
    }
    hex(&h.finalize())
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

// ── export ───────────────────────────────────────────────────────────

fn visible_table(app: &App, t: &Tab) -> (Vec<String>, Vec<Vec<String>>) {
    app.view_rows(t)
}

/// `_spec_from_buffer`: the view spec that rebuilds this view from its input.
fn spec_from_buffer(t: &Tab, b: &Buffer, unsupported: &mut Vec<String>) -> J {
    // (source, pattern) in first-seen order, with the columns made
    let mut extracts: Vec<((String, String), Vec<(String, usize)>)> = vec![];
    let mut compute: Vec<J> = vec![];
    let mut expr_columns: Vec<String> = vec![];
    let mut aggregates: Vec<String> = vec![];
    let sort_col = b.sort.as_ref().map(|(s, _)| s.as_str()).filter(|s| !s.is_empty());

    for col in &b.columns {
        let name = &col.name;
        if col.substitution.is_some() {
            unsupported.push(format!("column '{name}' has a substitution (s/…/…/)"));
        }
        let is_agg = matches!(col.src, Src::Aggregate(_));
        if col.type_override.is_some() && !is_agg {
            unsupported.push(format!("column '{name}' has a type set by hand"));
        }
        if col.display_fmt.is_some() {
            unsupported.push(format!("column '{name}' has a converted time format"));
        }
        let computed = matches!(col.src, Src::Derived(_) | Src::Aggregate(_));
        if is_metadata(name) || !computed {
            continue;
        }
        if is_agg {
            if !col.hidden {
                aggregates.push(name.clone());
            } else if sort_col == Some(name.as_str()) {
                unsupported.push(format!("the view is sorted by '{name}', which is hidden"));
            }
            continue;
        }
        match &col.src {
            Src::Derived(Derive::Expr(e)) => {
                if e.columns.iter().any(|c| c == ARRIVAL) {
                    unsupported.push(format!(
                        "column '{name}' is worked out from the time each row arrived, which is different on every run"
                    ));
                }
                compute.push(json!({"name": name, "expr": e.source}));
                expr_columns.push(name.clone());
            }
            Src::Derived(Derive::Regex { column, group, pattern, .. }) => {
                let key = (column.clone(), pattern.clone());
                match extracts.iter_mut().find(|(k, _)| *k == key) {
                    Some((_, cols)) => cols.push((name.clone(), group - 1)),
                    None => extracts.push((key, vec![(name.clone(), group - 1)])),
                }
            }
            _ => {
                let how = derivation(col)
                    .and_then(|d| d.get("via").and_then(J::as_str).map(str::to_string))
                    .unwrap_or_else(|| "another column".into());
                unsupported.push(format!("column '{name}' is taken from {how} data, which a recipe cannot describe yet"));
            }
        }
    }

    let mut extract: Vec<J> = vec![];
    for ((source, pattern), cols) in &extracts {
        let groups = control::group_names(pattern);
        let made: HashMap<&str, usize> = cols.iter().map(|(n, i)| (n.as_str(), *i)).collect();
        let want: HashMap<&str, usize> = groups.iter().enumerate().map(|(i, g)| (g.as_str(), i)).collect();
        if made != want {
            unsupported.push(format!(
                "the columns taken from '{source}' by /{pattern}/ are not exactly that pattern's named groups"
            ));
        }
        if expr_columns.contains(source) {
            unsupported.push(format!("'{source}' is a computed column that another column is extracted from"));
        }
        extract.push(json!({"column": source, "pattern": pattern}));
    }

    let mut filters: Vec<J> = vec![];
    let mut wheres: Vec<J> = vec![];
    for f in &b.filters {
        if let Some(e) = &f.expr {
            if e.columns.iter().any(|c| c == ARRIVAL) {
                unsupported.push(format!(
                    "a filter on the time each row arrived ({}), which is different on every run",
                    e.source
                ));
            }
            wheres.push(J::String(e.source.clone()));
            continue;
        }
        if let Some(c) = f.column.as_deref().filter(|c| is_metadata(c)) {
            unsupported.push(format!("a filter on '{c}', which nless adds itself"));
            continue;
        }
        if f.pattern.is_none() {
            unsupported.push(format!("a filter on '{}' with flags", f.column.as_deref().unwrap_or("any column")));
            continue;
        }
        let mut entry = Map::new();
        if let Some(c) = &f.column {
            entry.insert("column".into(), json!(c));
        }
        entry.insert("pattern".into(), json!(f.text));
        if f.exclude {
            entry.insert("exclude".into(), J::Bool(true));
        }
        filters.push(J::Object(entry));
    }

    let visible = control::visible_names(b);
    for name in &visible {
        if is_metadata(name) && name != COUNT {
            unsupported.push(format!("the '{name}' column is shown; it is different on every run (hide it to export)"));
        }
    }
    let distinct: std::collections::HashSet<&String> = visible.iter().collect();
    if distinct.len() != visible.len() {
        unsupported.push("two visible columns have the same name".into());
    }
    let _ = t;

    let mut spec = Map::new();
    if !extract.is_empty() {
        spec.insert("extract".into(), J::Array(extract));
    }
    if !compute.is_empty() {
        spec.insert("compute".into(), J::Array(compute));
    }
    if !filters.is_empty() {
        spec.insert("filters".into(), J::Array(filters));
    }
    if !wheres.is_empty() {
        spec.insert("where".into(), J::Array(wheres));
    }
    if !b.unique.is_empty() {
        let mut u = b.unique.clone();
        u.sort();
        u.dedup();
        spec.insert("unique".into(), json!(u));
    }
    if !aggregates.is_empty() {
        spec.insert("aggregates".into(), json!(aggregates));
    }
    // Written even when empty: in a recipe nothing is left to a default
    spec.insert("sort".into(), json!(sort_col));
    spec.insert("sort_desc".into(), J::Bool(sort_col.is_some() && b.sort.as_ref().is_some_and(|(_, d)| *d)));
    spec.insert("columns".into(), json!(visible.iter().filter(|n| *n != COUNT).collect::<Vec<_>>()));
    J::Object(spec)
}

/// `definition`: a view's spec and delimiter as a recipe would hold them.
/// Whatever a recipe cannot carry is added to `unsupported`, in words.
pub fn definition(t: &Tab, b: &Buffer, kind: &str, inputs: usize, unsupported: &mut Vec<String>) -> (J, J) {
    if kind != SOURCE_INPUT || inputs != 1 {
        unsupported.push(
            "its rows do not come straight from one input (merged files, an excluded-lines tab, or a tab built from another tab's rows)"
                .into(),
        );
    }
    if t.loading.is_some() {
        unsupported.push("it is still being built".into());
    }
    if b.window.is_some() {
        unsupported.push("a time window is set".into());
    }
    let delimiter = if t.raw() {
        J::String("raw".into())
    } else {
        match &t.parse.splitter {
            Some(s) => J::String(control::delimiter_value(&s.delim)),
            None => J::Null,
        }
    };
    if delimiter.is_null() {
        unsupported.push("its input has no delimiter yet".into());
    }
    let spec = spec_from_buffer(t, b, unsupported);
    if let Err(e) = parse_view_spec(&spec) {
        unsupported.push(e);
    }
    (spec, delimiter)
}

/// `os.path.abspath`: absolute and normalized, symlinks left alone.
pub fn abspath(p: &str) -> String {
    let path = std::path::Path::new(p);
    let full = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(path)
    };
    let mut parts: Vec<String> = vec![];
    for c in full.components() {
        match c {
            std::path::Component::ParentDir => {
                parts.pop();
            }
            std::path::Component::Normal(s) => parts.push(s.to_string_lossy().into_owned()),
            _ => {}
        }
    }
    format!("/{}", parts.join("/"))
}

/// `capture`: copy a view's definition, input and output.
pub fn capture(app: &App, gi: usize, ti: usize, view: &str) -> Capture {
    let t = &app.groups[gi].tabs[ti];
    let mut unsupported = vec![];
    let Some(b) = t.buf.as_ref() else {
        return Capture {
            view: view.into(),
            spec: J::Object(Map::new()),
            delimiter: J::Null,
            header: J::Null,
            source_path: None,
            source_lines: vec![],
            columns: vec![],
            rows: vec![],
            unsupported: vec!["it is still being built".into()],
        };
    };
    let d = app.data_of(t);
    let (kind, segs) = source_segments(b, d, t.parse.merged);
    let (spec, delimiter) = definition(t, b, kind, segs.len(), &mut unsupported);
    let (columns, rows) = visible_table(app, t);
    let source_lines = if segs.len() == 1 {
        segs[0].iter().map(|&i| d.lines.get(i as usize).to_string()).collect()
    } else {
        vec![]
    };
    let header = match &t.parse.splitter {
        Some(sp) if !t.raw() && !crate::ingest::headerless(&sp.delim) => J::Bool(!sp.headless),
        _ => J::Null,
    };
    Capture {
        view: view.into(),
        spec,
        delimiter,
        header,
        source_path: app.stream_path(t.stream).map(|p| abspath(&p)),
        source_lines,
        columns,
        rows,
        unsupported,
    }
}

/// The accounting with its example lines removed: a recipe holds no data.
fn without_examples(result: &J) -> J {
    let mut cleaned = Map::new();
    if let J::Object(m) = result {
        for (k, v) in m {
            if k != "steps" {
                cleaned.insert(k.clone(), v.clone());
            }
        }
    }
    let steps: Vec<J> = result
        .get("steps")
        .and_then(J::as_array)
        .map(|a| {
            a.iter()
                .map(|s| match s {
                    J::Object(m) => J::Object(m.iter().filter(|(k, _)| *k != "examples").map(|(k, v)| (k.clone(), v.clone())).collect()),
                    o => o.clone(),
                })
                .collect()
        })
        .unwrap_or_default();
    cleaned.insert("steps".into(), J::Array(steps));
    J::Object(cleaned)
}

fn reasons(acc: &J) -> Vec<String> {
    let list = |k: &str| -> Vec<String> {
        acc.get(k)
            .and_then(J::as_array)
            .map(|a| a.iter().map(|v| v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string())).collect())
            .unwrap_or_default()
    };
    let p = list("problems");
    if !p.is_empty() { p } else { list("unverified") }
}

pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// `build_recipe`: assemble the recipe, or say why the view cannot be exported.
pub fn build_recipe(cap: &Capture, accounting: &J) -> Result<J, String> {
    if !cap.unsupported.is_empty() {
        return Err(format!(
            "This view cannot be exported as a recipe:\n{}",
            cap.unsupported.iter().map(|r| format!("• {r}")).collect::<Vec<_>>().join("\n")
        ));
    }
    if accounting.get("reconciles") != Some(&J::Bool(true)) {
        let why = reasons(accounting);
        let tail = if why.is_empty() { String::new() } else { format!(" ({})", why.join("; ")) };
        return Err(format!("This view cannot be exported: its rows could not be checked against the input{tail}"));
    }
    let shown = accounting.pointer("/shown/rows").and_then(J::as_u64);
    let lines = accounting.pointer("/source/lines").and_then(J::as_u64);
    if shown != Some(cap.rows.len() as u64) || lines != Some(cap.source_lines.len() as u64) {
        return Err("The view changed while it was being exported; try again".into());
    }
    let size = cap.source_path.as_ref().and_then(|p| std::fs::metadata(p).ok()).map(|m| m.len());
    let spec = parse_view_spec(&cap.spec)?;
    Ok(json!({
        "kind": KIND,
        "format": FORMAT,
        "nless_version": version(),
        "exported_at": chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S+00:00").to_string(),
        "view": cap.view,
        "source": {
            "path": cap.source_path,
            "name": cap.source_path.as_deref().map(crate::app::basename),
            "bytes": size,
            "lines": cap.source_lines.len(),
            "sha256": hash_lines(cap.source_lines.iter().map(String::as_str)),
        },
        "delimiter": cap.delimiter,
        "header": cap.header,
        "spec": cap.spec,
        "steps": describe_spec(&spec),
        "output": {
            "columns": cap.columns,
            "rows": cap.rows.len(),
            "sha256": hash_table(&cap.columns, &cap.rows),
        },
        "accounting": without_examples(accounting),
    }))
}

/// `export_buffer`: a tab's view as a recipe.
pub fn export_tab(app: &App, gi: usize, ti: usize, view: &str) -> Result<J, String> {
    let cap = capture(app, gi, ti, view);
    if !cap.unsupported.is_empty() {
        return build_recipe(&cap, &J::Object(Map::new()));
    }
    let t = &app.groups[gi].tabs[ti];
    let acc = crate::stats::account_tab(app, t).unwrap_or(J::Null);
    build_recipe(&cap, &acc)
}

pub fn save_recipe(recipe: &J, path: &str) -> std::io::Result<()> {
    let mut s = crate::pyjson::dumps(recipe, crate::pyjson::indented(2));
    s.push('\n');
    std::fs::write(path, s)
}

pub fn default_recipe_path(source: Option<&str>) -> String {
    let stem = source
        .map(|s| {
            let base = crate::app::basename(s);
            // os.path.splitext: a leading dot is not an extension
            match base.rfind('.') {
                Some(i) if base[..i].chars().any(|c| c != '.') => base[..i].to_string(),
                _ => base,
            }
        })
        .unwrap_or_default();
    format!("{}.recipe.json", if stem.is_empty() { "view" } else { &stem })
}


/// `:recipe [path]`: export the current view for `nless --replay`.
pub fn export_command(app: &mut App, args: &str) {
    let gi = app.cur_group;
    let Some(ti) = app.groups.get(gi).map(|g| g.cur) else { return };
    let t = &app.groups[gi].tabs[ti];
    let view = t.name.clone();
    let path = match crate::pyfmt::py_strip(args) {
        "" => default_recipe_path(app.stream_path(t.stream).as_deref()),
        p => p.to_string(),
    };
    let result = export_tab(app, gi, ti, &view)
        .and_then(|r| save_recipe(&r, &path).map(|_| r).map_err(|e| crate::pyfmt::os_error(&e, &path)));
    match result {
        Err(msg) => app.notify_titled("Recipe", &msg, Severity::Error, 12.0),
        Ok(recipe) => {
            let rows = recipe.pointer("/output/rows").and_then(J::as_u64).unwrap_or(0) as usize;
            let lines = recipe.pointer("/source/lines").and_then(J::as_u64).unwrap_or(0) as usize;
            let msg = format!(
                "Wrote recipe to {path}: {} rows from {} lines, checked against the input.\nRebuild it with: nless --replay {path}",
                crate::app::commas(rows),
                crate::app::commas(lines)
            );
            app.notify_titled("Recipe", &msg, Severity::Info, 8.0);
        }
    }
}

// ── replay ───────────────────────────────────────────────────────────

/// `load_recipe`: read and validate a recipe file.
pub fn load_recipe(path: &str) -> Result<J, String> {
    let text = match std::fs::read(path) {
        Ok(b) => String::from_utf8_lossy(&b).into_owned(),
        Err(e) => {
            let msg = e.to_string();
            let msg = msg.split(" (os error").next().unwrap_or(&msg).to_string();
            return Err(format!("cannot read recipe {path}: {msg}"));
        }
    };
    let recipe: J = serde_json::from_str(&text).map_err(|e| format!("{path} is not a recipe: invalid JSON ({e})"))?;
    if !recipe.is_object() || recipe.get("kind").and_then(J::as_str) != Some(KIND) {
        return Err(format!("{path} is not an nless recipe"));
    }
    let format = recipe.get("format");
    if !format.is_some_and(|f| f.as_i64() == Some(FORMAT) && !f.is_boolean()) {
        let shown = match format {
            None | Some(J::Null) => "None".to_string(),
            Some(J::String(s)) => py_repr(s),
            Some(J::Bool(b)) => if *b { "True".into() } else { "False".into() },
            Some(v) => v.to_string(),
        };
        return Err(format!("{path} uses recipe format {shown}; this nless reads format {FORMAT}"));
    }
    for key in ["spec", "source", "output"] {
        if !recipe.get(key).is_some_and(J::is_object) {
            return Err(format!("{path} is missing '{key}'"));
        }
    }
    if !recipe.get("delimiter").is_some_and(J::is_string) {
        return Err(format!("{path} is missing 'delimiter'"));
    }
    let columns = recipe["output"].get("columns");
    if !columns.and_then(J::as_array).is_some_and(|a| a.iter().all(J::is_string)) {
        return Err(format!("{path} is missing 'output.columns'"));
    }
    parse_view_spec(&recipe["spec"]).map_err(|e| format!("{path} has an invalid spec: {e}"))?;
    Ok(recipe)
}

/// The outcome of replaying a recipe.
pub struct Replay {
    pub code: i32,
    pub error: Option<String>,
    pub source_lines: usize,
    pub source_sha256: String,
    pub source_matches: bool,
    pub accounting: J,
    pub columns: Vec<String>,
    pub rows: Vec<Vec<String>>,
    pub output_sha256: String,
    pub output_matches: bool,
}

impl Default for Replay {
    fn default() -> Self {
        Replay {
            code: FAILED,
            error: None,
            source_lines: 0,
            source_sha256: String::new(),
            source_matches: false,
            accounting: J::Object(Map::new()),
            columns: vec![],
            rows: vec![],
            output_sha256: String::new(),
            output_matches: false,
        }
    }
}

/// `replay`: rebuild a recipe's view from `source` (a path, or None for stdin).
pub fn replay(recipe: &J, source: Option<&str>) -> Replay {
    use clap::Parser;
    let mut out = Replay::default();
    let delimiter = recipe["delimiter"].as_str().unwrap_or_default().to_string();
    let mut args = crate::cli::Args::parse_from(["nless"]);
    args.filename = source.map(|s| vec![s.to_string()]).unwrap_or_default();
    // the first line as the recipe read it; one from before a table could
    // be found to have no header read it as the header
    args.header = recipe.get("header").and_then(J::as_bool).unwrap_or(true);
    args.no_header = !args.header;
    if delimiter == "raw" {
        args.raw = true;
    } else {
        args.delimiter = Some(delimiter.clone());
        if let Err(e) = Delimiter::from_name(&delimiter) {
            out.error = Some(format!("cannot open the input: {e}"));
            return out;
        }
    }
    let opts = match crate::cli::validate(args) {
        Ok(o) => o,
        Err((m, _, _)) => {
            out.error = Some(format!("cannot open the input: {m}"));
            return out;
        }
    };
    let mut app = App::new(opts, false);
    app.open_initial();
    drive(&mut app, recipe, &mut out);
    out
}

fn drive(app: &mut App, recipe: &J, out: &mut Replay) {
    // the whole input, and the first tab set up and settled
    loop {
        app.pump();
        let st = &app.streams[app.groups[0].stream];
        let t = &app.groups[0].tabs[0];
        if st.done && t.buf.is_some() && t.loading.is_none() {
            app.pump();
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    app.cur_group = 0;
    let stream = app.groups[0].stream;
    let lines = &app.streams[stream].data.lines;
    out.source_lines = lines.len();
    out.source_sha256 = hash_lines(lines.iter());
    let recorded = &recipe["source"];
    out.source_matches = recorded.get("lines").and_then(J::as_u64) == Some(out.source_lines as u64)
        && recorded.get("sha256").and_then(J::as_str) == Some(out.source_sha256.as_str());

    let mut spec = match parse_view_spec(&recipe["spec"]) {
        Ok(s) => s,
        Err(e) => {
            out.error = Some(e);
            return;
        }
    };
    spec.default_sort = false; // a recipe says exactly how its view is sorted
    let name = recipe.get("view").and_then(J::as_str).filter(|s| !s.is_empty()).unwrap_or("replay").to_string();
    let (ti, warnings) = match app.create_view_from_spec((0, 0), 0, &spec, &name, true) {
        Ok(r) => r,
        Err(e) => {
            out.error = Some(e);
            return;
        }
    };
    if !warnings.is_empty() {
        out.error = Some(format!("the recipe does not fit this input: {}", warnings.join("; ")));
        return;
    }
    let t = &app.groups[0].tabs[ti];
    let b = t.buf.as_ref().unwrap();
    let uses_arrival = b
        .columns
        .iter()
        .filter_map(|c| match &c.src {
            Src::Derived(Derive::Expr(e)) => Some(e),
            _ => None,
        })
        .chain(b.filters.iter().filter_map(|f| f.expr.as_ref()))
        .any(|e| e.columns.iter().any(|c| c == ARRIVAL));
    if uses_arrival {
        out.error =
            Some(format!("the recipe uses '{ARRIVAL}', the time each row arrived, which is different on every run"));
        return;
    }
    out.accounting = crate::stats::account_tab(app, t).unwrap_or(J::Object(Map::new()));

    let (columns, rows) = visible_table(app, t);
    let wanted: Vec<String> = recipe["output"]["columns"]
        .as_array()
        .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
        .unwrap_or_default();
    let (mut a, mut w) = (columns.clone(), wanted.clone());
    a.sort();
    w.sort();
    let distinct: std::collections::HashSet<&String> = columns.iter().collect();
    if a != w || distinct.len() != columns.len() {
        out.error = Some(format!(
            "the replayed view has columns {}, but the recipe recorded {}",
            py_list(&columns),
            py_list(&wanted)
        ));
        return;
    }
    let order: Vec<usize> = wanted.iter().map(|n| columns.iter().position(|c| c == n).unwrap()).collect();
    out.rows = rows.into_iter().map(|r| order.iter().map(|&i| r.get(i).cloned().unwrap_or_default()).collect()).collect();
    out.columns = wanted;
    out.output_sha256 = hash_table(&out.columns, &out.rows);
    out.output_matches = recipe["output"].get("rows").and_then(J::as_u64) == Some(out.rows.len() as u64)
        && recipe["output"].get("sha256").and_then(J::as_str) == Some(out.output_sha256.as_str());

    out.code = if out.accounting.get("reconciles") != Some(&J::Bool(true))
        || out.accounting.pointer("/shown/rows").and_then(J::as_u64) != Some(out.rows.len() as u64)
        || (out.source_matches && !out.output_matches)
    {
        UNVERIFIED
    } else {
        OK
    };
}

fn py_list(v: &[String]) -> String {
    format!("[{}]", v.iter().map(|s| py_repr(s)).collect::<Vec<_>>().join(", "))
}

fn short(digest: Option<&str>) -> String {
    match digest {
        Some(d) if !d.is_empty() => format!("{}…", d.chars().take(12).collect::<String>()),
        _ => "none".into(),
    }
}

fn count(v: Option<&J>) -> String {
    match v {
        Some(J::Number(n)) if n.is_i64() || n.is_u64() => {
            let i = n.as_i64().unwrap_or(0);
            let s = crate::app::commas(i.unsigned_abs() as usize);
            if i < 0 { format!("-{s}") } else { s }
        }
        _ => "an unknown number of".into(),
    }
}

fn strings(v: Option<&J>) -> Vec<String> {
    v.and_then(J::as_array)
        .map(|a| a.iter().filter_map(|x| x.as_str().map(str::to_string)).collect())
        .unwrap_or_default()
}

/// (step, detail, count, what is counted) for each step of an accounting.
fn step_counts(acc: Option<&J>) -> Vec<(J, J, J, &'static str)> {
    let mut out = vec![];
    let Some(steps) = acc.and_then(|a| a.get("steps")).and_then(J::as_array) else { return out };
    for s in steps {
        let J::Object(m) = s else { continue };
        for (key, unit) in [("rows_out", "rows left"), ("groups", "groups")] {
            if let Some(v) = m.get(key) {
                out.push((
                    m.get("step").cloned().unwrap_or(J::Null),
                    m.get("detail").cloned().unwrap_or(J::Null),
                    v.clone(),
                    unit,
                ));
            }
        }
    }
    out
}

fn py_str(v: &J) -> String {
    match v {
        J::String(s) => s.clone(),
        J::Null => "None".into(),
        J::Bool(b) => if *b { "True".into() } else { "False".into() },
        o => o.to_string(),
    }
}

fn py_truthy(v: &J) -> bool {
    control::truthy(v)
}

/// `differences`: why the same input gave another result.
pub fn differences(recipe: &J, out: &Replay) -> Vec<String> {
    let mut found = vec![];
    let exported = strings(recipe.get("steps"));
    let steps = parse_view_spec(&recipe["spec"]).map(|s| describe_spec(&s)).unwrap_or_default();
    if !exported.is_empty() && steps != exported {
        let was = exported.iter().filter(|s| !steps.contains(s)).cloned().collect::<Vec<_>>().join("; ");
        let now = steps.iter().filter(|s| !exported.contains(s)).cloned().collect::<Vec<_>>().join("; ");
        if !was.is_empty() || !now.is_empty() {
            found.push(format!(
                "the steps are not the ones that were exported: now '{}', exported as '{}'",
                if now.is_empty() { "none" } else { &now },
                if was.is_empty() { "none" } else { &was }
            ));
        } else {
            found.push("the steps are not in the order they were exported in".into());
        }
    }
    let recorded = recipe.get("accounting");
    for (before, after) in step_counts(recorded).iter().zip(step_counts(Some(&out.accounting)).iter()) {
        if before.0 == after.0 && before.2 != after.2 {
            let name =
                if py_truthy(&after.1) { format!("{} {}", py_str(&after.0), py_str(&after.1)) } else { py_str(&after.0) };
            found.push(format!(
                "{name}: {} {}, {} in the recording",
                count(Some(&after.2)),
                after.3,
                count(Some(&before.2))
            ));
            break; // the steps after it differ because this one does
        }
    }
    let was_notes = strings(recorded.filter(|r| r.is_object()).and_then(|r| r.get("notes")));
    let now_notes = strings(out.accounting.get("notes"));
    found.extend(was_notes.iter().filter(|n| !now_notes.contains(n)).map(|n| format!("in the recording but not now: {n}")));
    found.extend(now_notes.iter().filter(|n| !was_notes.contains(n)).map(|n| format!("now but not in the recording: {n}")));
    if found.is_empty() {
        found.push(
            "the steps, row counts and left-out cells are the same, so the difference is in the text of a cell or the order of the rows"
                .into(),
        );
    }
    found
}

/// `report`: what replay did and whether the result can be stood behind.
pub fn report(recipe: &J, out: &Replay, source_label: &str) -> Vec<String> {
    let view = recipe.get("view").filter(|v| py_truthy(v)).map(py_str).unwrap_or_else(|| "view".into());
    let mut lines = vec![format!("replayed '{view}' against {source_label}")];
    if let Some(e) = &out.error {
        lines.push(format!("✗ {e}"));
        return lines;
    }
    let recorded = &recipe["source"];
    if out.source_matches {
        lines.push(format!(
            "✓ input matches the recording: {} lines, sha256 {}",
            crate::app::commas(out.source_lines),
            short(Some(&out.source_sha256))
        ));
    } else {
        lines.push(format!(
            "⚠ input differs from the recording: {} lines, sha256 {} (recorded {} lines, sha256 {})",
            crate::app::commas(out.source_lines),
            short(Some(&out.source_sha256)),
            count(recorded.get("lines")),
            short(recorded.get("sha256").and_then(J::as_str))
        ));
    }
    if out.accounting.get("reconciles") == Some(&J::Bool(true)) {
        lines.push(summary(&out.accounting));
    } else {
        let why = reasons(&out.accounting);
        lines.push(format!(
            "✗ the rows could not be checked against the input{}",
            if why.is_empty() { String::new() } else { format!(": {}", why.join("; ")) }
        ));
    }
    let was = &recipe["output"];
    let n = crate::app::commas(out.rows.len());
    if out.output_matches {
        lines.push(format!("✓ result matches the recording: {n} rows, sha256 {}", short(Some(&out.output_sha256))));
    } else if out.source_matches {
        let before = recipe.get("nless_version").map(py_str).unwrap_or_else(|| "None".into());
        let now = version();
        lines.push(format!(
            "✗ result differs from the recording although the input is the same: {n} rows, sha256 {} (recorded {} rows, sha256 {})",
            short(Some(&out.output_sha256)),
            count(was.get("rows")),
            short(was.get("sha256").and_then(J::as_str))
        ));
        lines.extend(differences(recipe, out).into_iter().map(|l| format!("    {l}")));
        lines.push(if before == now {
            format!("    exported by nless {before}, the same version as this one")
        } else {
            format!("    exported by nless {before}; this is nless {now}")
        });
    } else {
        lines.push(format!(
            "· result differs from the recording, as the input does: {n} rows (recorded {})",
            count(was.get("rows"))
        ));
    }
    if out.code == UNVERIFIED {
        lines.push("✗ no table written".into());
    }
    lines
}

/// `nless --replay`: rebuild the view, check it, write the table.
pub fn run_replay(recipe_path: &str, source: Option<&str>, output_format: &str) -> i32 {
    let recipe = match load_recipe(recipe_path) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("nless: {e}");
            return FAILED;
        }
    };
    let path: Option<String> = if source == Some("-") {
        None
    } else {
        source.map(str::to_string).or_else(|| recipe["source"].get("path").and_then(J::as_str).map(str::to_string))
    };
    let label = path.clone().unwrap_or_else(|| "standard input".into());
    if path.is_none() && source != Some("-") && std::io::stdin().is_terminal() {
        eprintln!(
            "nless: cannot replay: the recipe records no input file. Name one, or pass - to read standard input."
        );
        return FAILED;
    }
    if let Some(p) = &path {
        if !std::path::Path::new(p).is_file() {
            eprintln!("nless: cannot replay: no such file: {p}");
            return FAILED;
        }
    }
    let result = replay(&recipe, path.as_deref());
    let mut err = std::io::stderr().lock();
    for (i, line) in report(&recipe, &result, &label).iter().enumerate() {
        let _ = if i == 0 { writeln!(err, "nless: {line}") } else { writeln!(err, "  {line}") };
    }
    if result.error.is_some() || result.code != OK {
        return if result.code == OK { FAILED } else { result.code };
    }
    let mut out = std::io::BufWriter::new(std::io::stdout().lock());
    let _ = crate::output::write(&mut out, &result.columns, &result.rows, crate::output::Format::from_name(output_format));
    let _ = out.flush();
    OK
}

// ── the V panel (recipepanel.py) ─────────────────────────────────────

/// A view's definition in words.
#[derive(Clone, Debug, Default)]
pub struct ViewRecipe {
    pub view: String,
    pub source: String,
    pub steps: Vec<String>,
    /// (column, how it is worked out)
    pub derived: Vec<(String, String)>,
    /// Why the view cannot be exported as a recipe; empty if it can.
    pub not_exportable: Vec<String>,
}

/// The open recipe panel.
#[derive(Clone, Debug, Default)]
pub struct PanelState {
    pub recipe: ViewRecipe,
    /// The row accounting as lines.
    pub rows: Option<Vec<String>>,
    pub scroll: usize,
}

fn delimiter_words(d: &str) -> Option<&'static str> {
    Some(match d {
        "," => "comma-separated",
        "\t" => "tab-separated",
        " " => "space-separated",
        "  " => "space-aligned columns",
        "|" => "pipe-separated",
        ";" => "semicolon-separated",
        "json" => "JSON",
        "raw" => "raw lines",
        _ => return None,
    })
}

fn source_words(app: &App, t: &Tab, kind: &str, inputs: usize, lines: usize) -> String {
    let unit = if kind == SOURCE_INPUT { "line" } else { "row" };
    let where_ = if kind != SOURCE_INPUT {
        "rows this tab holds itself".to_string()
    } else if inputs > 1 {
        format!("{inputs} inputs merged")
    } else if let Some(p) = app.stream_path(t.stream) {
        abspath(&p)
    } else if let Some(cmd) = app.stream_command(t.stream) {
        format!("the output of `{cmd}`")
    } else {
        "standard input".into()
    };
    let how = if t.raw() {
        "raw lines".to_string()
    } else {
        match t.parse.splitter.as_ref().map(|s| &s.delim) {
            Some(Delimiter::Regex { pattern, .. }) => format!("parsed by /{pattern}/"),
            None => "not parsed yet".into(),
            Some(d) => {
                let v = control::delimiter_value(d);
                let split = delimiter_words(&v).map(str::to_string).unwrap_or_else(|| format!("split on {}", py_repr(&v)));
                let numbered = t.parse.splitter.as_ref().is_some_and(|s| s.headless);
                if numbered { format!("{split}, no header line (the columns are numbered)") } else { split }
            }
        }
    };
    format!("{where_}, {} {unit}{}, {how}", crate::app::commas(lines), if lines == 1 { "" } else { "s" })
}

fn split_label(d: &Delimiter) -> String {
    match d {
        Delimiter::Regex { pattern, .. } => format!("/{pattern}/"),
        d => control::delimiter_value(d),
    }
}

/// `_column_steps`: one step per pattern, split or expression that makes columns.
fn column_steps(b: &Buffer) -> Vec<String> {
    let mut order: Vec<(String, String, String)> = vec![];
    let mut names: HashMap<(String, String, String), Vec<String>> = HashMap::new();
    for col in &b.columns {
        if is_metadata(&col.name) {
            continue;
        }
        let Src::Derived(d) = &col.src else { continue };
        let key = match d {
            Derive::Expr(e) => ("expr".to_string(), col.name.clone(), e.source.clone()),
            Derive::Regex { column, pattern, .. } => ("regex".into(), column.clone(), pattern.clone()),
            Derive::Split { column, splitter, .. } => ("split".into(), column.clone(), split_label(&splitter.delim)),
            Derive::Json { .. } | Derive::Kv { .. } => {
                let how = derivation(col).unwrap_or(J::Null);
                (py_str(&how["via"]), py_str(&how["source"]), String::new())
            }
        };
        if !names.contains_key(&key) {
            order.push(key.clone());
        }
        names.entry(key).or_default().push(col.name.clone());
    }
    order
        .iter()
        .map(|key| {
            let (via, source, detail) = key;
            let made = names[key].join(", ");
            match via.as_str() {
                "expr" => format!("compute {source} = {detail}"),
                "regex" => format!("extract {made} from {source} via /{detail}/"),
                "split" => format!("split {source} on {} into {made}", py_repr(detail)),
                "json" => format!("take {made} from the JSON in {source}"),
                _ => format!("take the key=value pairs {made} from {source}"),
            }
        })
        .collect()
}

/// `_how`: where one derived column's cells come from.
fn how(col: &crate::buffer::Column) -> Option<String> {
    let d = derivation(col)?;
    let s = |k: &str| py_str(&d[k]);
    Some(match s("via").as_str() {
        "aggregate" => {
            let f = s("function");
            let what = if f == "distinct" { "distinct values".to_string() } else { f };
            format!("{what} of {}, per group", s("source"))
        }
        "expr" => format!("= {}", s("expr")),
        "regex" => format!("from {}, by /{}/", s("source"), s("pattern")),
        "json" => format!("from the JSON in {}, key {}", s("source"), s("key")),
        "kv" => format!("from {}, key {}", s("source"), s("key")),
        _ => {
            let Src::Derived(Derive::Split { splitter, index, .. }) = &col.src else { return None };
            format!("from {}, part {} of a split on {}", s("source"), index + 1, py_repr(&split_label(&splitter.delim)))
        }
    })
}

/// `_format_window`: 2592000 is `30d`.
pub fn format_window(seconds: f64, rolling: bool) -> String {
    if seconds == 0.0 {
        return "off".into();
    }
    let mut parts = String::new();
    let mut remaining = seconds;
    for (unit, size) in [("d", 86400.0), ("h", 3600.0), ("m", 60.0)] {
        if remaining >= size {
            parts.push_str(&format!("{}{unit}", (remaining / size).floor() as i64));
            remaining %= size;
        }
    }
    if remaining > 0.0 && parts.is_empty() {
        parts.push_str(&format!("{}s", remaining as i64));
    }
    if rolling {
        parts.push_str(" (rolling)");
    }
    parts
}

/// `_steps`: the view's steps, in the order nless applies them.
fn steps(t: &Tab, b: &Buffer) -> Vec<String> {
    let on_screen: Vec<&crate::buffer::Column> = control::render_order(b).into_iter().map(|i| &b.columns[i]).collect();
    let mut steps = column_steps(b);
    for col in &b.columns {
        if let Some((re, repl)) = &col.substitution {
            steps.push(format!("substitute in {}: s/{}/{repl}/", col.name, re.as_str()));
        }
        if let Some(ty) = col.type_override.filter(|_| !matches!(col.src, Src::Aggregate(_))) {
            steps.push(format!("read {} as {}", col.name, ty.name()));
        }
        if let Some(f) = &col.display_fmt {
            steps.push(format!("show the times in {} as {f}", col.name));
        }
    }
    for f in &b.filters {
        match &f.expr {
            Some(e) => steps.push(where_step(&e.source)),
            None => steps.push(filter_step(f.column.as_deref(), &f.text, f.exclude)),
        }
    }
    if let Some(w) = &b.window {
        let by = w.column.clone().unwrap_or_else(|| "arrival time".into());
        steps.push(format!("keep the last {}, by {by}", format_window(w.seconds, w.rolling)));
    }
    let keys: Vec<&str> = on_screen.iter().filter(|c| b.unique.contains(&c.name)).map(|c| c.name.as_str()).collect();
    if !keys.is_empty() {
        steps.push(format!("group by {}", keys.join(", ")));
    }
    let aggs: Vec<&str> =
        on_screen.iter().filter(|c| matches!(c.src, Src::Aggregate(_))).map(|c| c.name.as_str()).collect();
    if !aggs.is_empty() {
        steps.push(format!("aggregate {}", aggs.join(", ")));
    }
    if let Some((s, desc)) = b.sort.as_ref().filter(|(s, _)| !s.is_empty()) {
        steps.push(format!("sort by {s} {}", if *desc { "▼" } else { "▲" }));
    }
    // Grouping hides the other columns itself; that is not a step.
    let hidden: Vec<&str> = on_screen
        .iter()
        .filter(|c| c.hidden && !is_metadata(&c.name) && !b.pivot_hidden().contains(&c.name))
        .map(|c| c.name.as_str())
        .collect();
    if !hidden.is_empty() {
        steps.push(format!("hide {}", hidden.join(", ")));
    }
    if let Some(s) = &t.search {
        steps.push(format!("search /{}/", s.pattern));
    }
    steps
}

/// `describe_view`: read a view's recipe off its state.
pub fn describe_view(app: &App, t: &Tab, view: &str) -> ViewRecipe {
    let Some(b) = t.buf.as_ref() else {
        return ViewRecipe {
            view: view.into(),
            source: "not parsed yet".into(),
            not_exportable: vec!["it is still being built".into()],
            ..Default::default()
        };
    };
    let d: &Data = app.data_of(t);
    let (kind, segs) = source_segments(b, d, t.parse.merged);
    let lines: usize = segs.iter().map(|s| s.len()).sum();
    let mut not_exportable = vec![];
    definition(t, b, kind, segs.len(), &mut not_exportable);
    let derived = control::render_order(b)
        .into_iter()
        .map(|i| &b.columns[i])
        .filter(|c| !is_metadata(&c.name))
        .filter_map(|c| how(c).map(|h| (c.name.clone(), h)))
        .collect();
    ViewRecipe {
        view: view.into(),
        source: source_words(app, t, kind, segs.len(), lines),
        steps: steps(t, b),
        derived,
        not_exportable,
    }
}

pub const COUNTING: &str = "counting…";

/// `sections`: the panel as headed blocks of lines.
pub fn sections(recipe: &ViewRecipe, rows: Option<&[String]>) -> Vec<(String, Vec<String>)> {
    let steps: Vec<String> = recipe.steps.iter().enumerate().map(|(i, s)| format!("{}. {s}", i + 1)).collect();
    let mut blocks = vec![
        ("Source".to_string(), vec![recipe.source.clone()]),
        (
            "Steps".to_string(),
            if steps.is_empty() { vec!["none: every row of the source, as it was read".to_string()] } else { steps },
        ),
    ];
    if !recipe.derived.is_empty() {
        let width = recipe.derived.iter().map(|(n, _)| n.chars().count()).max().unwrap_or(0);
        blocks.push((
            "Derived columns".into(),
            recipe
                .derived
                .iter()
                .map(|(n, h)| format!("{n}{}  {h}", " ".repeat(width - n.chars().count())))
                .collect(),
        ));
    }
    blocks.push(("Rows".into(), rows.map(|r| r.to_vec()).unwrap_or_else(|| vec![COUNTING.to_string()])));
    if !recipe.not_exportable.is_empty() {
        blocks.push((
            "Cannot be exported with :recipe".into(),
            recipe.not_exportable.iter().map(|r| format!("• {r}")).collect(),
        ));
    } else {
        blocks.push(("Export".into(), vec![":recipe [path] writes this as a replayable file".into()]));
    }
    blocks
}

/// `as_text`: the panel as plain text, for the clipboard.
pub fn as_text(recipe: &ViewRecipe, rows: Option<&[String]>) -> String {
    let mut title = "How this view was built".to_string();
    if !recipe.view.is_empty() {
        title.push_str(&format!(": {}", recipe.view));
    }
    let mut out = vec![title];
    for (heading, lines) in sections(recipe, rows) {
        out.push(String::new());
        out.push(heading);
        out.extend(lines.iter().map(|l| format!("  {l}")));
    }
    out.join("\n") + "\n"
}

/// `V`: show how the current view was built.
pub fn open_panel(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    let recipe = describe_view(app, t, &t.name);
    let rows = crate::stats::account_tab(app, t).map(|r| format_accounting(&r));
    app.recipe_panel = Some(PanelState { recipe, rows, scroll: 0 });
    app.dirty = true;
}

pub fn panel_key(app: &mut App, key: &str) {
    let Some(p) = app.recipe_panel.as_mut() else { return };
    match key {
        "q" | "escape" => app.recipe_panel = None,
        "j" | "down" => p.scroll += 1,
        "k" | "up" => p.scroll = p.scroll.saturating_sub(1),
        "y" => {
            let text = as_text(&p.recipe, p.rows.as_deref());
            crate::ui::copy_to_clipboard(&text);
            app.notify("Recipe copied to clipboard.", Severity::Info);
        }
        _ => {}
    }
    app.dirty = true;
}

#[cfg(test)]
mod tests {
    use super::*;

    const PEOPLE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/inputs/people-1000.csv");

    fn loaded(path: &str) -> App {
        use clap::Parser;
        let args = crate::cli::Args::parse_from(["nless", path]);
        let opts = crate::cli::validate(args).map_err(|e| e.0).unwrap();
        let mut app = App::new(opts, false);
        app.open_initial();
        loop {
            app.pump();
            let t = &app.groups[0].tabs[0];
            if app.streams[0].done && t.buf.is_some() && t.loading.is_none() {
                app.pump();
                return app;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    /// A recipe says how the first line was read, and its replay reads it so.
    #[test]
    fn the_first_line_is_replayed_as_it_was_read() {
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, text: &str| {
            let p = dir.path().join(name);
            std::fs::write(&p, text).unwrap();
            p.to_string_lossy().into_owned()
        };
        let named = file("named.csv", "name,age\nAlice,30\nBob,25\nCy,41\n");
        let bare = file("bare.csv", "3,c\n1,a\n2,b\n1,a\n");
        // (file, what is said of the first line, the header in the recipe, columns, rows)
        let cases = [
            (&named, None, true, ["name", "age"], 3),
            (&named, Some(false), false, ["col1", "col2"], 4),
            (&bare, None, false, ["col1", "col2"], 4),
            (&bare, Some(true), true, ["3", "c"], 3),
        ];
        for (path, said, header, columns, rows) in cases {
            let mut app = loaded(path);
            if let Some(h) = said {
                crate::actions::set_header(&mut app, h);
            }
            let recipe = export_tab(&app, 0, 0, "v").unwrap();
            assert_eq!(recipe["header"], header, "{path} {said:?}");
            let out = replay(&recipe, Some(path));
            assert_eq!(out.error, None);
            assert!(out.source_matches && out.output_matches, "{path} {said:?}");
            assert_eq!((out.columns, out.rows.len()), (columns.map(String::from).to_vec(), rows), "{path} {said:?}");
        }
        // a recipe from before a table could have no header read a header
        let mut app = loaded(&bare);
        crate::actions::set_header(&mut app, true);
        let mut old = export_tab(&app, 0, 0, "v").unwrap();
        old.as_object_mut().unwrap().remove("header");
        let out = replay(&old, Some(&bare));
        assert!(out.output_matches);
        assert_eq!(out.columns, ["3", "c"]);
        // raw lines have none to speak of
        let mut app = loaded(&named);
        crate::actions::do_switch(&mut app, "raw");
        assert_eq!(export_tab(&app, 0, 0, "v").unwrap()["header"], J::Null);
    }

    #[test]
    fn hashes_match_python() {
        // python: hash_lines(["a,b", "1,2\r\n"]), hash_table(["a"], [["é"]])
        let mut s = Sha256::new();
        s.update(b"a,b\n1,2\n");
        assert_eq!(hash_lines(["a,b", "1,2\r\n"]), hex(&s.finalize()));
        let h = hash_table(&["a".into()], &[vec!["é".into()]]);
        let mut s = Sha256::new();
        s.update("[\"a\"]\n[\"é\"]\n".as_bytes());
        assert_eq!(h, hex(&s.finalize()));
    }

    #[test]
    fn export_then_replay_round_trip() {
        let mut app = loaded(PEOPLE);
        let spec = parse_view_spec(&json!({
            "filters": [{"column": "Sex", "pattern": "^female$"}],
            "unique": ["Job Title"],
            "aggregates": ["max(Index)"],
            "sort": "count",
            "sort_desc": true,
        }))
        .unwrap();
        let (ti, warnings) = app.create_view_from_spec((0, 0), 0, &spec, "✦ women by job", true).unwrap();
        assert!(warnings.is_empty(), "{warnings:?}");
        let recipe = export_tab(&app, 0, ti, "✦ women by job").unwrap();
        assert_eq!(recipe["kind"], KIND);
        assert_eq!(recipe["source"]["lines"], 1250);
        assert_eq!(recipe["spec"]["unique"], json!(["Job Title"]));
        assert_eq!(recipe["spec"]["sort"], "count");
        assert_eq!(recipe["accounting"]["reconciles"], true);
        let keys: Vec<&String> = recipe.as_object().unwrap().keys().collect();
        assert_eq!(
            keys,
            ["kind", "format", "nless_version", "exported_at", "view", "source", "delimiter", "header", "spec", "steps", "output", "accounting"]
        );

        let dir = std::env::temp_dir().join(format!("nless-recipe-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("r.recipe.json").to_string_lossy().into_owned();
        save_recipe(&recipe, &path).unwrap();
        let loaded = load_recipe(&path).unwrap();
        let out = replay(&loaded, Some(PEOPLE));
        assert_eq!(out.error, None);
        assert!(out.source_matches);
        assert!(out.output_matches, "{:?}", report(&loaded, &out, PEOPLE));
        assert_eq!(out.code, OK);
        assert_eq!(out.rows.len() as u64, recipe["output"]["rows"].as_u64().unwrap());

        // a different input: the result differs as the input does
        let short = dir.join("short.csv");
        let text = std::fs::read_to_string(PEOPLE).unwrap();
        std::fs::write(&short, text.lines().take(200).collect::<Vec<_>>().join("\n") + "\n").unwrap();
        let out = replay(&loaded, Some(&short.to_string_lossy()));
        assert_eq!(out.error, None);
        assert!(!out.source_matches && !out.output_matches);
        assert_eq!(out.code, OK);
        let r = report(&loaded, &out, "x");
        assert!(r[1].starts_with("⚠ input differs from the recording: 200 lines"), "{r:?}");
        assert!(r[3].starts_with("· result differs from the recording, as the input does"), "{r:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn export_refusals() {
        let mut app = loaded(PEOPLE);
        let spec = parse_view_spec(&json!({"compute": [{"name": "t", "expr": "_arrival"}]})).unwrap();
        let (ti, _) = app.create_view_from_spec((0, 0), 0, &spec, "x", true).unwrap();
        let e = export_tab(&app, 0, ti, "x").unwrap_err();
        assert_eq!(
            e,
            "This view cannot be exported as a recipe:\n• column 't' is worked out from the time each row arrived, which is different on every run"
        );
    }

    #[test]
    fn load_errors() {
        let dir = std::env::temp_dir().join(format!("nless-recipe-load-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("a.json");
        let ps = p.to_string_lossy().into_owned();
        std::fs::write(&p, "{\"kind\": \"nless-recipe\", \"format\": 2}").unwrap();
        assert_eq!(load_recipe(&ps).unwrap_err(), format!("{ps} uses recipe format 2; this nless reads format 1"));
        std::fs::write(&p, "[1]").unwrap();
        assert_eq!(load_recipe(&ps).unwrap_err(), format!("{ps} is not an nless recipe"));
        std::fs::write(&p, "{\"kind\": \"nless-recipe\", \"format\": 1, \"spec\": {}, \"source\": {}, \"output\": {}}").unwrap();
        assert_eq!(load_recipe(&ps).unwrap_err(), format!("{ps} is missing 'delimiter'"));
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(default_recipe_path(Some("/a/people-1000.csv")), "people-1000.recipe.json");
        assert_eq!(default_recipe_path(None), "view.recipe.json");
    }

    #[test]
    fn panel_text() {
        let mut app = loaded(PEOPLE);
        let spec = parse_view_spec(&json!({"unique": ["Sex"], "filters": [{"pattern": "a"}]})).unwrap();
        app.create_view_from_spec((0, 0), 0, &spec, "v", true).unwrap();
        open_panel(&mut app);
        let p = app.recipe_panel.as_ref().unwrap();
        let text = as_text(&p.recipe, p.rows.as_deref());
        assert!(text.starts_with(&format!("How this view was built: v\n\nSource\n  {PEOPLE}, 1,250 lines, comma-separated\n\nSteps\n  1. filter any column ~ /a/\n  2. group by Sex\n  3. sort by count ▼\n")), "{text}");
        assert!(text.ends_with("Export\n  :recipe [path] writes this as a replayable file\n"), "{text}");
    }
}
