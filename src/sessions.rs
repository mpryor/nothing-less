//! Sessions, saved views and recipes (config-cli spec §8–§9).
//!
//! The files are the Python app's (`session.py`): same directories, same
//! keys in the same order, `json.dump(indent=2)` text, so either app reads
//! what the other wrote.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use fancy_regex::Regex as FRegex;
use serde_json::{Map, Value, json};

use crate::app::{App, Search, Severity, Tab, basename};
use crate::buffer::{self, Data, Derive, Filter, Src, Window};
use crate::delimiter::{Delimiter, py_regex};
use crate::ingest::{self, Notes};
use crate::input::Source;
use crate::types::{ColumnType, DateHint};

/// `re.IGNORECASE | re.UNICODE`, as Python stores a case-blind pattern.
const FLAGS_ICASE: i64 = 34;
/// `re.UNICODE`: a plain `str` pattern.
const FLAGS_PLAIN: i64 = 32;

// ------------------------------------------------------------ data model

#[derive(Clone, Debug, PartialEq)]
pub struct SessionFilter {
    pub column: Option<String>,
    pub pattern: String,
    pub exclude: bool,
    pub flags: i64,
    pub expr: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct SessionColumn {
    pub name: String,
    pub render_position: i64,
    pub hidden: bool,
    pub pinned: bool,
    pub substitution_pattern: Option<String>,
    pub substitution_replacement: Option<String>,
    pub type_override: Option<String>,
    pub datetime_fmt_hint: Option<String>,
    pub datetime_display_fmt: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct SessionComputedColumn {
    pub name: String,
    pub col_ref: String,
    pub col_ref_index: i64,
    pub json_ref: String,
    pub delimiter: Option<String>,
    pub delimiter_regex: Option<String>,
    pub delimiter_regex_flags: i64,
    pub kv_key: String,
    pub kv_separator: String,
    pub expr: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SessionHighlight {
    pub pattern: String,
    pub color: String,
    pub flags: i64,
    pub column: Option<String>,
    pub whole_row: bool,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct BufferState {
    pub delimiter: Option<String>,
    pub delimiter_regex: Option<String>,
    pub delimiter_name: Option<String>,
    /// The first line is a row, not the header (found so, or said so).
    pub no_header: bool,
    pub raw_mode: bool,
    pub sort_column: Option<String>,
    pub sort_reverse: bool,
    pub filters: Vec<SessionFilter>,
    pub columns: Vec<SessionColumn>,
    pub unique_column_names: Vec<String>,
    pub highlights: Vec<SessionHighlight>,
    pub time_window: Option<f64>,
    pub rolling_time_window: bool,
    pub is_tailing: bool,
    pub computed_columns: Vec<SessionComputedColumn>,
    pub tab_name: String,
    pub search_term: Option<String>,
    pub cursor_row: i64,
    pub cursor_column: i64,
    pub source_labels: Vec<String>,
    pub marks: Vec<(String, i64)>,
    pub aggregates: Vec<String>,
    /// For a view in the group of an agent: the saved group whose input it
    /// is of.
    pub source_group: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SessionGroup {
    pub name: String,
    pub data_source: Option<String>,
    pub buffers: Vec<BufferState>,
    pub active_buffer_idx: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Session {
    pub name: String,
    pub groups: Vec<SessionGroup>,
    pub active_group_idx: i64,
    pub created_at: String,
    pub updated_at: String,
}

impl Session {
    pub fn new(name: String, groups: Vec<SessionGroup>, active_group_idx: i64) -> Session {
        let now = now_iso();
        Session { name, groups, active_group_idx, created_at: now.clone(), updated_at: now }
    }

    /// Non-empty data sources across the groups.
    pub fn data_sources(&self) -> Vec<String> {
        let mut all: Vec<String> = vec![];
        for s in self.groups.iter().filter_map(|g| g.data_source.as_ref()) {
            if !s.is_empty() && !all.contains(s) {
                all.push(s.clone());
            }
        }
        all
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct View {
    pub name: String,
    pub state: BufferState,
    pub created_at: String,
    pub updated_at: String,
}

impl View {
    pub fn new(name: String, state: BufferState) -> View {
        let now = now_iso();
        View { name, state, created_at: now.clone(), updated_at: now }
    }
}

/// `datetime.now(timezone.utc).isoformat()`
fn now_iso() -> String {
    let now = chrono::Utc::now();
    let us = now.timestamp_subsec_micros();
    let mut s = now.format("%Y-%m-%dT%H:%M:%S").to_string();
    if us != 0 {
        s.push_str(&format!(".{us:06}"));
    }
    s.push_str("+00:00");
    s
}

// --------------------------------------------------------- serialisation

fn opt(s: &Option<String>) -> Value {
    s.as_ref().map_or(Value::Null, |s| Value::String(s.clone()))
}

pub(crate) fn state_to_value(s: &BufferState) -> Value {
    let filters: Vec<Value> = s
        .filters
        .iter()
        .map(|f| {
            json!({
                "column": opt(&f.column),
                "pattern": f.pattern,
                "exclude": f.exclude,
                "flags": f.flags,
                "expr": opt(&f.expr),
            })
        })
        .collect();
    let columns: Vec<Value> = s
        .columns
        .iter()
        .map(|c| {
            json!({
                "name": c.name,
                "render_position": c.render_position,
                "hidden": c.hidden,
                "pinned": c.pinned,
                "substitution_pattern": opt(&c.substitution_pattern),
                "substitution_replacement": opt(&c.substitution_replacement),
                "type_override": opt(&c.type_override),
                "datetime_fmt_hint": opt(&c.datetime_fmt_hint),
                "datetime_display_fmt": opt(&c.datetime_display_fmt),
            })
        })
        .collect();
    let highlights: Vec<Value> = s
        .highlights
        .iter()
        .map(|h| {
            json!({
                "pattern": h.pattern,
                "color": h.color,
                "flags": h.flags,
                "column": opt(&h.column),
                "whole_row": h.whole_row,
            })
        })
        .collect();
    let computed: Vec<Value> = s
        .computed_columns
        .iter()
        .map(|c| {
            json!({
                "name": c.name,
                "col_ref": c.col_ref,
                "col_ref_index": c.col_ref_index,
                "json_ref": c.json_ref,
                "delimiter": opt(&c.delimiter),
                "delimiter_regex": opt(&c.delimiter_regex),
                "delimiter_regex_flags": c.delimiter_regex_flags,
                "kv_key": c.kv_key,
                "kv_separator": c.kv_separator,
                "expr": opt(&c.expr),
            })
        })
        .collect();
    let mut marks = Map::new();
    for (k, v) in &s.marks {
        marks.insert(k.clone(), Value::from(*v));
    }
    let mut v = json!({
        "delimiter": opt(&s.delimiter),
        "delimiter_regex": opt(&s.delimiter_regex),
        "delimiter_name": opt(&s.delimiter_name),
        "raw_mode": s.raw_mode,
        "sort_column": opt(&s.sort_column),
        "sort_reverse": s.sort_reverse,
        "filters": filters,
        "columns": columns,
        "unique_column_names": s.unique_column_names,
        "highlights": highlights,
        "time_window": s.time_window.map_or(Value::Null, Value::from),
        "rolling_time_window": s.rolling_time_window,
        "is_tailing": s.is_tailing,
        "computed_columns": computed,
        "tab_name": s.tab_name,
        "search_term": opt(&s.search_term),
        "cursor_row": s.cursor_row,
        "cursor_column": s.cursor_column,
        "source_labels": s.source_labels,
        "marks": Value::Object(marks),
        "aggregates": s.aggregates,
    });
    // written only when so: a table with a header is saved as Python saves it
    if s.no_header {
        v["no_header"] = Value::Bool(true);
    }
    if let Some(g) = s.source_group {
        v["source_group"] = Value::from(g);
    }
    v
}

pub fn session_to_value(s: &Session) -> Value {
    let groups: Vec<Value> = s
        .groups
        .iter()
        .map(|g| {
            json!({
                "name": g.name,
                "data_source": opt(&g.data_source),
                "buffers": g.buffers.iter().map(state_to_value).collect::<Vec<_>>(),
                "active_buffer_idx": g.active_buffer_idx,
            })
        })
        .collect();
    json!({
        "name": s.name,
        "groups": groups,
        "active_group_idx": s.active_group_idx,
        "created_at": s.created_at,
        "updated_at": s.updated_at,
    })
}

pub fn view_to_value(v: &View) -> Value {
    json!({
        "name": v.name,
        "state": state_to_value(&v.state),
        "created_at": v.created_at,
        "updated_at": v.updated_at,
    })
}

// ------------------------------------------------------- deserialisation

type Obj = Map<String, Value>;

fn as_obj(v: &Value) -> Result<&Obj, String> {
    v.as_object().ok_or_else(|| "not an object".to_string())
}

fn as_list(m: &Obj, k: &str) -> Result<Vec<Value>, String> {
    match m.get(k) {
        None | Some(Value::Null) => Ok(vec![]),
        Some(Value::Array(a)) => Ok(a.clone()),
        Some(_) => Err(format!("{k}: not a list")),
    }
}

/// A required key (`d["k"]`: KeyError skips the file).
fn req<'a>(m: &'a Obj, k: &str) -> Result<&'a Value, String> {
    m.get(k).ok_or_else(|| format!("missing {k}"))
}

fn req_str(m: &Obj, k: &str) -> Result<String, String> {
    req(m, k)?.as_str().map(str::to_string).ok_or_else(|| format!("{k}: not a string"))
}

fn get_str(m: &Obj, k: &str) -> Option<String> {
    m.get(k).and_then(Value::as_str).map(str::to_string)
}

fn get_str_or(m: &Obj, k: &str, d: &str) -> String {
    match m.get(k) {
        None => d.to_string(),
        Some(v) => v.as_str().unwrap_or("").to_string(),
    }
}

/// Python truthiness of `d.get(k, default)`.
fn truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|f| f != 0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(o) => !o.is_empty(),
    }
}

fn get_bool(m: &Obj, k: &str, d: bool) -> bool {
    m.get(k).map_or(d, truthy)
}

fn num(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| v.as_f64().map(|f| f as i64)).or_else(|| v.as_bool().map(i64::from))
}

fn get_int(m: &Obj, k: &str, d: i64) -> i64 {
    m.get(k).and_then(num).unwrap_or(d)
}

fn strings(m: &Obj, k: &str) -> Result<Vec<String>, String> {
    Ok(as_list(m, k)?.iter().map(|v| v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string())).collect())
}

fn computed_from_value(v: &Value) -> Result<SessionComputedColumn, String> {
    // `SessionComputedColumn(**cc)`: unknown keys and missing required
    // ones are a TypeError, and the file is skipped.
    let m = as_obj(v)?;
    const KEYS: [&str; 10] = [
        "name",
        "col_ref",
        "col_ref_index",
        "json_ref",
        "delimiter",
        "delimiter_regex",
        "delimiter_regex_flags",
        "kv_key",
        "kv_separator",
        "expr",
    ];
    if let Some(k) = m.keys().find(|k| !KEYS.contains(&k.as_str())) {
        return Err(format!("unexpected key {k}"));
    }
    Ok(SessionComputedColumn {
        name: req_str(m, "name")?,
        col_ref: req(m, "col_ref")?.as_str().unwrap_or("").to_string(),
        col_ref_index: num(req(m, "col_ref_index")?).unwrap_or(-1),
        json_ref: req(m, "json_ref")?.as_str().unwrap_or("").to_string(),
        delimiter: get_str(m, "delimiter"),
        delimiter_regex: get_str(m, "delimiter_regex"),
        delimiter_regex_flags: get_int(m, "delimiter_regex_flags", 0),
        kv_key: get_str_or(m, "kv_key", ""),
        kv_separator: get_str_or(m, "kv_separator", ""),
        expr: get_str(m, "expr"),
    })
}

pub fn state_from_value(v: &Value) -> Result<BufferState, String> {
    let b = as_obj(v)?;
    let mut filters = vec![];
    for f in as_list(b, "filters")? {
        let f = as_obj(&f)?;
        filters.push(SessionFilter {
            column: get_str(f, "column"),
            pattern: req_str(f, "pattern")?,
            exclude: get_bool(f, "exclude", false),
            flags: get_int(f, "flags", 0),
            expr: get_str(f, "expr"),
        });
    }
    let mut columns = vec![];
    for c in as_list(b, "columns")? {
        let c = as_obj(&c)?;
        columns.push(SessionColumn {
            name: req_str(c, "name")?,
            render_position: num(req(c, "render_position")?).ok_or("render_position: not a number")?,
            hidden: truthy(req(c, "hidden")?),
            pinned: get_bool(c, "pinned", false),
            substitution_pattern: get_str(c, "substitution_pattern"),
            substitution_replacement: get_str(c, "substitution_replacement"),
            type_override: get_str(c, "type_override"),
            datetime_fmt_hint: get_str(c, "datetime_fmt_hint"),
            datetime_display_fmt: get_str(c, "datetime_display_fmt"),
        });
    }
    let mut computed = vec![];
    for c in as_list(b, "computed_columns")? {
        computed.push(computed_from_value(&c)?);
    }
    let mut highlights = vec![];
    for h in as_list(b, "highlights")? {
        let h = as_obj(&h)?;
        highlights.push(SessionHighlight {
            pattern: req_str(h, "pattern")?,
            color: req_str(h, "color")?,
            flags: get_int(h, "flags", 2),
            column: get_str(h, "column"),
            whole_row: get_bool(h, "whole_row", false),
        });
    }
    let marks = match b.get("marks") {
        Some(Value::Object(o)) => o.iter().filter_map(|(k, v)| num(v).map(|n| (k.clone(), n))).collect(),
        _ => vec![],
    };
    Ok(BufferState {
        delimiter: get_str(b, "delimiter"),
        delimiter_regex: get_str(b, "delimiter_regex"),
        delimiter_name: get_str(b, "delimiter_name"),
        no_header: get_bool(b, "no_header", false),
        raw_mode: get_bool(b, "raw_mode", false),
        sort_column: get_str(b, "sort_column"),
        sort_reverse: get_bool(b, "sort_reverse", false),
        filters,
        columns,
        unique_column_names: strings(b, "unique_column_names")?,
        highlights,
        time_window: b.get("time_window").and_then(Value::as_f64),
        rolling_time_window: get_bool(b, "rolling_time_window", false),
        is_tailing: get_bool(b, "is_tailing", false),
        computed_columns: computed,
        tab_name: get_str_or(b, "tab_name", ""),
        search_term: get_str(b, "search_term"),
        cursor_row: get_int(b, "cursor_row", 0),
        cursor_column: get_int(b, "cursor_column", 0),
        source_labels: strings(b, "source_labels")?,
        marks,
        aggregates: strings(b, "aggregates")?,
        source_group: b.get("source_group").and_then(Value::as_i64),
    })
}

/// `created_at`, and `updated_at` falling back to it.
fn stamps(m: &Obj) -> (String, String) {
    let created = get_str_or(m, "created_at", "");
    let updated = match m.get("updated_at") {
        Some(v) => v.as_str().unwrap_or("").to_string(),
        None => created.clone(),
    };
    // `__post_init__` fills empty stamps with now
    if created.is_empty() {
        let now = now_iso();
        let updated = if updated.is_empty() { now.clone() } else { updated };
        return (now, updated);
    }
    let updated = if updated.is_empty() { created.clone() } else { updated };
    (created, updated)
}

pub fn session_from_value(v: &Value) -> Result<Session, String> {
    let m = as_obj(v)?;
    let mut groups = vec![];
    for g in as_list(m, "groups")? {
        let g = as_obj(&g)?;
        let mut buffers = vec![];
        for b in as_list(g, "buffers")? {
            buffers.push(state_from_value(&b)?);
        }
        groups.push(SessionGroup {
            name: req_str(g, "name")?,
            data_source: get_str(g, "data_source"),
            buffers,
            active_buffer_idx: get_int(g, "active_buffer_idx", 0),
        });
    }
    let name = req_str(m, "name")?;
    let (created_at, updated_at) = stamps(m);
    Ok(Session { name, groups, active_group_idx: get_int(m, "active_group_idx", 0), created_at, updated_at })
}

pub fn view_from_value(v: &Value) -> Result<View, String> {
    let m = as_obj(v)?;
    let name = req_str(m, "name")?;
    let state = state_from_value(req(m, "state")?)?;
    let (created_at, updated_at) = stamps(m);
    Ok(View { name, state, created_at, updated_at })
}

// ------------------------------------------------------------------ store

trait Item: Sized {
    fn name(&self) -> &str;
    fn set_name(&mut self, n: String);
    fn updated_at(&self) -> &str;
    fn touch(&mut self);
    fn to_value(&self) -> Value;
    fn from_value(v: &Value) -> Result<Self, String>;
}

impl Item for Session {
    fn name(&self) -> &str {
        &self.name
    }
    fn set_name(&mut self, n: String) {
        self.name = n;
    }
    fn updated_at(&self) -> &str {
        &self.updated_at
    }
    fn touch(&mut self) {
        self.updated_at = now_iso();
    }
    fn to_value(&self) -> Value {
        session_to_value(self)
    }
    fn from_value(v: &Value) -> Result<Self, String> {
        session_from_value(v)
    }
}

impl Item for View {
    fn name(&self) -> &str {
        &self.name
    }
    fn set_name(&mut self, n: String) {
        self.name = n;
    }
    fn updated_at(&self) -> &str {
        &self.updated_at
    }
    fn touch(&mut self) {
        self.updated_at = now_iso();
    }
    fn to_value(&self) -> Value {
        view_to_value(self)
    }
    fn from_value(v: &Value) -> Result<Self, String> {
        view_from_value(v)
    }
}

/// `JsonStore`: one file per item in a directory.
struct Store {
    dir: PathBuf,
}

fn sanitize_filename(name: &str) -> String {
    name.replace(['/', '\\', '\0'], "_")
}

impl Store {
    fn sessions() -> Store {
        Store { dir: crate::config::config_dir().join("sessions") }
    }

    fn views() -> Store {
        Store { dir: crate::config::config_dir().join("views") }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(format!("{}.json", sanitize_filename(name)))
    }

    /// Every readable item, newest `updated_at` first.
    fn load_all<T: Item>(&self) -> Vec<T> {
        let Ok(rd) = std::fs::read_dir(&self.dir) else { return vec![] };
        let mut paths: Vec<PathBuf> = rd
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| {
                p.extension().is_some_and(|x| x == "json")
                    && p.file_name().is_some_and(|n| !n.to_string_lossy().starts_with('.'))
            })
            .collect();
        paths.sort();
        let mut items: Vec<T> = paths
            .iter()
            .filter_map(|p| {
                let text = std::fs::read_to_string(p).ok()?;
                let v: Value = serde_json::from_str(&text).ok()?;
                T::from_value(&v).ok()
            })
            .collect();
        // stable, as Python's sort is
        items.sort_by(|a, b| b.updated_at().cmp(a.updated_at()));
        items
    }

    fn save<T: Item>(&self, item: &mut T) -> std::io::Result<()> {
        item.touch();
        let text = crate::config::py_json_indent(&item.to_value(), 2);
        crate::config::write_atomic(&self.path(item.name()), &text)
    }

    fn delete(&self, name: &str) {
        let p = self.path(name);
        if p.exists() {
            let _ = std::fs::remove_file(p);
        }
    }

    fn rename<T: Item>(&self, old: &str, new: &str) -> std::io::Result<()> {
        if let Some(mut item) = self.load_all::<T>().into_iter().find(|i| i.name() == old) {
            self.delete(old);
            item.set_name(new.to_string());
            self.save(&mut item)?;
        }
        Ok(())
    }

    fn load_by_name<T: Item>(&self, name: &str) -> Option<T> {
        self.load_all::<T>().into_iter().find(|i| i.name() == name)
    }
}

fn sources_match(saved: &str, current: &str) -> bool {
    saved == current || basename(saved) == basename(current)
}

/// `find_session_for_source`
fn find_session_for_source(store: &Store, source: &str) -> Option<Session> {
    store.load_all::<Session>().into_iter().find(|s| {
        s.groups.iter().any(|g| g.data_source.as_deref().is_some_and(|d| !d.is_empty() && sources_match(d, source)))
    })
}

// ---------------------------------------------------------------- capture

/// A compiled pattern back in Python spelling: `\k<n>` → `(?P=n)`.
fn unpy_regex(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find("\\k<") {
        out.push_str(&rest[..i]);
        let after = &rest[i + 3..];
        match after.find('>') {
            Some(j) => {
                out.push_str(&format!("(?P={})", &after[..j]));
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

/// A filter or search pattern as Python stores it, with its flags.
fn py_pattern(re: &FRegex) -> (String, i64) {
    let s = re.as_str();
    match s.strip_prefix("(?i)") {
        Some(rest) => (unpy_regex(rest), FLAGS_ICASE),
        None => (unpy_regex(s), FLAGS_PLAIN),
    }
}

/// The inline flags for a Python `re` flags value.
fn inline_flags(flags: i64) -> String {
    let mut f = String::new();
    if flags & 2 != 0 {
        f.push('i');
    }
    if flags & 8 != 0 {
        f.push('m');
    }
    if flags & 16 != 0 {
        f.push('s');
    }
    if flags & 64 != 0 {
        f.push('x');
    }
    if f.is_empty() { f } else { format!("(?{f})") }
}

/// `delim.value` as Python holds a string delimiter.
fn delim_value(d: &Delimiter) -> Option<String> {
    match d {
        Delimiter::Str(s) => Some(s.clone()),
        Delimiter::Space => Some(" ".into()),
        Delimiter::DoubleSpace => Some("  ".into()),
        Delimiter::Raw => Some("raw".into()),
        Delimiter::Json => Some("json".into()),
        Delimiter::Kv => Some("kv".into()),
        Delimiter::Regex { .. } => None,
    }
}

/// `capture_buffer_state` for one tab.
pub fn capture_tab(t: &Tab, d: &Data, merged: bool) -> BufferState {
    let mut s = BufferState {
        tab_name: t.name.clone(),
        is_tailing: t.tailing,
        cursor_row: t.row as i64,
        cursor_column: t.col as i64,
        delimiter_name: t.parse.name.clone(),
        no_header: t.parse.splitter.as_ref().is_some_and(|sp| sp.headless),
        raw_mode: t.parse.raw_mode(),
        ..Default::default()
    };
    match t.parse.delimiter() {
        Some(Delimiter::Regex { pattern, .. }) => s.delimiter_regex = Some(pattern.clone()),
        Some(dl) => s.delimiter = delim_value(dl),
        None => {}
    }
    s.highlights = t
        .highlights
        .iter()
        .map(|h| SessionHighlight {
            pattern: h.pattern.clone(),
            color: h.color.clone(),
            flags: FLAGS_ICASE,
            column: h.column.clone(),
            whole_row: h.whole_row,
        })
        .collect();
    s.search_term = t.search.as_ref().map(|x| x.pattern.clone());
    let mut marks: Vec<(String, i64)> = t.marks.iter().map(|(k, v)| (k.to_string(), *v as i64)).collect();
    marks.sort();
    s.marks = marks;
    if merged {
        s.source_labels = d.lines.sources.clone();
    }
    let Some(b) = t.buf.as_ref() else { return s };
    if let Some((c, r)) = &b.sort {
        s.sort_column = Some(c.clone());
        s.sort_reverse = *r;
    }
    for f in &b.filters {
        if let Some(e) = &f.expr {
            s.filters.push(SessionFilter {
                column: None,
                pattern: String::new(),
                exclude: false,
                flags: 0,
                expr: Some(e.source.clone()),
            });
            continue;
        }
        let (pattern, flags) = f.pattern.as_ref().map(|p| py_pattern(p)).unwrap_or((String::new(), FLAGS_PLAIN));
        s.filters.push(SessionFilter { column: f.column.clone(), pattern, exclude: f.exclude, flags, expr: None });
    }
    for c in &b.columns {
        s.columns.push(SessionColumn {
            name: c.name.clone(),
            render_position: c.render as i64,
            hidden: c.hidden,
            pinned: c.pinned,
            substitution_pattern: c.substitution.as_ref().map(|(r, _)| unpy_regex(r.as_str())),
            substitution_replacement: c.substitution.as_ref().map(|(_, r)| r.clone()),
            type_override: c.type_override.map(|t| t.name().to_string()),
            datetime_fmt_hint: c.hint.as_ref().map(|h| h.as_str().to_string()),
            datetime_display_fmt: c.display_fmt.clone(),
        });
        let Src::Derived(der) = &c.src else {
            if let Src::Aggregate(a) = &c.src {
                s.aggregates.push(a.name());
            }
            continue;
        };
        let mut cc = SessionComputedColumn {
            name: c.name.clone(),
            col_ref: String::new(),
            col_ref_index: -1,
            json_ref: String::new(),
            delimiter: None,
            delimiter_regex: None,
            delimiter_regex_flags: 0,
            kv_key: String::new(),
            kv_separator: String::new(),
            expr: None,
        };
        match der {
            Derive::Expr(e) => cc.expr = Some(e.source.clone()),
            Derive::Json { column, path } => {
                cc.json_ref = format!("{column}.{}", path.join("."));
                cc.delimiter = Some("json".into());
            }
            Derive::Kv { column, key } => {
                cc.col_ref = column.clone();
                cc.kv_key = key.clone();
                cc.kv_separator = " ".into();
                cc.delimiter = Some("kv".into());
            }
            Derive::Regex { column, group, pattern, re } => {
                cc.col_ref = column.clone();
                cc.col_ref_index = *group as i64 - 1;
                cc.delimiter_regex = Some(pattern.clone());
                cc.delimiter_regex_flags = py_pattern(re).1;
            }
            Derive::Split { column, splitter, index } => {
                cc.col_ref = column.clone();
                cc.col_ref_index = *index as i64;
                cc.delimiter = delim_value(&splitter.delim);
            }
        }
        s.computed_columns.push(cc);
    }
    let mut u = b.unique.clone();
    u.sort();
    s.unique_column_names = u;
    if let Some(w) = &b.window {
        s.time_window = Some(w.seconds);
        s.rolling_time_window = w.rolling;
    }
    s
}

/// `_capture_session`'s data source for group `gi`.
fn data_source(app: &App, gi: usize) -> Option<String> {
    let g = &app.groups[gi];
    let merged = app.streams[g.stream].merged;
    if !merged {
        if let Some(p) = app.stream_path(g.stream) {
            return Some(abspath(&p));
        }
        if g.name.starts_with("⏵ ") {
            return Some(g.name.clone());
        }
    }
    for p in ["📄 ", "⏵ ", "✓ "] {
        if let Some(rest) = g.name.strip_prefix(p) {
            return Some(rest.to_string());
        }
    }
    None
}

fn abspath(p: &str) -> String {
    std::path::absolute(p).map(|a| a.to_string_lossy().into_owned()).unwrap_or_else(|_| p.to_string())
}

pub fn capture_session(app: &App, name: &str) -> Session {
    // (nless's own feed, `:prof`, is of this run: it is not saved)
    let inputs: Vec<usize> = (0..app.groups.len()).filter(|&gi| !app.streams[app.groups[gi].stream].own).collect();
    // the tabs of the tables under the first are not saved, nor
    // those made from them: a tab is made again as a view of the
    // first table.  They open by themselves when the input is read
    let kept = |gi: usize, t: &Tab| app.groups[gi].tabs.first().is_some_and(|first| first.parse.start == t.parse.start);
    let capture = |t: &Tab| {
        let st = &app.streams[t.stream];
        capture_tab(t, &st.data, st.merged)
    };
    let mut current = inputs.iter().position(|&gi| gi == app.cur_group).unwrap_or(0);
    let mut groups: Vec<SessionGroup> = inputs
        .iter()
        .map(|&gi| {
            let g = &app.groups[gi];
            let cur = g.tabs.get(g.cur).filter(|t| kept(gi, t)).map_or(0, |_| g.tabs[..g.cur].iter().filter(|t| kept(gi, t)).count());
            SessionGroup {
                name: g.name.clone(),
                data_source: data_source(app, gi),
                buffers: g.tabs.iter().filter(|t| kept(gi, t)).map(capture).collect(),
                active_buffer_idx: cur as i64,
            }
        })
        .collect();
    // the group of an agent: its views, each with the group of its input,
    // and not its log, which is of this run
    for (gi, g) in app.groups.iter().enumerate() {
        if !app.agents.iter().any(|a| a.stream == g.stream) {
            continue;
        }
        let (mut buffers, mut cur) = (vec![], 0);
        for (ti, t) in g.tabs.iter().enumerate() {
            let input = app.input_stream(t.stream);
            let Some(of) = inputs.iter().position(|&i| app.groups[i].stream == input && kept(i, t)) else { continue };
            if ti == g.cur {
                cur = buffers.len();
            }
            buffers.push(BufferState { source_group: Some(of as i64), ..capture(t) });
        }
        let Some(of) = buffers.first().and_then(|b| b.source_group) else { continue };
        if gi == app.cur_group {
            current = groups.len();
        }
        let data_source = groups[of as usize].data_source.clone();
        groups.push(SessionGroup { name: g.name.clone(), data_source, buffers, active_buffer_idx: cur as i64 });
    }
    Session::new(name.to_string(), groups, current as i64)
}

/// `capture_view_state`: no cursor, no tab name.
fn capture_view(app: &App) -> Option<BufferState> {
    let g = app.group();
    let t = &g.tabs[g.cur];
    let st = &app.streams[t.stream];
    let mut s = capture_tab(t, &st.data, st.merged);
    s.cursor_row = 0;
    s.cursor_column = 0;
    s.tab_name = String::new();
    Some(s)
}

// ------------------------------------------------------------------ apply

/// `_delimiters_match`
fn delimiters_match(t: &Tab, s: &BufferState) -> bool {
    let cur = t.parse.delimiter();
    if s.raw_mode && t.parse.raw_mode() {
        return true;
    }
    if let Some(r) = s.delimiter_regex.as_deref().filter(|r| !r.is_empty()) {
        return matches!(cur, Some(Delimiter::Regex { pattern, .. }) if pattern == r);
    }
    if let Some(d) = s.delimiter.as_deref().filter(|d| !d.is_empty()) {
        return cur.and_then(delim_value).as_deref() == Some(d);
    }
    cur.is_none()
}

/// The source column of a JSON reference `col.key.sub`: the longest
/// column name it starts with, else its first part.
fn split_json_ref(json_ref: &str, names: &HashSet<String>) -> (String, Vec<String>) {
    let mut best: Option<&String> = None;
    for n in names {
        if json_ref.len() > n.len() + 1
            && json_ref.starts_with(n.as_str())
            && json_ref.as_bytes()[n.len()] == b'.'
            && best.is_none_or(|b| n.len() > b.len())
        {
            best = Some(n);
        }
    }
    let (col, rest) = match best {
        Some(n) => (n.clone(), &json_ref[n.len() + 1..]),
        None => match json_ref.split_once('.') {
            Some((c, r)) => (c.to_string(), r),
            None => (json_ref.to_string(), ""),
        },
    };
    let path = if rest.is_empty() { vec![] } else { rest.split('.').map(str::to_string).collect() };
    (col, path)
}

fn exact_resolver(names: &HashSet<String>) -> impl Fn(&str) -> Option<String> + '_ {
    move |n: &str| names.contains(n).then(|| n.to_string())
}

/// `apply_buffer_state`: returns what was skipped.  The tab must be set up.
pub fn apply_state(t: &mut Tab, d: &mut Data, s: &BufferState, notes: &mut Notes) -> Vec<String> {
    let mut skipped = vec![];

    // 1. delimiter, and the first line as it was read: a session from
    // before a table could be found to have no header had one
    let header_line = s.delimiter.as_deref().is_some_and(|d| !matches!(d, "" | "raw" | "json"))
        && s.delimiter_regex.as_deref().is_none_or(str::is_empty)
        && !s.raw_mode;
    let header_differs = header_line && t.parse.splitter.as_ref().is_some_and(|sp| sp.headless != s.no_header);
    if !delimiters_match(t, s) || header_differs {
        if header_line {
            t.parse.header_given = Some(!s.no_header);
        }
        let input = s
            .delimiter_regex
            .clone()
            .filter(|x| !x.is_empty())
            .or_else(|| s.delimiter.clone().filter(|x| !x.is_empty()))
            .or_else(|| s.raw_mode.then(|| "raw".to_string()));
        if let (Some(input), Some(b)) = (input, t.buf.as_ref()) {
            if let Some(mut nb) = ingest::switch_delimiter(d, &mut t.parse, b, &input, notes) {
                d.catch_up();
                nb.rebuild(d);
                t.buf = Some(nb);
                t.search = None;
            }
        }
        if let Some(n) = s.delimiter_name.as_ref().filter(|n| !n.is_empty()) {
            t.parse.name = Some(n.clone());
        }
    }
    let Some(b) = t.buf.as_mut() else { return skipped };

    // 2. computed columns
    let mut names: HashSet<String> = b.columns.iter().map(|c| c.name.clone()).collect();
    for sc in &s.computed_columns {
        if names.contains(&sc.name) {
            continue;
        }
        let der = if let Some(src) = &sc.expr {
            let r = exact_resolver(&names);
            match crate::expr::compile_expr(src, Some(&r)) {
                Ok(e) => Derive::Expr(Arc::new(e)),
                Err(e) => {
                    skipped.push(format!("computed column '{}' ({e})", sc.name));
                    continue;
                }
            }
        } else {
            if !sc.col_ref.is_empty() && !names.contains(&sc.col_ref) {
                skipped.push(format!("computed column '{}' (source '{}' not found)", sc.name, sc.col_ref));
                continue;
            }
            if let Some(p) = sc.delimiter_regex.as_deref().filter(|p| !p.is_empty()) {
                let pat = format!("{}{}", inline_flags(sc.delimiter_regex_flags), crate::delimiter::to_rust_regex(p));
                match FRegex::new(&pat) {
                    Ok(re) => Derive::Regex {
                        column: sc.col_ref.clone(),
                        re: Arc::new(re),
                        group: (sc.col_ref_index.max(0) + 1) as usize,
                        pattern: p.to_string(),
                    },
                    Err(e) => {
                        skipped.push(format!("computed column '{}' ({e})", sc.name));
                        continue;
                    }
                }
            } else if sc.delimiter.as_deref() == Some("kv") {
                Derive::Kv { column: sc.col_ref.clone(), key: sc.kv_key.clone() }
            } else if !sc.json_ref.is_empty() {
                let (column, path) = split_json_ref(&sc.json_ref, &names);
                if !names.contains(&column) {
                    skipped.push(format!("computed column '{}' (source '{column}' not found)", sc.name));
                    continue;
                }
                Derive::Json { column, path }
            } else if let Some(dl) = sc.delimiter.as_deref().filter(|x| !x.is_empty()) {
                match ingest::parse_delimiter_input(dl) {
                    Ok(dm) => Derive::Split {
                        column: sc.col_ref.clone(),
                        splitter: Arc::new(crate::delimiter::Splitter::new(dm)),
                        index: sc.col_ref_index.max(0) as usize,
                    },
                    Err(e) => {
                        skipped.push(format!("computed column '{}' ({e})", sc.name));
                        continue;
                    }
                }
            } else {
                continue;
            }
        };
        if b.add_derived(&sc.name, der, buffer::FAR_RIGHT).is_ok() {
            names.insert(sc.name.clone());
        }
    }

    // 3. filters
    let mut filters = vec![];
    for f in &s.filters {
        if let Some(src) = &f.expr {
            let r = exact_resolver(&names);
            match crate::expr::compile_condition(src, Some(&r)) {
                Ok(e) => filters.push(Filter::expr(e)),
                Err(e) => skipped.push(format!("filter where {src} ({e})")),
            }
            continue;
        }
        if let Some(c) = &f.column {
            if !names.contains(c) {
                skipped.push(format!("filter on '{c}'"));
            }
        }
        match FRegex::new(&format!("{}{}", inline_flags(f.flags), py_regex(&f.pattern))) {
            Ok(re) => filters.push(Filter {
                column: f.column.clone(),
                pattern: Some(Arc::new(re)),
                exclude: f.exclude,
                expr: None,
                text: f.pattern.clone(),
            }),
            Err(e) => skipped.push(format!("filter {} ({e})", f.pattern)),
        }
    }
    b.filters = filters;

    // 4. unique keys
    for n in &s.unique_column_names {
        if !names.contains(n) {
            skipped.push(format!("unique on '{n}'"));
        }
    }
    for u in b.unique.clone() {
        if !s.unique_column_names.contains(&u) {
            b.toggle_unique(&u);
        }
    }
    for u in &s.unique_column_names {
        if !b.unique.contains(u) {
            b.toggle_unique(u);
        }
    }

    // 5. aggregates
    for text in &s.aggregates {
        let r = crate::aggregate::parse_aggregate(text).and_then(|a| b.add_aggregate(a));
        if let Err(e) = r {
            skipped.push(format!("aggregate {text} ({e})"));
        }
    }

    // 6. sort
    match &s.sort_column {
        Some(c) if !c.is_empty() => {
            if b.col_index(c).is_some() {
                crate::actions::set_sort(b, Some((c.clone(), s.sort_reverse)));
            } else {
                skipped.push(format!("sort (column '{c}' not found)"));
            }
        }
        _ => crate::actions::set_sort(b, None),
    }

    // 7. column settings, by name
    let mut settings: indexmap::IndexMap<&str, &crate::sessions::SessionColumn> = indexmap::IndexMap::new();
    for c in &s.columns {
        settings.insert(c.name.as_str(), c);
    }
    let current: HashSet<&str> = b.columns.iter().map(|c| c.name.as_str()).collect();
    let unmatched = settings.keys().filter(|n| !current.contains(*n)).count();
    if unmatched > 0 {
        skipped.push(format!("{unmatched} column setting(s)"));
    }
    for col in b.columns.iter_mut() {
        let Some(saved) = settings.get(col.name.as_str()) else { continue };
        col.hidden = saved.hidden;
        col.pinned = saved.pinned;
        col.render = saved.render_position.max(0) as usize;
        if let Some(p) = &saved.substitution_pattern {
            if let Ok(re) = FRegex::new(&py_regex(p)) {
                col.substitution = Some((Arc::new(re), saved.substitution_replacement.clone().unwrap_or_default()));
            }
        }
        if let Some(to) = &saved.type_override {
            match to.as_str() {
                "string" => col.type_override = Some(ColumnType::String),
                "numeric" => col.type_override = Some(ColumnType::Numeric),
                "datetime" => col.type_override = Some(ColumnType::Datetime),
                "auto" => col.type_override = None,
                _ => {}
            }
        }
        if let Some(h) = saved.datetime_fmt_hint.as_deref().and_then(DateHint::parse) {
            col.hint = Some(h);
        }
        if let Some(f) = &saved.datetime_display_fmt {
            col.display_fmt = Some(f.clone());
        }
        col.invalidate();
    }

    // 8. the rest
    b.window = s.time_window.filter(|w| *w > 0.0).map(|seconds| Window {
        seconds,
        column: None,
        rolling: s.rolling_time_window,
        ceiling: (!s.rolling_time_window).then(now_secs),
    });
    t.highlights = s
        .highlights
        .iter()
        .map(|h| crate::app::Highlight {
            pattern: h.pattern.clone(),
            color: h.color.clone(),
            column: h.column.clone(),
            whole_row: h.whole_row,
        })
        .collect();
    t.tailing = s.is_tailing;
    if !s.marks.is_empty() {
        t.marks = s
            .marks
            .iter()
            .filter_map(|(k, v)| Some((k.chars().next()?, (*v).max(0) as usize)))
            .collect();
    }
    let b = t.buf.as_mut().unwrap();
    b.rebuild(d);
    t.widths_valid = false;
    if let Some(p) = s.search_term.as_deref().filter(|p| !p.is_empty()) {
        if let Ok(re) = FRegex::new(&format!("(?i){}", py_regex(p))) {
            t.search = Some(Search::new(p, re, b, d));
        }
    }
    if s.cursor_row != 0 || s.cursor_column != 0 {
        t.row = s.cursor_row.max(0) as usize;
        t.col = s.cursor_column.max(0) as usize;
    }
    if t.tailing {
        t.row = t.rows().saturating_sub(1);
    }
    t.row = t.row.min(t.rows().saturating_sub(1));
    t.col = t.col.min(t.visible().len().saturating_sub(1));
    skipped
}

fn now_secs() -> f64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0)
}

/// Apply `s` to tab `ti` of group `gi` now, or once it is set up.
pub(crate) fn apply_to(app: &mut App, gi: usize, ti: usize, s: &BufferState) -> Vec<String> {
    let t = &mut app.groups[gi].tabs[ti];
    if t.buf.is_none() {
        t.pending = Some(Box::new(s.clone()));
        return vec![];
    }
    if !delimiters_match(t, s) {
        let value = s.delimiter.as_deref().filter(|_| s.delimiter_regex.as_deref().is_none_or(str::is_empty));
        crate::joined::prepare(app, gi, ti, value.unwrap_or_default());
    }
    let App { groups, streams, .. } = app;
    let t = &mut groups[gi].tabs[ti];
    let d = &mut streams[t.stream].data;
    let mut notes = Notes::default();
    let skipped = apply_state(t, d, s, &mut notes);
    app.show_notes(notes);
    app.dirty = true;
    skipped
}

/// Say what of a session does not fit the input it is loaded on.
fn say_skipped(app: &mut App, gi: usize, ti: usize, skipped: &[String]) {
    if !skipped.is_empty() {
        let name = app.groups[gi].tabs[ti].name.clone();
        app.notify(format!("{name}: {} skipped: {}", skipped.len(), skipped.join(", ")), Severity::Warning);
    }
}

/// A tab with session state waiting has just been set up.
pub fn apply_pending(app: &mut App, gi: usize, ti: usize) {
    if let Some(s) = app.groups[gi].tabs[ti].pending.take() {
        let skipped = apply_to(app, gi, ti, &s);
        say_skipped(app, gi, ti, &skipped);
    }
}

// ------------------------------------------------------------------- load

/// A tab for saved state `s` in group `gi`, on the input of group `from`
/// (`_create_additional_buffers`).
fn add_tab(app: &mut App, from: usize, gi: usize, i: usize, s: &BufferState) {
    // Excluded-lines tabs are not rebuilt (Python recreates them).
    if s.tab_name.contains("unparsed") {
        return;
    }
    let name = if s.tab_name.is_empty() { format!("buffer {}", i + 1) } else { s.tab_name.clone() };
    let pane = app.alloc_pane();
    let g = &app.groups[from];
    let src = &g.tabs[0];
    let mut t = Tab::new_pub(pane, name, g.stream, src.parse.start, src.parse.merged);
    t.forced = src.forced.clone();
    t.pending = Some(Box::new(s.clone()));
    app.groups[gi].tabs.push(t);
}

fn clamp_idx(i: i64, len: usize) -> usize {
    (i.max(0) as usize).min(len.saturating_sub(1))
}

/// The input a session is loaded on.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum On {
    /// The one that is open, such as another file of the same kind.
    Open,
    /// The file it was saved with.
    Saved,
}

/// The file `s` was saved with, where it is there and is not the one open.
pub fn other_file(app: &App, s: &Session) -> Option<String> {
    let gi = (0..app.groups.len()).find(|&gi| !app.streams[app.groups[gi].stream].own)?;
    let current = app.stream_path(app.groups[gi].stream).map(|p| abspath(&p));
    let ds = s.groups.first()?.data_source.as_deref()?;
    let other = !ds.is_empty() && !ds.starts_with('⏵') && Path::new(ds).exists() && current.as_deref() != Some(ds);
    other.then(|| ds.to_string())
}

/// `_load_session`
pub fn load_session(app: &mut App, s: &Session, on: On) {
    if s.groups.is_empty() {
        return;
    }
    // (the group of an agent can be first, when that of the input was closed)
    if let Some(gi) = (0..app.groups.len()).find(|&gi| !app.streams[app.groups[gi].stream].own) {
        app.groups.swap(0, gi);
    }
    while app.groups.len() > 1 {
        app.cur_group = app.groups.len() - 1;
        app.close_group();
    }
    app.cur_group = 0;
    app.groups[0].tabs.truncate(1);
    app.groups[0].cur = 0;

    let g0 = &s.groups[0];
    if let Some(ds) = other_file(app, s).filter(|_| on == On::Saved) {
        let base = basename(&ds);
        let name = if g0.name.is_empty() { format!("📄 {base}") } else { g0.name.clone() };
        app.open_source(Source::File(ds.to_string()), name.clone(), &base);
        let newg = app.groups.pop().unwrap();
        let old = std::mem::replace(&mut app.groups[0], newg);
        if let Some(mut c) = app.streams[old.stream].child.take() {
            let _ = c.kill();
        }
        app.groups[0].tabs[0].name = name;
        if let Some(b0) = g0.buffers.first() {
            app.groups[0].tabs[0].pending = Some(Box::new(b0.clone()));
        }
    } else if let Some(b0) = g0.buffers.first() {
        let skipped = apply_to(app, 0, 0, b0);
        say_skipped(app, 0, 0, &skipped);
    }
    app.cur_group = 0;
    for (i, bs) in g0.buffers.iter().enumerate().skip(1) {
        add_tab(app, 0, 0, i, bs);
    }

    let mut skipped = vec![];
    // where each saved group is now
    let mut at = vec![Some(0)];
    for gs in s.groups.iter().skip(1) {
        if gs.buffers.iter().any(|b| b.source_group.is_some()) {
            at.push(load_agent_group(app, gs, &at));
            if at.last() == Some(&None) {
                skipped.push(format!("{} (no source)", gs.name));
            }
            continue;
        }
        at.push(None);
        let ds = gs.data_source.clone().unwrap_or_default();
        if let Some(cmd) = ds.strip_prefix("⏵") {
            let cmd = cmd.strip_prefix(' ').unwrap_or(cmd).to_string();
            let name = if gs.name.is_empty() { format!("⏵ {cmd}") } else { gs.name.clone() };
            app.open_source(Source::Command(cmd.clone()), name, &cmd);
        } else if ds.is_empty() {
            skipped.push(format!("{} (no source)", gs.name));
            continue;
        } else if !Path::new(&ds).exists() {
            skipped.push(format!("{ds} (missing)"));
            continue;
        } else {
            let base = basename(&ds);
            let name = if gs.name.is_empty() { format!("📄 {base}") } else { gs.name.clone() };
            app.open_source(Source::File(ds.clone()), name, &base);
        }
        let gi = app.groups.len() - 1;
        if let Some(b0) = gs.buffers.first() {
            app.groups[gi].tabs[0].pending = Some(Box::new(b0.clone()));
        }
        for (i, bs) in gs.buffers.iter().enumerate().skip(1) {
            add_tab(app, gi, gi, i, bs);
        }
        *at.last_mut().unwrap() = Some(gi);
        let n = app.groups[gi].tabs.len();
        app.groups[gi].cur = clamp_idx(gs.active_buffer_idx, n);
    }
    // the first tab keeps its saved label (adding groups renames it)
    if let Some(name) = g0.buffers.first().map(|b| b.tab_name.clone()).filter(|n| !n.is_empty()) {
        app.groups[0].tabs[0].name = name;
    }
    if s.groups.len() > 1 {
        app.cur_group = at.get(s.active_group_idx.max(0) as usize).copied().flatten().unwrap_or(0);
        if !skipped.is_empty() {
            app.notify_for(format!("Skipped {} group(s): {}", skipped.len(), skipped.join(", ")), Severity::Info, 5.0);
        }
    }
    if !g0.buffers.is_empty() {
        let n = app.groups[0].tabs.len();
        app.groups[0].cur = clamp_idx(g0.active_buffer_idx, n);
    }
    app.session = Some(s.name.clone());
    app.dirty = true;
}

/// The group of an agent, with its views on the inputs that have been
/// loaded (`at`: where each saved group is).  An agent of that name that
/// connects works on in it.
fn load_agent_group(app: &mut App, gs: &SessionGroup, at: &[Option<usize>]) -> Option<usize> {
    let from = |b: &BufferState| at.get(usize::try_from(b.source_group?).ok()?).copied().flatten();
    if !gs.buffers.iter().any(|b| from(b).is_some()) {
        return None;
    }
    let ai = app.agent(&crate::agents::clean_name(Some(&gs.name)));
    let gi = app.open_agent_group(ai);
    app.groups[gi].name = gs.name.clone();
    // (`o` puts the log there when it is asked for)
    app.groups[gi].tabs.clear();
    for (i, bs) in gs.buffers.iter().enumerate() {
        if let Some(from) = from(bs) {
            add_tab(app, from, gi, i, bs);
        }
    }
    let g = &mut app.groups[gi];
    for t in &mut g.tabs {
        t.agent_created = t.name.starts_with(crate::control::AGENT_TAB_PREFIX);
    }
    g.cur = clamp_idx(gs.active_buffer_idx, g.tabs.len());
    Some(gi)
}

/// The start-up check (`app.py`): `-S NAME`, else offer a session saved
/// for this file.
pub fn startup(app: &mut App) {
    let store = Store::sessions();
    if let Some(name) = app.opts.args.session.clone() {
        match store.load_by_name::<Session>(&name) {
            // (a file or a pipe that was given is what the session is for)
            Some(s) => load_session(app, &s, if app.bare.is_some() { On::Saved } else { On::Open }),
            None => app.notify(format!("Session '{name}' not found"), Severity::Error),
        }
        return;
    }
    if app.opts.args.replay.is_some() || app.groups.is_empty() {
        return;
    }
    let Some(source) = current_source(app) else { return };
    if let Some(s) = find_session_for_source(&store, &source) {
        app.open_select(
            "session_load_prompt",
            format!("Session '{}' found for this file. Load it?", s.name),
            yes_no(),
            Some(s.name.clone()),
        );
    }
}

/// `_get_data_source`: the current group's name without its icon.
fn current_source(app: &App) -> Option<String> {
    let name = &app.group().name;
    for p in ["📄 ", "⏵ ", "✓ "] {
        if let Some(rest) = name.strip_prefix(p) {
            return Some(rest.to_string());
        }
    }
    (name != "stdin").then(|| name.clone())
}

fn yes_no() -> Vec<(String, String)> {
    vec![("Yes".into(), "yes".into()), ("No".into(), "no".into())]
}

// ------------------------------------------------------------------ menus

pub fn session_menu(app: &mut App) {
    let sessions: Vec<Session> = Store::sessions().load_all();
    let mut options: Vec<(String, String)> = match &app.session {
        Some(a) => vec![
            (format!("💾 Save '{a}'"), "quick_save".into()),
            ("💾 Save as new session…".into(), "save".into()),
        ],
        None => vec![("💾 Save current session…".into(), "save".into())],
    };
    if !sessions.is_empty() {
        options.push(("────".into(), "separator".into()));
        for (i, s) in sessions.iter().enumerate() {
            if i > 0 {
                options.push(("────".into(), "separator".into()));
            }
            let sources = s.data_sources().join(", ");
            let sources = if sources.is_empty() { "global".to_string() } else { sources };
            let n = s.groups.len();
            let groups = format!("{n} group{}", if n != 1 { "s" } else { "" });
            let muted = app.theme.get("muted").to_string();
            let label = format!("📂 Load {}  [{muted}]({sources} · {groups})[/{muted}]", s.name);
            options.push((label, format!("load:{i}")));
            options.push((format!("✏️  Rename {}", s.name), format!("rename:{i}")));
            options.push((format!("🗑  Delete {}", s.name), format!("delete:{i}")));
        }
    }
    app.open_select("session_select", "Sessions — save or load a session", options, None);
}

pub fn view_menu(app: &mut App) {
    let views: Vec<View> = Store::views().load_all();
    let mut options: Vec<(String, String)> = vec![("💾 Save current view…".into(), "save".into())];
    if app.cur_tab().is_some_and(|t| t.pre_view.is_some()) {
        options.push(("↩️  Undo last view".into(), "undo".into()));
    }
    if !views.is_empty() {
        options.push(("────".into(), "separator".into()));
        for (i, v) in views.iter().enumerate() {
            if i > 0 {
                options.push(("────".into(), "separator".into()));
            }
            options.push((format!("📌 Load {}", v.name), format!("load:{i}")));
            options.push((format!("✏️  Rename {}", v.name), format!("rename:{i}")));
            options.push((format!("🗑  Delete {}", v.name), format!("delete:{i}")));
        }
    }
    app.open_select("view_select", "Views — save or load a view", options, None);
}

fn index(v: &str, prefix: &str) -> Option<usize> {
    v.strip_prefix(prefix)?.parse().ok()
}

fn save_session_as(app: &mut App, name: &str) {
    let mut s = capture_session(app, name);
    match Store::sessions().save(&mut s) {
        Ok(()) => {
            app.session = Some(name.to_string());
            app.notify(format!("Saved session: {name}"), Severity::Info);
        }
        Err(e) => app.notify(format!("Could not save session: {e}"), Severity::Error),
    }
}

pub fn prompt_submitted(app: &mut App, id: &str, v: &str, ctx: Option<String>) {
    let v = v.trim();
    match id {
        "session_name_input" => {
            if !v.is_empty() {
                save_session_as(app, v);
            }
        }
        "session_rename_input" => {
            let Some(i) = ctx.and_then(|c| c.parse::<usize>().ok()) else { return };
            if v.is_empty() {
                return;
            }
            let store = Store::sessions();
            let sessions: Vec<Session> = store.load_all();
            let Some(s) = sessions.get(i) else { return };
            let old = s.name.clone();
            if let Err(e) = store.rename::<Session>(&old, v) {
                app.notify(format!("Could not rename session: {e}"), Severity::Error);
                return;
            }
            if app.session.as_deref() == Some(old.as_str()) {
                app.session = Some(v.to_string());
            }
            app.notify(format!("Renamed session: {old} → {v}"), Severity::Info);
        }
        "view_name_input" => {
            if v.is_empty() {
                return;
            }
            let Some(state) = capture_view(app) else { return };
            let mut view = View::new(v.to_string(), state);
            match Store::views().save(&mut view) {
                Ok(()) => app.notify(format!("Saved view: {v}"), Severity::Info),
                Err(e) => app.notify(format!("Could not save view: {e}"), Severity::Error),
            }
        }
        "view_rename_input" => {
            let Some(i) = ctx.and_then(|c| c.parse::<usize>().ok()) else { return };
            if v.is_empty() {
                return;
            }
            let store = Store::views();
            let views: Vec<View> = store.load_all();
            let Some(view) = views.get(i) else { return };
            let old = view.name.clone();
            if let Err(e) = store.rename::<View>(&old, v) {
                app.notify(format!("Could not rename view: {e}"), Severity::Error);
                return;
            }
            app.notify(format!("Renamed view: {old} → {v}"), Severity::Info);
        }
        _ => {}
    }
}

pub fn select_chosen(app: &mut App, id: &str, v: &str, ctx: Option<String>) {
    match id {
        "session_select" => {
            if v == "quick_save" {
                if let Some(name) = app.session.clone() {
                    save_session_as(app, &name);
                }
            } else if v == "save" {
                app.open_prompt("session_name_input", "Session name", None);
            } else if let Some(i) = index(v, "load:") {
                let sessions: Vec<Session> = Store::sessions().load_all();
                if let Some(s) = sessions.get(i) {
                    // (nothing is open when nless was started bare)
                    let nothing = app.bare.is_some() && app.bare == app.groups.first().map(|g| g.stream);
                    if let Some(saved) = other_file(app, s).filter(|_| !nothing) {
                        let open = "Use it on what is open now".to_string();
                        app.open_select(
                            "session_load_on",
                            format!("Session '{}' was saved with another file", s.name),
                            vec![(open, "open".into()), (format!("Open {}", basename(&saved)), "saved".into())],
                            Some(s.name.clone()),
                        );
                        return;
                    }
                    load_session(app, s, On::Saved);
                    app.notify(format!("Loaded session: {}", s.name), Severity::Info);
                }
            } else if let Some(i) = index(v, "rename:") {
                let sessions: Vec<Session> = Store::sessions().load_all();
                if i < sessions.len() {
                    app.open_prompt("session_rename_input", "New session name", Some(i.to_string()));
                }
            } else if let Some(i) = index(v, "delete:") {
                let sessions: Vec<Session> = Store::sessions().load_all();
                if let Some(s) = sessions.get(i) {
                    app.open_select(
                        "session_delete_confirm",
                        format!("Delete session '{}'?", s.name),
                        yes_no(),
                        Some(i.to_string()),
                    );
                }
            }
        }
        "session_delete_confirm" => {
            let Some(i) = ctx.and_then(|c| c.parse::<usize>().ok()) else { return };
            if v != "yes" {
                return;
            }
            let store = Store::sessions();
            let sessions: Vec<Session> = store.load_all();
            if let Some(s) = sessions.get(i) {
                store.delete(&s.name);
                if app.session.as_deref() == Some(s.name.as_str()) {
                    app.session = None;
                }
                app.notify(format!("Deleted session: {}", s.name), Severity::Info);
            }
        }
        "session_load_prompt" | "session_load_on" => {
            let on = match v {
                // ("found for this file": it is for the one that is open)
                "yes" | "open" => On::Open,
                "saved" => On::Saved,
                _ => return,
            };
            let Some(name) = ctx else { return };
            if let Some(s) = Store::sessions().load_by_name::<Session>(&name) {
                load_session(app, &s, on);
                app.notify(format!("Loaded session: {}", s.name), Severity::Info);
            }
        }
        "view_select" => {
            if v == "save" {
                app.open_prompt("view_name_input", "View name", None);
            } else if v == "undo" {
                let (gi, ti) = (app.cur_group, app.group().cur);
                if let Some(prev) = app.groups[gi].tabs[ti].pre_view.take() {
                    apply_to(app, gi, ti, &prev);
                    app.notify("Restored previous state", Severity::Info);
                }
            } else if let Some(i) = index(v, "load:") {
                let views: Vec<View> = Store::views().load_all();
                let Some(view) = views.get(i) else { return };
                let (gi, ti) = (app.cur_group, app.group().cur);
                {
                    let t = &app.groups[gi].tabs[ti];
                    let st = &app.streams[t.stream];
                    let prev = capture_tab(t, &st.data, st.merged);
                    app.groups[gi].tabs[ti].pre_view = Some(Box::new(prev));
                }
                let skipped = apply_to(app, gi, ti, &view.state);
                let mut msg = format!("Loaded view: {}", view.name);
                if !skipped.is_empty() {
                    msg.push_str(&format!(" ({} skipped: {})", skipped.len(), skipped.join(", ")));
                }
                app.notify(msg, Severity::Info);
            } else if let Some(i) = index(v, "rename:") {
                let views: Vec<View> = Store::views().load_all();
                if i < views.len() {
                    app.open_prompt("view_rename_input", "New view name", Some(i.to_string()));
                }
            } else if let Some(i) = index(v, "delete:") {
                let views: Vec<View> = Store::views().load_all();
                if let Some(view) = views.get(i) {
                    app.open_select(
                        "view_delete_confirm",
                        format!("Delete view '{}'?", view.name),
                        yes_no(),
                        Some(i.to_string()),
                    );
                }
            }
        }
        "view_delete_confirm" => {
            let Some(i) = ctx.and_then(|c| c.parse::<usize>().ok()) else { return };
            if v != "yes" {
                return;
            }
            let store = Store::views();
            let views: Vec<View> = store.load_all();
            if let Some(view) = views.get(i) {
                store.delete(&view.name);
                app.notify(format!("Deleted view: {}", view.name), Severity::Info);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The §8.3 example, verbatim from spec/config-cli.md.
    const EXAMPLE: &str = r##"{
  "name": "prod errors",
  "groups": [
    {
      "name": "\ud83d\udcc4 access.csv",
      "data_source": "/var/log/access.csv",
      "buffers": [
        {
          "delimiter": ",",
          "delimiter_regex": null,
          "delimiter_name": null,
          "raw_mode": false,
          "sort_column": "status",
          "sort_reverse": true,
          "filters": [
            {
              "column": "level",
              "pattern": "error",
              "exclude": false,
              "flags": 34,
              "expr": null
            },
            {
              "column": null,
              "pattern": "",
              "exclude": false,
              "flags": 0,
              "expr": "bytes > 1024"
            }
          ],
          "columns": [
            {
              "name": "count",
              "render_position": 0,
              "hidden": false,
              "pinned": true,
              "substitution_pattern": null,
              "substitution_replacement": null,
              "type_override": null,
              "datetime_fmt_hint": null,
              "datetime_display_fmt": null
            },
            {
              "name": "status",
              "render_position": 1,
              "hidden": false,
              "pinned": false,
              "substitution_pattern": null,
              "substitution_replacement": null,
              "type_override": "numeric",
              "datetime_fmt_hint": null,
              "datetime_display_fmt": null
            },
            {
              "name": "ts",
              "render_position": 2,
              "hidden": true,
              "pinned": false,
              "substitution_pattern": null,
              "substitution_replacement": null,
              "type_override": null,
              "datetime_fmt_hint": "%Y-%m-%d %H:%M:%S",
              "datetime_display_fmt": "relative"
            }
          ],
          "unique_column_names": [
            "status"
          ],
          "highlights": [
            {
              "pattern": "timeout",
              "color": "#ff5555",
              "flags": 34,
              "column": null,
              "whole_row": false
            }
          ],
          "time_window": 300.0,
          "rolling_time_window": true,
          "is_tailing": false,
          "computed_columns": [
            {
              "name": "domain",
              "col_ref": "email",
              "col_ref_index": 0,
              "json_ref": "",
              "delimiter": null,
              "delimiter_regex": ".*@(?P<domain>.+)",
              "delimiter_regex_flags": 32,
              "kv_key": "",
              "kv_separator": "",
              "expr": null
            }
          ],
          "tab_name": "errors",
          "search_term": "timeout",
          "cursor_row": 3,
          "cursor_column": 1,
          "source_labels": [],
          "marks": {
            "a": 12
          },
          "aggregates": [
            "sum(bytes)"
          ]
        }
      ],
      "active_buffer_idx": 0
    }
  ],
  "active_group_idx": 0,
  "created_at": "2026-12-17T09:00:00.123456+00:00",
  "updated_at": "2026-12-17T09:30:00.654321+00:00"
}"##;

    #[test]
    fn parses_spec_example() {
        let v: Value = serde_json::from_str(EXAMPLE).unwrap();
        let s = session_from_value(&v).unwrap();
        assert_eq!(s.name, "prod errors");
        assert_eq!(s.updated_at, "2026-12-17T09:30:00.654321+00:00");
        let g = &s.groups[0];
        assert_eq!(g.name, "📄 access.csv");
        assert_eq!(g.data_source.as_deref(), Some("/var/log/access.csv"));
        let b = &g.buffers[0];
        assert_eq!(b.delimiter.as_deref(), Some(","));
        assert_eq!(b.sort_column.as_deref(), Some("status"));
        assert!(b.sort_reverse);
        assert_eq!(b.filters.len(), 2);
        assert_eq!(b.filters[0].flags, 34);
        assert_eq!(b.filters[1].expr.as_deref(), Some("bytes > 1024"));
        assert_eq!(b.columns[2].datetime_fmt_hint.as_deref(), Some("%Y-%m-%d %H:%M:%S"));
        assert_eq!(b.columns[1].type_override.as_deref(), Some("numeric"));
        assert_eq!(b.unique_column_names, vec!["status"]);
        assert_eq!(b.time_window, Some(300.0));
        assert!(b.rolling_time_window);
        assert_eq!(b.computed_columns[0].delimiter_regex.as_deref(), Some(".*@(?P<domain>.+)"));
        assert_eq!(b.tab_name, "errors");
        assert_eq!(b.cursor_row, 3);
        assert_eq!(b.marks, vec![("a".to_string(), 12)]);
        assert_eq!(b.aggregates, vec!["sum(bytes)"]);
        // and writing it back gives the same text, byte for byte
        assert_eq!(crate::config::py_json_indent(&session_to_value(&s), 2), EXAMPLE);
    }

    #[test]
    fn session_round_trip_through_store() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store { dir: dir.path().join("sessions") };
        let v: Value = serde_json::from_str(EXAMPLE).unwrap();
        let mut s = session_from_value(&v).unwrap();
        s.name = "a/b".into();
        s.groups[0].buffers[0].time_window = None;
        s.groups[0].buffers[0].marks = vec![("z".into(), 1), ("b".into(), 2)];
        store.save(&mut s).unwrap();
        assert!(dir.path().join("sessions").join("a_b.json").exists());
        let back: Session = store.load_by_name("a/b").unwrap();
        assert_eq!(back, s);
        // a newer save sorts first
        let mut t = s.clone();
        t.name = "newer".into();
        store.save(&mut t).unwrap();
        let all: Vec<Session> = store.load_all();
        assert_eq!(all[0].name, "newer");
        store.rename::<Session>("a/b", "c").unwrap();
        assert!(store.load_by_name::<Session>("a/b").is_none());
        assert!(store.load_by_name::<Session>("c").is_some());
        store.delete("c");
        assert_eq!(store.load_all::<Session>().len(), 1);
        assert_eq!(find_session_for_source(&store, "access.csv").unwrap().name, "newer");
        assert!(find_session_for_source(&store, "other.csv").is_none());
    }

    #[test]
    fn a_source_matches_by_path_or_file_name() {
        assert!(sources_match("/a/b.csv", "/a/b.csv"));
        assert!(sources_match("/a/b.csv", "/other/b.csv"));
        assert!(!sources_match("/a/b.csv", "/a/c.csv"));
    }

    #[test]
    fn bad_files_are_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store { dir: dir.path().to_path_buf() };
        std::fs::write(dir.path().join("x.json"), r#"{"groups": []}"#).unwrap();
        let mut v: Value = serde_json::from_str(EXAMPLE).unwrap();
        v["groups"][0]["buffers"][0]["computed_columns"][0]["bogus"] = json!(1);
        std::fs::write(dir.path().join("y.json"), v.to_string()).unwrap();
        std::fs::write(dir.path().join("z.json"), "not json").unwrap();
        assert!(store.load_all::<Session>().is_empty());
    }

    #[test]
    fn view_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let store = Store { dir: dir.path().to_path_buf() };
        let mut v = View::new("v1".into(), BufferState { search_term: Some("x".into()), ..Default::default() });
        store.save(&mut v).unwrap();
        let back: View = store.load_by_name("v1").unwrap();
        assert_eq!(back, v);
        let text = std::fs::read_to_string(dir.path().join("v1.json")).unwrap();
        assert!(text.starts_with("{\n  \"name\": \"v1\",\n  \"state\": {\n    \"delimiter\": null,"));
    }

    #[test]
    fn iso_stamp_shape() {
        let s = now_iso();
        assert!(s.ends_with("+00:00"));
        assert_eq!(&s[10..11], "T");
    }

    #[test]
    fn pattern_spelling() {
        let re = FRegex::new(&format!("(?i){}", py_regex("(?P<a>x)(?P=a)"))).unwrap();
        assert_eq!(py_pattern(&re), ("(?P<a>x)(?P=a)".to_string(), 34));
        assert_eq!(inline_flags(34), "(?i)");
        assert_eq!(inline_flags(32), "");
    }
}
