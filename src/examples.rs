//! Rows an agent showed the user: it puts the cursor on one, colours it and
//! says what is to be seen there.  `.` goes from one to the next.

use serde_json::{Map, Value as J, json};

use crate::app::{App, Severity, Tab};
use crate::buffer::Buffer;
use crate::control::{py_repr, truthy};
use crate::expr::Value;
use crate::buffer::Data;

/// The most rows of a tab that can be marked at once.
const MOST: usize = 100;
/// The most lines of the screen a note takes.
const NOTE_LINES: usize = 3;

/// Which row it is, whatever the view is sorted or filtered by.
#[derive(Clone, Debug, PartialEq)]
pub enum Spot {
    /// A row of a table.
    Row(u32),
    /// The group with this key: its columns and their values.
    Group(Vec<(String, String)>),
}

#[derive(Clone, Debug)]
pub struct Example {
    pub table: usize,
    pub spot: Spot,
    /// The column that is meant.
    pub column: Option<String>,
    pub note: String,
}

fn spot_of(b: &Buffer, d: &Data, i: usize) -> Spot {
    if !b.grouped() {
        return Spot::Row(b.row_of(i));
    }
    let key = b.columns.iter().enumerate().filter(|(_, c)| b.unique.contains(&c.name));
    Spot::Group(key.map(|(c, col)| (col.name.clone(), b.cell(d, i, c).into_owned())).collect())
}

impl Example {
    /// Whether this is shown row `i`.
    pub fn is(&self, b: &Buffer, d: &Data, i: usize) -> bool {
        if self.table != b.table {
            return false;
        }
        match &self.spot {
            Spot::Row(r) => !b.grouped() && b.row_of(i) == *r,
            Spot::Group(key) => {
                b.grouped()
                    && b.unique.len() == key.len()
                    && key.iter().all(|(n, v)| b.col_index(n).is_some_and(|c| b.cell(d, i, c) == v.as_str()))
            }
        }
    }

    /// Where it is shown, if it is.
    pub fn at(&self, b: &Buffer, d: &Data) -> Option<usize> {
        if let (Spot::Row(r), true) = (&self.spot, b.in_table_order()) {
            let i = b.shown_at(*r);
            return (i < b.len() && self.is(b, d, i)).then_some(i);
        }
        (0..b.len()).find(|&i| self.is(b, d, i))
    }
}

/// Put the cursor on shown row `i`; `''` goes back.
fn go(t: &mut Tab, i: usize, column: Option<&str>) {
    t.tailing = false;
    t.free_scroll = false;
    if t.row != i {
        t.prev_row = Some(t.row);
        t.row = i;
    }
    if let Some(b) = &t.buf
        && let Some(k) = column.and_then(|c| b.visible().iter().position(|&v| b.columns[v].name == c))
    {
        t.col = k;
    }
}

impl Tab {
    /// The example under the cursor.
    fn example_here(&self, d: &Data) -> Option<usize> {
        let b = self.buf.as_ref().filter(|b| self.row < b.len())?;
        self.examples.iter().position(|e| e.is(b, d, self.row))
    }
}

impl App {
    /// The note on the row under the cursor, as the lines to draw.
    pub fn example_note(&self) -> Vec<String> {
        let Some(t) = self.cur_tab().filter(|t| !t.examples.is_empty()) else { return vec![] };
        let Some(k) = t.example_here(self.data_of(t)) else { return vec![] };
        let of = if t.examples.len() > 1 { format!("{}/{} ", k + 1, t.examples.len()) } else { String::new() };
        let note = &t.examples[k].note;
        if note.is_empty() && of.is_empty() {
            return vec![];
        }
        let mut lines = crate::ui::wrap_plain(&format!("✦ {of}{note}"), self.size.0 as usize);
        if lines.len() > NOTE_LINES {
            lines.truncate(NOTE_LINES);
            let last = lines.last_mut().unwrap();
            let room = (self.size.0 as usize).saturating_sub(1);
            *last = last.chars().take(room).collect::<String>() + "…";
        }
        lines
    }

    /// `.`: back to the example last gone to, or from it to the next one.
    pub fn next_example(&mut self) {
        self.dirty = true;
        if self.cur_tab().is_none_or(|t| t.examples.is_empty()) {
            let with = |g: &crate::app::Group| g.tabs.iter().position(|t| !t.examples.is_empty());
            let Some((gi, ti)) = self.groups.iter().enumerate().find_map(|(gi, g)| Some((gi, with(g)?))) else {
                self.notify("No agent has marked a row in this session", Severity::Info);
                return;
            };
            self.cur_group = gi;
            self.groups[gi].cur = ti;
        }
        let t = self.cur_tab().unwrap();
        let d = self.data_of(t);
        let Some(b) = t.buf.as_ref() else { return };
        let n = t.examples.len();
        let from = match t.example_here(d) {
            Some(k) => k + 1,
            None => t.example_at,
        };
        let found = (0..n).map(|j| (from + j) % n).find_map(|k| Some((k, t.examples[k].at(b, d)?)));
        let Some((k, i)) = found else {
            self.notify("The rows the agent marked are not in this view", Severity::Info);
            return;
        };
        let t = self.cur_tab_mut().unwrap();
        t.example_at = k;
        let column = t.examples[k].column.clone();
        go(t, i, column.as_deref());
    }

    /// `show_row`: put the cursor of a tab on a row, mark it, and say why.
    pub(crate) fn c_show_row(&mut self, params: &Map<String, J>) -> Result<J, String> {
        let text = |k: &str| match params.get(k) {
            None | Some(J::Null) => Ok(None),
            Some(J::String(s)) => Ok(Some(s.trim()).filter(|s| !s.is_empty())),
            Some(_) => Err(format!("'{k}' must be a string")),
        };
        let flag = |k: &str, default: bool| params.get(k).filter(|v| !v.is_null()).map_or(default, truthy);
        let (pattern, condition, note) = (text("pattern")?, text("where")?, text("note")?);
        let (focus, mark, clear) = (flag("focus", true), flag("mark", true), flag("clear", false));
        let row = match params.get("row") {
            None | Some(J::Null) => None,
            v => Some(crate::control::py_int(v).ok_or("'row' must be an integer")?),
        };
        let given = [row.is_some(), pattern.is_some(), condition.is_some()].iter().filter(|g| **g).count();
        if given > 1 {
            return Err("give one of 'row', 'pattern' and 'where'".into());
        }
        if given == 0 && !clear {
            return Err("say which row: 'row', 'pattern' or 'where' (or 'clear' to take the marks away)".into());
        }
        if note.is_some() && !mark {
            return Err("a 'note' goes with a mark; leave out 'mark': false".into());
        }
        let at = self.resolve_tab(params, "tab").map_err(|e| e.0)?;
        let t = &self.groups[at.0].tabs[at.1];
        let d = self.data_of(t);
        let b = t.buf.as_ref().ok_or("the tab is still loading")?;
        let mut result = self.locate(at);
        let m = result.as_object_mut().unwrap();
        if given == 0 {
            m.insert("removed".into(), json!(t.examples.len()));
            m.insert("marked".into(), json!(0));
            self.groups[at.0].tabs[at.1].examples.clear();
            self.dirty = true;
            return Ok(result);
        }

        let vis = b.visible();
        let names: Vec<String> = vis.iter().map(|&c| b.columns[c].name.clone()).collect();
        let column = |k: &str| -> Result<Option<String>, String> {
            let Some(c) = text(k)?.filter(|c| k != "column" || *c != "any") else { return Ok(None) };
            match crate::types::match_column_name(c, &names) {
                Some(n) => Ok(Some(n.to_string())),
                None => Err(format!("no column '{c}' on screen; visible: {}", names.join(", "))),
            }
        };
        let (within, mut cursor) = (column("column")?, column("cursor_column")?);
        if within.is_some() && pattern.is_none() {
            return Err("'column' goes with 'pattern'; for the column of the cursor use 'cursor_column'".into());
        }
        let total = b.len();
        let mut matches = None;
        let i = if let Some(r) = row {
            usize::try_from(r).ok().filter(|r| *r < total).ok_or_else(|| {
                format!("no row {r}: the view has {total} row(s), counted from 0")
            })?
        } else {
            let found = match (pattern, condition) {
                (Some(p), _) => rows_with(b, d, p, within.as_deref())?,
                (_, Some(c)) => rows_where(b, d, c)?,
                _ => unreachable!(),
            };
            let what = pattern.or(condition).map(py_repr).unwrap();
            let which = match text("occurrence")?.unwrap_or("first") {
                "first" => found.first(),
                "last" => found.last(),
                "next" => found.get(found.partition_point(|&i| i <= t.row)),
                _ => return Err("'occurrence' must be first, last or next".into()),
            };
            matches = Some(found.len());
            *which.ok_or_else(|| match found.len() {
                0 => format!("no row of the view matches {what}"),
                n => format!("no row under the cursor matches {what}; {n} do above it"),
            })?
        };
        cursor = cursor.or(within);

        let spot = spot_of(b, d, i);
        let known = if clear { None } else { t.examples.iter().position(|e| e.table == b.table && e.spot == spot) };
        if mark && known.is_none() && !clear && t.examples.len() >= MOST {
            return Err(format!("{MOST} rows of this tab are marked already; pass 'clear' to start over, or use a highlight to colour many"));
        }
        m.insert("row".into(), json!(i));
        m.insert("rows_shown".into(), json!(total));
        if let Some(n) = matches {
            m.insert("matches".into(), json!(n));
        }
        let values: Map<String, J> =
            vis.iter().zip(&names).map(|(&c, n)| (n.clone(), J::String(b.cell(d, i, c).into_owned()))).collect();
        m.insert("values".into(), J::Object(values));
        let new = Example { table: b.table, spot, column: cursor.clone(), note: note.unwrap_or("").split_whitespace().collect::<Vec<_>>().join(" ") };

        let t = &mut self.groups[at.0].tabs[at.1];
        if clear {
            t.examples.clear();
            t.example_at = 0;
        }
        if mark {
            let k = match known {
                Some(k) => {
                    let e = &mut t.examples[k];
                    if note.is_some() {
                        e.note = new.note;
                    }
                    e.column = new.column.or(e.column.take());
                    k
                }
                None => {
                    t.examples.push(new);
                    t.examples.len() - 1
                }
            };
            if focus {
                t.example_at = k;
            }
        }
        m.insert("marked".into(), json!(t.examples.len()));
        m.insert("cursor_moved".into(), json!(focus));
        if focus {
            go(t, i, cursor.as_deref());
            self.cur_group = at.0;
            self.groups[at.0].cur = at.1;
        }
        self.dirty = true;
        Ok(result)
    }
}

/// The shown rows with `pattern` in one of their visible columns, or in `column`.
fn rows_with(b: &Buffer, d: &Data, pattern: &str, column: Option<&str>) -> Result<Vec<usize>, String> {
    use rayon::prelude::*;
    let re = crate::control::compile_ci(pattern, "pattern")?;
    let cols: Vec<usize> = b.visible().into_iter().filter(|&c| column.is_none_or(|n| b.columns[c].name == n)).collect();
    let has = |i: &usize| cols.iter().any(|&c| re.is_match(b.cell(d, *i, c).as_ref()).unwrap_or(false));
    Ok((0..b.len()).into_par_iter().filter(has).collect())
}

/// The shown rows for which a condition holds.  It reads the cells of the
/// view as they are, so that it may name the count of a group too.
fn rows_where(b: &Buffer, d: &Data, condition: &str) -> Result<Vec<usize>, String> {
    use rayon::prelude::*;
    let names: Vec<String> = b.columns.iter().map(|c| c.name.clone()).collect();
    let resolve = |n: &str| crate::types::match_column_name(n, &names).map(str::to_string);
    let e = crate::expr::compile_condition(condition, Some(&resolve))?;
    let cols: Vec<Option<usize>> = e.columns.iter().map(|n| b.col_index(n)).collect();
    let holds = |i: &usize| {
        let cells: Vec<Option<std::borrow::Cow<str>>> = cols.iter().map(|c| c.map(|c| b.cell(d, *i, c))).collect();
        let get = |k: usize| cells.get(k).and_then(|c| c.as_deref());
        matches!(e.matches(&get), Some(Value::Bool(true)))
    };
    Ok((0..b.len()).into_par_iter().filter(holds).collect())
}
