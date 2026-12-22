//! The actions behind the keys (spec/keybindings.md §3) and what happens
//! when a prompt or select they open is answered.

use std::sync::Arc;

use rayon::prelude::*;
use unicode_width::UnicodeWidthStr;

use crate::app::{Ask, App, Search, Select, Severity, Tab};
use crate::buffer::{self, Buffer, COUNT, Column, Data, Derive, FAR_RIGHT, Filter, Src, UNIQUE_LABEL};
use crate::delimiter::{Delimiter, Splitter, py_regex};
use crate::ingest;
use crate::input::Source;
use crate::suggest;

pub const SORT_ASC: &str = "▲";
pub const SORT_DESC: &str = "▼";
pub const PIN_LABEL: &str = "P";

pub const HIGHLIGHT_COLORS: [(&str, &str); 8] = [
    ("red", "#ff5555"),
    ("orange", "#ffb86c"),
    ("yellow", "#f1fa8c"),
    ("green", "#50fa7b"),
    ("cyan", "#8be9fd"),
    ("purple", "#bd93f9"),
    ("pink", "#ff79c6"),
    ("blue-grey", "#6272a4"),
];

/// Run the action `name` (the id without its namespace).  None: unknown.
pub fn run(app: &mut App, name: &str) -> Option<()> {
    match name {
        // ---- navigation
        "cursor_down" => move_rows(app, 1),
        "cursor_up" => move_rows(app, -1),
        "page_down" => {
            let p = app.page() as isize;
            move_rows(app, p)
        }
        "page_up" => {
            let p = app.page() as isize;
            move_rows(app, -p)
        }
        "scroll_top" => with_tab(app, |t| t.row = 0),
        "scroll_bottom" => with_tab(app, |t| t.row = t.rows().saturating_sub(1)),
        "scroll_left" => with_tab(app, |t| t.scroll_sideways(false)),
        "scroll_right" => with_tab(app, |t| t.scroll_sideways(true)),
        // a raw line has no columns to move between
        "cursor_right" | "cursor_left" if app.cur_tab().is_some_and(|t| t.pager()) => {
            with_tab(app, |t| t.scroll_sideways(name == "cursor_right"))
        }
        "scroll_to_end" if app.cur_tab().is_some_and(|t| t.pager()) => {
            let t = app.cur_tab().unwrap();
            let (d, b) = (app.data_of(t), t.buf.as_ref().unwrap());
            let w = b.visible().first().filter(|_| t.row < b.len()).map_or(0, |&c| b.cell(d, t.row, c).width());
            with_tab(app, |t| t.scroll_x = w.saturating_sub(t.view_w))
        }
        "cursor_right" => with_tab(app, |t| {
            let n = t.visible().len();
            t.col = (t.col + 1).min(n.saturating_sub(1));
        }),
        "cursor_left" => with_tab(app, |t| t.col = t.col.saturating_sub(1)),
        "scroll_to_end" => with_tab(app, |t| t.col = t.visible().len().saturating_sub(1)),
        "scroll_to_beginning" => with_tab(app, |t| {
            t.col = 0;
            t.into.1 = 0;
            // the first column may be pinned, and a pinned cursor scrolls nothing
            t.scroll_x = 0;
        }),
        "jump_columns" => jump_columns(app),

        // ---- tabs and groups
        "quit" | "close_active_buffer" => app.close_tab(),
        "pipe_and_exit" => app.quit = true,
        "show_tab_next" | "show_tab_previous" => {
            let g = &mut app.groups[app.cur_group];
            let n = g.tabs.len();
            g.cur = if name.ends_with("next") { (g.cur + 1) % n } else { (g.cur + n - 1) % n };
        }
        "show_group_next" | "show_group_previous" => {
            let n = app.groups.len();
            if n > 1 {
                app.cur_group =
                    if name.ends_with("next") { (app.cur_group + 1) % n } else { (app.cur_group + n - 1) % n };
            }
        }
        "add_buffer" => add_buffer(app),
        "rename_buffer" => app.open_prompt("rename_buffer_input", "Enter new buffer name", None),
        "rename_group" => app.open_prompt("rename_group_input", "Enter new group name", None),
        "open_file" => app.open_prompt_with(
            "open_file_input",
            "Enter file path",
            None,
            Some(Box::new(suggest::FilePathProvider::new())),
        ),
        "run_command" => {
            let h = history(app, "run_command_input");
            app.open_prompt_with(
                "run_command_input",
                "Type shell command (e.g. tail -f /var/log/syslog)",
                None,
                Some(Box::new(suggest::ShellCommandProvider::new(h))),
            )
        }
        "merge_buffers" => merge_buffers(app),

        // ---- columns
        "filter_columns" => {
            let names = column_names(app);
            app.open_prompt_with(
                "column_filter_input",
                "Type pipe delimited column names to show (e.g. col1|col2) or 'all' to reset",
                None,
                Some(Box::new(suggest::PipeSeparatedProvider::new(names))),
            )
        }
        "toggle_arrival" => toggle_arrival(app),
        "pin_column" => pin_column(app),
        "hide_column" => hide_column(app),
        "move_column_right" => move_column(app, 1),
        "move_column_left" => move_column(app, -1),
        "undo_columns" => undo_columns(app),

        // ---- sorting and analysis
        "sort" => sort(app),
        "aggregations" => aggregations(app),
        "mark_unique" => mark_unique(app),
        "row_accounting" => crate::stats::row_accounting(app),
        "agent_log" => app.show_agent_log(),
        "next_example" => app.next_example(),
        "view_recipe" => crate::recipe::open_panel(app),

        // ---- filters
        "filter" | "exclude_filter" => {
            let exclude = name == "exclude_filter";
            let Some(label) = cursor_header(app) else {
                app.notify("No column selected for filtering", Severity::Info);
                return Some(());
            };
            let values = cursor_values(app);
            let (id, title) = if exclude {
                ("exclude_filter_input", format!("Type exclude filter text for column: {label} and press enter"))
            } else {
                ("filter_input", format!("Type filter text for column: {label} and press enter"))
            };
            app.open_prompt_with(id, title, None, Some(Box::new(suggest::ColumnValueProvider::new(values))));
        }
        "filter_any" => app.open_prompt("filter_input_any", "Type filter text to match across all columns", None),
        "filter_cursor_word" | "exclude_filter_cursor_word" => {
            let exclude = name.starts_with("exclude");
            let Some(col) = cursor_name(app) else {
                app.notify("No column selected for filtering", Severity::Info);
                return Some(());
            };
            let Some(v) = app.cell_at_cursor() else {
                app.notify("Cannot get cell value.", Severity::Error);
                return Some(());
            };
            perform_filter(app, &format!("^{}$", py_re_escape(&v)), Some(col), exclude);
        }
        "search_to_filter" => {
            let pat = app.cur_tab().and_then(|t| t.search.as_ref().map(|s| s.pattern.clone()));
            match pat {
                None => app.notify("No active search to convert to filter", Severity::Warning),
                Some(p) => perform_filter(app, &p, None, false),
            }
        }
        "time_window" => time_window_prompt(app),

        // ---- search and highlights
        "search" => app.open_prompt("search_input", "Type search term and press Enter", None),
        "search_cursor_word" => {
            if let Some(v) = app.cell_at_cursor() {
                perform_search(app, &py_re_escape(&v));
            }
        }
        "next_search" => navigate_search(app, 1),
        "previous_search" => navigate_search(app, -1),
        "add_highlight" => add_highlight(app),
        "navigate_highlight" => navigate_highlight(app),
        "reset_highlights" => {
            let App { groups, streams, cur_group, .. } = app;
            let g = &mut groups[*cur_group];
            let t = &mut g.tabs[g.cur];
            if let Some(b) = &t.buf {
                t.fresh_since = Some(streams[t.stream].data.tables[b.table].rows() as u32);
            }
        }

        // ---- delimiters and columns from cells
        // `P` was a list of the same choices; where a keymap binds it, it opens `D`
        "delimiter" | "detect_log_format" => {
            let h = history(app, "delimiter_input");
            let (rated, formats) = crate::layout::line_choices(app, &h);
            app.open_prompt_with(
                "delimiter_input",
                "Type a delimiter (e.g. ',', '\\t', ' ', '|'), a regex or a log format, or 'raw' for no parsing",
                None,
                Some(Box::new(suggest::RatedProvider::new(rated, &h).with_values(formats))),
            )
        }
        "column_delimiter" => {
            let h = history(app, "column_delimiter_input");
            let cell = app.cell_at_cursor().unwrap_or_default();
            let (ranked, rest) = crate::layout::column_choices(app);
            app.open_prompt_with(
                "column_delimiter_input",
                "Type a column delimiter (e.g. ',', '\\t', 'space', 'json', 'kv'), a regex or a log format",
                None,
                Some(Box::new(suggest::ColumnDelimiterProvider::new(&cell, &h).ranked(ranked, rest))),
            )
        }
        "json_header" => json_header(app),
        "toggle_header" => toggle_header(app),

        // ---- output
        "write_to_file" => app.open_prompt_with(
            "write_to_file_input",
            "Type output file path (.csv, .tsv, .json, .txt)",
            None,
            Some(Box::new(suggest::FilePathProvider::new())),
        ),
        "copy" => copy(app),

        // ---- tail and unparsed
        // `action_toggle_tail` only flips the flag: the cursor follows the
        // next lines that arrive.
        "toggle_tail" => with_tab(app, |t| t.tailing = !t.tailing),
        "view_unparsed_logs" => view_unparsed(app),

        // ---- appearance
        "select_theme" => {
            let mut names: Vec<String> = crate::config::all_themes().keys().cloned().collect();
            names.sort();
            let opts = names.into_iter().map(|n| (n.clone(), n)).collect();
            app.open_select("theme_select", "Select a theme", opts, None);
        }
        "select_keymap" => {
            let mut names: Vec<String> = crate::config::all_keymaps().keys().cloned().collect();
            names.sort();
            let opts = names.into_iter().map(|n| (n.clone(), n)).collect();
            app.open_select("keymap_select", "Select a keymap", opts, None);
        }
        "help" => app.help = Some(crate::ui::HelpState::new(app)),
        "caption" => {
            app.open_prompt("caption_input", "Type caption and press Enter", None);
            if let Some(p) = app.prompt.as_mut() {
                p.save_history = false;
            }
        }
        "exmode" => crate::exmode::open(app),
        "session_menu" => crate::sessions::session_menu(app),
        "view_menu" => crate::sessions::view_menu(app),
        _ => return None,
    }
    Some(())
}

// ------------------------------------------------------------------ helpers

fn with_tab(app: &mut App, f: impl FnOnce(&mut Tab)) {
    if let Some(t) = app.cur_tab_mut() {
        f(t);
    }
}

fn move_rows(app: &mut App, by: isize) {
    with_tab(app, |t| {
        let n = t.rows();
        if n == 0 {
            return;
        }
        t.row = (t.row as isize + by).clamp(0, n as isize - 1) as usize;
        if by < 0 {
            t.tailing = false;
        }
    })
}

pub fn history(app: &App, id: &str) -> Vec<String> {
    app.history.for_prompt(id).map(str::to_string).collect()
}

/// `re.escape`.
pub fn py_re_escape(s: &str) -> String {
    crate::logformats::py_re_escape(s)
}

pub fn column_names(app: &App) -> Vec<String> {
    app.cur_tab()
        .and_then(|t| t.buf.as_ref())
        .map(|b| b.columns.iter().filter(|c| !c.is_metadata()).map(|c| c.name.clone()).collect())
        .unwrap_or_default()
}

pub fn cursor_name(app: &App) -> Option<String> {
    let t = app.cur_tab()?;
    let c = t.cursor_column()?;
    Some(t.buf.as_ref()?.columns[c].name.clone())
}

fn cursor_header(app: &App) -> Option<String> {
    let t = app.cur_tab()?;
    let c = t.cursor_column()?;
    Some(t.buf.as_ref()?.columns[c].header())
}

/// The cursor column's values by frequency (`_get_column_values`).
fn cursor_values(app: &App) -> Vec<String> {
    let Some(t) = app.cur_tab() else { return vec![] };
    let (Some(b), Some(c)) = (t.buf.as_ref(), t.cursor_column()) else { return vec![] };
    b.values_by_count(app.data_of(t), c)
}

/// A layout change: no rows change, only what is shown.
fn layout(app: &mut App, f: impl FnOnce(&mut Buffer)) {
    let Some(t) = app.cur_tab_mut() else { return };
    let Some(b) = t.buf.as_mut() else { return };
    f(b);
    t.widths_valid = false;
    let n = t.visible().len();
    t.col = t.col.min(n.saturating_sub(1));
    // Python rebuilds the table for a layout change and flashes its rows
    let rows = t.rows();
    if rows > 0 {
        t.flash(format!("Loaded {} rows", crate::app::commas(rows)));
    }
}

/// Set the sort and its header label.
pub fn set_sort(b: &mut Buffer, sort: Option<(String, bool)>) {
    for c in b.columns.iter_mut() {
        c.labels.retain(|l| l != SORT_ASC && l != SORT_DESC);
    }
    if let Some((name, desc)) = &sort {
        if let Some(i) = b.col_index(name) {
            b.columns[i].labels.push(if *desc { SORT_DESC } else { SORT_ASC }.into());
        }
    }
    b.sort = sort;
}

// ------------------------------------------------------------------- tabs

fn add_buffer(app: &mut App) {
    let pane = app.alloc_pane();
    let g = &app.groups[app.cur_group];
    // (in the group of an agent it is the input of the view in front, and
    // not the log)
    let own = app.streams[g.stream].own;
    let src = &g.tabs[if own { g.cur } else { 0 }];
    let (stream, start) = match &src.origin {
        Some(o) if own => (o.stream, o.parse.start),
        _ if own => (src.stream, src.parse.start),
        _ => (g.stream, src.parse.start),
    };
    let mut t = Tab::new_pub(pane, format!("buffer{pane}"), stream, start, src.parse.merged);
    t.forced = src.forced.clone();
    let g = &mut app.groups[app.cur_group];
    g.tabs.push(t);
    g.cur = g.tabs.len() - 1;
}

fn merge_buffers(app: &mut App) {
    let mut opts = vec![];
    for (gi, g) in app.groups.iter().enumerate() {
        for (ti, t) in g.tabs.iter().enumerate() {
            if gi == app.cur_group && ti == g.cur {
                continue;
            }
            opts.push((format!("📄 {} / buffer{}", g.name, t.pane_id), format!("{}:{}", g.id, t.pane_id)));
        }
    }
    if opts.is_empty() {
        app.notify("No other buffers to merge with", Severity::Warning);
        return;
    }
    app.open_select("merge_select", "Select buffer to merge with current", opts, None);
}

// ---------------------------------------------------------------- columns

fn jump_columns(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    let Some(b) = t.buf.as_ref() else { return };
    let opts = b.visible().iter().enumerate().map(|(k, &c)| (b.columns[c].name.clone(), k.to_string())).collect();
    app.open_select("column_jump_select", "Type a column to jump to", opts, None);
}

fn toggle_arrival(app: &mut App) {
    layout(app, |b| {
        let Some(ai) = b.col_index(buffer::ARRIVAL) else { return };
        if b.columns[ai].hidden {
            let n_pinned = b.columns.iter().filter(|c| c.pinned && !c.hidden).count();
            for c in b.columns.iter_mut() {
                if !c.pinned && c.render >= n_pinned && c.render != FAR_RIGHT {
                    c.render += 1;
                }
            }
            let a = &mut b.columns[ai];
            a.hidden = false;
            a.pinned = true;
            a.render = n_pinned;
        } else {
            let old = b.columns[ai].render;
            let a = &mut b.columns[ai];
            a.hidden = true;
            a.pinned = false;
            a.render = FAR_RIGHT;
            for c in b.columns.iter_mut() {
                if c.render > old && c.render != FAR_RIGHT {
                    c.render -= 1;
                }
            }
        }
    });
}

fn pin_column(app: &mut App) {
    let width = app.size.0 as usize;
    let Some(t) = app.cur_tab() else { return };
    if t.pager() {
        return;
    }
    let Some(ci) = t.cursor_column() else { return };
    let b = t.buf.as_ref().unwrap();
    if b.columns[ci].is_metadata() {
        return;
    }
    let w = |c: usize| t.widths.get(c).copied().unwrap_or(0) + 3;
    let pinned_w: usize = b.visible().iter().filter(|&&c| b.columns[c].pinned).map(|&c| w(c)).sum();
    if !b.columns[ci].pinned && pinned_w + w(ci) > width / 2 {
        app.notify("Cannot pin — pinned columns would exceed half the screen width", Severity::Warning);
        return;
    }
    let mut new_col = 0;
    layout(app, |b| {
        let vis = b.visible();
        let pos = vis.iter().position(|&c| c == ci).unwrap();
        let mut order: Vec<usize> = vis.clone();
        order.remove(pos);
        let n_pinned = order.iter().filter(|&&c| b.columns[c].pinned).count();
        let col = &mut b.columns[ci];
        if col.pinned {
            col.pinned = false;
            col.labels.retain(|l| l != PIN_LABEL);
        } else {
            col.pinned = true;
            col.labels.push(PIN_LABEL.into());
        }
        order.insert(n_pinned, ci);
        for (k, &c) in order.iter().enumerate() {
            b.columns[c].render = k;
        }
        new_col = n_pinned;
    });
    with_tab(app, |t| t.col = new_col);
}

fn hide_column(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    if t.pager() {
        return;
    }
    let Some(ci) = t.cursor_column() else { return };
    if t.buf.as_ref().unwrap().columns[ci].is_metadata() {
        return;
    }
    layout(app, |b| {
        let old = b.columns[ci].render;
        let c = &mut b.columns[ci];
        c.hidden = true;
        c.pinned = false;
        c.render = FAR_RIGHT;
        for c in b.columns.iter_mut() {
            if c.render > old && c.render != FAR_RIGHT {
                c.render -= 1;
            }
        }
    });
}

fn move_column(app: &mut App, dir: isize) {
    let Some(t) = app.cur_tab() else { return };
    let Some(ci) = t.cursor_column() else {
        app.notify("No column selected to move", Severity::Error);
        return;
    };
    let b = t.buf.as_ref().unwrap();
    if b.columns[ci].is_metadata() {
        return;
    }
    let vis = b.visible();
    let pos = t.col as isize + dir;
    if pos < 0 || pos as usize >= vis.len() {
        return;
    }
    let other = vis[pos as usize];
    if b.columns[other].pinned != b.columns[ci].pinned || b.columns[other].is_metadata() {
        return;
    }
    layout(app, |b| {
        let r = b.columns[ci].render;
        b.columns[ci].render = b.columns[other].render;
        b.columns[other].render = r;
    });
    with_tab(app, |t| t.col = pos as usize);
}

fn undo_columns(app: &mut App) {
    let Some(t) = app.cur_tab_mut() else { return };
    match t.column_history.pop() {
        None => app.notify("Nothing to undo", Severity::Info),
        Some(cols) => app.in_place(|t, _| {
            if let Some(b) = t.buf.as_mut() {
                b.columns = cols;
            }
        }),
    }
}

// --------------------------------------------------------------- analysis

fn sort(app: &mut App) {
    let Some(name) = cursor_name(app) else {
        app.notify("No column selected for sorting", Severity::Info);
        return;
    };
    app.in_place_as("Sorted", |t, _| {
        let b = t.buf.as_mut().unwrap();
        let next = match &b.sort {
            Some((s, false)) if *s == name => Some((name, true)),
            Some((s, true)) if *s == name => None,
            _ => Some((name, false)),
        };
        set_sort(b, next);
    });
}

fn aggregations(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    let (Some(b), Some(c)) = (t.buf.as_ref(), t.cursor_column()) else {
        app.notify("No column selected", Severity::Info);
        return;
    };
    let d = app.data_of(t);
    let col = &b.columns[c];
    match crate::stats::column_aggregations(b, d, c) {
        None => app.notify(format!("No data in column '{}'", col.name), Severity::Warning),
        Some(r) => {
            let msg = format!("[bold]{}[/bold]: {r}", col.name);
            app.notify_for(msg, Severity::Info, 10.0)
        }
    }
}

fn mark_unique(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    let (Some(b), Some(c)) = (t.buf.as_ref(), t.cursor_column()) else {
        app.notify("No column selected to mark as unique", Severity::Info);
        return;
    };
    let col = &b.columns[c];
    if col.header() == COUNT {
        app.notify("Cannot mark 'count' column as unique", Severity::Error);
        return;
    }
    if matches!(col.src, Src::Aggregate(_)) {
        app.notify(format!("Cannot group by '{}': it is worked out from the groups", col.name), Severity::Error);
        return;
    }
    let name = col.name.clone();
    let adding = !b.unique.contains(&name);
    let tab = format!("{}u:{name}", if adding { "+" } else { "-" });
    let n2 = name.clone();
    if app.derive_tab(&tab, "Pivoted", move |b, _| {
        toggle_unique(b, &n2);
        Ok(())
    }) {
        // the cursor goes to the key column
        with_tab(app, |t| {
            if let Some(b) = &t.buf {
                if let Some(k) = b.visible().iter().position(|&c| b.columns[c].name == name) {
                    t.col = k;
                }
            }
        });
    }
}

/// `handle_mark_unique` with the sort by count that goes with a first key.
pub fn toggle_unique(b: &mut Buffer, name: &str) {
    let first = b.unique.is_empty();
    b.toggle_unique(name);
    if first && !b.unique.is_empty() {
        set_sort(b, Some((COUNT.to_string(), true)));
    } else if b.unique.is_empty() {
        let s = b.sort.clone().filter(|(s, _)| b.col_index(s).is_some());
        set_sort(b, s);
    }
}

pub fn drill_down(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    let Some(b) = t.buf.as_ref() else { return };
    if b.unique.is_empty() || t.row >= b.len() {
        return;
    }
    let d = app.data_of(t);
    let mut parts = vec![];
    let mut filters = vec![];
    for k in &b.unique {
        let Some(c) = b.col_index(k) else { continue };
        let v = b.cell(d, t.row, c).into_owned();
        let pat = format!("(?-i:^{}\\Z)", py_re_escape(&v));
        match Filter::regex(Some(k.clone()), &pat, false) {
            Ok(f) => filters.push(f),
            Err(e) => {
                app.notify(format!("Invalid regex pattern: {e}"), Severity::Error);
                return;
            }
        }
        parts.push(format!("{k}={v}"));
    }
    let keys = b.unique.clone();
    let name = format!("+f:{}", parts.join(","));
    app.derive_tab(&name, "Filtered", move |b, _| {
        for k in keys.iter().rev() {
            toggle_unique(b, k);
        }
        b.filters.extend(filters);
        Ok(())
    });
}

// ---------------------------------------------------------------- filters

pub fn filter_label(f: &Filter) -> String {
    if let Some(e) = &f.expr {
        return format!("where {}", e.source);
    }
    let p = f.pattern.as_ref().map(|p| p.as_str().trim_start_matches("(?i)").to_string()).unwrap_or_default();
    format!("{}{}={}", if f.exclude { "!" } else { "" }, f.column.as_deref().unwrap_or("any"), p)
}

/// `_perform_filter`.
pub fn perform_filter(app: &mut App, value: &str, column: Option<String>, exclude: bool) {
    let Some(t) = app.cur_tab() else { return };
    let Some(b) = t.buf.as_ref() else { return };
    if let Some(c) = &column {
        if !value.is_empty() {
            if let Some(ci) = b.col_index(c) {
                if crate::app::per_group(&b.columns[ci]) {
                    app.notify(
                        format!(
                            "Cannot filter on '{c}': it is worked out per group, after the rows are filtered. Sort by it instead."
                        ),
                        Severity::Error,
                    );
                    return;
                }
            }
        }
    }
    let filter = if value.is_empty() {
        None
    } else {
        match Filter::regex(column.clone(), value, exclude) {
            Ok(f) => Some(f),
            Err(_) => {
                app.notify("Invalid regex pattern", Severity::Error);
                return;
            }
        }
    };
    let p = if exclude { "!f" } else { "+f" };
    let name = if value.is_empty() {
        if b.filters.is_empty() {
            "-f".to_string()
        } else {
            format!("-f:{}", b.filters.iter().map(filter_label).collect::<Vec<_>>().join(","))
        }
    } else {
        match &column {
            None => format!("{p}:any={value}"),
            Some(c) => format!("{p}:{c}={value}"),
        }
    };
    let unkey = column.as_ref().filter(|c| b.unique.contains(c)).cloned();
    let uk = unkey.clone();
    let ok = app.derive_tab(&name, "Filtered", move |b, _| {
        match filter {
            None => b.filters.clear(),
            Some(f) => {
                if let Some(k) = &uk {
                    toggle_unique(b, k);
                }
                b.filters.push(f);
            }
        }
        Ok(())
    });
    if ok {
        if let Some(k) = unkey {
            app.notify(format!("Removed unique column: {k}, to allow filtering."), Severity::Info);
        }
    }
}

fn time_window_prompt(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    let Some(b) = t.buf.as_ref() else { return };
    let dt: Vec<String> =
        b.columns.iter().filter(|c| crate::app::is_datetime(c) && !c.hidden).map(|c| c.name.clone()).collect();
    let hint = dt.first().map(|c| format!(" — use '{c} 5m' to filter by column")).unwrap_or_default();
    let fmt = format_window(b.window.as_ref());
    let title = format!("Enter time window — e.g. 5m, 1h, 30s — append + for rolling{hint} (current: {fmt})");
    let opts = suggest::time_window_options(&dt);
    app.open_prompt_with("time_window_input", title, None, Some(Box::new(suggest::TimeWindowProvider::new(opts, dt))));
}

/// `_format_window`.
pub fn format_window(w: Option<&buffer::Window>) -> String {
    w.map_or_else(|| "off".into(), |w| crate::recipe::format_window(w.seconds, w.rolling))
}

pub fn apply_time_window(app: &mut App, value: &str) {
    if let Some((col, fmt)) = value.split_once(" -> ") {
        let (col, fmt) = (col.trim().to_string(), fmt.trim().to_string());
        if fmt.is_empty() {
            app.notify("No target format specified", Severity::Error);
            return;
        }
        let ok = app.cur_tab().and_then(|t| t.buf.as_ref()).and_then(|b| b.col_index(&col)).is_some_and(|i| {
            let b = app.cur_tab().unwrap().buf.as_ref().unwrap();
            crate::app::is_datetime(&b.columns[i])
        });
        if !ok {
            app.notify(format!("'{col}' is not a datetime column"), Severity::Error);
            return;
        }
        let name = format!("@{col}->{fmt}");
        app.derive_tab(&name, "Formatted", move |b, _| {
            let i = b.col_index(&col).unwrap();
            b.columns[i].display_fmt = Some(fmt);
            b.columns[i].invalidate();
            Ok(())
        });
        return;
    }
    let mut err = None;
    app.in_place(|t, _| {
        if let Some(b) = t.buf.as_mut() {
            if let Err(e) = b.set_window(value) {
                err = Some(e);
            }
        }
    });
    if let Some(e) = err {
        app.notify(e, Severity::Error);
    }
}

// ----------------------------------------------------------------- search

pub fn perform_search(app: &mut App, value: &str) {
    // Python rebuilds the table for a search and flashes "Searched N rows"
    let searched = |t: &mut crate::app::Tab| {
        let rows = t.rows();
        if rows > 0 {
            t.flash(format!("Searched {} rows", crate::app::commas(rows)));
        }
    };
    if value.is_empty() {
        with_tab(app, |t| {
            t.search = None;
            searched(t);
        });
        return;
    }
    let re = match fancy_regex::Regex::new(&format!("(?i){}", py_regex(value))) {
        Ok(r) => r,
        Err(_) => {
            app.notify("Invalid regex pattern", Severity::Error);
            return;
        }
    };
    let Some(t) = app.cur_tab() else { return };
    let Some(b) = t.buf.as_ref() else { return };
    let d = app.data_of(t);
    let s = Search::new(value, re, b, d);
    with_tab(app, |t| {
        t.search = Some(s);
        searched(t);
    });
    // no matches: the status bar says so (0 / 0); only n and p raise a toast
    if app.cur_tab().and_then(|t| t.search.as_ref()).is_some_and(|s| !s.matches.is_empty()) {
        navigate_search(app, 1);
    }
}

/// Matches in the shown cells, pinned columns left out (as Python's
/// `fixed_columns`).
pub fn find_matches(b: &Buffer, d: &Data, re: &fancy_regex::Regex) -> Vec<(usize, usize)> {
    find_matches_from(b, d, re, 0)
}

/// Experiment: how a search for plain text finds its rows.  0: the pattern
/// is tried on every cell.  1: on each line first, and on the cells of a
/// line that has it.  2: on the whole text in one pass, then on the cells
/// of the lines it was found in.
pub static SEARCH_MODE: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(2);

/// `re` as a pattern to look for in a line, when it is plain text: a cell
/// that is a piece of its line then has it only if the line does.
fn plain_text(re: &fancy_regex::Regex) -> Option<regex::Regex> {
    let text = re.as_str().strip_prefix("(?i)")?;
    if text.is_empty() || regex::escape(text) != text {
        return None;
    }
    regex::Regex::new(re.as_str()).ok()
}

pub fn find_matches_from(b: &Buffer, d: &Data, re: &fancy_regex::Regex, from: usize) -> Vec<(usize, usize)> {
    find_matches_by(b, d, re, from, SEARCH_MODE.load(std::sync::atomic::Ordering::Relaxed))
}

/// `find_matches_from`, looking in the way `mode` names (`SEARCH_MODE`).
pub fn find_matches_by(b: &Buffer, d: &Data, re: &fancy_regex::Regex, from: usize, mode: u8) -> Vec<(usize, usize)> {
    let vis = b.visible();
    let fixed = vis.iter().take_while(|&&c| b.columns[c].pinned).count();
    let from = from.min(b.len());
    if mode > 0 && b.view.groups.is_none() && from < b.len()
        && let Some(line_re) = plain_text(re)
    {
        let t = &d.tables[b.table];
        // the table cell a column shows as it is in the line, if it does
        let of_line: Vec<Option<usize>> = vis.iter().map(|&c| b.columns[c].of_table()).collect();
        let pool = t.has_pool();
        let bits = (mode == 2).then(|| {
            let first = b.view.order[from..].iter().map(|&o| t.row_line[o as usize]).min().unwrap_or(0);
            d.lines.lines_matching(&line_re, first as usize)
        });
        // The rows to look at, found in the order of the table: a view
        // that is sorted names its rows in any order, and to ask each for
        // its line there is to wait on memory for every row.  (where a
        // column is not a piece of the line, every row is looked at)
        let rows = t.rows();
        let shown_of_line = of_line[fixed..].iter().all(|c| c.is_some());
        let wanted: Option<Vec<u64>> = bits.as_ref().filter(|_| shown_of_line && b.len() - from >= rows / 8).map(|bits| {
            let mut wanted = vec![0u64; rows.div_ceil(64)];
            wanted.par_iter_mut().enumerate().with_min_len(512).for_each(|(w, word)| {
                for o in w * 64..(w * 64 + 64).min(rows) {
                    let l = t.row_line[o] as usize;
                    if bits[l / 64] >> (l % 64) & 1 == 1 || (pool && of_line[fixed..].iter().any(|tc| t.pooled(o, tc.unwrap()))) {
                        *word |= 1 << (o % 64);
                    }
                }
            });
            wanted
        });
        return (from..b.len())
            .into_par_iter()
            .with_min_len(4096)
            .filter(|&i| {
                let o = b.view.order[i] as usize;
                wanted.as_ref().is_none_or(|w| w[o / 64] >> (o % 64) & 1 == 1)
            })
            .flat_map_iter(|i| {
                let o = b.view.order[i] as usize;
                let l = t.row_line[o] as usize;
                let hit = match &bits {
                    Some(bits) => bits[l / 64] >> (l % 64) & 1 == 1,
                    None => line_re.is_match(d.lines.get(l)),
                };
                let mut out = vec![];
                for (k, &c) in vis.iter().enumerate().skip(fixed) {
                    let look = match of_line[k] {
                        Some(tc) => hit || (pool && t.pooled(o, tc)),
                        None => true,
                    };
                    if look && re.is_match(b.cell(d, i, c).as_ref()).unwrap_or(false) {
                        out.push((i, k));
                    }
                }
                out
            })
            .collect();
    }
    (from.min(b.len())..b.len())
        .into_par_iter()
        .with_min_len(4096)
        .flat_map_iter(|i| {
            vis.iter()
                .enumerate()
                .filter(|(k, c)| *k >= fixed && re.is_match(b.cell(d, i, **c).as_ref()).unwrap_or(false))
                .map(|(k, _)| (i, k))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn navigate_search(app: &mut App, dir: isize) {
    let (gi, ti) = (app.cur_group, app.groups[app.cur_group].cur);
    if let Some(t) = app.groups[gi].tabs.get_mut(ti) {
        t.refresh_search(&app.streams[t.stream].data, true);
    }
    let Some(t) = app.cur_tab_mut() else { return };
    let Some(s) = t.search.as_mut() else {
        app.notify("No search results.", Severity::Warning);
        return;
    };
    let n = s.matches.len() as isize;
    if n == 0 {
        app.notify("No search results.", Severity::Warning);
        return;
    }
    let cur = s.idx.map_or(-1, |i| i as isize);
    let i = ((cur + dir + n) % n) as usize;
    s.idx = Some(i);
    let (r, c) = s.matches[i];
    t.row = r;
    t.col = c;
}

fn add_highlight(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    if t.search.is_none() {
        if t.highlights.is_empty() {
            app.notify("Search first with /, then press + to pin as highlight", Severity::Info);
        } else {
            let n = t.highlights.len();
            app.open_select("highlight_clear_confirm", format!("Clear all {n} highlight(s)?"), yes_no(), None);
        }
        return;
    }
    let opts = HIGHLIGHT_COLORS.iter().map(|(n, h)| (format!("[{h}]{n} ███"), h.to_string())).collect();
    app.open_select("highlight_color_select", "Pick a highlight color", opts, None);
}

fn navigate_highlight(app: &mut App) {
    let Some(t) = app.cur_tab() else { return };
    if t.highlights.is_empty() {
        app.notify("No highlights pinned. Search with / then pin with +", Severity::Info);
        return;
    }
    let d = app.data_of(t);
    let b = t.buf.as_ref();
    let mut opts = vec![];
    for (i, h) in t.highlights.iter().enumerate() {
        if i > 0 {
            opts.push(("────".into(), "separator".into()));
        }
        let color = &h.color;
        let count = match (b, h.regex()) {
            (Some(b), Some(re)) => find_matches(b, d, &re).len(),
            _ => 0,
        };
        let text = format!("[{color}]{}[/{color}]", crate::markup::escape(&h.label()));
        opts.push((format!("🔍 Navigate {text} ({count})"), format!("nav:{i}")));
        opts.push((format!("🎨 Recolor {text}"), format!("recolor:{i}")));
        opts.push((format!("🗑  Delete {text}"), format!("delete:{i}")));
    }
    app.open_select(
        "highlight_navigate_select",
        "Select a highlight to navigate (n/p), recolor, or remove",
        opts,
        None,
    );
}

fn yes_no() -> Vec<(String, String)> {
    vec![("Yes".into(), "yes".into()), ("No".into(), "no".into())]
}

// ------------------------------------------------------- cells to columns

fn json_header(app: &mut App) {
    let Some(v) = app.cell_at_cursor() else { return };
    let parsed: serde_json::Value = match serde_json::from_str(&v) {
        Ok(p) => p,
        Err(e) => {
            app.notify(format!("Error parsing JSON: {e}"), Severity::Error);
            return;
        }
    };
    if !(parsed.is_object() || parsed.is_array()) {
        app.notify("Cell does not contain a JSON object.", Severity::Error);
        return;
    }
    let mut opts = vec![];
    collect_paths(&parsed, String::new(), &mut opts);
    app.open_select("json_header_select", "Select a JSON key to add as a column", opts, None);
}

fn collect_paths(v: &serde_json::Value, prefix: String, out: &mut Vec<(String, String)>) {
    let kids: Vec<(String, &serde_json::Value)> = match v {
        serde_json::Value::Object(m) => m.iter().map(|(k, v)| (k.clone(), v)).collect(),
        serde_json::Value::Array(a) => a.iter().enumerate().map(|(i, v)| (i.to_string(), v)).collect(),
        _ => return,
    };
    for (k, child) in kids {
        let path = if prefix.is_empty() { k } else { format!("{prefix}.{k}") };
        let dump = serde_json::to_string(child).unwrap_or_default();
        out.push((format!("[bold]{}[/bold] - {}", crate::markup::escape(&path), crate::markup::escape(&dump)), path.clone()));
        collect_paths(child, path, out);
    }
}

fn add_derived_columns(app: &mut App, cols: Vec<(String, Derive)>) -> Result<Vec<String>, String> {
    let Some(t) = app.cur_tab() else { return Err("no tab".into()) };
    if t.cursor_column().is_none() {
        return Err("No column selected for delimiting".into());
    }
    let saved = t.buf.as_ref().unwrap().columns.clone();
    let mut added = Ok(vec![]);
    app.in_place(|t, _| {
        t.column_history.push(saved);
        added = insert_derived(t, cols);
    });
    added
}

/// Put derived columns after the others and the cursor on the first, up to
/// one that cannot be added.  Their cells are left to be worked out.
pub fn insert_derived(t: &mut Tab, cols: Vec<(String, Derive)>) -> Result<Vec<String>, String> {
    let mut names = vec![];
    let mut err = None;
    let mut first = None;
    let b = t.buf.as_mut().unwrap();
    // new columns go at the end, before the arrival column (as Python does)
    let mut at = b.columns.iter().map(|c| c.render).filter(|&r| r != FAR_RIGHT).max().map_or(0, |r| r + 1);
    for (name, der) in cols {
        match b.add_derived(&name, der, at) {
            Ok(i) => {
                names.push(b.columns[i].name.clone());
                first.get_or_insert(at);
            }
            Err(e) => {
                err = Some(e);
                break;
            }
        }
        at += 1;
    }
    if let Some(f) = first {
        t.col = b.visible().iter().position(|&c| b.columns[c].render == f).unwrap_or(t.col);
        t.show_from_cursor = true;
    }
    match err {
        Some(e) => Err(e),
        None => Ok(names),
    }
}

pub fn apply_json_header(app: &mut App, path: &str) {
    let Some(col) = cursor_name(app) else {
        app.notify("No column selected to add JSON key to", Severity::Error);
        return;
    };
    let der = Derive::Json { column: col.clone(), path: path.split('.').map(str::to_string).collect() };
    if let Err(e) = add_derived_columns(app, vec![(format!("{col}.{path}"), der)]) {
        app.notify(e, Severity::Error);
    }
}

/// The columns a split makes, and for a plain delimiter the parts of the
/// cell under the cursor.
type Split = (Vec<(String, Derive)>, Vec<String>);

const NO_COLUMN: &str = "No column selected for delimiting";

/// The columns `v`, as typed at the `d` prompt, would add.
pub fn column_split(app: &App, v: &str) -> Result<Vec<(String, Derive)>, String> {
    match crate::logformats::by_name(v.trim()) {
        Some(f) => format_split(app, &f),
        None => delimiter_split(app, v).map(|s| s.0),
    }
}

/// The columns a log format makes of the cursor column. Values it does not
/// match keep their own column and leave the new ones empty.
fn format_split(app: &App, f: &crate::logformats::LogFormat) -> Result<Vec<(String, Derive)>, String> {
    let col = cursor_name(app).ok_or(NO_COLUMN)?;
    // a format matches from the start of the value, as it does for lines
    let pattern = format!("^(?:{})", f.pattern);
    let re = fancy_regex::Regex::new(&crate::delimiter::to_rust_regex(&pattern)).map_err(|e| format!("Regex error: {e}"))?;
    let re = Arc::new(re);
    let b = app.cur_tab().unwrap().buf.as_ref().unwrap();
    let mut cols: Vec<(String, Derive)> = vec![];
    for (i, n) in re.capture_names().enumerate().skip(1) {
        let mut name = n.map_or_else(|| format!("{col}-{i}"), str::to_string);
        let taken = |n: &str| b.col_index(n).is_some() || cols.iter().any(|c| c.0 == n);
        if taken(&name) {
            name = format!("{col}.{name}");
        }
        let (base, mut k) = (name.clone(), 2);
        while taken(&name) {
            name = format!("{base}_{k}");
            k += 1;
        }
        cols.push((name, Derive::Regex { column: col.clone(), re: re.clone(), group: i, pattern: pattern.clone() }));
    }
    Ok(cols)
}

fn apply_column_format(app: &mut App, f: &crate::logformats::LogFormat) {
    let col = cursor_name(app).unwrap_or_default();
    let matches = crate::layout::matches_column(app, f);
    let cols = format_split(app, f);
    let n = cols.as_ref().map_or(0, |c| c.len());
    match cols.and_then(|c| add_derived_columns(app, c)) {
        Err(e) => app.notify(e, Severity::Error),
        Ok(_) if !matches => {
            app.notify(format!("\"{}\" matched none of the values looked at in \"{col}\"", f.name), Severity::Warning)
        }
        Ok(_) => app.notify(format!("Split \"{col}\" as {} → {n} columns", f.name), Severity::Info),
    }
}

/// The keys of the JSON objects among `values`, in the order first met; or
/// of an array, its indexes, for the longest. `None` if there are neither.
pub fn json_keys(values: &[&str]) -> Option<Vec<String>> {
    let mut keys: Vec<String> = vec![];
    let mut longest = 0;
    for v in values.iter().filter(|v| v.trim_start().starts_with(['{', '['])) {
        match serde_json::from_str::<serde_json::Value>(v) {
            Ok(serde_json::Value::Object(m)) => {
                for k in m.keys() {
                    if !keys.contains(k) {
                        keys.push(k.clone());
                    }
                }
            }
            Ok(serde_json::Value::Array(a)) => longest = longest.max(a.len()),
            _ => {}
        }
    }
    if keys.is_empty() && longest > 0 {
        keys = (0..longest).map(|i| i.to_string()).collect();
    }
    (!keys.is_empty()).then_some(keys)
}

/// The cell under the cursor, then values from the rest of its column: the
/// keys of a `json` or `kv` split are those of all of them.
fn split_values(app: &App) -> Vec<String> {
    let mut values = vec![app.cell_at_cursor().unwrap_or_default()];
    if let Some(t) = app.cur_tab() {
        if let Some(c) = t.cursor_column() {
            values.extend(crate::layout::column_sample(t, app.data_of(t), c));
        }
    }
    values
}

fn delimiter_split(app: &App, v: &str) -> Result<Split, String> {
    let col = cursor_name(app).ok_or(NO_COLUMN)?;
    let cell = app.cell_at_cursor().unwrap_or_default();
    let mut literal: Vec<String> = vec![];
    let cols: Vec<(String, Derive)> = if v == "json" {
        let values = split_values(app);
        let values: Vec<&str> = values.iter().map(|s| s.as_str()).collect();
        let keys = json_keys(&values).ok_or("The column holds no JSON object or array")?;
        keys.into_iter()
            .map(|k| (format!("{col}.{k}"), Derive::Json { column: col.clone(), path: vec![k] }))
            .collect()
    } else if v == "kv" {
        let values = split_values(app);
        let keys = crate::buffer::kv_keys(values.iter().map(|s| s.as_str()));
        if keys.len() < 2 {
            return Err("The column holds no key=value pairs".into());
        }
        keys.into_iter().map(|k| (k.clone(), Derive::Kv { column: col.clone(), key: k })).collect()
    } else if let Some(re) = regex_with_groups(v) {
        let re = re.map_err(|e| format!("Regex error: {e}"))?;
        let names: Vec<Option<String>> = re.capture_names().skip(1).map(|n| n.map(str::to_string)).collect();
        let re = Arc::new(re);
        names
            .into_iter()
            .enumerate()
            .map(|(i, n)| {
                (n.unwrap_or_else(|| format!("{col}-{}", i + 1)), Derive::Regex { column: col.clone(), re: re.clone(), group: i + 1, pattern: v.to_string() })
            })
            .collect()
    } else {
        let d = crate::ingest::parse_delimiter_input(v).map_err(|e| format!("Error splitting cell: {e}"))?;
        let sp = Splitter::new(d);
        let parts = sp.split(&cell).map_or(0, |p| p.len());
        if parts < 2 {
            return Err("Delimiter did not split cell into multiple parts".into());
        }
        literal = sp.split(&cell).map(|p| p.into_iter().map(|c| c.to_string()).collect()).unwrap_or_default();
        let sp = Arc::new(sp);
        (0..parts)
            .map(|i| (format!("{col}-{}", i + 1), Derive::Split { column: col.clone(), splitter: sp.clone(), index: i }))
            .collect()
    };
    Ok((cols, literal))
}

pub fn apply_column_delimiter(app: &mut App, v: &str) {
    let col = cursor_name(app).unwrap_or_default();
    let (cols, literal) = match delimiter_split(app, v) {
        Ok(s) => s,
        Err(e) => {
            app.notify(e, Severity::Error);
            return;
        }
    };
    match add_derived_columns(app, cols) {
        Err(e) => app.notify(e, Severity::Error),
        Ok(names) => {
            let d = match v {
                "\t" | "\\t" => "'\\t'".to_string(),
                " " | "space" => "' '".to_string(),
                "  " | "space+" => "'  '".to_string(),
                _ => format!("\"{v}\""),
            };
            if !literal.is_empty() {
                crate::screens::start_column_naming(app, names, literal, col, d);
                return;
            }
            let list = if names.len() <= 4 {
                names.join(", ")
            } else {
                format!("{}, {}, … ({} columns)", names[0], names[1], names.len())
            };
            app.notify(format!("Split \"{col}\" on {d} → {list}"), Severity::Info);
        }
    }
}

/// A regex that has capture groups, or None for a plain delimiter.
fn regex_with_groups(v: &str) -> Option<Result<fancy_regex::Regex, String>> {
    if matches!(v, "raw" | "json" | "\\t" | "\t" | "space" | "space+" | "kv") {
        return None;
    }
    match fancy_regex::Regex::new(&crate::delimiter::to_rust_regex(v)) {
        Ok(r) if r.captures_len() > 1 => Some(Ok(r)),
        Ok(_) => None,
        Err(e) => {
            if v.contains('(') {
                Some(Err(e.to_string()))
            } else {
                None
            }
        }
    }
}

// -------------------------------------------------------------- delimiter

pub fn switch_delimiter(app: &mut App, value: &str) {
    if !matches!(value, "raw" | "json" | "kv" | "\\t" | "\t" | "space" | "space+") {
        match fancy_regex::Regex::new(&crate::delimiter::to_rust_regex(value)) {
            Err(e) => {
                app.notify(format!("Invalid regex: {e}"), Severity::Error);
                return;
            }
            Ok(r) if r.captures_len() > 1 => {
                let named = r.capture_names().skip(1).filter(|n| n.is_some()).count();
                if named < r.captures_len() - 1 {
                    // the regex wizard names the rest; until then, number them
                    app.notify("Unnamed groups are named by number", Severity::Info);
                }
                let saved = crate::logformats::load_custom_formats().into_iter().find(|f| f.pattern == value);
                do_switch(app, value);
                if let Some(f) = &saved {
                    with_tab(app, |t| t.parse.name = Some(f.name.clone()));
                }
                if saved.is_none() && named > 0 {
                    app.open_prompt("save_log_format_input", "Enter name to save format or press <ESC> to skip", Some(value.into()));
                    if let Some(p) = app.prompt.as_mut() {
                        p.save_history = false;
                    }
                }
                return;
            }
            Ok(_) => {}
        }
    }
    do_switch(app, value);
}

pub fn do_switch(app: &mut App, value: &str) {
    let mut notes = ingest::Notes::default();
    let (gi, ti) = (app.cur_group, app.group().cur);
    crate::joined::prepare(app, gi, ti, value);
    let App { groups, streams, cur_group, .. } = app;
    let g = &mut groups[*cur_group];
    let t = &mut g.tabs[g.cur];
    let Some(b) = t.buf.as_ref() else { return };
    let had_filters = !b.filters.is_empty();
    let d = &mut streams[t.stream].data;
    if let Some(mut nb) = ingest::switch_delimiter(d, &mut t.parse, b, value, &mut notes) {
        d.catch_up();
        nb.rebuild(d);
        t.buf = Some(nb);
        t.widths_valid = false;
        // the choice stands, whatever the next lines look like
        t.redetect = None;
        t.examples.clear();
        t.row = 0;
        t.col = 0;
        t.search = None;
        let rows = t.rows();
        if rows > 0 {
            t.flash(format!("Loaded {} rows", crate::app::commas(rows)));
        }
        if had_filters {
            t.flash("Filters cleared — delimiter changed");
        }
    }
    app_notes(app, notes);
}

/// Read the first line as the header, or as a row with the columns
/// numbered, whatever was found of it.  The choice stays through a change
/// of delimiter.
pub fn set_header(app: &mut App, header: bool) {
    let Some(sp) = app.cur_tab().and_then(|t| t.parse.splitter.clone()) else { return };
    if ingest::headerless(&sp.delim) {
        let what = match sp.delim {
            Delimiter::Raw => "Raw lines have",
            Delimiter::Json => "JSON lines have",
            _ => "A log format or regex has",
        };
        app.notify(format!("{what} no header line: every line is a row"), Severity::Warning);
        return;
    }
    with_tab(app, |t| t.parse.header_given = Some(header));
    if sp.headless == header {
        do_switch(app, &crate::control::delimiter_value(&sp.delim));
    }
    let said = if header { "The first line is the header" } else { "The first line is a row: the columns are numbered" };
    app.notify(said, Severity::Info);
}

/// The other reading of the first line from the one it has now.
fn toggle_header(app: &mut App) {
    let Some(row) = app.cur_tab().and_then(|t| t.parse.splitter.as_ref()).map(|sp| sp.headless) else { return };
    set_header(app, row);
}

fn app_notes(app: &mut App, n: ingest::Notes) {
    for m in n.info {
        app.notify(m, Severity::Info);
    }
    for m in n.warnings {
        app.notify(m, Severity::Warning);
    }
    for m in n.errors {
        app.notify(m, Severity::Error);
    }
    if let Some(f) = n.flash {
        with_tab(app, |t| t.flash(f));
    }
}

/// Ask for a name to save a guessed format under; its columns come next.
pub fn offer_save(app: &mut App, pattern: &str) {
    app.open_prompt("save_auto_format_input", "Enter name to save format or press <ESC> to skip", Some(pattern.into()));
    if let Some(p) = app.prompt.as_mut() {
        p.save_history = false;
    }
}

pub fn apply_log_format(app: &mut App, name: &str, pattern: &str) {
    if name == crate::logformats::AUTO_DETECTED {
        switch_delimiter(app, pattern);
        if app.prompt.as_ref().is_some_and(|p| p.id == "save_log_format_input") {
            offer_save(app, pattern);
        }
        return;
    }
    do_switch(app, pattern);
    with_tab(app, |t| t.parse.name = Some(name.to_string()));
    app.notify(format!("Log format: {name}"), Severity::Info);
}

// ------------------------------------------------------------------ output

fn copy(app: &mut App) {
    match app.cell_at_cursor() {
        None => app.notify("Cannot get cell value.", Severity::Error),
        Some(v) => {
            crate::ui::copy_to_clipboard(&v);
            app.notify("Cell contents copied to clipboard.", Severity::Info);
        }
    }
}

// ---------------------------------------------------------------- unparsed

fn view_unparsed(app: &mut App) {
    let g = &app.groups[app.cur_group];
    let si = g.tabs[g.cur].stream;
    let d = &app.streams[si].data;
    let on_lines = || g.tabs.iter().filter(|t| t.stream == si);
    let start = on_lines().next().unwrap().parse.start;
    let mut shown = vec![false; d.lines.len()];
    for t in on_lines() {
        let (Some(b), Some(h)) = (t.buf.as_ref(), t.parse.header) else {
            if let Some(b) = t.buf.as_ref() {
                mark_shown(b, d, 0, &mut shown);
            }
            continue;
        };
        shown[h as usize] = true;
        mark_shown(b, d, 0, &mut shown);
    }
    let plan: Vec<u32> = (start..d.lines.len()).filter(|&i| !shown[i]).map(|i| i as u32).collect();
    if plan.is_empty() {
        app.notify("All logs are being shown.", Severity::Info);
        return;
    }
    // `init_as_unparsed`: the left-out lines may share a format of their
    // own; infer it, falling back to raw
    let lines: Vec<&str> = plan.iter().map(|&i| d.lines.get(i as usize)).collect();
    let delim = crate::delimiter::infer_delimiter(&ingest::sample_lines(&lines, 15));
    let (sp, names, plan) = if matches!(delim, Delimiter::Raw) {
        (Splitter::new(Delimiter::Raw), vec!["log".to_string()], plan)
    } else {
        let sp = Splitter::new(delim);
        let names = ingest::first_line_columns(&sp, lines[0]);
        let plan = if ingest::headerless(&sp.delim) { plan } else { plan[1..].to_vec() };
        (ingest::data_splitter(sp, names.len()), names, plan)
    };
    let idx = g.cur;
    let pane = app.alloc_pane();
    let g = &app.groups[app.cur_group];
    let src = &g.tabs[idx];
    let mut t = Tab::new_pub(pane, format!("{}~unparsed", idx + 1), si, start, src.parse.merged);
    let d = &mut app.streams[si].data;
    let sources: Vec<usize> = g.tabs.iter().filter(|t| t.stream == si).map(|t| t.pane_id).collect();
    let mut table = crate::store::Table::with_plan(sp.clone(), names.len(), plan, usize::MAX);
    table.follow = false;
    d.tables.push(table);
    let ti = d.tables.len() - 1;
    d.catch_up();
    let mut b = Buffer::new(ti, buffer::make_columns(&names));
    b.rebuild(d);
    let rows = b.len();
    if rows > 0 {
        t.flash(format!("Loaded {} rows", crate::app::commas(rows)));
    }
    t.parse.splitter = Some(sp);
    t.buf = Some(b);
    t.unparsed_of = Some((sources, d.lines.len()));
    t.parse.initial_load_done = true;
    t.fresh_since = Some(d.tables[ti].rows() as u32);
    let g = &mut app.groups[app.cur_group];
    g.tabs.push(t);
    g.cur = g.tabs.len() - 1;
}

/// `_make_shown_filter`: mark the lines from `from` on that `b` shows, the
/// lines its table parsed that pass its row filters (grouping aside).
pub fn mark_shown(b: &Buffer, d: &Data, from: usize, shown: &mut [bool]) {
    let t = &d.tables[b.table];
    // a table's rows follow its plan, which is in line order
    let r0 = t.row_line.partition_point(|&l| (l as usize) < from);
    for r in b.filter_rows(d, r0, t.rows()) {
        let l = t.row_line[r as usize] as usize;
        if l >= from {
            shown[l - from] = true;
        }
    }
}

// --------------------------------------------------- prompts and selects

pub fn prompt_cancelled(app: &mut App, p: Ask) {
    match p.id.as_str() {
        "regex_wizard_name_input" => app.wizard = None,
        "column_naming_input" => crate::screens::finish_naming(app),
        _ => {}
    }
}

pub fn prompt_submitted(app: &mut App, p: Ask, v: String) {
    let v_trim = v.trim().to_string();
    match p.id.as_str() {
        "rename_buffer_input" => {
            if v_trim.is_empty() {
                return;
            }
            let g = &mut app.groups[app.cur_group];
            let cur = g.cur;
            let t = &mut g.tabs[cur];
            t.name = if cur == 0 {
                let icon = crate::app::icon_of(&g.name);
                format!("{icon} {v_trim}").trim().to_string()
            } else {
                v_trim
            };
        }
        "rename_group_input" => {
            if !v_trim.is_empty() {
                app.groups[app.cur_group].name = v_trim;
            }
        }
        "open_file_input" => {
            if v_trim.is_empty() {
                return;
            }
            if let Err(e) = std::fs::metadata(&v_trim) {
                app.notify(format!("Error opening file: {e}"), Severity::Error);
                return;
            }
            let base = crate::app::basename(&v_trim);
            app.open_source(Source::File(v_trim.clone()), format!("📄 {base}"), &base);
        }
        "run_command_input" => {
            if v_trim.is_empty() {
                return;
            }
            app.open_source(Source::Command(v_trim.clone()), format!("⏵ {v_trim}"), &v_trim);
        }
        "column_filter_input" => filter_columns(app, &v_trim),
        "filter_input" | "exclude_filter_input" => {
            let Some(col) = cursor_name(app) else {
                app.notify("No column selected for filtering", Severity::Info);
                return;
            };
            perform_filter(app, &v, Some(col), p.id == "exclude_filter_input");
        }
        "filter_input_any" => perform_filter(app, &v, None, false),
        "exclude_filter_input_any" => perform_filter(app, &v, None, true),
        "time_window_input" => apply_time_window(app, &v_trim),
        "search_input" => perform_search(app, &v),
        "delimiter_input" => {
            if let Some(format) = p.input.value_of(&v) {
                return crate::layout::chosen(app, &format);
            }
            if app.cur_tab().is_some_and(|t| crate::layout::in_use(t, &v)) {
                return;
            }
            if !v.is_empty()
                && (matches!(v.as_str(), "raw" | "json" | "kv" | "\\t" | "space" | "space+")
                    || !crate::screens::maybe_start_wizard(app, &v, "delimiter"))
            {
                switch_delimiter(app, &v)
            }
        }
        "regex_wizard_name_input" => crate::screens::wizard_submitted(app, &v),
        "column_naming_input" => crate::screens::naming_submitted(app, &v),
        "save_auto_format_input" => {
            if !v_trim.is_empty() {
                crate::screens::start_format_naming(app, &v_trim, &p.ctx.unwrap_or_default());
            }
        }
        "save_log_format_input" => {
            if v_trim.is_empty() {
                return;
            }
            let pattern = p.ctx.unwrap_or_default();
            match crate::logformats::save_custom_format(&v_trim, &pattern) {
                Ok(()) => {
                    with_tab(app, |t| t.parse.name = Some(v_trim.clone()));
                    app.notify(format!("Saved log format: {v_trim}"), Severity::Info)
                }
                Err(e) => app.notify(format!("Failed to save: {e}"), Severity::Error),
            }
        }
        "column_delimiter_input" => {
            if let Some(f) = crate::logformats::by_name(&v_trim) {
                apply_column_format(app, &f)
            } else if !v.is_empty()
                && (matches!(v.as_str(), "json" | "kv" | "\\t" | "space" | "space+")
                    || !crate::screens::maybe_start_wizard(app, &v, "column_delimiter"))
            {
                apply_column_delimiter(app, &v)
            }
        }
        "write_to_file_input" => {
            if v_trim.is_empty() {
                return;
            }
            if v_trim == "-" {
                app.pipe_out = true;
                app.quit = true;
                return;
            }
            app.write_view(&v_trim, "Failed to write to file: ");
        }
        "caption_input" => {
            if !v_trim.is_empty() {
                app.show_caption(v_trim, 3.0);
            }
        }
        "exmode_input" => crate::exmode::submit(app, &v),
        id if id.starts_with("session_") || id.starts_with("view_") => crate::sessions::prompt_submitted(app, id, &v_trim, p.ctx),
        _ => {}
    }
}

pub fn select_cancelled(_app: &mut App, _s: Select) {}

pub fn select_chosen(app: &mut App, s: Select, v: String) {
    match s.id.as_str() {
        "column_jump_select" => {
            if let Ok(k) = v.parse::<usize>() {
                with_tab(app, |t| t.col = k);
            }
        }
        "theme_select" => apply_theme(app, &v),
        "keymap_select" => apply_keymap(app, &v),
        "memory_select" => app.memory_chosen(&v),
        "highlight_clear_confirm" => {
            if v == "yes" {
                with_tab(app, |t| t.highlights.clear());
                app.notify("Cleared all highlights", Severity::Info);
            }
        }
        "highlight_color_select" => {
            let Some(t) = app.cur_tab_mut() else { return };
            let Some(s) = t.search.as_ref() else { return };
            let pat = s.pattern.clone();
            if t.highlights.iter().any(|h| h.pattern == pat && h.column.is_none()) {
                app.notify(format!("{pat} is already highlighted — use - to recolor"), Severity::Info);
                return;
            }
            t.highlights.push(crate::app::Highlight::new(pat.clone(), v));
            t.search = None;
            let n = t.highlights.len();
            app.notify(format!("Pinned {pat} as highlight {n}"), Severity::Info);
        }
        "highlight_navigate_select" => {
            let Some((what, i)) = v.split_once(':') else { return };
            let Ok(i) = i.parse::<usize>() else { return };
            let Some(t) = app.cur_tab() else { return };
            let Some(h) = t.highlights.get(i).cloned() else { return };
            let (pat, color) = (h.pattern.clone(), h.color.clone());
            let label = format!("[{color}]{}[/{color}]", crate::markup::escape(&h.label()));
            match what {
                "nav" => {
                    perform_search(app, &pat);
                    app.notify(format!("Navigating {pat} — n/p to jump"), Severity::Info);
                }
                "recolor" => {
                    let opts = HIGHLIGHT_COLORS.iter().map(|(n, h)| (format!("[{h}]{n} ███"), h.to_string())).collect();
                    app.open_select("highlight_recolor_select", "Pick a new color", opts, Some(i.to_string()));
                }
                "delete" => {
                    app.open_select(
                        "highlight_delete_confirm",
                        format!("Remove {label} highlight?"),
                        yes_no(),
                        Some(i.to_string()),
                    );
                }
                _ => {}
            }
        }
        "highlight_recolor_select" => {
            let i: usize = s.ctx.and_then(|c| c.parse().ok()).unwrap_or(usize::MAX);
            let mut label = None;
            with_tab(app, |t| {
                if let Some(h) = t.highlights.get_mut(i) {
                    h.color = v.clone();
                    label = Some(format!("[{}]{}[/{}]", h.color, crate::markup::escape(&h.label()), h.color));
                }
            });
            if let Some(l) = label {
                app.notify(format!("Recolored {l}"), Severity::Info);
            }
        }
        "highlight_delete_confirm" => {
            if v != "yes" {
                return;
            }
            let i: usize = s.ctx.and_then(|c| c.parse().ok()).unwrap_or(usize::MAX);
            let mut label = None;
            with_tab(app, |t| {
                if i < t.highlights.len() {
                    let h = t.highlights.remove(i);
                    label = Some(format!("[{}]{}[/{}]", h.color, crate::markup::escape(&h.label()), h.color));
                }
            });
            if let Some(l) = label {
                app.notify(format!("Removed {l} highlight"), Severity::Info);
            }
        }
        "json_header_select" => apply_json_header(app, &v),
        "merge_select" => merge_with(app, &v),
        id if id.starts_with("session_") || id.starts_with("view_") => crate::sessions::select_chosen(app, id, &v, s.ctx),
        _ => {}
    }
}

pub fn apply_theme(app: &mut App, name: &str) {
    let themes = crate::config::all_themes();
    match themes.get(name) {
        None => app.notify(format!("Unknown theme: {name}"), Severity::Error),
        Some(t) => {
            app.theme = t.clone();
            app.config.theme = name.to_string();
            let _ = app.config.save();
            app.notify(format!("Theme: {name}"), Severity::Info);
            // every buffer rebuilds with the new colours
            for g in app.groups.iter_mut() {
                for t in g.tabs.iter_mut() {
                    let rows = t.rows();
                    if rows > 0 {
                        t.flash(format!("Loaded {} rows", crate::app::commas(rows)));
                    }
                }
            }
        }
    }
}

pub fn apply_keymap(app: &mut App, name: &str) {
    let maps = crate::config::all_keymaps();
    match maps.get(name) {
        None => app.notify(format!("Unknown keymap: {name}"), Severity::Error),
        Some(k) => {
            app.bindings = crate::keymap::Bindings::new(k);
            app.config.keymap = name.to_string();
            let _ = app.config.save();
            app.notify(format!("Keymap: {name}"), Severity::Info);
        }
    }
}

/// `C`: show the columns the terms name, in the terms' order.
pub fn filter_columns(app: &mut App, v: &str) {
    let Some(t) = app.cur_tab() else { return };
    let Some(b) = t.buf.as_ref() else { return };
    let mut cols = b.columns.clone();
    if v.eq_ignore_ascii_case("all") {
        let mut next = cols.iter().filter(|c| !c.hidden).map(|c| c.render).filter(|&r| r != FAR_RIGHT).max().map_or(0, |m| m + 1);
        for c in cols.iter_mut() {
            if (!c.is_metadata() || c.pinned) && c.hidden {
                c.hidden = false;
                c.render = next;
                next += 1;
            }
        }
    } else {
        let n_pinned = cols.iter().filter(|c| c.pinned && !c.hidden).count();
        ingest::apply_column_filter(&mut cols, v);
        for c in cols.iter_mut() {
            if !c.pinned && !c.hidden {
                c.render += n_pinned;
            }
        }
        if cols.iter().all(|c| c.hidden) {
            app.notify("At least one column must be visible.", Severity::Warning);
            for c in cols.iter_mut() {
                c.hidden = false;
            }
        }
    }
    layout(app, move |b| b.columns = cols);
}

/// `_on_merge_select` / `init_as_merged`: a "merged" tab in the current
/// group with both views' parsed rows, interleaved by arrival, a pinned
/// `_source` column naming each row's group, and the current view's columns.
fn merge_with(app: &mut App, v: &str) {
    let Some((gid, pane)) = v.split_once(':') else { return };
    let (Ok(gid), Ok(pane)) = (gid.parse::<usize>(), pane.parse::<usize>()) else { return };
    let target = app.groups.iter().enumerate().find_map(|(gi, g)| {
        (g.id == gid).then(|| g.tabs.iter().position(|t| t.pane_id == pane).map(|ti| (gi, ti))).flatten()
    });
    let Some((tgi, tti)) = target else {
        app.notify("Buffer not found", Severity::Error);
        return;
    };
    let cgi = app.cur_group;
    let cti = app.groups[cgi].cur;
    let gather = |app: &App, gi: usize, ti: usize, src: u16| -> Vec<(f64, u16, String)> {
        let t = &app.groups[gi].tabs[ti];
        let Some(b) = t.buf.as_ref() else { return vec![] };
        let d = &app.streams[t.stream].data;
        let tb = &d.tables[b.table];
        tb.row_line
            .iter()
            .map(|&l| (d.lines.arrival[l as usize], src, d.lines.get(l as usize).to_string()))
            .collect()
    };
    let cur = &app.groups[cgi].tabs[cti];
    if cur.buf.is_none() {
        return;
    }
    let header = {
        let d = &app.streams[cur.stream].data;
        // none in a table without one: its first line is among the rows
        let headed = !cur.parse.splitter.as_ref().is_some_and(|s| s.headless);
        cur.parse.header.filter(|_| headed).map(|h| d.lines.get(h as usize).to_string())
    };
    let mut state = crate::sessions::capture_tab(cur, &app.streams[cur.stream].data, true);
    state.filters.clear();
    state.sort_column = None;
    state.unique_column_names.clear();
    state.aggregates.clear();
    state.search_term = None;
    state.time_window = None;
    state.marks.clear();
    state.highlights.clear();
    state.cursor_row = 0;
    state.cursor_column = 0;
    let forced = state.delimiter.clone();
    let mut rows = gather(app, cgi, cti, 0);
    rows.extend(gather(app, tgi, tti, 1));
    rows.sort_by(|a, b| a.0.total_cmp(&b.0));
    let names = vec![app.groups[cgi].name.clone(), app.groups[tgi].name.clone()];

    let s = app.new_stream(true);
    let st = &mut app.streams[s];
    st.data.lines.sources = names;
    let first = rows.first().map(|r| r.0).unwrap_or_else(crate::input::now);
    if let Some(h) = &header {
        st.data.lines.push(h, first, 0);
    }
    for (at, src, text) in &rows {
        st.data.lines.push(text, *at, *src);
    }
    st.first_at = Some(first);
    st.done = true;
    let pane_id = app.next_pane;
    app.next_pane += 1;
    let mut t = crate::app::Tab::new_pub(pane_id, "merged".to_string(), s, 0, true);
    t.forced = forced;
    t.pending = Some(Box::new(state));
    let g = &mut app.groups[cgi];
    g.tabs.push(t);
    g.cur = g.tabs.len() - 1;
    let ti = g.cur;
    app.setup_tab(cgi, ti, crate::input::now());
    layout(app, |b| {
        let Some(si) = b.col_index(buffer::SOURCE) else { return };
        for c in b.columns.iter_mut() {
            if c.render != FAR_RIGHT {
                c.render += 1;
            }
        }
        let c = &mut b.columns[si];
        c.hidden = false;
        c.pinned = true;
        c.render = 0;
    });
    app.dirty = true;
}

#[allow(dead_code)]
fn _unused(_: Column) {
    let _ = UNIQUE_LABEL;
}
