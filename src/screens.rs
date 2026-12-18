//! Modal screens and menus: the help screen, the getting-started dialog,
//! the menu-bar dropdowns and right-click menus, and the regex and
//! column-naming wizards (keybindings.md §5.6, §6.2, §9, §10, §11).

use std::cell::Cell;

use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};
use ratatui::{
    Frame,
    layout::Rect,
    style::{Modifier, Style},
    text::{Line, Span},
    widgets::{Block, BorderType, Borders, Clear, Paragraph},
};
use unicode_width::UnicodeWidthStr;

use crate::app::{App, Severity};
use crate::ui::{Hits, color};

thread_local! {
    static MENU_RECT: Cell<Option<Rect>> = const { Cell::new(None) };
    static HELP_CLOSE: Cell<Option<Rect>> = const { Cell::new(None) };
    static HELP_MAX: Cell<usize> = const { Cell::new(0) };
    static GS_LINKS: std::cell::RefCell<Vec<(u16, u16, u16, &'static str)>> = const { std::cell::RefCell::new(Vec::new()) };
}

// ------------------------------------------------------------------ menus

/// An open context menu: a menu-bar dropdown or a right-click menu.
#[derive(Clone, Debug)]
pub struct Menu {
    pub items: Vec<(&'static str, &'static str)>,
    pub sel: usize,
    pub x: u16,
    pub y: u16,
    /// The menu-bar label this dropdown belongs to.
    pub bar: Option<&'static str>,
}

pub fn bar_items(name: &str) -> Vec<(&'static str, &'static str)> {
    match name {
        "File" => vec![
            ("Open file", "open_file"),
            ("New buffer", "add_buffer"),
            ("Rename buffer", "rename_buffer"),
            ("Merge buffers", "merge_buffers"),
            ("Rename group", "rename_group"),
            ("Write to file", "write_to_file"),
            ("Run command", "run_command"),
            ("Close buffer", "close_active_buffer"),
        ],
        "View" => vec![
            ("Show/hide columns", "filter_columns"),
            ("Jump to column", "jump_columns"),
            ("Toggle arrival timestamps", "toggle_arrival"),
            ("Toggle tail mode", "toggle_tail"),
            ("Column aggregations", "aggregations"),
            ("Row accounting", "row_accounting"),
            ("How this view was built", "view_recipe"),
            ("View excluded lines", "view_unparsed_logs"),
            ("Reset highlights", "reset_highlights"),
            ("Select theme", "select_theme"),
            ("Select keymap", "select_keymap"),
            ("Sessions", "session_menu"),
            ("Views", "view_menu"),
        ],
        "Data" => vec![
            ("Change delimiter", "delimiter"),
            ("Split column", "column_delimiter"),
            ("Undo column split", "undo_columns"),
            ("Extract JSON key", "json_header"),
            ("Auto-detect log format", "detect_log_format"),
            ("Ex mode", "exmode"),
            ("Time window", "time_window"),
        ],
        "Search" => vec![
            ("Search", "search"),
            ("Next match", "next_search"),
            ("Previous match", "previous_search"),
            ("Search to filter", "search_to_filter"),
            ("Filter column", "filter"),
            ("Exclude from column", "exclude_filter"),
            ("Filter all columns", "filter_any"),
            ("Add highlight", "add_highlight"),
            ("Navigate highlights", "navigate_highlight"),
        ],
        _ => vec![],
    }
}

/// The key hint for an action: the first default key (§12 quirk 2: menus
/// show the default keys whatever keymap is active).
fn hint(action: &str) -> String {
    let suffix = format!(".{action}");
    crate::keymap::DEFAULTS
        .iter()
        .find(|(id, _, _)| id.ends_with(&suffix))
        .and_then(|(_, keys, _)| keys.split(',').next())
        .map(|k| crate::keymap::display(k))
        .unwrap_or_default()
}

pub fn open_menu(app: &mut App, items: Vec<(&'static str, &'static str)>, x: u16, y: u16, bar: Option<&'static str>) {
    if items.is_empty() {
        return;
    }
    app.menu = Some(Menu { items, sel: 0, x, y, bar });
}

fn menu_size(m: &Menu) -> (u16, u16) {
    let ml = m.items.iter().map(|(l, _)| l.width()).max().unwrap_or(0);
    let mh = m.items.iter().map(|(_, a)| hint(a).width()).max().unwrap_or(0);
    let w = ml + if mh > 0 { 3 + mh } else { 0 };
    ((w + 6) as u16, (m.items.len() + 2) as u16)
}

fn menu_rect(m: &Menu, area: Rect) -> Rect {
    let (w, h) = menu_size(m);
    let w = w.min(area.width);
    let h = h.min(area.height);
    let y = if m.y + h > area.bottom() { m.y.saturating_sub(h) } else { m.y };
    let x = m.x.min(area.right().saturating_sub(w));
    Rect::new(x, y, w, h)
}

pub fn draw_menu(f: &mut Frame, app: &App, area: Rect) {
    let Some(m) = &app.menu else {
        MENU_RECT.with(|c| c.set(None));
        return;
    };
    let r = menu_rect(m, area);
    MENU_RECT.with(|c| c.set(Some(r)));
    f.render_widget(Clear, r);
    let block = Block::default()
        .borders(Borders::ALL)
        .border_type(BorderType::Thick)
        .border_style(Style::default().fg(color(app, "accent")));
    let inner = block.inner(r);
    f.render_widget(block, r);
    let ml = m.items.iter().map(|(l, _)| l.width()).max().unwrap_or(0);
    let mh = m.items.iter().map(|(_, a)| hint(a).width()).max().unwrap_or(0);
    let muted = Style::default().fg(color(app, "muted"));
    let lines: Vec<Line> = m
        .items
        .iter()
        .enumerate()
        .map(|(i, (label, action))| {
            let h = hint(action);
            let mut spans = vec![Span::raw(format!("  {label}{}", " ".repeat(ml - label.width())))];
            if mh > 0 {
                spans.push(Span::styled(format!("   {h:>mh$}"), muted));
            }
            spans.push(Span::raw("  "));
            let line = Line::from(spans);
            if i == m.sel { line.style(Style::default().add_modifier(Modifier::REVERSED)) } else { line }
        })
        .collect();
    f.render_widget(Paragraph::new(lines), inner);
}

/// Run a menu item's action.
pub fn choose(app: &mut App, action: &str) {
    app.menu = None;
    match action {
        "close_current_group" => app.close_group(),
        a => app.run(&format!("app.{a}")),
    }
}

/// Keys while a menu is open. Returns false for keys the menu lets through.
pub fn menu_key(app: &mut App, key: &str) -> bool {
    let Some(m) = app.menu.as_mut() else { return false };
    match key {
        "escape" => app.menu = None,
        "up" | "k" => m.sel = m.sel.saturating_sub(1),
        "down" | "j" => m.sel = (m.sel + 1).min(m.items.len() - 1),
        "enter" => {
            let a = m.items[m.sel].1;
            choose(app, a);
        }
        _ => return false,
    }
    true
}

/// The mouse while a menu is open. Returns true when the event is used.
pub fn menu_mouse(app: &mut App, m: &MouseEvent, hits: &Hits) -> bool {
    let Some(menu) = app.menu.as_mut() else { return false };
    let Some(r) = MENU_RECT.with(Cell::get) else { return false };
    let (x, y) = (m.column, m.row);
    let inside = x >= r.x && x < r.right() && y > r.y && y + 1 < r.bottom();
    let item = (y.saturating_sub(r.y + 1)) as usize;
    match m.kind {
        MouseEventKind::Moved => {
            if inside {
                menu.sel = item.min(menu.items.len() - 1);
            } else if y == 0 && menu.bar.is_some() {
                if let Some(&(x0, _, name)) = hits.menus.iter().find(|(a, b, _)| x >= *a && x < *b) {
                    if menu.bar != Some(name) {
                        open_menu(app, bar_items(name), x0, 1, Some(name));
                    }
                }
            }
            true
        }
        MouseEventKind::Down(MouseButton::Left) => {
            if inside {
                let a = menu.items[item.min(menu.items.len() - 1)].1;
                choose(app, a);
            } else {
                app.menu = None;
                // a click on another menu-bar label opens that one
                if y == 0 {
                    if let Some(&(x0, _, name)) = hits.menus.iter().find(|(a, b, _)| x >= *a && x < *b) {
                        open_menu(app, bar_items(name), x0, 1, Some(name));
                    }
                }
            }
            true
        }
        MouseEventKind::Down(_) => {
            if !inside {
                app.menu = None;
            }
            true
        }
        MouseEventKind::ScrollDown | MouseEventKind::ScrollUp => true,
        _ => false,
    }
}

/// A click on a menu-bar label.
pub fn bar_click(app: &mut App, hits: &Hits, x: u16) -> bool {
    if let Some(&(x0, _, name)) = hits.menus.iter().find(|(a, b, _)| x >= *a && x < *b) {
        open_menu(app, bar_items(name), x0, 1, Some(name));
        return true;
    }
    false
}

/// Right-click menus (§9.3).
pub fn right_click(app: &mut App, hits: &Hits, x: u16, y: u16) {
    if Some(y) == hits.group_row {
        if let Some(&(_, _, i)) = hits.groups.iter().find(|(a, b, _)| x >= *a && x < *b) {
            app.cur_group = i;
            open_menu(app, vec![("Rename group", "rename_group"), ("Close group", "close_current_group")], x, y + 1, None);
        }
        return;
    }
    if y == hits.tab_row {
        if hits.tabs.iter().any(|(a, b, _)| x >= *a && x < *b) {
            // acts on the current tab, not the clicked one (§12 quirk 3)
            open_menu(app, vec![("Rename buffer", "rename_buffer"), ("Close buffer", "close_active_buffer")], x, y + 1, None);
        }
        return;
    }
    let v = hits.view;
    if !(y >= v.y && y < v.bottom()) || app.cur_tab().is_none_or(|t| t.buf.is_none()) {
        return;
    }
    let raw = app.cur_tab().is_some_and(|t| t.raw());
    let line = (y - v.y) as usize;
    let col = hits.cols.iter().find(|(a, b, _)| x >= *a && x < *b).map(|c| c.2);
    let cell_items = vec![
        ("Copy cell", "copy"),
        ("Search cursor word", "search_cursor_word"),
        ("Filter by value", "filter_cursor_word"),
        ("Exclude value", "exclude_filter_cursor_word"),
        ("Add highlight", "add_highlight"),
        ("Sort column", "sort"),
    ];
    if !raw && line == 0 {
        let Some(k) = col else { return };
        let ncols = hits.cols.len();
        let Some(t) = app.cur_tab_mut() else { return };
        t.col = k;
        let total = t.visible().len();
        let mut items = vec![("Sort column", "sort"), ("Pin/unpin column", "pin_column"), ("Hide column", "hide_column")];
        if k > 0 {
            items.push(("Move left", "move_column_left"));
        }
        if k + 1 < total.max(ncols) {
            items.push(("Move right", "move_column_right"));
        }
        items.push(("Split column", "column_delimiter"));
        items.push(("Pivot", "mark_unique"));
        open_menu(app, items, x, y + 1, None);
        return;
    }
    let Some(t) = app.cur_tab_mut() else { return };
    let row = t.scroll_y + line - usize::from(!raw);
    if row >= t.rows() {
        return;
    }
    t.row = row;
    t.tailing = false;
    if let Some(k) = col {
        t.col = k;
    }
    let mut items = cell_items;
    if raw {
        items.pop();
    }
    open_menu(app, items, x, y + 1, None);
}

// ------------------------------------------------------------------- help

pub const HELP_TABS: [&str; 3] = ["Keybindings", "Ex Mode", "Config"];

/// The help tabs: "What's New" too when the CHANGELOG has this version.
fn help_tabs() -> Vec<&'static str> {
    let mut t = HELP_TABS.to_vec();
    if release_notes().is_some() {
        t.push("What's New");
    }
    t
}

fn release_notes() -> Option<&'static str> {
    static NOTES: std::sync::LazyLock<Option<String>> =
        std::sync::LazyLock::new(|| crate::config::release_notes(crate::app::VERSION));
    NOTES.as_deref()
}

/// The release notes' markdown as styled lines: headings in the accent
/// color, bullets as they are.
fn notes_lines(app: &App) -> Vec<Line<'static>> {
    let accent = color(app, "accent");
    release_notes()
        .unwrap_or("")
        .lines()
        .map(|l| match l.trim_start_matches('#') {
            h if h.len() < l.len() => {
                Line::styled(h.trim().to_string(), Style::default().fg(accent).add_modifier(Modifier::BOLD))
            }
            _ => Line::raw(l.replacen("- ", "• ", 1)),
        })
        .collect()
}

type Entry = (Option<&'static str>, &'static str, &'static str);

/// KEYBINDING_CATEGORIES (keybindings.md §10.1), verbatim.
pub const CATEGORIES: &[(&str, &[Entry])] = &[
    (
        "Buffers",
        &[
            (None, "1-9", "Switch to buffer"),
            (Some("app.show_tab_next"), "L", "Next buffer"),
            (Some("app.show_tab_previous"), "H", "Previous buffer"),
            (Some("app.close_active_buffer"), "q", "Close buffer or quit"),
            (Some("app.pipe_and_exit"), "Q", "Quit (pipe output if piped)"),
            (Some("app.add_buffer"), "N", "New buffer"),
            (Some("app.rename_buffer"), "r", "Rename buffer"),
            (Some("app.merge_buffers"), "M", "Merge with another buffer"),
        ],
    ),
    (
        "Groups",
        &[
            (Some("app.show_group_next"), "}", "Next group"),
            (Some("app.show_group_previous"), "{", "Previous group"),
            (Some("app.rename_group"), "R", "Rename group"),
            (Some("app.open_file"), "O", "Open file"),
        ],
    ),
    (
        "Navigation",
        &[
            (Some("table.cursor_left"), "h / b / B", "Left"),
            (Some("table.cursor_right"), "l / w", "Right"),
            (Some("table.cursor_down"), "j", "Down"),
            (Some("table.cursor_up"), "k", "Up"),
            (Some("table.scroll_to_beginning"), "0", "First column"),
            (Some("table.scroll_to_end"), "$", "Last column"),
            (Some("table.scroll_top"), "g", "First row"),
            (Some("table.scroll_bottom"), "G", "Last row"),
            (Some("table.page_up"), "ctrl+u", "Page up"),
            (Some("table.page_down"), "ctrl+d", "Page down"),
            (Some("buffer.jump_columns"), "c", "Jump to column"),
        ],
    ),
    (
        "Marks",
        &[
            (None, ":mark a-z", "Set mark at current row"),
            (None, "' + a-z", "Jump to mark"),
            (None, "''", "Jump to previous position"),
        ],
    ),
    (
        "Column Visibility",
        &[
            (Some("app.filter_columns"), "C", "Show/hide columns"),
            (Some("app.toggle_arrival"), "A", "Toggle arrival timestamps"),
            (Some("buffer.pin_column"), "m", "Pin/unpin column"),
            (Some("buffer.hide_column"), "X", "Hide column"),
            (Some("buffer.move_column_right"), ">", "Move column right"),
            (Some("buffer.move_column_left"), "<", "Move column left"),
        ],
    ),
    ("Pivoting", &[(Some("app.mark_unique"), "U", "Mark column as key"), (None, "enter", "Drill into pivot")]),
    (
        "Filtering",
        &[
            (Some("app.filter"), "f", "Filter column"),
            (Some("app.filter_cursor_word"), "F", "Filter by cursor word"),
            (Some("app.exclude_filter"), "e", "Exclude from column"),
            (Some("app.exclude_filter_cursor_word"), "E", "Exclude by cursor word"),
            (Some("app.filter_any"), "|", "Filter all columns"),
            (Some("app.search_to_filter"), "&", "Search to filter"),
            (Some("app.time_window"), "@", "Time window / timestamp conversion"),
        ],
    ),
    (
        "Searching & Highlighting",
        &[
            (Some("app.search"), "/", "Search"),
            (Some("buffer.search_cursor_word"), "*", "Search cursor word"),
            (Some("buffer.next_search"), "n", "Next match"),
            (Some("buffer.previous_search"), "p", "Previous match"),
            (Some("app.add_highlight"), "+", "Pin search as highlight (clears all if no search)"),
            (Some("app.navigate_highlight"), "-", "Navigate, recolor, or remove pinned highlights"),
        ],
    ),
    (
        "Sorting & Analysis",
        &[
            (Some("buffer.sort"), "s", "Sort column"),
            (Some("buffer.aggregations"), "a", "Column aggregations (count, sum, avg, min, max)"),
            (Some("buffer.row_accounting"), "=", "Row accounting (recount the view from its source)"),
            (Some("buffer.view_recipe"), "V", "Recipe (how this view was built, step by step)"),
            (Some("app.exmode"), ":", "Ex mode (s/, sort, filter, w, q, ...)"),
        ],
    ),
    ("Output", &[(Some("app.write_to_file"), "W", "Write to file"), (Some("buffer.copy"), "y", "Copy cell")]),
    ("Shell Commands", &[(Some("app.run_command"), "!", "Run shell command")]),
    (
        "Delimiter / File Parsing",
        &[
            (Some("app.delimiter"), "D", "Change delimiter"),
            (Some("app.column_delimiter"), "d", "Split column"),
            (Some("app.detect_log_format"), "P", "Auto-detect log format"),
        ],
    ),
    ("JSON", &[(Some("app.json_header"), "J", "Extract JSON key")]),
    ("Tail Mode", &[(Some("buffer.toggle_tail"), "t", "Toggle tail mode"), (Some("buffer.reset_highlights"), "x", "Reset highlights")]),
    ("Excluded Lines", &[(Some("buffer.view_unparsed_logs"), "~", "View excluded lines")]),
    ("Appearance", &[(Some("app.select_theme"), "T", "Select theme"), (Some("app.select_keymap"), "K", "Select keymap")]),
    (
        "Sessions & Views",
        &[(Some("app.session_menu"), "S", "Save, load, or delete sessions"), (Some("app.view_menu"), "v", "Save, load, or delete views")],
    ),
    ("Help", &[(Some("app.help"), "?", "Show help"), (Some("app.caption"), "#", "Show caption overlay")]),
];

/// The Ex Mode tab (§10.2): (command, alias, description).
pub const EX_ROWS: &[(&str, &str, &str)] = &[
    ("Substitution", "", ""),
    ("s/pat/rep/", "", "Substitute in current column"),
    ("s/pat/rep/g", "", "Substitute in all columns"),
    ("s/pat/rep/i", "", "Case-insensitive substitute"),
    ("s/pat/rep/gi", "", "All columns, case-insensitive"),
    ("", "", ""),
    ("Filtering & Sorting", "", ""),
    ("sort <col> [asc|desc]", "", "Sort by column name"),
    ("filter <col> <pat>", "f", "Filter column by pattern"),
    ("exclude <col> <pat>", "e", "Exclude matches from column"),
    ("where <condition>", "", "Filter by expression: latency > 500 && code != 200"),
    ("let <name> = <expr>", "add-column", "Add a computed column: secs = ms / 1000"),
    ("agg <fn>(<col>), ...", "aggregate", "Per-group sum, avg, min, max, distinct"),
    ("bucket <col> <size>", "", "Group into time buckets: bucket time 5m"),
    ("bucket _arrival <size>", "", "The same, by when each row was read"),
    ("clear", "reset", "Reset sort, search, and columns"),
    ("", "", ""),
    ("Columns", "", ""),
    ("cols <c1|c2|...>", "columns", "Show only named columns"),
    ("cols all", "", "Show all columns"),
    ("", "", ""),
    ("Navigation", "", ""),
    (":<number>", "", "Jump to line number"),
    (":<number>%", "", "Jump to percentage of file"),
    ("", "", ""),
    ("Files & Buffers", "", ""),
    ("w [path]", "write", "Write buffer to file (prompts if no path)"),
    ("recipe [path]", "", "Export this view for nless --replay"),
    ("o <path>", "open", "Open file in new group"),
    ("q", "quit", "Close buffer or quit"),
    ("q!", "quit!", "Pipe to stdout and exit"),
    ("", "", ""),
    ("Settings", "", ""),
    ("set theme <name>", "", "Switch theme"),
    ("set keymap <name>", "", "Switch keymap"),
    ("delim <d>", "delimiter", "Change delimiter"),
    ("", "", ""),
    ("Column Types", "", ""),
    ("type <col> <type>", "", "Set column type (numeric/date/string/auto)"),
    ("", "", ""),
    ("Other", "", ""),
    ("help", "", "Show this help screen"),
];

#[derive(Default, Clone, Debug)]
pub struct HelpState {
    pub scroll: usize,
    pub query: String,
    pub searching: bool,
    pub tab: usize,
}

/// `_resolve_key`: the active keymap's keys when it overrides the id,
/// the default text otherwise.
fn resolve_key(app: &App, id: Option<&str>, default: &str) -> String {
    let Some(id) = id else { return default.to_string() };
    let active = app.bindings.keys_of(id);
    let def: Vec<&str> = crate::keymap::DEFAULTS
        .iter()
        .find(|(i, _, _)| *i == id)
        .map(|(_, k, _)| k.split(',').collect())
        .unwrap_or_default();
    if active.is_empty() || active.iter().map(String::as_str).eq(def.iter().copied()) {
        default.to_string()
    } else {
        active.iter().map(|k| crate::keymap::display(k)).collect::<Vec<_>>().join(" / ")
    }
}

fn category_lines<'a>(app: &App, cats: &[(&'a str, Vec<&'a Entry>)]) -> Vec<Line<'static>> {
    let accent = Style::default().fg(color(app, "accent")).add_modifier(Modifier::BOLD);
    let hl = Style::default().fg(color(app, "highlight"));
    let mut out = vec![];
    for (i, (name, entries)) in cats.iter().enumerate() {
        if i > 0 {
            out.push(Line::raw(""));
        }
        out.push(Line::styled(name.to_string(), accent));
        for (id, key, desc) in entries {
            let k = resolve_key(app, *id, key);
            out.push(Line::from(vec![Span::styled(format!("{k:>12}"), hl), Span::raw(" "), Span::raw(desc.to_string())]));
        }
    }
    out
}

/// The Keybindings tab: two columns, or the matches of a search.
fn keybinding_lines(app: &App, query: &str, width: u16) -> Vec<Line<'static>> {
    let q = query.to_lowercase();
    let matches = |e: &&Entry| {
        q.is_empty() || e.2.to_lowercase().contains(&q) || resolve_key(app, e.0, e.1).to_lowercase().contains(&q)
    };
    let cats: Vec<(&str, Vec<&Entry>)> = CATEGORIES
        .iter()
        .map(|(n, es)| (*n, es.iter().filter(matches).collect::<Vec<_>>()))
        .filter(|(_, es)| !es.is_empty())
        .collect();
    if !q.is_empty() {
        if cats.is_empty() {
            return vec![Line::styled(format!("No keybindings match '{query}'"), Style::default().fg(color(app, "muted")))];
        }
        return category_lines(app, &cats);
    }
    let left = category_lines(app, &cats[..5.min(cats.len())]);
    let right = category_lines(app, &cats[5.min(cats.len())..]);
    let half = (width / 2) as usize;
    (0..left.len().max(right.len()))
        .map(|i| {
            let mut spans: Vec<Span> = vec![];
            let mut w = 0;
            if let Some(l) = left.get(i) {
                w = l.width();
                let st = l.style;
                spans.extend(l.spans.iter().cloned().map(|s| s.patch_style(st)));
            }
            spans.push(Span::raw(" ".repeat(half.saturating_sub(w))));
            if let Some(r) = right.get(i) {
                let st = r.style;
                spans.extend(r.spans.iter().cloned().map(|s| s.patch_style(st)));
            }
            Line::from(spans)
        })
        .collect()
}

fn ex_lines(app: &App) -> Vec<Line<'static>> {
    let accent = Style::default().fg(color(app, "accent")).add_modifier(Modifier::BOLD);
    let muted = Style::default().fg(color(app, "muted"));
    let cmd_w = EX_ROWS
        .iter()
        .filter(|r| !r.2.is_empty())
        .map(|(c, a, _)| c.width() + if a.is_empty() { 0 } else { format!(" (alias: {a})").width() })
        .max()
        .unwrap_or(0);
    let mut out = vec![Line::from(vec![Span::styled(format!("{:<cmd_w$}  ", "Command"), accent), Span::styled("Description", accent)])];
    for (c, a, d) in EX_ROWS {
        if c.is_empty() {
            out.push(Line::raw(""));
        } else if d.is_empty() {
            out.push(Line::styled(c.to_string(), accent));
        } else {
            let alias = if a.is_empty() { String::new() } else { format!(" (alias: {a})") };
            let pad = cmd_w - c.width() - alias.width();
            out.push(Line::from(vec![
                Span::raw(c.to_string()),
                Span::styled(alias, muted),
                Span::raw(format!("{}  ", " ".repeat(pad))),
                Span::raw(d.to_string()),
            ]));
        }
    }
    out
}

fn config_lines(app: &App) -> Vec<Line<'static>> {
    let accent = Style::default().fg(color(app, "accent")).add_modifier(Modifier::BOLD);
    let c = &app.config;
    let rows = [
        ("theme", c.theme.clone()),
        ("keymap", c.keymap.clone()),
        ("status_format", c.status_format.clone()),
        ("show_getting_started", c.show_getting_started.to_string()),
    ];
    let w = rows.iter().map(|r| r.0.len()).max().unwrap_or(0).max("Setting".len());
    let mut out = vec![Line::from(vec![Span::styled(format!("{:<w$}  ", "Setting"), accent), Span::styled("Value", accent)])];
    for (k, v) in rows {
        out.push(Line::raw(format!("{k:<w$}  {v}")));
    }
    out
}

pub fn draw_help(f: &mut Frame, app: &App, area: Rect) {
    let Some(h) = &app.help else { return };
    let a = Rect::new(area.x + 2, area.y + 1, area.width.saturating_sub(4), area.height.saturating_sub(2));
    f.render_widget(Clear, a);
    let accent = color(app, "accent");
    let muted = Style::default().fg(color(app, "muted"));
    let block = Block::default().borders(Borders::ALL).border_type(BorderType::Rounded).border_style(Style::default().fg(accent));
    let inner = block.inner(a);
    f.render_widget(block, a);
    let close = Rect::new(a.right().saturating_sub(5), a.y, 3, 1);
    f.render_widget(Paragraph::new(" x ").style(Style::default().fg(accent)), close);
    HELP_CLOSE.with(|c| c.set(Some(close)));
    if inner.height < 4 {
        return;
    }
    // tab bar
    let mut tabs = vec![Span::raw(" ")];
    for (i, name) in help_tabs().iter().enumerate() {
        let st = if i == h.tab {
            Style::default().fg(accent).add_modifier(Modifier::BOLD | Modifier::UNDERLINED)
        } else {
            muted
        };
        tabs.push(Span::styled(format!(" {name} "), st));
        tabs.push(Span::raw(" "));
    }
    f.render_widget(Paragraph::new(Line::from(tabs)), Rect::new(inner.x, inner.y, inner.width, 1));
    // title line
    let title = match h.tab {
        0 if h.searching || !h.query.is_empty() => Line::from(vec![
            Span::styled("  Search: ", muted),
            Span::raw(h.query.clone()),
            Span::raw(if h.searching { "▏" } else { "" }),
        ]),
        0 => Line::styled(format!("  keymap: {}   (/ to search)", app.bindings.name), muted),
        1 => Line::styled("  Press : to open ex-mode prompt", muted),
        3 => Line::styled(format!("  v{}", crate::app::VERSION), Style::default().fg(accent).add_modifier(Modifier::BOLD)),
        _ => Line::styled(format!("  {}", crate::config::Config::path().display()), muted),
    };
    f.render_widget(Paragraph::new(title), Rect::new(inner.x, inner.y + 2, inner.width, 1));
    let body = Rect::new(inner.x + 2, inner.y + 4, inner.width.saturating_sub(4), inner.height.saturating_sub(5));
    let lines = match h.tab {
        0 => keybinding_lines(app, &h.query, body.width),
        1 => ex_lines(app),
        3 => notes_lines(app),
        _ => config_lines(app),
    };
    let max = lines.len().saturating_sub(body.height as usize);
    HELP_MAX.with(|c| c.set(max));
    let scroll = h.scroll.min(max);
    f.render_widget(Paragraph::new(lines.into_iter().skip(scroll).collect::<Vec<_>>()), body);
    let foot = "q to close · h/l to switch tabs";
    let fx = inner.x + inner.width.saturating_sub(foot.width() as u16) / 2;
    f.render_widget(Paragraph::new(foot).style(muted), Rect::new(fx, inner.bottom() - 1, foot.width() as u16, 1));
}

pub fn help_key(app: &mut App, key: &str) {
    let max = HELP_MAX.with(Cell::get);
    let h = app.help.as_mut().unwrap();
    h.scroll = h.scroll.min(max);
    if h.searching {
        match key {
            "escape" => {
                h.searching = false;
                h.query.clear();
            }
            "enter" => h.searching = false,
            "backspace" => {
                h.query.pop();
            }
            "space" => h.query.push(' '),
            k if k.chars().count() == 1 => {
                h.query.push_str(k);
                h.scroll = 0;
            }
            _ => {}
        }
        return;
    }
    let n = help_tabs().len();
    match key {
        "escape" if !h.query.is_empty() => h.query.clear(),
        "escape" | "q" | "?" => app.help = None,
        "/" if h.tab == 0 => h.searching = true,
        "l" | "right" | "tab" => {
            h.tab = (h.tab + 1) % n;
            h.scroll = 0;
        }
        "h" | "left" | "shift+tab" => {
            h.tab = (h.tab + n - 1) % n;
            h.scroll = 0;
        }
        "j" | "down" => h.scroll = (h.scroll + 1).min(max),
        "k" | "up" => h.scroll = h.scroll.saturating_sub(1),
        "ctrl+d" | "pagedown" | "space" => h.scroll = (h.scroll + 10).min(max),
        "ctrl+u" | "pageup" => h.scroll = h.scroll.saturating_sub(10),
        "g" | "home" => h.scroll = 0,
        "G" | "end" => h.scroll = max,
        _ => {}
    }
}

pub fn help_mouse(app: &mut App, m: &MouseEvent) {
    let Some(h) = app.help.as_mut() else { return };
    let max = HELP_MAX.with(Cell::get);
    match m.kind {
        MouseEventKind::ScrollDown => h.scroll = (h.scroll.min(max) + 3).min(max),
        MouseEventKind::ScrollUp => h.scroll = h.scroll.min(max).saturating_sub(3),
        MouseEventKind::Down(MouseButton::Left) => {
            if let Some(r) = HELP_CLOSE.with(Cell::get) {
                if m.row == r.y && m.column >= r.x && m.column < r.right() {
                    app.help = None;
                }
            }
        }
        _ => {}
    }
}

// --------------------------------------------------------- getting started

const LOGO: [&str; 7] = [
    "           ░██",
    "           ░██",
    "░████████  ░██  ░███████   ░███████   ░███████",
    "░██    ░██ ░██ ░██    ░██ ░██        ░██",
    "░██    ░██ ░██ ░█████████  ░███████   ░███████",
    "░██    ░██ ░██ ░██               ░██        ░██",
    "░██    ░██ ░██  ░███████   ░███████   ░███████",
];

const LINKS: [(&str, &str); 4] = [
    ("GitHub", "https://github.com/mpryor/nothing-less"),
    ("Docs", "https://mpryor.github.io/nothing-less/"),
    ("Report Issue", "https://github.com/mpryor/nothing-less/issues"),
    ("Author", "https://mpryor.dev"),
];

pub fn draw_getting_started(f: &mut Frame, app: &App, area: Rect) {
    if !app.getting_started {
        return;
    }
    let accent = Style::default().fg(color(app, "accent"));
    let muted = Style::default().fg(color(app, "muted"));
    let brand = Style::default().fg(color(app, "brand"));
    let code = Style::default().fg(color(app, "highlight"));
    let w = 101.min(area.width);
    let h = 23.min(area.height);
    let r = Rect::new(area.x + (area.width - w) / 2, area.y + (area.height - h) / 2, w, h);
    f.render_widget(Clear, r);
    let block = Block::default().borders(Borders::ALL).border_type(BorderType::Thick).border_style(accent);
    let inner = block.inner(r);
    f.render_widget(block, r);
    let iw = inner.width as usize;
    let center = |s: usize| " ".repeat(iw.saturating_sub(s) / 2);
    let logo_w = LOGO.iter().map(|l| l.width()).max().unwrap_or(0);
    let mut lines: Vec<Line> = vec![Line::raw("")];
    for l in LOGO {
        lines.push(Line::from(vec![Span::raw(center(logo_w)), Span::styled(l, accent)]));
    }
    let ver = format!("v{}", env!("CARGO_PKG_VERSION"));
    lines.push(Line::from(vec![Span::raw(center(ver.width())), Span::styled(ver, muted)]));
    lines.push(Line::raw(""));
    // links
    let link_text: Vec<&str> = LINKS.iter().map(|l| l.0).collect();
    let lw = link_text.join(" · ").width();
    let pad = center(lw);
    let ly = inner.y + lines.len() as u16;
    let mut x = inner.x + pad.width() as u16;
    let mut spans = vec![Span::raw(pad)];
    let mut hits = vec![];
    for (i, (label, url)) in LINKS.iter().enumerate() {
        if i > 0 {
            spans.push(Span::styled(" · ", muted));
            x += 3;
        }
        hits.push((ly, x, x + label.width() as u16, *url));
        x += label.width() as u16;
        spans.push(Span::styled(*label, muted.add_modifier(Modifier::UNDERLINED)));
    }
    GS_LINKS.with(|c| *c.borrow_mut() = hits);
    lines.push(Line::from(spans));
    lines.push(Line::raw(""));
    let intro = "Nless is a TUI to explore and analyze data - filter, search, sort, group, and export it!";
    lines.push(Line::from(vec![Span::raw(center(intro.width())), Span::raw(intro)]));
    lines.push(Line::raw(""));
    lines.push(Line::raw("  There are a few ways you can populate nless with data:"));
    let bullet = |pre: &'static str, c: &'static str, post: &'static str| {
        Line::from(vec![Span::raw("  • "), Span::raw(pre), Span::styled(c, code), Span::raw(post)])
    };
    lines.push(bullet("Pipe data into nless: ", "cat file.txt | nless", ""));
    lines.push(bullet("Redirect a file into nless: ", "nless < file.txt", ""));
    lines.push(bullet("Pass a file as an argument: ", "nless file.txt", ""));
    lines.push(bullet("Use the ", "!", " command to run a shell command and load its output into nless"));
    lines.push(Line::raw(""));
    let help = [
        ("Help: ", false),
        ("?", true),
        (" - keybindings | ", false),
        ("q", true),
        (" - close this dialog | ", false),
        ("<Ctrl+c>", true),
        (" - dismiss this dialog permanently", false),
    ];
    let hw: usize = help.iter().map(|(s, _)| s.width()).sum();
    let mut spans = vec![Span::raw(center(hw))];
    spans.extend(help.iter().map(|(s, b)| if *b { Span::styled(*s, brand) } else { Span::raw(*s) }));
    lines.push(Line::from(spans));
    f.render_widget(Paragraph::new(lines), inner);
}

/// Keys on the getting-started dialog. `?` reaches the app's help.
pub fn getting_started_key(app: &mut App, key: &str) -> bool {
    match key {
        "q" | "escape" => app.getting_started = false,
        "ctrl+c" => {
            app.getting_started = false;
            app.config.show_getting_started = false;
            if let Err(e) = app.config.save() {
                app.notify(format!("Failed to save config: {e}"), Severity::Error);
            }
        }
        _ => return key != "?",
    }
    true
}

pub fn getting_started_mouse(m: &MouseEvent) {
    if !matches!(m.kind, MouseEventKind::Down(MouseButton::Left)) {
        return;
    }
    let url = GS_LINKS.with(|c| c.borrow().iter().find(|(y, a, b, _)| m.row == *y && m.column >= *a && m.column < *b).map(|h| h.3));
    if let Some(url) = url {
        open_link(url);
    }
}

fn open_link(url: &str) {
    let cmd = if cfg!(target_os = "macos") { "open" } else { "xdg-open" };
    let _ = std::process::Command::new(cmd)
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
}

// ------------------------------------------------------------ regex wizard

/// Naming the unnamed groups of a delimiter regex (§5.6).
#[derive(Clone, Debug)]
pub struct RegexWizard {
    pub original: String,
    pub fragments: Vec<String>,
    pub names: Vec<String>,
    /// "delimiter" or "column_delimiter"
    pub context: &'static str,
}

/// The sub-pattern of each unnamed capturing group.
pub fn group_fragments(p: &str) -> Vec<String> {
    let c: Vec<char> = p.chars().collect();
    let n = c.len();
    let mut out = vec![];
    let mut i = 0;
    let skip_class = |mut i: usize| {
        i += 1;
        while i < n && c[i] != ']' {
            if c[i] == '\\' && i + 1 < n {
                i += 1;
            }
            i += 1;
        }
        i + 1
    };
    while i < n {
        match c[i] {
            '\\' if i + 1 < n => i += 2,
            '[' => i = skip_class(i),
            '(' if i + 1 < n && c[i + 1] == '?' => i += 1,
            '(' => {
                let mut depth = 1;
                let start = i + 1;
                i += 1;
                while i < n && depth > 0 {
                    match c[i] {
                        '\\' if i + 1 < n => {
                            i += 2;
                            continue;
                        }
                        '[' => {
                            i = skip_class(i);
                            continue;
                        }
                        '(' => depth += 1,
                        ')' => depth -= 1,
                        _ => {}
                    }
                    i += 1;
                }
                out.push(c[start..i.saturating_sub(1).max(start)].iter().collect());
            }
            _ => i += 1,
        }
    }
    out
}

/// Replace each unnamed `(` with `(?P<name>`, in order.
pub fn inject_group_names(p: &str, names: &[String]) -> String {
    let c: Vec<char> = p.chars().collect();
    let n = c.len();
    let mut out = String::with_capacity(p.len() + names.len() * 8);
    let mut k = 0;
    let mut i = 0;
    while i < n {
        match c[i] {
            '\\' if i + 1 < n => {
                out.push(c[i]);
                out.push(c[i + 1]);
                i += 2;
            }
            '[' => {
                let start = i;
                i += 1;
                while i < n && c[i] != ']' {
                    if c[i] == '\\' && i + 1 < n {
                        i += 1;
                    }
                    i += 1;
                }
                i = (i + 1).min(n);
                out.extend(&c[start..i]);
            }
            '(' if i + 1 < n && c[i + 1] == '?' => {
                out.push('(');
                i += 1;
            }
            '(' => {
                if let Some(name) = names.get(k) {
                    out.push_str(&format!("(?P<{name}>"));
                    k += 1;
                } else {
                    out.push('(');
                }
                i += 1;
            }
            ch => {
                out.push(ch);
                i += 1;
            }
        }
    }
    out
}

/// Python's `str.isidentifier`, for ASCII and letters.
fn is_identifier(s: &str) -> bool {
    let mut ch = s.chars();
    ch.next().is_some_and(|c| c == '_' || c.is_alphabetic()) && ch.all(|c| c == '_' || c.is_alphanumeric())
}

/// Start the wizard when `value` is a regex with unnamed groups.
/// Returns true when it started.
pub fn maybe_start_wizard(app: &mut App, value: &str, context: &'static str) -> bool {
    let Ok(re) = fancy_regex::Regex::new(&crate::delimiter::to_rust_regex(value)) else { return false };
    let groups = re.captures_len() - 1;
    let named = re.capture_names().skip(1).filter(Option::is_some).count();
    if groups == 0 || named >= groups {
        return false;
    }
    let fragments = group_fragments(value);
    if fragments.is_empty() {
        return false;
    }
    app.wizard = Some(RegexWizard { original: value.to_string(), fragments, names: vec![], context });
    prompt_next_group(app);
    true
}

fn prompt_next_group(app: &mut App) {
    let Some(w) = &app.wizard else { return };
    let i = w.names.len();
    let title = format!("Name for group {} ({}):", i + 1, w.fragments[i]);
    app.prompt = None;
    app.open_prompt("regex_wizard_name_input", title, None);
    if let Some(p) = app.prompt.as_mut() {
        p.save_history = false;
    }
}

pub fn wizard_submitted(app: &mut App, v: &str) {
    let Some(w) = app.wizard.as_mut() else { return };
    let name = v.trim().to_string();
    if name.is_empty() {
        app.wizard = None;
        return;
    }
    if !is_identifier(&name) {
        app.notify(format!("'{name}' is not a valid Python identifier"), Severity::Error);
        prompt_next_group(app);
        return;
    }
    if w.names.contains(&name) {
        app.notify(format!("'{name}' is already used"), Severity::Error);
        prompt_next_group(app);
        return;
    }
    w.names.push(name);
    if w.names.len() < w.fragments.len() {
        prompt_next_group(app);
        return;
    }
    let w = app.wizard.take().unwrap();
    let named = inject_group_names(&w.original, &w.names);
    if let Err(e) = fancy_regex::Regex::new(&crate::delimiter::to_rust_regex(&named)) {
        app.notify(format!("Regex error: {e}"), Severity::Error);
        return;
    }
    let hid = if w.context == "column_delimiter" { "column_delimiter_input" } else { "delimiter_input" };
    if let Some(e) = app.history.entries.iter_mut().find(|(i, v)| i == hid && *v == w.original) {
        e.1 = named.clone();
        let _ = app.history.save();
    }
    if w.context == "column_delimiter" {
        crate::actions::apply_column_delimiter(app, &named);
    } else {
        crate::actions::switch_delimiter(app, &named);
    }
}

// ------------------------------------------------------ column naming wizard

/// Naming the columns a literal split made, one by one.
#[derive(Clone, Debug)]
pub struct ColumnNaming {
    pub names: Vec<String>,
    pub samples: Vec<String>,
    pub index: usize,
    pub flash: (String, String),
}

pub fn start_column_naming(app: &mut App, names: Vec<String>, samples: Vec<String>, source: String, delim: String) {
    if names.is_empty() {
        return;
    }
    app.naming = Some(ColumnNaming { names, samples, index: 0, flash: (source, delim) });
    prompt_next_column(app);
}

fn prompt_next_column(app: &mut App) {
    let Some(s) = &app.naming else { return };
    let i = s.index;
    let name = s.names[i].clone();
    let sample = s.samples.get(i).cloned().unwrap_or_default();
    let title = format!("Column {}/{} — Enter: keep \"{name}\", or type new name (sample: \"{sample}\"):", i + 1, s.names.len());
    move_to_column(app, &name);
    app.prompt = None;
    app.open_prompt("column_naming_input", title, None);
    if let Some(p) = app.prompt.as_mut() {
        p.save_history = false;
    }
}

fn move_to_column(app: &mut App, name: &str) {
    let Some(t) = app.cur_tab_mut() else { return };
    let k = t.buf.as_ref().and_then(|b| b.visible().iter().position(|&i| b.columns[i].name == name));
    if let Some(k) = k {
        t.col = k;
    }
}

pub fn naming_submitted(app: &mut App, v: &str) {
    let Some(s) = app.naming.as_mut() else { return };
    let name = v.trim().to_string();
    let old = s.names[s.index].clone();
    if !name.is_empty() && name != old {
        let exists = app.cur_tab().and_then(|t| t.buf.as_ref()).is_some_and(|b| b.col_index(&name).is_some());
        if exists {
            app.notify(format!("a column named '{name}' already exists"), Severity::Error);
            prompt_next_column(app);
            return;
        }
        app.in_place(|t, _| {
            if let Some(b) = t.buf.as_mut() {
                if let Some(i) = b.col_index(&old) {
                    b.columns[i].name = name.clone();
                }
            }
        });
        let s = app.naming.as_mut().unwrap();
        s.names[s.index] = name;
    }
    let s = app.naming.as_mut().unwrap();
    s.index += 1;
    if s.index < s.names.len() {
        prompt_next_column(app);
    } else {
        finish_naming(app);
    }
}

pub fn finish_naming(app: &mut App) {
    let Some(s) = app.naming.take() else { return };
    if let Some(first) = s.names.first() {
        move_to_column(app, first);
    }
    let list = if s.names.len() <= 4 {
        s.names.join(", ")
    } else {
        format!("{}, {}, … ({} columns)", s.names[0], s.names[1], s.names.len())
    };
    app.notify(format!("Split \"{}\" on {} → {list}", s.flash.0, s.flash.1), Severity::Info);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragments_skip_named_and_classes() {
        assert_eq!(group_fragments(r"(\d+) \[(?P<lvl>\w+)\] ([^)]+)"), vec![r"\d+", "[^)]+"]);
        // nested groups are skipped, as in Python
        assert_eq!(group_fragments(r"((a)b)"), vec!["(a)b"]);
        assert_eq!(group_fragments(r"\((x)\)"), vec!["x"]);
    }

    #[test]
    fn inject_names_in_order() {
        let n = vec!["a".to_string(), "b".to_string()];
        assert_eq!(inject_group_names(r"(\d+)-(?:x)([a-z(]+)", &n), r"(?P<a>\d+)-(?:x)(?P<b>[a-z(]+)");
    }

    #[test]
    fn identifiers() {
        assert!(is_identifier("level_1"));
        assert!(is_identifier("_x"));
        assert!(!is_identifier("1abc"));
        assert!(!is_identifier("a-b"));
        assert!(!is_identifier(""));
    }

    #[test]
    fn categories_complete() {
        let n: usize = CATEGORIES.iter().map(|c| c.1.len()).sum();
        assert_eq!(CATEGORIES.len(), 18);
        assert_eq!(n, 68);
    }
}
