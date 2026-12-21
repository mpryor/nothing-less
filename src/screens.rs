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
};
use unicode_width::UnicodeWidthStr;

use crate::app::{App, Severity};
use crate::ui::{Hits, color};

thread_local! {
    static MENU_RECT: Cell<Option<Rect>> = const { Cell::new(None) };
    static GS_SCROLL: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static GS_MAX: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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
    /// A right-clicked group: picking an item switches to it first.
    pub group: Option<usize>,
    /// A right-clicked buffer, by its pane: picking an item switches to it
    /// first, wherever it is by then.
    pub pane: Option<usize>,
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
            ("Agent log", "agent_log"),
            ("Next row an agent marked", "next_example"),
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
            ("Choose format or delimiter", "detect_log_format"),
            ("First line: header or row", "toggle_header"),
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
    app.menu = Some(Menu { items, sel: 0, x, y, bar, group: None, pane: None });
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
    // Textual's `border: tall $accent` around a $surface box with `padding: 0 1`
    use crate::textual::{BG, FG, SURFACE};
    let accent = color(app, "accent");
    let buf = f.buffer_mut();
    let r = r.intersection(buf.area);
    if r.width < 2 || r.height < 2 {
        return;
    }
    let put = |buf: &mut ratatui::buffer::Buffer, x: u16, y: u16, ch: &str, st: Style| {
        if let Some(c) = buf.cell_mut((x, y)) {
            c.reset();
            c.set_symbol(ch).set_style(st);
        }
    };
    let last = r.bottom() - 1;
    for y in r.y..r.bottom() {
        put(buf, r.x, y, "▊", Style::default().fg(BG).bg(accent));
        put(buf, r.right() - 1, y, "▎", Style::default().fg(accent).bg(BG));
        for x in r.x + 1..r.right() - 1 {
            let ch = if y == r.y { "▔" } else if y == last { "▁" } else { " " };
            put(buf, x, y, ch, Style::default().fg(accent).bg(SURFACE));
        }
    }
    let ml = m.items.iter().map(|(l, _)| l.width()).max().unwrap_or(0);
    let mh = m.items.iter().map(|(_, a)| hint(a).width()).max().unwrap_or(0);
    let cw = ml + if mh > 0 { 3 + mh } else { 0 };
    let text_x = r.x + 2;
    let room = r.right().saturating_sub(1 + text_x) as usize;
    for (i, (label, action)) in m.items.iter().enumerate() {
        let y = r.y + 1 + i as u16;
        if y >= last {
            break;
        }
        let h = hint(action);
        let sel = i == m.sel;
        let (fg, bg) = if sel { (SURFACE, FG) } else { (FG, SURFACE) };
        let base = Style::default().fg(fg).bg(bg);
        let pad = cw.saturating_sub(label.width() + h.width());
        let mut spans = vec![Span::styled(format!(" {label}{}", " ".repeat(pad)), base)];
        if !h.is_empty() {
            let hs = if sel { Style::default().fg(SURFACE).bg(accent) } else { Style::default().fg(accent).bg(SURFACE) };
            spans.push(Span::styled(h, hs));
        }
        spans.push(Span::styled(" ", base));
        buf.set_line(text_x, y, &Line::from(spans), room as u16);
    }
}

/// Run a menu item's action.
pub fn choose(app: &mut App, action: &str) {
    let menu = app.menu.take();
    if let Some(g) = menu.as_ref().and_then(|m| m.group) {
        if g < app.groups.len() {
            app.cur_group = g;
        }
    }
    // (a key goes through an open menu to the table: the current buffer may
    // be another by now, and the one clicked may be closed)
    if let Some(pane) = menu.as_ref().and_then(|m| m.pane) {
        let at = app.groups.iter().enumerate().find_map(|(gi, g)| Some((gi, g.tabs.iter().position(|t| t.pane_id == pane)?)));
        let Some((gi, ti)) = at else { return };
        app.cur_group = gi;
        app.groups[gi].cur = ti;
    }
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
                        open_menu(app, bar_items(name), x0, 2, Some(name));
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
                        open_menu(app, bar_items(name), x0, 2, Some(name));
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
        open_menu(app, bar_items(name), x0, 2, Some(name));
        return true;
    }
    false
}

/// Right-click menus (§9.3).
pub fn right_click(app: &mut App, hits: &Hits, x: u16, y: u16) {
    if hits.group_row.is_some_and(|g| y + 1 >= g && y <= g + 1) {
        if let Some(&(_, _, i)) = hits.groups.iter().find(|(a, b, _)| x >= *a && x < *b) {
            open_menu(app, vec![("Rename group", "rename_group"), ("Close group", "close_current_group")], x, y + 1, None);
            if let Some(m) = app.menu.as_mut() {
                m.group = Some(i);
            }
        }
        return;
    }
    if y == hits.tab_row {
        if let Some(&(_, _, i)) = hits.tabs.iter().find(|(a, b, _)| x >= *a && x < *b) {
            // on the buffer that was clicked.  (Python's acted on the current
            // one, §12 quirk 3: "Close buffer" on another tab closed the
            // buffer in view)
            let pane = app.groups[app.cur_group].tabs.get(i).map(|t| t.pane_id);
            open_menu(app, vec![("Rename buffer", "rename_buffer"), ("Close buffer", "close_active_buffer")], x, y + 1, None);
            if let Some(m) = app.menu.as_mut() {
                m.pane = pane;
            }
        }
        return;
    }
    let v = hits.view;
    if !(y >= v.y && y < v.bottom()) || app.cur_tab().is_none_or(|t| t.buf.is_none()) {
        return;
    }
    let raw = app.cur_tab().is_some_and(|t| t.pager());
    let line = (y - v.y) as usize;
    // past the last column counts as the last column, as in Python
    let col = hits.cols.iter().find(|(a, b, _)| x >= *a && x < *b).or_else(|| hits.cols.iter().filter(|(a, _, _)| x >= *a).max_by_key(|c| c.0)).map(|c| c.2);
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

/// The getting-started screen's rows: (row, x, line), in content coordinates,
/// laid out as Textual lays out `GettingStartedScreen` in `w` columns of a
/// `screen_w`-wide screen. Also the link hit ranges and the total height.
fn getting_started_rows(app: &App, w: u16, screen_w: u16) -> (Vec<(usize, u16, Line<'static>)>, Vec<(usize, u16, u16, &'static str)>, usize) {
    use crate::textual::{BG, FG};
    let accent = color(app, "accent");
    let muted = Style::default().fg(color(app, "muted"));
    let brand = Style::default().fg(color(app, "brand"));
    let text = Style::default().fg(FG);
    let code = Style::default().fg(ratatui::style::Color::Rgb(0xf4, 0xbb, 0x6e)).bg(ratatui::style::Color::Rgb(0x24, 0x1d, 0x13));
    let mut rows: Vec<(usize, u16, Line<'static>)> = vec![];
    let center = |avail: u16, used: usize| avail.saturating_sub(used as u16) / 2;
    // Static("\n"), then the art and version, centered as one block
    let mut y = 2;
    let x0 = center(w, 48);
    for l in LOGO {
        rows.push((y, x0, Line::styled(l, Style::default().fg(accent))));
        y += 1;
    }
    rows.push((y, x0, Line::styled(format!("                    v{}", env!("CARGO_PKG_VERSION")), muted)));
    y += 1;
    // links
    let lw = LINKS.iter().map(|l| l.0.width()).sum::<usize>() + 3 * (LINKS.len() - 1);
    let mut x = center(w, lw);
    let mut spans = vec![];
    let mut hits = vec![];
    let lx = x;
    for (i, (label, url)) in LINKS.iter().enumerate() {
        if i > 0 {
            spans.push(Span::styled(" · ", muted));
            x += 3;
        }
        hits.push((y, x, x + label.width() as u16, *url));
        x += label.width() as u16;
        spans.push(Span::styled(*label, text.add_modifier(Modifier::UNDERLINED)));
    }
    rows.push((y, lx, Line::from(spans)));
    y += 1;
    // the dialog: a tall border round two Markdown blocks and the help line
    let top = y;
    let iw = w.saturating_sub(2);
    y += 1;
    let para = |spans: Vec<Span<'static>>, width: usize| -> Vec<Line<'static>> {
        crate::help::wrap_spans(spans, width).into_iter().map(Line::from).collect()
    };
    // Markdown is 60 wide with 2 columns of padding each side
    let mx = 1 + center(iw, 60) + 2;
    for l in para(vec![Span::styled("Nless is a TUI to explore and analyze data - filter, search, sort, group, and export it!", text)], 56) {
        rows.push((y, mx, l));
        y += 1;
    }
    y += 1;
    // the second sits in a 100vw-wide Center
    let mx = 1 + center(screen_w, 60) + 2;
    rows.push((y, mx, Line::styled("There are a few ways you can populate nless with data:", text)));
    y += 2;
    let bullets: [&[(&'static str, bool)]; 4] = [
        &[("Pipe data into nless: ", false), ("cat file.txt | nless", true)],
        &[("Redirect a file into nless: ", false), ("nless < file.txt", true)],
        &[("Pass a file as an argument: ", false), ("nless file.txt", true)],
        &[("Use the ", false), ("!", true), (" command to run a shell command and load its output into nless", false)],
    ];
    for b in bullets {
        let spans = b.iter().map(|(t, c)| Span::styled(*t, if *c { code } else { text })).collect();
        for (i, l) in para(spans, 54).into_iter().enumerate() {
            if i == 0 {
                rows.push((y, mx, Line::styled("•", Style::default().fg(ratatui::style::Color::Rgb(0x57, 0xa5, 0xe2)))));
            }
            rows.push((y, mx + 2, l));
            y += 1;
        }
    }
    y += 1;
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
    let spans: Vec<Span> = help.iter().map(|(s, b)| Span::styled(*s, if *b { brand } else { text })).collect();
    rows.push((y, 1 + center(iw, hw), Line::from(spans)));
    y += 1;
    // the border, drawn as lines too
    let side = Style::default().fg(BG).bg(accent);
    let edge = Style::default().fg(accent);
    let inner = iw as usize;
    for r in top..=y {
        let mid = if r == top { "▔" } else if r == y { "▁" } else { "" };
        if mid.is_empty() {
            rows.push((r, 0, Line::styled("▊", side)));
            rows.push((r, w - 1, Line::styled("▎", edge)));
        } else {
            rows.push((r, 0, Line::from(vec![Span::styled("▊", side), Span::styled(mid.repeat(inner), edge), Span::styled("▎", edge)])));
        }
    }
    (rows, hits, y + 1)
}

pub fn draw_getting_started(f: &mut Frame, app: &App, area: Rect) {
    if !app.getting_started {
        return;
    }
    let buf = f.buffer_mut();
    let base = Style::default().fg(crate::textual::FG).bg(crate::textual::BG);
    for yy in area.top()..area.bottom() {
        for xx in area.left()..area.right() {
            buf[(xx, yy)].reset();
            buf[(xx, yy)].set_style(base);
        }
    }
    let h = area.height as usize;
    let (_, _, total) = getting_started_rows(app, area.width, area.width);
    let over = total > h;
    let w = if over { area.width.saturating_sub(2) } else { area.width };
    let (rows, hits, total) = getting_started_rows(app, w, area.width);
    let max = total.saturating_sub(h);
    let top = GS_SCROLL.with(|c| {
        let v = c.get().min(max);
        c.set(v);
        v
    });
    GS_MAX.with(|c| c.set(max));
    for (r, x, line) in &rows {
        if *r < top || *r >= top + h || *x >= w {
            continue;
        }
        let y = area.y + (*r - top) as u16;
        // the inner content is clipped by the dialog's right border
        let room = if *x == 0 || *x + 1 == w { w - x } else { (w - 1).saturating_sub(*x) };
        buf.set_line(area.x + x, y, line, room);
    }
    if over {
        crate::help::scrollbar(buf, area.x + w, area.y, h, total, top);
    }
    let hits = hits
        .into_iter()
        .filter(|(r, ..)| *r >= top && *r < top + h)
        .map(|(r, a, b, u)| (area.y + (r - top) as u16, area.x + a, area.x + b, u))
        .collect();
    GS_LINKS.with(|c| *c.borrow_mut() = hits);
}

/// Keys on the getting-started dialog. `?` reaches the app's help.
pub fn getting_started_key(app: &mut App, key: &str) -> bool {
    match key {
        "q" => app.getting_started = false,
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
    match m.kind {
        MouseEventKind::ScrollDown => GS_SCROLL.with(|c| c.set((c.get() + 1).min(GS_MAX.with(|x| x.get())))),
        MouseEventKind::ScrollUp => GS_SCROLL.with(|c| c.set(c.get().saturating_sub(1))),
        _ => {}
    }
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
    /// Set when these are the groups of a log format about to be saved.
    pub save: Option<SaveFormat>,
}

#[derive(Clone, Debug)]
pub struct SaveFormat {
    pub name: String,
    pub pattern: String,
    /// The group names in `pattern`.
    pub groups: Vec<String>,
}

pub fn start_column_naming(app: &mut App, names: Vec<String>, samples: Vec<String>, source: String, delim: String) {
    if names.is_empty() {
        return;
    }
    app.naming = Some(ColumnNaming { names, samples, index: 0, flash: (source, delim), save: None });
    prompt_next_column(app);
}

/// Go through the columns of a guessed format, then save it as `name`.
pub fn start_format_naming(app: &mut App, name: &str, pattern: &str) {
    let Some(f) = crate::logformats::LogFormat::new(name, pattern, 0.0) else { return };
    let groups = f.column_names();
    let samples = app.cur_tab().and_then(|t| {
        let d = &app.data_of(t);
        let table = &d.tables[t.buf.as_ref()?.table];
        let line = d.lines.get(*table.row_line.first()? as usize);
        Some(table.splitter.split(line)?.iter().map(|c| shorten(c)).collect())
    });
    let save = Some(SaveFormat { name: name.into(), pattern: pattern.into(), groups: groups.clone() });
    app.naming =
        Some(ColumnNaming { names: groups, samples: samples.unwrap_or_default(), index: 0, flash: Default::default(), save });
    prompt_next_column(app);
}

fn shorten(s: &str) -> String {
    if s.chars().count() <= 30 { s.to_string() } else { s.chars().take(29).chain(['…']).collect() }
}

/// Save the format with the names given, and show it under them.
fn finish_format(app: &mut App, names: &[String], f: &SaveFormat) {
    // one pass, so that two columns can swap names
    let group = fancy_regex::Regex::new(r"\(\?P<(\w+)>").unwrap();
    let pattern = group.replace_all(&f.pattern, |c: &fancy_regex::Captures<str>| {
        let new = f.groups.iter().position(|g| *g == c[1]).map_or(&c[1], |i| &names[i]);
        format!("(?P<{new}>")
    });
    if let Err(e) = crate::logformats::save_custom_format(&f.name, &pattern) {
        app.notify(format!("Failed to save: {e}"), Severity::Error);
        return;
    }
    let showing = app.cur_tab().and_then(|t| t.parse.delimiter()).is_some_and(|d| d.label() == f.pattern);
    if showing {
        if pattern != f.pattern {
            crate::actions::do_switch(app, &pattern);
        }
        if let Some(t) = app.cur_tab_mut() {
            t.parse.name = Some(f.name.clone());
        }
    }
    app.notify(format!("Saved log format: {}", f.name), Severity::Info);
}

fn prompt_next_column(app: &mut App) {
    let Some(s) = &app.naming else { return };
    let i = s.index;
    let name = s.names[i].clone();
    let sample = s.samples.get(i).cloned().unwrap_or_default();
    let esc = if s.save.is_some() { ", Esc: keep the rest" } else { "" };
    let title =
        format!("Column {}/{} — Enter: keep \"{name}\", or type new name{esc} (sample: \"{sample}\"):", i + 1, s.names.len());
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
    let mut name = v.trim().to_string();
    let saving = s.save.is_some();
    if saving {
        // it becomes the name of a regex group
        name = name.replace([' ', '-'], "_");
    }
    let old = s.names[s.index].clone();
    if !name.is_empty() && name != old {
        if saving && (!is_identifier(&name) || fancy_regex::Regex::new(&format!("(?P<{name}>.)")).is_err()) {
            app.notify(format!("'{name}' can't be a column name here: use letters, digits and _"), Severity::Error);
            prompt_next_column(app);
            return;
        }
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
    if let Some(f) = &s.save {
        finish_format(app, &s.names, f);
        return;
    }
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
        let n: usize = crate::help::CATEGORIES.iter().map(|c| c.1.len()).sum();
        assert_eq!(crate::help::CATEGORIES.len(), 18);
        assert_eq!(n, 72);
    }
}
