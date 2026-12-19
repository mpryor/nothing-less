//! The help screen (help.py `HelpScreen`): full screen, Textual tabs for
//! keybindings, ex commands, the settings form and the release notes, a
//! search box on the first two tabs, and each tab scrolled on its own.

use std::cell::{Cell, RefCell};

use crossterm::event::{MouseButton, MouseEvent, MouseEventKind};
use ratatui::{
    Frame,
    buffer::Buffer,
    layout::Rect,
    style::{Color, Modifier, Style},
    text::{Line, Span},
};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::app::{App, Severity};
use crate::textual::{BG, DISABLED, FG, INPUT_BG, PRIMARY, SURFACE};
use crate::ui::color;

const KEYS_TAB: usize = 0;
const EX_TAB: usize = 1;
const CONFIG_TAB: usize = 2;

/// Where the last frame put things, for keys and the mouse.
#[derive(Default, Clone)]
struct Geom {
    /// The scroll area's rows.
    view_h: usize,
    /// Each tab's furthest scroll, as last drawn.
    max: [usize; 4],
    /// Each tab label's columns on row 0.
    tabs: Vec<(u16, u16)>,
    close: Option<Rect>,
    /// The config controls' screen rects, by focus index.
    controls: Vec<Option<Rect>>,
    /// The open dropdown's item rows: (y, x0, x1, item).
    items: Vec<(u16, u16, u16, usize)>,
    /// The text width of the status-format input.
    input_w: usize,
    /// The area of the scroll view.
    view: Rect,
}

thread_local! {
    static GEOM: RefCell<Geom> = RefCell::new(Geom::default());
    static DROP_ROWS: Cell<usize> = const { Cell::new(10) };
}

fn geom() -> Geom {
    GEOM.with(|g| g.borrow().clone())
}

// ------------------------------------------------------------------ text box

/// A Textual `Input`'s state: value, cursor, horizontal scroll, and whether
/// all of it is selected (`select_on_focus`).
#[derive(Default, Clone, Debug)]
pub struct TextBox {
    pub value: String,
    cursor: usize,
    offset: Cell<usize>,
    all: bool,
}

impl TextBox {
    fn new(v: &str) -> Self {
        TextBox { value: v.to_string(), cursor: v.chars().count(), offset: Cell::new(0), all: false }
    }

    fn len(&self) -> usize {
        self.value.chars().count()
    }

    fn byte(&self, i: usize) -> usize {
        self.value.char_indices().nth(i).map_or(self.value.len(), |(b, _)| b)
    }

    /// Focus selects everything and puts the cursor at the end.
    fn focus(&mut self) {
        self.cursor = self.len();
        self.all = !self.value.is_empty();
    }

    fn set(&mut self, v: &str) {
        self.value = v.to_string();
        self.cursor = self.len();
        self.all = false;
    }

    /// Edit with `key`; true if the value changed.
    fn key(&mut self, key: &str) -> bool {
        let n = self.len();
        let was_all = std::mem::take(&mut self.all);
        match key {
            "left" => self.cursor = if was_all { 0 } else { self.cursor.saturating_sub(1) },
            "right" => self.cursor = if was_all { n } else { (self.cursor + 1).min(n) },
            "home" | "ctrl+a" => self.cursor = 0,
            "end" | "ctrl+e" => self.cursor = n,
            "backspace" | "delete" if was_all => {
                self.value.clear();
                self.cursor = 0;
                return true;
            }
            "backspace" => {
                if self.cursor == 0 {
                    return false;
                }
                let b = self.byte(self.cursor - 1);
                self.value.remove(b);
                self.cursor -= 1;
                return true;
            }
            "delete" => {
                if self.cursor >= n {
                    return false;
                }
                let b = self.byte(self.cursor);
                self.value.remove(b);
                return true;
            }
            "ctrl+u" => {
                let b = self.byte(self.cursor);
                self.value.replace_range(..b, "");
                self.cursor = 0;
                return b > 0;
            }
            "ctrl+k" => {
                let b = self.byte(self.cursor);
                let changed = b < self.value.len();
                self.value.truncate(b);
                return changed;
            }
            k => {
                let mut cs = k.chars();
                let (Some(c), None) = (cs.next(), cs.next()) else {
                    self.all = was_all;
                    return false;
                };
                if was_all {
                    self.value.clear();
                    self.cursor = 0;
                }
                let b = self.byte(self.cursor);
                self.value.insert(b, c);
                self.cursor += 1;
                return true;
            }
        }
        false
    }

    /// Paste the first line of `text`.
    pub fn paste(&mut self, text: &str) {
        for c in text.split(['\r', '\n']).next().unwrap_or("").chars() {
            self.key(&c.to_string());
        }
    }

    /// The text shown in `w` columns and the cursor's column, keeping the
    /// cursor in view as Textual's `view_position` does.
    /// What shows in `w` cells; only a focused box scrolls to its cursor,
    /// as Textual's `Input` does.
    fn view(&self, w: usize, focused: bool) -> (String, usize, usize) {
        let w = w.max(1);
        let mut off = self.offset.get();
        if !focused {
        } else if self.cursor < off {
            off = self.cursor;
        } else if self.cursor >= off + w {
            off = self.cursor + 1 - w;
        }
        // no empty room past the end while there's text scrolled off the left
        off = off.min((self.len() + 1).saturating_sub(w));
        self.offset.set(off);
        let shown: String = self.value.chars().skip(off).take(w).collect();
        (shown, self.cursor - off, off)
    }
}

/// An `Input` in 3 rows: focused (`tall $primary` on `$boost`) or blurred
/// (`tall $border-blurred` on `$surface`), with its placeholder, selection
/// and cursor.
fn draw_textbox(buf: &mut Buffer, area: Rect, tb: &TextBox, placeholder: &str, focused: bool) {
    if area.width < 6 || area.height < 3 {
        return;
    }
    let (border, inner_bg) = if focused { (PRIMARY, INPUT_BG) } else { (Color::Rgb(0x19, 0x19, 0x19), SURFACE) };
    let edge = Style::default().fg(border).bg(BG);
    let bar = Style::default().fg(border).bg(inner_bg);
    let inner = Style::default().fg(FG).bg(inner_bg);
    let (x0, x1, y) = (area.left(), area.right() - 1, area.top());
    for (dy, mid) in [(0, "▔"), (1, " "), (2, "▁")] {
        let c = &mut buf[(x0, y + dy)];
        c.reset();
        c.set_symbol("▊").set_style(Style::default().fg(BG).bg(border));
        for x in x0 + 1..x1 {
            let c = &mut buf[(x, y + dy)];
            c.reset();
            c.set_symbol(mid).set_style(if dy == 1 { inner } else { bar });
        }
        let c = &mut buf[(x1, y + dy)];
        c.reset();
        c.set_symbol("▎").set_style(edge);
    }
    let tx = x0 + 3;
    let w = crate::textual::input_text_width(area.width);
    let cursor = Style::default().fg(BG).bg(FG);
    if tb.value.is_empty() {
        buf.set_stringn(tx, y + 1, placeholder, w, inner.fg(DISABLED));
        if focused {
            let c = &mut buf[(tx, y + 1)];
            if c.symbol().is_empty() {
                c.set_symbol(" ");
            }
            c.set_style(cursor);
        }
        return;
    }
    let (shown, col, _) = tb.view(w, focused);
    let sel = if focused && tb.all { inner.bg(Color::Rgb(0x2d, 0x4e, 0x74)) } else { inner };
    buf.set_stringn(tx, y + 1, &shown, w, sel);
    if focused && tb.all {
        // the selection covers the spaces too
        let sw = shown.width().min(w) as u16;
        for x in tx..tx + sw {
            buf[(x, y + 1)].set_bg(Color::Rgb(0x2d, 0x4e, 0x74));
        }
    }
    if focused {
        buf[(tx + col.min(w.saturating_sub(1)) as u16, y + 1)].set_style(cursor);
    }
}

// ------------------------------------------------------------------ content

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
            (None, "left / right", "Scroll left / right"),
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
            (Some("app.detect_log_format"), "P", "Choose format or delimiter"),
            (Some("app.toggle_header"), "^", "First line: header or row (columns numbered)"),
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


/// EXMODE_CATEGORIES (§10.2): (command, alias, description).
pub const EX_CATEGORIES: &[(&str, &[(&str, &str, &str)])] = &[
    (
        "Substitution",
        &[
            ("s/pat/rep/", "", "Substitute in current column"),
            ("s/pat/rep/g", "", "Substitute in all columns"),
            ("s/pat/rep/i", "", "Case-insensitive substitute"),
            ("s/pat/rep/gi", "", "All columns, case-insensitive"),
        ],
    ),
    (
        "Filtering & Sorting",
        &[
            ("sort <col> [asc|desc]", "", "Sort by column name"),
            ("filter <col> <pat>", "f", "Filter column by pattern"),
            ("exclude <col> <pat>", "e", "Exclude matches from column"),
            ("where <condition>", "", "Filter by expression: latency > 500 && code != 200"),
            ("let <name> = <expr>", "add-column", "Add a computed column: secs = ms / 1000"),
            ("agg <fn>(<col>), ...", "aggregate", "Per-group sum, avg, min, max, distinct"),
            ("bucket <col> <size>", "", "Group into time buckets: bucket time 5m"),
            ("bucket _arrival <size>", "", "The same, by when each row was read"),
            ("clear", "reset", "Reset sort, search, and columns"),
        ],
    ),
    ("Columns", &[("cols <c1|c2|...>", "columns", "Show only named columns"), ("cols all", "", "Show all columns")]),
    ("Navigation", &[(":<number>", "", "Jump to line number"), (":<number>%", "", "Jump to percentage of file")]),
    (
        "Files & Buffers",
        &[
            ("w [path]", "write", "Write buffer to file (prompts if no path)"),
            ("recipe [path]", "", "Export this view for nless --replay"),
            ("o <path>", "open", "Open file in new group"),
            ("q", "quit", "Close buffer or quit"),
            ("q!", "quit!", "Pipe to stdout and exit"),
        ],
    ),
    (
        "Settings",
        &[
            ("set theme <name>", "", "Switch theme"),
            ("set keymap <name>", "", "Switch keymap"),
            ("delim <d>", "delimiter", "Change delimiter"),
        ],
    ),
    ("Column Types", &[("type <col> <type>", "", "Set column type (numeric/date/string/auto)")]),
    ("Other", &[("help", "", "Show this help screen")]),
];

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

/// (key or command, alias, description) under a section name.
type Cat = (&'static str, Vec<(String, &'static str, &'static str)>);

fn keybinding_categories(app: &App) -> Vec<Cat> {
    CATEGORIES
        .iter()
        .map(|(n, es)| (*n, es.iter().map(|(id, k, d)| (resolve_key(app, *id, k), "", *d)).collect()))
        .collect()
}

fn ex_categories() -> Vec<Cat> {
    EX_CATEGORIES.iter().map(|(n, es)| (*n, es.iter().map(|(c, a, d)| (c.to_string(), *a, *d)).collect())).collect()
}

/// `_filter_categories`: entries with a field holding the query, any case.
fn filter_categories(cats: Vec<Cat>, query: &str) -> Vec<Cat> {
    let q = query.trim().to_lowercase();
    if q.is_empty() {
        return cats;
    }
    cats.into_iter()
        .map(|(n, es)| {
            let keep = es
                .into_iter()
                .filter(|(k, a, d)| [k.as_str(), a, d].iter().any(|f| f.to_lowercase().contains(&q)))
                .collect::<Vec<_>>();
            (n, keep)
        })
        .filter(|(_, es)| !es.is_empty())
        .collect()
}

/// `_split_columns`: five sections left unfiltered; balanced by rows while
/// searching.
fn split_columns(cats: Vec<Cat>, searching: bool) -> (Vec<Cat>, Vec<Cat>) {
    let mut cats = cats;
    if !searching {
        let right = cats.split_off(5.min(cats.len()));
        return (cats, right);
    }
    let total: usize = cats.iter().map(|(_, e)| e.len() + 2).sum();
    let mut rows = 0;
    for i in 0..cats.len() {
        let n = cats[i].1.len() + 2;
        if rows > 0 && (rows as f64 + n as f64 / 2.0) > total as f64 / 2.0 {
            let right = cats.split_off(i);
            return (cats, right);
        }
        rows += n;
    }
    (cats, vec![])
}

/// `text` as spans in `base`, with the case-insensitive matches of `q` in
/// `hit`.
fn highlighted(text: &str, q: &str, base: Style, hit: Style) -> Vec<Span<'static>> {
    if q.is_empty() {
        return vec![Span::styled(text.to_string(), base)];
    }
    let re = regex::RegexBuilder::new(&regex::escape(q)).case_insensitive(true).build().unwrap();
    let mut out = vec![];
    let mut last = 0;
    for m in re.find_iter(text) {
        if m.start() > last {
            out.push(Span::styled(text[last..m.start()].to_string(), base));
        }
        out.push(Span::styled(m.as_str().to_string(), hit));
        last = m.end();
    }
    if last < text.len() {
        out.push(Span::styled(text[last..].to_string(), base));
    }
    out
}

/// Cut `spans` into lines of at most `w` columns, breaking at spaces as Rich
/// does, the first `first` columns wide.
pub(crate) fn wrap_spans(spans: Vec<Span<'static>>, w: usize) -> Vec<Vec<Span<'static>>> {
    let w = w.max(1);
    // words: runs of non-space chars with their styles, plus the space after
    let mut cells: Vec<(char, Style)> = vec![];
    for s in &spans {
        for c in s.content.chars() {
            cells.push((c, s.style));
        }
    }
    let total: usize = cells.iter().map(|(c, _)| c.width().unwrap_or(0)).sum();
    if total <= w {
        return vec![spans];
    }
    let mut lines: Vec<Vec<(char, Style)>> = vec![];
    let mut line: Vec<(char, Style)> = vec![];
    let mut lw = 0;
    let mut i = 0;
    while i < cells.len() {
        // the next word and its trailing spaces
        let mut j = i;
        while j < cells.len() && cells[j].0 != ' ' {
            j += 1;
        }
        let word = &cells[i..j];
        let ww: usize = word.iter().map(|(c, _)| c.width().unwrap_or(0)).sum();
        if lw > 0 && lw + ww > w {
            while line.last().is_some_and(|(c, _)| *c == ' ') {
                line.pop();
            }
            lines.push(std::mem::take(&mut line));
            lw = 0;
        }
        for &(c, st) in word {
            let cw = c.width().unwrap_or(0);
            if lw + cw > w {
                lines.push(std::mem::take(&mut line));
                lw = 0;
            }
            line.push((c, st));
            lw += cw;
        }
        let mut k = j;
        while k < cells.len() && cells[k].0 == ' ' {
            if lw > 0 && lw < w {
                line.push(cells[k]);
                lw += 1;
            }
            k += 1;
        }
        i = k;
    }
    while line.last().is_some_and(|(c, _)| *c == ' ') {
        line.pop();
    }
    if !line.is_empty() {
        lines.push(line);
    }
    lines
        .into_iter()
        .map(|cs| {
            let mut out: Vec<Span<'static>> = vec![];
            for (c, st) in cs {
                match out.last_mut() {
                    Some(s) if s.style == st => s.content.to_mut().push(c),
                    _ => out.push(Span::styled(c.to_string(), st)),
                }
            }
            out
        })
        .collect()
}

/// `_add_category_rows` in a Rich table of a right-justified `key_w` key
/// column and the description, `width` columns at most. Lines and their
/// widths.
fn category_table(app: &App, cats: &[Cat], query: &str, key_w: usize, width: usize) -> (Vec<Line<'static>>, usize) {
    let accent = Style::default().fg(color(app, "accent")).add_modifier(Modifier::BOLD);
    let hl = Style::default().fg(color(app, "highlight"));
    let muted = Style::default().fg(color(app, "muted"));
    let plain = Style::default().fg(FG);
    let hit = Style::default().fg(color(app, "search_match_fg")).bg(color(app, "search_match_bg"));
    let q = query.trim();
    let desc_x = key_w + 2;
    let natural = cats
        .iter()
        .flat_map(|(n, es)| {
            std::iter::once(n.width()).chain(
                es.iter().map(|(_, a, d)| d.width() + if a.is_empty() { 0 } else { format!(" (alias: {a})").width() }),
            )
        })
        .max()
        .unwrap_or(0);
    let table_w = (desc_x + natural).min(width.max(desc_x + 1));
    let desc_w = table_w - desc_x;
    let mut out = vec![];
    for (i, (name, entries)) in cats.iter().enumerate() {
        for l in wrap_spans(vec![Span::styled(name.to_string(), accent)], desc_w) {
            let mut v = vec![Span::raw(" ".repeat(desc_x))];
            v.extend(l);
            out.push(Line::from(v));
        }
        for (key, alias, desc) in entries {
            // the key, right-justified and cut with an ellipsis
            let key = if key.width() > key_w {
                let mut s = String::new();
                for c in key.chars() {
                    if s.width() + c.width().unwrap_or(0) + 1 > key_w {
                        break;
                    }
                    s.push(c);
                }
                s + "…"
            } else {
                key.clone()
            };
            let mut kspans = vec![Span::raw(" ".repeat(key_w - key.width()))];
            kspans.extend(highlighted(&key, q, hl, hit));
            let mut d = highlighted(desc, q, plain, hit);
            if !alias.is_empty() {
                // the alias is matched as part of the description text
                let full = format!("{desc} (alias: {alias})");
                d = highlighted(&full, q, plain, hit);
                let mut pos = 0;
                let split = desc.len();
                let mut fixed = vec![];
                for s in d {
                    let end = pos + s.content.len();
                    if end <= split || s.style == hit {
                        fixed.push(s);
                    } else if pos >= split {
                        fixed.push(Span::styled(s.content.into_owned(), muted));
                    } else {
                        let (a, b) = s.content.split_at(split - pos);
                        fixed.push(Span::styled(a.to_string(), s.style));
                        fixed.push(Span::styled(b.to_string(), muted));
                    }
                    pos = end;
                }
                d = fixed;
            }
            for (j, l) in wrap_spans(d, desc_w).into_iter().enumerate() {
                let mut v = if j == 0 { kspans.clone() } else { vec![Span::raw(" ".repeat(key_w))] };
                v.push(Span::raw("  "));
                v.extend(l);
                out.push(Line::from(v));
            }
        }
        if i + 1 < cats.len() {
            out.push(Line::raw(""));
        }
    }
    (out, table_w)
}

/// The Keybindings tab's body: two tables side by side, as Rich `Columns`
/// does with `padding=(0, 3)`, or stacked when they don't fit.
fn keys_body(app: &App, query: &str, width: usize) -> Vec<Line<'static>> {
    let cats = filter_categories(keybinding_categories(app), query);
    if cats.is_empty() {
        return vec![Line::styled(format!("  No keybindings match {}", crate::batch::py_repr(query.trim())), Style::default().fg(color(app, "muted")))];
    }
    let (left, right) = split_columns(cats, !query.trim().is_empty());
    let (l, lw) = category_table(app, &left, query, 12, width);
    if right.is_empty() {
        return l;
    }
    let (r, rw) = category_table(app, &right, query, 12, width);
    // Rich `Columns` puts the right table 3 columns past the left one
    let eq = lw;
    if lw + 3 + rw > width {
        let mut out = l;
        out.extend(r);
        return out;
    }
    (0..l.len().max(r.len()))
        .map(|i| {
            let mut spans: Vec<Span<'static>> = vec![];
            let mut w = 0;
            if let Some(line) = l.get(i) {
                w = line.width();
                spans.extend(line.spans.iter().cloned());
            }
            if let Some(line) = r.get(i) {
                spans.push(Span::raw(" ".repeat(eq + 3 - w)));
                spans.extend(line.spans.iter().cloned());
            }
            Line::from(spans)
        })
        .collect()
}

fn ex_body(app: &App, query: &str, width: usize) -> Vec<Line<'static>> {
    let cats = filter_categories(ex_categories(), query);
    if cats.is_empty() {
        return vec![Line::styled(format!("  No commands match {}", crate::batch::py_repr(query.trim())), Style::default().fg(color(app, "muted")))];
    }
    category_table(app, &cats, query, 22, width).0
}

// ------------------------------------------------------------------ markdown

/// Inline markdown: `code`, **bold**, *italic*.
fn inline(text: &str, base: Style) -> Vec<Span<'static>> {
    let code = Style::default().fg(Color::Rgb(0x58, 0xd1, 0xeb)).bg(Color::Rgb(0x1a, 0x1a, 0x1a)).add_modifier(Modifier::BOLD);
    let mut out: Vec<Span<'static>> = vec![];
    let mut rest = text;
    let mut buf = String::new();
    let flush = |buf: &mut String, out: &mut Vec<Span<'static>>| {
        if !buf.is_empty() {
            out.push(Span::styled(std::mem::take(buf), base));
        }
    };
    while let Some(c) = rest.chars().next() {
        let delim = if rest.starts_with("**") { Some(("**", base.add_modifier(Modifier::BOLD))) } else if c == '`' { Some(("`", code)) } else if c == '*' { Some(("*", base.add_modifier(Modifier::ITALIC))) } else { None };
        if let Some((d, st)) = delim {
            if let Some(end) = rest[d.len()..].find(d) {
                flush(&mut buf, &mut out);
                out.push(Span::styled(rest[d.len()..d.len() + end].to_string(), st));
                rest = &rest[d.len() * 2 + end..];
                continue;
            }
        }
        buf.push(c);
        rest = &rest[c.len_utf8()..];
    }
    flush(&mut buf, &mut out);
    out
}

/// Rich `Markdown` as Textual shows it: headings, bullets and paragraphs,
/// blocks a blank line apart.
fn markdown_lines(md: &str, width: usize) -> Vec<Line<'static>> {
    let plain = Style::default().fg(FG);
    let mut out: Vec<Line<'static>> = vec![];
    let mut para: Vec<&str> = vec![];
    let mut in_list = false;
    let gap = |out: &mut Vec<Line<'static>>| {
        if !out.is_empty() && out.last().is_some_and(|l: &Line| l.width() > 0) {
            out.push(Line::raw(""));
        }
    };
    let flush_para = |para: &mut Vec<&str>, out: &mut Vec<Line<'static>>| {
        if para.is_empty() {
            return;
        }
        gap(out);
        let text = para.join(" ");
        para.clear();
        for l in wrap_spans(inline(&text, plain), width) {
            out.push(Line::from(l));
        }
    };
    for raw in md.lines() {
        let line = raw.trim_end();
        if line.trim().is_empty() {
            flush_para(&mut para, &mut out);
            in_list = false;
            continue;
        }
        let hashes = line.chars().take_while(|c| *c == '#').count();
        if (1..=6).contains(&hashes) && line[hashes..].starts_with(' ') {
            flush_para(&mut para, &mut out);
            in_list = false;
            gap(&mut out);
            let text = line[hashes..].trim().to_string();
            let st = match hashes {
                1 => Style::default().fg(FG).add_modifier(Modifier::BOLD | Modifier::UNDERLINED),
                2 => Style::default().fg(Color::Rgb(0xfd, 0x5f, 0xf1)).add_modifier(Modifier::UNDERLINED),
                3 => Style::default().fg(Color::Rgb(0xf4, 0x00, 0x5f)).add_modifier(Modifier::BOLD),
                _ => Style::default().fg(Color::Rgb(0xfd, 0x5f, 0xf1)).add_modifier(Modifier::ITALIC),
            };
            if hashes == 1 {
                let pad = width.saturating_sub(text.width()) / 2;
                out.push(Line::from(vec![Span::raw(" ".repeat(pad)), Span::styled(text, st)]));
            } else {
                out.push(Line::styled(text, st));
            }
            out.push(Line::raw(""));
            continue;
        }
        let t = line.trim_start();
        if let Some(item) = t.strip_prefix("- ").or_else(|| t.strip_prefix("* ")) {
            flush_para(&mut para, &mut out);
            if !in_list {
                gap(&mut out);
            }
            in_list = true;
            for (j, l) in wrap_spans(inline(item.trim(), plain), width.saturating_sub(3)).into_iter().enumerate() {
                let mut v = if j == 0 {
                    vec![Span::raw(" "), Span::styled("•", Style::default().fg(FG).add_modifier(Modifier::BOLD)), Span::raw(" ")]
                } else {
                    vec![Span::raw("   ")]
                };
                v.extend(l);
                out.push(Line::from(v));
            }
            continue;
        }
        if in_list && raw.starts_with("  ") {
            // a continuation of the last bullet
            if let Some(last) = out.last_mut() {
                last.spans.push(Span::styled(format!(" {}", t), plain));
            }
            continue;
        }
        in_list = false;
        para.push(t);
    }
    flush_para(&mut para, &mut out);
    while out.last().is_some_and(|l| l.width() == 0) {
        out.pop();
    }
    out
}

// ------------------------------------------------------------------ settings

/// SETTINGS (settings.py): name, description, kind.
const SETTINGS: [(&str, &str); 4] = [
    ("theme", "Colors for the table, status bar and help"),
    ("keymap", "Keybinding preset"),
    ("show_getting_started", "Show the getting-started screen at launch"),
    ("status_format", "Status bar layout: Rich markup with {variables}. Enter applies."),
];

/// Focus indices of the Config tab's controls, top to bottom.
const F_THEME: usize = 0;
const F_KEYMAP: usize = 1;
const F_SWITCH: usize = 2;
const F_INPUT: usize = 3;
const F_RESET: usize = 4;
const N_CONTROLS: usize = 5;

/// The setting a control belongs to.
fn setting_of(focus: usize) -> usize {
    match focus {
        F_THEME => 0,
        F_KEYMAP => 1,
        F_SWITCH => 2,
        _ => 3,
    }
}

fn choices(app: &App, setting: usize) -> Vec<String> {
    let (mut v, saved): (Vec<String>, &str) = if setting == 0 {
        (crate::config::all_themes().into_keys().collect(), &app.config.theme)
    } else {
        (crate::config::all_keymaps().into_keys().collect(), &app.config.keymap)
    };
    v.sort();
    if !v.iter().any(|c| c == saved) {
        v.insert(0, saved.to_string());
    }
    v
}

/// The open dropdown of a select.
#[derive(Clone, Debug)]
struct Dropdown {
    setting: usize,
    items: Vec<String>,
    highlight: usize,
    top: usize,
}

/// `apply_setting`: check, apply and save one setting; false when refused.
fn apply_setting(app: &mut App, name: &str, value: &str) -> bool {
    match name {
        "theme" => {
            if value == app.config.theme {
                return true;
            }
            if !crate::config::all_themes().contains_key(value) {
                app.notify(format!("Unknown theme: {value}"), Severity::Error);
                return false;
            }
            crate::actions::apply_theme(app, value);
        }
        "keymap" => {
            if value == app.config.keymap {
                return true;
            }
            if !crate::config::all_keymaps().contains_key(value) {
                app.notify(format!("Unknown keymap: {value}"), Severity::Error);
                return false;
            }
            crate::actions::apply_keymap(app, value);
        }
        "show_getting_started" => {
            let v = value == "true";
            if v == app.config.show_getting_started {
                return true;
            }
            app.config.show_getting_started = v;
            let _ = app.config.save();
            app.notify("Saved show_getting_started", Severity::Info);
        }
        _ => {
            if value == app.config.status_format {
                return true;
            }
            if let Some(e) = crate::statusbar::status_format_error(app, value) {
                app.notify(e, Severity::Error);
                return false;
            }
            app.config.status_format = value.to_string();
            let _ = app.config.save();
            app.dirty = true;
            app.notify("Saved status_format", Severity::Info);
        }
    }
    true
}

// ------------------------------------------------------------------ state

#[derive(Clone, Debug, Default)]
pub struct HelpState {
    pub tab: usize,
    scrolls: [usize; 4],
    /// The search boxes of the first two tabs, when shown.
    search: [Option<TextBox>; 2],
    /// Whether the active tab's search box has the focus.
    search_focus: bool,
    /// The focused control on the Config tab.
    focus: usize,
    fmt: TextBox,
    dropdown: Option<Dropdown>,
}

impl HelpState {
    pub fn new(app: &App) -> Self {
        HelpState { fmt: TextBox::new(&app.config.status_format), ..Default::default() }
    }

    /// Text typed into the focused box, if one has the focus.
    pub fn paste(&mut self, text: &str) {
        if self.search_focus && self.tab < 2 {
            if let Some(tb) = self.search[self.tab].as_mut() {
                tb.paste(text);
                self.scrolls[self.tab] = 0;
            }
        } else if self.tab == CONFIG_TAB && self.focus == F_INPUT && self.dropdown.is_none() {
            self.fmt.paste(text);
        }
    }
}

// ------------------------------------------------------------------ drawing

fn put(buf: &mut Buffer, x: u16, y: u16, s: &str, st: Style) {
    buf.set_string(x, y, s, st);
}

/// A Textual `Select` (40 wide) at `x`, `y`: its value and arrow.
fn draw_select(buf: &mut Buffer, x: u16, y: u16, value: &str, focused: bool, open: bool) {
    let (border, inner_bg, arrow) = if focused {
        (PRIMARY, INPUT_BG, Color::Rgb(0x83, 0x83, 0x83))
    } else {
        (Color::Rgb(0x19, 0x19, 0x19), SURFACE, Color::Rgb(0x7f, 0x7f, 0x7f))
    };
    let w = 40u16;
    for (dy, mid) in [(0u16, "▔"), (1, " "), (2, "▁")] {
        buf[(x, y + dy)].set_symbol("▊").set_style(Style::default().fg(BG).bg(border));
        for xx in x + 1..x + w - 1 {
            buf[(xx, y + dy)].set_symbol(mid).set_style(Style::default().fg(if dy == 1 { FG } else { border }).bg(inner_bg));
        }
        buf[(x + w - 1, y + dy)].set_symbol("▎").set_style(Style::default().fg(border).bg(BG));
    }
    buf.set_stringn(x + 3, y + 1, value, 33, Style::default().fg(FG).bg(inner_bg));
    buf[(x + 36, y + 1)].set_symbol(if open { "▲" } else { "▼" }).set_style(Style::default().fg(arrow).bg(inner_bg));
}

/// A Textual `Switch` (10 wide).
fn draw_switch(buf: &mut Buffer, x: u16, y: u16, on: bool, focused: bool) {
    let (border, inner_bg) = if focused { (PRIMARY, INPUT_BG) } else { (Color::Rgb(0x19, 0x19, 0x19), SURFACE) };
    for (dy, mid) in [(0u16, "▔"), (1, " "), (2, "▁")] {
        buf[(x, y + dy)].set_symbol("▊").set_style(Style::default().fg(BG).bg(border));
        for xx in x + 1..x + 9 {
            buf[(xx, y + dy)].set_symbol(mid).set_style(Style::default().fg(border).bg(inner_bg));
        }
        buf[(x + 9, y + dy)].set_symbol("▎").set_style(Style::default().fg(border).bg(BG));
    }
    let dark = Color::Rgb(0x00, 0x0f, 0x18);
    let (a, b) = if on { (dark, Color::Rgb(0x4e, 0xbf, 0x71)) } else { (Color::Rgb(0x24, 0x2f, 0x38), dark) };
    for dx in 3..5 {
        buf[(x + dx, y + 1)].set_symbol(" ").set_style(Style::default().bg(a));
    }
    for dx in 5..7 {
        buf[(x + dx, y + 1)].set_symbol(" ").set_style(Style::default().bg(b));
    }
}

/// A Textual `Button` "Reset" (9 wide).
fn draw_button(buf: &mut Buffer, x: u16, y: u16, focused: bool) {
    let bg = if focused { INPUT_BG } else { SURFACE };
    for dx in 0..9 {
        buf[(x + dx, y)].set_symbol("▔").set_style(Style::default().fg(Color::Rgb(0x2d, 0x2d, 0x2d)).bg(bg));
        buf[(x + dx, y + 1)].set_symbol(" ").set_style(Style::default().fg(FG).bg(bg));
        buf[(x + dx, y + 2)].set_symbol("▁").set_style(Style::default().fg(Color::Rgb(0x0d, 0x0d, 0x0d)).bg(bg));
    }
    if focused {
        put(buf, x + 1, y + 1, " Reset ", Style::default().fg(INPUT_BG).bg(FG).add_modifier(Modifier::BOLD));
    } else {
        put(buf, x + 2, y + 1, "Reset", Style::default().fg(FG).bg(bg).add_modifier(Modifier::BOLD));
    }
}

/// The Config tab's form, drawn into a scratch buffer of its full height,
/// with the controls' rects in it.
fn config_form(app: &App, h: &HelpState, width: u16) -> (Buffer, Vec<Rect>, usize) {
    let hl = Style::default().fg(color(app, "highlight"));
    let muted = Style::default().fg(color(app, "muted"));
    let rows = 2 + 5 * SETTINGS.len() as u16;
    let mut b = Buffer::empty(Rect::new(0, 0, width, rows));
    b.set_style(b.area, crate::textual::base());
    let path = format!("  {} · changes apply and are saved right away", crate::config::Config::path().display());
    b.set_stringn(0, 0, &path, width as usize, muted);
    let on_cfg = h.tab == CONFIG_TAB && !h.search_focus;
    let focused = |f: usize| on_cfg && h.dropdown.is_none() && h.focus == f;
    let mut rects = vec![];
    let right = width.saturating_sub(2);
    let mut input_w = 0;
    for (i, (name, desc)) in SETTINGS.iter().enumerate() {
        let y = 2 + 5 * i as u16;
        b.set_stringn(2, y + 1, name, 24, hl);
        b.set_stringn(26, y + 3, desc, right.saturating_sub(26) as usize, muted);
        match i {
            0 | 1 => {
                let v = if i == 0 { &app.config.theme } else { &app.config.keymap };
                let open = h.dropdown.as_ref().is_some_and(|d| d.setting == i);
                if right >= 66 {
                    draw_select(&mut b, 26, y, v, focused(i), open);
                }
                rects.push(Rect::new(26, y, 40, 3));
            }
            2 => {
                if right >= 36 {
                    draw_switch(&mut b, 26, y, app.config.show_getting_started, focused(F_SWITCH));
                }
                rects.push(Rect::new(26, y, 10, 3));
            }
            _ => {
                let bx = right.saturating_sub(9).max(32);
                let iw = bx.saturating_sub(26);
                input_w = crate::textual::input_text_width(iw);
                if right >= 41 {
                    draw_textbox(&mut b, Rect::new(26, y, iw, 3), &h.fmt, "", focused(F_INPUT));
                    draw_button(&mut b, bx, y, focused(F_RESET));
                }
                rects.push(Rect::new(26, y, iw, 3));
                rects.push(Rect::new(bx, y, 9, 3));
            }
        }
    }
    (b, rects, input_w)
}

/// Paint `lines` from `top` into `area`.
fn draw_lines(buf: &mut Buffer, area: Rect, lines: &[Line], top: usize) {
    for (r, line) in lines.iter().skip(top).take(area.height as usize).enumerate() {
        buf.set_line(area.x, area.y + r as u16, line, area.width);
    }
}

/// The vertical scrollbar: a `$panel`-dark track and the thumb.
pub(crate) fn scrollbar(buf: &mut Buffer, x: u16, y: u16, size: usize, virtual_size: usize, position: usize) {
    for r in 0..size as u16 {
        for dx in 0..2 {
            let c = &mut buf[(x + dx, y + r)];
            c.reset();
            c.set_style(Style::default().bg(crate::textual::GUTTER));
        }
    }
    crate::textual::scrollbar(buf, x, y, size, virtual_size, position);
}

pub fn draw_help(f: &mut Frame, app: &App, area: Rect) {
    let Some(h) = &app.help else { return };
    let buf = f.buffer_mut();
    crate::textual::fill(buf, area);
    if area.width < 20 || area.height < 6 {
        return;
    }
    let accent = color(app, "accent");
    let muted = Style::default().fg(color(app, "muted"));
    let mut g = Geom::default();
    // the close column
    let cw = area.width - 3;
    for y in area.top()..area.bottom() {
        for x in area.x + cw..area.right() {
            buf[(x, y)].set_symbol(" ").set_style(Style::default().fg(FG).bg(SURFACE));
        }
    }
    put(buf, area.x + cw, area.y + 1, " x ", Style::default().fg(accent).bg(SURFACE).add_modifier(Modifier::BOLD));
    g.close = Some(Rect::new(area.x + cw, area.y, 3, area.height));
    // tabs and their underline
    let tabs = help_tabs();
    let mut x = area.x;
    let mut hl = None;
    for (i, name) in tabs.iter().enumerate() {
        let w = name.width() as u16 + 2;
        let st = Style::default().fg(if i == h.tab { FG } else { DISABLED }).bg(BG);
        if x + w <= area.x + cw {
            put(buf, x + 1, area.y, name, st);
        }
        g.tabs.push((x, x + w));
        if i == h.tab {
            hl = Some(((x - area.x) as usize + 1, (x - area.x + w) as usize - 1));
        }
        x += w;
    }
    let under = crate::ui::underline_bar(cw as usize, hl, Style::default().fg(PRIMARY).bg(BG), Style::default().fg(Color::Rgb(0x26, 0x26, 0x26)).bg(BG));
    buf.set_line(area.x, area.y + 1, &Line::from(under), cw);
    // the footer
    put(buf, area.x + 1, area.bottom() - 1, "q to close · h/l to switch tabs · / to search", muted.bg(BG));
    // the search box
    let mut top_y = area.y + 2;
    if h.tab < 2 {
        if let Some(tb) = &h.search[h.tab] {
            let ph = if h.tab == KEYS_TAB { "Search keys and descriptions" } else { "Search commands and descriptions" };
            draw_textbox(buf, Rect::new(area.x + 2, top_y, cw.saturating_sub(4), 3), tb, ph, h.search_focus);
            top_y += 3;
        }
    }
    let view_h = (area.bottom() - 1).saturating_sub(top_y) as usize;
    g.view_h = view_h;
    if view_h == 0 {
        GEOM.with(|c| *c.borrow_mut() = g);
        return;
    }
    let full_w = cw as usize;
    let scroll = h.scrolls[h.tab];
    if h.tab == CONFIG_TAB {
        let (form, _, _) = config_form(app, h, cw);
        let total = form.area.height as usize;
        let over = total > view_h;
        let w = if over { cw - 2 } else { cw };
        let (form, rects, input_w) = if over { config_form(app, h, w) } else { (form, config_form(app, h, w).1, config_form(app, h, w).2) };
        g.input_w = input_w;
        let max = total.saturating_sub(view_h);
        g.max[CONFIG_TAB] = max;
        let top = scroll.min(max);
        for r in 0..view_h.min(total - top) {
            for x in 0..w {
                let src = &form[(x, (top + r) as u16)];
                buf[(area.x + x, top_y + r as u16)] = src.clone();
            }
        }
        if over {
            scrollbar(buf, area.x + w, top_y, view_h, total, top);
        }
        g.controls = rects
            .iter()
            .map(|r| {
                let y = r.y as i32 - top as i32;
                (y >= 0 && (y as usize) + 3 <= view_h).then(|| Rect::new(area.x + r.x, top_y + y as u16, r.width, 3))
            })
            .collect();
        g.view = Rect::new(area.x, top_y, w, view_h as u16);
        // the open dropdown, over everything
        if let Some(d) = &h.dropdown {
            let sel = rects[d.setting];
            let sy = top_y as i32 + sel.y as i32 - top as i32 + 3;
            let n = d.items.len().min(10);
            DROP_ROWS.with(|c| c.set(n));
            let oy = (sy.max(0) as u16).min(area.bottom().saturating_sub(n as u16 + 2));
            let ox = area.x + sel.x;
            let border = Style::default().fg(PRIMARY).bg(BG);
            for (dy, mid) in [(0u16, "▔"), (n as u16 + 1, "▁")] {
                buf[(ox, oy + dy)].set_symbol("▊").set_style(Style::default().fg(BG).bg(PRIMARY));
                for xx in ox + 1..ox + 39 {
                    buf[(xx, oy + dy)].set_symbol(mid).set_style(Style::default().fg(PRIMARY).bg(INPUT_BG));
                }
                buf[(ox + 39, oy + dy)].set_symbol("▎").set_style(border);
            }
            for r in 0..n {
                let y = oy + 1 + r as u16;
                buf[(ox, y)].set_symbol("▊").set_style(Style::default().fg(BG).bg(PRIMARY));
                for xx in ox + 1..ox + 39 {
                    buf[(xx, y)].set_symbol(" ").set_style(Style::default().fg(FG).bg(INPUT_BG));
                }
                buf[(ox + 39, y)].set_symbol("▎").set_style(border);
                let i = d.top + r;
                let Some(item) = d.items.get(i) else { continue };
                let mut st = Style::default().fg(FG).bg(INPUT_BG);
                if i == d.highlight {
                    st = Style::default().fg(Color::Rgb(0xdd, 0xed, 0xf9)).bg(PRIMARY).add_modifier(Modifier::BOLD);
                    for xx in ox + 2..ox + 38 {
                        buf[(xx, y)].set_style(Style::default().bg(PRIMARY));
                    }
                }
                buf.set_stringn(ox + 3, y, item, 34, st);
                g.items.push((y, ox + 1, ox + 39, i));
            }
            if d.items.len() > n {
                scrollbar(buf, ox + 37, oy + 1, n, d.items.len(), d.top);
            }
        }
        GEOM.with(|c| *c.borrow_mut() = g);
        return;
    }
    let query = if h.tab < 2 { h.search[h.tab].as_ref().map_or("", |t| t.value.as_str()) } else { "" };
    let build = |w: usize| -> Vec<Line<'static>> {
        let mut lines = vec![];
        match h.tab {
            KEYS_TAB => {
                lines.push(Line::styled(format!("  keymap: {}", app.bindings.name), muted));
                lines.extend(keys_body(app, query, w));
            }
            EX_TAB => {
                lines.push(Line::styled("  Press : to open ex-mode prompt", muted));
                lines.extend(ex_body(app, query, w));
            }
            _ => {
                lines.push(Line::styled(format!("  v{}", crate::app::VERSION), Style::default().fg(accent).add_modifier(Modifier::BOLD)));
                lines.extend(markdown_lines(release_notes().unwrap_or(""), w));
            }
        }
        lines
    };
    let mut lines = build(full_w);
    let mut w = full_w;
    if lines.len() > view_h {
        w = full_w - 2;
        lines = build(w);
    }
    let max = lines.len().saturating_sub(view_h);
    g.max[h.tab] = max;
    let top = scroll.min(max);
    let view = Rect::new(area.x, top_y, w as u16, view_h as u16);
    g.view = view;
    draw_lines(buf, view, &lines, top);
    if lines.len() > view_h {
        scrollbar(buf, area.x + w as u16, top_y, view_h, lines.len(), top);
    }
    GEOM.with(|c| *c.borrow_mut() = g);
}

// ------------------------------------------------------------------ keys

fn switch_tab(h: &mut HelpState, to: usize) {
    h.tab = to;
    h.search_focus = false;
    h.dropdown = None;
    if to == CONFIG_TAB {
        h.focus = F_THEME;
        h.scrolls[CONFIG_TAB] = 0;
    }
}

/// Scroll the Config tab so the focused control shows, as `focus()` does.
fn reveal(h: &mut HelpState, g: &Geom) {
    let setting = setting_of(h.focus);
    let top = 2 + 5 * setting;
    let bottom = top + 3;
    let s = &mut h.scrolls[CONFIG_TAB];
    if top < *s {
        *s = top;
    } else if bottom > *s + g.view_h {
        *s = bottom.saturating_sub(g.view_h);
    }
    *s = (*s).min(g.max[CONFIG_TAB].max(*s));
}

fn move_focus(h: &mut HelpState, g: &Geom, to: usize) {
    if h.focus == F_INPUT && to != F_INPUT {
        h.fmt.all = false;
    }
    h.focus = to;
    if to == F_INPUT {
        h.fmt.focus();
    }
    reveal(h, g);
}

fn open_dropdown(app: &mut App) {
    let setting = setting_of(app.help.as_ref().unwrap().focus);
    let items = choices(app, setting);
    let cur = if setting == 0 { &app.config.theme } else { &app.config.keymap };
    let highlight = items.iter().position(|c| c == cur).unwrap_or(0);
    let top = highlight.saturating_sub(9);
    app.help.as_mut().unwrap().dropdown = Some(Dropdown { setting, items, highlight, top });
}

fn choose(app: &mut App, d: Dropdown) {
    let name = SETTINGS[d.setting].0;
    if let Some(v) = d.items.get(d.highlight) {
        apply_setting(app, name, &v.clone());
    }
}

fn dropdown_key(app: &mut App, key: &str) {
    let h = app.help.as_mut().unwrap();
    let d = h.dropdown.as_mut().unwrap();
    let n = d.items.len();
    let rows = DROP_ROWS.with(Cell::get).max(1);
    match key {
        "escape" => h.dropdown = None,
        "enter" | " " => {
            let d = h.dropdown.take().unwrap();
            choose(app, d);
            return;
        }
        "down" => d.highlight = (d.highlight + 1).min(n - 1),
        "up" => d.highlight = d.highlight.saturating_sub(1),
        "home" => d.highlight = 0,
        "end" => d.highlight = n - 1,
        "pagedown" => d.highlight = (d.highlight + rows).min(n - 1),
        "pageup" => d.highlight = d.highlight.saturating_sub(rows),
        _ => {}
    }
    if let Some(d) = h.dropdown.as_mut() {
        if d.highlight < d.top {
            d.top = d.highlight;
        } else if d.highlight >= d.top + rows {
            d.top = d.highlight + 1 - rows;
        }
    }
}

fn scroll_key(h: &mut HelpState, g: &Geom, key: &str) -> bool {
    let max = g.max[h.tab];
    let s = &mut h.scrolls[h.tab];
    *s = (*s).min(max);
    let page = g.view_h.max(1);
    match key {
        "j" | "down" => *s = (*s + 1).min(max),
        "k" | "up" => *s = s.saturating_sub(1),
        "ctrl+d" | "pagedown" => *s = (*s + page).min(max),
        "ctrl+u" | "pageup" => *s = s.saturating_sub(page),
        "g" | "home" => *s = 0,
        "G" | "end" => *s = max,
        _ => return false,
    }
    true
}

pub fn help_key(app: &mut App, key: &str) {
    let g = geom();
    let n = help_tabs().len();
    let h = app.help.as_mut().unwrap();
    if h.tab == CONFIG_TAB && h.dropdown.is_some() {
        dropdown_key(app, key);
        return;
    }
    // the search box of the first two tabs
    if h.search_focus && h.tab < 2 {
        let tab = h.tab;
        let tb = h.search[tab].get_or_insert_with(TextBox::default);
        match key {
            "escape" => {
                h.search[tab] = None;
                h.search_focus = false;
                h.scrolls[tab] = 0;
            }
            "enter" => {
                if tb.value.trim().is_empty() {
                    h.search[tab] = None;
                }
                h.search_focus = false;
            }
            _ => {
                if tb.key(key) {
                    h.scrolls[tab] = 0;
                }
            }
        }
        return;
    }
    if h.tab == CONFIG_TAB && h.focus == F_INPUT {
        match key {
            "escape" => {
                let saved = app.config.status_format.clone();
                h.fmt.set(&saved);
            }
            "enter" => {
                let v = h.fmt.value.clone();
                if apply_setting(app, "status_format", &v) {
                    let h = app.help.as_mut().unwrap();
                    h.fmt.set(&v);
                }
            }
            "down" | "tab" => move_focus(h, &g, F_RESET),
            "up" | "shift+tab" => move_focus(h, &g, F_SWITCH),
            k => {
                h.fmt.key(k);
            }
        }
        return;
    }
    match key {
        "q" => {
            app.help = None;
            return;
        }
        "l" => {
            switch_tab(h, (h.tab + 1) % n);
            return;
        }
        "h" => {
            switch_tab(h, (h.tab + n - 1) % n);
            return;
        }
        "/" if h.tab < 2 => {
            let tb = h.search[h.tab].get_or_insert_with(TextBox::default);
            tb.focus();
            h.search_focus = true;
            return;
        }
        _ => {}
    }
    if h.tab == CONFIG_TAB {
        match (key, h.focus) {
            ("j" | "tab", f) => move_focus(h, &g, (f + 1) % N_CONTROLS),
            ("k" | "shift+tab", f) => move_focus(h, &g, (f + N_CONTROLS - 1) % N_CONTROLS),
            ("enter" | " " | "down" | "up", F_THEME | F_KEYMAP) => open_dropdown(app),
            ("enter" | " ", F_SWITCH) => {
                let v = (!app.config.show_getting_started).to_string();
                apply_setting(app, "show_getting_started", &v);
            }
            ("enter" | " ", F_RESET) => {
                let d = crate::config::DEFAULT_STATUS_FORMAT;
                if apply_setting(app, "status_format", d) {
                    app.help.as_mut().unwrap().fmt.set(d);
                }
            }
            _ => {
                scroll_key(h, &g, key);
            }
        }
        return;
    }
    scroll_key(h, &g, key);
}

pub fn help_mouse(app: &mut App, m: &MouseEvent) {
    let g = geom();
    let Some(h) = app.help.as_mut() else { return };
    let (x, y) = (m.column, m.row);
    match m.kind {
        MouseEventKind::ScrollDown | MouseEventKind::ScrollUp => {
            let down = matches!(m.kind, MouseEventKind::ScrollDown);
            if let Some(d) = h.dropdown.as_mut() {
                let rows = DROP_ROWS.with(Cell::get);
                let max = d.items.len().saturating_sub(rows);
                d.top = if down { (d.top + 1).min(max) } else { d.top.saturating_sub(1) };
                return;
            }
            let max = g.max[h.tab];
            let s = &mut h.scrolls[h.tab];
            *s = if down { (*s).min(max).saturating_add(3).min(max) } else { (*s).min(max).saturating_sub(3) };
        }
        MouseEventKind::Down(MouseButton::Left) => {
            if h.dropdown.is_some() {
                if let Some(&(_, _, _, i)) = g.items.iter().find(|(iy, x0, x1, _)| *iy == y && x >= *x0 && x < *x1) {
                    let mut d = h.dropdown.take().unwrap();
                    d.highlight = i;
                    choose(app, d);
                } else {
                    h.dropdown = None;
                }
                return;
            }
            if g.close.is_some_and(|r| x >= r.x && x < r.right() && y >= r.y && y < r.bottom()) {
                app.help = None;
                return;
            }
            if y == 0 {
                if let Some(i) = g.tabs.iter().position(|(a, b)| x >= *a && x < *b) {
                    switch_tab(h, i);
                }
                return;
            }
            if h.tab == CONFIG_TAB {
                let hit = g.controls.iter().position(|r| r.is_some_and(|r| x >= r.x && x < r.right() && y >= r.y && y < r.bottom()));
                if let Some(i) = hit {
                    h.search_focus = false;
                    move_focus(h, &g, i);
                    match i {
                        F_THEME | F_KEYMAP => open_dropdown(app),
                        F_SWITCH => {
                            let v = (!app.config.show_getting_started).to_string();
                            apply_setting(app, "show_getting_started", &v);
                        }
                        F_RESET => {
                            let d = crate::config::DEFAULT_STATUS_FORMAT;
                            if apply_setting(app, "status_format", d) {
                                app.help.as_mut().unwrap().fmt.set(d);
                            }
                        }
                        _ => {}
                    }
                }
            } else if h.tab < 2 && h.search[h.tab].is_some() && y >= 2 && y < 5 {
                h.search_focus = true;
            } else {
                h.search_focus = false;
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn textbox_scrolls_only_when_focused() {
        let mut t = TextBox::new("");
        t.set("abcdefghij");
        assert_eq!(t.view(4, false).0, "abcd");
        assert_eq!(t.view(4, true).0, "hij");
        t.focus();
        t.key("x");
        assert_eq!(t.view(4, true).0, "x");
    }

    #[test]
    fn styled_title_line() {
        let mut b = Buffer::empty(Rect::new(0, 0, 20, 2));
        let l = vec![Line::styled("  v1".to_string(), Style::default().fg(Color::Red).add_modifier(Modifier::BOLD))];
        draw_lines(&mut b, Rect::new(0, 0, 20, 2), &l, 0);
        assert_eq!(b[(2, 0)].fg, Color::Red);
    }

    #[test]
    fn keys_shown_are_the_keymaps_own() {
        let key = |keymap: &str, id: Option<&str>, default: &str| {
            let l = crate::live_tests::live(&["-k", keymap]);
            resolve_key(&l.app, id, default)
        };
        assert_eq!(key("vim", Some("app.search"), "/"), "/");
        assert_eq!(key("less", Some("table.page_down"), "ctrl+d"), "space / f / ctrl+f");
        assert_eq!(key("emacs", Some("table.cursor_down"), "j"), "ctrl+n / down");
        assert_eq!(key("emacs", None, "1-9"), "1-9");
        assert_eq!(key("emacs", Some("buffer.sort"), "s"), "s");
    }
}
