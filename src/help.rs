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

/// (action id, key, description, words): the words are what the action is
/// called elsewhere (`cut`, `grep -v`, `order by`), found by a search of the
/// help and never shown; none where the description is the only name.
type Entry = (Option<&'static str>, &'static str, &'static str, &'static str);

/// KEYBINDING_CATEGORIES (keybindings.md §10.1), verbatim, with their words.
pub const CATEGORIES: &[(&str, &[Entry])] = &[
    (
        "Buffers",
        &[
            (None, "1-9", "Switch to buffer", "tab go"),
            (Some("app.show_tab_next"), "L", "Next buffer", "tab"),
            (Some("app.show_tab_previous"), "H", "Previous buffer", "tab"),
            (Some("app.close_active_buffer"), "q", "Close buffer or quit", "exit tab"),
            (Some("app.pipe_and_exit"), "Q", "Quit (pipe output if piped)", "exit stdout print"),
            (Some("app.add_buffer"), "N", "New buffer", "tab create"),
            (Some("app.rename_buffer"), "r", "Rename buffer", "tab name title"),
            (Some("app.merge_buffers"), "M", "Merge with another buffer", "join concat union combine append tab"),
        ],
    ),
    (
        "Groups",
        &[
            (Some("app.show_group_next"), "}", "Next group", ""),
            (Some("app.show_group_previous"), "{", "Previous group", ""),
            (Some("app.rename_group"), "R", "Rename group", "name title"),
            (Some("app.open_file"), "O", "Open file", "load add read"),
        ],
    ),
    (
        "Navigation",
        &[
            (Some("table.cursor_left"), "h / b / B", "Left", "column back"),
            (Some("table.cursor_right"), "l / w", "Right", "column forward"),
            (None, "left / right", "Scroll left / right", "sideways horizontal pan"),
            (Some("table.cursor_down"), "j", "Down", "row next"),
            (Some("table.cursor_up"), "k", "Up", "row"),
            (Some("table.scroll_to_beginning"), "0", "First column", "start beginning home"),
            (Some("table.scroll_to_end"), "$", "Last column", "end"),
            (Some("table.scroll_top"), "g", "First row", "top start beginning head home"),
            (Some("table.scroll_bottom"), "G", "Last row", "bottom end tail"),
            (Some("table.page_up"), "ctrl+u", "Page up", "scroll back"),
            (Some("table.page_down"), "ctrl+d", "Page down", "scroll forward"),
            (Some("buffer.jump_columns"), "c", "Jump to column", "goto go find"),
        ],
    ),
    (
        "Marks",
        &[
            (None, ":mark a-z", "Set mark at current row", "bookmark remember"),
            (None, "' + a-z", "Jump to mark", "bookmark goto go return"),
            (None, "''", "Jump to previous position", "back return goto"),
        ],
    ),
    (
        "Column Visibility",
        &[
            (Some("app.filter_columns"), "C", "Show/hide columns", "select choose pick cut visible"),
            (Some("app.toggle_arrival"), "A", "Toggle arrival timestamps", "time received when clock"),
            (Some("buffer.pin_column"), "m", "Pin/unpin column", "freeze lock sticky fix"),
            (Some("buffer.hide_column"), "X", "Hide column", "remove delete drop cut"),
            (Some("buffer.move_column_right"), ">", "Move column right", "reorder rearrange swap order"),
            (Some("buffer.move_column_left"), "<", "Move column left", "reorder rearrange swap order"),
        ],
    ),
    ("Pivoting", &[(Some("app.mark_unique"), "U", "Mark column as key", "group pivot uniq unique distinct count composite aggregate dedupe"), (None, "enter", "Drill into pivot", "open expand detail rows group")]),
    (
        "Filtering",
        &[
            (Some("app.filter"), "f", "Filter column", "grep where keep match only include"),
            (Some("app.filter_cursor_word"), "F", "Filter by cursor word", "grep where keep cell value"),
            (Some("app.exclude_filter"), "e", "Exclude from column", "grep -v remove drop reject not without"),
            (Some("app.exclude_filter_cursor_word"), "E", "Exclude by cursor word", "grep -v remove drop reject not cell value"),
            (Some("app.filter_any"), "|", "Filter all columns", "grep where keep any anywhere"),
            (Some("app.search_to_filter"), "&", "Search to filter", "grep keep matches convert"),
            (Some("app.time_window"), "@", "Time window / timestamp conversion", "since last recent range between date timezone tz utc epoch"),
        ],
    ),
    (
        "Searching & Highlighting",
        &[
            (Some("app.search"), "/", "Search", "find grep regex look"),
            (Some("buffer.search_cursor_word"), "*", "Search cursor word", "find cell value"),
            (Some("buffer.next_search"), "n", "Next match", "find result forward"),
            (Some("buffer.previous_search"), "p", "Previous match", "find result back"),
            (Some("app.add_highlight"), "+", "Pin search as highlight (clears all if no search)", "color colour mark keep"),
            (Some("app.navigate_highlight"), "-", "Navigate, recolor, or remove pinned highlights", "color colour delete jump"),
        ],
    ),
    (
        "Sorting & Analysis",
        &[
            (Some("buffer.sort"), "s", "Sort column", "order ascending descending asc desc rank"),
            (Some("buffer.aggregations"), "a", "Column aggregations (count, sum, avg, min, max)", "total average mean stats statistics summary summarize"),
            (Some("buffer.row_accounting"), "=", "Row accounting (recount the view from its source)", "verify check audit reconcile total dropped"),
            (Some("buffer.view_recipe"), "V", "Recipe (how this view was built, step by step)", "history audit explain provenance query"),
            (Some("app.agent_log"), "o", "Agent log (what agents did in this session)", "audit history actions ai mcp claude"),
            (Some("app.next_example"), ".", "Go to the next row an agent marked", "example note show ai mcp claude"),
            (Some("app.exmode"), ":", "Ex mode (s/, sort, filter, w, q, ...)", "command prompt colon vim"),
        ],
    ),
    ("Output", &[(Some("app.write_to_file"), "W", "Write to file", "save export tee output dump csv"), (Some("buffer.copy"), "y", "Copy cell", "yank clipboard")]),
    ("Shell Commands", &[(Some("app.run_command"), "!", "Run shell command", "exec execute pipe bash sh process")]),
    (
        "Delimiter / File Parsing",
        &[
            (Some("app.delimiter"), "D", "Change delimiter", "separator csv tsv tab comma parse regex raw json split"),
            (Some("app.column_delimiter"), "d", "Split column", "cut awk separate divide parse extract delimiter regex"),
            (Some("app.detect_log_format"), "P", "Choose format or delimiter", "log parse detect pattern regex layout saved"),
            (Some("app.toggle_header"), "^", "First line: header or row (columns numbered)", "headerless names titles heading"),
        ],
    ),
    ("JSON", &[(Some("app.json_header"), "J", "Extract JSON key", "jq field parse flatten nested path")]),
    ("Tail Mode", &[(Some("buffer.toggle_tail"), "t", "Toggle tail mode", "follow -f live stream bottom autoscroll"), (Some("buffer.reset_highlights"), "x", "Reset highlights", "clear new green")]),
    ("Excluded Lines", &[(Some("buffer.view_unparsed_logs"), "~", "View excluded lines", "skipped unparsed rejected dropped errors bad malformed")]),
    ("Appearance", &[(Some("app.select_theme"), "T", "Select theme", "color colour dark light scheme"), (Some("app.select_keymap"), "K", "Select keymap", "keys bindings shortcuts vim emacs")]),
    (
        "Sessions & Views",
        &[(Some("app.session_menu"), "S", "Save, load, or delete sessions", "restore resume state workspace"), (Some("app.view_menu"), "v", "Save, load, or delete views", "layout restore preset filters")],
    ),
    ("Help", &[(Some("app.help"), "?", "Show help", "keys bindings shortcuts docs manual"), (Some("app.caption"), "#", "Show caption overlay", "demo keystrokes screencast")]),
];


/// EXMODE_CATEGORIES (§10.2): (command, alias, description, words).
pub const EX_CATEGORIES: &[(&str, &[(&str, &str, &str, &str)])] = &[
    (
        "Substitution",
        &[
            ("s/pat/rep/", "", "Substitute in current column", "replace sed regex change rewrite"),
            ("s/pat/rep/g", "", "Substitute in all columns", "replace sed global everywhere"),
            ("s/pat/rep/i", "", "Case-insensitive substitute", "replace sed ignore"),
            ("s/pat/rep/gi", "", "All columns, case-insensitive", "replace sed"),
        ],
    ),
    (
        "Filtering & Sorting",
        &[
            ("sort <col> [asc|desc]", "", "Sort by column name", "order ascending descending"),
            ("filter <col> <pat>", "f", "Filter column by pattern", "grep keep only"),
            ("exclude <col> <pat>", "e", "Exclude matches from column", "grep -v remove drop reject not"),
            ("where <condition>", "", "Filter by expression: latency > 500 && code != 200", "sql query grep awk compare greater less equals"),
            ("let <name> = <expr>", "add-column", "Add a computed column: secs = ms / 1000", "formula calculate derive awk math expression new"),
            ("agg <fn>(<col>), ...", "aggregate", "Per-group sum, avg, min, max, distinct", "count total mean average statistics summarize"),
            ("bucket <col> <size>", "", "Group into time buckets: bucket time 5m", "histogram bin interval window minute hour rate"),
            ("bucket _arrival <size>", "", "The same, by when each row was read", "histogram bin interval rate received"),
            ("clear", "reset", "Reset sort, search, and columns", "undo remove all"),
        ],
    ),
    (
        "Marks",
        &[
            ("mark <a-z>", "", "Set a mark at the current row", "bookmark remember"),
            ("marks", "", "List the marks of this buffer", "bookmark show"),
            ("delmark <a-z>", "delmarks", "Delete marks: delmark abc", "bookmark remove"),
            ("delmarks!", "", "Delete all marks, those of an agent too", "bookmark remove clear example"),
        ],
    ),
    ("Columns", &[("cols <c1|c2|...>", "columns", "Show only named columns", "select cut choose keep hide"), ("cols all", "", "Show all columns", "unhide restore visible")]),
    ("Navigation", &[(":<number>", "", "Jump to line number", "goto go row"), (":<number>%", "", "Jump to percentage of file", "goto go percent")]),
    (
        "Files & Buffers",
        &[
            ("w [path]", "write", "Write buffer to file (prompts if no path)", "save export tee output csv"),
            ("recipe [path]", "", "Export this view for nless --replay", "save script reproduce steps"),
            ("o <path>", "open", "Open file in new group", "load add read"),
            ("q", "quit", "Close buffer or quit", "exit"),
            ("q!", "quit!", "Pipe to stdout and exit", "print"),
        ],
    ),
    (
        "Settings",
        &[
            ("set theme <name>", "", "Switch theme", "color colour dark light"),
            ("set keymap <name>", "", "Switch keymap", "keys bindings shortcuts"),
            ("set max-lines <N|off>", "", "Keep only the newest N lines of each input, in every run", "memory cap limit rows buffer endless stream tail"),
            ("set max-memory <size|off>", "", "Keep nless to about this much memory (500mb, 2gb), in every run", "cap limit ram rows rolling buffer endless stream tail"),
            ("set at-limit <drop|pause|disconnect>", "", "What a full limit does, in every run: the oldest lines go, reading waits, or the input is closed", "max cap rolling buffer hold stop keep rows"),
            ("delim <d>", "delimiter", "Change delimiter", "separator csv tsv parse"),
            ("header", "", "Read the first line as the header", "names titles"),
            ("noheader", "", "Read the first line as a row, with the columns numbered", "headerless"),
        ],
    ),
    (
        "Memory",
        &[
            ("limit <N|off>", "", "Keep only the newest N lines of each input (this run)", "memory cap max rows buffer endless stream tail ring"),
            ("limit <size>", "", "Keep nless to about that much memory, e.g. 500mb (this run)", "cap max ram rows rolling buffer endless stream tail ring"),
            ("limit <N|size> pause", "", "Stop reading there and drop no line; `limit drop` lets the oldest go again", "cap max full hold wait keep every row head"),
            ("drop", "", "Drop the rows read so far; the stream goes on", "clear empty flush buffer memory free"),
            ("pause", "", "Stop reading the inputs; nothing is lost", "freeze hold stream memory"),
            ("resume", "", "Read the inputs again", "continue unpause stream"),
            ("limit <N|size> disconnect", "", "Close the input there and keep what was read up to it", "cap max full head stop end writer free hang"),
            ("disconnect", "", "Close this tab's input for good: its writer is let go, what was read stays", "stop end detach hang up kill stream pipe free release"),
            ("memory", "mem", "What nless holds in memory, and what is left", "ram usage size free performance"),
            ("prof", "profile", "Open a tab of bars: nless's own memory, speed and work, a reading a second", "performance stats monitor cpu ram live feed top gauge dashboard benchmark slow"),
            ("prof table", "", "Show the readings as rows, to sort, filter and write out; `prof` shows the bars again", "performance stats history csv export vmstat"),
        ],
    ),
    ("Column Types", &[("type <col> <type>", "", "Set column type (numeric/date/string/auto)", "cast number int float convert parse")]),
    ("Agents", &[("audit", "", "Open the log of what agents did in this session", "history actions ai mcp claude")]),
    ("Other", &[("help", "", "Show this help screen", "docs manual keys commands")]),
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

/// (key or command, alias, description, words) under a section name.
type Cat = (&'static str, Vec<(String, &'static str, &'static str, &'static str)>);

fn keybinding_categories(app: &App) -> Vec<Cat> {
    CATEGORIES
        .iter()
        .map(|(n, es)| (*n, es.iter().map(|(id, k, d, w)| (resolve_key(app, *id, k), "", *d, *w)).collect()))
        .collect()
}

fn ex_categories() -> Vec<Cat> {
    EX_CATEGORIES.iter().map(|(n, es)| (*n, es.iter().map(|(c, a, d, w)| (c.to_string(), *a, *d, *w)).collect())).collect()
}

/// Words of a query that say nothing of what is looked for.
const FILLER: &[&str] = &["a", "an", "the", "by", "to", "into", "of", "in", "on", "for", "with", "and", "or"];

/// The words of a query in lower case, without the filler among them when
/// other words are left.
fn query_words(query: &str) -> Vec<String> {
    let all: Vec<String> = query.split_whitespace().map(str::to_lowercase).collect();
    let said: Vec<String> = all.iter().filter(|w| !FILLER.contains(&w.as_str())).cloned().collect();
    if said.is_empty() { all } else { said }
}

/// A word without its ending, in each way it can be taken off (`splitting`
/// is `splitt` and `split`), three letters or more.
fn stems(word: &str) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    let mut add = |s: String| {
        if s.chars().count() >= 3 && s != word && !out.contains(&s) {
            out.push(s);
        }
    };
    if let Some(b) = word.strip_suffix("ies") {
        add(format!("{b}y"));
    }
    for end in ["es", "s", "ing", "ed"] {
        let Some(b) = word.strip_suffix(end) else { continue };
        add(b.to_string());
        let mut c = b.chars().rev();
        if end.len() > 1 && c.next().is_some_and(|l| c.next() == Some(l)) {
            add(b[..b.len() - b.chars().next_back().map_or(0, char::len_utf8)].to_string());
        }
    }
    out
}

/// How an entry answers a query word: `Some(false)` by what is written in
/// it (the word anywhere in its key, alias or description, or its stem at
/// the start of a word there), `Some(true)` only by one of its words, which
/// are not shown: written out, or its first three letters or more.
fn answers((key, alias, desc, words): &(String, &str, &str, &str), word: &str) -> Option<bool> {
    let stems = stems(word);
    let shown = [key.as_str(), alias, desc].map(str::to_lowercase);
    let starts = |s: &String| shown.iter().any(|f| f.split(|c: char| !c.is_alphanumeric()).any(|w| w.starts_with(s.as_str())));
    if shown.iter().any(|f| f.contains(word)) || stems.iter().any(starts) {
        return Some(false);
    }
    let named = |s: &str| words.split(' ').any(|w| w == s || (s.chars().count() >= 3 && w.starts_with(s)));
    (named(word) || stems.iter().any(|s| named(s))).then_some(true)
}

/// `_filter_categories`: the entries that answer every word of the query,
/// in any order; in each section those that do by what is written in them
/// before those found by another name for them.
fn filter_categories(cats: Vec<Cat>, query: &str) -> Vec<Cat> {
    let words = query_words(query);
    if words.is_empty() {
        return cats;
    }
    cats.into_iter()
        .map(|(n, es)| {
            let mut keep: Vec<(bool, _)> = es
                .into_iter()
                .filter_map(|e| {
                    let how: Option<Vec<bool>> = words.iter().map(|w| answers(&e, w)).collect();
                    how.map(|h| (h.contains(&true), e))
                })
                .collect();
            keep.sort_by_key(|(named, _)| *named);
            (n, keep.into_iter().map(|(_, e)| e).collect::<Vec<_>>())
        })
        .filter(|(_, es)| !es.is_empty())
        .collect()
}

/// What a search shows: the entries, and the text to mark in them; or why
/// there is nothing.
type Found = Result<(Vec<Cat>, String), String>;

/// The keys with a name of their own.
const KEY_NAMES: &[&str] = &[
    "space", "enter", "return", "escape", "esc", "tab", "backspace", "delete", "up", "down", "left", "right", "home", "end", "pageup",
    "pagedown", "page_up", "page_down",
];

/// The key a query names, and whether it can be nothing else: one
/// character or one with a modifier, and not a word such as `left`.
fn key_named(query: &str) -> Option<(String, bool)> {
    let q = query.trim();
    if q.chars().count() == 1 {
        return Some((q.to_string(), true));
    }
    let low = q.to_lowercase();
    if KEY_NAMES.contains(&low.as_str()) {
        return Some((crate::keymap::normalize(&low), false));
    }
    if let Some(n) = low.strip_prefix('f').filter(|n| !n.is_empty() && n.chars().all(|c| c.is_ascii_digit())) {
        return Some((format!("f{n}"), true));
    }
    // `alt+F` is not `alt+f`; with ctrl the terminal sends one for both
    let mut mods = String::new();
    let mut rest = q;
    while let Some((m, r)) = rest.split_once('+').filter(|(_, r)| !r.is_empty()) {
        let m = m.to_lowercase();
        if !["ctrl", "alt", "shift"].contains(&m.as_str()) {
            return None;
        }
        mods.push_str(&m);
        mods.push('+');
        rest = r;
    }
    if mods.is_empty() || (rest.chars().count() > 1 && !KEY_NAMES.contains(&rest.to_lowercase().as_str())) {
        return None;
    }
    let base = if rest.chars().count() > 1 || mods.contains("ctrl+") { rest.to_lowercase() } else { rest.to_string() };
    Some((crate::keymap::normalize(&format!("{mods}{base}")), true))
}

/// What `key` does in the table, as `App::on_key_inner` has it: the section
/// and the description of its entry.
fn bound_to(app: &App, key: &str) -> Option<(&'static str, &'static str)> {
    let entry = |id: Option<&str>, k: &str| {
        let is = |e: &&Entry| if id.is_some() { e.0 == id } else { e.0.is_none() && e.1 == k };
        CATEGORIES.iter().find_map(|(n, es)| es.iter().find(is).map(|e| (*n, e.2)))
    };
    let id = app.bindings.resolve(key);
    match key {
        "'" => return entry(None, "' + a-z"),
        "escape" => return None,
        "enter" => return entry(None, "enter"),
        "ctrl+c" => return Some(("Buffers", "Quit at once")),
        "home" => return entry(Some("table.scroll_top"), ""),
        "end" => return entry(Some("table.scroll_bottom"), ""),
        "pagedown" => return entry(Some("table.page_down"), ""),
        "pageup" => return entry(Some("table.page_up"), ""),
        "left" | "right" if matches!(id, None | Some("table.cursor_left" | "table.cursor_right")) => {
            return entry(None, "left / right");
        }
        k if k.len() == 1 && ("1"..="9").contains(&k) => return entry(None, "1-9"),
        _ => {}
    }
    let id = id?;
    // (`q` is bound twice, to the same)
    let listed = if id == "buffer.quit" { "app.close_active_buffer" } else { id };
    entry(Some(listed), "").or_else(|| crate::keymap::DEFAULTS.iter().find(|(i, _, _)| *i == id).map(|(_, _, d)| ("Other", *d)))
}

/// `found` before what else the query finds, each entry once.
fn before(found: Vec<Cat>, rest: Vec<Cat>) -> Vec<Cat> {
    let had: Vec<&str> = found.iter().flat_map(|(_, es)| es.iter().map(|e| e.2)).collect();
    let rest: Vec<Cat> = rest
        .into_iter()
        .map(|(n, es)| (n, es.into_iter().filter(|e| !had.contains(&e.2)).collect::<Vec<_>>()))
        .filter(|(_, es)| !es.is_empty())
        .collect();
    found.into_iter().chain(rest).collect()
}

/// A search of the keys: a key finds what it is bound to and nothing else,
/// `:name` the command, and words the entries that answer them.
fn search_keys(app: &App, query: &str) -> Found {
    let q = query.trim();
    if let Some((_, how)) = command_named(q).filter(|_| q.starts_with(':') && q.len() > 1) {
        return how;
    }
    let words = || filter_categories(keybinding_categories(app), q);
    let found = match key_named(q) {
        None => words(),
        Some((key, only)) => {
            let shown = crate::keymap::display(&key);
            let hit = bound_to(app, &key).map(|(n, d)| vec![(n, vec![(shown.clone(), "", d, "")])]);
            match (hit, only) {
                (Some(c), true) => return Ok((c, String::new())),
                (None, true) => return Err(format!("{shown} is not bound in the {} keymap", app.bindings.name)),
                (hit, false) => before(hit.unwrap_or_default(), words()),
            }
        }
    };
    if found.is_empty() { Err(format!("No keybindings match {}", crate::batch::py_repr(q))) } else { Ok((found, q.to_string())) }
}

/// The commands of that name, by any of its names (`f` is `filter`), when
/// the query is `:name` or one word: those entries, and what a search for
/// nothing else shows.
fn command_named(query: &str) -> Option<(Vec<Cat>, Found)> {
    let said = query.strip_prefix(':').unwrap_or(query);
    let (name, args) = said.split_once(char::is_whitespace).unwrap_or((said, ""));
    if name.is_empty() || (!query.starts_with(':') && !args.is_empty()) {
        return None;
    }
    let name = name.to_lowercase();
    // (`42` and `50%` are commands too)
    let number = name.trim_end_matches('%').chars().all(|c| c.is_ascii_digit()).then(|| if name.ends_with('%') { ":<number>%" } else { ":<number>" });
    let own = |c: &str| c.split([' ', '/']).next().unwrap_or("").to_string();
    let real = |n: &str| crate::exmode::canonical(n).map_or(n.to_string(), str::to_string);
    let pick = |is: &dyn Fn(&str, &str) -> bool| -> Vec<Cat> {
        ex_categories()
            .into_iter()
            .map(|(n, es)| (n, es.into_iter().filter(|e| is(&e.0, e.1)).collect::<Vec<_>>()))
            .filter(|(_, es)| !es.is_empty())
            .collect()
    };
    let exact = pick(&|c, _| match number {
        Some(n) => c == n,
        None => real(&own(c)) == real(&name),
    });
    let only = if !exact.is_empty() {
        exact.clone()
    } else {
        // (not all of it is typed yet)
        pick(&|c, a| own(c).starts_with(&name) || a.starts_with(&name))
    };
    let narrowed = filter_categories(only.clone(), args);
    let only = if narrowed.is_empty() { only } else { narrowed };
    let how = if only.is_empty() { Err(format!(":{name} is not a command")) } else { Ok((only, said.trim().to_string())) };
    Some((exact, how))
}

/// A search of the commands: `:name` or one letter finds that command and
/// nothing else, a word that is a command finds it first.
fn search_ex(query: &str) -> Found {
    let q = query.trim();
    let words = || filter_categories(ex_categories(), q);
    let found = match command_named(q) {
        Some((exact, how)) if q.starts_with(':') || q.chars().count() == 1 => {
            // one letter is a command or none: not the start of one
            if exact.is_empty() && !q.starts_with(':') {
                return Err(format!(":{q} is not a command"));
            }
            return how;
        }
        Some((exact, _)) => before(exact, words()),
        None => words(),
    };
    if found.is_empty() { Err(format!("No commands match {}", crate::batch::py_repr(q))) } else { Ok((found, q.to_string())) }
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
/// `text` with the words of the query marked where they are written in it,
/// and their stems where a word starts with one.
fn highlighted(text: &str, q: &str, base: Style, hit: Style) -> Vec<Span<'static>> {
    let mut parts: Vec<String> = vec![];
    for w in query_words(q) {
        parts.extend(stems(&w).iter().map(|s| format!(r"\b{}", regex::escape(s))));
        parts.push(regex::escape(&w));
    }
    if parts.is_empty() {
        return vec![Span::styled(text.to_string(), base)];
    }
    parts.sort_by_key(|p| std::cmp::Reverse(p.len()));
    let re = regex::RegexBuilder::new(&parts.join("|")).case_insensitive(true).build().unwrap();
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
                es.iter().map(|(_, a, d, _)| d.width() + if a.is_empty() { 0 } else { format!(" (alias: {a})").width() }),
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
        for (key, alias, desc, _) in entries {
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
    let (cats, mark) = match search_keys(app, query) {
        Ok(f) => f,
        Err(why) => return vec![Line::styled(format!("  {why}"), Style::default().fg(color(app, "muted")))],
    };
    let (left, right) = split_columns(cats, !query.trim().is_empty());
    let query = mark.as_str();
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
    match search_ex(query) {
        Ok((cats, mark)) => category_table(app, &cats, &mark, 22, width).0,
        Err(why) => vec![Line::styled(format!("  {why}"), Style::default().fg(color(app, "muted")))],
    }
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
            let ph = if h.tab == KEYS_TAB { "Words, or a key: b, ctrl+d" } else { "Words, or a command: :sort" };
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

    /// The keys, with the default keymap, and the commands a search finds.
    fn found(query: &str) -> (Vec<String>, Vec<String>) {
        let keys: Vec<Cat> =
            CATEGORIES.iter().map(|(n, es)| (*n, es.iter().map(|(_, k, d, w)| (k.to_string(), "", *d, *w)).collect())).collect();
        let names = |cats: Vec<Cat>| cats.into_iter().flat_map(|(_, es)| es.into_iter().map(|e| e.0)).collect::<Vec<_>>();
        (names(filter_categories(keys, query)), names(filter_categories(ex_categories(), query)))
    }

    #[test]
    fn a_search_takes_the_words_in_any_order_and_form() {
        for q in ["split column", "column split", "split a column", "splitting columns", "spl col", "  Split   COLUMN "] {
            assert_eq!(found(q).0, ["d"], "{q}");
        }
        assert_eq!(found("sorted by column").1, ["sort <col> [asc|desc]", "clear"]);
        assert_eq!(found("jump mark").0, ["' + a-z"]);
        assert_eq!(found("copies").0, ["y"]);
        assert_eq!(found("pinned column").0, ["m"]);
        // a word that is nowhere finds nothing, alone or beside one that is
        assert_eq!(found("zebra"), (vec![], vec![]));
        assert_eq!(found("sort zebra"), (vec![], vec![]));
        // the filler is looked for when it is all there is
        assert!(found("to").0.contains(&"W".to_string()));
        assert_eq!(found(""), found("   "));
        assert_eq!(found("").0.len(), 72);
    }

    #[test]
    fn a_search_knows_what_other_tools_call_it() {
        let keys = |q: &str| found(q).0;
        let ex = |q: &str| found(q).1;
        assert_eq!(keys("cut"), ["C", "X", "d"]);
        assert_eq!(ex("cut"), ["cols <c1|c2|...>"]);
        assert_eq!(keys("awk"), ["d"]);
        assert_eq!(keys("uniq"), ["U"]);
        // the groups of buffers say "group" themselves
        assert_eq!(keys("group by"), ["}", "{", "R", "U", "enter"]);
        assert_eq!(keys("order by"), [">", "<", "s"]);
        assert_eq!(ex("order by"), ["sort <col> [asc|desc]"]);
        assert_eq!(keys("freeze"), ["m"]);
        assert_eq!(keys("yank"), ["y"]);
        assert_eq!(keys("grep -v"), ["e", "E"]);
        assert_eq!(ex("grep -v"), ["exclude <col> <pat>"]);
        assert_eq!(keys("tail -f"), ["t"]);
        assert_eq!(keys("jq"), ["J"]);
        assert_eq!(keys("bookmark"), [":mark a-z", "' + a-z"]);
        assert_eq!(keys("save"), ["W", "P", "S", "v"]);
        assert_eq!(ex("histogram"), ["bucket <col> <size>", "bucket _arrival <size>"]);
        assert_eq!(ex("formula"), ["let <name> = <expr>"]);
        // by its first three letters, and in another form
        assert_eq!(keys("fre"), ["m"]);
        assert_eq!(keys("yanking"), ["y"]);
        assert_eq!(keys("deleting columns"), ["X"]);
        // not by fewer: what is not shown answers no one or two letters
        assert!(!keys("fr").contains(&"m".to_string()));
        assert!(!keys("y").contains(&"m".to_string()));
    }

    #[test]
    fn a_key_finds_what_it_is_bound_to_and_nothing_else() {
        let ask = |keymap: &str, q: &str| -> Vec<(String, &'static str)> {
            let l = crate::live_tests::live(&["-k", keymap]);
            match search_keys(&l.app, q) {
                Ok((cats, _)) => cats.into_iter().flat_map(|(_, es)| es.into_iter().map(|e| (e.0, e.2))).collect(),
                Err(why) => vec![(why, "")],
            }
        };
        let one = |k: &str, d: &'static str| vec![(k.to_string(), d)];
        assert_eq!(ask("vim", "b"), one("b", "Left"));
        assert_eq!(ask("less", "b"), one("b", "Page up"));
        // one key and the other case of it
        assert_eq!(ask("vim", "g"), one("g", "First row"));
        assert_eq!(ask("vim", " G "), one("G", "Last row"));
        assert_eq!(ask("vim", "q"), one("q", "Close buffer or quit"));
        assert_eq!(ask("vim", ":"), one(":", "Ex mode (s/, sort, filter, w, q, ...)"));
        assert_eq!(ask("vim", "+")[0].0, "+");
        assert_eq!(ask("vim", "3"), one("3", "Switch to buffer"));
        assert_eq!(ask("vim", "Ctrl+D"), one("ctrl+d", "Page down"));
        assert_eq!(ask("emacs", "alt+F")[0].0, "alt+F");
        assert_ne!(ask("emacs", "alt+F"), ask("emacs", "alt+f"));
        assert_eq!(ask("vim", "z"), one("z is not bound in the vim keymap", ""));
        assert_eq!(ask("vim", "ctrl+b"), one("ctrl+b is not bound in the vim keymap", ""));
        // the name of a key can be a word too: the key is first
        assert_eq!(ask("less", "space")[0], ("space".into(), "Page down"));
        assert_eq!(ask("vim", "left")[0], ("left".into(), "Scroll left / right"));
        assert!(ask("vim", "left").len() > 1);
        assert!(ask("vim", "tab").len() > 3);
        // a command is found from here too
        assert_eq!(ask("vim", ":q"), one("q", "Close buffer or quit"));
    }

    /// Every key of every keymap says what it does.
    #[test]
    fn every_bound_key_is_found() {
        for (name, _) in crate::config::builtin_keymaps() {
            let l = crate::live_tests::live(&["-k", &name]);
            for (id, keys) in &l.app.bindings.keys {
                for k in keys {
                    let (named, _) = key_named(&crate::keymap::display(k)).unwrap_or_else(|| panic!("{id}: {k}"));
                    assert_eq!(&named, k);
                    assert!(bound_to(&l.app, k).is_some(), "{name}: {k}");
                }
            }
        }
    }

    #[test]
    fn a_command_is_found_by_its_name() {
        let ask = |q: &str| -> Vec<String> {
            match search_ex(q) {
                Ok((cats, _)) => cats.into_iter().flat_map(|(_, es)| es.into_iter().map(|e| e.0)).collect(),
                Err(why) => vec![why],
            }
        };
        assert_eq!(ask(":sort"), ["sort <col> [asc|desc]"]);
        assert_eq!(ask("w"), ["w [path]"]);
        assert_eq!(ask(":write"), ["w [path]"]);
        assert_eq!(ask(":f"), ask(":filter"));
        assert_eq!(ask(":drop"), ["drop"]);
        assert_eq!(ask(":set theme"), ["set theme <name>"]);
        assert_eq!(ask(":42"), [":<number>"]);
        assert_eq!(ask(":50%"), [":<number>%"]);
        assert_eq!(ask("b"), [":b is not a command"]);
        assert_eq!(ask(":zebra"), [":zebra is not a command"]);
        // typed in part
        assert_eq!(ask(":sor"), ["sort <col> [asc|desc]"]);
        // without the colon the command is first, and the rest follows
        assert_eq!(ask("drop")[0], "drop");
        assert!(ask("drop").len() > 1);
        assert_eq!(ask("sort by column"), found("sort by column").1);
        // each command there is has an entry
        for name in crate::exmode::names() {
            assert!(!ask(&format!(":{name}"))[0].contains("not a command"), "{name}");
        }
    }

    #[test]
    fn what_is_written_comes_before_another_name_for_it() {
        // `D` and `P` say "delimiter"; `d`, listed between them, goes by it
        assert_eq!(found("delimiter").0, ["D", "P", "d"]);
        assert_eq!(found("delim").0, ["D", "P", "d"]);
        // the sections stay in their order
        assert_eq!(found("remove").0, ["X", "e", "E", "-"]);
    }

    /// Whatever the search found when it looked for the query as one piece
    /// of the key, the alias or the description, it still finds.
    #[test]
    fn nothing_found_before_is_lost() {
        let all = found("");
        let mut queries: Vec<String> = vec![];
        for (_, es) in CATEGORIES {
            for (_, k, d, _) in *es {
                queries.extend([k.to_string(), d.to_string()]);
            }
        }
        for (_, es) in EX_CATEGORIES {
            for (c, a, d, _) in *es {
                queries.extend([c.to_string(), a.to_string(), d.to_string()]);
            }
        }
        // each whole field, each of its words, and each piece of three letters
        let mut pieces = queries.clone();
        for q in &queries {
            pieces.extend(q.split(' ').map(String::from));
            let c: Vec<char> = q.chars().collect();
            pieces.extend(c.windows(3).map(|w| w.iter().collect::<String>()));
        }
        pieces.retain(|p| !p.trim().is_empty());
        pieces.sort();
        pieces.dedup();
        let old = |q: &str, fields: &[&str]| fields.iter().any(|f| f.to_lowercase().contains(&q.trim().to_lowercase()));
        for q in &pieces {
            let (keys, ex) = found(q);
            for (_, es) in CATEGORIES {
                for (_, k, d, _) in *es {
                    assert!(!old(q, &[k, d]) || keys.iter().any(|f| f == k), "{q:?} no longer finds {k} {d}");
                }
            }
            for (_, es) in EX_CATEGORIES {
                for (c, a, d, _) in *es {
                    assert!(!old(q, &[c, a, d]) || ex.iter().any(|f| f == c), "{q:?} no longer finds {c}");
                }
            }
        }
        assert_eq!(all.1.len(), EX_CATEGORIES.iter().map(|c| c.1.len()).sum::<usize>());
    }

    /// The words of an entry are other names for it: none that its key,
    /// alias or description already says, none twice, in lower case.
    #[test]
    fn the_words_of_an_entry_add_to_what_it_says() {
        let check = |shown: &[&str], words: &str| {
            let said: Vec<String> =
                shown.iter().flat_map(|f| f.split(|c: char| !c.is_alphanumeric())).map(str::to_lowercase).collect();
            let mut seen: Vec<&str> = vec![];
            for w in words.split(' ').filter(|w| !w.is_empty()) {
                assert!(!said.iter().any(|s| s == w), "{shown:?} already says {w}");
                assert!(!seen.contains(&w), "{shown:?} has {w} twice");
                assert_eq!(w, w.to_lowercase(), "{shown:?}");
                assert!(!FILLER.contains(&w), "{shown:?}: {w} is never looked for");
                seen.push(w);
            }
            assert_eq!(words, words.trim());
            assert!(!words.contains("  "));
        };
        for (_, es) in CATEGORIES {
            for (_, k, d, w) in *es {
                check(&[k, d], w);
            }
        }
        for (_, es) in EX_CATEGORIES {
            for (c, a, d, w) in *es {
                check(&[c, a, d], w);
            }
        }
    }

    #[test]
    fn the_words_of_a_search_are_marked_where_written() {
        let (base, hit) = (Style::default(), Style::default().fg(Color::Red));
        let marked = |text: &str, q: &str| -> Vec<String> {
            highlighted(text, q, base, hit).into_iter().filter(|s| s.style == hit).map(|s| s.content.into_owned()).collect()
        };
        assert_eq!(marked("Split column", "column split"), ["Split", "column"]);
        assert_eq!(marked("Split column", "splitting columns"), ["Split", "column"]);
        assert_eq!(marked("Split column", "a split"), ["Split"]);
        assert_eq!(marked("Split column", "cut"), Vec::<String>::new());
        assert_eq!(marked("Split column", ""), Vec::<String>::new());
        assert_eq!(marked("s/pat/rep/g", "s/pat"), ["s/pat"]);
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
