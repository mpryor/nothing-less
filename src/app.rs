//! The TUI: groups of tabs over input streams (spec/keybindings.md §7),
//! key dispatch (§1) and the actions (§3).
//!
//! The UI thread owns everything.  Input threads send lines over a
//! channel; each frame takes what arrived, parses it (in parallel) and
//! brings every tab's view up to date before drawing.

use std::collections::HashMap;
use std::process::Child;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::{Duration, Instant};

use crossterm::event::{self, Event as TermEvent, KeyEvent, KeyEventKind, MouseEvent};
use unicode_width::UnicodeWidthStr;

use crate::buffer::{self, Buffer, COUNT, Data, Filter, Src};
use crate::cli::Options;
use crate::config::{self, Config, History, Theme};
use crate::ingest::{self, Notes, Parse};
use crate::input::{self, Event, Source};
use crate::keymap::{self, Bindings};
use crate::output::{self, Format};
use crate::types::ColumnType;

pub const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
const FLASH_SECS: f64 = 3.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    Info,
    Warning,
    Error,
}

pub struct Toast {
    pub title: String,
    pub text: String,
    pub severity: Severity,
    pub until: Instant,
}

/// One input: stdin, a file, a command, or several merged files.
pub struct Stream {
    pub data: Data,
    pub done: bool,
    /// Inputs still open.
    pub open: usize,
    pub first_at: Option<f64>,
    pub child: Option<Child>,
    pub merged: bool,
    /// Lines that came in during the last frame.
    pub arrived: usize,
    /// The reader found the source pausing between its writes since the
    /// last frame (`input::Event::Paced`).
    pub paced: bool,
    pub started: Instant,
    /// Fed with the JSON objects of another stream's lines.
    pub joined: Option<crate::joined::Feed>,
    /// The stream those lines are in.
    pub input: Option<usize>,
    /// Lines a table of the stream ended at with another table under it,
    /// which was opened in a tab or left out ([`App::end_tables`]).
    pub tables_at: Vec<usize>,
    /// The newest lines that fit the limit on the memory, as last worked
    /// out ([`App::fit_memory`]).
    pub fits: Option<usize>,
    /// Its inputs were closed by nless (`:disconnect`, or at a limit).
    pub closed: Option<crate::limit::Closed>,
    /// It has no input: nless writes its lines itself (`:prof`,
    /// the log of an agent).  The
    /// limits are on the inputs, and are not on it.
    pub own: bool,
}

/// The tables one input is opened as, at most: what prints one after
/// another without end (`top -b`) does not fill the tab bar.
pub const MAX_TABLES: usize = 10;

#[derive(Clone, Debug)]
pub struct Search {
    pub pattern: String,
    pub re: fancy_regex::Regex,
    /// (shown row, visible column index)
    pub matches: Vec<(usize, usize)>,
    pub idx: Option<usize>,
    /// The view the matches were found in: buffer version, visible columns.
    pub sig: (u64, Vec<usize>),
    pub generation: u64,
    /// Rows the view had when the matches were found.
    pub rows: usize,
    pub at: Instant,
}

impl Search {
    pub fn new(pattern: &str, re: fancy_regex::Regex, b: &Buffer, d: &Data) -> Search {
        let matches = crate::actions::find_matches(b, d, &re);
        Search {
            pattern: pattern.to_string(),
            re,
            matches,
            idx: None,
            sig: (b.version, b.visible()),
            generation: b.generation,
            rows: b.len(),
            at: Instant::now(),
        }
    }

    pub fn stale(&self, b: &Buffer) -> bool {
        self.sig.0 != b.version || self.sig.1 != b.visible()
    }

    /// Find the matches again in the view as it is now.
    pub fn refresh(&mut self, b: &Buffer, d: &Data) {
        // rows only appended (no sort, no groups, same rebuild): look at the new ones
        let appended = self.generation == b.generation
            && self.sig.1 == b.visible()
            && b.sort.is_none()
            && b.view.groups.is_none()
            && b.len() >= self.rows;
        if appended {
            let more = crate::actions::find_matches_from(b, d, &self.re, self.rows);
            self.matches.extend(more);
        } else {
            self.matches = crate::actions::find_matches(b, d, &self.re);
        }
        self.rows = b.len();
        self.sig = (b.version, b.visible());
        self.at = Instant::now();
        if std::mem::replace(&mut self.generation, b.generation) != b.generation
            || self.idx.is_some_and(|i| i >= self.matches.len())
        {
            self.idx = None;
        }
    }
}

/// A pinned highlight (`types.Highlight`).
#[derive(Clone, Debug, PartialEq)]
pub struct Highlight {
    pub pattern: String,
    /// Hex color.
    pub color: String,
    /// Look only in this column; None: any column.
    pub column: Option<String>,
    /// Color the whole row, not just the match.
    pub whole_row: bool,
}

impl Highlight {
    pub fn new(pattern: impl Into<String>, color: impl Into<String>) -> Self {
        Highlight { pattern: pattern.into(), color: color.into(), column: None, whole_row: false }
    }

    pub fn regex(&self) -> Option<fancy_regex::Regex> {
        fancy_regex::Regex::new(&format!("(?i){}", crate::delimiter::py_regex(&self.pattern))).ok()
    }

    pub fn label(&self) -> String {
        let text = match &self.column {
            Some(c) => format!("{c} ~ {}", self.pattern),
            None => self.pattern.clone(),
        };
        if self.whole_row { format!("rows where {text}") } else { text }
    }

    pub fn same_target(&self, o: &Highlight) -> bool {
        self.pattern == o.pattern && self.column == o.column
    }
}

/// A reading that more lines may change, on a stream still open.  One made
/// from fewer lines than a first batch holds (a slow stream gave only those
/// in time) is made again with each batch until it has that many: a header
/// alone, or two rows, say little of a table.  One that came out raw is made
/// again once twice a first batch is in: a stack trace at the very start can
/// hide a log format that more lines make plain.  The tab takes the new
/// reading where it differs, unless it was changed in the meantime.  A log
/// format is not looked at again: its pattern told it, not a count of lines.
#[derive(Clone)]
pub struct Reread {
    /// How the tab stood before its first batch.
    before: Parse,
    /// How many lines the reading was made from.
    lines: usize,
    /// What the reading left the tab with: a tab that stands otherwise has
    /// been changed by hand, or split another way since.
    standing: String,
}

/// How a tab stands: its reading, and what of its buffer a change by hand
/// would show in.
fn standing(b: &crate::buffer::Buffer, p: &Parse) -> String {
    let columns: Vec<_> = b
        .columns
        .iter()
        .map(|c| (&c.name, c.render, c.hidden, c.pinned, &c.type_override, c.substitution.is_some(), &c.display_fmt))
        .collect();
    format!("{} {:?} {:?} {:?} {:?} {columns:?}", reading(p), b.filters, b.sort, b.unique, b.window)
}

/// What a reading came to: how the lines split, and which hold the names
/// and the titles.
fn reading(p: &Parse) -> String {
    format!("{:?} {:?} {:?} {:?}", p.splitter, p.name, p.header, p.preamble)
}

pub struct Tab {
    pub pane_id: usize,
    pub name: String,
    pub stream: usize,
    pub parse: Parse,
    /// None until the first batch is in.
    pub buf: Option<Buffer>,
    /// A delimiter given for this tab (CLI or `D`), applied at set-up.
    pub forced: Option<String>,
    pub cli: bool,
    pub row: usize,
    /// Index into the visible columns.
    pub col: usize,
    pub scroll_y: usize,
    pub scroll_x: usize,
    /// Columns were added: scroll so that the cursor column, the first of
    /// them, is as far left as it goes.
    pub show_from_cursor: bool,
    /// Raw view: (rows measured, widest line), for the horizontal scrollbar.
    pub raw_w: (usize, usize),
    /// Width of the area that scrolls sideways, as last drawn.
    pub view_w: usize,
    /// A column wider than the view, and how far the view is into it.
    pub into: (usize, usize),
    /// The view was scrolled away from the cursor (a scrollbar click); the next key brings it back.
    pub free_scroll: bool,
    pub tailing: bool,
    pub marks: HashMap<char, usize>,
    /// Rows an agent marked, in the order it did, and the one last gone to.
    pub examples: Vec<crate::examples::Example>,
    pub example_at: usize,
    pub search: Option<Search>,
    pub highlights: Vec<Highlight>,
    /// Made by an agent over the control socket (marked ✦).
    pub agent_created: bool,
    /// The steps an agent's view spec took, for `get_view`.
    pub agent_recipe: Option<Vec<String>>,
    pub column_history: Vec<Vec<buffer::Column>>,
    /// Table rows from here on are shown as new (green).
    pub fresh_since: Option<u32>,
    /// When a rolling time window last re-applied itself.
    pub rolled: Option<Instant>,
    pub flash: Option<(String, Instant)>,
    pub loading: Option<(String, Instant)>,
    /// Column widths by column index, and how far they are worked out.
    pub widths: Vec<usize>,
    pub widths_valid: bool,
    /// Whether rows came or went since the widths were measured, in a view
    /// that is otherwise the same: its columns may widen, and none narrows,
    /// or they would move with every batch (a group shows its newest line).
    pub widths_grow: bool,
    pub widths_at: Instant,
    pub prev_row: Option<usize>,
    /// Session state to apply once the tab is set up (`_pending_session_state`).
    pub pending: Option<Box<crate::sessions::BufferState>>,
    /// The state before the last view was loaded (`_pre_view_state`).
    pub pre_view: Option<Box<crate::sessions::BufferState>>,
    /// An `~unparsed` tab: the panes whose shown lines it leaves out, and
    /// the line it has looked at up to (`unparsed_stream_filter`).
    pub unparsed_of: Option<(Vec<usize>, usize)>,
    /// A derived tab's own skipped count (`delim.total_skipped` starts at 0
    /// in a copy, and a filtered view drops unparsable lines uncounted):
    /// (table, rejected lines looked at, count).  None: the table's count.
    pub skip: Option<(usize, usize, usize)>,
    /// Set while the lines are to be read again as more of them come
    /// ([`Reread`]).
    pub redetect: Option<Reread>,
    /// The tab of nless's own feed (`:prof`): it is drawn as bars, and
    /// not as a table, unless the table is asked for.
    pub panel: bool,
    /// The lines as they came, for a tab on JSON objects joined from them.
    pub origin: Option<Box<crate::joined::Origin>>,
}

impl Tab {
    pub fn new_pub(pane_id: usize, name: String, stream: usize, start: usize, merged: bool) -> Tab {
        Tab {
            pane_id,
            name,
            stream,
            parse: Parse { start, merged, ..Default::default() },
            buf: None,
            forced: None,
            cli: false,
            row: 0,
            col: 0,
            scroll_y: 0,
            scroll_x: 0,
            show_from_cursor: false,
            raw_w: (0, 0),
            free_scroll: false,
            view_w: 0,
            into: (0, 0),
            tailing: false,
            marks: HashMap::new(),
            examples: vec![],
            example_at: 0,
            search: None,
            highlights: vec![],
            agent_created: false,
            agent_recipe: None,
            column_history: vec![],
            fresh_since: None,
            rolled: None,
            flash: None,
            loading: None,
            widths: vec![],
            widths_valid: false,
            widths_grow: false,
            widths_at: Instant::now(),
            prev_row: None,
            pending: None,
            pre_view: None,
            unparsed_of: None,
            skip: None,
            redetect: None,
            panel: false,
            origin: None,
        }
    }

    /// A tab built from this one: same stream and parse, a copy of the
    /// query, its own view.
    pub fn derive(&self, pane_id: usize, name: String, buf: Buffer) -> Tab {
        let mut t = Tab::new_pub(pane_id, name, self.stream, self.parse.start, self.parse.merged);
        t.parse = self.parse.clone();
        t.origin = self.origin.clone();
        t.buf = Some(buf);
        t.row = self.row;
        t.col = self.col;
        t.scroll_y = self.scroll_y;
        t.scroll_x = self.scroll_x;
        t.tailing = self.tailing;
        // `copy` marks the initial load done: rows that come after are new
        t.fresh_since = Some(u32::MAX);
        t.column_history = self.column_history.clone();
        t.search = self.search.clone().map(|mut s| {
            s.sig.0 = u64::MAX;
            s.generation = u64::MAX;
            s
        });
        t
    }

    /// Bring the search matches up to date with the view; while data
    /// streams in, at most four times a second.  Returns whether it waited.
    pub fn refresh_search(&mut self, d: &Data, force: bool) -> bool {
        let (Some(s), Some(b)) = (self.search.as_mut(), self.buf.as_ref()) else { return false };
        if !s.stale(b) {
            return false;
        }
        if !force && s.at.elapsed() < Duration::from_millis(250) {
            return true;
        }
        s.refresh(b, d);
        false
    }

    pub fn flash(&mut self, msg: impl Into<String>) {
        self.flash = Some((msg.into(), Instant::now()));
    }

    pub fn flash_text(&self) -> Option<&str> {
        self.flash
            .as_ref()
            .filter(|(_, t)| t.elapsed().as_secs_f64() < FLASH_SECS)
            .map(|(m, _)| m.as_str())
    }

    pub fn rows(&self) -> usize {
        self.buf.as_ref().map_or(0, |b| b.len())
    }

    pub fn visible(&self) -> Vec<usize> {
        self.buf.as_ref().map_or(vec![], |b| b.visible())
    }

    /// The column under the cursor (an index into `buf.columns`).
    pub fn cursor_column(&self) -> Option<usize> {
        self.visible().get(self.col).copied()
    }

    pub fn is_fresh(&self, i: usize) -> bool {
        let (Some(b), Some(f)) = (&self.buf, self.fresh_since) else { return false };
        b.row_of(i) >= f
    }

    pub fn raw(&self) -> bool {
        self.parse.raw_mode()
    }

    /// The left and right arrows: half a screen along a raw line, or along a
    /// cell wider than the screen; otherwise to the next column.
    pub fn scroll_sideways(&mut self, right: bool) {
        let step = (self.view_w / 2).max(1);
        let go = |at: usize, max: usize| if right { (at + step).min(max) } else { at.min(max).saturating_sub(step) };
        if self.pager() {
            self.scroll_x = go(self.scroll_x, self.raw_w.1.saturating_sub(self.view_w));
            return;
        }
        let Some(b) = self.buf.as_ref() else { return };
        let vis = b.visible();
        let Some(&c) = vis.get(self.col) else { return };
        let width = |c: usize| {
            self.widths.get(c).copied().unwrap_or_else(|| b.columns[c].header().width()) + crate::ui::SEP
        };
        if self.view_w > 0 && !b.columns[c].pinned && width(c) > self.view_w {
            let max = width(c) - self.view_w;
            let at = if self.free_scroll {
                let x0: usize = vis[..self.col].iter().filter(|&&v| !b.columns[v].pinned).map(|&v| width(v)).sum();
                self.scroll_x.saturating_sub(x0).min(max)
            } else if self.into.0 == c {
                self.into.1.min(max)
            } else {
                0
            };
            let to = go(at, max);
            if to != at {
                self.into = (c, to);
                self.free_scroll = false;
                return;
            }
        }
        self.col = if right { (self.col + 1).min(vis.len() - 1) } else { self.col.saturating_sub(1) };
    }

    /// Drawn as the raw pager: raw mode without a `_source` column
    /// (Python mounts a table when there is one) or others beside the line,
    /// such as those `d` splits it into.
    pub fn pager(&self) -> bool {
        self.raw()
            && !self.buf.as_ref().is_some_and(|b| b.col_index(crate::buffer::SOURCE).is_some() || b.visible().len() > 1)
    }
}

pub struct Group {
    pub id: usize,
    pub name: String,
    pub stream: usize,
    pub tabs: Vec<Tab>,
    pub cur: usize,
}

/// An open prompt: which one it is and the input widget.
pub struct Ask {
    pub id: String,
    pub title: String,
    /// Extra context for the submit handler (a column name, a row).
    pub ctx: Option<String>,
    pub save_history: bool,
    pub input: crate::prompt::Prompt,
}

#[derive(Clone, Debug)]
pub struct Select {
    pub id: String,
    pub title: String,
    /// (label markup, value)
    pub options: Vec<(String, String)>,
    pub filter: String,
    pub sel: usize,
    pub ctx: Option<String>,
    /// While tab cycles, the options stay as they were before the filter
    /// took the highlighted label.
    pub frozen: Option<Vec<usize>>,
    /// The log's scroll: `scroll_to(y=highlight + 1)` after a key or a
    /// filter change, left alone on hover.
    pub scroll: usize,
}

impl Select {
    /// `on_input_changed`: separators only while nothing is typed.
    pub fn shown(&self) -> Vec<usize> {
        if let Some(f) = &self.frozen {
            return f.clone();
        }
        let f = self.filter.to_lowercase();
        (0..self.options.len())
            .filter(|&i| {
                if self.is_sep(i) {
                    return f.is_empty();
                }
                f.is_empty() || crate::markup::plain(&self.options[i].0).to_lowercase().contains(&f)
            })
            .collect()
    }

    pub fn is_sep(&self, i: usize) -> bool {
        self.options[i].1 == "separator"
    }

    /// Move the highlight by `dir`, wrapping, past separators.
    pub fn step(&mut self, dir: isize) {
        let shown = self.shown();
        let n = shown.len() as isize;
        if n == 0 {
            return;
        }
        let mut i = (self.sel as isize + dir).rem_euclid(n);
        for _ in 0..n {
            if !self.is_sep(shown[i as usize]) {
                break;
            }
            i = (i + dir).rem_euclid(n);
        }
        self.sel = i as usize;
        self.scroll = self.sel + 1;
    }

    /// The filter changed: back to the top, past a leading separator.
    pub fn refilter(&mut self) {
        self.frozen = None;
        self.sel = 0;
        let shown = self.shown();
        if shown.first().is_some_and(|&i| self.is_sep(i)) {
            self.step(1);
        }
        self.scroll = self.sel + 1;
    }

    /// Tab: put the highlighted label in the filter without filtering.
    pub fn preview(&mut self) {
        let shown = self.shown();
        if let Some(&i) = shown.get(self.sel) {
            self.filter = crate::markup::plain(&self.options[i].0);
            self.frozen = Some(shown);
        }
    }
}

/// `--demo`: captions for keys, Nerd Font icons, fewer notices.
pub static DEMO: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

pub fn demo() -> bool {
    DEMO.load(std::sync::atomic::Ordering::Relaxed)
}

pub struct App {
    /// `CaptionOverlay`: centered text until the instant.
    pub caption: Option<(String, Instant)>,
    pub groups: Vec<Group>,
    pub cur_group: usize,
    pub streams: Vec<Stream>,
    /// Input source id → (stream, source index in its lines).
    pub inputs: Vec<(usize, u16)>,
    /// The file each input reads, if it is one.
    pub input_paths: Vec<Option<String>>,
    pub input_commands: Vec<Option<String>>,
    pub tx: Sender<Event>,
    rx: Receiver<Event>,
    pub opts: Options,
    pub config: Config,
    pub history: History,
    pub theme: Theme,
    pub bindings: Bindings,
    pub toasts: Vec<Toast>,
    pub prompt: Option<Ask>,
    pub select: Option<Select>,
    /// The highlighted layout in the `P` list, drawn over the current tab.
    pub preview: Option<crate::layout::Preview>,
    pub quit: bool,
    /// Write the current view to stdout at exit.
    pub pipe_out: bool,
    pub next_pane: usize,
    next_gid: usize,
    mark_state: bool,
    pub size: (u16, u16),
    pub frame: u64,
    pub started: Instant,
    pub dirty: bool,
    pub help: Option<crate::ui::HelpState>,
    /// The loaded or saved session's name.
    pub session: Option<String>,
    pub menu: Option<crate::screens::Menu>,
    pub getting_started: bool,
    /// The empty stream shown when nothing was given to read.
    pub bare: Option<usize>,
    pub wizard: Option<crate::screens::RegexWizard>,
    pub naming: Option<crate::screens::ColumnNaming>,
    /// The start-up session check (`-S`, auto-match) has run.
    session_checked: bool,
    /// `--listen`: the control socket, removed when the app goes.
    pub control_server: Option<crate::control_server::Server>,
    /// The `V` recipe panel.
    pub recipe_panel: Option<crate::recipe::PanelState>,
    /// The newest lines of each stream that are kept (`--max-lines`,
    /// `:set max-lines`, `:limit`).
    pub limit: Option<crate::limit::Limit>,
    /// What nless may hold in all (`--max-memory`, `:set max-memory`,
    /// `:limit 500mb`).
    pub memory_limit: Option<crate::limit::MemoryLimit>,
    /// What is done at a limit: the oldest lines go, or reading stops.
    pub at_limit: crate::limit::AtLimit,
    /// Lines (and the end of an input) that came for a stream that was
    /// full, where reading stops at the limit: in the order they came, and
    /// taken in before anything else once there is room.
    pub stalled: std::collections::VecDeque<Event>,
    /// A stream is full, and the readers wait for room.
    pub full: bool,
    /// That was said.
    pub full_told: bool,
    /// Since when, where the input is closed at the limit
    /// ([`App::close_full`]).
    pub full_since: Option<Instant>,
    /// Inputs that nless closed ([`App::disconnect`]), and those that
    /// have said they ended (a file that is followed says so at its end,
    /// and is read on).
    pub closed: std::collections::HashSet<usize>,
    pub ended: std::collections::HashSet<usize>,
    /// What nless holds against what the machine has left.
    pub memory: crate::memory::Monitor,
    /// The user is to be asked what to do about the memory, once nothing
    /// else is open.
    pub memory_ask: bool,
    /// The readers wait while this is set (`:pause`).
    pub gate: std::sync::Arc<input::Gate>,
    /// Bytes of lines taken in since the last reading for the limit on
    /// the memory, and whether there are more to take at once.
    pub unfit: u64,
    pub behind: bool,
    /// The feed of what nless holds and does, while its tab is open
    /// (`:prof`).
    pub prof: Option<crate::prof::Prof>,
    /// The agents that asked for something, each with its log.
    pub agents: Vec<crate::agents::Agent>,
    /// The pane the user went to the log of an agent from.
    pub log_from: Option<usize>,
}

impl App {
    pub fn new(opts: Options, pipe_out: bool) -> App {
        DEMO.store(opts.args.demo, std::sync::atomic::Ordering::Relaxed);
        let (tx, rx) = channel();
        let config = Config::load();
        let theme = config::resolve_theme(opts.args.theme.as_deref(), &config.theme);
        let km = config::resolve_keymap(opts.args.keymap.as_deref(), &config.keymap);
        let limit = crate::limit::at_start(opts.args.max_lines, config.max_lines);
        let memory_limit = crate::limit::memory_at_start(opts.args.max_memory, config.max_memory_mb);
        let at_limit = crate::limit::at_limit_at_start(opts.args.at_limit, &config.at_limit);
        let gate = std::sync::Arc::new(input::Gate::default());
        gate.most.store(crate::limit::may_wait(memory_limit, limit, at_limit), std::sync::atomic::Ordering::Relaxed);
        App {
            limit,
            memory_limit,
            at_limit,
            stalled: Default::default(),
            full: false,
            full_told: false,
            full_since: None,
            closed: Default::default(),
            ended: Default::default(),
            memory: Default::default(),
            memory_ask: false,
            gate,
            unfit: 0,
            behind: false,
            prof: None,
            agents: vec![],
            log_from: None,
            groups: vec![],
            cur_group: 0,
            streams: vec![],
            inputs: vec![],
            input_paths: vec![],
            input_commands: vec![],
            tx,
            rx,
            opts,
            config,
            history: History::load(),
            theme,
            bindings: Bindings::new(&km),
            toasts: vec![],
            prompt: None,
            select: None,
            preview: None,
            quit: false,
            pipe_out,
            next_pane: 1,
            next_gid: 1,
            mark_state: false,
            size: (80, 24),
            frame: 0,
            started: Instant::now(),
            dirty: true,
            help: None,
            session: None,
            menu: None,
            getting_started: false,
            bare: None,
            caption: None,
            wizard: None,
            naming: None,
            session_checked: false,
            control_server: None,
            recipe_panel: None,
        }
    }

    // ------------------------------------------------------------ sources

    pub fn new_stream(&mut self, merged: bool) -> usize {
        self.streams.push(Stream {
            data: Data::default(),
            done: false,
            open: 0,
            first_at: None,
            child: None,
            merged,
            arrived: 0,
            paced: false,
            started: Instant::now(),
            joined: None,
            input: None,
            tables_at: vec![],
            fits: None,
            closed: None,
            own: false,
        });
        self.streams.len() - 1
    }

    fn start_input(&mut self, stream: usize, src: Source, label: &str) {
        let id = self.inputs.len();
        let si = self.streams[stream].data.lines.source_index(label);
        self.inputs.push((stream, si));
        self.input_paths.push(match &src {
            Source::File(f) => Some(f.clone()),
            _ => None,
        });
        self.input_commands.push(match &src {
            Source::Command(c) => Some(c.clone()),
            _ => None,
        });
        self.streams[stream].open += 1;
        // A file's size is how much is to come: room is made for it once.
        // (not under a limit, where what was read is let go again)
        if let Source::File(f) = &src
            && self.limit.is_none()
            && self.memory_limit.is_none()
            && let Ok(m) = std::fs::metadata(f)
            && m.is_file()
        {
            self.streams[stream].data.lines.expect(m.len() as usize);
        }
        let json = self.opts.delimiter.as_deref().map(|d| d == "json");
        if let Some(c) = input::spawn(src, id, json, self.tx.clone(), self.gate.clone()) {
            self.streams[stream].child = Some(c);
        }
    }

    /// A tab on an input the test feeds by hand through `tx`.
    #[cfg(test)]
    pub fn open_hand_fed(&mut self, label: &str) -> usize {
        let s = self.new_stream(false);
        let si = self.streams[s].data.lines.source_index(label);
        self.inputs.push((s, si));
        self.input_paths.push(None);
        self.input_commands.push(None);
        self.streams[s].open += 1;
        self.add_group(label.into(), s, true);
        self.inputs.len() - 1
    }

    /// Open the sources the command line names (`app.py` start-up).
    pub fn open_initial(&mut self) {
        let o = self.opts.clone();
        if o.merge {
            // Files that infer different delimiters merge as raw lines, so
            // every line shows with its _source (cli.py's pre-flight).
            if o.delimiter.is_none() {
                use std::io::BufRead;
                let mut seen = std::collections::HashSet::new();
                for f in &o.filenames {
                    let Ok(fh) = std::fs::File::open(f) else { continue };
                    let sample: Vec<String> = std::io::BufReader::new(fh)
                        .split(b'\n')
                        .take(15)
                        .filter_map(Result::ok)
                        .map(|l| String::from_utf8_lossy(&l).into_owned())
                        .filter(|l| !crate::pyfmt::py_strip(l).is_empty())
                        .collect();
                    let refs: Vec<&str> = sample.iter().map(String::as_str).collect();
                    seen.insert(format!("{:?}", crate::delimiter::infer_delimiter(&refs)));
                }
                if seen.len() > 1 {
                    self.opts.delimiter = Some("raw".to_string());
                }
            }
            let s = self.new_stream(true);
            for f in &o.filenames {
                self.start_input(s, Source::File(f.clone()), &basename(f));
            }
            let name = format!("⏵ merged ({} files)", o.filenames.len());
            self.add_group(name, s, true);
            return;
        }
        let mut files: Vec<String> = o.filename.iter().cloned().collect();
        files.extend(o.filenames.iter().cloned());
        if files.is_empty() && std::io::IsTerminal::is_terminal(&std::io::stdin()) {
            // run bare: an empty buffer under the getting-started dialog
            let s = self.new_stream(false);
            let id = self.inputs.len();
            let si = self.streams[s].data.lines.source_index("stdin");
            self.inputs.push((s, si));
            self.input_paths.push(None);
            self.streams[s].open += 1;
            let _ = self.tx.send(Event::Done { source: id, error: None });
            self.add_group("stdin".into(), s, true);
            self.bare = Some(s);
            self.getting_started = self.config.show_getting_started;
            return;
        }
        if files.is_empty() || files[0] == "-" {
            let s = self.new_stream(false);
            self.start_input(s, Source::Stdin, "stdin");
            let name = match crate::procutil::stdin_source() {
                None => "stdin".to_string(),
                Some(src) if src.starts_with('/') => format!("📄 {src}"),
                Some(src) => format!("⏵ {src}"),
            };
            self.add_group(name, s, true);
            files.retain(|f| f != "-");
        }
        for f in files {
            let s = self.new_stream(false);
            self.start_input(s, Source::File(f.clone()), &basename(&f));
            self.add_group(format!("📄 {}", basename(&f)), s, true);
        }
        self.cur_group = 0;
    }

    /// The shell command a stream reads, when it reads exactly one input.
    pub fn stream_command(&self, s: usize) -> Option<String> {
        let mine: Vec<usize> = (0..self.inputs.len()).filter(|&i| self.inputs[i].0 == s).collect();
        match mine.as_slice() {
            [i] => self.input_commands.get(*i).cloned().flatten(),
            _ => None,
        }
    }

    /// The stream that reads the input behind `s`.
    pub fn input_stream(&self, s: usize) -> usize {
        self.streams[s].input.unwrap_or(s)
    }

    /// The file a stream reads, when it reads exactly one.
    pub fn stream_path(&self, s: usize) -> Option<String> {
        let s = self.input_stream(s);
        let mut found = None;
        for (i, (st, si)) in self.inputs.iter().enumerate() {
            if *st != s {
                continue;
            }
            if found.is_some() {
                return None;
            }
            found = self.input_paths.get(i).cloned().flatten().map(|p| (p, *si));
        }
        found.map(|(p, _)| p)
    }

    /// Open `paths` again as one merged stream in a new group.
    pub fn open_merged(&mut self, paths: Vec<String>) {
        let s = self.new_stream(true);
        for f in &paths {
            self.start_input(s, Source::File(f.clone()), &basename(f));
        }
        let name = format!("⏵ merged ({} files)", paths.len());
        self.add_group(name, s, false);
        self.cur_group = self.groups.len() - 1;
    }

    pub(crate) fn add_group(&mut self, name: String, stream: usize, cli: bool) {
        let id = self.next_gid;
        self.next_gid += 1;
        let pane = self.next_pane;
        self.next_pane += 1;
        let merged = self.streams[stream].merged;
        let mut t = Tab::new_pub(pane, name.clone(), stream, 0, merged);
        t.cli = cli;
        t.tailing = cli && self.opts.args.tail;
        if cli {
            t.forced = self.opts.delimiter.clone();
        }
        self.groups.push(Group { id, name, stream, tabs: vec![t], cur: 0 });
        if self.groups.len() == 2 {
            let g0 = &mut self.groups[0];
            g0.tabs[0].name = format!("{} original", icon_of(&g0.name)).trim().to_string();
        }
        self.cur_group = self.groups.len() - 1;
    }

    // -------------------------------------------------------------- frame

    /// Take in what the inputs sent, parse it, update every view.
    pub fn pump(&mut self) {
        let mut any = false;
        let mut n = 0;
        // Under a limit on the memory the lines are taken in a part of it
        // at a time, and those over it let go before more are taken.
        // (so too where reading stops at a number of lines)
        let most = Some(self.gate.most.load(std::sync::atomic::Ordering::Relaxed)).filter(|m| *m > 0);
        let mut taken = 0u64;
        // A stream that is full takes no more: its lines wait, and what
        // comes after them from the inputs waits behind them.
        let mut blocked = false;
        'frame: loop {
          loop {
            let ev = if !blocked && let Some(ev) = self.stalled.pop_front() {
                ev
            } else if let Ok(ev) = self.rx.try_recv() {
                if !self.stalled.is_empty() && matches!(ev, Event::Lines { .. } | Event::Paced { .. } | Event::Done { .. }) {
                    self.stalled.push_back(ev);
                    continue;
                }
                ev
            } else {
                break;
            };
            if !matches!(ev, Event::Lines { .. }) {
                any = true;
            }
            match ev {
                Event::Lines { source, lines, at } => {
                    let (s, si) = self.inputs[source];
                    let fit = self.room_left(s).map_or(lines.len(), |room| room.min(lines.len()));
                    // An input that was closed at the limit had read a
                    // little past it: those lines are not kept, and are
                    // counted (`Closed::past`).
                    let cut = fit < lines.len() && self.at_limit == crate::limit::AtLimit::Close && self.closed.contains(&source);
                    if cut {
                        if let Some(c) = &mut self.streams[s].closed {
                            c.past += lines.len() - fit;
                        }
                        self.dirty = true;
                    } else if fit < lines.len() {
                        blocked = true;
                    }
                    if fit == 0 && !lines.is_empty() {
                        if cut {
                            self.gate.took(lines.text().len());
                        } else {
                            self.stalled.push_front(Event::Lines { source, lines, at });
                        }
                        continue;
                    }
                    any = true;
                    // (the readers are told of the lines that were taken:
                    // the ones that wait here are waiting still)
                    let bytes = if fit == lines.len() || cut { lines.text().len() } else { lines.starts()[fit] };
                    self.gate.took(bytes);
                    taken += bytes as u64;
                    let st = &mut self.streams[s];
                    st.first_at.get_or_insert(at);
                    st.arrived += fit;
                    if fit == lines.len() {
                        st.data.lines.append(&lines, at, si);
                    } else if cut {
                        st.data.lines.extend(lines.iter().take(fit), at, si);
                    } else {
                        st.data.lines.extend(lines.iter().take(fit), at, si);
                        let mut rest = input::Block::default();
                        for line in lines.iter().skip(fit) {
                            rest.push(line);
                        }
                        self.stalled.push_front(Event::Lines { source, lines: rest, at });
                    }
                    n += fit;
                }
                Event::Paced { source } => {
                    self.streams[self.inputs[source].0].paced = true;
                }
                Event::Done { source, error } => {
                    let (s, _) = self.inputs[source];
                    self.ended.insert(source);
                    let st = &mut self.streams[s];
                    st.open = st.open.saturating_sub(1);
                    if st.open == 0 {
                        st.done = true;
                        if st.data.lines.sized_for() > 0 {
                            // room was made for a file's size: what its
                            // lines did not need (few of them were rows,
                            // or it was not read to the end) is given back
                            st.data.catch_up();
                            st.data.slim();
                        }
                    }
                    if let Some(e) = error {
                        let msg = if e.starts_with("Error running command: ") { e } else { format!("Error reading input: {e}") };
                        self.notify(msg, Severity::Error);
                    }
                }
                Event::Control { line, reply } => {
                    // bring the views up to date before answering
                    self.settle();
                    let _ = reply.send(self.handle_control(&line));
                }
                Event::UpdateCheck { latest } => {
                    self.config.latest_pypi_version = latest.clone();
                    self.config.last_update_check = input::now();
                    let _ = self.config.save();
                    if crate::config::newer_version(&latest, VERSION) {
                        self.notify_for(format!("nless v{latest} available — pip install --upgrade nothing-less"), Severity::Info, 8.0);
                    }
                }
                Event::Wrote { text, error } => {
                    self.notify(text, if error { Severity::Error } else { Severity::Info });
                }
            }
            // keep a frame from taking too long under a flood
            if n > 2_000_000 || most.is_some_and(|m| taken >= m) {
                break;
            }
          }
          // (where the input is closed at the limit, it is closed here,
          // and what came after the limit is taken off the queue)
          if !self.close_full(blocked, Instant::now()) {
              break 'frame;
          }
          blocked = false;
          any = true;
        }
        self.unfit += taken;
        self.behind = most.is_some_and(|m| taken >= m / 2);
        if let Some(p) = &mut self.prof {
            p.lines += n;
            p.bytes += taken;
        }
        if blocked != self.full {
            self.full = blocked;
            self.dirty = true;
            if blocked {
                self.tell_full();
            } else {
                self.toasts.retain(|t| t.title != crate::limit::AT_LIMIT);
            }
        }
        crate::joined::feed(self);
        let now = input::now();
        for gi in 0..self.groups.len() {
            for ti in 0..self.groups[gi].tabs.len() {
                if self.setup_tab(gi, ti, now) {
                    any = true;
                }
            }
        }
        for si in 0..self.streams.len() {
            let st = &mut self.streams[si];
            let arrived = std::mem::take(&mut st.arrived);
            let paced = std::mem::take(&mut st.paced);
            if arrived == 0 && !any {
                continue;
            }
            st.data.done = st.done;
            st.data.catch_up();
            self.end_tables(si);
            self.feed_unparsed(si);
            let st = &mut self.streams[si];
            // What was there to begin with has been read when little comes
            // in a frame, or when the source is writing at a pace of its
            // own: a fast stream never has a frame with little in it.
            let quiet = arrived < 4096 || st.done || paced;
            let old = st.started.elapsed().as_secs_f64() > 1.0;
            for gi in 0..self.groups.len() {
                for ti in 0..self.groups[gi].tabs.len() {
                    if self.groups[gi].tabs[ti].stream != si {
                        continue;
                    }
                    self.update_tab(gi, ti);
                    let st = &self.streams[si];
                    let t = &mut self.groups[gi].tabs[ti];
                    if !t.parse.initial_load_done && t.buf.is_some() && quiet && old {
                        t.parse.initial_load_done = true;
                        let rows = st.data.tables[t.buf.as_ref().unwrap().table].rows() as u32;
                        t.fresh_since = Some(rows);
                    }
                }
            }
            self.apply_limit(si);
            self.dirty = true;
        }
    }

    /// Read a tab's lines again when more of them may change the reading
    /// ([`Reread`]).  Returns whether the tab took a new reading.
    fn redetect_tab(&mut self, gi: usize, ti: usize) -> bool {
        const FIRST: usize = ingest::FIRST_BATCH_LINES;
        let t = &self.groups[gi].tabs[ti];
        let (Some(r), Some(b)) = (t.redetect.as_ref(), t.buf.as_ref()) else { return false };
        let st = &self.streams[t.stream];
        let n = st.data.lines.len().saturating_sub(r.before.start);
        let due = if r.lines < FIRST { n > r.lines } else { n >= 2 * FIRST || st.done };
        if standing(b, &t.parse) != r.standing || (st.done && !due) {
            self.groups[gi].tabs[ti].redetect = None;
            return false;
        }
        if !due {
            return false;
        }
        let (si, old, done) = (t.stream, b.table, st.done);
        let reads = |o: &Tab| o.stream == si || o.origin.as_ref().is_some_and(|j| j.stream == si);
        let shared = self.groups.iter().flat_map(|g| &g.tabs).filter(|o| reads(o)).count() > 1;
        let r = self.groups[gi].tabs[ti].redetect.take().unwrap();
        let mut p = r.before.clone();
        let opts = self.opts.clone();
        let cli = self.groups[gi].tabs[ti].cli;
        let mut notes = Notes::default();
        let data = &mut self.streams[si].data;
        let n_tables = data.tables.len();
        let Ok(mut b) =
            ingest::setup(data, &mut p, cli.then_some(&opts), None, Some(crate::logformats::on_load_detector), &mut notes)
        else {
            data.tables.truncate(n_tables);
            return false;
        };
        let raw = p.splitter.as_ref().is_none_or(|s| matches!(s.delim, crate::delimiter::Delimiter::Raw));
        let again = !done && p.name.is_none() && (n < FIRST || (raw && n < 2 * FIRST));
        let t = &mut self.groups[gi].tabs[ti];
        if reading(&p) == reading(&t.parse) {
            data.tables.truncate(n_tables);
            t.redetect = again.then_some(Reread { lines: n, ..r });
            return false;
        }
        if !shared {
            // nothing else reads the table of the old reading: the new one
            // takes its place, and it is not kept up to date for nobody
            b.table = old;
            data.tables.swap_remove(old);
        }
        if b.sort.is_some() {
            let sort = b.sort.clone();
            crate::actions::set_sort(&mut b, sort);
        }
        data.catch_up();
        b.rebuild(data);
        let done = t.parse.initial_load_done;
        let label = p.label().unwrap_or_default();
        t.parse = p;
        t.parse.initial_load_done = done;
        if t.fresh_since.is_some() {
            t.fresh_since = Some(data.tables[b.table].rows() as u32);
        }
        t.redetect = again.then(|| Reread { before: r.before, lines: n, standing: standing(&b, &t.parse) });
        t.buf = Some(b);
        t.skip = None;
        t.widths_valid = false;
        t.row = if t.tailing { t.rows().saturating_sub(1) } else { t.row.min(t.rows().saturating_sub(1)) };
        t.col = 0;
        t.flash(format!("Read again with {n} lines in: {label}"));
        self.show_notes(notes);
        true
    }

    /// End each table of the stream where another one starts under it, and
    /// open that one in a tab of its own (`kubectl get all`, `netstat -an`).
    ///
    /// A line that does not fit the columns is shown as a row when it
    /// arrives, as a long value makes one; it is taken out again when the
    /// lines under it show that a table started there.
    fn end_tables(&mut self, si: usize) {
        let now = input::now();
        for table in std::mem::take(&mut self.streams[si].data.cut) {
            self.rebuild_views(si, table);
        }
        let mut seen: Vec<usize> = vec![];
        for gi in 0..self.groups.len() {
            // (a tab opened here is looked at in turn: a third table under the second)
            let mut ti = 0;
            while ti < self.groups[gi].tabs.len() {
                let t = &self.groups[gi].tabs[ti];
                ti += 1;
                let Some(b) = t.buf.as_ref() else { continue };
                let table = b.table;
                if t.stream != si || seen.contains(&table) {
                    continue;
                }
                seen.push(table);
                let (tailing, merged) = (t.tailing, t.parse.merged);
                let st = &mut self.streams[si];
                let done = st.done;
                let tb = &st.data.tables[table];
                let Some(end) = tb.end.map(|e| e as usize) else { continue };
                if tb.under_table.is_some() || !tb.suspects.is_empty() {
                    continue;
                }
                let lines = &st.data.lines;
                let (start, title) = match ingest::below(&|k| lines.get(k), lines.len(), end, done || merged) {
                    ingest::Below::Wait => continue,
                    ingest::Below::Table(start, title) if !merged => (start, title),
                    _ => {
                        st.data.tables[table].under_table = Some(false);
                        continue;
                    }
                };
                st.data.tables[table].under_table = Some(true);
                // (once: a tab that was closed stays closed)
                if st.tables_at.contains(&end) {
                    continue;
                }
                st.tables_at.push(end);
                let nth = st.tables_at.len() + 1;
                let last = ingest::last_line(|k| lines.get(k), end);
                if nth > MAX_TABLES {
                    if nth == MAX_TABLES + 1 {
                        self.notify(
                            format!("Table ends at line {last}: the tables under it are left out ({MAX_TABLES} are open). D → raw shows every line."),
                            Severity::Info,
                        );
                    }
                    continue;
                }
                let titled = title.is_some();
                let name = title.map_or_else(|| format!("table {nth}"), |t| ingest::short_title(&t));
                self.notify(
                    format!("Table ends at line {last}: the table under it is in the buffer “{name}”"),
                    Severity::Info,
                );
                let pane = self.alloc_pane();
                let mut t = Tab::new_pub(pane, name, si, start, false);
                (t.tailing, t.parse.titled) = (tailing, titled);
                self.groups[gi].tabs.push(t);
                let at = self.groups[gi].tabs.len() - 1;
                self.setup_tab(gi, at, now);
                // --table: the one to show first
                if self.opts.args.table == Some(nth as u32) {
                    self.groups[gi].cur = at;
                }
            }
        }
    }

    /// Make every view of a table again: rows were taken out of it.
    fn rebuild_views(&mut self, si: usize, table: usize) {
        let data = &self.streams[si].data;
        let rows = data.tables[table].rows() as u32;
        for t in self.groups.iter_mut().flat_map(|g| &mut g.tabs) {
            let Some(b) = t.buf.as_mut().filter(|b| b.table == table) else { continue };
            if t.stream != si {
                continue;
            }
            b.rebuild(data);
            t.widths_valid = false;
            t.fresh_since = t.fresh_since.map(|f| f.min(rows));
            let last = t.rows().saturating_sub(1);
            t.row = if t.tailing { last } else { t.row.min(last) };
        }
    }

    /// Take in the lines that have arrived and bring every view up to
    /// date, without reading the channel.
    pub fn settle(&mut self) {
        crate::joined::feed(self);
        let now = input::now();
        for gi in 0..self.groups.len() {
            for ti in 0..self.groups[gi].tabs.len() {
                self.setup_tab(gi, ti, now);
            }
        }
        for si in 0..self.streams.len() {
            if self.streams[si].arrived == 0 {
                continue;
            }
            self.streams[si].arrived = 0;
            self.streams[si].data.done = self.streams[si].done;
            self.streams[si].data.catch_up();
            self.end_tables(si);
            self.feed_unparsed(si);
            for gi in 0..self.groups.len() {
                for ti in 0..self.groups[gi].tabs.len() {
                    if self.groups[gi].tabs[ti].stream == si {
                        self.update_tab(gi, ti);
                    }
                }
            }
            self.apply_limit(si);
        }
    }

    /// Give each `~unparsed` tab of stream `si` the new lines that none of
    /// its source tabs shows.
    fn feed_unparsed(&mut self, si: usize) {
        let n = self.streams[si].data.lines.len();
        let mut fed = false;
        for gi in 0..self.groups.len() {
            for ti in 0..self.groups[gi].tabs.len() {
                let t = &self.groups[gi].tabs[ti];
                let (Some((sources, from)), Some(b)) = (t.unparsed_of.as_ref(), t.buf.as_ref()) else {
                    continue;
                };
                if t.stream != si || *from >= n {
                    continue;
                }
                let from = *from;
                let d = &self.streams[si].data;
                let mut shown = vec![false; n - from];
                for s in self.groups[gi].tabs.iter().filter(|s| sources.contains(&s.pane_id)) {
                    if let Some(sb) = s.buf.as_ref() {
                        crate::actions::mark_shown(sb, d, from, &mut shown);
                    }
                }
                let new: Vec<u32> = (from..n).filter(|&i| !shown[i - from]).map(|i| i as u32).collect();
                let table = b.table;
                self.streams[si].data.tables[table].plan.extend(new);
                self.groups[gi].tabs[ti].unparsed_of.as_mut().unwrap().1 = n;
                fed = true;
            }
        }
        if fed {
            self.streams[si].data.catch_up();
        }
    }

    /// Set a tab up once its first batch is in.
    pub fn setup_tab(&mut self, gi: usize, ti: usize, now: f64) -> bool {
        let t = &self.groups[gi].tabs[ti];
        if t.buf.is_some() {
            return self.redetect_tab(gi, ti);
        }
        let st = &self.streams[t.stream];
        if !ingest::first_batch_ready(&st.data.lines, t.parse.start, st.first_at, now, st.done) {
            return false;
        }
        let si = t.stream;
        let forced = t.forced.clone();
        let cli = t.cli;
        let opts = self.opts.clone();
        let mut notes = Notes::default();
        let t = &mut self.groups[gi].tabs[ti];
        let before = t.parse.clone();
        let res = ingest::setup(
            &mut self.streams[si].data,
            &mut t.parse,
            cli.then_some(&opts),
            forced.as_deref(),
            Some(crate::logformats::on_load_detector),
            &mut notes,
        );
        match res {
            Ok(mut b) => {
                let raw = t.parse.splitter.as_ref().is_some_and(|s| matches!(s.delim, crate::delimiter::Delimiter::Raw));
                if b.sort.is_some() {
                    let sort = b.sort.clone();
                    crate::actions::set_sort(&mut b, sort);
                }
                let n = self.streams[si].data.lines.len().saturating_sub(before.start);
                // (a log format is told by its pattern, not by how many lines agree)
                let more = raw || (n < ingest::FIRST_BATCH_LINES && t.parse.name.is_none());
                if more && t.parse.inferred && forced.is_none() && t.pending.is_none() && !self.streams[si].done {
                    t.redetect = Some(Reread { before, lines: n, standing: standing(&b, &t.parse) });
                }
                let st = &mut self.streams[si];
                st.data.catch_up();
                b.rebuild(&st.data);
                t.buf = Some(b);
                t.widths_valid = false;
                if t.tailing {
                    t.row = t.rows().saturating_sub(1);
                }
                if t.pending.is_some() {
                    self.show_notes(notes);
                    crate::sessions::apply_pending(self, gi, ti);
                    return true;
                }
            }
            Err(e) => {
                notes.errors.push(e);
                t.forced = None;
            }
        }
        self.show_notes(notes);
        true
    }

    fn update_tab(&mut self, gi: usize, ti: usize) {
        let t = &mut self.groups[gi].tabs[ti];
        let Some(b) = t.buf.as_mut() else { return };
        let st = &mut self.streams[t.stream];
        if t.parse.inferred && !t.parse.mismatch_warned {
            let mut notes = Notes::default();
            if let Some(mut nb) = ingest::try_auto_switch(&mut st.data, &mut t.parse, b, &mut notes) {
                st.data.catch_up();
                nb.rebuild(&st.data);
                *b = nb;
                t.widths_valid = false;
                if let Some(f) = notes.flash.take() {
                    t.flash(f);
                }
                self.show_notes(notes);
                return;
            }
            let t = &mut self.groups[gi].tabs[ti];
            if let Some(f) = notes.flash.take() {
                t.flash(f);
            }
            self.show_notes(notes);
        }
        let t = &mut self.groups[gi].tabs[ti];
        let b = t.buf.as_mut().unwrap();
        let st = &self.streams[t.stream];
        let before = b.len();
        b.update(&st.data);
        if let Some((table, seen, count)) = t.skip.as_mut() {
            let r = st.data.tables[b.table].rejected.len();
            if *table != b.table {
                (*table, *seen, *count) = (b.table, 0, 0);
            }
            if r > *seen {
                if b.filters.is_empty() {
                    *count += r - *seen;
                }
                *seen = r;
            }
        }
        // `_track_column_widths`: columns widen to fit the first rows of a view
        if b.len() != before && before < COLUMN_WIDTH_SAMPLE_SIZE {
            t.widths_grow = true;
        }
        // `action_scroll_bottom` on every batch, also when a grouped view
        // only changed counts
        if t.tailing {
            t.row = b.len().saturating_sub(1);
        }
        if b.grouped() || b.sort.is_some() {
            // order changes in place; widths are worked out again lazily
            t.widths_grow = true;
        }
    }

    pub fn show_notes(&mut self, n: Notes) {
        for m in n.info {
            self.notify(m, Severity::Info);
        }
        for m in n.warnings {
            self.notify(m, Severity::Warning);
        }
        for m in n.errors {
            self.notify(m, Severity::Error);
        }
        if let Some(f) = n.flash {
            if let Some(t) = self.cur_tab_mut() {
                t.flash(f);
            }
        }
    }

    /// `_check_release_notes`: once per new version, point at What's New.
    /// The first run only records the version.
    pub fn check_release_notes(&mut self) {
        let last = std::mem::replace(&mut self.config.last_seen_version, VERSION.to_string());
        if last == VERSION {
            return;
        }
        let _ = self.config.save();
        if !last.is_empty() {
            self.notify(format!("Updated to v{VERSION} — press ? for What's New"), Severity::Info);
        }
    }

    /// `_check_for_update`: a toast when PyPI has a newer version.  The
    /// answer is cached for a day; the fetch runs off the UI thread.
    pub fn check_for_update(&mut self) {
        let fresh = input::now() - self.config.last_update_check < 86400.0;
        if fresh && !self.config.latest_pypi_version.is_empty() {
            let latest = self.config.latest_pypi_version.clone();
            if crate::config::newer_version(&latest, VERSION) {
                self.notify_for(format!("nless v{latest} available — pip install --upgrade nothing-less"), Severity::Info, 8.0);
            }
            return;
        }
        let tx = self.tx.clone();
        std::thread::spawn(move || {
            if let Some(latest) = crate::config::fetch_latest_pypi_version() {
                let _ = tx.send(Event::UpdateCheck { latest });
            }
        });
    }

    pub fn notify(&mut self, text: impl Into<String>, severity: Severity) {
        self.notify_for(text, severity, 5.0);
    }

    pub fn notify_for(&mut self, text: impl Into<String>, severity: Severity, secs: f64) {
        self.notify_titled("", text, severity, secs);
    }

    /// `notify(..., title=...)`: the title shows bold above the text.
    pub fn notify_titled(&mut self, title: &str, text: impl Into<String>, severity: Severity, secs: f64) {
        self.toasts.push(Toast {
            title: title.to_string(),
            text: text.into(),
            severity,
            until: Instant::now() + Duration::from_secs_f64(secs),
        });
        self.dirty = true;
    }

    // ----------------------------------------------------------- accessors

    pub fn group(&self) -> &Group {
        &self.groups[self.cur_group]
    }

    pub fn cur_tab(&self) -> Option<&Tab> {
        let g = self.groups.get(self.cur_group)?;
        g.tabs.get(g.cur)
    }

    pub fn cur_tab_mut(&mut self) -> Option<&mut Tab> {
        let g = self.groups.get_mut(self.cur_group)?;
        g.tabs.get_mut(g.cur)
    }

    pub fn data_of(&self, t: &Tab) -> &Data {
        &self.streams[t.stream].data
    }

    /// The tab and its stream's data.
    pub fn tab_and_data(&mut self) -> Option<(&mut Tab, &mut Data)> {
        let App { groups, streams, cur_group, .. } = self;
        let g = groups.get_mut(*cur_group)?;
        let t = g.tabs.get_mut(g.cur)?;
        let d = &mut streams[t.stream].data;
        Some((t, d))
    }

    pub fn cell_at_cursor(&self) -> Option<String> {
        let t = self.cur_tab()?;
        let b = t.buf.as_ref()?;
        if t.row >= b.len() {
            return None;
        }
        let c = t.cursor_column()?;
        Some(b.cell(self.data_of(t), t.row, c).into_owned())
    }

    pub fn table_height(&self) -> usize {
        // title, tabs (2), status; group bar 3 when >1 group; prompt
        let mut used = 1 + 2 + 1;
        if self.groups.len() > 1 {
            used += 3;
        }
        if self.prompt.is_some() || self.select.is_some() {
            used += 2;
        }
        used += self.example_note().len();
        (self.size.1 as usize).saturating_sub(used)
    }

    /// Data rows that fit under the header.
    pub fn page(&self) -> usize {
        let h = self.table_height();
        if self.cur_tab().is_some_and(|t| t.pager()) { h.max(1) } else { h.saturating_sub(1).max(1) }
    }

    // ----------------------------------------------------------- keys

    pub fn on_event(&mut self, ev: TermEvent) {
        self.dirty = true;
        match ev {
            TermEvent::Key(k) if k.kind != KeyEventKind::Release => self.on_key(k),
            TermEvent::Mouse(m) => self.on_mouse(m),
            TermEvent::Resize(w, h) => self.size = (w, h),
            TermEvent::Paste(text) => self.on_paste(&text),
            _ => {}
        }
    }

    /// Bracketed paste: into the prompt, or the select popup's filter; the
    /// first line only, as Textual's Input takes it.
    fn on_paste(&mut self, text: &str) {
        if let Some(h) = self.help.as_mut() {
            h.paste(text);
        } else if let Some(p) = self.prompt.as_mut() {
            p.input.paste(text);
        } else if let Some(s) = self.select.as_mut() {
            s.filter.push_str(text.split(['\r', '\n']).next().unwrap_or(""));
            s.refilter();
        }
    }

    fn on_key(&mut self, k: KeyEvent) {
        // a key that moves the cursor brings a scrolled-away view back to it
        let before = self.cur_tab().map(|t| (t.pane_id, t.row, t.col));
        self.on_key_inner(k);
        if let Some(t) = self.cur_tab_mut() {
            if before != Some((t.pane_id, t.row, t.col)) {
                t.free_scroll = false;
            }
        }
    }

    fn on_key_inner(&mut self, k: KeyEvent) {
        if self.prompt.is_some() && self.help.is_none() {
            self.prompt_key(k);
            return;
        }
        let Some(key) = keymap::event_key(&k) else { return };
        if self.help.is_some() {
            crate::ui::help_key(self, &key);
            return;
        }
        if self.menu.is_some() && crate::screens::menu_key(self, &key) {
            return;
        }
        if self.getting_started && crate::screens::getting_started_key(self, &key) {
            return;
        }
        if self.recipe_panel.is_some() {
            crate::recipe::panel_key(self, &key);
            return;
        }
        if self.select.is_some() {
            self.select_key(&key);
            return;
        }
        if demo() {
            self.demo_caption(&key);
        }
        if self.mark_state {
            self.mark_state = false;
            self.jump_mark(&key);
            return;
        }
        match key.as_str() {
            "'" => {
                self.mark_state = true;
                self.notify("jump to mark: ", Severity::Info);
                return;
            }
            "escape" => return,
            "enter" => {
                crate::actions::drill_down(self);
                return;
            }
            "ctrl+c" => {
                self.quit = true;
                return;
            }
            "home" => return self.run("table.scroll_top"),
            "end" => return self.run("table.scroll_bottom"),
            "pagedown" => return self.run("table.page_down"),
            "pageup" => return self.run("table.page_up"),
            // unless the keymap has another use for them
            "left" | "right" if matches!(self.bindings.resolve(&key), None | Some("table.cursor_left" | "table.cursor_right")) => {
                return self.run(if key == "left" { "table.scroll_left" } else { "table.scroll_right" });
            }
            _ => {}
        }
        if key.len() == 1 && ('1'..='9').contains(&key.chars().next().unwrap()) {
            let n = key.parse::<usize>().unwrap() - 1;
            let g = &mut self.groups[self.cur_group];
            if n < g.tabs.len() {
                g.cur = n;
            }
            return;
        }
        if let Some(id) = self.bindings.resolve(&key) {
            self.run(id);
        }
    }

    fn jump_mark(&mut self, key: &str) {
        let Some(t) = self.cur_tab_mut() else { return };
        if key == "'" {
            match t.prev_row {
                Some(p) => {
                    t.prev_row = Some(t.row);
                    t.row = p.min(t.rows().saturating_sub(1));
                }
                None => self.notify("no previous position", Severity::Warning),
            }
            return;
        }
        let c = key.chars().next().unwrap_or(' ');
        if key.chars().count() != 1 || !c.is_ascii_lowercase() {
            return;
        }
        match t.marks.get(&c).copied() {
            None => self.notify(format!("mark '{c}' not set"), Severity::Warning),
            Some(r) if r >= t.rows() => {
                self.notify(format!("mark '{c}' invalid (beyond row count)"), Severity::Warning)
            }
            Some(r) => {
                t.prev_row = Some(t.row);
                t.row = r;
            }
        }
    }

    /// Run a binding id.
    pub fn run(&mut self, id: &str) {
        if let Some(t) = self.cur_tab() {
            if t.buf.is_none() && !id.starts_with("app.") && id != "buffer.quit" {
                self.notify("Data loading, please wait…", Severity::Warning);
                return;
            }
        }
        let name = id.split_once('.').map_or(id, |(_, n)| n);
        if crate::actions::run(self, name).is_none() {
            self.notify(format!("{name}: not available yet in nless-rust"), Severity::Warning);
        }
    }

    // ----------------------------------------------------------- prompts

    pub fn open_prompt(&mut self, id: &str, title: impl Into<String>, ctx: Option<String>) {
        self.open_prompt_with(id, title, ctx, None);
    }

    /// A prompt with its own suggestion provider (history otherwise).
    pub fn open_prompt_with(
        &mut self,
        id: &str,
        title: impl Into<String>,
        ctx: Option<String>,
        provider: Option<Box<dyn crate::suggest::Provider>>,
    ) {
        if self.prompt.as_ref().is_some_and(|p| p.id == id) {
            return;
        }
        self.select = None;
        let title = title.into();
        let hist: Vec<String> = self.history.for_prompt(id).map(str::to_string).collect();
        let input = crate::prompt::Prompt::new(String::new(), title.clone(), hist, provider);
        self.prompt = Some(Ask { id: id.into(), title, ctx, save_history: true, input });
    }

    pub fn open_select(&mut self, id: &str, title: impl Into<String>, options: Vec<(String, String)>, ctx: Option<String>) {
        self.prompt = None;
        self.select =
            Some(Select { id: id.into(), title: title.into(), options, filter: String::new(), sel: 0, ctx, frozen: None, scroll: 0 });
        if let Some(s) = self.select.as_mut() {
            s.refilter();
            // compose: `scroll_to(y=0)`, the prompt line in view
            s.scroll = 0;
        }
    }

    fn prompt_key(&mut self, k: KeyEvent) {
        use crate::prompt::PromptOutcome as O;
        // the keys that don't edit the text scroll the preview; so do left
        // and right while it shows a suggestion that isn't in the text
        let i = &self.prompt.as_ref().unwrap().input;
        let picking = i.highlight().and_then(|h| i.items().get(h)).is_some_and(|s| *s != i.value());
        if let Some(mut key) = keymap::event_key(&k) {
            let shifted = k.modifiers.contains(event::KeyModifiers::SHIFT);
            let scrolls = match key.as_str() {
                "pageup" | "pagedown" => true,
                "left" | "right" | "up" | "down" if shifted => {
                    key.insert_str(0, "shift+");
                    true
                }
                "left" | "right" => picking,
                _ => false,
            };
            if scrolls && self.preview_key(&key) {
                return;
            }
        }
        let p = self.prompt.as_mut().unwrap();
        match p.input.handle_key(k) {
            O::Cancel => {
                let p = self.prompt.take().unwrap();
                self.clear_preview_note(&p.id);
                crate::actions::prompt_cancelled(self, p);
            }
            O::Submitted(v) => self.prompt_submitted(v),
            _ => {}
        }
    }

    /// `CaptionOverlay.show_caption`.
    pub fn show_caption(&mut self, text: String, secs: f64) {
        self.caption = Some((text, Instant::now() + Duration::from_secs_f64(secs)));
        self.dirty = true;
    }

    /// `_demo_caption`: the key and what its binding does, as Python's
    /// demo key map has it (app, then buffer, then table bindings).
    fn demo_caption(&mut self, key: &str) {
        if key == "#" {
            return;
        }
        let desc = ["app.", "buffer.", "table."].iter().find_map(|ns| {
            keymap::DEFAULTS.iter().find(|(id, spec, d)| {
                id.starts_with(ns) && !d.is_empty() && keymap::split_keys(spec).iter().any(|k| k == key)
            })
        });
        if let Some((_, _, d)) = desc {
            self.show_caption(format!("{}  →  {d}", keymap::display(key)), 2.0);
        }
    }

    /// What a preview said about the text in the prompt goes with the prompt.
    fn clear_preview_note(&mut self, prompt: &str) {
        if matches!(prompt, "delimiter_input" | "column_delimiter_input") {
            if let Some(t) = self.cur_tab_mut() {
                t.flash = None;
            }
        }
    }

    /// The open prompt was submitted with `v`: record history, run it.
    pub fn prompt_submitted(&mut self, v: String) {
        let p = self.prompt.take().unwrap();
        self.clear_preview_note(&p.id);
        if p.save_history && !v.trim().is_empty() {
            self.history.add(&p.id, &v);
            let _ = self.history.save();
        }
        crate::actions::prompt_submitted(self, p, v);
    }

    fn select_key(&mut self, key: &str) {
        let s = self.select.as_mut().unwrap();
        let shown = s.shown();
        match key {
            "escape" => {
                let s = self.select.take().unwrap();
                crate::actions::select_cancelled(self, s);
            }
            "enter" => {
                if shown.get(s.sel).is_none_or(|&i| s.is_sep(i)) {
                    return;
                }
                let s = self.select.take().unwrap();
                let v = s.options[shown[s.sel]].1.clone();
                crate::actions::select_chosen(self, s, v);
            }
            "up" | "ctrl+p" => s.step(-1),
            "down" | "ctrl+n" => s.step(1),
            "tab" => {
                s.step(1);
                s.preview();
            }
            "shift+tab" | "backtab" => {
                s.step(-1);
                s.preview();
            }
            "backspace" => {
                s.filter.pop();
                s.refilter();
            }
            k if k.chars().count() == 1 => {
                s.filter.push_str(k);
                s.refilter();
            }
            _ => {
                self.preview_key(key);
            }
        }
    }

    /// Scroll the preview, if there is one and the key is for that.
    fn preview_key(&mut self, key: &str) -> bool {
        let action = match key {
            "left" | "shift+left" => "scroll_left",
            "right" | "shift+right" => "scroll_right",
            "shift+up" => "cursor_up",
            "shift+down" => "cursor_down",
            "pageup" | "ctrl+u" => "page_up",
            "pagedown" | "ctrl+d" => "page_down",
            "home" => "scroll_top",
            "end" => "scroll_bottom",
            _ => return false,
        };
        crate::layout::on_preview(self, |app| {
            crate::actions::run(app, action);
            if let Some(t) = app.cur_tab_mut().filter(|_| !action.starts_with("scroll_l") && !action.starts_with("scroll_r")) {
                t.free_scroll = false;
            }
        })
    }

    // ----------------------------------------------------------- mouse

    fn on_mouse(&mut self, m: MouseEvent) {
        crate::ui::on_mouse(self, m);
    }

    // ----------------------------------------------------------- tabs

    pub fn alloc_pane(&mut self) -> usize {
        let p = self.next_pane;
        self.next_pane += 1;
        p
    }

    /// `_copy_buffer_async`: a new tab from the current one, changed by
    /// `setup`.  The parent is never changed.
    pub fn derive_tab(
        &mut self,
        name: &str,
        done: &str,
        setup: impl FnOnce(&mut Buffer, &Data) -> Result<(), String>,
    ) -> bool {
        let pane = self.alloc_pane();
        let g = &self.groups[self.cur_group];
        let idx = g.cur;
        let t = &g.tabs[idx];
        let Some(src) = t.buf.as_ref() else { return false };
        let src_rows = src.len();
        let data = &self.streams[t.stream].data;
        let mut nb = src.derive_tab();
        if let Err(e) = setup(&mut nb, data) {
            self.notify(format!("Error: {e}"), Severity::Error);
            return false;
        }
        nb.rebuild(data);
        let rows = nb.len();
        let fresh = data.tables[nb.table].rows() as u32;
        let skip = (nb.table, data.tables[nb.table].rejected.len(), 0);
        let mut nt = t.derive(pane, format!("{}{}", idx + 1, name), nb);
        nt.fresh_since = Some(fresh);
        nt.skip = Some(skip);
        nt.row = nt.row.min(rows.saturating_sub(1));
        nt.flash(format!("{done} {} → {} rows", commas(src_rows), commas(rows)));
        let g = &mut self.groups[self.cur_group];
        g.tabs.push(nt);
        g.cur = g.tabs.len() - 1;
        true
    }

    /// `_start_rolling_timer`: a rolling window drops rows as they age,
    /// even when no data comes in (every window/10 seconds, 1–5 s).
    fn roll_windows(&mut self) {
        let now = Instant::now();
        let App { groups, streams, dirty, .. } = self;
        for g in groups.iter_mut() {
            for t in g.tabs.iter_mut() {
                let Some(b) = t.buf.as_mut() else { continue };
                let Some(w) = b.window.as_ref().filter(|w| w.rolling) else { continue };
                let secs = if w.seconds.is_nan() { 5.0 } else { (w.seconds / 10.0).clamp(1.0, 5.0) };
                let every = Duration::from_secs_f64(secs);
                if t.rolled.is_some_and(|r| now.duration_since(r) < every) {
                    continue;
                }
                t.rolled = Some(now);
                let before = b.len();
                b.rebuild(&streams[t.stream].data);
                if b.len() != before {
                    t.widths_grow = true;
                    t.row = t.row.min(b.len().saturating_sub(1));
                    *dirty = true;
                }
            }
        }
    }

    /// Change the current tab in place and rebuild it.
    /// `_clear_flash`: drop the current tab's status flash once it is
    /// `FLASH_SECS` old; true when it went.
    fn expire_flash(&mut self) -> bool {
        let Some(t) = self.cur_tab_mut() else { return false };
        if t.flash.is_some() && t.flash_text().is_none() {
            t.flash = None;
            return true;
        }
        false
    }

    /// Change the current view and rebuild it, flashing "Loaded N rows".
    pub fn in_place(&mut self, f: impl FnOnce(&mut Tab, &Data)) {
        self.in_place_as("Loaded", f)
    }

    /// As `in_place`, flashing `{done} N rows` when the view has rows, as
    /// Python's `_deferred_update_table` does when its rebuild lands; an
    /// empty `done` flashes nothing.
    pub fn in_place_as(&mut self, done: &str, f: impl FnOnce(&mut Tab, &Data)) {
        let App { groups, streams, cur_group, .. } = self;
        let g = &mut groups[*cur_group];
        let t = &mut g.tabs[g.cur];
        let d = &streams[t.stream].data;
        f(t, d);
        if let Some(b) = t.buf.as_mut() {
            b.rebuild(d);
            // a rebuild draws every row afresh: only rows that come after are new
            if t.fresh_since.is_some() {
                t.fresh_since = Some(d.tables[b.table].rows() as u32);
            }
        }
        t.widths_valid = false;
        let rows = t.rows();
        t.row = t.row.min(rows.saturating_sub(1));
        let nv = t.visible().len();
        t.col = t.col.min(nv.saturating_sub(1));
        if rows > 0 && !done.is_empty() {
            t.flash(format!("{done} {} rows", commas(rows)));
        }
    }

    pub fn close_tab(&mut self) {
        let ng = self.groups.len();
        let g = &mut self.groups[self.cur_group];
        if g.tabs.len() > 1 {
            g.tabs.remove(g.cur);
            if g.cur >= g.tabs.len() {
                g.cur = g.tabs.len() - 1;
            }
            return;
        }
        if ng > 1 {
            self.close_group();
        } else {
            self.quit = true;
        }
    }

    pub fn close_group(&mut self) {
        if self.groups.len() <= 1 {
            return;
        }
        let g = self.groups.remove(self.cur_group);
        if let Some(mut c) = self.streams[g.stream].child.take() {
            let _ = c.kill();
        }
        self.cur_group = self.cur_group.min(self.groups.len() - 1);
        if self.groups.len() == 1 {
            let g0 = &mut self.groups[0];
            g0.tabs[0].name = g0.name.clone();
        }
    }

    pub fn open_source(&mut self, src: Source, name: String, label: &str) {
        let s = self.new_stream(false);
        self.start_input(s, src, label);
        self.add_group(name, s, false);
    }

    // ----------------------------------------------------------- output

    /// The current view as headers and rows (visible columns only).
    pub fn view_rows(&self, t: &Tab) -> (Vec<String>, Vec<Vec<String>>) {
        let Some(b) = t.buf.as_ref() else { return (vec![], vec![]) };
        let d = self.data_of(t);
        let vis = b.visible();
        let headers = vis.iter().map(|&c| b.columns[c].name.clone()).collect();
        use rayon::prelude::*;
        let rows = (0..b.len())
            .into_par_iter()
            .map(|i| vis.iter().map(|&c| b.cell(d, i, c).into_owned()).collect())
            .collect();
        (headers, rows)
    }

    /// Write the current view to `path` on a thread, as Python's worker
    /// does, so a big export leaves the UI free; the outcome comes back as
    /// `Event::Wrote`.  `err_prefix` starts the failure toast.
    pub fn write_view(&self, path: &str, err_prefix: &'static str) {
        let Some(t) = self.cur_tab() else { return };
        let (h, rows) = self.view_rows(t);
        let (path, tx) = (path.to_string(), self.tx.clone());
        std::thread::spawn(move || {
            let fmt = Format::from_path(&path);
            let r = std::fs::File::create(&path).and_then(|f| {
                let mut f = std::io::BufWriter::new(f);
                output::write(&mut f, &h, &rows, fmt)?;
                std::io::Write::flush(&mut f)
            });
            let ev = match r {
                Ok(()) => Event::Wrote { text: format!("Wrote current view to {path}"), error: false },
                Err(e) => Event::Wrote { text: format!("{err_prefix}{}", crate::pyfmt::os_error(&e, &path)), error: true },
            };
            let _ = tx.send(ev);
        });
    }

    // ----------------------------------------------------------- widths

    /// Column widths for the current tab, worked out when stale.
    pub fn ensure_widths(&mut self) {
        let App { groups, streams, cur_group, .. } = self;
        let Some(g) = groups.get_mut(*cur_group) else { return };
        let Some(t) = g.tabs.get_mut(g.cur) else { return };
        let Some(b) = t.buf.as_ref() else { return };
        let d = &streams[t.stream].data;
        let n = b.columns.len();
        // under a flood, big views are measured at most twice a second
        let big = b.len() > 200_000;
        let same = t.widths_valid && t.widths.len() == n;
        if same && !t.widths_grow {
            return;
        }
        if big && t.widths.len() == n && t.widths_at.elapsed() < Duration::from_millis(500) {
            return;
        }
        let mut widths = column_widths(b, d);
        if same {
            for (w, had) in widths.iter_mut().zip(&t.widths) {
                *w = (*w).max(*had);
            }
        }
        t.widths = widths;
        (t.widths_valid, t.widths_grow) = (true, false);
        t.widths_at = Instant::now();
    }

    // ----------------------------------------------------------- main loop

    pub fn run_loop<B: ratatui::backend::Backend>(&mut self, term: &mut ratatui::Terminal<B>) -> std::io::Result<()> {
        if let Ok(s) = term.size() {
            self.size = (s.width, s.height);
        }
        let mut last_draw = Instant::now() - Duration::from_secs(1);
        let mut search_wait = false;
        let mut last_spin = Instant::now();
        let mut last_roll = Instant::now();
        let mut last_memory = Instant::now();
        let mut last_fit = Instant::now() - crate::limit::FIT_EVERY;
        while !self.quit {
            // (lines that wait under a limit on the memory are taken at
            // once: their reader reads no further until they are)
            let wait = Duration::from_millis(if self.behind { 1 } else { 30 });
            let keys = event::poll(wait)?;
            // (what the turn takes from here is work, and is timed for `:prof`)
            let turn = Instant::now();
            let mut drew = Duration::ZERO;
            if keys {
                loop {
                    let ev = event::read()?;
                    self.on_event(ev);
                    if !event::poll(Duration::ZERO)? || self.quit {
                        break;
                    }
                }
            }
            self.pump();
            if !self.session_checked && self.started.elapsed() >= Duration::from_millis(300) {
                self.session_checked = true;
                crate::sessions::startup(self);
                self.dirty = true;
            }
            if last_roll.elapsed() >= Duration::from_secs(1) {
                last_roll = Instant::now();
                self.roll_windows();
            }
            if last_memory.elapsed() >= Duration::from_secs(1) {
                last_memory = Instant::now();
                self.check_memory();
                self.prof_tick(Instant::now());
            }
            // (what fits a limit on the memory is worked out more often:
            // a file is read at a hundred megabytes in that second)
            if let Some(m) = self.memory_limit
                && (last_fit.elapsed() >= crate::limit::FIT_EVERY || self.unfit >= crate::limit::part(m.bytes))
            {
                last_fit = Instant::now();
                self.hold_to_memory();
            }
            if last_spin.elapsed() >= Duration::from_millis(100) {
                last_spin = Instant::now();
                self.frame += 1;
                let now = Instant::now();
                let before = self.toasts.len();
                self.toasts.retain(|t| t.until > now);
                if self.caption.as_ref().is_some_and(|c| c.1 <= now) {
                    self.caption = None;
                    self.dirty = true;
                }
                let blink = self.frame % 8 == 0
                    && self.groups.len() > 1
                    && self.groups[self.cur_group].name.starts_with('⏵')
                    && self.streams.get(self.groups[self.cur_group].stream).is_some_and(|s| !s.done);
                if blink
                    || before != self.toasts.len()
                    || self.expire_flash()
                    || self.cur_tab().is_some_and(|t| t.buf.is_none())
                {
                    self.dirty = true;
                }
            }
            // widths that the twice-a-second limit left unmeasured are measured
            // once it has passed, also when nothing else asks for a frame
            if !self.dirty && self.cur_tab().is_some_and(|t| (!t.widths_valid || t.widths_grow) && t.buf.is_some() && t.widths_at.elapsed() >= Duration::from_millis(500)) {
                self.dirty = true;
            }
            if self.dirty && last_draw.elapsed() >= Duration::from_millis(16) {
                self.ensure_widths();
                let (gi, ti) = (self.cur_group, self.groups[self.cur_group].cur);
                if let Some(t) = self.groups[gi].tabs.get_mut(ti) {
                    if t.refresh_search(&self.streams[t.stream].data, false) {
                        search_wait = true;
                    }
                }
                let before = Instant::now();
                term.draw(|f| crate::ui::draw(f, self)).map_err(|e| std::io::Error::other(e.to_string()))?;
                drew = before.elapsed();
                self.dirty = false;
                last_draw = Instant::now();
                if std::mem::take(&mut search_wait) {
                    self.dirty = true;
                }
            }
            if let Some(p) = &mut self.prof {
                p.turn(turn.elapsed(), drew);
            }
        }
        for s in self.streams.iter_mut() {
            if let Some(mut c) = s.child.take() {
                let _ = c.kill();
            }
        }
        Ok(())
    }
}

/// Rows a streamed view widens its columns for (`COLUMN_WIDTH_SAMPLE_SIZE`).
pub(crate) const COLUMN_WIDTH_SAMPLE_SIZE: usize = 10_000;

/// Display width of every column over the shown rows, header included.
pub fn column_widths(b: &Buffer, d: &Data) -> Vec<usize> {
    use rayon::prelude::*;
    let vis = b.visible();
    let mut w = vec![0usize; b.columns.len()];
    for &c in &vis {
        w[c] = b.columns[c].header().width();
    }
    let n = b.len();
    let per: Vec<usize> = vis
        .par_iter()
        .map(|&c| {
            (0..n)
                .into_par_iter()
                .with_min_len(4096)
                .map(|i| {
                    let s = b.cell(d, i, c);
                    if s.is_ascii() { s.len() } else { s.width() }
                })
                .max()
                .unwrap_or(0)
        })
        .collect();
    for (k, &c) in vis.iter().enumerate() {
        w[c] = w[c].max(per[k]);
    }
    w
}

pub fn basename(p: &str) -> String {
    std::path::Path::new(p).file_name().map(|s| s.to_string_lossy().into_owned()).unwrap_or_else(|| p.to_string())
}

/// `📄` / `⏵` at the front of a group name.
pub fn icon_of(name: &str) -> &str {
    for i in ["📄", "⏵", "✓"] {
        if name.starts_with(i) {
            return i;
        }
    }
    ""
}

pub fn commas(n: usize) -> String {
    crate::markup::commas(n)
}

/// Whether a column holds counts worked out per group.
pub fn per_group(c: &buffer::Column) -> bool {
    matches!(c.src, Src::Count | Src::Aggregate(_))
}

pub fn is_count(c: &buffer::Column) -> bool {
    c.name == COUNT && matches!(c.src, Src::Count)
}

pub fn is_datetime(c: &buffer::Column) -> bool {
    c.effective_type() == Some(ColumnType::Datetime)
}

pub fn make_filter(col: Option<String>, pat: &str, exclude: bool) -> Result<Filter, String> {
    Filter::regex(col, pat, exclude)
}
