//! `:prof`: what nless holds and how hard it works, a row a second, in a
//! tab of its own.
//!
//! The tab shows the newest reading as a bar for each number, with the
//! readings before it as a line of marks beside the bar ([`draw`]).
//!
//! Under it the readings are lines of CSV that nless writes for itself
//! into a stream with no input, so `:prof table` shows them as a table
//! like any other: it is sorted, filtered, followed and written out with
//! the keys of every table.
//!
//! The stream is nless's own ([`crate::app::Stream::own`]): the limits are
//! on the inputs and leave it be, `:pause` does not stop it, and it is not
//! an input that is still being read when the memory runs short.

use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::Paragraph;

use crate::app::App;
use crate::markup::commas;
use crate::memory::{self, Sample};
use crate::ui::color;

/// The name of the tab.
pub const NAME: &str = "prof";

/// The columns.  Sizes are in MB (2^20 bytes), times in milliseconds.
pub const HEADER: &str = "time,memory_mb,left_mb,used_pct,lines,lines_per_s,mb_per_s,waiting_mb,dropped,cpu_pct,\
work_ms,draw_ms,slowest_ms,frames,lines_mb,columns_mb,views_mb,other_mb,state";

/// The readings kept for the marks beside the bars: ten minutes.
pub const KEPT: usize = 600;

pub struct Prof {
    /// The stream the rows go to.
    pub stream: usize,
    /// The tab shows the rows as a table (`:prof table`), and not the bars.
    pub table: bool,
    /// The newest readings, the last one last.
    pub history: VecDeque<Reading>,
    /// When the last row was written, and the processor time nless had
    /// taken by then.
    pub last: Instant,
    cpu: Option<Duration>,
    /// Lines taken in from the inputs since then, and their bytes.
    pub lines: usize,
    pub bytes: u64,
    /// The time the turns of the loop took since then: all but the
    /// drawing, the drawing, and the longest turn.
    pub work: Duration,
    pub draw: Duration,
    pub slowest: Duration,
    /// Screens drawn.
    pub frames: u32,
}

impl Prof {
    /// A turn of the loop took `all`, `drew` of it drawing the screen.
    pub fn turn(&mut self, all: Duration, drew: Duration) {
        self.work += all.saturating_sub(drew);
        self.draw += drew;
        self.slowest = self.slowest.max(all);
        self.frames += u32::from(!drew.is_zero());
    }
}

/// What nless held at one moment, and what it did in the second before.
#[derive(Clone, Debug, Default)]
pub struct Reading {
    /// The time of day.
    pub time: String,
    /// None on a system whose memory cannot be read.
    pub memory: Option<Sample>,
    /// Lines held from the inputs, and lines taken out so far.
    pub lines: usize,
    pub dropped: usize,
    pub lines_per_s: f64,
    pub bytes_per_s: f64,
    /// The most bytes that were read and not yet taken in, at one time.
    pub waiting: u64,
    /// Processor time, in percent of one core.
    pub cpu: Option<f64>,
    pub work: Duration,
    pub draw: Duration,
    pub slowest: Duration,
    pub frames: u32,
    /// Bytes the lines, the columns and the views fill.
    pub parts: (usize, usize, usize),
    pub state: &'static str,
}

const MB: f64 = (1u64 << 20) as f64;

fn mb(bytes: u64) -> String {
    format!("{:.1}", bytes as f64 / MB)
}

fn ms(d: Duration) -> String {
    format!("{:.1}", d.as_secs_f64() * 1000.0)
}

impl Reading {
    /// What is held and is not the rows: the program, room kept to grow
    /// into, memory freed and not yet given back.
    fn other(&self) -> Option<u64> {
        let (lines, tables, views) = self.parts;
        self.memory.map(|s| s.used.saturating_sub((lines + tables + views) as u64))
    }

    /// The row of the table (the columns of [`HEADER`]).
    pub fn csv(&self) -> String {
        let (memory, left, used) = match self.memory {
            Some(s) => (mb(s.used), mb(s.left), format!("{:.1}", s.share() * 100.0)),
            // (the cells are empty)
            None => Default::default(),
        };
        [
            self.time.clone(),
            memory,
            left,
            used,
            self.lines.to_string(),
            format!("{:.0}", self.lines_per_s),
            format!("{:.2}", self.bytes_per_s / MB),
            mb(self.waiting),
            self.dropped.to_string(),
            self.cpu.map(|c| format!("{c:.0}")).unwrap_or_default(),
            ms(self.work),
            ms(self.draw),
            ms(self.slowest),
            self.frames.to_string(),
            mb(self.parts.0 as u64),
            mb(self.parts.1 as u64),
            mb(self.parts.2 as u64),
            self.other().map(mb).unwrap_or_default(),
            self.state.to_string(),
        ]
        .join(",")
    }
}

impl App {
    /// A stream with no input, whose lines nless writes itself.
    pub fn own_stream(&mut self, name: &str, header: &str) -> usize {
        let s = self.new_stream(false);
        let now = crate::input::now();
        let st = &mut self.streams[s];
        st.own = true;
        let si = st.data.lines.source_index(name);
        st.data.lines.push(header, now, si);
        // (the header is all of the first batch: the tab is set up from it
        // at once, and not when the first row has come)
        st.first_at = Some(now - crate::ingest::FIRST_BATCH_SECS);
        st.arrived += 1;
        s
    }

    /// `:prof`: open the feed, or go to it where it is open.  `table`:
    /// show its rows as a table, and not the bars.
    pub fn open_prof(&mut self, table: bool) {
        self.dirty = true;
        if let Some(p) = &mut self.prof
            && let Some(gi) = self.groups.iter().position(|g| g.stream == p.stream)
        {
            p.table = table;
            self.cur_group = gi;
            let g = &mut self.groups[gi];
            g.cur = g.tabs.iter().position(|t| t.panel).unwrap_or(g.cur);
            return;
        }
        let s = self.own_stream(NAME, HEADER);
        self.add_group(NAME.to_string(), s, false);
        let t = &mut self.groups[self.cur_group].tabs[0];
        t.forced = Some(",".to_string());
        t.tailing = true;
        t.panel = true;
        self.prof = Some(Prof {
            stream: s,
            table,
            history: VecDeque::new(),
            last: Instant::now(),
            cpu: memory::cpu_time(),
            lines: 0,
            bytes: 0,
            work: Duration::ZERO,
            draw: Duration::ZERO,
            slowest: Duration::ZERO,
            frames: 0,
        });
    }

    /// Whether the tab that is shown is the feed's, drawn as its bars.
    pub fn prof_panel(&self) -> bool {
        self.prof.as_ref().is_some_and(|p| !p.table && self.cur_tab().is_some_and(|t| t.panel && t.stream == p.stream))
    }

    /// What the rows fill: (the lines, the columns split from them, the
    /// views).  The room kept to grow into is not in it, and the long
    /// lists are sampled: it is quick enough to be read every second.
    pub fn filled_parts(&self) -> (usize, usize, usize) {
        let lines = self.streams.iter().map(|s| s.data.lines.filled()).sum();
        let tables = self.streams.iter().flat_map(|s| &s.data.tables).map(|t| t.filled()).sum();
        let views = self.groups.iter().flat_map(|g| &g.tabs).map(|t| t.buf.as_ref().map_or(0, |b| b.filled())).sum();
        (lines, tables, views)
    }

    /// Take a reading and write it as a row of the feed: what is held
    /// now, and what was done since the last one.  The feed ends when its
    /// tabs are closed.
    pub fn prof_tick(&mut self, now: Instant) {
        let Some(mut p) = self.prof.take() else { return };
        if !self.groups.iter().any(|g| g.stream == p.stream) {
            let st = &mut self.streams[p.stream];
            st.done = true;
            st.data = Default::default();
            return;
        }
        let secs = now.duration_since(p.last).as_secs_f64().max(0.001);
        let cpu = memory::cpu_time();
        let inputs = || self.streams.iter().filter(|s| !s.own);
        let reading = Reading {
            time: chrono::Local::now().format("%H:%M:%S").to_string(),
            memory: self.memory.last,
            lines: inputs().map(|s| s.data.lines.len()).sum(),
            dropped: inputs().map(|s| s.data.lines.gone).sum(),
            lines_per_s: p.lines as f64 / secs,
            bytes_per_s: p.bytes as f64 / secs,
            waiting: self.gate.peak(),
            cpu: p.cpu.zip(cpu).map(|(was, is)| is.saturating_sub(was).as_secs_f64() / secs * 100.0),
            work: p.work,
            draw: p.draw,
            slowest: p.slowest,
            frames: p.frames,
            parts: self.filled_parts(),
            state: if self.is_paused() {
                "paused"
            } else if self.full {
                "full"
            } else if self.reading() {
                "reading"
            } else {
                "ended"
            },
        };
        let st = &mut self.streams[p.stream];
        st.data.lines.push(&reading.csv(), crate::input::now(), 0);
        st.arrived += 1;
        if p.history.len() == KEPT {
            p.history.pop_front();
        }
        p.history.push_back(reading);
        (p.last, p.cpu) = (now, cpu);
        (p.lines, p.bytes, p.frames) = (0, 0, 0);
        (p.work, p.draw, p.slowest) = (Duration::ZERO, Duration::ZERO, Duration::ZERO);
        self.prof = Some(p);
        self.dirty = true;
    }
}

// ---------------------------------------------------------------- the bars

/// The width of the names, and of the numbers after a bar.
const LABEL: usize = 14;
const VALUE: usize = 36;

/// A turn of the loop this long fills its bar: a key that waits longer
/// is felt.
const SLOW: Duration = Duration::from_millis(250);

/// One bar: a name, how full it is (0 to 1), its numbers in words, and
/// the same number in the readings before, oldest first.
struct Bar {
    label: &'static str,
    share: f64,
    color: Color,
    value: String,
    trend: Option<Vec<f64>>,
}

/// `width` cells, `share` of them filled, to an eighth of a cell.  A
/// share above nothing shows.
fn gauge(share: f64, width: usize, fg: Color, track: Color) -> [Span<'static>; 2] {
    let share = if share.is_finite() { share.clamp(0.0, 1.0) } else { 0.0 };
    let eighths = ((share * width as f64 * 8.0).round() as usize).max(usize::from(share > 0.0)).min(width * 8);
    let mut filled = "█".repeat(eighths / 8);
    if eighths % 8 > 0 {
        filled.push(['▏', '▎', '▍', '▌', '▋', '▊', '▉'][eighths % 8 - 1]);
    }
    let rest = " ".repeat(width - eighths.div_ceil(8));
    [Span::styled(filled, Style::default().fg(fg).bg(track)), Span::styled(rest, Style::default().bg(track))]
}

/// The newest `width` of the values as marks of eight heights, the
/// highest of them a full one.
fn marks(values: &[f64], width: usize) -> String {
    let shown = &values[values.len().saturating_sub(width)..];
    let most = shown.iter().copied().fold(0.0, f64::max);
    let mark = |v: &f64| {
        let level = if most > 0.0 { (v / most * 7.0).round().clamp(0.0, 7.0) as usize } else { 0 };
        ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'][level]
    };
    shown.iter().map(mark).collect()
}

/// Draw the feed's tab: the newest reading, a bar for each number.
pub fn draw(f: &mut Frame, app: &App, r: Rect) {
    let Some(p) = &app.prof else { return };
    let muted = Style::default().fg(color(app, "muted"));
    let Some(now) = p.history.back() else {
        f.render_widget(Paragraph::new(" Taking the first reading…").style(muted), r);
        return;
    };
    let (accent, track) = (color(app, "accent"), color(app, "scrollbar_bg"));
    let trend = |of: &dyn Fn(&Reading) -> f64| Some(p.history.iter().map(of).collect::<Vec<f64>>());
    let most = |of: &dyn Fn(&Reading) -> f64| p.history.iter().map(of).fold(0.0, f64::max);
    let part_of = |part: f64, all: f64| if all > 0.0 { part / all } else { 0.0 };

    let mut bars: Vec<Option<Bar>> = vec![];
    // the memory, and what fills it
    let used = now.memory.map_or(0.0, |s| s.used as f64);
    let (share, value, level) = match (now.memory, app.memory_limit) {
        (None, _) => (0.0, "not read on this system".to_string(), accent),
        // (a limit holds nless near it: that is not a warning)
        (Some(s), Some(m)) => {
            let share = part_of(used, m.bytes as f64);
            (share, format!("{} of a {} limit · {:.0}%", memory::size(s.used), memory::size(m.bytes), share * 100.0), accent)
        }
        (Some(s), None) => {
            let level = match s.share() {
                x if x >= memory::CRITICAL => Color::Red,
                x if x >= memory::TIGHT => Color::Yellow,
                _ => accent,
            };
            (s.share(), format!("{} · {} left · {:.1}%", memory::size(s.used), memory::size(s.left), s.share() * 100.0), level)
        }
    };
    bars.push(Some(Bar { label: "Memory", share, color: level, value, trend: trend(&|r| r.memory.map_or(0.0, |s| s.used as f64)) }));
    let (lines, columns, views) = now.parts;
    for (label, bytes) in [("  lines", Some(lines as u64)), ("  columns", Some(columns as u64)), ("  views", Some(views as u64)), ("  other", now.other())] {
        let Some(bytes) = bytes else { continue };
        let share = part_of(bytes as f64, used);
        bars.push(Some(Bar { label, share, color: accent, value: format!("{} · {:.0}%", memory::size(bytes), share * 100.0), trend: None }));
    }
    bars.push(None);
    // what comes in
    bars.push(Some(Bar {
        label: "Lines read",
        share: part_of(now.lines_per_s, most(&|r| r.lines_per_s)),
        color: accent,
        value: format!("{} /s · {:.2} MB/s", commas(now.lines_per_s.round() as usize), now.bytes_per_s / MB),
        trend: trend(&|r| r.lines_per_s),
    }));
    let room = match app.gate.most.load(Ordering::Relaxed) {
        0 => most(&|r| r.waiting as f64).max(MB),
        most => most as f64,
    };
    bars.push(Some(Bar {
        label: "Waiting",
        share: part_of(now.waiting as f64, room),
        color: accent,
        value: format!("{} at most, not yet taken in", memory::size(now.waiting)),
        trend: trend(&|r| r.waiting as f64),
    }));
    bars.push(None);
    // the work
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    bars.push(Some(match now.cpu {
        Some(cpu) => Bar {
            label: "Processor",
            share: cpu / (100.0 * cores as f64),
            color: accent,
            value: format!("{cpu:.0}% of a core · {cores} cores"),
            trend: trend(&|r| r.cpu.unwrap_or(0.0)),
        },
        None => Bar { label: "Processor", share: 0.0, color: accent, value: "not read on this system".into(), trend: None },
    }));
    bars.push(Some(Bar {
        label: "Loop work",
        share: now.work.as_secs_f64(),
        color: accent,
        value: format!("{} ms a second", ms(now.work)),
        trend: trend(&|r| r.work.as_secs_f64()),
    }));
    bars.push(Some(Bar {
        label: "Loop draw",
        share: now.draw.as_secs_f64(),
        color: accent,
        value: format!("{} ms a second · {} frames", ms(now.draw), now.frames),
        trend: trend(&|r| r.draw.as_secs_f64()),
    }));
    let slow = part_of(now.slowest.as_secs_f64(), SLOW.as_secs_f64());
    bars.push(Some(Bar {
        label: "Slowest turn",
        share: slow,
        color: match slow {
            x if x >= 1.0 => Color::Red,
            x if x >= 0.4 => Color::Yellow,
            _ => accent,
        },
        value: format!("{} ms", ms(now.slowest)),
        trend: trend(&|r| r.slowest.as_secs_f64()),
    }));

    // a narrow screen has no marks, and then no numbers
    let room = (r.width as usize).saturating_sub(LABEL + 2);
    let bar_w = (room / 4).clamp(10, 40);
    let marks_w = room.saturating_sub(bar_w + VALUE + 4);
    let marks_w = if marks_w >= 10 { marks_w.min(KEPT) } else { 0 };
    let state = match now.state {
        "reading" => color(app, "status_tailing"),
        "ended" => color(app, "muted"),
        _ => Color::Yellow,
    };
    let mut out = vec![
        Line::from(vec![
            Span::styled(format!(" ● {}", now.state), Style::default().fg(state).add_modifier(Modifier::BOLD)),
            Span::raw(format!("   {} lines held   {} dropped", commas(now.lines), commas(now.dropped))),
            Span::styled(format!("   as of {}", now.time), muted),
        ]),
        Line::default(),
    ];
    for bar in bars {
        let Some(bar) = bar else {
            out.push(Line::default());
            continue;
        };
        let mut spans = vec![Span::raw(format!(" {:<LABEL$} ", bar.label))];
        spans.extend(gauge(bar.share, bar_w, bar.color, track));
        spans.push(Span::raw(format!("  {:<VALUE$}", bar.value)));
        if let Some(t) = bar.trend.filter(|_| marks_w > 0) {
            spans.push(Span::styled(format!("  {}", marks(&t, marks_w)), muted));
        }
        out.push(Line::from(spans));
    }
    f.render_widget(Paragraph::new(out), r);
}
