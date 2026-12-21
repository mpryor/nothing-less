//! Drawing (spec/ui-and-interfaces.md §2), the mouse (§9.3) and the help
//! screen.

use std::time::Instant;

use crossterm::event::{KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::Frame;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Borders, Clear, Paragraph};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::app::{App, SPINNER, Severity, Tab};
use crate::markup::{parse_color, to_line};

pub const SEP: usize = 3;

pub fn color(app: &App, slot: &str) -> Color {
    parse_color(app.theme.get(slot)).unwrap_or(Color::Reset)
}

/// Where things were drawn, for the mouse.
#[derive(Default, Clone, Debug)]
pub struct Hits {
    pub view: Rect,
    pub tabs: Vec<(u16, u16, usize)>,
    pub tab_row: u16,
    pub groups: Vec<(u16, u16, usize)>,
    /// the group bar's text row; its border rows above and below click the same
    pub group_row: Option<u16>,
    /// x ranges of visible columns on the header line: (x0, x1, visible index)
    pub cols: Vec<(u16, u16, usize)>,
    pub header: bool,
    pub help_hint: (u16, u16),
    pub menus: Vec<(u16, u16, &'static str)>,
    pub select: Option<Rect>,
    pub prompt: Option<Rect>,
    /// scrollbars: (x, y, cells, virtual size, page)
    pub vbar: Option<(u16, u16, usize, usize, usize)>,
    pub hbar: Option<(u16, u16, usize, usize, usize)>,
}

thread_local! {
    static HITS: std::cell::RefCell<Hits> = Default::default();
    static HOVER: std::cell::Cell<Option<(u16, u16)>> = const { std::cell::Cell::new(None) };
    static LAST_CLICK: std::cell::Cell<Option<(Instant, usize)>> = const { std::cell::Cell::new(None) };
    /// A grabbed scrollbar thumb: (vertical, grab coordinate, position then, cells, virtual size)
    static GRAB: std::cell::Cell<Option<(bool, u16, usize, usize, usize)>> = const { std::cell::Cell::new(None) };
    /// Where the pointer last moved to (Textual's hover for scrollbars)
    static POINTER: std::cell::Cell<Option<(u16, u16)>> = const { std::cell::Cell::new(None) };
}

pub fn draw(f: &mut Frame, app: &mut App) {
    crate::layout::with_preview(app, |app| draw_screen(f, app));
}

fn draw_screen(f: &mut Frame, app: &mut App) {
    let area = f.area();
    app.size = (area.width, area.height);
    let mut hits = Hits::default();
    // Textual paints its own background and text color under everything
    crate::textual::fill(f.buffer_mut(), area);
    let mut y = area.y;
    // title bar
    draw_title(f, app, Rect::new(area.x, y, area.width, 1), &mut hits);
    y += 1;
    if app.groups.len() > 1 {
        draw_groups(f, app, Rect::new(area.x, y, area.width, 3), &mut hits);
        y += 3;
    }
    draw_tabs(f, app, Rect::new(area.x, y, area.width, 2), &mut hits);
    y += 2;
    let status_y = area.bottom().saturating_sub(1);
    let mut bottom = status_y;
    let note = app.example_note();
    if !note.is_empty() {
        bottom = bottom.saturating_sub(note.len() as u16).max(y);
        let st = Style::default().fg(color(app, "accent")).add_modifier(Modifier::BOLD);
        let r = Rect::new(area.x, bottom, area.width, status_y - bottom);
        f.render_widget(Paragraph::new(note.into_iter().map(Line::raw).collect::<Vec<_>>()).style(st), r);
    }
    if let Some(p) = &app.prompt {
        let h = p.input.height().min(bottom.saturating_sub(y));
        bottom -= h;
        let r = Rect::new(area.x, bottom, area.width, h);
        f.render_widget(Clear, r);
        let st = prompt_styles(app);
        if let Some((cx, cy)) = p.input.render(r, f.buffer_mut(), &st) {
            f.set_cursor_position((cx, cy));
        }
        hits.prompt = Some(r);
    }
    // NlessSelect docks at the bottom: its log, then its Input
    let mut select_area = None;
    if app.select.is_some() {
        let h = (crate::textual::LOG_ROWS as u16 + 2 + crate::prompt::INPUT_HEIGHT).min(bottom.saturating_sub(y));
        bottom -= h;
        select_area = Some(Rect::new(area.x, bottom, area.width, h));
    }
    let view = Rect::new(area.x, y, area.width, bottom.saturating_sub(y));
    hits.view = view;
    if app.groups.is_empty() {
        return;
    }
    let raw = app.cur_tab().is_some_and(|t| t.pager());
    if app.prof_panel() {
        crate::prof::draw(f, app, view);
    } else if app.cur_tab().is_some_and(|t| t.buf.is_none() && app.streams[t.stream].done && app.streams[t.stream].data.lines.len() == 0) {
        // empty input: nothing to show
    } else if app.cur_tab().is_some_and(|t| t.buf.is_none()) {
        let frame = SPINNER[app.frame as usize % SPINNER.len()];
        let n = app.cur_tab().map_or(0, |t| app.streams[t.stream].data.lines.len());
        let msg = format!("{frame} Loading… ({} lines)", crate::markup::commas(n));
        f.render_widget(Paragraph::new(msg).style(Style::default().fg(color(app, "muted"))), view);
    } else {
        // Textual shows a 2-column vertical scrollbar once the rows overflow and a
        // 1-row horizontal one once the columns do; each one can bring on the other
        let n = app.cur_tab().map_or(0, |t| t.rows());
        let virt_h = n + usize::from(!raw);
        let virt_w = virtual_width(app, raw);
        let (w, h) = (view.width as usize, view.height as usize);
        let mut vbar = virt_h > h;
        let mut hbar = virt_w > w;
        if vbar && !hbar {
            hbar = virt_w > w.saturating_sub(2);
        }
        if hbar && !vbar {
            vbar = virt_h > h.saturating_sub(1);
        }
        vbar &= w > 2;
        hbar &= h > 1;
        let inner = Rect {
            width: view.width - if vbar { 2 } else { 0 },
            height: view.height - u16::from(hbar),
            ..view
        };
        hits.view = inner;
        if raw {
            draw_raw(f, app, inner);
        } else {
            draw_table(f, app, inner, &mut hits);
        }
        let (track0, thumb0) = (color(app, "scrollbar_bg"), color(app, "scrollbar_fg"));
        let (pos_y, pos_x) = app.cur_tab().map_or((0, 0), |t| (t.scroll_y, t.scroll_x));
        let buf = f.buffer_mut();
        let pointer = POINTER.with(|p| p.get());
        let grab = GRAB.with(|g| g.get()).map(|g| g.0);
        // nless sets the scrollbar colours; hover and grab keep Textual's own
        let colours = |vertical: bool, over: bool| {
            if grab == Some(vertical) {
                (crate::textual::GUTTER, crate::textual::PRIMARY)
            } else if over {
                (crate::textual::GUTTER, crate::textual::THUMB_HOVER)
            } else {
                (track0, thumb0)
            }
        };
        if vbar {
            let x = view.right() - 2;
            let over = pointer.is_some_and(|(px, py)| px >= x && px < view.right() && py >= inner.y && py < inner.bottom());
            let (track, thumb) = colours(true, over);
            let blank = Style::default().fg(crate::textual::FG).bg(track);
            for y in inner.y..inner.bottom() {
                for dx in 0..2 {
                    let c = &mut buf[(x + dx, y)];
                    c.reset();
                    c.set_style(blank);
                }
            }
            crate::textual::scrollbar_in(buf, x, view.y, inner.height as usize, virt_h, pos_y, track, thumb);
            hits.vbar = Some((x, view.y, inner.height as usize, virt_h, pos_y));
        }
        if hbar {
            let y = view.bottom() - 1;
            let over = pointer.is_some_and(|(px, py)| py == y && px >= inner.x && px < inner.right());
            let (track, thumb) = colours(false, over);
            let blank = Style::default().fg(crate::textual::FG).bg(track);
            for x in inner.x..inner.right() {
                let c = &mut buf[(x, y)];
                c.reset();
                c.set_style(blank);
            }
            if vbar {
                // $scrollbar-corner-color
                for x in inner.right()..view.right() {
                    buf[(x, y)].reset();
                    buf[(x, y)].set_bg(crate::textual::GUTTER);
                }
            }
            crate::textual::hscrollbar_in(buf, view.x, y, inner.width as usize, virt_w, pos_x, track, thumb);
            hits.hbar = Some((view.x, y, inner.width as usize, virt_w, pos_x));
        }
    }
    draw_status(f, app, Rect::new(area.x, status_y, area.width, 1));
    draw_toasts(f, app, Rect::new(area.x, y, area.width, status_y.saturating_sub(y)));
    if let (Some(s), Some(r)) = (&app.select, select_area) {
        hits.select = Some(draw_select(f, app, s, r));
    }
    crate::screens::draw_getting_started(f, app, area);
    if app.help.is_some() {
        draw_help(f, app, area);
        // the help screen has its own toast rack, above its footer
        draw_toasts(f, app, Rect::new(area.x, area.y, area.width, area.height.saturating_sub(1)));
    }
    crate::screens::draw_menu(f, app, area);
    draw_caption(f, app, area);
    if app.recipe_panel.is_some() {
        draw_recipe(f, app, area);
    }
    HITS.with(|h| *h.borrow_mut() = hits);
}

fn prompt_styles(app: &App) -> crate::prompt::PromptStyles {
    let mut st = crate::prompt::PromptStyles::default();
    st.muted = Style::default().fg(color(app, "muted"));
    st.placeholder = Style::default().fg(color(app, "muted"));
    st.highlight = Style::default().fg(color(app, "cursor_fg")).bg(color(app, "cursor_bg"));
    st.border = Style::default().fg(Color::Green);
    st
}

const MENUS: [&str; 4] = ["File", "View", "Data", "Search"];

fn draw_title(f: &mut Frame, app: &App, r: Rect, hits: &mut Hits) {
    let brand = color(app, "brand");
    let muted = Style::default().fg(color(app, "muted"));
    let mut spans = vec![Span::raw(" "), Span::styled("nless", Style::default().fg(brand)), Span::raw("  ")];
    let mut x = r.x + 8;
    for m in MENUS {
        let label = format!(" {m} ");
        let w = label.width() as u16;
        hits.menus.push((x, x + w, m));
        let hovered = HOVER.with(|h| h.get()).is_some_and(|(hx, hy)| hy == r.y && hx >= x && hx < x + w);
        x += w;
        spans.push(Span::styled(label, if hovered { Style::default().fg(color(app, "accent")) } else { muted }));
    }
    let key = app.bindings.first_key("app.help").unwrap_or_else(|| "?".into());
    let hint = format!("{} help", crate::keymap::display(&key));
    let used: usize = spans.iter().map(|s| s.content.width()).sum();
    let pad = (r.width as usize).saturating_sub(used + hint.width());
    spans.push(Span::raw(" ".repeat(pad)));
    hits.help_hint = (r.x + (used + pad) as u16, r.right());
    spans.push(Span::styled(hint, muted));
    f.render_widget(Paragraph::new(Line::from(spans)), r);
}

fn draw_groups(f: &mut Frame, app: &App, r: Rect, hits: &mut Hits) {
    let accent = color(app, "accent");
    let muted = color(app, "muted");
    let block = Block::default().borders(Borders::ALL).border_type(BorderType::Rounded).border_style(Style::default().fg(muted));
    let inner = block.inner(r);
    f.render_widget(block, r);
    // `_tick_group_bar`: the current group's ⏵ blinks every 0.8 s
    // while it streams, a figure space in its off beat.
    let blink = app.groups.len() > 1 && (app.frame / 8) % 2 == 1;
    let texts: Vec<String> = app
        .groups
        .iter()
        .enumerate()
        .map(|(i, g)| {
            let name = group_label(app, g);
            if i != app.cur_group {
                return name;
            }
            match name.strip_prefix('⏵') {
                Some(r) if blink => format!("[\u{2007}{r}]"),
                _ => format!("[{name}]"),
            }
        })
        .collect();
    const GAP: u16 = 3;
    let (left, right) = (inner.x + 2, inner.right().saturating_sub(1));
    let widths: Vec<u16> = texts.iter().map(|t| t.width() as u16).collect();
    let (first, last) = bar_window(&widths, GAP, app.cur_group, right.saturating_sub(left));
    let more = (first > 0, last + 1 < texts.len());
    let mut spans = vec![Span::raw(" ")];
    let mut x = left;
    if more.0 {
        spans.push(Span::styled(MORE_LEFT, Style::default().fg(accent)));
        hits.groups.push((x, x + MARK, first - 1));
        x += MARK;
    }
    let end = if more.1 { right.saturating_sub(MARK) } else { right };
    for i in first..=last.min(texts.len().saturating_sub(1)) {
        if i > first {
            spans.push(Span::raw("   "));
            x += GAP;
        }
        let current = i == app.cur_group;
        let style = if current { Style::default().fg(accent).add_modifier(Modifier::BOLD) } else { Style::default().fg(muted) };
        // (only a name wider than the bar itself is cut short)
        let text = shortened(&texts[i], end.saturating_sub(x) as usize);
        let w = text.width() as u16;
        hits.groups.push((x, x + w, i));
        let hovered = HOVER.with(|h| h.get()).is_some_and(|(hx, hy)| hy + 1 >= inner.y && hy <= inner.y + 1 && hx >= x && hx < x + w);
        let style = if hovered && !current { style.add_modifier(Modifier::REVERSED) } else { style };
        x += w;
        spans.push(Span::styled(text, style));
    }
    hits.group_row = Some(inner.y);
    f.render_widget(Paragraph::new(Line::from(spans)), Rect::new(inner.x + 1, inner.y, inner.width.saturating_sub(1), 1));
    if more.1 {
        hits.groups.push((right - MARK, right, last + 1));
        f.render_widget(Paragraph::new(Span::styled(MORE_RIGHT, Style::default().fg(accent))), Rect::new(right - MARK, inner.y, MARK, 1));
    }
}

/// The mark at an end of a bar that has more than it shows.
const MORE_LEFT: &str = "‹ ";
const MORE_RIGHT: &str = " ›";
const MARK: u16 = 2;

/// The items of a bar to draw, first and last, when they do not all fit in
/// `width`: the current one, as many of those before it as fit, then as
/// many of those after.  An end that leaves items out takes `MARK` cells.
/// Items are `gap` cells apart.
pub(crate) fn bar_window(widths: &[u16], gap: u16, cur: usize, width: u16) -> (usize, usize) {
    let n = widths.len();
    if n == 0 {
        return (0, 0);
    }
    let span = |a: usize, b: usize| widths[a..=b].iter().map(|&w| w as u32).sum::<u32>() + (gap as u32) * (b - a) as u32;
    let room = |a: usize, b: usize| {
        let marks = u32::from(a > 0) + u32::from(b + 1 < n);
        (width as u32).saturating_sub(marks * MARK as u32)
    };
    if span(0, n - 1) <= width as u32 {
        return (0, n - 1);
    }
    let cur = cur.min(n - 1);
    let first = (0..=cur).find(|&a| span(a, cur) <= room(a, cur)).unwrap_or(cur);
    let mut last = cur;
    while last + 1 < n && span(first, last + 1) <= room(first, last + 1) {
        last += 1;
    }
    (first, last)
}

/// `text`, or as much of it as fits in `width` cells with a `…` at its end.
fn shortened(text: &str, width: usize) -> String {
    if text.width() <= width {
        return text.to_string();
    }
    let mut out = String::new();
    let mut w = 0;
    for c in text.chars() {
        let cw = unicode_width::UnicodeWidthChar::width(c).unwrap_or(0);
        if w + cw + 1 > width {
            break;
        }
        out.push(c);
        w += cw;
    }
    if width > 0 {
        out.push('…');
    }
    out
}

/// The group's name, its `⏵` turned `✓` once the stream ends.
fn group_label(app: &App, g: &crate::app::Group) -> String {
    icon_label(app, g, &g.name)
}

/// `name` with the icon it starts with brought up to date with `g`'s input.
fn icon_label(app: &App, g: &crate::app::Group, name: &str) -> String {
    let done = app.streams.get(g.stream).is_some_and(|s| s.done);
    let name = match name.strip_prefix('⏵') {
        Some(rest) if done => format!("✓{rest}"),
        _ => name.to_string(),
    };
    if !crate::app::demo() {
        return name;
    }
    // Nerd Font icons for recordings: nf-fa-file_text_o, nf-fa-terminal
    if let Some(r) = name.strip_prefix('📄') {
        format!("\u{f0f6}{r}")
    } else if let Some(r) = name.strip_prefix('⏵') {
        format!("\u{f120}{r}")
    } else {
        name
    }
}

/// `CaptionOverlay`: bold, centered, a third of the way down, padded 1×3
/// in a tall accent border.
fn draw_caption(f: &mut Frame, app: &App, area: Rect) {
    let Some((text, _)) = &app.caption else { return };
    let max_w = (area.width as usize * 4 / 5).max(10);
    let inner_w = (text.width() + 6).min(max_w.saturating_sub(2));
    let body: Vec<Line> = wrap_plain(text, inner_w.saturating_sub(6).max(1))
        .into_iter()
        .map(|l| Line::from(Span::styled(l, Style::default().add_modifier(Modifier::BOLD))).centered())
        .collect();
    let h = (body.len() as u16 + 4).min(area.height);
    let w = (inner_w as u16 + 2).min(area.width);
    let x = area.x + area.width.saturating_sub(text.width() as u16 + 8) / 2;
    let x = x.min(area.right().saturating_sub(w));
    let r = Rect::new(x, area.y + area.height / 3, w, h).intersection(area);
    f.render_widget(Clear, r);
    let block = Block::default()
        .borders(Borders::ALL)
        .padding(ratatui::widgets::Padding::new(3, 3, 1, 1));
    f.render_widget(Paragraph::new(body).block(block), r);
    crate::textual::tall_border(f.buffer_mut(), r, color(app, "accent"), crate::textual::BG);
}

pub(crate) fn wrap_plain(text: &str, w: usize) -> Vec<String> {
    let mut out = vec![];
    let mut cur = String::new();
    for word in text.split(' ') {
        if !cur.is_empty() && cur.width() + 1 + word.width() > w {
            out.push(std::mem::take(&mut cur));
        }
        if !cur.is_empty() {
            cur.push(' ');
        }
        cur.push_str(word);
    }
    out.push(cur);
    out
}

/// `wrap_plain` for a styled line: the same breaks, each character keeping
/// its style.
fn wrap_styled(line: Line<'static>, w: usize) -> Vec<Line<'static>> {
    let cells: Vec<(char, Style)> =
        line.spans.iter().flat_map(|sp| sp.content.chars().map(move |c| (c, sp.style))).collect();
    let mut out = vec![];
    let mut cur: Vec<(char, Style)> = vec![];
    let mut cur_w = 0;
    let width = |v: &[(char, Style)]| v.iter().map(|(c, _)| c.width().unwrap_or(0)).sum::<usize>();
    let mut at: usize = 0;
    for word in cells.split(|(c, _)| *c == ' ') {
        // the space before this word, with its own style
        let sep = at.checked_sub(1).and_then(|i| cells.get(i).copied());
        let ww = width(word);
        if !cur.is_empty() && cur_w + 1 + ww > w {
            out.push(std::mem::take(&mut cur));
            cur_w = 0;
        }
        if !cur.is_empty() {
            cur.push(sep.unwrap_or((' ', Style::default())));
            cur_w += 1;
        }
        cur.extend_from_slice(word);
        cur_w += ww;
        at += word.len() + 1;
    }
    out.push(cur);
    out.into_iter()
        .map(|v| {
            let mut spans: Vec<Span<'static>> = vec![];
            for (c, st) in v {
                match spans.last_mut() {
                    Some(sp) if sp.style == st => sp.content.to_mut().push(c),
                    _ => spans.push(Span::styled(c.to_string(), st)),
                }
            }
            Line::from(spans)
        })
        .collect()
}

fn draw_tabs(f: &mut Frame, app: &App, r: Rect, hits: &mut Hits) {
    let accent = color(app, "accent");
    let g = app.group();
    let labels: Vec<(String, String)> = g
        .tabs
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let name = if i == 0 { icon_label(app, g, &t.name) } else { t.name.clone() };
            (format!(" {} ", i + 1), format!("{name} "))
        })
        .collect();
    let widths: Vec<u16> = labels.iter().map(|(num, label)| (num.width() + label.width()) as u16).collect();
    // not all of them may fit: the current one is always among those drawn
    let (first, last) = bar_window(&widths, 0, g.cur, r.width);
    let more = (first > 0, last + 1 < labels.len());
    let mut spans = vec![];
    let mut hl = None;
    let mut x = r.x;
    if more.0 {
        spans.push(Span::styled(MORE_LEFT, Style::default().fg(accent)));
        hits.tabs.push((x, x + MARK, first - 1));
        x += MARK;
    }
    let end = if more.1 { r.right().saturating_sub(MARK) } else { r.right() };
    for i in first..=last.min(labels.len().saturating_sub(1)) {
        let (num, label) = &labels[i];
        // (only a name wider than the bar itself is cut short)
        let label = shortened(label, (end.saturating_sub(x) as usize).saturating_sub(num.width()));
        let w = (num.width() + label.width()) as u16;
        hits.tabs.push((x, x + w, i));
        let cur = i == g.cur;
        let st = if cur { Style::default().fg(crate::textual::FG) } else { Style::default().fg(crate::textual::DISABLED) };
        spans.push(Span::styled(num.clone(), Style::default().fg(accent)));
        spans.push(Span::styled(label, st));
        if cur {
            // the underline marks the label, not its padding
            hl = Some(((x - r.x + 1) as usize, (x - r.x + w - 1) as usize));
        }
        x += w;
    }
    if more.1 {
        hits.tabs.push((r.right() - MARK, r.right(), last + 1));
    }
    hits.tab_row = r.y;
    f.render_widget(Paragraph::new(Line::from(spans)), Rect::new(r.x, r.y, r.width, 1));
    if more.1 {
        f.render_widget(Paragraph::new(Span::styled(MORE_RIGHT, Style::default().fg(accent))), Rect::new(r.right() - MARK, r.y, MARK, 1));
    }
    // Textual's own Tabs colors, whatever the nless theme
    let bg = Style::default().fg(Color::Rgb(0x26, 0x26, 0x26));
    let under = underline_bar(r.width as usize, hl, Style::default().fg(crate::textual::PRIMARY), bg);
    f.render_widget(Paragraph::new(Line::from(under)), Rect::new(r.x, r.y + 1, r.width, 1));
}

/// Textual's `Bar` with a whole-cell highlight `[start, end)`: the plain
/// bar runs to a `╸` before the highlight and resumes after a `╺`.
pub(crate) fn underline_bar(width: usize, hl: Option<(usize, usize)>, on: Style, off: Style) -> Vec<Span<'static>> {
    let Some((start, end)) = hl.map(|(a, b)| (a, b.min(width))).filter(|(a, b)| a < b) else {
        return vec![Span::styled("━".repeat(width), off)];
    };
    let mut v = vec![Span::styled("━".repeat(start.saturating_sub(1)), off)];
    if start > 0 {
        v.push(Span::styled("╸", off));
    }
    v.push(Span::styled("━".repeat(end - start), on));
    if end < width {
        v.push(Span::styled("╺", off));
        v.push(Span::styled("━".repeat(width - end - 1), off));
    }
    v
}

// ------------------------------------------------------------------ table

/// A span of a cell: (text, style).
type Seg = (String, Style);

/// A compiled highlight: regex, color, the column it looks in (None: any)
/// and whether it colors the whole row.
type Hl = (fancy_regex::Regex, Color, Option<usize>, bool);

fn compile_highlights(t: &Tab, b: &crate::buffer::Buffer) -> Vec<Hl> {
    let vis = b.visible();
    t.highlights
        .iter()
        .filter_map(|h| {
            let col = match &h.column {
                Some(n) => Some(vis.iter().copied().find(|&c| &b.columns[c].name == n)?),
                None => None,
            };
            Some((h.regex()?, parse_color(&h.color)?, col, h.whole_row))
        })
        .collect()
}

/// The color of row `i` from the whole-row highlights (the last that
/// matches wins), checked against every visible cell.
fn row_color(hls: &[Hl], b: &crate::buffer::Buffer, d: &crate::buffer::Data, i: usize, vis: &[usize]) -> Option<Color> {
    let mut out = None;
    for (re, color, col, whole) in hls {
        if !whole {
            continue;
        }
        let hit = match col {
            Some(c) => re.is_match(b.cell(d, i, *c).as_ref()).unwrap_or(false),
            None => vis.iter().any(|&c| re.is_match(b.cell(d, i, c).as_ref()).unwrap_or(false)),
        };
        if hit {
            out = Some(*color);
        }
    }
    out
}

/// `cell`: the column index and whether it is pinned, for highlights on
/// one column and any-column ones (which skip pinned columns).
fn cell_segments(
    text: &str,
    base: Style,
    search: Option<&fancy_regex::Regex>,
    search_style: Style,
    highlights: &[Hl],
    cell: (usize, bool),
) -> Vec<Seg> {
    let applies = |h: &&Hl| !h.3 && match h.2 {
        Some(c) => c == cell.0,
        None => !cell.1,
    };
    if search.is_none() && !highlights.iter().any(|h| applies(&h)) {
        return vec![(text.to_string(), base)];
    }
    // per-byte style overrides
    let mut marks: Vec<(usize, usize, Style)> = vec![];
    for (re, c, _, _) in highlights.iter().filter(applies) {
        for m in re.find_iter(text).flatten() {
            if m.end() > m.start() {
                marks.push((m.start(), m.end(), base.fg(*c)));
            }
        }
    }
    if let Some(re) = search {
        for m in re.find_iter(text).flatten() {
            if m.end() > m.start() {
                marks.push((m.start(), m.end(), base.patch(search_style)));
            }
        }
    }
    if marks.is_empty() {
        return vec![(text.to_string(), base)];
    }
    let mut style_at: Vec<Option<Style>> = vec![None; text.len()];
    for (s, e, st) in marks {
        for x in style_at.iter_mut().take(e).skip(s) {
            *x = Some(st);
        }
    }
    let mut out: Vec<Seg> = vec![];
    for (i, ch) in text.char_indices() {
        let st = style_at[i].unwrap_or(base);
        match out.last_mut() {
            Some((s, l)) if *l == st => s.push(ch),
            _ => out.push((ch.to_string(), st)),
        }
    }
    out
}

/// Drop `skip` display cells from the front and keep at most `width`.
fn crop(segs: Vec<Seg>, mut skip: usize, width: usize) -> Vec<Span<'static>> {
    let mut out = vec![];
    let mut used = 0;
    for (s, st) in segs {
        if used >= width {
            break;
        }
        let mut t = String::new();
        for ch in s.chars() {
            let w = ch.width().unwrap_or(0);
            if skip > 0 {
                if w > skip {
                    // a wide char cut in half becomes a space
                    t.push(' ');
                    used += w - skip;
                    skip = 0;
                } else {
                    skip -= w;
                }
                continue;
            }
            if used + w > width {
                used = width;
                break;
            }
            t.push(ch);
            used += w;
        }
        if !t.is_empty() {
            out.push(Span::styled(t, st));
        }
    }
    out
}

fn draw_table(f: &mut Frame, app: &mut App, r: Rect, hits: &mut Hits) {
    let theme_style = |slot: &str| color(app, slot);
    let (cursor_bg, cursor_fg) = (theme_style("cursor_bg"), theme_style("cursor_fg"));
    let (header_bg, header_fg) = (theme_style("header_bg"), theme_style("header_fg"));
    let fixed_bg = theme_style("fixed_column_bg");
    let (odd_bg, even_bg) = (theme_style("row_odd_bg"), theme_style("row_even_bg"));
    let (odd_fg, even_fg) = (theme_style("col_odd_fg"), theme_style("col_even_fg"));
    let (sm_bg, sm_fg) = (theme_style("search_match_bg"), theme_style("search_match_fg"));
    let mark_bg = theme_style("mark_bg");
    let new_fg = theme_style("highlight");
    let height = r.height as usize;
    let rows_h = height.saturating_sub(1);
    // Python highlights a column only while the naming wizard asks about it
    let naming = app.naming.is_some();

    let App { groups, streams, cur_group, .. } = app;
    let g = &mut groups[*cur_group];
    let t: &mut Tab = &mut g.tabs[g.cur];
    let d = &streams[t.stream].data;
    let Some(b) = t.buf.as_ref() else { return };
    let vis = b.visible();
    let n = b.len();
    if n > 0 {
        t.row = t.row.min(n - 1);
    } else {
        t.row = 0;
    }
    t.col = t.col.min(vis.len().saturating_sub(1));
    // vertical scroll (tailing moves the cursor as lines arrive)
    if t.free_scroll {
    } else if t.row < t.scroll_y {
        t.scroll_y = t.row;
    } else if rows_h > 0 && t.row >= t.scroll_y + rows_h {
        t.scroll_y = t.row + 1 - rows_h;
    }
    t.scroll_y = t.scroll_y.min(n.saturating_sub(rows_h.max(1)).max(0));
    let width_of = |c: usize| t.widths.get(c).copied().unwrap_or_else(|| b.columns[c].header().width());
    let fixed: Vec<usize> = vis.iter().copied().filter(|&c| b.columns[c].pinned).collect();
    let scroll: Vec<usize> = vis.iter().copied().filter(|&c| !b.columns[c].pinned).collect();
    let fixed_w: usize = fixed.iter().map(|&c| width_of(c) + SEP).sum();
    let avail = (r.width as usize).saturating_sub(fixed_w);
    // horizontal scroll: keep the cursor column in view
    let cur_c = vis.get(t.col).copied();
    let mut xs = vec![];
    let mut acc = 0;
    for &c in &scroll {
        xs.push(acc);
        acc += width_of(c) + SEP;
    }
    if let Some(cc) = cur_c.filter(|&c| c != t.into.0) {
        t.into = (cc, 0);
    }
    if let Some(cc) = cur_c.filter(|_| !t.free_scroll) {
        if let Some(k) = scroll.iter().position(|&c| c == cc) {
            let (x0, x1) = (xs[k], xs[k] + width_of(cc) + SEP);
            if x1 - x0 > avail {
                // wider than the view: the arrows move along it
                t.into.1 = t.into.1.min(x1 - x0 - avail);
                t.show_from_cursor = false;
                t.scroll_x = x0 + t.into.1;
            } else if std::mem::take(&mut t.show_from_cursor) {
                t.scroll_x = x0.min(acc.saturating_sub(avail));
            } else if x0 < t.scroll_x {
                t.scroll_x = x0;
            } else if x1 > t.scroll_x + avail {
                t.scroll_x = x1.saturating_sub(avail).min(x0);
            }
        } else {
            // pinned
        }
    }
    if t.free_scroll {
        t.scroll_x = t.scroll_x.min(acc.saturating_sub(avail));
    }
    t.view_w = avail;
    let sx = t.scroll_x;
    // header
    let mut header: Vec<Span> = vec![];
    let hstyle = Style::default().fg(header_fg).bg(header_bg).add_modifier(Modifier::BOLD);
    let mut hx = r.x;
    for (k, &c) in vis.iter().enumerate() {
        if !b.columns[c].pinned {
            continue;
        }
        let w = width_of(c);
        let st = if naming && Some(c) == cur_c { hstyle.add_modifier(Modifier::REVERSED) } else { hstyle };
        header.push(Span::styled(pad(&b.columns[c].header(), w + SEP), st));
        hits.cols.push((hx, hx + (w + SEP) as u16, k));
        hx += (w + SEP) as u16;
    }
    let mut hsegs = vec![];
    for (j, &c) in scroll.iter().enumerate() {
        let w = width_of(c);
        if xs[j] + w + SEP <= sx || xs[j] >= sx + avail {
            continue;
        }
        let st = if naming && Some(c) == cur_c { hstyle.add_modifier(Modifier::REVERSED) } else { hstyle };
        hsegs.push((pad(&b.columns[c].header(), w + SEP), st));
        let k = vis.iter().position(|&v| v == c).unwrap();
        let x0 = hx as isize + xs[j] as isize - sx as isize;
        hits.cols.push((x0.max(hx as isize) as u16, (x0 + (w + SEP) as isize) as u16, k));
    }
    let first_skip = scroll
        .iter()
        .enumerate()
        .find(|(j, c)| xs[*j] + width_of(**c) + SEP > sx)
        .map_or(0, |(j, _)| sx - xs[j]);
    header.extend(crop(hsegs, first_skip, avail));

    let mut lines = vec![Line::from(header)];
    hits.header = true;
    // rows
    let search = t.search.as_ref().map(|s| &s.re);
    let highlights = compile_highlights(t, b);
    let any_whole = highlights.iter().any(|h| h.3);
    let marked: Vec<usize> = t.marks.values().copied().collect();
    let sm_style = Style::default().fg(sm_fg).bg(sm_bg);
    for i in t.scroll_y..(t.scroll_y + rows_h).min(n) {
        let zebra = if i % 2 != 0 { odd_bg } else { even_bg };
        let is_cur_row = i == t.row;
        let is_marked = (!is_cur_row && marked.contains(&i)) || t.examples.iter().any(|e| e.is(b, d, i));
        let fresh = t.fresh_since.is_some_and(|f| b.row_of(i) >= f) || (b.grouped() && is_fresh_group(b, i, t));
        let rc = if any_whole { row_color(&highlights, b, d, i, &vis) } else { None };
        let mut spans: Vec<Span> = vec![];
        let style_for = |c: usize, k: usize, pinned: bool| -> (Style, Style) {
            let is_cur = is_cur_row && Some(c) == cur_c;
            if is_cur {
                let s = Style::default().fg(cursor_fg).bg(cursor_bg).add_modifier(Modifier::BOLD);
                // the new-row colour is markup on the cell, over the cursor's
                return (if fresh { s.fg(new_fg) } else { s }, s);
            }
            let fg = if pinned { Color::Reset } else if k % 2 == 1 { odd_fg } else { even_fg };
            let mut bg = if pinned { fixed_bg } else { zebra };
            if naming && Some(c) == cur_c && !pinned {
                bg = header_bg;
            }
            if is_marked {
                bg = mark_bg;
            }
            let mut s = Style::default().fg(fg).bg(bg);
            if fresh {
                s = s.fg(new_fg);
            }
            if let Some(rc) = rc {
                s = s.fg(rc);
            }
            (s, Style::default().bg(bg))
        };
        for (k, &c) in vis.iter().enumerate() {
            if !b.columns[c].pinned {
                continue;
            }
            let (st, sep) = style_for(c, k, true);
            let text = b.cell(d, i, c);
            let w = width_of(c);
            let mut segs = cell_segments(&text, st, None, sm_style, &highlights, (c, true));
            let tw = text.width();
            segs.push((" ".repeat(w.saturating_sub(tw) + SEP), sep));
            spans.extend(crop(segs, 0, w + SEP));
        }
        let mut segs: Vec<Seg> = vec![];
        for (j, &c) in scroll.iter().enumerate() {
            let w = width_of(c);
            if xs[j] + w + SEP <= sx {
                continue;
            }
            if xs[j] >= sx + avail {
                break;
            }
            let k = vis.iter().position(|&v| v == c).unwrap();
            let (st, sep) = style_for(c, k, false);
            let text = b.cell(d, i, c);
            segs.extend(cell_segments(&text, st, search, sm_style, &highlights, (c, false)));
            segs.push((" ".repeat(w.saturating_sub(text.width())), st));
            segs.push(("   ".into(), sep));
        }
        spans.extend(crop(segs, first_skip, avail));
        lines.push(Line::from(spans));
    }
    f.render_widget(Paragraph::new(lines), r);
}

fn is_fresh_group(b: &crate::buffer::Buffer, i: usize, t: &Tab) -> bool {
    if t.fresh_since.is_none() {
        return false;
    }
    b.view.groups.as_ref().and_then(|g| g.list.get(b.view.order[i] as usize)).is_some_and(|g| g.fresh)
}

/// The width Textual scrolls over: the table's columns and separators, or the
/// raw view's widest line (measured once per line as lines arrive).
fn virtual_width(app: &mut App, raw: bool) -> usize {
    let App { groups, streams, cur_group, .. } = app;
    let Some(g) = groups.get_mut(*cur_group) else { return 0 };
    let Some(t) = g.tabs.get_mut(g.cur) else { return 0 };
    let d = &streams[t.stream].data;
    let Some(b) = t.buf.as_ref() else { return 0 };
    let vis = b.visible();
    if raw {
        let n = b.len();
        if t.raw_w.0 > n {
            t.raw_w = (0, 0);
        }
        let c = vis.first().copied().unwrap_or(0);
        let mut m = t.raw_w.1;
        for i in t.raw_w.0..n {
            let s = b.cell(d, i, c);
            m = m.max(if s.is_ascii() { s.len() } else { s.width() });
        }
        t.raw_w = (n, m);
        return m;
    }
    vis.iter().map(|&c| t.widths.get(c).copied().unwrap_or_else(|| b.columns[c].header().width()) + SEP).sum()
}

fn pad(s: &str, w: usize) -> String {
    let sw = s.width();
    if sw >= w { s.to_string() } else { format!("{s}{}", " ".repeat(w - sw)) }
}

fn draw_raw(f: &mut Frame, app: &mut App, r: Rect) {
    let cursor = Style::default().fg(color(app, "cursor_fg")).bg(color(app, "cursor_bg")).add_modifier(Modifier::BOLD);
    let normal = Style::default().fg(color(app, "col_even_fg")).bg(color(app, "row_even_bg"));
    let new_fg = color(app, "highlight");
    let sm = Style::default().fg(color(app, "search_match_fg")).bg(color(app, "search_match_bg"));
    let mark_bg = color(app, "mark_bg");
    let App { groups, streams, cur_group, .. } = app;
    let g = &mut groups[*cur_group];
    let t = &mut g.tabs[g.cur];
    let d = &streams[t.stream].data;
    let Some(b) = t.buf.as_ref() else { return };
    let n = b.len();
    let h = r.height as usize;
    t.row = t.row.min(n.saturating_sub(1));
    if t.free_scroll {
    } else if t.row < t.scroll_y {
        t.scroll_y = t.row;
    } else if h > 0 && t.row >= t.scroll_y + h {
        t.scroll_y = t.row + 1 - h;
    }
    t.scroll_y = t.scroll_y.min(n.saturating_sub(h));
    t.view_w = r.width as usize;
    t.scroll_x = t.scroll_x.min(t.raw_w.1.saturating_sub(t.view_w));
    let c = b.visible().first().copied().unwrap_or(0);
    let search = t.search.as_ref().map(|s| &s.re);
    let highlights = compile_highlights(t, b);
    let vis = b.visible();
    let mut lines = vec![];
    for i in t.scroll_y..(t.scroll_y + h).min(n) {
        let mut st = if i == t.row { cursor } else { normal };
        if i != t.row && t.fresh_since.is_some_and(|f| b.row_of(i) >= f) {
            st = st.fg(new_fg);
        }
        if i != t.row {
            if let Some(rc) = row_color(&highlights, b, d, i, &vis) {
                st = st.fg(rc);
            }
            if t.examples.iter().any(|e| e.is(b, d, i)) {
                st = st.bg(mark_bg);
            }
        }
        let text = b.cell(d, i, c);
        let segs = cell_segments(&text, st, search, sm, &highlights, (c, false));
        let mut spans = crop(segs, t.scroll_x, r.width as usize);
        let used: usize = spans.iter().map(|s| s.content.width()).sum();
        spans.push(Span::styled(" ".repeat((r.width as usize).saturating_sub(used)), st));
        lines.push(Line::from(spans));
    }
    f.render_widget(Paragraph::new(lines).style(normal), r);
}

// ------------------------------------------------------------------ status

fn draw_status(f: &mut Frame, app: &App, r: Rect) {
    let text = crate::statusbar::build(app);
    f.render_widget(Paragraph::new(to_line(&text, Style::default())), r);
}

/// Textual's `Toast`: 60 wide (at most half the screen), an outer `▌`
/// on the left in the severity's color, padding 1, the panel background,
/// stacked bottom-right with a row between toasts.
fn draw_toasts(f: &mut Frame, app: &App, r: Rect) {
    let mut y = r.bottom();
    let w = 60.min(r.width / 2).max(10);
    // Textual's Toast: $panel-lighten-1 with an outer left border in the
    // severity color, title in its $text-* shade
    let bg = Color::Rgb(0x34, 0x3f, 0x49);
    let base = Style::default().fg(crate::textual::FG).bg(bg);
    for t in app.toasts.iter().rev() {
        let text_w = w.saturating_sub(3).max(1) as usize;
        let (c, title_c) = match t.severity {
            Severity::Info => (Color::Rgb(0x4e, 0xbf, 0x71), Color::Rgb(0x8a, 0xd4, 0xa1)),
            Severity::Warning => (Color::Rgb(0xfe, 0xa6, 0x2b), Color::Rgb(0xff, 0xc4, 0x73)),
            Severity::Error => (Color::Rgb(0xb9, 0x3c, 0x5b), Color::Rgb(0xd1, 0x7e, 0x92)),
        };
        let mut body: Vec<Line> = vec![];
        if !t.title.is_empty() {
            for l in wrap_plain(&t.title, text_w) {
                body.push(Line::from(Span::styled(l, base.fg(title_c).add_modifier(Modifier::BOLD))));
            }
        }
        for l in t.text.split('\n') {
            let line = to_line(l, base);
            if line.width() <= text_w {
                body.push(line);
            } else {
                body.extend(wrap_styled(line, text_w));
            }
        }
        let h = body.len() as u16 + 2;
        if y < r.y + h {
            break;
        }
        y -= h;
        let area = Rect::new(r.right().saturating_sub(w + 2), y, w, h);
        f.render_widget(Clear, area);
        let mut lines = vec![Line::from(vec![Span::styled("▌", Style::default().fg(c).bg(bg)), Span::styled(" ".repeat(w as usize - 1), base)])];
        for l in body {
            let pad = (w as usize).saturating_sub(2 + l.width());
            let mut spans = vec![Span::styled("▌", Style::default().fg(c).bg(bg)), Span::styled(" ", base)];
            spans.extend(l.spans);
            spans.push(Span::styled(" ".repeat(pad), base));
            lines.push(Line::from(spans));
        }
        lines.push(lines[0].clone());
        f.render_widget(Paragraph::new(lines).style(base), area);
        // the next toast up sits a row above
        y = y.saturating_sub(1);
    }
}

fn draw_select(f: &mut Frame, app: &App, s: &crate::app::Select, area: Rect) -> Rect {
    use crate::textual::{InputText, draw_input, draw_log, input_text_width};
    let shown = s.shown();
    let muted = Style::default().fg(color(app, "muted"));
    let prompt = format!("{} - Type to filter, Enter to select, Up/Down to navigate", s.title);
    let mut lines = vec![Line::from(Span::styled(prompt, muted))];
    for (k, &i) in shown.iter().enumerate() {
        // Rich counts an emoji's U+FE0F as no width and its base as one cell,
        // as terminals draw it; unicode-width would say two
        let label = s.options[i].0.replace('\u{fe0f}', "");
        let mut l = to_line(&label, Style::default());
        if k == s.sel {
            l = l.style(Style::default().add_modifier(Modifier::REVERSED));
        }
        lines.push(l);
    }
    let ih = crate::prompt::INPUT_HEIGHT.min(area.height);
    let log = Rect::new(area.x, area.y, area.width, area.height - ih);
    let top = draw_log(f.buffer_mut(), log, lines, s.scroll);
    let input = Rect::new(area.x, log.bottom(), area.width, ih);
    if s.filter.is_empty() {
        let ph = if s.title.is_empty() { "Type to filter..." } else { s.title.as_str() };
        draw_input(f.buffer_mut(), input, InputText::Placeholder(ph));
    } else {
        let w = input_text_width(area.width);
        let chars: Vec<char> = s.filter.chars().collect();
        let skip = chars.len().saturating_sub(w.saturating_sub(1));
        let shown: String = chars[skip..].iter().collect();
        let col = shown.width();
        draw_input(f.buffer_mut(), input, InputText::Value(&shown, col));
    }
    SELECT_TOP.with(|t| t.set(top));
    log
}

thread_local! {
    /// The first log line the select popup showed, for the mouse.
    static SELECT_TOP: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The select popup's option under (x, y), as an index into `shown()`:
/// `_SelectLog` maps `event.y + scroll_y - 2` (border, prompt line).
fn select_row(s: &crate::app::Select, area: Rect, x: u16, y: u16) -> Option<usize> {
    if x <= area.x || x + 3 >= area.right() || y <= area.y || y + 1 >= area.bottom() {
        return None;
    }
    let line = (y - area.y - 1) as usize + SELECT_TOP.with(|t| t.get());
    let k = line.checked_sub(1)?;
    (k < s.shown().len()).then_some(k)
}

/// Hover highlights, a left click picks (separators excepted), as `_SelectLog`.
fn select_mouse(app: &mut App, m: &MouseEvent, hits: &Hits) -> bool {
    let (Some(s), Some(area)) = (app.select.as_mut(), hits.select) else { return false };
    let Some(k) = select_row(s, area, m.column, m.row) else { return false };
    let shown = s.shown();
    match m.kind {
        MouseEventKind::Moved => {
            if !s.is_sep(shown[k]) {
                s.sel = k;
            }
            true
        }
        MouseEventKind::Down(MouseButton::Left) => {
            if s.is_sep(shown[k]) {
                return true;
            }
            let s = app.select.take().unwrap();
            let v = s.options[shown[k]].1.clone();
            crate::actions::select_chosen(app, s, v);
            true
        }
        _ => false,
    }
}

/// The prompt's suggestion dropdown: hover highlights, a click accepts and submits.
fn prompt_mouse(app: &mut App, m: &MouseEvent, hits: &Hits) -> bool {
    let (Some(p), Some(r)) = (app.prompt.as_mut(), hits.prompt) else { return false };
    if r.height < 2 || m.row <= r.y || m.row + 4 > r.bottom() {
        return false;
    }
    let Some(i) = p.input.item_at_row((m.row - r.y - 1) as usize) else { return false };
    match m.kind {
        MouseEventKind::Moved => {
            p.input.hover(i);
            true
        }
        MouseEventKind::Down(MouseButton::Left) => {
            if let crate::prompt::PromptOutcome::Submitted(v) = p.input.click(i) {
                app.prompt_submitted(v);
            }
            true
        }
        _ => false,
    }
}

// ------------------------------------------------------------------- help

pub use crate::help::{HelpState, draw_help, help_key};

/// The `V` panel (recipepanel.py `RecipeScreen`): centered, 90% wide up
/// to 110 columns, as tall as its text up to 85% of the screen.
fn draw_recipe(f: &mut Frame, app: &App, area: Rect) {
    use ratatui::widgets::{Padding, Wrap};
    let p = app.recipe_panel.as_ref().unwrap();
    let accent = Style::default().fg(color(app, "accent"));
    let muted = Style::default().fg(color(app, "muted"));
    let mut lines = vec![Line::from(vec![
        Span::styled("How this view was built", accent.add_modifier(Modifier::BOLD)),
        Span::styled(if p.recipe.view.is_empty() { String::new() } else { format!("  {}", p.recipe.view) }, muted),
    ])];
    for (heading, body) in crate::recipe::sections(&p.recipe, p.rows.as_deref()) {
        lines.push(Line::raw(""));
        lines.push(Line::styled(heading, accent.add_modifier(Modifier::BOLD)));
        for l in body {
            lines.push(Line::raw(format!("  {l}")));
        }
    }
    lines.push(Line::raw(""));
    lines.push(Line::styled("y copy · j/k scroll · q close", muted));
    let w = ((area.width as usize * 9 / 10).min(110) as u16).max(10).min(area.width);
    let inner_w = w.saturating_sub(6).max(1) as usize;
    let height_at = |w: usize| lines.iter().map(|l| l.width().max(1).div_ceil(w.max(1))).sum::<usize>();
    let max_h = (area.height as usize * 85 / 100).max(5);
    // a panel too short for its text gives 2 columns to the scrollbar
    let overflow = height_at(inner_w) + 4 > max_h;
    let bar = if overflow { 2 } else { 0 };
    let text_h = height_at(inner_w - (bar as usize).min(inner_w - 1));
    let h = (text_h + 4).min(max_h) as u16;
    let a = Rect::new(area.x + (area.width - w) / 2, area.y + (area.height.saturating_sub(h)) / 2, w, h);
    f.render_widget(Clear, a);
    let block = Block::default().borders(Borders::ALL).padding(Padding::new(2, 2 + bar, 1, 1));
    let view_h = h.saturating_sub(4);
    let scroll = p.scroll.min(text_h.saturating_sub(view_h as usize));
    f.render_widget(Paragraph::new(lines).block(block).wrap(Wrap { trim: false }).scroll((scroll as u16, 0)), a);
    let buf = f.buffer_mut();
    crate::textual::tall_border(buf, a, color(app, "accent"), crate::textual::BG);
    if overflow && a.width > 8 {
        let (x, y) = (a.right() - 5, a.y + 2);
        for dy in 0..view_h {
            for dx in 0..2 {
                buf[(x + dx, y + dy)].set_bg(crate::textual::GUTTER);
            }
        }
        crate::textual::scrollbar(buf, x, y, view_h as usize, text_h, scroll);
    }
}

// ------------------------------------------------------------------ mouse

/// Characters a step of a sideways wheel scrolls.
const WHEEL_COLS: usize = 6;

/// The wheel, and the scrollbars if `bars`.  Returns whether the event was for them.
fn scroll_mouse(app: &mut App, m: &MouseEvent, hits: &Hits, bars: bool) -> bool {
    let (x, y) = (m.column, m.row);
    if let Some((vertical, at, pos0, size, virt)) = GRAB.with(|g| g.get()) {
        match m.kind {
            MouseEventKind::Drag(MouseButton::Left) => {
                // Textual: grabbed position + mouse travel scaled by virtual / window size
                let now = if vertical { y } else { x };
                let moved = (f64::from(now) - f64::from(at)) * (virt as f64 / size as f64);
                let to = (pos0 as f64 + moved).round().clamp(0.0, virt.saturating_sub(size) as f64) as usize;
                if let Some(t) = app.cur_tab_mut() {
                    if vertical {
                        t.scroll_y = to;
                    } else {
                        t.scroll_x = to;
                    }
                    t.free_scroll = true;
                }
                return true;
            }
            MouseEventKind::Up(_) => {
                GRAB.with(|g| g.set(None));
                return true;
            }
            _ => {}
        }
    }
    match m.kind {
        MouseEventKind::ScrollLeft | MouseEventKind::ScrollRight | MouseEventKind::ScrollDown | MouseEventKind::ScrollUp
            if m.modifiers.contains(KeyModifiers::SHIFT) || matches!(m.kind, MouseEventKind::ScrollLeft | MouseEventKind::ScrollRight) =>
        {
            let right = matches!(m.kind, MouseEventKind::ScrollRight | MouseEventKind::ScrollDown);
            if let Some(t) = app.cur_tab_mut() {
                // drawing stops it at the end
                t.scroll_x = if right { t.scroll_x + WHEEL_COLS } else { t.scroll_x.saturating_sub(WHEEL_COLS) };
                t.free_scroll |= !t.pager();
            }
        }
        MouseEventKind::ScrollDown => {
            // the cursor moves 3 rows and, as Textual's ScrollView does, the view 2
            if let Some(t) = app.cur_tab_mut() {
                t.row = (t.row + 3).min(t.rows().saturating_sub(1));
                t.scroll_y += 2;
                t.free_scroll = false;
            }
        }
        MouseEventKind::ScrollUp => {
            if let Some(t) = app.cur_tab_mut() {
                t.row = t.row.saturating_sub(3);
                t.scroll_y = t.scroll_y.saturating_sub(2);
                t.free_scroll = false;
                t.tailing = false;
            }
        }
        MouseEventKind::Down(MouseButton::Left) if bars => {
            // Textual's scrollbar track pages the view and leaves the cursor where it is
            if let Some((bx, by, size, virt, pos)) = hits.vbar {
                if (x == bx || x == bx + 1) && y >= by && y < by + size as u16 {
                    if let Some(dir) = crate::textual::track_click(size, virt, pos, (y - by) as usize) {
                        if let Some(t) = app.cur_tab_mut() {
                            t.scroll_y = if dir > 0 { (t.scroll_y + size).min(virt - size) } else { t.scroll_y.saturating_sub(size) };
                            t.free_scroll = true;
                        }
                    } else {
                        GRAB.with(|g| g.set(Some((true, y, pos, size, virt))));
                    }
                    return true;
                }
            }
            if let Some((bx, by, size, virt, pos)) = hits.hbar {
                if y == by && x >= bx && x < bx + size as u16 {
                    if let Some(dir) = crate::textual::track_click(size, virt, pos, (x - bx) as usize) {
                        if let Some(t) = app.cur_tab_mut() {
                            t.scroll_x = if dir > 0 { (t.scroll_x + size).min(virt - size) } else { t.scroll_x.saturating_sub(size) };
                            t.free_scroll = true;
                        }
                    } else {
                        GRAB.with(|g| g.set(Some((false, x, pos, size, virt))));
                    }
                    return true;
                }
            }
            return false;
        }
        _ => return false,
    }
    true
}

pub fn on_mouse(app: &mut App, m: MouseEvent) {
    let hits = HITS.with(|h| h.borrow().clone());
    let (x, y) = (m.column, m.row);
    if matches!(m.kind, MouseEventKind::Moved | MouseEventKind::Drag(_)) {
        POINTER.with(|p| p.set(Some((x, y))));
    }
    if matches!(m.kind, MouseEventKind::Moved) {
        HOVER.with(|h| h.set(Some((x, y))));
    }
    if app.help.is_some() {
        crate::help::help_mouse(app, &m);
        return;
    }
    if crate::screens::menu_mouse(app, &m, &hits) {
        return;
    }
    if app.getting_started {
        crate::screens::getting_started_mouse(&m);
        return;
    }
    if select_mouse(app, &m, &hits) || prompt_mouse(app, &m, &hits) {
        return;
    }
    // the table on screen is the preview: it scrolls, and that is all
    if crate::layout::on_preview(app, |app| { scroll_mouse(app, &m, &hits, true); }) {
        return;
    }
    let bars = app.select.is_none() && app.prompt.is_none();
    if scroll_mouse(app, &m, &hits, bars) {
        return;
    }
    match m.kind {
        MouseEventKind::Down(MouseButton::Right) => {
            if app.select.is_none() && app.prompt.is_none() {
                crate::screens::right_click(app, &hits, x, y);
            }
        }
        MouseEventKind::Down(MouseButton::Left) => {
            if app.select.is_some() || app.prompt.is_some() || app.help.is_some() {
                return;
            }
            if y == 0 {
                if x >= hits.help_hint.0 && x < hits.help_hint.1 {
                    app.run("app.help");
                } else {
                    crate::screens::bar_click(app, &hits, x);
                }
                return;
            }
            if hits.group_row.is_some_and(|g| y + 1 >= g && y <= g + 1) {
                if let Some(&(_, _, i)) = hits.groups.iter().find(|(a, b, _)| x >= *a && x < *b) {
                    app.cur_group = i;
                }
                return;
            }
            // Textual's Tabs is two rows high: a click on the rule under a tab picks it too
            if y == hits.tab_row || (y == hits.tab_row + 1 && y < hits.view.y) {
                if let Some(&(_, _, i)) = hits.tabs.iter().find(|(a, b, _)| x >= *a && x < *b) {
                    app.groups[app.cur_group].cur = i;
                }
                return;
            }
            let v = hits.view;
            if !(y >= v.y && y < v.bottom()) {
                return;
            }
            if let Some(t) = app.cur_tab_mut() {
                t.free_scroll = false;
            }
            let raw = app.cur_tab().is_some_and(|t| t.pager());
            let line = (y - v.y) as usize;
            if x >= v.right() {
                return;
            }
            // past the last column counts as the last column, as in Python
            let col = hits
                .cols
                .iter()
                .find(|(a, b, _)| x >= *a && x < *b)
                .or_else(|| hits.cols.iter().filter(|(a, _, _)| x >= *a).max_by_key(|c| c.0))
                .map(|c| c.2);
            if !raw && line == 0 {
                if let Some(k) = col {
                    if let Some(t) = app.cur_tab_mut() {
                        t.col = k;
                    }
                    app.run("buffer.sort");
                }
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
            let now = Instant::now();
            let dbl = LAST_CLICK.with(|c| {
                let prev = c.get();
                c.set(Some((now, row)));
                prev.is_some_and(|(t0, r0)| r0 == row && now.duration_since(t0).as_secs_f64() < 0.4)
            });
            if dbl {
                crate::actions::drill_down(app);
            }
        }
        _ => {}
    }
}

/// Copy text to the clipboard as pyperclip does: the platform's clipboard
/// command (clip.exe on WSL, pbcopy, wl-copy, xclip, xsel), else the
/// terminal's OSC 52, which also reaches a local clipboard over ssh.
pub fn copy_to_clipboard(text: &str) {
    let wsl = std::fs::read_to_string("/proc/version").is_ok_and(|v| v.to_lowercase().contains("microsoft"));
    let mut cands: Vec<(&str, &[&str])> = vec![];
    if cfg!(target_os = "macos") {
        cands.push(("pbcopy", &[]));
    }
    if wsl {
        cands.push(("clip.exe", &[]));
    }
    if std::env::var_os("WAYLAND_DISPLAY").is_some() {
        cands.push(("wl-copy", &[]));
    }
    if std::env::var_os("DISPLAY").is_some() {
        cands.push(("xclip", &["-selection", "clipboard"]));
        cands.push(("xsel", &["-b", "-i"]));
    }
    for (cmd, args) in cands {
        if pipe_to(cmd, args, text) {
            return;
        }
    }
    osc52(text);
}

fn pipe_to(cmd: &str, args: &[&str], text: &str) -> bool {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let Ok(mut child) =
        Command::new(cmd).args(args).stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null()).spawn()
    else {
        return false;
    };
    // clip.exe reads UTF-16 only with a BOM; it takes UTF-8 as the ANSI
    // code page, so non-ASCII text goes through as UTF-16LE
    let bytes: Vec<u8> = if cmd == "clip.exe" && !text.is_ascii() {
        let mut b = vec![0xFF, 0xFE];
        for u in text.encode_utf16() {
            b.extend_from_slice(&u.to_le_bytes());
        }
        b
    } else {
        text.as_bytes().to_vec()
    };
    if let Some(mut stdin) = child.stdin.take() {
        let _ = stdin.write_all(&bytes);
    }
    child.wait().is_ok_and(|s| s.success())
}

/// Copy text to the clipboard through the terminal (OSC 52).
pub fn osc52(text: &str) {
    use std::io::Write;
    let enc = base64(text.as_bytes());
    let seq = format!("\x1b]52;c;{enc}\x07");
    if let Ok(mut tty) = std::fs::OpenOptions::new().write(true).open("/dev/tty") {
        let _ = tty.write_all(seq.as_bytes());
        let _ = tty.flush();
    }
}

fn base64(b: &[u8]) -> String {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(b.len().div_ceil(3) * 4);
    for ch in b.chunks(3) {
        let n = (ch[0] as u32) << 16 | (*ch.get(1).unwrap_or(&0) as u32) << 8 | *ch.get(2).unwrap_or(&0) as u32;
        out.push(T[(n >> 18) as usize & 63] as char);
        out.push(T[(n >> 12) as usize & 63] as char);
        out.push(if ch.len() > 1 { T[(n >> 6) as usize & 63] as char } else { '=' });
        out.push(if ch.len() > 2 { T[n as usize & 63] as char } else { '=' });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{bar_window, shortened};

    /// A bar that does not fit shows the current item, those before it
    /// that fit, then those after.
    #[test]
    fn a_bar_shows_what_fits_around_the_current_item() {
        // all of them fit: all are drawn, whichever is current
        assert_eq!(bar_window(&[10, 10, 10], 0, 2, 30), (0, 2));
        assert_eq!(bar_window(&[10, 10, 10], 3, 0, 36), (0, 2));
        // four of 10 in 30 cells: a mark at an end takes two of them
        assert_eq!(bar_window(&[10; 4], 0, 0, 30), (0, 1));
        assert_eq!(bar_window(&[10; 4], 0, 1, 30), (0, 1));
        assert_eq!(bar_window(&[10; 4], 0, 2, 30), (1, 2));
        assert_eq!(bar_window(&[10; 4], 0, 3, 30), (2, 3));
        // a long first name does not hide the others
        assert_eq!(bar_window(&[80, 12, 12, 12], 0, 0, 100), (0, 1));
        assert_eq!(bar_window(&[80, 12, 12, 12], 0, 3, 100), (1, 3));
        // one wider than the bar is drawn alone, cut short
        assert_eq!(bar_window(&[80, 12], 0, 0, 40), (0, 0));
        assert_eq!(bar_window(&[], 0, 0, 40), (0, 0));
        for cur in 0..6 {
            let (a, b) = bar_window(&[7, 30, 4, 19, 11, 8], 3, cur, 40);
            assert!(a <= cur && cur <= b);
        }
        assert_eq!(shortened("abcdef", 6), "abcdef");
        assert_eq!(shortened("abcdef", 4), "abc…");
        assert_eq!(shortened("abcdef", 0), "");
    }

    #[test]
    fn base64_matches() {
        assert_eq!(super::base64(b"hello"), "aGVsbG8=");
        assert_eq!(super::base64(b"hi"), "aGk=");
        assert_eq!(super::base64(b"abc"), "YWJj");
    }
}
