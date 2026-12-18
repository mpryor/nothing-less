//! The look of the Textual widgets Python's nless is built from: the
//! `textual-dark` base colors (Python never switches them, whatever the
//! nless theme), the `RichLog` list with a `solid green` border that select
//! popups and autocomplete dropdowns use, and the `Input` box with its
//! `tall` border.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::Line;

/// `$background`
pub const BG: Color = Color::Rgb(0x12, 0x12, 0x12);
/// `$foreground`
pub const FG: Color = Color::Rgb(0xe0, 0xe0, 0xe0);
/// `$surface`
pub const SURFACE: Color = Color::Rgb(0x1e, 0x1e, 0x1e);
/// A focused `Input`: `$surface` tinted 5% toward `$foreground`.
pub const INPUT_BG: Color = Color::Rgb(0x27, 0x27, 0x27);
/// `$primary`, the focused `Input`'s border.
pub const PRIMARY: Color = Color::Rgb(0x01, 0x78, 0xd4);
/// `$text-disabled`, an `Input`'s placeholder.
pub const DISABLED: Color = Color::Rgb(0x79, 0x79, 0x79);
/// Rich's `green`, as `border: solid green`.
pub const GREEN: Color = Color::Rgb(0x00, 0x80, 0x00);
/// The scrollbar gutter of a `RichLog`.
pub const GUTTER: Color = Color::Rgb(0x00, 0x00, 0x00);
/// The scrollbar thumb.
pub const THUMB: Color = Color::Rgb(0x00, 0x30, 0x54);
/// `$scrollbar-hover`
pub const THUMB_HOVER: Color = Color::Rgb(0x00, 0x3c, 0x6a);

pub fn base() -> Style {
    Style::default().fg(FG).bg(BG)
}

/// Paint `area` in the base colors, as Textual's screen background does.
pub fn fill(buf: &mut Buffer, area: Rect) {
    for y in area.top()..area.bottom() {
        for x in area.left()..area.right() {
            if let Some(c) = buf.cell_mut((x, y)) {
                c.reset();
                c.set_style(base());
            }
        }
    }
}

/// The rows a `height: 10` log shows inside its border.
pub const LOG_ROWS: usize = 8;

/// A `RichLog` of `lines` with a `solid green` border on `$surface`,
/// scrolled to `top` (clamped), with Textual's 2-column scrollbar gutter.
/// Returns the first line shown.
pub fn draw_log(buf: &mut Buffer, area: Rect, lines: Vec<Line>, top: usize) -> usize {
    if area.width < 4 || area.height < 2 {
        return 0;
    }
    let surface = Style::default().fg(FG).bg(SURFACE);
    let border = Style::default().fg(GREEN).bg(SURFACE);
    let (x0, x1, y0, y1) = (area.left(), area.right() - 1, area.top(), area.bottom() - 1);
    for y in y0..=y1 {
        for x in x0..=x1 {
            let c = &mut buf[(x, y)];
            c.reset();
            c.set_style(surface);
        }
    }
    for x in x0..=x1 {
        buf[(x, y0)].set_symbol("─").set_style(border);
        buf[(x, y1)].set_symbol("─").set_style(border);
    }
    for y in y0..=y1 {
        buf[(x0, y)].set_symbol("│").set_style(border);
        buf[(x1, y)].set_symbol("│").set_style(border);
    }
    buf[(x0, y0)].set_symbol("┌");
    buf[(x1, y0)].set_symbol("┐");
    buf[(x0, y1)].set_symbol("└");
    buf[(x1, y1)].set_symbol("┘");
    let rows = (area.height - 2) as usize;
    let text_w = area.width.saturating_sub(4);
    let top = top.min(lines.len().saturating_sub(rows));
    for (r, line) in lines.iter().skip(top).take(rows).enumerate() {
        buf.set_line(x0 + 1, y0 + 1 + r as u16, line, text_w);
    }
    // the gutter, and its thumb when the lines overflow
    let gx = x1 - 2;
    let gutter = Style::default().bg(GUTTER);
    for r in 0..rows as u16 {
        for dx in 0..2 {
            let c = &mut buf[(gx + dx, y0 + 1 + r)];
            c.reset();
            c.set_style(gutter);
        }
    }
    if lines.len() > rows {
        scrollbar(buf, gx, y0 + 1, rows, lines.len(), top);
    }
    top
}

/// What an [`draw_input`] box holds.
pub enum InputText<'a> {
    /// Nothing typed: the placeholder, the block cursor on its first cell.
    Placeholder(&'a str),
    /// Typed text, already scrolled, and the cursor's column in it.
    Value(&'a str, usize),
}

/// The width an `Input` gives its text: tall border and `padding: 0 2`.
pub fn input_text_width(width: u16) -> usize {
    width.saturating_sub(6) as usize
}

/// A focused `Input` in its 3 rows: `tall $primary` border, `padding: 0 2`,
/// a block cursor.
pub fn draw_input(buf: &mut Buffer, area: Rect, text: InputText) {
    if area.width < 6 || area.height < 3 {
        return;
    }
    let edge = Style::default().fg(PRIMARY).bg(BG);
    let bar = Style::default().fg(PRIMARY).bg(INPUT_BG);
    let inner = Style::default().fg(FG).bg(INPUT_BG);
    let cursor = Style::default().fg(BG).bg(FG);
    let (x0, x1, y) = (area.left(), area.right() - 1, area.top());
    for (dy, mid) in [(0, "▔"), (1, " "), (2, "▁")] {
        let c = &mut buf[(x0, y + dy)];
        c.reset();
        c.set_symbol("▊").set_style(edge.add_modifier(Modifier::REVERSED));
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
    let w = input_text_width(area.width);
    match text {
        InputText::Placeholder(p) => {
            buf.set_stringn(tx, y + 1, p, w, inner.fg(DISABLED));
            let c = &mut buf[(tx, y + 1)];
            if c.symbol().is_empty() {
                c.set_symbol(" ");
            }
            c.set_style(cursor);
        }
        InputText::Value(v, col) => {
            buf.set_stringn(tx, y + 1, v, w, inner);
            buf[(tx + col.min(w.saturating_sub(1)) as u16, y + 1)].set_style(cursor);
        }
    }
}

/// Textual's `border: tall` around `r`, over a panel whose background is `bg`.
pub fn tall_border(buf: &mut Buffer, r: Rect, edge: Color, bg: Color) {
    let r = r.intersection(buf.area);
    if r.width < 2 || r.height < 2 {
        return;
    }
    let (x0, x1, y0, y1) = (r.left(), r.right() - 1, r.top(), r.bottom() - 1);
    let side = Style::default().fg(edge).bg(BG);
    let mut put = |x, y, s: &str, st| {
        let c = &mut buf[(x, y)];
        c.reset();
        c.set_symbol(s).set_style(st);
    };
    for x in x0 + 1..x1 {
        put(x, y0, "▔", Style::default().fg(edge).bg(bg));
        put(x, y1, "▁", Style::default().fg(edge).bg(bg));
    }
    for y in y0..=y1 {
        put(x0, y, "▊", side.add_modifier(Modifier::REVERSED));
        put(x1, y, "▎", side);
    }
}

/// `ScrollBarRender.render_bar`, vertical and 2 wide: a thumb for a
/// `window` of `virtual_size` lines scrolled to `position`, with eighth-block
/// glyphs at its ends.
pub fn scrollbar(buf: &mut Buffer, x: u16, y: u16, size: usize, virtual_size: usize, position: usize) {
    scrollbar_in(buf, x, y, size, virtual_size, position, GUTTER, THUMB);
}

/// Textual's vertical scrollbar thumb, in the given track and thumb colours.
pub fn scrollbar_in(buf: &mut Buffer, x: u16, y: u16, size: usize, virtual_size: usize, position: usize, track: Color, thumb_c: Color) {
    const BARS: [&str; 8] = ["▁", "▂", "▃", "▄", "▅", "▆", "▇", " "];
    let window = size as f64;
    let bar_ratio = virtual_size as f64 / size as f64;
    let thumb = (window / bar_ratio).max(1.0);
    let ratio = position as f64 / (virtual_size as f64 - window);
    let pos = (size as f64 - thumb) * ratio;
    let start = (pos * 8.0) as usize;
    let end = start + (thumb * 8.0).ceil() as usize;
    let (si, sb) = (start / 8, start % 8);
    let (ei, eb) = (end / 8, end % 8);
    let full = Style::default().bg(thumb_c);
    for r in si..ei.min(size) {
        for dx in 0..2 {
            buf[(x + dx, y + r as u16)].set_style(full);
        }
    }
    let end_style = Style::default().fg(thumb_c).bg(track);
    if si < size && BARS[7 - sb] != " " {
        for dx in 0..2 {
            buf[(x + dx, y + si as u16)].set_symbol(BARS[7 - sb]).set_style(end_style);
        }
    }
    if ei < size && BARS[7 - eb] != " " {
        for dx in 0..2 {
            buf[(x + dx, y + ei as u16)]
                .set_symbol(BARS[7 - eb])
                .set_style(end_style.add_modifier(Modifier::REVERSED));
        }
    }
}

/// Textual's 1-row horizontal scrollbar: eighth-blocks from the left.
#[allow(clippy::too_many_arguments)]
pub fn hscrollbar_in(buf: &mut Buffer, x: u16, y: u16, size: usize, virtual_size: usize, position: usize, track: Color, thumb_c: Color) {
    const BARS: [&str; 8] = ["▉", "▊", "▋", "▌", "▍", "▎", "▏", " "];
    if size == 0 || virtual_size <= size {
        return;
    }
    let window = size as f64;
    let thumb = (window / (virtual_size as f64 / window)).max(1.0);
    let ratio = (position as f64 / (virtual_size as f64 - window)).min(1.0);
    let pos = (window - thumb) * ratio;
    let start = (pos * 8.0) as usize;
    let end = start + (thumb * 8.0).ceil() as usize;
    let (si, sb) = (start / 8, start % 8);
    let (ei, eb) = (end / 8, end % 8);
    for i in si..ei.min(size) {
        buf[(x + i as u16, y)].set_style(Style::default().bg(thumb_c));
    }
    if si < size && BARS[7 - sb] != " " {
        buf[(x + si as u16, y)].set_symbol(BARS[7 - sb]).set_style(Style::default().fg(track).bg(thumb_c));
    }
    if ei < size && BARS[7 - eb] != " " {
        buf[(x + ei as u16, y)].set_symbol(BARS[7 - eb]).set_style(Style::default().fg(thumb_c).bg(track));
    }
}

/// Where a click on a scrollbar track falls: -1 above (or left of) the thumb,
/// 1 below (or right of) it, None on the thumb.
pub fn track_click(size: usize, virtual_size: usize, position: usize, at: usize) -> Option<i32> {
    if size == 0 || virtual_size <= size {
        return None;
    }
    let window = size as f64;
    let thumb = (window / (virtual_size as f64 / window)).max(1.0);
    let ratio = (position as f64 / (virtual_size as f64 - window)).min(1.0);
    let start = ((window - thumb) * ratio * 8.0) as usize;
    let end = start + (thumb * 8.0).ceil() as usize;
    let (si, ei, eb) = (start / 8, end / 8, end % 8);
    if at < si {
        Some(-1)
    } else if at > ei || (at == ei && eb == 0) {
        Some(1)
    } else {
        None
    }
}
