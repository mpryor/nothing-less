//! The bottom-line prompt with an autocomplete dropdown — a port of
//! `nless/autocomplete.py` (`AutocompleteInput`) plus the editing keys of
//! Textual's `Input` it wraps.
//!
//! [`Prompt`] is a pure state machine: feed it key events with
//! [`Prompt::handle_key`] and act on the [`PromptOutcome`]. [`Prompt::render`]
//! is an optional ratatui helper.
//!
//! Semantics follow spec/ex-commands.md §3.1. Every value change (typing,
//! history recall, accepting or previewing a suggestion, programmatic
//! [`Prompt::set_value`]) runs the "value changed" handler, exactly as a
//! Textual `Input.Changed` would — so, as in Python, recalling a history
//! entry can open the dropdown.
//!
//! Persistence is the app's job: on `Submitted(v)` call
//! `config::History::add(prompt_id, &v)` (it does the same move-to-end
//! de-dup and ignores empty values).
#![allow(dead_code)]

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::suggest::{HistoryProvider, Provider};

/// Dropdown height in rows when visible (Python CSS `height: 10`, including
/// its border).
pub const DROPDOWN_HEIGHT: u16 = 10;
/// A Textual `Input`: its text between the two rows of its tall border.
pub const INPUT_HEIGHT: u16 = 3;
/// Item rows inside the dropdown border.
pub const DROPDOWN_ROWS: usize = (DROPDOWN_HEIGHT - 2) as usize;
/// The row a hint takes above the input when there is no dropdown to carry
/// it in its border.
pub const HINT_HEIGHT: u16 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PromptOutcome {
    /// Not a prompt key: the app may handle it (e.g. Tab with no dropdown,
    /// function keys, Alt combos, key releases).
    Ignored,
    /// Consumed, nothing visible changed (e.g. Backspace at the prefix).
    None,
    /// Value, cursor or dropdown changed: redraw.
    Changed,
    /// Enter (or a dropdown click): the value without the prefix.
    Submitted(String),
    /// Escape with the dropdown hidden: the app removes the prompt (and runs
    /// any per-prompt cancel behaviour, spec §5.4).
    Cancel,
}

pub struct Prompt {
    /// Fixed leading text, e.g. `":"` for ex mode (part of the value).
    pub prefix: String,
    pub placeholder: String,
    value: String,
    /// Cursor as a char index into `value`.
    pub cursor: usize,
    /// This prompt's history, oldest first.
    pub history: Vec<String>,
    /// −1 ..= len(history); starts at len(history).
    pub history_index: isize,
    items: Vec<String>,
    /// −1 = nothing highlighted.
    highlight: isize,
    dropdown_visible: bool,
    /// Set while Tab previews an item so the resulting change doesn't requery.
    tab_cycling: bool,
    /// First visible dropdown row (unclamped; see [`Prompt::dropdown_scroll`]).
    scroll: usize,
    /// How what is being typed is written, from the provider.
    hint: Option<crate::suggest::Hint>,
    provider: Box<dyn Provider>,
}

fn is_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

/// Char indices `i` in `chars` matching `(?<=\W)\w` (lookbehind confined to
/// the slice, as with Python's `re` on a sliced string).
fn word_starts(chars: &[char]) -> impl Iterator<Item = usize> + '_ {
    (1..chars.len()).filter(move |&i| is_word(chars[i]) && !is_word(chars[i - 1]))
}

/// Python's `str.splitlines()[0]` (or "" for empty text).
fn first_line(text: &str) -> &str {
    let end = text
        .char_indices()
        .find(|&(_, c)| {
            matches!(
                c,
                '\n' | '\r' | '\x0b' | '\x0c' | '\x1c' | '\x1d' | '\x1e' | '\u{85}' | '\u{2028}' | '\u{2029}'
            )
        })
        .map(|(i, _)| i)
        .unwrap_or(text.len());
    &text[..end]
}

impl Prompt {
    /// Mount: value = prefix, cursor at end, history index at the end, and
    /// the dropdown shown with `provider.suggestions("")` if non-empty.
    /// `provider = None` → a [`HistoryProvider`] over `history` (Python's
    /// default; the app picks file/shell providers per prompt id, §3.7).
    pub fn new(
        prefix: impl Into<String>,
        placeholder: impl Into<String>,
        history: Vec<String>,
        provider: Option<Box<dyn Provider>>,
    ) -> Self {
        let prefix = prefix.into();
        let provider = provider.unwrap_or_else(|| Box::new(HistoryProvider::new(history.clone())));
        let mut p = Prompt {
            value: prefix.clone(),
            cursor: prefix.chars().count(),
            prefix,
            placeholder: placeholder.into(),
            history_index: history.len() as isize,
            history,
            items: vec![],
            highlight: -1,
            dropdown_visible: false,
            tab_cycling: false,
            scroll: 0,
            hint: None,
            provider,
        };
        p.hint = p.provider.hint("");
        let s = p.provider.suggestions("");
        if !s.is_empty() {
            p.show_dropdown(s);
        }
        p
    }

    // ---- accessors -------------------------------------------------------

    /// Full value including the prefix.
    pub fn value(&self) -> &str {
        &self.value
    }
    /// Value with the prefix removed (what providers and Submitted see).
    pub fn text(&self) -> &str {
        self.strip_prefix(&self.value)
    }
    /// Cursor as a char index into [`value`](Self::value).
    pub fn cursor(&self) -> usize {
        self.cursor
    }
    pub fn dropdown_visible(&self) -> bool {
        self.dropdown_visible
    }
    /// Dropdown items (empty when hidden).
    pub fn items(&self) -> &[String] {
        &self.items
    }
    pub fn highlight(&self) -> Option<usize> {
        (self.highlight >= 0).then_some(self.highlight as usize)
    }
    /// What choosing `item` does, where its text does not say it.
    pub fn value_of(&self, item: &str) -> Option<String> {
        self.provider.value(item)
    }
    pub fn tab_cycling(&self) -> bool {
        self.tab_cycling
    }
    pub fn hint(&self) -> Option<&crate::suggest::Hint> {
        self.hint.as_ref()
    }
    pub fn provider(&self) -> &dyn Provider {
        self.provider.as_ref()
    }
    pub fn provider_mut(&mut self) -> &mut Box<dyn Provider> {
        &mut self.provider
    }
    /// Description for dropdown item `i`, if the provider has one (empty → none).
    pub fn description(&self, i: usize) -> Option<String> {
        self.items.get(i).and_then(|it| self.provider.description(it)).filter(|d| !d.is_empty())
    }

    // ---- programmatic changes ------------------------------------------

    /// Like assigning `Input.value`: runs the change handler if it differs;
    /// the cursor is clamped (callers usually then move it to the end).
    pub fn set_value(&mut self, v: impl Into<String>) {
        let v = v.into();
        if v == self.value {
            return;
        }
        self.value = v;
        self.cursor = self.cursor.min(self.len());
        self.on_value_changed();
    }

    /// Requery the provider for the current value (e.g. after app state the
    /// provider reads has changed).
    pub fn refresh_suggestions(&mut self) {
        self.hint = self.provider.hint(self.text());
        let s = self.provider.suggestions(self.text());
        if s.is_empty() { self.hide_dropdown() } else { self.show_dropdown(s) }
    }

    /// Bracketed paste: insert the first line at the cursor.
    pub fn paste(&mut self, text: &str) -> PromptOutcome {
        let snap = self.snapshot();
        let line = first_line(text).to_string();
        let c = self.cursor;
        self.replace(&line, c, c);
        self.outcome_since(snap)
    }

    /// Mouse hover over dropdown item `idx` (absolute index).
    pub fn hover(&mut self, idx: usize) -> PromptOutcome {
        if self.dropdown_visible && idx < self.items.len() && idx as isize != self.highlight {
            self.highlight = idx as isize;
            return PromptOutcome::Changed;
        }
        PromptOutcome::None
    }

    /// Left click on dropdown item `idx`: accept it and submit.
    pub fn click(&mut self, idx: usize) -> PromptOutcome {
        if !self.dropdown_visible || idx >= self.items.len() {
            return PromptOutcome::None;
        }
        self.highlight = idx as isize;
        self.accept_suggestion();
        self.submit()
    }

    /// Absolute item index for a row inside the dropdown border (0-based),
    /// for mouse hit-testing.
    pub fn item_at_row(&self, row: usize) -> Option<usize> {
        let i = row + self.dropdown_scroll();
        (self.dropdown_visible && i < self.items.len()).then_some(i)
    }

    /// First visible dropdown item.
    pub fn dropdown_scroll(&self) -> usize {
        self.scroll.min(self.items.len().saturating_sub(DROPDOWN_ROWS))
    }

    /// Rows this prompt wants: the input line plus the dropdown if visible,
    /// or the one row of a hint that has no dropdown to sit on.
    pub fn height(&self) -> u16 {
        INPUT_HEIGHT
            + if self.dropdown_visible {
                DROPDOWN_HEIGHT
            } else if self.hint.is_some() {
                HINT_HEIGHT
            } else {
                0
            }
    }

    // ---- key handling ----------------------------------------------------

    pub fn handle_key(&mut self, key: KeyEvent) -> PromptOutcome {
        if key.kind == KeyEventKind::Release {
            return PromptOutcome::Ignored;
        }
        let snap = self.snapshot();
        let m = key.modifiers;
        let ctrl = m.contains(KeyModifiers::CONTROL);
        let alt = m.contains(KeyModifiers::ALT);
        let plain = !ctrl && !alt && !m.contains(KeyModifiers::SHIFT);

        // Never delete into the prefix (AutocompleteInput.on_key).
        if key.code == KeyCode::Backspace
            && plain
            && !self.prefix.is_empty()
            && self.len() <= self.prefix.chars().count()
        {
            return PromptOutcome::None;
        }

        if self.dropdown_visible {
            let n = self.items.len() as isize;
            match key.code {
                KeyCode::Down if plain => {
                    self.highlight = if self.highlight < n - 1 { self.highlight + 1 } else { -1 };
                    self.scroll_to_highlight();
                    return self.outcome_since(snap);
                }
                KeyCode::Up if plain => {
                    self.highlight = if self.highlight == -1 {
                        n - 1
                    } else if self.highlight > 0 {
                        self.highlight - 1
                    } else {
                        -1
                    };
                    self.scroll_to_highlight();
                    return self.outcome_since(snap);
                }
                KeyCode::Tab if plain => {
                    self.highlight = if self.highlight < n - 1 { self.highlight + 1 } else { 0 };
                    self.preview();
                    return self.outcome_since(snap);
                }
                KeyCode::BackTab => {
                    self.highlight = if self.highlight <= 0 { n - 1 } else { self.highlight - 1 };
                    self.preview();
                    return self.outcome_since(snap);
                }
                KeyCode::Esc => {
                    self.hide_dropdown();
                    self.hint = None;
                    return self.outcome_since(snap);
                }
                _ => {}
            }
        } else {
            match key.code {
                KeyCode::Down if plain => {
                    let len = self.history.len() as isize;
                    if self.history_index < len {
                        self.history_index += 1;
                    }
                    let v = if !self.history.is_empty() && self.history_index < len {
                        format!("{}{}", self.prefix, self.history[self.history_index as usize])
                    } else {
                        self.prefix.clone()
                    };
                    self.set_value(v);
                    self.cursor = self.len();
                    return self.outcome_since(snap);
                }
                KeyCode::Up if plain => {
                    if self.history_index > -1 {
                        self.history_index -= 1;
                    }
                    let v = if !self.history.is_empty() && self.history_index > -1 {
                        format!("{}{}", self.prefix, self.history[self.history_index as usize])
                    } else {
                        self.prefix.clone()
                    };
                    self.set_value(v);
                    self.cursor = self.len();
                    return self.outcome_since(snap);
                }
                KeyCode::Esc => return PromptOutcome::Cancel,
                _ => {}
            }
        }

        // Textual Input bindings.
        let c = self.cursor;
        match key.code {
            KeyCode::Enter => {
                if self.dropdown_visible && self.highlight >= 0 {
                    self.accept_suggestion();
                }
                return self.submit();
            }
            KeyCode::Char(ch) if !ctrl && !alt => {
                self.replace(&ch.to_string(), c, c);
            }
            KeyCode::Backspace if plain => self.replace("", c.saturating_sub(1), c),
            KeyCode::Delete if plain => self.replace("", c, c + 1),
            KeyCode::Char('d') if ctrl && !alt => self.replace("", c, c + 1),
            KeyCode::Left if plain => self.cursor = c.saturating_sub(1),
            KeyCode::Right if plain => self.cursor = (c + 1).min(self.len()),
            KeyCode::Left if ctrl && !alt => self.cursor = self.word_left(),
            KeyCode::Right if ctrl && !alt => self.cursor = self.word_right(),
            KeyCode::Home if plain => self.cursor = 0,
            KeyCode::End if plain => self.cursor = self.len(),
            KeyCode::Char('a') if ctrl && !alt => self.cursor = 0,
            KeyCode::Char('e') if ctrl && !alt => self.cursor = self.len(),
            KeyCode::Char('w') if ctrl && !alt => {
                let t = self.word_left();
                self.replace("", t, c);
            }
            KeyCode::Char('u') if ctrl && !alt => self.replace("", 0, c),
            KeyCode::Char('f') if ctrl && !alt => {
                let chars: Vec<char> = self.value.chars().skip(c).collect();
                match word_starts(&chars).next() {
                    Some(j) => self.replace("", c, c + j),
                    None => self.replace("", c, self.len()),
                }
            }
            KeyCode::Char('k') if ctrl && !alt => self.replace("", c, self.len()),
            _ => return PromptOutcome::Ignored,
        }
        self.outcome_since(snap)
    }

    // ---- internals -------------------------------------------------------

    pub fn len(&self) -> usize {
        self.value.chars().count()
    }

    fn byte_at(&self, ci: usize) -> usize {
        self.value.char_indices().nth(ci).map(|(b, _)| b).unwrap_or(self.value.len())
    }

    fn strip_prefix<'a>(&self, v: &'a str) -> &'a str {
        if !self.prefix.is_empty() {
            if let Some(rest) = v.strip_prefix(self.prefix.as_str()) {
                return rest;
            }
        }
        v
    }

    /// Textual `Input.replace(text, start, end)`.
    fn replace(&mut self, text: &str, start: usize, end: usize) {
        let len = self.len();
        let (a, b) = (start.min(len), end.min(len));
        let (a, b) = (a.min(b), a.max(b));
        let (ba, bb) = (self.byte_at(a), self.byte_at(b));
        let mut nv = String::with_capacity(self.value.len() + text.len());
        nv.push_str(&self.value[..ba]);
        nv.push_str(text);
        nv.push_str(&self.value[bb..]);
        self.set_value(nv);
        self.cursor = a + text.chars().count();
    }

    fn word_left(&self) -> usize {
        let chars: Vec<char> = self.value.chars().take(self.cursor).collect();
        word_starts(&chars).last().unwrap_or(0)
    }

    fn word_right(&self) -> usize {
        let chars: Vec<char> = self.value.chars().skip(self.cursor).collect();
        match word_starts(&chars).next() {
            Some(j) => self.cursor + j,
            None => self.len(),
        }
    }

    fn on_value_changed(&mut self) {
        if self.tab_cycling {
            self.tab_cycling = false;
            return;
        }
        self.refresh_suggestions();
    }

    fn show_dropdown(&mut self, items: Vec<String>) {
        self.items = items;
        self.highlight = -1;
        self.dropdown_visible = true;
        self.scroll = 0;
    }

    fn hide_dropdown(&mut self) {
        self.dropdown_visible = false;
        self.items.clear();
    }

    fn scroll_to_highlight(&mut self) {
        if self.highlight >= 0 {
            self.scroll = self.highlight as usize;
        }
    }

    /// Tab / Shift+Tab: show the highlighted item in the input without
    /// requerying. (Python sets `_tab_cycling` even when the value doesn't
    /// change, which then swallows the *next* real edit's requery; we only
    /// set it when a change will actually consume it.)
    fn preview(&mut self) {
        self.scroll_to_highlight();
        if let Some(item) = self.highlight().and_then(|i| self.items.get(i)).cloned() {
            let v = format!("{}{}", self.prefix, item);
            if v != self.value {
                self.tab_cycling = true;
                self.set_value(v);
            }
            self.cursor = self.len();
        }
    }

    /// Fill the input with the highlighted item and hide the dropdown. The
    /// resulting change event runs after the hide (Textual delivers it
    /// asynchronously), so the dropdown may reopen with the new value's
    /// suggestions.
    fn accept_suggestion(&mut self) {
        let item = self.highlight().and_then(|i| self.items.get(i)).cloned();
        self.hide_dropdown();
        if let Some(item) = item {
            self.set_value(format!("{}{}", self.prefix, item));
            self.cursor = self.len();
        }
    }

    fn submit(&mut self) -> PromptOutcome {
        let value = self.text().to_string();
        if !value.is_empty() {
            // Move-to-end de-dup (the app mirrors this in config::History).
            self.history.retain(|h| h != &value);
            self.history.push(value.clone());
            self.history_index = self.history.len() as isize;
        }
        PromptOutcome::Submitted(value)
    }

    fn snapshot(&self) -> (String, usize, bool, isize, Vec<String>) {
        (self.value.clone(), self.cursor, self.dropdown_visible, self.highlight, self.items.clone())
    }

    fn outcome_since(&self, s: (String, usize, bool, isize, Vec<String>)) -> PromptOutcome {
        if s == self.snapshot() { PromptOutcome::None } else { PromptOutcome::Changed }
    }

    // ---- rendering -------------------------------------------------------

    /// Draw the dropdown (if visible, in the top [`DROPDOWN_HEIGHT`] rows of
    /// `area`) and the input line (last row of `area`). Returns the terminal
    /// cursor position for `Frame::set_cursor_position`.
    pub fn render(&self, area: Rect, buf: &mut Buffer, st: &PromptStyles) -> Option<(u16, u16)> {
        use crate::textual::{InputText, draw_input, draw_log, input_text_width};
        if area.height < INPUT_HEIGHT || area.width < 6 {
            return None;
        }
        let input = Rect { x: area.x, y: area.bottom() - INPUT_HEIGHT, width: area.width, height: INPUT_HEIGHT };
        if self.dropdown_visible && area.height > INPUT_HEIGHT {
            let h = DROPDOWN_HEIGHT.min(area.height - INPUT_HEIGHT);
            let drop = Rect { x: area.x, y: input.y - h, width: area.width, height: h };
            let lines: Vec<Line> = self
                .items
                .iter()
                .enumerate()
                .map(|(i, item)| {
                    let hl = i as isize == self.highlight;
                    let base = if hl { st.highlight } else { st.muted };
                    let mut spans = vec![Span::styled(item.clone(), base)];
                    if let Some(d) = self.description(i) {
                        spans.push(Span::styled(format!("  — {d}"), base));
                    }
                    Line::from(spans)
                })
                .collect();
            draw_log(buf, drop, lines, self.dropdown_scroll());
            if let Some(h) = &self.hint {
                draw_hint(buf, drop, h, st);
            }
        } else if let (Some(h), true) = (&self.hint, area.height > INPUT_HEIGHT) {
            // no dropdown to carry it: a rule of its own above the input
            let rule = Rect { x: area.x, y: input.y - HINT_HEIGHT, width: area.width, height: HINT_HEIGHT };
            let line = Style::default().fg(crate::textual::GREEN).bg(crate::textual::SURFACE);
            for x in rule.left()..rule.right() {
                let c = &mut buf[(x, rule.y)];
                c.reset();
                c.set_symbol("─").set_style(line);
            }
            draw_hint(buf, rule, h, st);
        }
        // The text, scrolled horizontally to keep the cursor visible.
        let w = input_text_width(area.width);
        if self.value.is_empty() && !self.placeholder.is_empty() {
            draw_input(buf, input, InputText::Placeholder(&self.placeholder));
            return None;
        }
        let widths: Vec<usize> = self.value.chars().map(|c| c.width().unwrap_or(0)).collect();
        let cursor_col: usize = widths[..self.cursor].iter().sum();
        let mut skip_cols = cursor_col.saturating_sub(w.saturating_sub(1));
        let mut start = 0;
        while skip_cols > 0 && start < widths.len() {
            skip_cols = skip_cols.saturating_sub(widths[start]);
            start += 1;
        }
        let shown: String = self.value.chars().skip(start).collect();
        let col: usize = widths[start..self.cursor].iter().sum();
        draw_input(buf, input, InputText::Value(&shown, col));
        None
    }
}

/// A hint, written into the top row of `area` over the line drawn there:
/// the usage, its marked argument standing out, then what that argument is.
/// What does not fit is cut, the note first.
fn draw_hint(buf: &mut Buffer, area: Rect, h: &crate::suggest::Hint, st: &PromptStyles) {
    let room = area.width.saturating_sub(4) as usize;
    if room < 8 {
        return;
    }
    let bg = crate::textual::SURFACE;
    let plain = st.muted.bg(bg);
    let (a, b) = h.mark.clone().map_or((h.usage.len(), h.usage.len()), |m| (m.start, m.end));
    let mut spans = vec![
        Span::styled(" ", plain),
        Span::styled(h.usage[..a].to_string(), plain),
        Span::styled(h.usage[a..b].to_string(), st.mark.bg(bg)),
        Span::styled(h.usage[b..].to_string(), plain),
    ];
    if !h.note.is_empty() {
        spans.push(Span::styled(format!("  {}", h.note), plain));
    }
    // cut to the room there is, an ellipsis where it was cut; the last cell
    // is the space that keeps the words off the line
    let mut left = room - 1;
    let mut out: Vec<Span> = vec![];
    for s in spans {
        let w = s.content.width();
        if w <= left {
            left -= w;
            out.push(s);
            continue;
        }
        let mut kept = String::new();
        for c in s.content.chars() {
            let cw = c.width().unwrap_or(0);
            // room is kept for the ellipsis
            if cw + 1 > left {
                break;
            }
            left -= cw;
            kept.push(c);
        }
        // a piece with nothing of it left is dropped whole
        let kept = kept.trim_end();
        if !kept.is_empty() {
            out.push(Span::styled(format!("{kept}…"), s.style));
        } else if left >= 1 {
            out.push(Span::styled("…", plain));
        }
        break;
    }
    out.push(Span::styled(" ", plain));
    buf.set_line(area.x + 2, area.y, &Line::from(out), room as u16);
}

/// Styles for [`Prompt::render`] (the app maps its theme onto these).
#[derive(Clone, Copy, Debug)]
pub struct PromptStyles {
    pub input: Style,
    pub placeholder: Style,
    /// Non-highlighted dropdown rows and descriptions (theme `muted`).
    pub muted: Style,
    /// Highlighted dropdown row (reverse video).
    pub highlight: Style,
    /// Dropdown border (Python: `solid green`).
    pub border: Style,
    /// The argument being typed, in a hint.
    pub mark: Style,
}

impl Default for PromptStyles {
    fn default() -> Self {
        let muted = Style::default().fg(Color::Rgb(0x88, 0x88, 0x88));
        PromptStyles {
            input: Style::default(),
            placeholder: muted,
            muted,
            highlight: Style::default().add_modifier(Modifier::REVERSED),
            border: Style::default().fg(Color::Green),
            mark: Style::default().fg(crate::textual::FG).add_modifier(Modifier::BOLD),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::suggest::StaticProvider;

    fn k(code: KeyCode) -> KeyEvent {
        KeyEvent::new(code, KeyModifiers::NONE)
    }
    fn ctrl(c: char) -> KeyEvent {
        KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL)
    }
    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }
    fn typ(p: &mut Prompt, t: &str) {
        for c in t.chars() {
            p.handle_key(k(KeyCode::Char(c)));
        }
    }
    fn static_prompt(prefix: &str, opts: &[&str]) -> Prompt {
        Prompt::new(prefix, "", vec![], Some(Box::new(StaticProvider::new(s(opts), &[]))))
    }

    #[test]
    fn mount_shows_dropdown_and_sets_history_index() {
        let p = Prompt::new(":", "", s(&["a", "b"]), None);
        assert_eq!(p.value(), ":");
        assert_eq!(p.cursor(), 1);
        assert_eq!(p.history_index, 2);
        assert!(p.dropdown_visible());
        assert_eq!(p.items(), &s(&["b", "a"])[..]);
        assert_eq!(p.highlight(), None);
        // Empty provider result → hidden.
        let p = Prompt::new("", "", vec![], None);
        assert!(!p.dropdown_visible());
    }

    #[test]
    fn value_change_requeries_or_hides() {
        let mut p = static_prompt("", &["apple", "banana", "apricot"]);
        typ(&mut p, "ap");
        assert_eq!(p.items(), &s(&["apple", "apricot"])[..]);
        assert_eq!(p.highlight(), None);
        p.handle_key(k(KeyCode::Down));
        assert_eq!(p.highlight(), Some(0));
        typ(&mut p, "r"); // requery resets the highlight
        assert_eq!(p.items(), &s(&["apricot"])[..]);
        assert_eq!(p.highlight(), None);
        typ(&mut p, "zz");
        assert!(!p.dropdown_visible());
        assert!(p.items().is_empty());
    }

    #[test]
    fn enter_with_highlight_accepts_then_submits_and_moves_history() {
        let mut p = Prompt::new(
            ":",
            "",
            s(&["sort a", "x"]),
            Some(Box::new(StaticProvider::new(s(&["sort", "x"]), &[]))),
        );
        p.handle_key(k(KeyCode::Down)); // highlight "sort"
        assert_eq!(p.highlight(), Some(0));
        let out = p.handle_key(k(KeyCode::Enter));
        assert_eq!(out, PromptOutcome::Submitted("sort".into()));
        assert_eq!(p.value(), ":sort");
        assert_eq!(p.history, s(&["sort a", "x", "sort"]));
        // Resubmitting an existing value moves it to the end.
        p.set_value(":x");
        assert_eq!(p.handle_key(k(KeyCode::Enter)), PromptOutcome::Submitted("x".into()));
        assert_eq!(p.history, s(&["sort a", "sort", "x"]));
    }

    #[test]
    fn enter_without_highlight_submits_value_and_empty_skips_history() {
        let mut p = static_prompt(":", &["sort"]);
        assert!(p.dropdown_visible());
        assert_eq!(p.handle_key(k(KeyCode::Enter)), PromptOutcome::Submitted(String::new()));
        assert!(p.history.is_empty());
        typ(&mut p, "q");
        assert_eq!(p.handle_key(k(KeyCode::Enter)), PromptOutcome::Submitted("q".into()));
        assert_eq!(p.history, s(&["q"]));
    }

    #[test]
    fn backspace_cannot_delete_prefix() {
        let mut p = static_prompt(":", &[]);
        assert_eq!(p.handle_key(k(KeyCode::Backspace)), PromptOutcome::None);
        assert_eq!(p.value(), ":");
        typ(&mut p, "ab");
        assert_eq!(p.handle_key(k(KeyCode::Backspace)), PromptOutcome::Changed);
        assert_eq!(p.value(), ":a");
        p.handle_key(k(KeyCode::Backspace));
        p.handle_key(k(KeyCode::Backspace));
        assert_eq!(p.value(), ":");
        // No prefix: backspace on empty is a no-op but not blocked.
        let mut p = static_prompt("", &[]);
        assert_eq!(p.handle_key(k(KeyCode::Backspace)), PromptOutcome::None);
    }

    #[test]
    fn down_up_with_dropdown() {
        let mut p = static_prompt("", &["a", "b", "c"]);
        let mut seq = vec![];
        for _ in 0..4 {
            p.handle_key(k(KeyCode::Down));
            seq.push(p.highlight);
        }
        assert_eq!(seq, vec![0, 1, 2, -1]); // past last → −1
        let mut seq = vec![];
        for _ in 0..4 {
            p.handle_key(k(KeyCode::Up));
            seq.push(p.highlight);
        }
        assert_eq!(seq, vec![2, 1, 0, -1]); // −1 → last; 0 → −1
        assert_eq!(p.value(), ""); // navigation doesn't touch the value
    }

    #[test]
    fn tab_and_shift_tab_preview_without_requery() {
        let mut p = static_prompt(":", &["sort", "set theme", "q"]);
        p.handle_key(k(KeyCode::Tab));
        assert_eq!(p.highlight(), Some(0));
        assert_eq!(p.value(), ":sort");
        assert_eq!(p.cursor(), 5);
        assert_eq!(p.items().len(), 3, "preview must not requery");
        assert!(!p.tab_cycling(), "flag consumed by the change");
        p.handle_key(k(KeyCode::Tab));
        p.handle_key(k(KeyCode::Tab));
        assert_eq!(p.value(), ":q");
        p.handle_key(k(KeyCode::Tab)); // wraps to 0
        assert_eq!(p.highlight(), Some(0));
        assert_eq!(p.value(), ":sort");
        p.handle_key(k(KeyCode::BackTab)); // ≤0 → last
        assert_eq!(p.highlight(), Some(2));
        assert_eq!(p.value(), ":q");
        p.handle_key(KeyEvent::new(KeyCode::BackTab, KeyModifiers::SHIFT));
        assert_eq!(p.highlight(), Some(1));
        assert_eq!(p.value(), ":set theme");
        // A real edit afterwards requeries.
        typ(&mut p, "x");
        assert!(!p.dropdown_visible());
        // Shift+Tab from −1 goes to the last item.
        let mut p = static_prompt("", &["a", "b"]);
        p.handle_key(k(KeyCode::BackTab));
        assert_eq!(p.highlight(), Some(1));
    }

    #[test]
    fn tab_preview_of_identical_value_does_not_swallow_next_edit() {
        let mut p = static_prompt("", &["ab", "abc"]);
        typ(&mut p, "ab");
        p.handle_key(k(KeyCode::Tab)); // previews "ab" == value
        assert!(!p.tab_cycling());
        typ(&mut p, "c");
        assert_eq!(p.items(), &s(&["abc"])[..]);
    }

    #[test]
    fn tab_without_dropdown_is_ignored() {
        let mut p = static_prompt("", &[]);
        assert_eq!(p.handle_key(k(KeyCode::Tab)), PromptOutcome::Ignored);
    }

    #[test]
    fn escape_hides_then_cancels() {
        let mut p = static_prompt("", &["a"]);
        assert_eq!(p.handle_key(k(KeyCode::Esc)), PromptOutcome::Changed);
        assert!(!p.dropdown_visible());
        assert_eq!(p.handle_key(k(KeyCode::Esc)), PromptOutcome::Cancel);
    }

    #[test]
    fn history_up_down_when_hidden() {
        // A provider that never suggests, so the dropdown stays hidden.
        struct Never;
        impl Provider for Never {
            fn suggestions(&self, _: &str) -> Vec<String> {
                vec![]
            }
        }
        let mut p = Prompt::new(":", "", s(&["one", "two"]), Some(Box::new(Never)));
        p.handle_key(k(KeyCode::Up));
        assert_eq!((p.value(), p.history_index), (":two", 1));
        assert_eq!(p.cursor(), 4);
        p.handle_key(k(KeyCode::Up));
        assert_eq!((p.value(), p.history_index), (":one", 0));
        p.handle_key(k(KeyCode::Up));
        assert_eq!((p.value(), p.history_index), (":", -1));
        p.handle_key(k(KeyCode::Up)); // stays at −1
        assert_eq!((p.value(), p.history_index), (":", -1));
        p.handle_key(k(KeyCode::Down));
        assert_eq!((p.value(), p.history_index), (":one", 0));
        p.handle_key(k(KeyCode::Down));
        p.handle_key(k(KeyCode::Down));
        assert_eq!((p.value(), p.history_index), (":", 2));
        p.handle_key(k(KeyCode::Down)); // stays at len
        assert_eq!((p.value(), p.history_index), (":", 2));
        // Empty history: Up/Down just reset to the prefix.
        let mut p = Prompt::new(":", "", vec![], Some(Box::new(Never)));
        typ(&mut p, "x");
        p.handle_key(k(KeyCode::Up));
        assert_eq!(p.value(), ":");
    }

    #[test]
    fn history_recall_can_open_dropdown_like_python() {
        let mut p = Prompt::new("", "", s(&["foo"]), None);
        p.handle_key(k(KeyCode::Esc)); // hide the mount dropdown
        p.handle_key(k(KeyCode::Up));
        assert_eq!(p.value(), "foo");
        assert!(p.dropdown_visible(), "value change requeries the history provider");
        // ...and the next Up now navigates the dropdown, not history.
        p.handle_key(k(KeyCode::Up));
        assert_eq!(p.highlight(), Some(0));
        assert_eq!(p.history_index, 0);
    }

    #[test]
    fn mouse_hover_and_click() {
        let mut p = static_prompt(":", &["a", "b"]);
        assert_eq!(p.hover(1), PromptOutcome::Changed);
        assert_eq!(p.highlight(), Some(1));
        assert_eq!(p.hover(1), PromptOutcome::None);
        assert_eq!(p.click(0), PromptOutcome::Submitted("a".into()));
        assert_eq!(p.history, s(&["a"]));
    }

    #[test]
    fn text_editing_keys() {
        let mut p = static_prompt(":", &[]);
        typ(&mut p, "foo bar.baz");
        assert_eq!(p.cursor(), 12);
        p.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::CONTROL));
        assert_eq!(p.cursor(), 9); // start of "baz"
        p.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::CONTROL));
        assert_eq!(p.cursor(), 5); // "bar"
        p.handle_key(KeyEvent::new(KeyCode::Left, KeyModifiers::CONTROL));
        assert_eq!(p.cursor(), 1); // "foo" (preceded by ':')
        p.handle_key(KeyEvent::new(KeyCode::Right, KeyModifiers::CONTROL));
        assert_eq!(p.cursor(), 5);
        p.handle_key(k(KeyCode::Home));
        assert_eq!(p.cursor(), 0);
        p.handle_key(k(KeyCode::Left));
        assert_eq!(p.cursor(), 0);
        p.handle_key(ctrl('e'));
        assert_eq!(p.cursor(), 12);
        p.handle_key(k(KeyCode::Right));
        assert_eq!(p.cursor(), 12);
        p.handle_key(ctrl('a'));
        assert_eq!(p.cursor(), 0);
        p.handle_key(k(KeyCode::End));
        p.handle_key(ctrl('w'));
        assert_eq!(p.value(), ":foo bar.");
        p.handle_key(k(KeyCode::Left));
        p.handle_key(k(KeyCode::Left));
        p.handle_key(ctrl('k'));
        assert_eq!(p.value(), ":foo ba");
        p.handle_key(k(KeyCode::Left));
        p.handle_key(k(KeyCode::Delete));
        assert_eq!(p.value(), ":foo b");
        p.handle_key(k(KeyCode::Home));
        p.handle_key(k(KeyCode::Right));
        p.handle_key(ctrl('d'));
        assert_eq!(p.value(), ":oo b");
        p.handle_key(k(KeyCode::End));
        p.handle_key(ctrl('u'));
        assert_eq!(p.value(), ""); // ctrl+u isn't prefix-guarded (Python neither)
        typ(&mut p, "ab cd");
        p.handle_key(k(KeyCode::Home));
        p.handle_key(ctrl('f'));
        assert_eq!(p.value(), "cd");
        p.handle_key(ctrl('f'));
        assert_eq!(p.value(), "");
        // Insert in the middle, shifted chars, unicode.
        typ(&mut p, "aé");
        p.handle_key(k(KeyCode::Left));
        p.handle_key(KeyEvent::new(KeyCode::Char('X'), KeyModifiers::SHIFT));
        assert_eq!(p.value(), "aXé");
        assert_eq!(p.cursor(), 2);
        assert_eq!(p.handle_key(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::ALT)), PromptOutcome::Ignored);
        assert_eq!(p.handle_key(k(KeyCode::F(1))), PromptOutcome::Ignored);
        assert_eq!(p.paste("12\n34"), PromptOutcome::Changed);
        assert_eq!(p.value(), "aX12é");
    }

    #[test]
    fn release_events_ignored() {
        let mut p = static_prompt("", &[]);
        let mut e = k(KeyCode::Char('a'));
        e.kind = KeyEventKind::Release;
        assert_eq!(p.handle_key(e), PromptOutcome::Ignored);
        assert_eq!(p.value(), "");
    }

    #[test]
    fn render_smoke() {
        let p = static_prompt(":", &["sort", "q"]);
        let area = Rect::new(0, 0, 20, p.height());
        let mut buf = Buffer::empty(area);
        let cur = p.render(area, &mut buf, &PromptStyles::default());
        // Textual draws its own block cursor, so the terminal one stays hidden
        assert_eq!(cur, None);
        let row = |y: u16| (0..20).map(|x| buf[(x, y)].symbol().to_string()).collect::<String>();
        let h = p.height();
        // the tall Input is the last three rows; text starts inside its padding
        assert!(row(h - 3).starts_with("▊▔"), "{:?}", row(h - 3));
        assert_eq!(buf[(3, h - 2)].symbol(), ":");
        assert!((0..h - 3).any(|y| row(y).contains("sort")));
    }

    /// A `:` prompt over columns `name` and `took ms`.
    fn ex_prompt() -> Prompt {
        use crate::suggest::{ColumnInfo, ExContext, ExModeProvider};
        let ctx = ExContext {
            columns: ["name", "took ms"].iter().map(|n| ColumnInfo { name: n.to_string(), hidden: false }).collect(),
            ..Default::default()
        };
        Prompt::new(":", "", vec![], Some(Box::new(ExModeProvider::new(Box::new(ctx)))))
    }

    /// The prompt as drawn `width` wide: its rows, and the buffer for styles.
    fn drawn(p: &Prompt, width: u16) -> (Vec<String>, Buffer) {
        let area = Rect::new(0, 0, width, p.height());
        let mut buf = Buffer::empty(area);
        p.render(area, &mut buf, &PromptStyles::default());
        let rows = (0..area.height).map(|y| (0..width).map(|x| buf[(x, y)].symbol()).collect::<String>()).collect();
        (rows, buf)
    }

    #[test]
    fn a_hint_is_written_in_the_border_of_the_dropdown() {
        let mut p = ex_prompt();
        // while the command is typed there is no hint, and the border is whole
        typ(&mut p, "sor");
        assert_eq!(p.hint(), None);
        assert_eq!(p.height(), INPUT_HEIGHT + DROPDOWN_HEIGHT);
        let (rows, _) = drawn(&p, 60);
        assert!(rows[0].starts_with("┌──") && !rows[0].contains("sort"), "{:?}", rows[0]);

        typ(&mut p, "t ");
        assert_eq!(p.height(), INPUT_HEIGHT + DROPDOWN_HEIGHT);
        let (rows, buf) = drawn(&p, 60);
        assert!(rows[0].starts_with("┌─ sort <column> [asc|desc]  the column to sort by ─"), "{:?}", rows[0]);
        assert!(rows[0].ends_with('┐'), "{:?}", rows[0]);
        assert!(rows[1].contains("sort name"), "{:?}", rows[1]);
        // the argument being typed stands out, the rest does not
        let bold = |x: u16| buf[(x, 0)].modifier.contains(Modifier::BOLD);
        let at = rows[0].chars().position(|c| c == '<').unwrap() as u16;
        assert!(bold(at) && bold(at + 7), "<column> is not marked");
        assert!(!bold(at - 2) && !bold(at + 9), "more than <column> is marked");

        // the mark moves on with the typing
        typ(&mut p, "name ");
        let (rows, buf) = drawn(&p, 60);
        let at = rows[0].chars().position(|c| c == '[').unwrap() as u16;
        assert!(buf[(at, 0)].modifier.contains(Modifier::BOLD));
        assert!(!buf[(at - 2, 0)].modifier.contains(Modifier::BOLD));
    }

    #[test]
    fn a_hint_with_nothing_to_suggest_takes_one_row_of_its_own() {
        let mut p = ex_prompt();
        typ(&mut p, "mark ");
        assert!(!p.dropdown_visible());
        assert_eq!(p.height(), INPUT_HEIGHT + HINT_HEIGHT);
        let (rows, _) = drawn(&p, 60);
        assert!(rows[0].starts_with("── mark <a-z>  a letter to name the cursor's row ─"), "{:?}", rows[0]);
        assert!(rows[0].ends_with("──"), "{:?}", rows[0]);
        assert!(rows[1].starts_with("▊▔"), "{:?}", rows[1]);

        // back in the command's name the row goes
        for _ in 0..2 {
            p.handle_key(k(KeyCode::Backspace));
        }
        assert_eq!(p.text(), "mar");
        assert_eq!(p.hint(), None);
        assert_eq!(p.height(), INPUT_HEIGHT + DROPDOWN_HEIGHT);

        // a prompt of another kind has no hint and no row for one
        let mut q = static_prompt("/", &[]);
        typ(&mut q, "abc ");
        assert_eq!(q.height(), INPUT_HEIGHT);
    }

    #[test]
    fn a_hint_too_long_for_the_width_is_cut_and_never_spills() {
        let mut p = ex_prompt();
        typ(&mut p, "sort ");
        for width in [10u16, 14, 24, 30, 31, 40, 52, 53, 54, 80] {
            let (rows, _) = drawn(&p, width);
            let top = &rows[0];
            assert_eq!(top.chars().count(), width as usize);
            assert!(top.starts_with("┌─") && top.ends_with("─┐"), "{width}: {top:?}");
            for row in &rows[1..] {
                assert!(!row.contains('<'), "{width}: the hint spilled into {row:?}");
            }
            if width == 10 {
                // too narrow to say anything: the border is left whole
                assert!(!top.contains('s'), "{top:?}");
                continue;
            }
            // a space keeps the words off the line on both sides
            assert!(top.starts_with("┌─ sort"), "{width}: {top:?}");
            assert!(top.trim_end_matches(['─', '┐']).ends_with(' '), "{width}: {top:?}");
            if width >= 53 {
                assert!(top.contains("the column to sort by ─"), "{width}: {top:?}");
            } else {
                // cut with an ellipsis, or the note dropped whole
                assert!(!top.contains("sort by"), "{width}: {top:?}");
                assert!(top.contains("… ─") || top.contains("[asc|desc] ─"), "{width}: {top:?}");
            }
        }
        // the usage outlasts its note
        let (rows, _) = drawn(&p, 34);
        assert!(rows[0].contains("sort <column> [asc|desc]"), "{:?}", rows[0]);
    }

    #[test]
    fn escape_puts_away_the_suggestions_and_the_hint_together() {
        let mut p = ex_prompt();
        typ(&mut p, "sort ");
        assert!(p.dropdown_visible() && p.hint().is_some());
        assert_eq!(p.handle_key(k(KeyCode::Esc)), PromptOutcome::Changed);
        assert!(!p.dropdown_visible());
        assert_eq!(p.hint(), None);
        assert_eq!(p.height(), INPUT_HEIGHT);
        assert_eq!(p.text(), "sort ");
        // typing brings both back
        typ(&mut p, "n");
        assert!(p.dropdown_visible() && p.hint().is_some());
        // a hint on its own does not hold Escape up
        let mut p = ex_prompt();
        typ(&mut p, "mark ");
        assert_eq!(p.handle_key(k(KeyCode::Esc)), PromptOutcome::Cancel);
    }

    #[test]
    fn taking_a_suggested_argument_keeps_the_command_and_moves_the_hint_on() {
        let mut p = ex_prompt();
        typ(&mut p, "sort ");
        p.handle_key(k(KeyCode::Tab));
        assert_eq!(p.text(), "sort name");
        p.handle_key(k(KeyCode::Tab));
        assert_eq!(p.text(), "sort \"took ms\"");
        typ(&mut p, " d");
        assert_eq!(p.items(), ["sort \"took ms\" desc"]);
        let h = p.hint().unwrap();
        assert_eq!(&h.usage[h.mark.clone().unwrap()], "[asc|desc]");
        p.handle_key(k(KeyCode::Down));
        assert_eq!(p.handle_key(k(KeyCode::Enter)), PromptOutcome::Submitted("sort \"took ms\" desc".into()));
    }
}
