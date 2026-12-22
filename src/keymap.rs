//! Key bindings (spec/keybindings.md §1–§2).  Keys are written as Textual
//! names (`ctrl+d`, `plus`, `G`); both bindings and terminal events are
//! brought to one spelling so they compare as strings.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::config::Keymap;

/// (id, default keys, description), in Python's order: the view's, the
/// buffer's, then the app's.
pub const DEFAULTS: &[(&str, &str, &str)] = &[
    ("table.scroll_bottom", "G", "Scroll to Bottom"),
    ("table.scroll_top", "g", "Scroll to Top"),
    ("table.page_down", "ctrl+d", "Page Down"),
    ("table.page_up", "ctrl+u", "Page up"),
    ("table.cursor_up", "up,k", "Up"),
    ("table.cursor_down", "down,j", "Down"),
    ("table.cursor_right", "l,w", "Right"),
    ("table.cursor_left", "h,b,B", "Left"),
    ("table.scroll_to_end", "$", "End of Line"),
    ("table.scroll_to_beginning", "0", "Start of Line"),
    ("buffer.quit", "q", "Quit"),
    ("buffer.copy", "y", "Copy cell contents"),
    ("buffer.jump_columns", "c", "Jump to column (by select)"),
    ("buffer.move_column_right", ">", "Move column right"),
    ("buffer.move_column_left", "<", "Move column left"),
    ("buffer.sort", "s", "Sort selected column"),
    ("buffer.next_search", "n", "Next search result"),
    ("buffer.previous_search", "p", "Previous search result"),
    ("buffer.search_cursor_word", "*", "Search (all columns) for word under cursor"),
    ("buffer.view_unparsed_logs", "~", "View logs not matching delimiter"),
    ("buffer.toggle_tail", "t", "Keep cursor at the bottom of the screen even as new logs arrive."),
    ("buffer.reset_highlights", "x", "Reset new-line highlights"),
    ("buffer.pin_column", "m", "Pin/unpin column to the left"),
    ("buffer.hide_column", "X", "Hide the current column"),
    ("buffer.aggregations", "a", "Show column aggregations"),
    ("buffer.row_accounting", "=", "Row accounting: reconcile this view against its source"),
    ("buffer.view_recipe", "V", "Recipe: how this view was built"),
    ("app.agent_log", "o", "Agent log: what agents did in this session"),
    ("app.next_example", ".", "Go to the next row an agent marked"),
    ("buffer.undo_columns", "u", "Undo last column split"),
    ("app.add_buffer", "N", "New Buffer"),
    ("app.show_tab_next", "L", "Next Buffer"),
    ("app.show_tab_previous", "H", "Previous Buffer"),
    ("app.close_active_buffer", "q", "Close Active Buffer"),
    ("app.pipe_and_exit", "Q", "Quit immediately (pipe & exit)"),
    ("app.search", "/", "Search (all columns, by prompt)"),
    ("app.search_to_filter", "&", "Apply current search as filter"),
    ("app.filter_any", "|", "Filter any column (by prompt)"),
    ("app.filter", "f", "Filter selected column (by prompt)"),
    ("app.filter_cursor_word", "F", "Filter selected column by word under cursor"),
    ("app.exclude_filter", "e", "Exclude from selected column (by prompt)"),
    ("app.exclude_filter_cursor_word", "E", "Exclude selected column by word under cursor"),
    ("app.delimiter", "D", "Change delimiter or log format"),
    ("app.column_delimiter", "d", "Change Column Delimiter"),
    ("app.write_to_file", "W", "Write current view to file"),
    ("app.json_header", "J", "Select new header from JSON in cell"),
    ("app.run_command", "!", "Run Shell Command (by prompt)"),
    ("app.mark_unique", "U", "Mark a column unique to create a composite key for distinct/analysis"),
    ("app.filter_columns", "C", "Filter Columns (by prompt)"),
    ("app.select_theme", "T", "Select Theme"),
    ("app.select_keymap", "K", "Select Keymap"),
    ("app.help", "?", "Show Help"),
    ("app.caption", "#", "Show Caption"),
    ("app.show_group_next", "}", "Next Group"),
    ("app.show_group_previous", "{", "Previous Group"),
    ("app.rename_buffer", "r", "Rename Buffer"),
    ("app.rename_group", "R", "Rename Group"),
    ("app.open_file", "O", "Open File"),
    ("app.time_window", "@", "Time window / timestamp conversion"),
    ("app.toggle_arrival", "A", "Toggle arrival timestamp column"),
    ("app.detect_log_format", "P", "Change delimiter or log format (as D)"),
    ("app.toggle_header", "^", "First line: header or row"),
    ("app.add_highlight", "plus", "Add regex highlight"),
    ("app.navigate_highlight", "minus", "Navigate highlight"),
    ("app.session_menu", "S", "Sessions"),
    ("app.view_menu", "v", "Views"),
    ("app.merge_buffers", "M", "Merge with another buffer"),
    ("app.exmode", ":", "Ex mode"),
];

/// Textual's names for punctuation keys.
const NAMES: &[(&str, &str)] = &[
    ("plus", "+"),
    ("minus", "-"),
    ("less_than_sign", "<"),
    ("greater_than_sign", ">"),
    ("dollar_sign", "$"),
    ("asterisk", "*"),
    ("slash", "/"),
    ("question_mark", "?"),
    ("exclamation_mark", "!"),
    ("number_sign", "#"),
    ("at", "@"),
    ("ampersand", "&"),
    ("vertical_line", "|"),
    ("tilde", "~"),
    ("equals_sign", "="),
    ("colon", ":"),
    ("semicolon", ";"),
    ("comma", ","),
    ("full_stop", "."),
    ("apostrophe", "'"),
    ("quotation_mark", "\""),
    ("left_curly_bracket", "{"),
    ("right_curly_bracket", "}"),
    ("left_square_bracket", "["),
    ("right_square_bracket", "]"),
    ("left_parenthesis", "("),
    ("right_parenthesis", ")"),
    ("circumflex_accent", "^"),
    ("percent_sign", "%"),
    ("underscore", "_"),
    ("grave_accent", "`"),
    ("backslash", "\\"),
    ("space", " "),
];

/// One spelling for a key: printable keys as the character, others by
/// name, with `ctrl+`/`alt+` before.
pub fn normalize(key: &str) -> String {
    let key = key.trim();
    let (mods, base) = match key.rfind('+') {
        Some(i) if i + 1 < key.len() => (&key[..i + 1], &key[i + 1..]),
        _ => ("", key),
    };
    let base = NAMES.iter().find(|(n, _)| *n == base).map(|(_, c)| *c).unwrap_or(base);
    let base = match base {
        "escape" | "esc" => "escape",
        "return" => "enter",
        "page_down" | "pagedown" => "pagedown",
        "page_up" | "pageup" => "pageup",
        b => b,
    };
    // shift+x is X
    if mods == "shift+" && base.chars().count() == 1 {
        return base.to_uppercase();
    }
    format!("{mods}{base}")
}

/// The key a terminal event stands for.
pub fn event_key(ev: &KeyEvent) -> Option<String> {
    let mut mods = String::new();
    if ev.modifiers.contains(KeyModifiers::CONTROL) {
        mods.push_str("ctrl+");
    }
    if ev.modifiers.contains(KeyModifiers::ALT) {
        mods.push_str("alt+");
    }
    let base = match ev.code {
        KeyCode::Char(c) => {
            if mods.contains("ctrl+") {
                c.to_ascii_lowercase().to_string()
            } else {
                c.to_string()
            }
        }
        KeyCode::Enter => "enter".into(),
        KeyCode::Esc => "escape".into(),
        KeyCode::Tab => "tab".into(),
        KeyCode::BackTab => "shift+tab".into(),
        KeyCode::Backspace => "backspace".into(),
        KeyCode::Delete => "delete".into(),
        KeyCode::Up => "up".into(),
        KeyCode::Down => "down".into(),
        KeyCode::Left => "left".into(),
        KeyCode::Right => "right".into(),
        KeyCode::Home => "home".into(),
        KeyCode::End => "end".into(),
        KeyCode::PageUp => "pageup".into(),
        KeyCode::PageDown => "pagedown".into(),
        KeyCode::F(n) => format!("f{n}"),
        _ => return None,
    };
    Some(format!("{mods}{base}"))
}

/// The bindings in force: id → keys, defaults overridden by the keymap.
#[derive(Clone, Debug)]
pub struct Bindings {
    pub name: String,
    /// (id, keys), in DEFAULTS order.
    pub keys: Vec<(&'static str, Vec<String>)>,
}

impl Bindings {
    pub fn new(km: &Keymap) -> Bindings {
        let keys = DEFAULTS
            .iter()
            .map(|(id, def, _)| {
                let spec = km.bindings.get(*id).map(String::as_str).unwrap_or(def);
                (*id, split_keys(spec))
            })
            .collect();
        Bindings { name: km.name.clone(), keys }
    }

    /// The action for a key: the view's bindings first, then the
    /// buffer's, then the app's.  An override wins over another
    /// namespace's default for the same key (`P` in less).
    pub fn resolve(&self, key: &str) -> Option<&'static str> {
        for ns in ["table.", "buffer.", "app."] {
            if let Some((id, _)) =
                self.keys.iter().find(|(id, ks)| id.starts_with(ns) && ks.iter().any(|k| k == key))
            {
                return Some(id);
            }
        }
        None
    }

    /// Every key bound to an id.
    pub fn keys_of(&self, id: &str) -> &[String] {
        self.keys.iter().find(|(i, _)| *i == id).map(|(_, k)| k.as_slice()).unwrap_or(&[])
    }

    /// The first key bound to an id, as shown in hints.
    pub fn first_key(&self, id: &str) -> Option<String> {
        self.keys.iter().find(|(i, _)| *i == id).and_then(|(_, k)| k.first().cloned()).map(|k| display(&k))
    }
}

pub fn split_keys(spec: &str) -> Vec<String> {
    // a lone "," is the comma key
    if spec.trim() == "," {
        return vec![",".into()];
    }
    spec.split(',').filter(|s| !s.trim().is_empty()).map(normalize).collect()
}

/// How a key is shown in hints and help: `space` for " ".
pub fn display(k: &str) -> String {
    if k == " " { "space".into() } else { k.to_string() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::builtin_keymaps;

    #[test]
    fn vim_and_less_resolve() {
        let all = builtin_keymaps();
        let vim = Bindings::new(&all["vim"]);
        assert_eq!(vim.resolve("q"), Some("buffer.quit"));
        assert_eq!(vim.resolve("+"), Some("app.add_highlight"));
        assert_eq!(vim.resolve("j"), Some("table.cursor_down"));
        assert_eq!(vim.resolve("ctrl+d"), Some("table.page_down"));
        let less = Bindings::new(&all["less"]);
        assert_eq!(less.resolve(" "), Some("table.page_down"));
        assert_eq!(less.resolve("x"), Some("buffer.reset_highlights"));
        assert_eq!(less.resolve("P"), Some("app.show_tab_previous"));
        assert_eq!(less.resolve("h"), Some("app.help"));
        let emacs = Bindings::new(&all["emacs"]);
        assert_eq!(emacs.resolve("alt+<"), Some("table.scroll_top"));
        assert_eq!(emacs.resolve("alt+F"), Some("app.filter_cursor_word"));
    }
}
