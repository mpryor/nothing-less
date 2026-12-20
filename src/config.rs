//! `~/.config/nless/`: config.json, history.json, themes, keymaps
//! (spec/config-cli.md §4–§6).

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const DEFAULT_STATUS_FORMAT: &str = concat!(
    "[{cursor_fg}]{sort}[/{cursor_fg}] [{muted}]|[/{muted}] ",
    "[{cursor_fg}]{filter}[/{cursor_fg}] [{muted}]|[/{muted}] ",
    "[{cursor_fg}]{search}[/{cursor_fg}] [{muted}]|[/{muted}] ",
    "[{cursor_fg}]{position}[/{cursor_fg}] [{muted}]|[/{muted}] ",
    "[{cursor_fg}]{delimiter}[/{cursor_fg}] [{muted}]|[/{muted}] ",
    "[{cursor_fg}]{unique}[/{cursor_fg}]",
    "[{cursor_fg}]{time_window}[/{cursor_fg}]",
    "[{cursor_fg}]{skipped}[/{cursor_fg}]",
    "[{cursor_fg}]{session}[/{cursor_fg}]",
    "[{cursor_fg}]{pipe}[/{cursor_fg}]",
    "{tailing}{loading} ",
    "[{cursor_fg}]{behind}[/{cursor_fg}]",
);

#[cfg(test)]
thread_local! {
    /// A test's own config dir, in place of `~/.config/nless`.
    pub static TEST_CONFIG_DIR: std::cell::RefCell<Option<PathBuf>> = const { std::cell::RefCell::new(None) };
}

/// `~/.config/nless` (XDG_CONFIG_HOME is not consulted, as in Python).
pub fn config_dir() -> PathBuf {
    #[cfg(test)]
    if let Some(d) = TEST_CONFIG_DIR.with(|d| d.borrow().clone()) {
        return d;
    }
    // never the settings and formats of whoever runs the tests
    #[cfg(test)]
    return PathBuf::from("/nonexistent/nless-tests");
    #[cfg(not(test))]
    home_config_dir()
}

#[cfg(not(test))]
fn home_config_dir() -> PathBuf {
    let home = std::env::var_os("HOME").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("."));
    home.join(".config").join("nless")
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct Config {
    pub show_getting_started: bool,
    pub last_seen_version: String,
    pub theme: String,
    pub keymap: String,
    pub latest_pypi_version: String,
    pub last_update_check: f64,
    pub status_format: String,
    /// The newest lines of each input that the TUI keeps; 0 keeps them all
    /// (and is not written: a config that never set it stays as it was).
    #[serde(skip_serializing_if = "is_zero")]
    pub max_lines: usize,
    /// Megabytes nless may hold in all; 0 is no limit (`:set max-memory`).
    #[serde(skip_serializing_if = "is_zero")]
    pub max_memory_mb: usize,
    /// `pause`: reading stops at a limit and no line is dropped.
    /// `disconnect`: the input is closed there.  Empty (and `drop`): the
    /// oldest lines go (`:set at-limit`).
    #[serde(skip_serializing_if = "String::is_empty")]
    pub at_limit: String,
}

fn is_zero(n: &usize) -> bool {
    *n == 0
}

impl Default for Config {
    fn default() -> Self {
        Config {
            show_getting_started: true,
            last_seen_version: String::new(),
            theme: "default".into(),
            keymap: "vim".into(),
            latest_pypi_version: String::new(),
            last_update_check: 0.0,
            status_format: DEFAULT_STATUS_FORMAT.into(),
            max_lines: 0,
            max_memory_mb: 0,
            at_limit: String::new(),
        }
    }
}

/// Read a JSON file, creating it empty if missing; None if it does not parse.
fn load_json(path: &Path) -> Option<Value> {
    if let Some(d) = path.parent() {
        let _ = fs::create_dir_all(d);
    }
    if !path.exists() {
        let _ = fs::File::create(path);
    }
    serde_json::from_str(&fs::read_to_string(path).ok()?).ok()
}

/// `json.dump(obj, indent=4)`: Python's separators and ASCII escapes.
pub fn py_json_indent(v: &Value, indent: usize) -> String {
    fn go(v: &Value, ind: usize, level: usize, out: &mut String) {
        let pad = |l: usize| format!("\n{}", " ".repeat(ind * l));
        match v {
            Value::Array(a) if !a.is_empty() => {
                out.push('[');
                for (i, x) in a.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&pad(level + 1));
                    go(x, ind, level + 1, out);
                }
                out.push_str(&pad(level));
                out.push(']');
            }
            Value::Object(o) if !o.is_empty() => {
                out.push('{');
                for (i, (k, x)) in o.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&pad(level + 1));
                    out.push_str(&crate::pyfmt::py_json_dumps(&Value::String(k.clone())));
                    out.push_str(": ");
                    go(x, ind, level + 1, out);
                }
                out.push_str(&pad(level));
                out.push('}');
            }
            _ => out.push_str(&crate::pyfmt::py_json_dumps(v)),
        }
    }
    let mut out = String::new();
    go(v, indent, 0, &mut out);
    out
}

/// Write by temp file and rename, as config and sessions are saved.
pub fn write_atomic(path: &Path, text: &str) -> std::io::Result<()> {
    let dir = path.parent().unwrap_or(Path::new("."));
    fs::create_dir_all(dir)?;
    let tmp = dir.join(format!(".{}.{}.tmp", path.file_name().unwrap_or_default().to_string_lossy(), std::process::id()));
    let r = (|| {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        fs::rename(&tmp, path)
    })();
    if r.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    r
}

impl Config {
    pub fn path() -> PathBuf {
        config_dir().join("config.json")
    }

    pub fn load() -> Config {
        Self::load_from(&Self::path())
    }

    /// Unknown keys are dropped; a wrong type or a non-object gives defaults
    /// for that key / the whole file.
    pub fn load_from(path: &Path) -> Config {
        let mut c = Config::default();
        let Some(Value::Object(o)) = load_json(path) else { return c };
        let s = |k: &str| o.get(k).and_then(Value::as_str).map(str::to_string);
        if let Some(b) = o.get("show_getting_started").and_then(Value::as_bool) {
            c.show_getting_started = b;
        }
        if let Some(v) = s("last_seen_version") {
            c.last_seen_version = v;
        }
        if let Some(v) = s("theme") {
            c.theme = v;
        }
        if let Some(v) = s("keymap") {
            c.keymap = v;
        }
        if let Some(v) = s("latest_pypi_version") {
            c.latest_pypi_version = v;
        }
        if let Some(v) = o.get("last_update_check").and_then(Value::as_f64) {
            c.last_update_check = v;
        }
        if let Some(v) = s("status_format") {
            c.status_format = v;
        }
        if let Some(v) = o.get("max_lines").and_then(Value::as_u64) {
            c.max_lines = v as usize;
        }
        if let Some(v) = o.get("max_memory_mb").and_then(Value::as_u64) {
            c.max_memory_mb = v as usize;
        }
        if let Some(v) = s("at_limit") {
            c.at_limit = v;
        }
        c
    }

    pub fn save(&self) -> std::io::Result<()> {
        self.save_to(&Self::path())
    }

    pub fn save_to(&self, path: &Path) -> std::io::Result<()> {
        let v = serde_json::to_value(self).expect("config serializes");
        write_atomic(path, &py_json_indent(&v, 4))
    }
}

/// Prompt history: `[{"id": ..., "val": ...}]`, oldest first.
#[derive(Clone, Debug, Default)]
pub struct History {
    pub entries: Vec<(String, String)>,
}

impl History {
    pub fn path() -> PathBuf {
        config_dir().join("history.json")
    }

    pub fn load() -> History {
        Self::load_from(&Self::path())
    }

    pub fn load_from(path: &Path) -> History {
        let mut h = History::default();
        if let Some(Value::Array(a)) = load_json(path) {
            for e in a {
                if let (Some(id), Some(val)) =
                    (e.get("id").and_then(Value::as_str), e.get("val").and_then(Value::as_str))
                {
                    h.entries.push((id.to_string(), val.to_string()));
                }
            }
        }
        h
    }

    /// Move-to-end de-dup; empty values are not recorded.
    pub fn add(&mut self, id: &str, val: &str) {
        if val.is_empty() {
            return;
        }
        self.entries.retain(|(i, v)| !(i == id && v == val));
        self.entries.push((id.to_string(), val.to_string()));
    }

    /// Values for one prompt, oldest first.
    pub fn for_prompt<'a>(&'a self, id: &'a str) -> impl DoubleEndedIterator<Item = &'a str> + 'a {
        self.entries.iter().filter(move |(i, _)| i == id).map(|(_, v)| v.as_str())
    }

    pub fn save(&self) -> std::io::Result<()> {
        self.save_to(&Self::path())
    }

    pub fn save_to(&self, path: &Path) -> std::io::Result<()> {
        let v = Value::Array(
            self.entries
                .iter()
                .map(|(i, v)| serde_json::json!({"id": i, "val": v}))
                .collect(),
        );
        fs::write(path, crate::pyfmt::py_json_dumps(&v))
    }
}

/// The 21 colour slots, in their file order.
pub const THEME_SLOTS: [&str; 21] = [
    "cursor_bg", "cursor_fg", "header_bg", "header_fg", "fixed_column_bg", "row_odd_bg",
    "row_even_bg", "col_odd_fg", "col_even_fg", "scrollbar_bg", "scrollbar_fg",
    "search_match_bg", "search_match_fg", "mark_bg", "highlight", "accent", "status_tailing",
    "status_loading", "muted", "border", "brand",
];

#[derive(Clone, Debug, PartialEq)]
pub struct Theme {
    pub name: String,
    /// Slot → colour, every slot present.
    pub colors: IndexMap<String, String>,
}

impl Theme {
    pub fn get(&self, slot: &str) -> &str {
        self.colors.get(slot).map(String::as_str).unwrap_or("")
    }

    /// `[{color}]{text}[/{color}]`
    pub fn markup(&self, slot: &str, text: &str) -> String {
        let c = self.get(slot);
        format!("[{c}]{text}[/{c}]")
    }
}

static BUILTIN_THEMES: &str = include_str!("../assets/themes.json");
static BUILTIN_KEYMAPS: &str = include_str!("../assets/keymaps.json");

pub fn builtin_themes() -> IndexMap<String, Theme> {
    let v: IndexMap<String, IndexMap<String, String>> =
        serde_json::from_str(BUILTIN_THEMES).expect("built-in themes parse");
    v.into_iter().map(|(n, colors)| (n.clone(), Theme { name: n, colors })).collect()
}

/// Built-ins, then `themes/*.json` in name order over them. A custom theme
/// starts from the default theme's colours.
pub fn all_themes_in(dir: &Path) -> IndexMap<String, Theme> {
    let mut all = builtin_themes();
    let base = all["default"].colors.clone();
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .map(|r| r.filter_map(|e| e.ok().map(|e| e.path())).collect())
        .unwrap_or_default();
    files.sort();
    for f in files {
        if !f.file_name().is_some_and(|n| n.to_string_lossy().ends_with(".json")) {
            continue;
        }
        let Ok(text) = fs::read_to_string(&f) else { continue };
        let Ok(Value::Object(o)) = serde_json::from_str::<Value>(&text) else { continue };
        let Some(name) = o.get("name").and_then(Value::as_str) else { continue };
        let mut colors = base.clone();
        for slot in THEME_SLOTS {
            if let Some(v) = o.get(slot) {
                let s = match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                colors.insert(slot.to_string(), s);
            }
        }
        all.insert(name.to_string(), Theme { name: name.to_string(), colors });
    }
    all
}

pub fn all_themes() -> IndexMap<String, Theme> {
    all_themes_in(&config_dir().join("themes"))
}

/// `cli or config`, unknown → default.
pub fn resolve_theme(cli: Option<&str>, config: &str) -> Theme {
    let all = all_themes();
    let name = cli.filter(|s| !s.is_empty()).unwrap_or(config);
    all.get(name).cloned().unwrap_or_else(|| all["default"].clone())
}

/// A keymap: binding id → comma-separated keys, over the default bindings.
#[derive(Clone, Debug, PartialEq)]
pub struct Keymap {
    pub name: String,
    pub bindings: IndexMap<String, String>,
}

pub fn builtin_keymaps() -> IndexMap<String, Keymap> {
    let v: IndexMap<String, IndexMap<String, String>> =
        serde_json::from_str(BUILTIN_KEYMAPS).expect("built-in keymaps parse");
    v.into_iter().map(|(n, bindings)| (n.clone(), Keymap { name: n, bindings })).collect()
}

pub fn all_keymaps() -> IndexMap<String, Keymap> {
    all_keymaps_in(&config_dir().join("keymaps"))
}

/// `keymaps/*.json`: `{"name", "extends" (vim), "bindings"}`.
pub fn all_keymaps_in(dir: &Path) -> IndexMap<String, Keymap> {
    let mut all = builtin_keymaps();
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .map(|r| r.filter_map(|e| e.ok().map(|e| e.path())).collect())
        .unwrap_or_default();
    files.sort();
    for f in files {
        if !f.file_name().is_some_and(|n| n.to_string_lossy().ends_with(".json")) {
            continue;
        }
        let Ok(text) = fs::read_to_string(&f) else { continue };
        let Ok(Value::Object(o)) = serde_json::from_str::<Value>(&text) else { continue };
        let Some(name) = o.get("name").and_then(Value::as_str) else { continue };
        let base = o.get("extends").and_then(Value::as_str).unwrap_or("vim");
        let mut bindings = all.get(base).or_else(|| all.get("vim")).unwrap().bindings.clone();
        if let Some(Value::Object(b)) = o.get("bindings") {
            for (k, v) in b {
                if let Some(s) = v.as_str() {
                    bindings.insert(k.clone(), s.to_string());
                }
            }
        }
        all.insert(name.to_string(), Keymap { name: name.to_string(), bindings });
    }
    all
}

pub fn resolve_keymap(cli: Option<&str>, config: &str) -> Keymap {
    let all = all_keymaps_in(&config_dir().join("keymaps"));
    let name = cli.filter(|s| !s.is_empty()).unwrap_or(config);
    all.get(name).cloned().unwrap_or_else(|| all["vim"].clone())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_round_trip() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("config.json");
        let c = Config::load_from(&p);
        assert_eq!(c, Config::default());
        assert!(p.exists());
        let c = Config { theme: "nord".into(), last_update_check: 1.5, ..Config::default() };
        c.save_to(&p).unwrap();
        let text = fs::read_to_string(&p).unwrap();
        assert!(text.starts_with("{\n    \"show_getting_started\": true,\n    \"last_seen_version\": \"\",\n    \"theme\": \"nord\""));
        assert_eq!(Config::load_from(&p), c);
        fs::write(&p, "[]").unwrap();
        assert_eq!(Config::load_from(&p), Config::default());
    }

    #[test]
    fn history() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("history.json");
        let mut h = History::load_from(&p);
        h.add("search_input", "a");
        h.add("filter_input", "é");
        h.add("search_input", "a");
        h.save_to(&p).unwrap();
        assert_eq!(
            fs::read_to_string(&p).unwrap(),
            r#"[{"id": "filter_input", "val": "\u00e9"}, {"id": "search_input", "val": "a"}]"#
        );
        assert_eq!(History::load_from(&p).for_prompt("search_input").collect::<Vec<_>>(), ["a"]);
    }

    #[test]
    fn themes_and_keymaps() {
        let t = builtin_themes();
        assert_eq!(t.len(), 10);
        assert_eq!(t["default"].get("border"), "green");
        assert_eq!(t["dracula"].markup("accent", "x"), "[#bd93f9]x[/#bd93f9]");
        let d = tempfile::tempdir().unwrap();
        fs::write(d.path().join("a.json"), r##"{"name": "mine", "accent": "#123456", "bogus": 1}"##).unwrap();
        fs::write(d.path().join("b.txt"), r#"{"name": "no"}"#).unwrap();
        let all = all_themes_in(d.path());
        assert_eq!(all["mine"].get("accent"), "#123456");
        assert_eq!(all["mine"].get("cursor_bg"), "#0087d7");
        assert!(!all.contains_key("no"));
        let k = builtin_keymaps();
        assert_eq!(k["less"].bindings["app.help"], "h");
        fs::write(d.path().join("k.json"), r#"{"name": "mine", "extends": "emacs", "bindings": {"app.help": "f1"}}"#).unwrap();
        let km = all_keymaps_in(d.path());
        assert_eq!(km["mine"].bindings["app.help"], "f1");
        assert_eq!(km["mine"].bindings["buffer.copy"], "alt+w");
    }

    #[test]
    fn a_config_file_that_is_not_as_expected() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("config.json");
        for text in ["", "{", "not json"] {
            fs::write(&p, text).unwrap();
            assert_eq!(Config::load_from(&p), Config::default(), "{text:?}");
        }
        fs::write(&p, r#"{"theme": "nord", "keymap": "less", "who": "knows"}"#).unwrap();
        let c = Config::load_from(&p);
        assert_eq!((c.theme.as_str(), c.keymap.as_str()), ("nord", "less"));
        assert_eq!((Config::default().theme.as_str(), Config::default().keymap.as_str()), ("default", "vim"));
        let deep = d.path().join("a/b/config.json");
        c.save_to(&deep).unwrap();
        assert_eq!(Config::load_from(&deep), c);
    }

    /// A failed write leaves the file as it was, and nothing beside it.
    #[test]
    fn a_failed_write_keeps_the_old_file() {
        let d = tempfile::tempdir().unwrap();
        // a directory in the way: the rename cannot succeed
        let p = d.path().join("config.json");
        fs::create_dir(&p).unwrap();
        fs::write(p.join("inside"), "kept").unwrap();
        assert!(write_atomic(&p, "new").is_err());
        assert_eq!(fs::read_to_string(p.join("inside")).unwrap(), "kept");
        assert_eq!(fs::read_dir(d.path()).unwrap().count(), 1);
    }

    #[test]
    fn custom_keymaps() {
        let all = builtin_keymaps();
        assert_eq!(all.keys().collect::<Vec<_>>(), ["vim", "less", "emacs"]);
        assert!(all.iter().all(|(k, m)| *k == m.name));
        assert!(all["vim"].bindings.is_empty());
        assert_eq!(all["less"].bindings["table.page_down"], "space,f,ctrl+f");
        assert_eq!(all["emacs"].bindings["table.cursor_down"], "ctrl+n,down");
        assert_eq!(all_keymaps_in(Path::new("/nonexistent/keymaps")).len(), 3);

        let d = tempfile::tempdir().unwrap();
        let put = |name: &str, text: &str| fs::write(d.path().join(name), text).unwrap();
        let own = r#""bindings": {"app.search": "ctrl+slash"}"#;
        put("plain.json", &format!(r#"{{"name": "plain", {own}}}"#));
        put("less.json", &format!(r#"{{"name": "my-less", "extends": "less", {own}}}"#));
        put("lost.json", &format!(r#"{{"name": "lost", "extends": "nonexistent", {own}}}"#));
        put("empty.json", r#"{"name": "empty"}"#);
        put("bad.json", "not valid json {{{");
        put("noname.json", &format!("{{{own}}}"));
        put("readme.txt", r#"{"name": "readme"}"#);
        let all = all_keymaps_in(d.path());
        assert_eq!(all.len(), 3 + 4);
        for n in ["plain", "lost"] {
            assert_eq!(all[n].bindings.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect::<Vec<_>>(), [("app.search", "ctrl+slash")]);
        }
        assert_eq!(all["my-less"].bindings["app.search"], "ctrl+slash");
        assert_eq!(all["my-less"].bindings["table.page_down"], "space,f,ctrl+f");
        assert!(all["empty"].bindings.is_empty());
    }

    #[test]
    fn which_keymap_is_used() {
        let _home = crate::golden::fresh_config();
        let name = |cli, config| resolve_keymap(cli, config).name;
        assert_eq!(name(None, "vim"), "vim");
        assert_eq!(name(Some("less"), "emacs"), "less");
        assert_eq!(name(None, "emacs"), "emacs");
        assert_eq!(name(Some("nonexistent"), "vim"), "vim");
    }
}


static CHANGELOG: &str = include_str!("../CHANGELOG.md");

/// `get_release_notes`: the CHANGELOG section for `version`.
pub fn release_notes(version: &str) -> Option<String> {
    let mut lines = CHANGELOG.lines();
    let head = format!("## {version}");
    lines.by_ref().find(|l| {
        l.strip_prefix(&head).is_some_and(|rest| rest.is_empty() || !rest.starts_with(|c: char| c.is_alphanumeric() || c == '_'))
    })?;
    let next = regex::Regex::new(r"^## \d+\.\d+").unwrap();
    let section: Vec<&str> = lines.take_while(|l| !next.is_match(l)).collect();
    let t = section.join("\n").trim().to_string();
    (!t.is_empty()).then_some(t)
}

/// `fetch_latest_pypi_version`: None on any error.
pub fn fetch_latest_pypi_version() -> Option<String> {
    let out = std::process::Command::new("curl")
        .args(["-fsS", "--max-time", "5", "https://pypi.org/pypi/nothing-less/json"])
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).ok()?;
    v["info"]["version"].as_str().map(str::to_string)
}

/// `Version(a) > Version(b)` where `a` is a plain dotted release, and `b` is
/// one too or a pre-release such as `2.0.0-rc.1`, which comes before its
/// release; false for anything else.
pub fn newer_version(a: &str, b: &str) -> bool {
    let (b, pre) = b.split_once('-').map_or((b, false), |(b, _)| (b, true));
    let parse = |v: &str| v.split('.').map(|p| p.parse::<u64>().ok()).collect::<Option<Vec<u64>>>();
    match (parse(a), parse(b)) {
        (Some(mut x), Some(mut y)) => {
            let n = x.len().max(y.len());
            x.resize(n, 0);
            y.resize(n, 0);
            x > y || (pre && x == y)
        }
        _ => false,
    }
}

#[cfg(test)]
mod release_tests {
    use super::*;

    #[test]
    fn notes_and_versions() {
        let n = release_notes("1.18.0").unwrap();
        assert!(n.starts_with("### Feat"), "{n}");
        assert!(!n.contains("1.17.0"));
        assert!(release_notes("0.0.0").is_none());
        assert!(newer_version("1.19.0", "1.18.0"));
        assert!(newer_version("1.18.1", "1.18"));
        assert!(!newer_version("1.18.0", "1.18.0"));
        assert!(!newer_version("1.18.0rc1", "1.0"));
        assert!(newer_version("2.0.0", "2.0.0-rc.1"));
        assert!(!newer_version("1.18.0", "2.0.0-rc.1"));
        assert!(release_notes(env!("CARGO_PKG_VERSION")).is_some(), "CHANGELOG.md has no section for this version");
    }
}
