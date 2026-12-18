//! Screen goldens: each case in tests/golden/tui.cases starts the app on a
//! file at 140x24, presses keys, and compares the screen's text (and the
//! toasts raised) with tests/golden/expected/tui/NAME.txt, which
//! scripts/gen_golden.py wrote from the Python original.
//!
//! A case named in tests/golden/divergences.txt is one where Python is
//! wrong: its file holds reviewed Rust output instead.  To (re)write such
//! files, run with `NLESS_GOLDEN_BLESS=name,name` (or `all`).  To run a
//! few cases, `NLESS_GOLDEN_ONLY=name,name`.

use crate::app::App;
use crossterm::event::{Event as TermEvent, KeyCode, KeyEvent, KeyModifiers};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

pub const SIZE: (u16, u16) = (140, 24);

pub fn golden_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests").join("golden")
}

/// `shlex.split` (POSIX mode).
pub fn shlex(s: &str) -> Vec<String> {
    let mut out = vec![];
    let mut cur = String::new();
    let mut have = false;
    let mut it = s.chars().peekable();
    while let Some(c) = it.next() {
        match c {
            '\'' => {
                have = true;
                for c in it.by_ref() {
                    if c == '\'' {
                        break;
                    }
                    cur.push(c);
                }
            }
            '"' => {
                have = true;
                while let Some(c) = it.next() {
                    match c {
                        '"' => break,
                        '\\' if matches!(it.peek(), Some('"' | '\\')) => cur.push(it.next().unwrap()),
                        c => cur.push(c),
                    }
                }
            }
            '\\' => {
                have = true;
                if let Some(c) = it.next() {
                    cur.push(c);
                }
            }
            c if c.is_whitespace() => {
                if have {
                    out.push(std::mem::take(&mut cur));
                    have = false;
                }
            }
            c => {
                have = true;
                cur.push(c);
            }
        }
    }
    if have {
        out.push(cur);
    }
    out
}

pub fn read_cases(file: &str) -> Vec<(String, Vec<String>)> {
    let text = std::fs::read_to_string(golden_dir().join(file)).unwrap();
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(|l| {
            let (n, rest) = l.split_once(':').unwrap();
            (n.trim().to_string(), shlex(rest))
        })
        .collect()
}

/// A key token as Textual names it (`enter`, `ctrl+d`, `plus`, `j`, ...).
pub fn key_event(tok: &str) -> KeyEvent {
    let (mods, base) = match tok.strip_prefix("ctrl+") {
        Some(b) => (KeyModifiers::CONTROL, b),
        None => (KeyModifiers::NONE, tok),
    };
    let code = match base {
        "enter" => KeyCode::Enter,
        "escape" => KeyCode::Esc,
        "tab" => KeyCode::Tab,
        "shift+tab" => KeyCode::BackTab,
        "backspace" => KeyCode::Backspace,
        "delete" => KeyCode::Delete,
        "up" => KeyCode::Up,
        "down" => KeyCode::Down,
        "left" => KeyCode::Left,
        "right" => KeyCode::Right,
        "home" => KeyCode::Home,
        "end" => KeyCode::End,
        "pageup" => KeyCode::PageUp,
        "pagedown" => KeyCode::PageDown,
        "space" => KeyCode::Char(' '),
        "plus" => KeyCode::Char('+'),
        "minus" => KeyCode::Char('-'),
        b if b.chars().count() == 1 => KeyCode::Char(b.chars().next().unwrap()),
        b => panic!("unknown key token {b:?}"),
    };
    let mods = if matches!(code, KeyCode::Char(c) if c.is_ascii_uppercase()) { mods | KeyModifiers::SHIFT } else { mods };
    KeyEvent::new(code, mods)
}

pub type Term = ratatui::Terminal<ratatui::backend::TestBackend>;

/// Bring every view up to date: read until the inputs are done, take in
/// what came, and draw (drawing is where views scroll to their cursor).
pub fn settle(app: &mut App, term: &mut Term) {
    let end = Instant::now() + Duration::from_secs(10);
    loop {
        app.pump();
        app.settle();
        if app.streams.iter().all(|s| s.done) || Instant::now() > end {
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    // a last pass for anything the final batch set off
    for _ in 0..3 {
        std::thread::sleep(Duration::from_millis(2));
        app.pump();
        app.settle();
    }
    app.ensure_widths();
    let (gi, ti) = (app.cur_group, app.groups.get(app.cur_group).map_or(0, |g| g.cur));
    if let Some(t) = app.groups.get_mut(gi).and_then(|g| g.tabs.get_mut(ti)) {
        while t.refresh_search(&app.streams[t.stream].data, false) {}
    }
    term.draw(|f| crate::ui::draw(f, app)).unwrap();
}

/// Take out what depends on the machine or on timing: the config dir, the
/// repo's path (with the padding after it), and the "Loaded N rows" flash,
/// which Python shows or not depending on how its threads raced.
/// gen_golden.py does the same to Python's screens.
fn normalize(line: &str, config: &str, inputs: &str) -> String {
    let mut l = line.replace(config, "<config>");
    if l.contains(inputs) {
        l = l.replace(inputs, "<inputs>").split_whitespace().collect::<Vec<_>>().join(" ");
    }
    if let Some(i) = l.find("✔ Loaded ").filter(|_| l.ends_with(" rows")) {
        l.truncate(i);
        let t = l.trim_end().trim_end_matches('|').trim_end().len();
        l.truncate(t);
    }
    l
}

/// The screen's text, rows right-trimmed, then the toasts raised (which
/// Python's composited screen leaves out).
fn screen_text(app: &mut App, term: &mut Term) -> String {
    use unicode_width::UnicodeWidthStr;
    let toasts = std::mem::take(&mut app.toasts);
    term.draw(|f| crate::ui::draw(f, app)).unwrap();
    let buf = term.backend().buffer().clone();
    let config = crate::config::config_dir().display().to_string();
    let inputs = std::env::current_dir().unwrap().display().to_string();
    let mut rows = vec![];
    for y in 0..SIZE.1 {
        let mut line = String::new();
        let mut x = 0;
        while x < SIZE.0 {
            let sym = buf[(x, y)].symbol();
            line.push_str(sym);
            x += sym.width().max(1) as u16;
        }
        rows.push(normalize(line.trim_end(), &config, &inputs));
    }
    let mut out = rows.join("\n").trim_end_matches('\n').to_string() + "\n--- toasts\n";
    for t in &toasts {
        out += &crate::markup::plain(&t.text).replace('\n', " ");
        out.push('\n');
    }
    app.toasts = toasts;
    out
}

fn run_case(toks: &[String]) -> String {
    use clap::Parser;
    let i = toks.iter().position(|t| t == "--").unwrap_or(toks.len());
    let (args, keys) = (&toks[..i], toks.get(i + 1..).unwrap_or(&[]));
    let argv = std::iter::once("nless".to_string()).chain(args.iter().cloned());
    let opts = crate::cli::validate(crate::cli::Args::parse_from(argv)).map_err(|e| e.0).unwrap();
    let mut app = App::new(opts, false);
    app.size = SIZE;
    let mut term = ratatui::Terminal::new(ratatui::backend::TestBackend::new(SIZE.0, SIZE.1)).unwrap();
    app.open_initial();
    settle(&mut app, &mut term);
    crate::sessions::startup(&mut app);
    for k in keys {
        match k.strip_prefix('=').filter(|t| !t.is_empty()) {
            Some(text) => {
                for c in text.chars() {
                    app.on_event(TermEvent::Key(key_event(&c.to_string())));
                }
            }
            None => app.on_event(TermEvent::Key(key_event(k))),
        }
        settle(&mut app, &mut term);
    }
    screen_text(&mut app, &mut term)
}

/// A fresh config dir for one case, as the generator gives Python.
pub fn fresh_config() -> tempfile::TempDir {
    let d = tempfile::tempdir().unwrap();
    std::fs::copy(golden_dir().join("config.json"), d.path().join("config.json")).unwrap();
    crate::config::TEST_CONFIG_DIR.with(|c| *c.borrow_mut() = Some(d.path().to_path_buf()));
    d
}

pub fn divergences() -> std::collections::HashSet<String> {
    std::fs::read_to_string(golden_dir().join("divergences.txt"))
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.trim().is_empty() && !l.starts_with('#'))
        .map(|l| l.split(':').next().unwrap().trim().to_string())
        .collect()
}

fn names_env(var: &str) -> Option<Vec<String>> {
    std::env::var(var).ok().map(|v| v.split(',').map(str::to_string).collect())
}

#[test]
fn tui_goldens() {
    // SAFETY: set before any case runs; every reader wants UTC
    unsafe { std::env::set_var("TZ", "UTC") };
    // Screens show the input's full path and wrap it, so read the inputs from
    // a short path, whatever the checkout's is.
    let inputs = golden_dir().join("inputs");
    let short = tempfile::tempdir_in("/tmp").unwrap();
    for f in std::fs::read_dir(&inputs).unwrap() {
        let f = f.unwrap();
        std::fs::copy(f.path(), short.path().join(f.file_name())).unwrap();
    }
    std::env::set_current_dir(short.path()).unwrap();
    let only = names_env("NLESS_GOLDEN_ONLY");
    let bless = names_env("NLESS_GOLDEN_BLESS");
    let div = divergences();
    let mut failed = vec![];
    let cases = read_cases("tui.cases");
    for (name, toks) in &cases {
        let out = std::env::temp_dir().join(format!("nless-golden-{name}.txt"));
        let _ = std::fs::remove_file(&out);
        if only.as_ref().is_some_and(|o| !o.contains(name)) {
            continue;
        }
        let _home = fresh_config();
        let got = run_case(toks);
        let path = golden_dir().join("expected").join("tui").join(format!("{name}.txt"));
        if bless.as_ref().is_some_and(|b| b.iter().any(|n| n == name || n == "all")) {
            assert!(div.contains(name), "{name}: bless only a case listed in divergences.txt");
            std::fs::write(&path, &got).unwrap();
            continue;
        }
        let want = std::fs::read_to_string(&path).unwrap_or_default();
        if got != want {
            std::fs::write(&out, &got).unwrap();
            failed.push(format!("{name}  (got {})", out.display()));
        }
    }
    std::env::set_current_dir(&inputs).unwrap();
    assert!(failed.is_empty(), "{} of {} screen goldens differ:\n  {}", failed.len(), cases.len(), failed.join("\n  "));
}
