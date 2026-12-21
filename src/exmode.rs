//! Ex mode (`:`), spec/ex-commands.md §1 and §4.

use std::sync::Arc;

use crate::actions::{self, set_sort, toggle_unique};
use crate::app::{App, Ask, Severity, commas};
use crate::buffer::{self, Derive, Filter};
use crate::suggest::{ColumnInfo, ExContext, ExModeProvider};
use crate::types::ColumnType;

const PLACEHOLDER: &str = "Ex command (s/, sort, filter, where, let, w, q, help, ...)";

const ALIASES: &[(&str, &str)] = &[
    ("sort", "sort"),
    ("mark", "mark"),
    ("marks", "marks"),
    ("delmark", "delmark"),
    ("delmarks", "delmark"),
    ("delmarks!", "delmarks!"),
    ("filter", "filter"),
    ("f", "filter"),
    ("exclude", "exclude"),
    ("e", "exclude"),
    ("where", "where"),
    ("recipe", "recipe"),
    ("let", "let"),
    ("add-column", "let"),
    ("addcol", "let"),
    ("agg", "agg"),
    ("aggregate", "agg"),
    ("bucket", "bucket"),
    ("w", "write"),
    ("write", "write"),
    ("o", "open"),
    ("open", "open"),
    ("q", "quit"),
    ("quit", "quit"),
    ("q!", "quit!"),
    ("quit!", "quit!"),
    ("delim", "delim"),
    ("delimiter", "delim"),
    ("header", "header"),
    ("noheader", "noheader"),
    ("set", "set"),
    ("limit", "limit"),
    ("drop", "drop"),
    ("pause", "pause"),
    ("resume", "resume"),
    ("disconnect", "disconnect"),
    ("memory", "memory"),
    ("mem", "memory"),
    ("prof", "prof"),
    ("profile", "prof"),
    ("audit", "audit"),
    ("help", "help"),
    ("clear", "clear"),
    ("reset", "clear"),
    ("cols", "cols"),
    ("columns", "cols"),
    ("type", "type"),
];

#[cfg(test)]
pub fn names() -> impl Iterator<Item = &'static str> {
    ALIASES.iter().map(|(a, _)| *a)
}

/// The name a command goes by, for one of its names.
pub fn canonical(name: &str) -> Option<&'static str> {
    ALIASES.iter().find(|(a, _)| *a == name).map(|(_, c)| *c)
}

fn context(app: &App) -> ExContext {
    let mut ctx = ExContext {
        theme_names: crate::config::all_themes().keys().cloned().collect(),
        keymap_names: crate::config::all_keymaps().keys().cloned().collect(),
        ..Default::default()
    };
    if let Some(t) = app.cur_tab() {
        ctx.marks = t.marks.iter().map(|(c, r)| (*c, *r)).collect();
        if let Some(b) = t.buf.as_ref() {
            let d = app.data_of(t);
            ctx.columns = b.columns.iter().map(|c| ColumnInfo { name: c.name.clone(), hidden: c.hidden }).collect();
            // a sample of the shown rows: enough for suggestions, cheap at 1M
            let n = b.len().min(2000);
            let vals: Vec<Vec<String>> =
                (0..b.columns.len()).map(|c| (0..n).map(|i| b.cell(d, i, c).into_owned()).collect()).collect();
            ctx.column_values = Some(Box::new(move |i| vals.get(i).cloned().unwrap_or_default()));
        }
    }
    ctx
}

pub fn open(app: &mut App) {
    if app.prompt.as_ref().is_some_and(|p| p.id == "exmode_input") {
        return;
    }
    open_with(app, "");
}

fn open_with(app: &mut App, value: &str) {
    app.select = None;
    let hist: Vec<String> = app.history.for_prompt("exmode_input").map(str::to_string).collect();
    let provider = ExModeProvider::new(Box::new(context(app)));
    let mut input = crate::prompt::Prompt::new(":", PLACEHOLDER, hist, Some(Box::new(provider)));
    if !value.is_empty() {
        input.set_value(format!(":{value}"));
        input.cursor = input.len();
    }
    app.prompt =
        Some(Ask { id: "exmode_input".into(), title: PLACEHOLDER.into(), ctx: None, save_history: true, input });
}

pub fn submit(app: &mut App, value: &str) {
    let text = value.trim();
    if text.is_empty() {
        return;
    }
    if !dispatch(app, text) {
        open_with(app, text);
    }
}

/// `:limit <N|size|off> [drop|pause|disconnect]`: keep only the newest N
/// lines of each input, or the newest that fit in that much memory, in
/// this run; with `pause`, stop reading there and drop none; with
/// `disconnect`, close the input there.
fn cmd_limit(app: &mut App, args: &str) -> bool {
    use crate::limit::{Asked, AtLimit, Limit, LimitFrom, MemoryLimit, parse_limit, split_at_limit};
    let (args, at) = split_at_limit(args);
    if let Some(at) = at
        && args.is_empty()
    {
        let before = app.lines_gone();
        app.set_at_limit(at);
        let none = if app.limit.is_none() && app.memory_limit.is_none() { " (no limit is set: :limit 100k, :limit 500mb)" } else { "" };
        let msg = match (at, app.lines_gone() - before) {
            (AtLimit::Pause, _) => format!("At a limit reading pauses and no line is dropped{none}"),
            (AtLimit::Close, _) => format!("At a limit the input is disconnected: its writer is let go, and the lines up to it are kept{none}"),
            (AtLimit::Drop, 0) => format!("At a limit the oldest lines go as new ones come{none}"),
            (AtLimit::Drop, n) => format!("At a limit the oldest lines go as new ones come; dropped {} older lines", commas(n)),
        };
        app.notify(msg, Severity::Info);
        return true;
    }
    if args.trim().is_empty() {
        let msg = match app.limits_said() {
            said if said.is_empty() => "No row limit. :limit N keeps only the newest N rows, :limit 500mb those that fit in 500 MB".to_string(),
            said => format!("{}\n:limit off takes it off", said.join("\n")),
        };
        app.notify(msg, Severity::Info);
        return true;
    }
    let before = app.lines_gone();
    let dropped = |app: &App| match app.lines_gone() - before {
        0 => String::new(),
        n => format!("; dropped {} older lines", commas(n)),
    };
    let asked = parse_limit(args);
    // (said before the limit is set: under `pause` no line goes for it)
    if let (Ok(_), Some(at)) = (&asked, at) {
        app.set_at_limit(at);
    }
    // (what is said in place of the lines that went, where none do)
    let holds = match app.at_limit {
        AtLimit::Drop => None,
        AtLimit::Pause => Some(("Reading pauses", "no line is dropped (:limit drop keeps the newest instead)")),
        AtLimit::Close => Some(("The input is disconnected", "the lines up to it are kept, and its writer is let go (:limit pause waits instead)")),
    };
    match asked {
        Err(e) => {
            app.notify(e, Severity::Error);
            false
        }
        Ok(Asked::Off) => {
            app.set_limit(None);
            app.set_memory_limit(None);
            app.notify("Limit off: every line is kept from now on", Severity::Info);
            true
        }
        Ok(Asked::Lines(n)) => {
            app.set_limit(Some(Limit { lines: n, from: LimitFrom::Command }));
            if let Some((what, then)) = holds {
                app.notify(format!("{what} at {} lines of each input: {then}", commas(n)), Severity::Info);
            } else {
                app.notify(format!("Keeping the newest {} lines of each input{}", commas(n), dropped(app)), Severity::Info);
            }
            true
        }
        Ok(Asked::Memory(bytes)) => {
            app.set_memory_limit(Some(MemoryLimit::new(bytes, LimitFrom::Command)));
            if !app.hold_to_memory_now() {
                app.set_memory_limit(None);
                app.notify(NO_READING, Severity::Error);
                return false;
            }
            let size = crate::memory::size(bytes);
            if let Some((what, then)) = holds {
                app.notify(format!("{what} when nless holds about {size}: {then}"), Severity::Info);
            } else {
                app.notify(format!("Keeping nless to about {size}: the oldest lines go as new ones come{}", dropped(app)), Severity::Info);
            }
            true
        }
    }
}

const NO_READING: &str = "The memory nless holds cannot be read on this system: give a number of lines (:limit 100k)";

/// `:set max-memory <size|off>`: a limit on the memory, saved for the runs
/// to come.
fn save_max_memory(app: &mut App, value: &str) -> bool {
    use crate::limit::{LimitFrom, MemoryLimit, parse_memory};
    match parse_memory(value) {
        Err(e) => {
            app.notify(e, Severity::Error);
            false
        }
        Ok(bytes) => {
            // (kept in megabytes: a number a person can read in the file)
            let mb = bytes.map_or(0, |b| ((b >> 20) as usize).max(1));
            app.set_memory_limit((mb > 0).then(|| MemoryLimit::new((mb as u64) << 20, LimitFrom::Setting)));
            if !app.hold_to_memory_now() {
                app.set_memory_limit(None);
                app.notify(NO_READING, Severity::Error);
                return false;
            }
            app.config.max_memory_mb = mb;
            let _ = app.config.save();
            app.notify(
                match mb {
                    0 => "Saved max_memory_mb: off".to_string(),
                    mb => format!("Saved max_memory_mb: nless is kept to about {}", crate::memory::size((mb as u64) << 20)),
                },
                Severity::Info,
            );
            true
        }
    }
}

/// `:set at-limit <drop|pause|disconnect>`: what is done at a limit,
/// saved for the runs to come.
fn save_at_limit(app: &mut App, value: &str) -> bool {
    use crate::limit::AtLimit;
    let Some(at) = AtLimit::parse(value) else {
        app.notify(format!("Not a way to keep a limit: {} (drop: the oldest lines go; pause: reading waits; disconnect: the input is closed)", value.trim()), Severity::Error);
        return false;
    };
    app.set_at_limit(at);
    // (`drop` is how it is with nothing saved)
    app.config.at_limit = if at.holds() { at.name().to_string() } else { String::new() };
    let _ = app.config.save();
    app.notify(
        match at {
            AtLimit::Pause => "Saved at_limit: reading pauses at a limit and no line is dropped",
            AtLimit::Close => "Saved at_limit: the input is disconnected at a limit, and the lines up to it are kept",
            AtLimit::Drop => "Saved at_limit: the oldest lines go at a limit",
        },
        Severity::Info,
    );
    true
}

/// `:set max-lines <N|off>`: the same, saved for the runs to come.
fn save_max_lines(app: &mut App, value: &str) -> bool {
    use crate::limit::{Limit, LimitFrom, parse_lines};
    match parse_lines(value) {
        Err(e) => {
            app.notify(e, Severity::Error);
            false
        }
        Ok(n) => {
            app.config.max_lines = n.unwrap_or(0);
            let _ = app.config.save();
            app.set_limit(n.map(|lines| Limit { lines, from: LimitFrom::Setting }));
            app.notify(
                match n {
                    Some(n) => format!("Saved max_lines: the newest {} lines of each input are kept", commas(n)),
                    None => "Saved max_lines: off".to_string(),
                },
                Severity::Info,
            );
            true
        }
    }
}

/// Run one command; false keeps the prompt open.
fn dispatch(app: &mut App, text: &str) -> bool {
    if let Some(p) = text.strip_suffix('%') {
        if !p.is_empty() && p.bytes().all(|c| c.is_ascii_digit()) {
            let pct: u64 = p.parse().unwrap_or(0);
            let total = app.cur_tab().map_or(0, |t| t.rows());
            let row = banker_round(total as f64 * pct as f64 / 100.0).clamp(0, total.saturating_sub(1) as i64);
            goto(app, row as usize);
            return true;
        }
    }
    if text.bytes().all(|c| c.is_ascii_digit()) {
        let n: usize = text.parse().unwrap_or(usize::MAX);
        goto(app, n.saturating_sub(1));
        return true;
    }
    if is_substitution(text) {
        return match parse_substitution(text) {
            None => {
                app.notify("Invalid substitution. Use s/pattern/replacement/[gi]", Severity::Error);
                false
            }
            Some((re, repl, all)) => {
                apply_substitution(app, re, repl, all);
                true
            }
        };
    }
    let (cmd, args) = match text.split_once(char::is_whitespace) {
        Some((c, a)) => (c, a.trim_start()),
        None => (text, ""),
    };
    let Some(&(_, canon)) = ALIASES.iter().find(|(a, _)| *a == cmd) else {
        let m = crate::difflib::close_matches(cmd, ALIASES.iter().map(|a| a.0), 2, 0.6);
        let msg = if m.is_empty() {
            format!("Unknown command: {cmd}")
        } else {
            format!("Unknown command: {cmd}. Did you mean: {}?", m.join(", "))
        };
        app.notify(msg, Severity::Error);
        return false;
    };
    match canon {
        "sort" => cmd_sort(app, args),
        "filter" | "exclude" => cmd_filter(app, args, canon == "exclude"),
        "where" => cmd_where(app, args),
        "let" => cmd_let(app, args),
        "agg" => cmd_agg(app, args),
        "bucket" => cmd_bucket(app, args),
        "type" => cmd_type(app, args),
        "clear" => {
            app.in_place_as("Sorted", |t, _| {
                t.search = None;
                if let Some(b) = t.buf.as_mut() {
                    set_sort(b, None);
                    for (i, c) in b.columns.iter_mut().enumerate() {
                        if !c.is_metadata() || c.pinned {
                            c.hidden = false;
                        }
                        c.render = i;
                    }
                }
            });
            app.notify("Cleared sort, search, and column visibility", Severity::Info);
            true
        }
        "cols" => {
            if args.is_empty() {
                app.run("app.filter_columns");
            } else {
                actions::filter_columns(app, args);
            }
            true
        }
        "write" => {
            if args.is_empty() {
                app.run("app.write_to_file");
            } else if args == "-" {
                app.pipe_out = true;
                app.quit = true;
            } else {
                app.write_view(args, "");
            }
            true
        }
        "recipe" => {
            crate::recipe::export_command(app, args);
            true
        }
        "open" => {
            if args.is_empty() {
                app.run("app.open_file");
            } else {
                match std::fs::metadata(args) {
                    Err(e) => app.notify(e.to_string(), Severity::Error),
                    Ok(_) => {
                        let base = crate::app::basename(args);
                        app.open_source(crate::input::Source::File(args.into()), format!("📄 {base}"), &base);
                    }
                }
            }
            true
        }
        "quit" => {
            app.close_tab();
            true
        }
        "quit!" => {
            app.quit = true;
            true
        }
        "delim" => {
            if args.is_empty() {
                app.run("app.delimiter");
            } else {
                actions::do_switch(app, args);
            }
            true
        }
        "header" | "noheader" => {
            actions::set_header(app, cmd == "header");
            true
        }
        "set" => {
            let parts: Vec<&str> = args.splitn(2, char::is_whitespace).filter(|s| !s.is_empty()).collect();
            if parts.len() < 2 {
                app.notify("Usage: set theme <name> | set keymap <name> | set max-lines <N|off> | set max-memory <size|off> | set at-limit <drop|pause|disconnect>", Severity::Error);
                return true;
            }
            let val = parts[1].trim();
            match parts[0].to_lowercase().as_str() {
                "theme" => actions::apply_theme(app, val),
                "keymap" => actions::apply_keymap(app, val),
                "max-lines" | "max_lines" => return save_max_lines(app, val),
                "max-memory" | "max_memory" | "max_memory_mb" => return save_max_memory(app, val),
                "at-limit" | "at_limit" => return save_at_limit(app, val),
                s => app.notify(format!("Unknown setting: {s}"), Severity::Error),
            }
            true
        }
        "limit" => cmd_limit(app, args),
        "drop" => {
            let n = app.clear_rows();
            if n > 0 {
                app.notify(format!("Dropped {} lines; what arrives from now on is shown", commas(n)), Severity::Info);
            } else {
                app.notify("No rows to drop", Severity::Info);
            }
            true
        }
        "pause" | "resume" => {
            let pause = canon == "pause";
            if !pause && !app.is_paused() && app.full {
                app.notify("Reading waits at the limit: :limit <more>, :drop or :limit off reads on", Severity::Info);
            } else if pause == app.is_paused() {
                app.notify(if pause { "Reading is already paused (:resume reads on)" } else { "Reading is not paused" }, Severity::Info);
            } else if pause && !app.reading() {
                app.notify("Nothing is being read: every input has ended", Severity::Info);
            } else {
                app.set_paused(pause);
                app.notify(if pause { "Reading is paused; the input waits (:resume reads on)" } else { "Reading again" }, Severity::Info);
            }
            true
        }
        "disconnect" => {
            use crate::limit::Disconnected;
            let Some(s) = app.cur_tab().map(|t| app.input_stream(t.stream)) else { return true };
            if app.streams[s].own {
                app.notify("This tab has no input: nless writes it.  q closes it", Severity::Info);
                return true;
            }
            let did = app.disconnect(s, false);
            app.notify(
                match did {
                    Disconnected::Closed => "Disconnected: the input is closed and its writer let go.  What was read stays; nothing more is read",
                    Disconnected::Unfollowed => "The file is no longer followed.  What was read stays",
                    Disconnected::Ended => "Nothing to disconnect: the input has ended",
                },
                Severity::Info,
            );
            true
        }
        "memory" => {
            app.check_memory();
            let report = app.memory_report();
            app.notify_titled("Memory", report, Severity::Info, 20.0);
            true
        }
        "prof" => {
            match args.trim() {
                "" | "bars" => app.open_prof(false),
                "table" | "rows" => app.open_prof(true),
                other => app.notify(format!("Unknown: {other}. Use :prof, or :prof table for the readings as rows"), Severity::Error),
            }
            true
        }
        "audit" => {
            app.show_agent_log();
            true
        }
        "help" => {
            app.run("app.help");
            true
        }
        "mark" => {
            let l = args.trim().to_lowercase();
            let mut cs = l.chars();
            match (cs.next(), cs.next()) {
                (Some(c), None) if c.is_alphabetic() => {
                    if let Some(t) = app.cur_tab_mut() {
                        let r = t.row;
                        t.marks.insert(c, r);
                        app.notify(format!("mark '{c}' set"), Severity::Info);
                    } else {
                        app.notify("Could not set mark", Severity::Error);
                    }
                    true
                }
                _ => {
                    app.notify("Usage: :mark <a-z>", Severity::Error);
                    false
                }
            }
        }
        "delmark" => {
            let l = args.trim().to_lowercase();
            if l.is_empty() || !l.chars().all(char::is_alphabetic) {
                app.notify("Usage: :delmark <a-z> (e.g. :delmark a or :delmark abc)", Severity::Error);
                return false;
            }
            let mut gone = vec![];
            if let Some(t) = app.cur_tab_mut() {
                for c in l.chars() {
                    if t.marks.remove(&c).is_some() {
                        gone.push(c.to_string());
                    }
                }
            }
            if gone.is_empty() {
                app.notify("no matching marks found", Severity::Warning);
            } else {
                app.notify(format!("deleted mark(s): {}", gone.join(", ")), Severity::Info);
            }
            true
        }
        "delmarks!" => {
            let n = app.cur_tab_mut().map_or(0, |t| {
                let n = t.marks.len() + t.examples.len();
                t.marks.clear();
                t.examples.clear();
                n
            });
            if n == 0 {
                app.notify("No marks set", Severity::Info);
            } else {
                app.notify(format!("deleted all {n} mark(s)"), Severity::Info);
            }
            true
        }
        "marks" => {
            let mut m: Vec<(char, usize)> = app.cur_tab().map(|t| t.marks.iter().map(|(a, b)| (*a, *b)).collect()).unwrap_or_default();
            m.sort();
            let mut lines: Vec<String> = m.iter().map(|(c, r)| format!("  '{c}' → row {}", r + 1)).collect();
            if let Some((t, b)) = app.cur_tab().and_then(|t| Some((t, t.buf.as_ref()?))) {
                lines.extend(t.examples.iter().map(|e| {
                    let at = e.at(b, app.data_of(t)).map_or("not in this view".into(), |i| format!("row {}", i + 1));
                    format!("  ✦ → {at} {}", crate::markup::escape(&e.note)).trim_end().to_string()
                }));
            }
            if lines.is_empty() {
                app.notify("No marks set", Severity::Info);
            } else {
                app.notify(format!("Marks:\n{}", lines.join("\n")), Severity::Info);
            }
            true
        }
        _ => true,
    }
}

fn banker_round(x: f64) -> i64 {
    let r = x.round();
    if (x - x.trunc()).abs() == 0.5 && (r as i64) % 2 != 0 { (r - x.signum()) as i64 } else { r as i64 }
}

fn goto(app: &mut App, row: usize) {
    if let Some(t) = app.cur_tab_mut() {
        let n = t.rows();
        t.row = row.min(n.saturating_sub(1));
        t.tailing = false;
    }
}

/// `_split_col_args`
pub fn split_col_args(args: &str) -> (String, String) {
    if let Some(rest) = args.strip_prefix('"') {
        if let Some(end) = rest.find('"') {
            return (rest[..end].to_string(), rest[end + 1..].trim().to_string());
        }
    }
    match args.trim().split_once(char::is_whitespace) {
        Some((a, b)) => (a.to_string(), b.trim_start().to_string()),
        None => (args.trim().to_string(), String::new()),
    }
}

/// `_find_column`: case-insensitive over all columns.
fn find_column(app: &App, name: &str) -> Option<String> {
    let b = app.cur_tab()?.buf.as_ref()?;
    let l = name.to_lowercase();
    b.columns.iter().find(|c| c.name.to_lowercase() == l).map(|c| c.name.clone())
}

fn not_found(app: &mut App, name: &str) {
    let vis: Vec<String> = app
        .cur_tab()
        .and_then(|t| t.buf.as_ref())
        .map(|b| b.visible().iter().map(|&c| b.columns[c].name.clone()).collect())
        .unwrap_or_default();
    let m = crate::difflib::close_matches(name, vis.iter().map(String::as_str), 2, 0.6);
    let msg = if m.is_empty() {
        format!("Column not found: {name}")
    } else {
        format!("Column not found: {name}. Did you mean: {}?", m.join(", "))
    };
    app.notify(msg, Severity::Error);
}

fn cmd_sort(app: &mut App, args: &str) -> bool {
    if args.trim().is_empty() {
        app.notify("Usage: sort <column> [asc|desc]", Severity::Error);
        return false;
    }
    let (col, dir) = if args.starts_with('"') && args[1..].contains('"') {
        let (c, rest) = split_col_args(args);
        let r = rest.to_lowercase();
        (c, if r == "asc" || r == "desc" { Some(r) } else { None })
    } else {
        let words: Vec<&str> = args.split_whitespace().collect();
        let last = words.last().map(|w| w.to_lowercase()).unwrap_or_default();
        if words.len() >= 2 && (last == "asc" || last == "desc") {
            (words[..words.len() - 1].join(" "), Some(last))
        } else {
            (words.join(" "), None)
        }
    };
    let Some(name) = find_column(app, &col) else {
        not_found(app, &col);
        return false;
    };
    app.in_place_as("Sorted", |t, _| {
        if let Some(b) = t.buf.as_mut() {
            let next = match dir.as_deref() {
                Some(d) => Some((name.clone(), d == "desc")),
                None => match &b.sort {
                    Some((c, false)) if *c == name => Some((name.clone(), true)),
                    Some((c, true)) if *c == name => None,
                    _ => Some((name.clone(), false)),
                },
            };
            set_sort(b, next);
        }
    });
    true
}

fn cmd_filter(app: &mut App, args: &str, exclude: bool) -> bool {
    let (col, pat) = split_col_args(args);
    if col.is_empty() || pat.is_empty() {
        let w = if exclude { "exclude" } else { "filter" };
        app.notify(format!("Usage: {w} <column> <pattern>"), Severity::Error);
        return false;
    }
    let Some(name) = find_column(app, &col) else {
        not_found(app, &col);
        return false;
    };
    actions::perform_filter(app, &pat, Some(name), exclude);
    true
}

/// The view's column resolver (§2.4), with the checks the compiler can't
/// express done after compiling.
fn compile(app: &App, src: &str, condition: bool) -> Result<crate::expr::Expr, String> {
    let names: Vec<String> = app
        .cur_tab()
        .and_then(|t| t.buf.as_ref())
        .map(|b| b.columns.iter().map(|c| c.name.clone()).collect())
        .unwrap_or_default();
    let mut sorted = names.clone();
    sorted.sort();
    let resolve = move |n: &str| -> Option<String> {
        if names.iter().any(|c| c == n) {
            return Some(n.to_string());
        }
        let l = n.to_lowercase();
        sorted.iter().find(|c| c.to_lowercase() == l).cloned()
    };
    let e = if condition {
        crate::expr::compile_condition(src, Some(&resolve))?
    } else {
        crate::expr::compile_expr(src, Some(&resolve))?
    };
    if let Some(b) = app.cur_tab().and_then(|t| t.buf.as_ref()) {
        for c in &e.columns {
            if let Some(i) = b.col_index(c) {
                let col = &b.columns[i];
                if crate::app::is_count(col) || col.name == buffer::SOURCE {
                    return Err(format!("'{c}' is added by nless and cannot be used in an expression"));
                }
                if crate::app::per_group(col) {
                    return Err(format!(
                        "'{c}' is worked out per group, after the rows have been filtered, and cannot be used in an expression"
                    ));
                }
            }
        }
    }
    Ok(e)
}

fn cmd_where(app: &mut App, args: &str) -> bool {
    let src = args.trim();
    if src.is_empty() {
        app.notify("Usage: where <condition>, e.g. where latency > 500 && status != 200", Severity::Error);
        return false;
    }
    let e = match compile(app, src, true) {
        Ok(e) => e,
        Err(e) => {
            app.notify(format!("where: {e}"), Severity::Error);
            return false;
        }
    };
    let ok = app.derive_tab(&format!("+w:{src}"), "Filtered", move |b, _| {
        b.filters.push(Filter::expr(e));
        Ok(())
    });
    if ok {
        warn_not_evaluated(app, &format!("where {src}"));
    }
    true
}

static LET_RE: std::sync::LazyLock<fancy_regex::Regex> = std::sync::LazyLock::new(|| {
    fancy_regex::Regex::new(r#"(?s)^\s*(?:`([^`]+)`|"([^"]+)"|([^\s=`"]+))\s*=(?![=~])\s*(\S.*)$"#).unwrap()
});

fn cmd_let(app: &mut App, args: &str) -> bool {
    let usage = "Usage: let <name> = <expression>, e.g. let seconds = latency / 1000";
    let Ok(Some(c)) = LET_RE.captures(args) else {
        app.notify(usage, Severity::Error);
        return false;
    };
    let name = c.get(1).or(c.get(2)).or(c.get(3)).map_or("", |m| m.as_str()).to_string();
    let src = c.get(4).map_or("", |m| m.as_str()).to_string();
    if name.trim().is_empty() {
        app.notify("let: the new column needs a name", Severity::Error);
        return false;
    }
    if find_column(app, &name).is_some() {
        app.notify(format!("let: column '{name}' already exists"), Severity::Error);
        return false;
    }
    let e = match compile(app, &src, false) {
        Ok(e) => Arc::new(e),
        Err(e) => {
            app.notify(format!("let: {e}"), Severity::Error);
            return false;
        }
    };
    let n2 = name.clone();
    let ok = app.derive_tab(&format!("+c:{name}"), "Column added", move |b, _| {
        b.add_derived(&n2, Derive::Expr(e), buffer::FAR_RIGHT).map(|_| ())
    });
    if ok {
        warn_not_evaluated(app, &format!("let {name} = {src}"));
    }
    true
}

fn cmd_agg(app: &mut App, args: &str) -> bool {
    if args.trim().is_empty() {
        app.notify(
            "Usage: agg <function>(<column>), ... with sum, avg, min, max or distinct, e.g. agg sum(amount), avg(amount)",
            Severity::Error,
        );
        return false;
    }
    let mut aggs = vec![];
    for part in crate::aggregate::split_aggregates(args) {
        match crate::aggregate::parse_aggregate(&part) {
            Ok(a) => {
                if aggs.contains(&a) {
                    app.notify("agg: the same aggregate is listed twice", Severity::Error);
                    return false;
                }
                aggs.push(a)
            }
            Err(e) => {
                app.notify(format!("agg: {e}"), Severity::Error);
                return false;
            }
        }
    }
    // check against the view before opening a tab
    if let Some(b) = app.cur_tab().and_then(|t| t.buf.as_ref()) {
        let mut probe = b.clone();
        for a in &aggs {
            if let Err(e) = check_aggregate(&probe, a) {
                app.notify(format!("agg: {e}"), Severity::Error);
                return false;
            }
            let _ = probe.add_aggregate(a.clone());
        }
    }
    let names: Vec<String> = aggs.iter().map(|a| a.name()).collect();
    if app.derive_tab(&format!("+a:{}", names.join(",")), "Aggregated", move |b, _| {
        for a in aggs {
            b.add_aggregate(a)?;
        }
        Ok(())
    }) {
        let msgs = app.cur_tab().and_then(|t| t.buf.as_ref()).map(|b| b.aggregate_left_out()).unwrap_or_default();
        if !msgs.is_empty() {
            app.notify_titled(
                "Aggregates",
                format!("{}\nPress = for the full row accounting.", msgs.join("\n")),
                Severity::Warning,
                15.0,
            );
        }
    }
    true
}

fn check_aggregate(b: &buffer::Buffer, a: &crate::aggregate::Aggregate) -> Result<(), String> {
    let name = a.name();
    if b.unique.is_empty() {
        return Err(format!("{name} needs groups: group the view by a column first"));
    }
    let Some(i) = b.col_index(&a.column) else {
        return Err(format!("{name}: no column '{}'", a.column));
    };
    if b.columns[i].is_metadata() {
        return Err(format!("{name}: '{}' is a column nless adds, not one of the data", a.column));
    }
    if b.col_index(&name).is_some() {
        return Err(format!("{name} is already shown"));
    }
    Ok(())
}

fn cmd_bucket(app: &mut App, args: &str) -> bool {
    let usage = "Usage: bucket <column> <size>, e.g. bucket time 5m";
    let (col, size) = if args.starts_with('"') {
        split_col_args(args)
    } else {
        match args.rsplit_once(' ') {
            Some((c, s)) => (c.trim().to_string(), s.trim().to_string()),
            None => (String::new(), args.trim().to_string()),
        }
    };
    if col.is_empty() || size.is_empty() {
        app.notify(usage, Severity::Error);
        return false;
    }
    let Some(name) = find_column(app, &col) else {
        not_found(app, &col);
        return false;
    };
    let window = match crate::timebucket::parse_window(&size) {
        Ok(w) => crate::timebucket::format_window(w),
        Err(e) => {
            app.notify(format!("bucket: {e}"), Severity::Error);
            return false;
        }
    };
    if let Some(b) = app.cur_tab().and_then(|t| t.buf.as_ref()) {
        if let Some(i) = b.col_index(&name) {
            if crate::app::per_group(&b.columns[i]) {
                app.notify(format!("bucket: '{name}' is worked out per group"), Severity::Error);
                return false;
            }
        }
    }
    let new = format!("{name}_{window}");
    if find_column(app, &new).is_some() {
        app.notify(format!("bucket: column '{new}' already exists"), Severity::Error);
        return false;
    }
    let simple = name.chars().next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.');
    let r = if simple { name.clone() } else { format!("`{name}`") };
    let src = format!("bucket({r}, '{window}')");
    let e = match compile(app, &src, false) {
        Ok(e) => Arc::new(e),
        Err(e) => {
            app.notify(format!("bucket: {e}"), Severity::Error);
            return false;
        }
    };
    let n2 = new.clone();
    let ok = app.derive_tab(&format!("+b:{new}"), "Grouped into time buckets", move |b, _| {
        b.add_derived(&n2, Derive::Expr(e), buffer::FAR_RIGHT)?;
        toggle_unique(b, &n2);
        set_sort(b, Some((n2.clone(), false)));
        Ok(())
    });
    if ok {
        warn_not_evaluated(app, &format!("bucket {col} {size}"));
    }
    true
}

fn cmd_type(app: &mut App, args: &str) -> bool {
    let usage = "Usage: type <column> <numeric|date|string|auto>";
    let (col, ty) = split_col_args(args);
    if col.is_empty() {
        app.notify(usage, Severity::Error);
        return false;
    }
    let Some(name) = find_column(app, &col) else {
        not_found(app, &col);
        return false;
    };
    let (over, label) = match ty.to_lowercase().as_str() {
        "numeric" => (Some(ColumnType::Numeric), "numeric"),
        "date" | "datetime" => (Some(ColumnType::Datetime), "datetime"),
        "string" => (Some(ColumnType::String), "string"),
        "auto" => (None, "auto"),
        _ => {
            app.notify("Type must be: numeric, date, string, or auto", Severity::Error);
            return false;
        }
    };
    // Python rebuilds only when the view is sorted by this column
    let sorted = app.cur_tab().and_then(|t| t.buf.as_ref()).is_some_and(|b| b.sort.as_ref().is_some_and(|(c, _)| *c == name));
    app.in_place_as(if sorted { "Sorted" } else { "" }, |t, _| {
        if let Some(b) = t.buf.as_mut() {
            if let Some(i) = b.col_index(&name) {
                b.columns[i].type_override = over;
                b.columns[i].invalidate();
            }
        }
    });
    app.notify(format!("Column '{name}' type set to {label}"), Severity::Info);
    true
}

/// `_warn_not_evaluated`: after where/let/bucket, say which expressions
/// could not be evaluated for some rows.
fn warn_not_evaluated(app: &mut App, _detail: &str) {
    let msgs = app.cur_tab().and_then(|t| {
        let b = t.buf.as_ref()?;
        Some(crate::stats::expression_warnings(b, app.data_of(t)))
    });
    if let Some(m) = msgs.filter(|m| !m.is_empty()) {
        app.notify_titled(
            "Expression",
            format!("{}\nPress = for the full row accounting.", m.join("\n")),
            Severity::Warning,
            15.0,
        );
    }
}

// ------------------------------------------------------------ substitute

pub fn is_substitution(t: &str) -> bool {
    let mut c = t.chars();
    t.chars().count() >= 4
        && c.next() == Some('s')
        && c.next().is_some_and(|s| !s.is_alphanumeric() && !s.is_whitespace())
}

pub fn parse_substitution(t: &str) -> Option<(fancy_regex::Regex, String, bool)> {
    let mut chars = t.chars();
    chars.next();
    let sep = chars.next()?;
    let mut parts = vec![String::new()];
    let rest: Vec<char> = chars.collect();
    let mut i = 0;
    while i < rest.len() {
        let c = rest[i];
        if c == '\\' && rest.get(i + 1) == Some(&sep) {
            parts.last_mut().unwrap().push(sep);
            i += 2;
            continue;
        }
        if c == sep {
            parts.push(String::new());
        } else {
            parts.last_mut().unwrap().push(c);
        }
        i += 1;
    }
    if parts.len() < 2 || parts[0].is_empty() {
        return None;
    }
    let flags = parts.get(2).cloned().unwrap_or_default();
    let ci = flags.contains('i');
    let pat = crate::delimiter::py_regex(&parts[0]);
    let re = fancy_regex::Regex::new(&if ci { format!("(?i){pat}") } else { pat.to_string() }).ok()?;
    Some((re, parts[1].clone(), flags.contains('g')))
}

fn apply_substitution(app: &mut App, re: fancy_regex::Regex, repl: String, all: bool) {
    let target = if all { None } else { actions::cursor_name(app) };
    if !all && target.is_none() {
        app.notify("No column selected", Severity::Error);
        return;
    }
    let name = match &target {
        Some(c) => format!("s/{c}"),
        None => "s:*".into(),
    };
    let re = Arc::new(re);
    app.derive_tab(&name, "Substituted", move |b, _| {
        let vis = b.visible();
        for (i, c) in b.columns.iter_mut().enumerate() {
            let hit = match &target {
                Some(t) => c.name == *t,
                None => vis.contains(&i) && !c.is_computed(),
            };
            if hit {
                c.substitution = Some((re.clone(), repl.clone()));
                c.invalidate();
            }
        }
        Ok(())
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn substitution_parsing() {
        assert!(is_substitution("s/foo/bar/"));
        assert!(is_substitution("s|foo|bar|"));
        assert!(!is_substitution("sort col"));
        assert!(!is_substitution("s foo"));
        assert!(!is_substitution("s/"));
        let (re, r, g) = parse_substitution("s/a\\/b/c/").unwrap();
        assert_eq!(re.as_str(), "a/b");
        assert_eq!(r, "c");
        assert!(!g);
        let (_, _, g) = parse_substitution("s/foo/bar/ig").unwrap();
        assert!(g);
        assert!(parse_substitution("s//bar/").is_none());
        assert!(parse_substitution("s/[invalid/bar/").is_none());
        assert_eq!(parse_substitution("s/foo/bar").unwrap().1, "bar");
    }
    #[test]
    fn col_args() {
        assert_eq!(split_col_args("\"multi word\" asc"), ("multi word".into(), "asc".into()));
        assert_eq!(split_col_args("col asc"), ("col".into(), "asc".into()));
        assert_eq!(split_col_args("col"), ("col".into(), "".into()));
        assert_eq!(split_col_args("\"unclosed asc"), ("\"unclosed".into(), "asc".into()));
    }
    #[test]
    fn rounding() {
        assert_eq!(banker_round(2.5), 2);
        assert_eq!(banker_round(3.5), 4);
        assert_eq!(banker_round(2.4), 2);
    }
}
