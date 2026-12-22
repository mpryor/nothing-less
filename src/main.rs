mod actions;
mod agents;
mod aggregate;
mod app;
mod batch;
mod buffer;
mod cli;
mod config;
mod control;
mod control_methods;
mod control_server;
mod dec;
mod delimiter;
mod difflib;
mod examples;
mod exmode;
mod expr;
mod help;
mod ingest;
mod input;
mod jsonrow;
mod joined;
mod keymap;
mod layout;
mod limit;
mod logformats;
mod markup;
mod memory;
mod output;
mod pattern;
mod prompt;
mod procutil;
mod prof;
mod pyfmt;
mod screens;
mod pyjson;
mod recipe;
mod scan;
mod sessions;
mod sortkeys;
mod stats;
mod statusbar;
mod store;
mod suggest;
mod textual;
mod timebucket;
mod timefmt;
mod types;
mod ui;
mod wrappers;
#[cfg(test)]
mod detect_tests;
#[cfg(test)]
mod golden;
#[cfg(test)]
mod live_tests;
#[cfg(test)]
mod perf_tests;
/// The MCP bridge, so a test can run it against a live app.
#[cfg(test)]
#[allow(dead_code)]
#[path = "bin/nless-mcp.rs"]
mod mcp;
#[cfg(test)]
mod reconcile;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::io::IsTerminal;

use clap::Parser;

fn main() {
    // argparse's version action prints the bare version
    if std::env::args().skip(1).take_while(|a| a != "--").any(|a| a == "--version") {
        println!("{}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let args = cli::Args::parse();
    let opts = match cli::validate(args) {
        Ok(o) => o,
        Err((msg, to_stderr, code)) => {
            if to_stderr { eprintln!("{msg}") } else { println!("{msg}") }
            std::process::exit(code);
        }
    };
    if let Some(r) = opts.args.replay.clone() {
        let code = recipe::run_replay(&r, opts.args.filename.first().map(String::as_str), &opts.args.output_format);
        std::process::exit(code);
    }
    // Batch mode reads only the first file, and Python starts it before
    // looking at the others.
    let batch = opts.batch(std::io::stdout().is_terminal());
    // Python opens the files before anything else and exits on the first
    // that cannot be read.
    let skip = if batch { opts.filenames.len() } else { 0 };
    for f in opts.filename.iter().chain(&opts.filenames[..opts.filenames.len() - skip]) {
        if let Err(m) = check_readable(f) {
            eprintln!("nless: {m}");
            std::process::exit(1);
        }
    }
    if batch {
        // the limit is on what the TUI holds; batch output is of the whole input
        let flag = match (opts.args.max_lines.is_some_and(|n| n > 0), opts.args.max_memory.is_some_and(|n| n > 0)) {
            (true, _) => Some("--max-lines"),
            (_, true) => Some("--max-memory"),
            _ => None,
        };
        if let Some(flag) = flag {
            eprintln!("nless: {flag} is for the TUI; without it the whole input is read. For the last lines of a file: tail -n N file | nless ...");
            std::process::exit(1);
        }
        if let Err(batch::Fatal(m)) = batch::run(&opts) {
            eprintln!("{m}");
            std::process::exit(1);
        }
        return;
    }
    let stdout_tty = std::io::stdout().is_terminal();
    let fmt = opts.args.output_format.clone();
    let mut app = app::App::new(opts, !stdout_tty);
    app.open_initial();
    if app.opts.args.listen {
        app.start_control_server();
    }
    app.check_release_notes();
    // dev builds skip it, as dev installs do in Python
    if !app::demo() && !cfg!(debug_assertions) {
        app.check_for_update();
    }
    let result = run_tui(&mut app, stdout_tty);
    if let Err(e) = result {
        eprintln!("nless: {e}");
        std::process::exit(1);
    }
    // removes the control socket
    app.control_server = None;
    if app.pipe_out {
        if let Some(t) = app.cur_tab() {
            let (h, rows) = app.view_rows(t);
            let f = output::Format::from_name(&fmt);
            let mut out = std::io::BufWriter::new(std::io::stdout().lock());
            let _ = output::write(&mut out, &h, &rows, f);
        }
    }
}

fn run_tui(app: &mut app::App, stdout_tty: bool) -> std::io::Result<()> {
    use crossterm::{event, execute, terminal};
    use ratatui::backend::CrosstermBackend;
    terminal::enable_raw_mode()?;
    let out: Box<dyn std::io::Write> = if stdout_tty {
        Box::new(std::io::stdout())
    } else {
        Box::new(std::fs::OpenOptions::new().write(true).open("/dev/tty")?)
    };
    let mut term = ratatui::Terminal::new(CrosstermBackend::new(out))?;
    execute!(term.backend_mut(), terminal::EnterAlternateScreen, event::EnableMouseCapture, event::EnableBracketedPaste)?;
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = terminal::disable_raw_mode();
        let _ = execute!(std::io::stderr(), terminal::LeaveAlternateScreen, event::DisableMouseCapture, event::DisableBracketedPaste);
        prev(info);
    }));
    let r = app.run_loop(&mut term);
    let _ = execute!(term.backend_mut(), event::DisableBracketedPaste, event::DisableMouseCapture, terminal::LeaveAlternateScreen);
    let _ = terminal::disable_raw_mode();
    let _ = term.show_cursor();
    r
}

/// The `OSError` Python's `open()` would raise, as `str()` shows it.
fn check_readable(path: &str) -> Result<(), String> {
    let expanded = if let Some(rest) = path.strip_prefix("~/") {
        format!("{}/{rest}", std::env::var("HOME").unwrap_or_default())
    } else {
        path.to_string()
    };
    let err = |code: i32, msg: &str| Err(format!("[Errno {code}] {msg}: {}", batch::py_repr(path)));
    match std::fs::File::open(&expanded) {
        Ok(f) => {
            if f.metadata().is_ok_and(|m| m.is_dir()) {
                return err(21, "Is a directory");
            }
            Ok(())
        }
        Err(e) => {
            let code = e.raw_os_error().unwrap_or(0);
            let text = e.to_string();
            let msg = text.split(" (os error").next().unwrap_or(&text).to_string();
            err(code, &msg)
        }
    }
}
