mod actions;
mod aggregate;
mod app;
mod batch;
mod buffer;
mod cli;
mod config;
mod control;
mod control_server;
mod delimiter;
mod difflib;
mod exmode;
mod expr;
mod ingest;
mod input;
mod keymap;
mod logformats;
mod markup;
mod output;
mod prompt;
mod pyfmt;
mod pyjson;
mod recipe;
mod sessions;
mod stats;
mod statusbar;
mod store;
mod suggest;
mod timebucket;
mod timefmt;
mod types;
mod ui;

use std::io::IsTerminal;

use clap::Parser;

fn main() {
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
    if opts.batch(std::io::stdout().is_terminal()) {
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
    execute!(term.backend_mut(), terminal::EnterAlternateScreen, event::EnableMouseCapture)?;
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let _ = terminal::disable_raw_mode();
        let _ = execute!(std::io::stderr(), terminal::LeaveAlternateScreen, event::DisableMouseCapture);
        prev(info);
    }));
    let r = app.run_loop(&mut term);
    let _ = execute!(term.backend_mut(), event::DisableMouseCapture, terminal::LeaveAlternateScreen);
    let _ = terminal::disable_raw_mode();
    let _ = term.show_cursor();
    r
}
