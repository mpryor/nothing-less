mod aggregate;
mod batch;
mod buffer;
mod cli;
mod config;
mod delimiter;
mod expr;
mod ingest;
mod input;
mod logformats;
mod markup;
mod output;
mod prompt;
mod pyfmt;
mod store;
mod suggest;
mod timebucket;
mod timefmt;
mod types;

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
    if opts.batch(std::io::stdout().is_terminal()) {
        if let Err(batch::Fatal(m)) = batch::run(&opts) {
            eprintln!("{m}");
            std::process::exit(1);
        }
        return;
    }
    eprintln!("nless-rust: the TUI is not built yet; use --no-tui");
    std::process::exit(2);
}
