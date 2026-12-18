//! Command line, as nless/cli.py defines it (spec/config-cli.md §2).

use clap::Parser;
use fancy_regex::Regex;

#[derive(Parser, Debug, Clone)]
#[command(name = "nless", about = "nless - A terminal log viewer", version, infer_long_args = true)]
pub struct Args {
    /// File(s) to read. Multiple files open as separate groups (use -m to merge)
    pub filename: Vec<String>,
    /// Merge multiple files into a single view with a _source column
    #[arg(short = 'm', long)]
    pub merge: bool,
    /// Delimiter to use for splitting fields
    #[arg(short = 'd', long)]
    pub delimiter: Option<String>,
    /// Initial filter(s)
    #[arg(short = 'f', long = "filters")]
    pub filters: Vec<String>,
    /// Initial exclude filter(s) (same format as -f, excludes matching rows)
    #[arg(short = 'x', long = "exclude-filters")]
    pub exclude_filters: Vec<String>,
    /// Initial unique key(s)
    #[arg(short = 'u', long)]
    pub unique: Vec<String>,
    /// Column to sort by initially
    #[arg(short = 's', long = "sort-by")]
    pub sort_by: Option<String>,
    /// Color theme to use (e.g. dracula, nord, monokai)
    #[arg(short = 't', long)]
    pub theme: Option<String>,
    /// Keymap preset to use (e.g. vim, less, emacs)
    #[arg(short = 'k', long)]
    pub keymap: Option<String>,
    /// Start in tail mode (cursor follows new data)
    #[arg(long)]
    pub tail: bool,
    /// Show only rows within a time window (e.g. 5m, 1h, 30s). Append + for rolling (e.g. 5m+)
    #[arg(short = 'w', long = "time-window")]
    pub time_window: Option<String>,
    /// Regex to filter visible columns (e.g. 'name|status')
    #[arg(short = 'c', long)]
    pub columns: Option<String>,
    /// Start in raw pager mode (no delimiter parsing)
    #[arg(long)]
    pub raw: bool,
    /// Skip the TUI — apply transforms and write to stdout
    #[arg(long = "no-tui")]
    pub no_tui: bool,
    /// Force TUI mode even when stdout is piped with transforms
    #[arg(long)]
    pub tui: bool,
    /// Output format for pipe/batch output (default: csv)
    #[arg(short = 'o', long = "output-format", default_value = "csv",
          value_parser = ["csv", "tsv", "json", "raw", "markdown", "html"])]
    pub output_format: String,
    /// Load a saved session by name
    #[arg(short = 'S', long)]
    pub session: Option<String>,
    /// Convert a timestamp column's format: 'colname -> format' (e.g. 'timestamp -> relative', 'ts -> epoch', 'ts -> UTC>US/Eastern %H:%M:%S')
    #[arg(short = 'F', long = "format-timestamp")]
    pub format_timestamp: Option<String>,
    /// Open a local control socket so agents can drive this session (see nless-mcp)
    #[arg(long)]
    pub listen: bool,
    /// Rebuild a view from a recipe exported with :recipe, without the TUI, and write the table to stdout. Give the input file after it, '-' for stdin, or nothing to use the file the recipe was exported from
    #[arg(long, value_name = "RECIPE")]
    pub replay: Option<String>,
    /// Demo mode: show a caption overlay for each keybinding action
    #[arg(long)]
    pub demo: bool,
}

/// A row filter from the command line or the filter prompts.
#[derive(Debug, Clone)]
pub struct CliFilter {
    /// None: any column.
    pub column: Option<String>,
    pub pattern: String,
    pub exclude: bool,
}

/// The checked flags (`CliArgs` in Python).
#[derive(Debug, Clone)]
pub struct Options {
    pub args: Args,
    pub filters: Vec<CliFilter>,
    /// Python keeps these in a set: order is not kept and repeats collapse.
    pub unique_keys: Vec<String>,
    /// (column, descending)
    pub sort_by: Option<(String, bool)>,
    pub delimiter: Option<String>,
    pub filename: Option<String>,
    pub filenames: Vec<String>,
    pub merge: bool,
}

/// Check and convert the flags; Err is (message, to stderr, exit code).
pub fn validate(args: Args) -> Result<Options, (String, bool, i32)> {
    if let Some(f) = &args.format_timestamp {
        if !f.contains(" -> ") {
            return Err((format!("Invalid --format-timestamp format: {f}. Expected format is 'colname -> format' (e.g. 'timestamp -> relative')"), false, 1));
        }
    }
    let sort_by = match &args.sort_by {
        Some(s) => {
            let parts: Vec<&str> = s.split('=').collect();
            if parts.len() != 2 {
                return Err((format!("Invalid sort-by format: {s}. Expected format is column=asc|desc"), false, 1));
            }
            Some((parts[0].to_string(), parts[1].eq_ignore_ascii_case("desc")))
        }
        None => None,
    };
    let mut filters = vec![];
    for (list, exclude, label) in
        [(&args.filters, false, "filter"), (&args.exclude_filters, true, "exclude filter")]
    {
        for f in list {
            let parts: Vec<&str> = f.split('=').collect();
            if parts.len() != 2 {
                return Err((format!("Invalid {label} format: {f}. Expected format is column=value or any=value"), false, 1));
            }
            let pattern = parts[1].to_string();
            if let Err(e) = Regex::new(&format!("(?i){}", crate::delimiter::py_regex(&pattern))) {
                return Err((format!("Invalid regex in {label} {f}: {e}"), false, 1));
            }
            let column = if parts[0] == "any" { None } else { Some(parts[0].to_string()) };
            filters.push(CliFilter { column, pattern, exclude });
        }
    }
    let mut unique_keys = args.unique.clone();
    unique_keys.sort();
    unique_keys.dedup();
    let delimiter = if args.raw { Some("raw".to_string()) } else { args.delimiter.clone() };
    let (mut filename, mut filenames, mut merge) = (None, vec![], false);
    if args.merge {
        if args.filename.len() < 2 {
            return Err(("nless: --merge requires at least 2 files".into(), true, 1));
        }
        merge = true;
        filenames = args.filename.clone();
    } else if let Some((first, rest)) = args.filename.split_first() {
        filename = Some(first.clone());
        filenames = rest.to_vec();
    }
    Ok(Options { args, filters, unique_keys, sort_by, delimiter, filename, filenames, merge })
}

impl Options {
    /// Batch mode: `--no-tui`, or transforms with stdout piped (§2.3).
    pub fn batch(&self, stdout_tty: bool) -> bool {
        let has_transforms = !self.filters.is_empty()
            || !self.unique_keys.is_empty()
            || self.sort_by.is_some()
            || self.args.columns.is_some()
            || self.args.format_timestamp.is_some();
        self.args.no_tui || (!stdout_tty && has_transforms && !self.args.tui)
    }
}
