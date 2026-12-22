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
    /// Delimiter to use for splitting fields: a string, `\t`, `space`, `space+`, `json`, `kv`, `raw`, or a regex with named groups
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
    /// Keep only the newest N lines of each input, for streams that do not
    /// end (0: no limit in this run, whatever is saved)
    #[arg(long = "max-lines", value_name = "N", value_parser = crate::limit::lines_flag)]
    pub max_lines: Option<usize>,
    /// Keep nless to about this much memory (500mb, 2gb): the oldest lines
    /// go as new ones come (0: no limit in this run, whatever is saved)
    #[arg(long = "max-memory", value_name = "SIZE", value_parser = crate::limit::memory_flag)]
    pub max_memory: Option<u64>,
    /// What is done at a limit: drop the oldest lines (as it is with no
    /// word said), pause reading, so that no line is dropped, or
    /// disconnect: close the input and keep what was read up to there
    #[arg(long = "at-limit", value_name = "drop|pause|disconnect", value_parser = crate::limit::at_limit_flag)]
    pub at_limit: Option<crate::limit::AtLimit>,
    /// The first line names the columns, whatever it looks like
    #[arg(long, conflicts_with = "no_header")]
    pub header: bool,
    /// The first line is a row: the columns are numbered col1, col2, ...
    #[arg(long = "no-header")]
    pub no_header: bool,
    /// Skip the TUI — apply transforms and write to stdout
    #[arg(long = "no-tui")]
    pub no_tui: bool,
    /// Of an output that holds several tables (kubectl get all), read the
    /// Nth: with --no-tui the one written, in the TUI the buffer shown first
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u32).range(1..))]
    pub table: Option<u32>,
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
    /// What `--header` or `--no-header` said of the first line; `None`
    /// leaves it to be found.
    pub header: Option<bool>,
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
    let header = if args.header { Some(true) } else { args.no_header.then_some(false) };
    Ok(Options { args, filters, unique_keys, sort_by, delimiter, header, filename, filenames, merge })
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reconcile::options;

    fn refused(args: &[&str]) -> (String, bool, i32) {
        validate(Args::parse_from(std::iter::once("nless").chain(args.iter().copied()))).err().expect("refused")
    }

    #[test]
    fn nothing_given() {
        let o = options(&[]);
        assert!(o.filters.is_empty() && o.unique_keys.is_empty() && o.filenames.is_empty());
        assert!(o.delimiter.is_none() && o.sort_by.is_none() && o.filename.is_none());
        let a = &o.args;
        assert!(a.theme.is_none() && a.keymap.is_none() && a.time_window.is_none() && a.columns.is_none() && a.format_timestamp.is_none());
        assert!(!a.tail && !a.tui && !a.no_tui);
        assert_eq!(a.output_format, "csv");
    }

    #[test]
    fn short_and_long_flags_agree() {
        type Get = fn(&Options) -> Option<String>;
        let cases: &[(&str, &str, &str, Get)] = &[
            ("-d", "--delimiter", ",", |o| o.delimiter.clone()),
            ("-d", "--delimiter", "\t", |o| o.delimiter.clone()),
            ("-t", "--theme", "nord", |o| o.args.theme.clone()),
            ("-k", "--keymap", "emacs", |o| o.args.keymap.clone()),
            ("-w", "--time-window", "5m+", |o| o.args.time_window.clone()),
            ("-c", "--columns", "name|status", |o| o.args.columns.clone()),
            ("-F", "--format-timestamp", "ts -> epoch", |o| o.args.format_timestamp.clone()),
            ("-o", "--output-format", "tsv", |o| Some(o.args.output_format.clone())),
            ("-o", "--output-format", "json", |o| Some(o.args.output_format.clone())),
            ("-o", "--output-format", "raw", |o| Some(o.args.output_format.clone())),
            ("-o", "--output-format", "markdown", |o| Some(o.args.output_format.clone())),
            ("-o", "--output-format", "html", |o| Some(o.args.output_format.clone())),
        ];
        for (short, long, value, get) in cases {
            for flag in [short, long] {
                assert_eq!(get(&options(&[flag, value])).as_deref(), Some(*value), "{flag} {value}");
            }
        }
        assert!(options(&["--tail"]).args.tail && options(&["--tui"]).args.tui && options(&["--no-tui"]).args.no_tui);
        assert_eq!(
            [options(&[]).header, options(&["--header"]).header, options(&["--no-header"]).header],
            [None, Some(true), Some(false)]
        );
        assert_eq!(options(&["myfile.csv"]).filename.as_deref(), Some("myfile.csv"));
        // a set in Python, so in no order there; sorted here
        assert_eq!(options(&["-u", "name", "-u", "city"]).unique_keys, ["city", "name"]);
        assert_eq!(options(&["-s", "name=asc"]).sort_by, Some(("name".into(), false)));
        assert_eq!(options(&["--sort-by", "name=desc"]).sort_by, Some(("name".into(), true)));
    }

    #[test]
    fn filters() {
        // -f filters come first, wherever they stand
        let o = options(&["-x", "city=NYC", "-f", "name=Alice", "-x", "any=error", "-f", "any=x"]);
        let got: Vec<_> = o.filters.iter().map(|f| (f.column.as_deref(), f.pattern.as_str(), f.exclude)).collect();
        assert_eq!(got, [(Some("name"), "Alice", false), (None, "x", false), (Some("city"), "NYC", true), (None, "error", true)]);
    }

    #[test]
    fn what_does_not_parse_is_refused() {
        for (args, why) in [
            (["-f", "bad-filter-no-equals"], "Invalid filter format"),
            (["-x", "bad-filter-no-equals"], "Invalid exclude filter format"),
            (["-f", "a=("], "Invalid regex in filter"),
            (["-s", "bad_format"], "Invalid sort-by format"),
            (["-F", "no-arrow-here"], "Invalid --format-timestamp format"),
            (["-m", "one.csv"], "requires at least 2 files"),
        ] {
            let (msg, _, code) = refused(&args);
            assert!(msg.contains(why) && code != 0, "{args:?}: {msg} ({code})");
        }
        assert!(Args::try_parse_from(["nless", "-o", "xml"]).is_err());
    }
}
