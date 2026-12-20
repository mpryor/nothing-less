# Getting Started

## Dependencies

None. nless is a self-contained program for Linux and macOS, on x86-64 and ARM. pip, pipx and [Homebrew](https://brew.sh/) are only ways to download it.

## Installation

=== "pipx"

    ```bash
    pipx install nothing-less
    ```

=== "pip"

    ```bash
    pip install nothing-less
    ```

=== "brew"

    ```bash
    brew install mpryor/tap/nless
    ```

=== "source"

    ```bash
    git clone https://github.com/mpryor/nothing-less
    cargo install --locked --path nothing-less
    ```

## Usage

Pipe the output of a command to nless:

```bash
kubectl get pods -w | nless
```

Read a file directly:

```bash
nless data.csv
```

Redirect a file into nless:

```bash
nless < access.log
```

Once data is loaded, press `?` to view all keybindings.

## CLI Arguments

| Argument | Short | Description |
|----------|-------|-------------|
| `filename` | | File to read input from (defaults to stdin) |
| `--version` | | Show version and exit |
| `--delimiter` | `-d` | Delimiter to use for splitting fields |
| `--filters` | `-f` | Initial filter(s), format: `column=value` or `any=value`. Can be repeated. |
| `--exclude-filters` | `-x` | Initial exclude filter(s), same format as `-f`. Can be repeated. |
| `--unique` | `-u` | Initial unique key(s). Can be repeated. |
| `--sort-by` | `-s` | Column to sort by initially, format: `column=asc` or `column=desc` |
| `--theme` | `-t` | Color theme to use (e.g. `dracula`, `nord`, `monokai`) |
| `--keymap` | `-k` | Keymap preset to use (e.g. `vim`, `less`, `emacs`) |
| `--tail` | | Start in tail mode (cursor follows new data) |
| `--max-lines` | | Keep only the newest N lines of each input (`100000`, `100k`, `2m`), for a stream that never ends; the status bar counts the lines dropped. `0` turns a saved limit off for this run. See [Memory](keybindings.md#memory) |
| `--max-memory` | | Keep nless to about this much memory (`500mb`, `2gb`): the oldest lines are dropped as new ones come, as many as it takes. `0` turns a saved limit off for this run. See [Memory](keybindings.md#memory) |
| `--at-limit` | | What a full limit does: `drop` lets the oldest lines go (as it is without the flag), `pause` stops reading there and drops none, `disconnect` closes the input there, so that its writer is not left waiting. See [Memory](keybindings.md#memory) |
| `--time-window` | `-w` | Show only rows within a time window (e.g. `5m`, `1h`, `30s`). Append `+` for rolling (e.g. `5m+`). Prefix with column name to filter by parsed timestamps (e.g. `timestamp 5m`) |
| `--format-timestamp` | `-F` | Convert a timestamp column's format: `colname -> format` (e.g. `timestamp -> relative`, `ts -> epoch`, `ts -> UTC>US/Eastern %H:%M:%S`) |
| `--columns` | `-c` | Regex to filter visible columns on startup (e.g. `name\|status`) |
| `--raw` | | Start in raw pager mode (no delimiter parsing) |
| `--header` | | The first line names the columns, whatever it looks like |
| `--no-header` | | The first line is a row: the columns are numbered `col1`, `col2`, … |
| `--table` | | Of an output that holds several tables (`kubectl get all`), the one to read: the buffer shown first, or with `--no-tui` the table written. Counted from `1` |
| `--no-tui` | | Skip the TUI — apply transforms and write to stdout |
| `--tui` | | Force TUI mode even when stdout is piped with transforms |
| `--output-format` | `-o` | Output format for pipe/batch output: `csv` (default), `tsv`, `json`, `raw`, `markdown`, `html` |
| `--replay` | | Rebuild a view from a [recipe](keybindings.md#recipes) exported with `:recipe`, check it, and write the table to stdout. Takes the input file after it, `-` for stdin, or nothing to use the file the recipe was exported from |
| `--session` | `-S` | Load a saved session by name |
| `--merge` | `-m` | Merge multiple files into a single view with a `_source` column |

Column names given with `-f`, `-x`, `-u` and `-s` match whatever their case: `-u namespace` finds `NAMESPACE`. An exact match wins; a name that fits no column, or several that differ only in case, is reported.

### Examples

Start with a specific delimiter:

```bash
nless -d ',' data.txt
```

Pre-filter data on load:

```bash
nless -f 'status=Running' -f 'namespace=default' pods.txt
```

Exclude rows matching a pattern:

```bash
nless -x 'severity=DEBUG' app.log
```

Sort by a column on load:

```bash
nless -s 'timestamp=desc' events.csv
```

Pivot by unique keys:

```bash
nless -u 'namespace' -u 'status' pods.txt
```

Start in tail mode with a rolling time window:

```bash
kubectl get events -w | nless --tail -w '5m+'
```

Show only specific columns:

```bash
nless -c 'name|status|age' pods.txt
```

Convert timestamps to a different format:

```bash
nless --no-tui -F 'timestamp -> epoch' events.csv
cat events.csv | nless --no-tui -F 'timestamp -> relative' -o json
```

View a file in raw mode (no column parsing):

```bash
nless --raw /var/log/syslog
```

Combine options with piped input:

```bash
kubectl get pods -w | nless -d '  ' -f 'STATUS=Running' -s 'NAME=asc'
```

Use nless as a pipeline stage (batch mode):

```bash
nless data.csv --no-tui -f 'status=shipped' -s 'date=desc' -o tsv | wc -l
```

Interactive pipe — explore data, then pass it downstream on quit:

```bash
nless orders.csv | sort -t, -k2 | uniq
```

Force TUI mode when piping with transforms (overrides auto-batch):

```bash
cat data.csv | nless --tui -f 'status=shipped' | wc -l
```

Load a saved session:

```bash
nless -S my-session file.csv
```

Merge multiple files into one view:

```bash
nless file1.csv file2.csv -m
```
