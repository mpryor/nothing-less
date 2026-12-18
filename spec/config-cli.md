# nless — Configuration, CLI, Themes, Sessions, Recipes and Log Formats

Compatibility spec for the Rust port. Source of truth: the Python package in
`/home/matt/projects/nothing-less/nless/` at commit `b003078` (branch
`spike/polars`, package version **1.18.0**). Every item cites `file:line`
relative to `nless/` (or repo root for `pyproject.toml`, `docs/`, `tests/`).

Conventions used below:

* **MUST** = observable behaviour a user or a file on disk depends on.
* "Python quirk" = behaviour that exists only because of a Python
  implementation detail; the port should copy it when it affects files on
  disk, and may choose otherwise when it does not (each is flagged).
* All JSON written by nless is UTF-8. Key order in written JSON is the
  dataclass field order given in the tables below (Python `dataclasses.asdict`
  preserves declaration order). Readers must not depend on key order.

---

## 0. File locations (summary)

All paths use `~` = `$HOME` (Python `os.path.expanduser`). nless does **not**
honour `XDG_CONFIG_HOME`; the directory is always `~/.config/nless/`.

| Path | Purpose | Written by | Source |
|---|---|---|---|
| `~/.config/nless/config.json` | user preferences + update-check cache | app (atomic) | config.py:8, 105-115 |
| `~/.config/nless/history.json` | input-prompt history | app on exit (non-atomic) | config.py:7, app.py:1525-1532 |
| `~/.config/nless/themes/*.json` | custom themes | user only | theme.py:310-345 |
| `~/.config/nless/keymaps/*.json` | custom keymaps | user only | keymap.py:81-124 |
| `~/.config/nless/sessions/*.json` | saved sessions | app (atomic) | session.py:24, 667-736 |
| `~/.config/nless/views/*.json` | saved views | app (atomic) | session.py:25, 667-736 |
| `~/.config/nless/log_formats.json` | custom log formats | app (non-atomic) + user | logformats.py:13, 633-688 |
| `$XDG_RUNTIME_DIR/nless/<pid>.sock`, else `<tmpdir>/nless-<uid>/<pid>.sock` | `--listen` control socket | app | control_server.py:56-66 |
| `<cwd>/<stem>.recipe.json` | default `:recipe` export path | app | recipe.py:371-373 |

Environment variables read: `COLUMNS`/`LINES` are **set** (not read) by the
CLI when stdout is piped (cli.py:283-288); `XDG_RUNTIME_DIR` (control socket);
`WAYLAND_DISPLAY` (clipboard error wording, buffer_actions.py:44,
recipepanel.py:376); `NLESS_COLUMNAR_BATCH_MIN_ROWS` (default `5000`) and
`NLESS_COLUMNAR_MIN_ROWS` (default `20000`) are internal perf tunables
(columnar.py:40-43).

---

## 1. Entry points & packaging

`pyproject.toml`:

* Distribution name `nothing-less`, version `1.18.0`, `requires-python >=3.13`.
* Console scripts (pyproject.toml ~28-30):
  * `nless = "nless.cli:main"`
  * `nless-mcp = "nless.mcp_bridge:main"` (MCP bridge; out of scope here, but
    it connects to the `--listen` socket).

### 1.1 Version (version.py)

* `get_version()` = installed distribution metadata version of
  `nothing-less`, or the literal string `"unknown"` if not installed
  (version.py:6-11). Printed by `--version`.
* `is_dev_install()` = a `pyproject.toml` exists in the parent of the package
  directory (version.py:14-24). Dev installs skip the PyPI update check.
* `fetch_latest_pypi_version()` = GET `https://pypi.org/pypi/nothing-less/json`,
  timeout 5 s, return `data["info"]["version"]`, `None` on any error
  (version.py:27-41).

---

## 2. Command line (cli.py)

Parser: `argparse.ArgumentParser(description="nless - A terminal log viewer")`
(cli.py:29). Standard argparse behaviour applies: `-h/--help`, long-option
prefix abbreviation (e.g. `--merg` == `--merge`; Python quirk, optional),
usage errors print to stderr and exit **2**, `--version` prints
`<version>` to stdout and exits 0.

### 2.1 Flags

| Flag(s) | Arg | Action / type | Default | Help text (verbatim) | cli.py |
|---|---|---|---|---|---|
| `filename` (positional) | `*` (0..n) | list of str | `[]` | `File(s) to read. Multiple files open as separate groups (use -m to merge)` | 30-34 |
| `--merge`, `-m` | — | store_true | `False` | `Merge multiple files into a single view with a _source column` | 35-41 |
| `--version` | — | action=version, `version=get_version()` | — | (argparse default) | 42 |
| `--delimiter`, `-d` | str | store | `None` | `Delimiter to use for splitting fields` | 43-45 |
| `--filters`, `-f` | str | append | `[]` | `Initial filter(s)` | 46-48 |
| `--exclude-filters`, `-x` | str | append | `[]` | `Initial exclude filter(s) (same format as -f, excludes matching rows)` | 49-55 |
| `--unique`, `-u` | str | append | `[]` | `Initial unique key(s)` | 56-58 |
| `--sort-by`, `-s` | str | store | `None` | `Column to sort by initially` | 59-61 |
| `--theme`, `-t` | str | store | `None` | `Color theme to use (e.g. dracula, nord, monokai)` | 62-67 |
| `--keymap`, `-k` | str | store | `None` | `Keymap preset to use (e.g. vim, less, emacs)` | 68-73 |
| `--tail` | — | store_true | `False` | `Start in tail mode (cursor follows new data)` | 74-79 |
| `--time-window`, `-w` | str | store | `None` | `Show only rows within a time window (e.g. 5m, 1h, 30s). Append + for rolling (e.g. 5m+)` | 80-85 |
| `--columns`, `-c` | str | store | `None` | `Regex to filter visible columns (e.g. 'name\|status')` | 86-91 |
| `--raw` | — | store_true | `False` | `Start in raw pager mode (no delimiter parsing)` | 92-97 |
| `--no-tui` | — | store_true | `False` | `Skip the TUI — apply transforms and write to stdout` | 98-103 |
| `--tui` | — | store_true | `False` | `Force TUI mode even when stdout is piped with transforms` | 104-109 |
| `--output-format`, `-o` | choice | `csv`,`tsv`,`json`,`raw`,`markdown`,`html` | `csv` | `Output format for pipe/batch output (default: csv)` | 110-116 |
| `--session`, `-S` | str | store | `None` | `Load a saved session by name` | 117-122 |
| `--format-timestamp`, `-F` | str | store | `None` | `Convert a timestamp column's format: 'colname -> format' (e.g. 'timestamp -> relative', 'ts -> epoch', 'ts -> UTC>US/Eastern %H:%M:%S')` | 123-128 |
| `--listen` | — | store_true | `False` | `Open a local control socket so agents can drive this session (see nless-mcp)` | 129-134 |
| `--replay` | `RECIPE` (metavar) | store | `None` | `Rebuild a view from a recipe exported with :recipe, without the TUI, and write the table to stdout. Give the input file after it, '-' for stdin, or nothing to use the file the recipe was exported from` | 135-144 |
| `--demo` | — | store_true | `False` | `Demo mode: show a caption overlay for each keybinding action` | 145-150 |

Note the help text for `-c` contains a literal `|` (`'name|status'`); it is
escaped above only for the markdown table.

An invalid `-o` value is an argparse usage error (exit 2) (tests/test_cli.py:215).

### 2.2 Validation & conversion into `CliArgs` (cli.py:152-241)

Order of checks, each fatal error prints to **stdout** with `print()` and
calls `sys.exit(1)` (exit code 1) unless stated:

1. **`-F`** (cli.py:154-159): if given and the string does not contain
   `" -> "` (space, hyphen, `>`, space):
   `Invalid --format-timestamp format: {value}. Expected format is 'colname -> format' (e.g. 'timestamp -> relative')` → exit 1.
2. **`-s`** (cli.py:161-165): `value.split("=")` must yield exactly 2 parts,
   else `Invalid sort-by format: {value}. Expected format is column=asc|desc`
   → exit 1. The string is kept verbatim in `CliArgs.sort_by`; the direction
   part is compared case-insensitively to `"desc"` later (anything else =
   ascending; batch.py:224).
3. **`-f`** (cli.py:167-182), for each value in order: `value.split("=")`
   must give exactly 2 parts (so a pattern can never contain `=`), else
   `Invalid filter format: {f}. Expected format is column=value or any=value`
   → exit 1. `column == "any"` → any-column filter (`column=None`). The value
   is compiled as a regex with **IGNORECASE** (`re.compile(value, re.IGNORECASE)`).
   Produces `Filter(column, pattern, exclude=False)`.
4. **`-x`** (cli.py:184-199): identical rules; error text
   `Invalid exclude filter format: {f}. Expected format is column=value or any=value`;
   `exclude=True`. Exclude filters are appended **after** all `-f` filters.
   An invalid regex in `-f`/`-x` raises an uncaught `re.error` (traceback,
   exit 1) — Python quirk; port should print an error and exit 1.
5. **`-u`**: `unique_keys = set(args.unique)` (cli.py:201) — a set: order is
   not preserved and duplicates collapse.
6. **delimiter** (cli.py:204): `"raw"` if `--raw`, else the `-d` value
   verbatim (may be `None`). (The `-d` string has the same meaning as the
   in-app delimiter prompt: `,` `\t` `space` `space+` `json` `raw`, any
   literal, or a regex with named groups — see the delimiter spec.)
7. **files** (cli.py:224-239):
   * `--merge` and ≥2 files → `merge=True`, `filenames=all`, `filename=None`.
   * `--merge` with <2 files → stderr `nless: --merge requires at least 2 files`, exit 1.
   * exactly 1 file → `filename=that`.
   * >1 files without `--merge` → `filename=first`, `filenames=rest`
     (each extra file opens as its own group).
8. All other flags copied straight through (`theme`, `keymap`, `tail`,
   `time_window`, `columns`, `raw`, `no_tui`, `tui`, `session`,
   `output_format`, `format_timestamp`, `demo`, `listen`, `replay`).

`CliArgs` (types.py:277-299) fields & defaults: `delimiter`, `filters`,
`unique_keys`, `sort_by` (required); `filename=None`, `theme=None`,
`keymap=None`, `tail=False`, `time_window=None`, `columns=None`, `raw=False`,
`no_tui=False`, `tui=False`, `session=None`, `merge=False`, `filenames=[]`,
`pipe_output=False` (computed: stdout is a pipe), `output_format="csv"`,
`format_timestamp=None`, `demo=False`, `listen=False`, `replay=None`.

### 2.3 Mode selection in `main()` (cli.py:244-418)

Evaluated in this order:

1. **Replay mode** (cli.py:247-259): if `--replay RECIPE` →
   `code = run_replay(RECIPE, filename, output_format, stdout, stderr)` and
   hard-exit with `code` (`os._exit`). The positional file (first only) is the
   replay input; `-` means stdin. See §9.
2. **Batch mode** (cli.py:261-271):
   `has_transforms = filters or unique_keys or sort_by or columns or format_timestamp`
   (note: `-x` filters are in `filters`; `--time-window` and `--tail` do
   **not** count).
   `batch = no_tui or (not stdout.isatty() and has_transforms and not tui)`.
   If batch → `run_batch(cli_args)` (§3) then exit 0.
3. **TUI with piped stdout** (cli.py:283-288, ~400-416): if stdout is not a
   TTY: read the terminal size from **stderr**'s fd and export it as env
   `COLUMNS`/`LINES`; `dup()` the real stdout fd for later; redirect
   `sys.stdout` to stderr so the TUI draws on the terminal; set
   `pipe_output=True` (status-bar `{pipe}` segment shows
   `⇥ Pipe (N rows) · Q to send`). On app exit, the **current buffer's visible
   table** (visible column labels, displayed rows, cells `str()`-ed) is written
   to the saved fd in `--output-format` (operations.py:183-196,
   `write_buffer_to_fd`); BrokenPipe ignored.
4. **Merge mode** (cli.py:295-356): if no `-d`: sample the first 15 lines of
   each file, `infer_delimiter` per file; if more than one distinct result,
   force `delimiter="raw"`. Group name `⏵ merged (N files)`. Each file's lines
   get a `_source` value = its basename. Raw mode expands tabs.
5. **Normal**: file errors `FileNotFoundError`/`IsADirectoryError`/
   `PermissionError` → stderr `nless: {exception text}`, exit 1
   (tests/test_cli.py:230-243). Extra files open as pending groups. No file
   and stdin is a TTY → start the app with `show_help=True` (getting-started
   screen, if `config.show_getting_started`). When stdin is a pipe, the TUI
   reopens `/dev/tty` as its keyboard input. Process exits with
   `os._exit(0)` at the end.

### 2.4 How the remaining flags are applied in the TUI

* `-t/-k`: resolved as `cli or config.theme/config.keymap`, unknown name →
  `default`/`vim` (theme.py:355-361, keymap.py:134-140). CLI values are
  **not** persisted to config (app.py:1636-1704).
* `-w` (buffer_timewindow.py:19-36, 38-90): value `strip()`ped;
  `""`/`0`/`off`/`clear`/`none` clear the window. Optional
  `"<datetime column> <duration>"` form (column must be a DATETIME-typed
  column, split on last whitespace). Trailing `+` = rolling. Duration parser:
  a plain float = **minutes**; otherwise sum of all matches of
  `(\d+(?:\.\d+)?)\s*([dhms])` (case-insensitive) with d=86400, h=3600,
  m=60, s=1; total must be >0, else error notification
  `Invalid duration. Use e.g. 5m, 1h, 30s, 2h30m (+ for rolling). Prefix with column name to filter by column: timestamp 5m`.
* Status-bar display of a window (app.py:1278-1301): `off` when falsy; else
  `Nd`, `Nh`, `Nm` parts concatenated, seconds shown only if no larger unit;
  suffix ` (rolling)` when rolling.
* `-c`: `re.compile(value, re.IGNORECASE)`, a column is visible iff
  `regex.search(name)` (batch.py:263-266; TUI equivalent).
* `--tail`: start with cursor following new rows.
* `-S name`: after a 0.3 s delay, load the session by exact name; if absent
  notify `Session '{name}' not found` (severity error) (app.py:1636-1704).

---

## 3. Batch mode (`--no-tui` or piped stdout + transforms) (batch.py)

`run_batch` (batch.py:60-69): sets `SIGPIPE` to default (so `| head` kills
silently); a `BrokenPipeError` closes stderr and returns.

`_run_batch_inner` (batch.py:72-272), exact pipeline:

1. Read all lines from `filename` or stdin (`readlines`, keeping newlines). A
   leading BOM (`\ufeff`) is removed from line 1 (batch.py:34-44). No lines →
   output nothing.
2. If `-o raw` **or** `--raw`: echo every input line, adding `\n` if missing.
   Done. (Transforms are **not** applied in raw output.)
3. Delimiter = `-d` or `infer_delimiter(first 20 lines rstripped of \r\n)`.
   If `None` or `"raw"` → echo lines as in step 2.
4. `json` delimiter: skip blank lines; header = keys of the **first** JSON
   object (`json.loads(...).keys()`), each line split with `split_line`.
5. Other delimiters: on the first-20-line sample run
   `detect_space_splitting_strategy` (str delimiters only) →
   `(column_positions, max_fields)`. Header index = `find_preamble_end(sample)`
   if positions else `find_header_index(sample, delim, max_fields)`. Header
   split by positions / aligned-row splitter (for `" "` and `"  "` with
   max_fields; cells `.replace("\t","  ").strip()`) / `split_line`. Column
   objects built like the TUI (`ColumnMixin._make_columns`, which de-dups
   names).
6. Each following line: skip if blank after strip; split; a line is a row only
   if it splits into exactly `len(columns)` cells (csv errors → left out).
   If any were left out, stderr:
   `nless: {n} line{s} left out: not {k} column{s} like the header (first: line {L})`
   where `s` is `"s"` unless the count is 1, and `L` is the 1-based input line
   number of the first left-out line.
7. Column-name resolution for `-f/-x/-u/-s` (dataprocessing.py:49-58):
   exact match, else the unique case-insensitive match; else
   `sys.exit("nless: no column named {name!r} (columns: {comma-joined names})")`
   (message to stderr, exit 1). `{name!r}` is Python repr, i.e. `'name'`
   with single quotes (double quotes if the name contains `'`).
8. Filters (dataprocessing.py:754-799): all filters must pass. Column filter:
   `pattern.search(cell)`; any-column filter: matches if any cell matches.
   For exclude filters the row is kept iff it does **not** match.
9. Unique: keep the first row for each tuple of key values (iteration order of
   the key *set*; the resulting row set is order-independent).
10. Sort: column type inferred from the first 100 values
    (`infer_column_type`), datetime format hint detected if DATETIME, stable
    sort by `coerce_sort_key`, `reverse` iff direction lower-case == `desc`.
11. `-F`: split on first `" -> "`, both sides stripped; convert that column's
    values with `format_datetime_value(value, hint, target)` (hint detected
    from first 100 values). Unknown column → silently ignored.
12. `-c`: visible columns = those whose name matches (IGNORECASE `search`).
13. Write with `write_rows_to_fd(headers, rows, stdout, output_format)` (§3.1).

`--time-window`, `--tail`, `--session`, `--theme` are ignored in batch mode.

### 3.1 Output formats (operations.py:138-180)

| `-o` | Exact output |
|---|---|
| `csv` (default, also any unknown) | Python `csv.writer(delimiter=",")`: header row then rows; minimal quoting (quote fields containing `,`, `"`, `\r`, `\n`; double embedded `"`); line terminator **`\r\n`**. |
| `tsv` | same as csv with `delimiter="\t"` (fields containing tab/quote/newline are quoted), `\r\n` terminator. |
| `json` | JSON Lines: per row `json.dumps(dict(zip(headers,row)))` + `\n`. Python defaults: `ensure_ascii=True` (non-ASCII → `\uXXXX`), separators `", "` and `": "`; duplicate header names collapse (last wins); no header line. |
| `raw` | per row `"\t".join(row) + "\n"`, no header. |
| `markdown` | widths = max of header len and cell lens (Python `len` = code points); header line `"| " + " | ".join(h.ljust(w)) + " |\n"`; separator `"| " + " | ".join("-"*w) + " |\n"`; rows padded with `ljust` likewise. No escaping of `|`. |
| `html` | `<table>\n<thead>\n<tr>` + `<th>{h}</th>`… + `</tr>\n</thead>\n<tbody>\n`, rows `<tr><td>{c}</td>…</tr>\n`, then `</tbody>\n</table>\n`. **No HTML escaping** (Python behaviour; port should copy for byte-compat or escape deliberately). |

Write-to-file (`:w path`, app) infers the format from extension
(operations.py:199-212): `.json`/`.jsonl`→json, `.tsv`→tsv, `.csv`→csv,
`.txt`/`.log`→raw, `.md`/`.markdown`→markdown, `.html`→html, other→csv
(extension lower-cased).

---

## 4. config.json (config.py)

Location `~/.config/nless/config.json` (config.py:8). JSON object, written
with `json.dump(obj, f, indent=4)` (no trailing newline; `ensure_ascii=True`).

### 4.1 Schema (`NlessConfig`, config.py:38-46; written key order)

| Key | Type | Default | Meaning / writer |
|---|---|---|---|
| `show_getting_started` | bool | `true` | Show the getting-started modal when launched with no input. Set to `false` when the user dismisses it with ctrl+c (gettingstarted.py:46-50). |
| `last_seen_version` | string | `""` | Version that last ran; drives the "Updated to …" toast (app.py:1914-1932). |
| `theme` | string | `"default"` | Theme name; written when the user picks a theme in-app (app.py:2074-2112). |
| `keymap` | string | `"vim"` | Keymap name; written when picked in-app (app.py:2040-2060). |
| `latest_pypi_version` | string | `""` | Update-check cache (app.py:1934-1979). |
| `last_update_check` | number (float epoch seconds) | `0.0` | Update-check cache timestamp. |
| `status_format` | string | `DEFAULT_STATUS_FORMAT` (§7) | Status bar template. Never written by the app except as part of a full save. |

Example as written by nless:

```json
{
    "show_getting_started": false,
    "last_seen_version": "1.18.0",
    "theme": "dracula",
    "keymap": "vim",
    "latest_pypi_version": "1.18.0",
    "last_update_check": 1765958400.123456,
    "status_format": "[{cursor_fg}]{sort}[/{cursor_fg}] [{muted}]|[/{muted}] [{cursor_fg}]{filter}[/{cursor_fg}] [{muted}]|[/{muted}] [{cursor_fg}]{search}[/{cursor_fg}] [{muted}]|[/{muted}] [{cursor_fg}]{position}[/{cursor_fg}] [{muted}]|[/{muted}] [{cursor_fg}]{delimiter}[/{cursor_fg}] [{muted}]|[/{muted}] [{cursor_fg}]{unique}[/{cursor_fg}][{cursor_fg}]{time_window}[/{cursor_fg}][{cursor_fg}]{skipped}[/{cursor_fg}][{cursor_fg}]{session}[/{cursor_fg}][{cursor_fg}]{pipe}[/{cursor_fg}]{tailing}{loading} [{cursor_fg}]{behind}[/{cursor_fg}]"
}
```

### 4.2 Load (config.py:26-35, 91-102)

1. `mkdir -p ~/.config/nless`; if the file does not exist, **create it empty**
   (touch).
2. Parse JSON; on decode error / `ValueError` (includes empty file) use
   defaults `{show_getting_started: true, theme: "default", keymap: "vim",
   status_format: DEFAULT}`.
3. Keep only keys that are `NlessConfig` fields (unknown keys dropped —
   and lost on the next save); missing keys take the dataclass defaults.
   No type validation (a wrong type is used as-is). A top-level non-object
   (e.g. `[]`) crashes in Python — port should treat as defaults.

### 4.3 Save (config.py:105-115)

`mkdir -p`; `mkstemp(dir=~/.config/nless, suffix=".tmp")`; write
`json.dump(config.__dict__, indent=4)`; `os.replace(tmp, config.json)`; on any
exception unlink the tmp and re-raise. Atomic. All 7 keys always written.

### 4.4 Startup sequence (app.py:1636-1704, 1914-1979)

1. Load config and history.
2. Resolve theme `cli or config.theme` (unknown → `default`); resolve keymap
   `cli or config.keymap` (unknown → `vim`).
3. `--session NAME` → load after 0.3 s (error `Session '{name}' not found`).
   Else (not replay mode) look for a saved session whose group `data_source`
   matches this input (§8.6); if found, after 0.3 s ask
   `Session '{name}' found for this file. Load it?` with options Yes / No
   (app_sessions.py:618-627).
4. Getting-started screen if launched with no input and
   `show_getting_started`.
5. `--listen` → start control server.
6. **Release notice** (app.py:1914-1932): if `get_version() ==
   last_seen_version` do nothing; else save `last_seen_version = current`;
   if the previous value was `""` (first run) show nothing, otherwise toast
   `Updated to v{current} — press ? for What's New` (5 s).
7. **Update check** (app.py:1934-1979), skipped in demo mode, dev installs,
   and when version is `"unknown"`: if `now - last_update_check < 86400` and
   `latest_pypi_version` non-empty, use the cache; else in a background thread
   fetch PyPI, store `latest_pypi_version` and `last_update_check = now`,
   save config. If latest > current (PEP 440 compare via `packaging`), toast
   `nless v{latest} available — pip install --upgrade nothing-less` (8 s).
   Errors silent. (docs/configuration.md:432-441 wrongly says the cache lives
   in history.json — it is config.json.)

### 4.5 Release notes (config.py:49-84, releasenotes.py)

`get_release_notes(version)`: read `CHANGELOG.md` next to the package (or via
package resources). Find regex (MULTILINE):

```regex
^## {re.escape(version)}\b.*$
```

and take the text up to (not including) the next line matching
`^## \d+\.\d+`, or EOF. Return stripped text or `None`.

Release-notes modal (releasenotes.py): width 70, max-height 80%,
`border: tall $accent`, padding `1 2`; title `[bold accent]What's New in v{version}`;
body rendered as Markdown; footer `[muted]Press q to close`; keys `q`/`escape`
close, `down`/`j` and `up`/`k` scroll. The notes are also shown in the help
screen (app.py:2004-2026).

---

## 5. history.json

Location `~/.config/nless/history.json` (config.py:7). Loaded with the same
loader as config (creates an empty file; invalid → `[]`) (config.py:87-88).

Format: JSON array of objects in chronological order (oldest first):

```json
[{"id": "search_input", "val": "timeout"}, {"id": "filter_input", "val": "level=error"}]
```

* Saved on app exit with `json.dump(history)` — **no indent**, Python default
  separators `", "`/`": "`, `ensure_ascii=True`, non-atomic (app.py:1525-1532).
* On submitting a non-empty value in a prompt whose history is enabled:
  if an identical `{"id","val"}` entry exists remove it, then append
  (move-to-end de-dup) (autocomplete.py:186-196). No size cap.
* Each prompt shows only entries with its own `id`.

Prompt ids that record history: `search_input`, `filter_input`,
`exclude_filter_input`, `column_filter_input`, `delimiter_input`,
`column_delimiter_input`, `time_window_input`, `write_to_file_input`,
`open_file_input`, `run_command_input`, `exmode_input`, `rename_buffer_input`,
`rename_group_input`, `session_name_input`, `session_rename_input`,
`view_name_input`, `view_rename_input`, `column_naming_input`.
Prompts created with `save_history=False` (never recorded):
`caption_input`, `save_log_format_input`, `regex_wizard_name_input`, and the
prompts at app_columns.py:529, app.py:932, app.py:1373, regex_wizard.py:238.

---

## 6. Themes (theme.py)

### 6.1 Model

`NlessTheme` is a frozen record (theme.py:14-54) with `name` plus **21**
color slots (the docstring says 16; it is 21). Values are any string Rich
accepts as a color — in practice `#rrggbb` hex, or a named color (`"green"`).
Field order (= JSON key order, = table order below):

`cursor_bg, cursor_fg, header_bg, header_fg, fixed_column_bg, row_odd_bg,
row_even_bg, col_odd_fg, col_even_fg, scrollbar_bg, scrollbar_fg,
search_match_bg, search_match_fg, mark_bg, highlight, accent, status_tailing,
status_loading, muted, border, brand`

`markup(slot, text)` → `[{color}]{text}[/{color}]` (theme.py:51-54), i.e.
Rich markup with the color value as the tag, e.g. `[#00ff00]x[/#00ff00]`.

### 6.2 Built-in themes (theme.py:59-304) — verbatim values

Ten built-ins, registered in this order: `default` (the dataclass defaults,
theme.py:18-48), `dracula` (64-87), `monokai` (91-114), `nord` (118-141),
`solarized-dark` (145-168), `gruvbox` (172-195), `tokyo-night` (199-222),
`catppuccin-mocha` (226-249), `solarized-light` (253-276),
`catppuccin-latte` (280-303). (Generated directly from the loaded module.)

| slot | default | dracula | monokai | nord | solarized-dark | gruvbox | tokyo-night | catppuccin-mocha | solarized-light | catppuccin-latte |
|---|---|---|---|---|---|---|---|---|---|---|
| `cursor_bg` | `#0087d7` | `#44475a` | `#55535d` | `#434c5e` | `#073642` | `#504945` | `#283457` | `#585b70` | `#eee8d5` | `#acb0be` |
| `cursor_fg` | `#d7ffff` | `#f8f8f2` | `#ffd866` | `#eceff4` | `#93a1a1` | `#ebdbb2` | `#c0caf5` | `#cdd6f4` | `#586e75` | `#4c4f69` |
| `header_bg` | `#005f5f` | `#6272a4` | `#403e41` | `#3b4252` | `#073642` | `#504945` | `#16161e` | `#181825` | `#eee8d5` | `#e6e9ef` |
| `header_fg` | `#d7ffff` | `#f8f8f2` | `#fcfcfa` | `#eceff4` | `#93a1a1` | `#ebdbb2` | `#c0caf5` | `#cdd6f4` | `#586e75` | `#4c4f69` |
| `fixed_column_bg` | `#111177` | `#44475a` | `#403e41` | `#3b4252` | `#073642` | `#3c3836` | `#292e42` | `#313244` | `#eee8d5` | `#ccd0da` |
| `row_odd_bg` | `#222222` | `#21222c` | `#221f22` | `#2e3440` | `#002b36` | `#1d2021` | `#1a1b26` | `#1e1e2e` | `#fdf6e3` | `#eff1f5` |
| `row_even_bg` | `#333333` | `#282a36` | `#2c292d` | `#3b4252` | `#073642` | `#282828` | `#1f2335` | `#313244` | `#eee8d5` | `#e6e9ef` |
| `col_odd_fg` | `#bbbbbb` | `#bfbfbf` | `#939293` | `#d8dee9` | `#839496` | `#bdae93` | `#a9b1d6` | `#bac2de` | `#657b83` | `#5c5f77` |
| `col_even_fg` | `#dddddd` | `#f8f8f2` | `#fcfcfa` | `#eceff4` | `#93a1a1` | `#ebdbb2` | `#c0caf5` | `#cdd6f4` | `#586e75` | `#4c4f69` |
| `scrollbar_bg` | `#1a1a1a` | `#21222c` | `#221f22` | `#2e3440` | `#002b36` | `#1d2021` | `#1a1b26` | `#1e1e2e` | `#eee8d5` | `#e6e9ef` |
| `scrollbar_fg` | `#555555` | `#6272a4` | `#727072` | `#4c566a` | `#586e75` | `#665c54` | `#3b4261` | `#585b70` | `#93a1a1` | `#9ca0b0` |
| `search_match_bg` | `#005f00` | `#50fa7b` | `#ffd866` | `#88c0d0` | `#b58900` | `#fabd2f` | `#ff9e64` | `#f9e2af` | `#b58900` | `#df8e1d` |
| `search_match_fg` | `#ffffff` | `#282a36` | `#2c292d` | `#3b4252` | `#fdf6e3` | `#282828` | `#1a1b26` | `#1e1e2e` | `#fdf6e3` | `#eff1f5` |
| `mark_bg` | `#3a2a5c` | `#3b3055` | `#3a2640` | `#3b3b5e` | `#0a3050` | `#3c3040` | `#2a2b50` | `#352e58` | `#e8e0f0` | `#e0d8f0` |
| `highlight` | `#00ff00` | `#50fa7b` | `#a9dc76` | `#a3be8c` | `#b58900` | `#b8bb26` | `#9ece6a` | `#a6e3a1` | `#b58900` | `#40a02b` |
| `accent` | `#00ff00` | `#bd93f9` | `#ff6188` | `#88c0d0` | `#268bd2` | `#83a598` | `#7aa2f7` | `#cba6f7` | `#268bd2` | `#8839ef` |
| `status_tailing` | `#00bb00` | `#50fa7b` | `#a9dc76` | `#a3be8c` | `#859900` | `#b8bb26` | `#9ece6a` | `#a6e3a1` | `#859900` | `#40a02b` |
| `status_loading` | `#ffaa00` | `#ffb86c` | `#fc9867` | `#ebcb8b` | `#b58900` | `#fabd2f` | `#e0af68` | `#f9e2af` | `#b58900` | `#df8e1d` |
| `muted` | `#888888` | `#6272a4` | `#727072` | `#4c566a` | `#586e75` | `#928374` | `#565f89` | `#6c7086` | `#93a1a1` | `#9ca0b0` |
| `border` | `green` | `#bd93f9` | `#ff6188` | `#81a1c1` | `#268bd2` | `#fe8019` | `#7aa2f7` | `#cba6f7` | `#268bd2` | `#8839ef` |
| `brand` | `green` | `#bd93f9` | `#ff6188` | `#88c0d0` | `#268bd2` | `#fe8019` | `#7aa2f7` | `#cba6f7` | `#268bd2` | `#8839ef` |

```json
{
  "default": {
    "cursor_bg": "#0087d7",
    "cursor_fg": "#d7ffff",
    "header_bg": "#005f5f",
    "header_fg": "#d7ffff",
    "fixed_column_bg": "#111177",
    "row_odd_bg": "#222222",
    "row_even_bg": "#333333",
    "col_odd_fg": "#bbbbbb",
    "col_even_fg": "#dddddd",
    "scrollbar_bg": "#1a1a1a",
    "scrollbar_fg": "#555555",
    "search_match_bg": "#005f00",
    "search_match_fg": "#ffffff",
    "mark_bg": "#3a2a5c",
    "highlight": "#00ff00",
    "accent": "#00ff00",
    "status_tailing": "#00bb00",
    "status_loading": "#ffaa00",
    "muted": "#888888",
    "border": "green",
    "brand": "green"
  },
  "dracula": {
    "cursor_bg": "#44475a",
    "cursor_fg": "#f8f8f2",
    "header_bg": "#6272a4",
    "header_fg": "#f8f8f2",
    "fixed_column_bg": "#44475a",
    "row_odd_bg": "#21222c",
    "row_even_bg": "#282a36",
    "col_odd_fg": "#bfbfbf",
    "col_even_fg": "#f8f8f2",
    "scrollbar_bg": "#21222c",
    "scrollbar_fg": "#6272a4",
    "search_match_bg": "#50fa7b",
    "search_match_fg": "#282a36",
    "mark_bg": "#3b3055",
    "highlight": "#50fa7b",
    "accent": "#bd93f9",
    "status_tailing": "#50fa7b",
    "status_loading": "#ffb86c",
    "muted": "#6272a4",
    "border": "#bd93f9",
    "brand": "#bd93f9"
  },
  "monokai": {
    "cursor_bg": "#55535d",
    "cursor_fg": "#ffd866",
    "header_bg": "#403e41",
    "header_fg": "#fcfcfa",
    "fixed_column_bg": "#403e41",
    "row_odd_bg": "#221f22",
    "row_even_bg": "#2c292d",
    "col_odd_fg": "#939293",
    "col_even_fg": "#fcfcfa",
    "scrollbar_bg": "#221f22",
    "scrollbar_fg": "#727072",
    "search_match_bg": "#ffd866",
    "search_match_fg": "#2c292d",
    "mark_bg": "#3a2640",
    "highlight": "#a9dc76",
    "accent": "#ff6188",
    "status_tailing": "#a9dc76",
    "status_loading": "#fc9867",
    "muted": "#727072",
    "border": "#ff6188",
    "brand": "#ff6188"
  },
  "nord": {
    "cursor_bg": "#434c5e",
    "cursor_fg": "#eceff4",
    "header_bg": "#3b4252",
    "header_fg": "#eceff4",
    "fixed_column_bg": "#3b4252",
    "row_odd_bg": "#2e3440",
    "row_even_bg": "#3b4252",
    "col_odd_fg": "#d8dee9",
    "col_even_fg": "#eceff4",
    "scrollbar_bg": "#2e3440",
    "scrollbar_fg": "#4c566a",
    "search_match_bg": "#88c0d0",
    "search_match_fg": "#3b4252",
    "mark_bg": "#3b3b5e",
    "highlight": "#a3be8c",
    "accent": "#88c0d0",
    "status_tailing": "#a3be8c",
    "status_loading": "#ebcb8b",
    "muted": "#4c566a",
    "border": "#81a1c1",
    "brand": "#88c0d0"
  },
  "solarized-dark": {
    "cursor_bg": "#073642",
    "cursor_fg": "#93a1a1",
    "header_bg": "#073642",
    "header_fg": "#93a1a1",
    "fixed_column_bg": "#073642",
    "row_odd_bg": "#002b36",
    "row_even_bg": "#073642",
    "col_odd_fg": "#839496",
    "col_even_fg": "#93a1a1",
    "scrollbar_bg": "#002b36",
    "scrollbar_fg": "#586e75",
    "search_match_bg": "#b58900",
    "search_match_fg": "#fdf6e3",
    "mark_bg": "#0a3050",
    "highlight": "#b58900",
    "accent": "#268bd2",
    "status_tailing": "#859900",
    "status_loading": "#b58900",
    "muted": "#586e75",
    "border": "#268bd2",
    "brand": "#268bd2"
  },
  "gruvbox": {
    "cursor_bg": "#504945",
    "cursor_fg": "#ebdbb2",
    "header_bg": "#504945",
    "header_fg": "#ebdbb2",
    "fixed_column_bg": "#3c3836",
    "row_odd_bg": "#1d2021",
    "row_even_bg": "#282828",
    "col_odd_fg": "#bdae93",
    "col_even_fg": "#ebdbb2",
    "scrollbar_bg": "#1d2021",
    "scrollbar_fg": "#665c54",
    "search_match_bg": "#fabd2f",
    "search_match_fg": "#282828",
    "mark_bg": "#3c3040",
    "highlight": "#b8bb26",
    "accent": "#83a598",
    "status_tailing": "#b8bb26",
    "status_loading": "#fabd2f",
    "muted": "#928374",
    "border": "#fe8019",
    "brand": "#fe8019"
  },
  "tokyo-night": {
    "cursor_bg": "#283457",
    "cursor_fg": "#c0caf5",
    "header_bg": "#16161e",
    "header_fg": "#c0caf5",
    "fixed_column_bg": "#292e42",
    "row_odd_bg": "#1a1b26",
    "row_even_bg": "#1f2335",
    "col_odd_fg": "#a9b1d6",
    "col_even_fg": "#c0caf5",
    "scrollbar_bg": "#1a1b26",
    "scrollbar_fg": "#3b4261",
    "search_match_bg": "#ff9e64",
    "search_match_fg": "#1a1b26",
    "mark_bg": "#2a2b50",
    "highlight": "#9ece6a",
    "accent": "#7aa2f7",
    "status_tailing": "#9ece6a",
    "status_loading": "#e0af68",
    "muted": "#565f89",
    "border": "#7aa2f7",
    "brand": "#7aa2f7"
  },
  "catppuccin-mocha": {
    "cursor_bg": "#585b70",
    "cursor_fg": "#cdd6f4",
    "header_bg": "#181825",
    "header_fg": "#cdd6f4",
    "fixed_column_bg": "#313244",
    "row_odd_bg": "#1e1e2e",
    "row_even_bg": "#313244",
    "col_odd_fg": "#bac2de",
    "col_even_fg": "#cdd6f4",
    "scrollbar_bg": "#1e1e2e",
    "scrollbar_fg": "#585b70",
    "search_match_bg": "#f9e2af",
    "search_match_fg": "#1e1e2e",
    "mark_bg": "#352e58",
    "highlight": "#a6e3a1",
    "accent": "#cba6f7",
    "status_tailing": "#a6e3a1",
    "status_loading": "#f9e2af",
    "muted": "#6c7086",
    "border": "#cba6f7",
    "brand": "#cba6f7"
  },
  "solarized-light": {
    "cursor_bg": "#eee8d5",
    "cursor_fg": "#586e75",
    "header_bg": "#eee8d5",
    "header_fg": "#586e75",
    "fixed_column_bg": "#eee8d5",
    "row_odd_bg": "#fdf6e3",
    "row_even_bg": "#eee8d5",
    "col_odd_fg": "#657b83",
    "col_even_fg": "#586e75",
    "scrollbar_bg": "#eee8d5",
    "scrollbar_fg": "#93a1a1",
    "search_match_bg": "#b58900",
    "search_match_fg": "#fdf6e3",
    "mark_bg": "#e8e0f0",
    "highlight": "#b58900",
    "accent": "#268bd2",
    "status_tailing": "#859900",
    "status_loading": "#b58900",
    "muted": "#93a1a1",
    "border": "#268bd2",
    "brand": "#268bd2"
  },
  "catppuccin-latte": {
    "cursor_bg": "#acb0be",
    "cursor_fg": "#4c4f69",
    "header_bg": "#e6e9ef",
    "header_fg": "#4c4f69",
    "fixed_column_bg": "#ccd0da",
    "row_odd_bg": "#eff1f5",
    "row_even_bg": "#e6e9ef",
    "col_odd_fg": "#5c5f77",
    "col_even_fg": "#4c4f69",
    "scrollbar_bg": "#e6e9ef",
    "scrollbar_fg": "#9ca0b0",
    "search_match_bg": "#df8e1d",
    "search_match_fg": "#eff1f5",
    "mark_bg": "#e0d8f0",
    "highlight": "#40a02b",
    "accent": "#8839ef",
    "status_tailing": "#40a02b",
    "status_loading": "#df8e1d",
    "muted": "#9ca0b0",
    "border": "#8839ef",
    "brand": "#8839ef"
  }
}
```

### 6.3 Slot → UI usage

| Slot | Used for | Source |
|---|---|---|
| `cursor_bg`, `cursor_fg` | cursor cell (bold) in table and raw pager; `cursor_fg` wraps every default status segment | datatable.py:120-122, rawpager.py:78-80, statusbar.py:14-27 |
| `header_bg`, `header_fg` | header row (bold); `header_bg` also = background of the highlighted (cursor) column | datatable.py:123-125, 133 |
| `fixed_column_bg` | pinned columns background | datatable.py:126 |
| `row_odd_bg`, `row_even_bg` | zebra row backgrounds | datatable.py:127-128 |
| `col_odd_fg`, `col_even_fg` | zebra column text colours; raw pager default style = `col_even_fg` on `row_even_bg` | datatable.py:129-130, rawpager.py:81, 86 |
| `scrollbar_bg`, `scrollbar_fg` | scrollbar | datatable.py:141-142 |
| `search_match_bg` | mouse-hover row background; search-match background | datatable.py:132, rawpager.py:82-85, buffer_search.py:55-58 |
| `search_match_fg` | search-match foreground (`"{fg} on {bg}"`) | buffer_search.py:55-58 |
| `mark_bg` | marked rows | datatable.py:134 |
| `highlight` | newly-arrived / changed rows; key column in help | buffer.py:1856-1870 |
| `accent` | tab numbers (app_groups.py:172); active group `[bold accent]\[name]` (236); menu hover; `tall` borders of context menu, caption overlay, release notes, getting-started; help section headers | |
| `muted` | menu labels, help hint `"{key} help"`, group bar `round` border (app_groups.py:282), autocomplete descriptions, session-menu metadata, status separators | |
| `status_tailing` | `Tailing (\`t\` to stop)` text | statusbar.py:103-105 |
| `status_loading` | loading spinner text and flash messages | statusbar.py:141-155 |
| `brand` | title `nless` in the top bar (app.py:2130); key names in getting-started | |
| `border` | **unused** anywhere in the code (keep for file compatibility) | — |

### 6.4 Custom themes (theme.py:310-352)

* Directory `~/.config/nless/themes/`. Missing dir → no custom themes.
* Files: `sorted(os.listdir(dir))`, only names ending `.json` (case-sensitive).
* Each file must be a JSON **object** with a `"name"` key; otherwise skipped.
* Build: start from the **default theme's** slot values (not from any other
  built-in), overlay every key in the file that is a theme field; unknown keys
  ignored. No value validation.
* Files that fail JSON decode / construction (`TypeError`) / I/O are skipped
  silently.
* Later files (alphabetically) overwrite earlier ones with the same `name`.
* `get_all_themes()` = built-ins updated with customs → a custom theme may
  **replace a built-in** of the same name (theme.py:348-352).

Example `~/.config/nless/themes/my-theme.json`:

```json
{ "name": "my-theme", "cursor_bg": "#ff0000", "accent": "#ffcc00" }
```

### 6.5 Selection & persistence

* `resolve_theme(cli, config)`: `name = cli or config`; unknown → `default`
  (theme.py:355-361).
* In-app theme picker lists `sorted(all theme names)` (app.py:2062-2072);
  picking applies and **saves** `config.theme` (app.py:2074-2112) and notifies
  `Theme: {name}`.
* Ex command `:set theme <name>` / `:set keymap <name>` (app_exmode.py:699-711).
  Errors: `Usage: set theme <name> | set keymap <name>`, `Unknown setting: {subcmd}`,
  `Unknown theme: {name}`.
* Applying a theme invalidates cached highlight tags.

### 6.6 Keymaps (config-related subset; keymap.py)

* Built-ins: `vim` (no overrides = the default bindings), `less`, `emacs`
  (keymap.py:25-78). Override maps (binding id → comma-separated keys):

```text
less:
  table.page_down        = "space,f,ctrl+f"
  table.page_up          = "b,ctrl+b"
  table.cursor_down      = "down,j,e"
  table.cursor_right     = "right,l"
  table.cursor_left      = "left"
  buffer.previous_search = "N"
  buffer.toggle_tail     = "F"
  app.help               = "h"
  app.show_tab_previous  = "P"
  app.add_buffer         = "ctrl+t"
  app.filter             = "i"
  app.filter_cursor_word = "I"
  app.exclude_filter     = "x"
  app.exclude_filter_cursor_word = "X"

emacs:
  table.cursor_down      = "ctrl+n,down"
  table.cursor_up        = "ctrl+p,up"
  table.cursor_right     = "ctrl+f,right"
  table.cursor_left      = "ctrl+b,left"
  table.page_down        = "ctrl+v"
  table.page_up          = "alt+v"
  table.scroll_top       = "alt+less_than_sign"
  table.scroll_bottom    = "alt+greater_than_sign"
  table.scroll_to_beginning = "ctrl+a"
  table.scroll_to_end    = "ctrl+e"
  app.search             = "ctrl+s"
  buffer.next_search     = "alt+s"
  buffer.previous_search = "ctrl+r"
  app.close_active_buffer = "ctrl+g,q"
  app.help               = "ctrl+h"
  app.show_tab_next      = "alt+right"
  app.show_tab_previous  = "alt+left"
  app.add_buffer         = "alt+n"
  app.filter             = "alt+f"
  app.filter_cursor_word = "alt+F"
  app.exclude_filter     = "alt+x"
  app.exclude_filter_cursor_word = "alt+X"
  app.write_to_file      = "ctrl+w"
  buffer.copy            = "alt+w"
```

* Custom keymaps: `~/.config/nless/keymaps/*.json`, each
  `{"name": str (required), "extends": str (default "vim"; unknown → vim), "bindings": {binding_id: "key1,key2"}}`;
  bindings merged over the base keymap's overrides (keymap.py:81-124).
  Key names use Textual key syntax (`ctrl+x`, `alt+x`, `less_than_sign`, …).
* `resolve_keymap(cli, config)`: `cli or config`, unknown → `vim`
  (keymap.py:134-140). Picking in-app saves `config.keymap`.
* The top-bar help hint uses the first key of `app.help` (app.py:2132-2137).
* The full binding-id table lives in the keybindings spec (docs/configuration.md:175-258).

---

## 7. Status bar (statusbar.py)

### 7.1 Default template (statusbar.py:14-27; identical copy at config.py:10-23)

Python adjacent-string concatenation; the resulting single string is the
config default:

```python
DEFAULT_STATUS_FORMAT = (
    "[{cursor_fg}]{sort}[/{cursor_fg}] [{muted}]|[/{muted}] "
    "[{cursor_fg}]{filter}[/{cursor_fg}] [{muted}]|[/{muted}] "
    "[{cursor_fg}]{search}[/{cursor_fg}] [{muted}]|[/{muted}] "
    "[{cursor_fg}]{position}[/{cursor_fg}] [{muted}]|[/{muted}] "
    "[{cursor_fg}]{delimiter}[/{cursor_fg}] [{muted}]|[/{muted}] "
    "[{cursor_fg}]{unique}[/{cursor_fg}]"
    "[{cursor_fg}]{time_window}[/{cursor_fg}]"
    "[{cursor_fg}]{skipped}[/{cursor_fg}]"
    "[{cursor_fg}]{session}[/{cursor_fg}]"
    "[{cursor_fg}]{pipe}[/{cursor_fg}]"
    "{tailing}{loading} "
    "[{cursor_fg}]{behind}[/{cursor_fg}]"
)
```

(docs/configuration.md:31 shows an older plain default; the code above is
authoritative.)

### 7.2 Template language

Python `str.format(**variables)`: `{name}` substitution, `{{`/`}}` literal
braces, format specs like `{rows:>6}` allowed (Python format-spec
mini-language applied to **strings**). If formatting raises `KeyError`
(unknown variable) the **default** template is used instead; other errors
(e.g. `ValueError`, `IndexError` from `{}`/`{0}`) are not caught in Python
(crash) — port should fall back to default for any error.
The formatted result is Rich markup (`[bold]`, `[#hex]`, `[/…]`, `[yellow]`).

### 7.3 Variables (statusbar.py:69-187)

| Var | Value when active (verbatim) | Empty when |
|---|---|---|
| `sort` | `[bold]Sort[/bold]: {col} asc` / `… desc` | no sort |
| `filter` | `[bold]Filter[/bold]: ` + `", ".join(...)` of: `where {text}` (expression filter), `{!}any='{text}'`, `{!}{column}='{text}'` (`!` prefix if exclude; `{text}` = filter's source text) | no filters |
| `search` | `[bold]Search[/bold]: '{pattern}' ({idx+1} / {count} matches)`; while the loading reason is exactly `Searching`: `[bold]Search[/bold]: '{pattern}'` | no search |
| `position` | `[bold]Row[/bold]: {row}/{rows} [bold]Col[/bold]: {col}/{cols}` (1-based; buffer.py:1742-1743) | never |
| `row`, `rows`, `col`, `cols` | plain numbers | never |
| `unique` | `[bold]Unique[/bold]: {a,b} ` (comma, no space; trailing space) | no unique keys |
| `time_window` | `[bold]Window[/bold]: {w} ({column}) ` or `[bold]Window[/bold]: {w} ` (`w` per §2.4) | no window |
| `delimiter` | `[bold]Delim[/bold]: {label} `; label = `delim.name` if set, else `" "`→`space`, `"  "`→`space+`, `"\t"`→`tab`, `","`→`csv`, regex→`regex({pattern})`, else the delimiter string (buffer_delimiter.py:55-67) | no delimiter |
| `skipped` | `[bold]Skipped[/bold]: {n:,} ` (thousands separator `,`) | n == 0 |
| `session` | `[bold]Session[/bold]: {name} ` | no active session |
| `behind` | `[yellow]⚠[/yellow] ` | not behind |
| `pipe` | `[bold]⇥ Pipe ({n:,} rows)[/bold] · Q to send ` (` ({n} rows)` omitted when n == 0) | stdout not piped |
| `tailing` | `\| [bold][{status_tailing}]Tailing (\`t\` to stop)[/{status_tailing}][/bold]` | not tailing |
| `loading` | loading: `\| [bold][{status_loading}]{spinner} {reason} ({pending:,} buffered)[/{status_loading}][/bold] ` (`({…} buffered)` only when `buffered_rows - total_rows > 0`); else flash: `\| [green]✔[/green] [{status_loading}]{message}[/{status_loading}] `; else empty | |
| `keymap`, `theme` | current keymap/theme names | |
| every theme slot (`cursor_bg` … `brand`) | that slot's color value | |

Spinner frames: `⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏`, advanced every 0.1 s (statusbar.py:12).
Flash messages last 3 s by default.

### 7.4 Post-processing (statusbar.py:196-212), applied in order

```python
result = re.sub(r"\[([^\]/]+)\]\s*\[/\1\]", "", result)   # drop empty markup pairs
result = re.sub(r"  +", " ", result)                       # collapse 2+ spaces
_sep = r"(?:\[[\w#/]+\])?\|(?:\[[\w#/]+\])?"               # '|' optionally wrapped in one tag each side
result = re.sub(rf"(\s*{_sep}\s*){{2,}}",                  # 2+ consecutive separators ->
                lambda m: " " + re.search(_sep, m.group()).group() + " ", result)  # first one, spaced
result = re.sub(rf"^\s*{_sep}\s*", "", result)             # leading separator
result = re.sub(rf"\s*{_sep}\s*$", "", result)             # trailing separator
result = result.strip()
```

Note `\w` here is Unicode-aware in Python; `[^\]/]+` and back-reference `\1`
require a regex engine with back-references (Rust `regex` crate lacks them —
use `fancy-regex` or a hand-written pass).

---

## 8. Sessions & Views (session.py, app_sessions.py)

### 8.1 Storage (JsonStore, session.py:667-736)

* Sessions: `~/.config/nless/sessions/`, views: `~/.config/nless/views/`
  (session.py:24-25). `mkdir -p` on save.
* File name = `name` with each of `/`, `\`, NUL replaced by `_`, plus
  `.json`. (Two names that sanitize equally overwrite each other.)
* Written atomically: `mkstemp(dir, suffix=".tmp")`, `json.dump(asdict(item), indent=2)`
  (**`ensure_ascii=True`** → non-ASCII written as `\uXXXX` escapes, surrogate
  pairs for astral chars like 📄), then `os.replace`.
* `save` sets `updated_at = datetime.now(timezone.utc).isoformat()` first
  (format `YYYY-MM-DDTHH:MM:SS.ffffff+00:00`; microseconds omitted when
  exactly 0 — Python quirk).
* `load_all`: `sorted(glob("*.json"))`, each parsed; files raising
  `JSONDecodeError`/`KeyError`/`TypeError`/`ValueError` are skipped silently;
  result sorted by `updated_at` **descending as strings**.
* `load_by_name`: exact `name` match among `load_all`.
* `delete(name)`: remove the sanitized file. `rename(old,new)`: load old,
  delete old file, set name, save (new `updated_at`).

### 8.2 Session JSON schema (session.py:31-143)

`Session` (112-129): `name` (required), `groups` (list), `active_group_idx`
(0), `created_at` (now-UTC iso if empty), `updated_at` (= created_at if empty).

`SessionGroup` (104-109): `name` (required), `data_source` (str|null),
`buffers` (list of `SessionBufferState`), `active_buffer_idx` (0).

`SessionBufferState` (78-101) fields in order (defaults apply when reading a
missing key):

| key | type | default | meaning |
|---|---|---|---|
| `delimiter` | str\|null | null | string delimiter (`","`, `"\t"`, `"  "`, `"json"`, `"raw"`, …) |
| `delimiter_regex` | str\|null | null | regex delimiter pattern (wins over `delimiter`) |
| `delimiter_name` | str\|null | null | display name (e.g. a log format name) |
| `raw_mode` | bool | false | raw pager mode |
| `sort_column` | str\|null | null | |
| `sort_reverse` | bool | false | true = desc |
| `filters` | list | [] | `SessionFilter` |
| `columns` | list | [] | `SessionColumn` |
| `unique_column_names` | list[str] | [] | sorted on capture |
| `highlights` | list | [] | `SessionHighlight` |
| `time_window` | float\|null | null | seconds |
| `rolling_time_window` | bool | false | |
| `is_tailing` | bool | false | |
| `computed_columns` | list | [] | `SessionComputedColumn` |
| `tab_name` | str | "" | tab label |
| `search_term` | str\|null | null | compiled IGNORECASE on load |
| `cursor_row` | int | 0 | |
| `cursor_column` | int | 0 | |
| `source_labels` | list[str] | [] | merged-file `_source` labels |
| `marks` | object str→int | {} | mark letter → row |
| `aggregates` | list[str] | [] | e.g. `"sum(bytes)"` |

`SessionFilter` (58-64): `column` (str|null = any), `pattern` (str, required),
`exclude` (bool), `flags` (int, default 0), `expr` (str|null; when set this
is an expression filter: `column` null, `pattern` "", `exclude` false,
`flags` 0).

`SessionColumn` (31-41): `name`, `render_position`, `hidden` (all required),
`pinned` (bool, default false), `substitution_pattern`,
`substitution_replacement`, `type_override` (`"auto"|"string"|"numeric"|"datetime"`
= ColumnType values, types.py:74-78), `datetime_fmt_hint` (strptime format),
`datetime_display_fmt` (target format, e.g. `relative`, `epoch`,
`UTC>US/Eastern %H:%M:%S`). Required keys on read: `name`,
`render_position`, `hidden`; `pinned` read with default false.

`SessionComputedColumn` (44-55): `name`, `col_ref` (source column; `""` for
expression columns), `col_ref_index` (-1 if n/a), `json_ref` (`""` if n/a),
`delimiter` (str|null), `delimiter_regex` (str|null), `delimiter_regex_flags`
(int, 0), `kv_key` (""), `kv_separator` (""), `expr` (str|null). Read with
`SessionComputedColumn(**cc)` → an unknown key in a computed column makes the
whole file fail to load (TypeError → skipped).

`SessionHighlight` (67-75): `pattern`, `color` (both required; color is a hex
value, the palette is `red #ff5555, orange #ffb86c, yellow #f1fa8c,
green #50fa7b, cyan #8be9fd, purple #bd93f9, pink #ff79c6, blue-grey #6272a4`,
types.py:240-249), `flags` (default **2** = IGNORECASE), `column` (null = any),
`whole_row` (false).

**Regex `flags` values are Python `re` flag integers.** Python adds
`re.UNICODE` (32) to every compiled `str` pattern, so captured values are:
plain = `32`, IGNORECASE = `34` (2+32). Other bits: MULTILINE 8, DOTALL 16,
VERBOSE 64, ASCII 256. On load Python compiles with `re.compile(p, flags)`;
`flags=0` and `flags=32` are equivalent. A Rust port reading these must map
bit 2 → case-insensitive, 8 → multi-line, 16 → dot-matches-newline,
64 → ignore-whitespace, ignore 32, and must **write 34 / 32** for
compatibility with Python nless.

`View` (132-143): `name` (required), `state` (a `SessionBufferState`,
required), `created_at`, `updated_at`. `capture_view_state` zeroes
`cursor_row`, `cursor_column` and blanks `tab_name` (session.py:755-758).

### 8.3 Example session file (generated with the real dataclasses)

```json
{
  "name": "prod errors",
  "groups": [
    {
      "name": "\ud83d\udcc4 access.csv",
      "data_source": "/var/log/access.csv",
      "buffers": [
        {
          "delimiter": ",",
          "delimiter_regex": null,
          "delimiter_name": null,
          "raw_mode": false,
          "sort_column": "status",
          "sort_reverse": true,
          "filters": [
            {
              "column": "level",
              "pattern": "error",
              "exclude": false,
              "flags": 34,
              "expr": null
            },
            {
              "column": null,
              "pattern": "",
              "exclude": false,
              "flags": 0,
              "expr": "bytes > 1024"
            }
          ],
          "columns": [
            {
              "name": "count",
              "render_position": 0,
              "hidden": false,
              "pinned": true,
              "substitution_pattern": null,
              "substitution_replacement": null,
              "type_override": null,
              "datetime_fmt_hint": null,
              "datetime_display_fmt": null
            },
            {
              "name": "status",
              "render_position": 1,
              "hidden": false,
              "pinned": false,
              "substitution_pattern": null,
              "substitution_replacement": null,
              "type_override": "numeric",
              "datetime_fmt_hint": null,
              "datetime_display_fmt": null
            },
            {
              "name": "ts",
              "render_position": 2,
              "hidden": true,
              "pinned": false,
              "substitution_pattern": null,
              "substitution_replacement": null,
              "type_override": null,
              "datetime_fmt_hint": "%Y-%m-%d %H:%M:%S",
              "datetime_display_fmt": "relative"
            }
          ],
          "unique_column_names": [
            "status"
          ],
          "highlights": [
            {
              "pattern": "timeout",
              "color": "#ff5555",
              "flags": 34,
              "column": null,
              "whole_row": false
            }
          ],
          "time_window": 300.0,
          "rolling_time_window": true,
          "is_tailing": false,
          "computed_columns": [
            {
              "name": "domain",
              "col_ref": "email",
              "col_ref_index": 0,
              "json_ref": "",
              "delimiter": null,
              "delimiter_regex": ".*@(?P<domain>.+)",
              "delimiter_regex_flags": 32,
              "kv_key": "",
              "kv_separator": "",
              "expr": null
            }
          ],
          "tab_name": "errors",
          "search_term": "timeout",
          "cursor_row": 3,
          "cursor_column": 1,
          "source_labels": [],
          "marks": {
            "a": 12
          },
          "aggregates": [
            "sum(bytes)"
          ]
        }
      ],
      "active_buffer_idx": 0
    }
  ],
  "active_group_idx": 0,
  "created_at": "2026-12-17T09:00:00.123456+00:00",
  "updated_at": "2026-12-17T09:30:00.654321+00:00"
}
```

Required keys on read (KeyError → file skipped): session `name`; group
`name`; filter `pattern`; column `name`, `render_position`, `hidden`;
highlight `pattern`, `color`; view `name`, `state` (session.py:574-656).

### 8.4 Capture (session.py:149-276, app_sessions.py:231-241, 316-332)

* Delimiter: regex → `delimiter_regex = pattern`; string → `delimiter`;
  `delimiter_name = delim.name`; `raw_mode`.
* Filters: expression filters → `{column: null, pattern: "", exclude: false, flags: 0, expr: source}`;
  regex filters → `pattern.pattern`, `pattern.flags` (34 typically).
* Columns: every current column (incl. hidden and the `count` metadata column)
  with render position, hidden, pinned, substitution, type override value,
  datetime hints.
* Computed columns: expression columns (`col_ref ""`, `-1`, `json_ref ""`,
  `expr`), or columns derived from `col_ref`/`json_ref` with their
  split/regex delimiter and kv settings.
* `unique_column_names` sorted; `aggregates` = names of aggregate columns;
  highlights; `search_term` pattern; cursor from the table; `source_labels`;
  `marks`; `time_window` seconds.
* `tab_name` from the tab label. Group `data_source`: absolute path of the
  group's starting file; `⏵ {command}` for a shell-command stream; else the
  group name with any leading `📄 `, `⏵ `, `✓ ` prefix stripped; `stdin` → null.

### 8.5 Apply order (session.py:507-568)

1. If the buffer's delimiter differs (regex > string; `raw_mode` → `raw`),
   switch delimiter; set `delimiter_name`.
2. Computed columns (inserted before the `_arrival` column; names already
   present are skipped; failures reported).
3. Filters (a filter on a missing column is still applied, and reported).
4. Unique keys (adds label `U`, inserts the pinned `count` metadata column at
   position 0, shifting others).
5. Aggregates.
6. Sort (skipped if column missing).
7. Column settings by name: hidden/pinned/render_position/substitution/
   type_override/datetime hints; unmatched reported as
   `{n} column setting(s)`.
8. Highlights (recompiled with stored flags), time window, tailing, search
   term (IGNORECASE), source labels, marks, pending cursor.

### 8.6 Session load & auto-match (app_sessions.py:409-500, session.py:784-804)

* Loading closes extra groups/tabs. Group 0: if its `data_source` does not
  start with `⏵`, exists as a file, and differs from the current file's
  absolute path, reopen that file; else apply state to the current base
  buffer. Extra tabs in a group are created by copying the parent buffer and
  applying their state (`tab_name` default `buffer {i+1}`; tabs whose name
  contains `unparsed` are rebuilt from excluded lines). Extra groups:
  `⏵ cmd` re-runs the shell command; null source → skipped
  `{name} (no source)`; missing file → `{ds} (missing)`; then notify
  `Skipped N group(s): …`. Active indices clamped. Waits up to 10 s
  (poll 0.05 s) for parsing.
* `find_session_for_source(source)`: first session in `updated_at`-desc
  order having a group whose `data_source` equals the source, or whose
  basename equals the source's basename.

### 8.7 Menus & messages (app_sessions.py:243-295)

Session menu (prompt `Sessions — save or load a session`): `💾 Save '{name}'`
(when a session is active), `💾 Save as new session…` (or
`💾 Save current session…` when none active), `────` separators, then per
session `📂 Load {name}  [muted]({sources or 'global'} · N group(s))`,
`✏️  Rename {name}`, `🗑  Delete {name}`. Confirm `Delete session '{name}'?`.
Notifications: `Saved session: {n}`, `Loaded session: {n}`,
`Deleted session: {n}`, `Renamed session: {old} → {new}`.

View menu (prompt `Views — save or load a view`): `💾 Save current view…`,
`↩️  Undo last view` (when a pre-view snapshot exists), `📌 Load {name}`,
rename/delete entries. Messages `Loaded view: {name}` (+
` ({n} skipped: a, b)`), `Restored previous state`.

---

## 9. Recipes (recipe.py, control.py, recipepanel.py)

A recipe is a JSON file that rebuilds one view from its input and records
hashes of input and output so a replay can be verified.

### 9.1 Constants (recipe.py:35-45)

`kind = "nless-recipe"`, `format = 1`. Replay exit codes: `0` OK,
`1` FAILED (could not read/apply), `2` UNVERIFIED (ran but result not
trustworthy). Metadata column names (types.py:94-97): `count`, `_arrival`,
`_source`.

### 9.2 File format (build_recipe, recipe.py:304-352)

Written by `save_recipe` with `json.dump(indent=2, ensure_ascii=False)` +
trailing `\n` (recipe.py:365-368) — note: unlike sessions, **real UTF-8**.
Default path `{stem or 'view'}.recipe.json` (stem = source basename without
last extension), relative to the cwd (recipe.py:371-373). Ex command
`:recipe [path]`.

Top-level keys in order:

| key | type | content |
|---|---|---|
| `kind` | str | `"nless-recipe"` |
| `format` | int | `1` |
| `nless_version` | str | exporting version |
| `exported_at` | str | `datetime.now(UTC).isoformat(timespec="seconds")` e.g. `2026-12-17T09:30:00+00:00` |
| `view` | str | view/tab name (may be `""`) |
| `source` | obj | `path` (abs path or null), `name` (basename or null), `bytes` (file size or null), `lines` (int), `sha256` (hash_lines) |
| `delimiter` | str | `"raw"` if raw mode; regex pattern string; else the delimiter string |
| `spec` | obj | view spec (§9.3) |
| `steps` | list[str] | `describe_spec(spec)` (§9.4) |
| `output` | obj | `columns` (visible names in render order), `rows` (int), `sha256` (hash_table) |
| `accounting` | obj | row-accounting result with each step's `examples` key removed (§9.6) |

Hashes (recipe.py:69-88):

* `hash_lines(lines)`: sha256 over, for each input line, `line.rstrip("\r\n")`
  encoded UTF-8 (errors → U+FFFD replacement) followed by `\n`. Equals
  `sha256sum` of a UTF-8 LF file with a final newline.
* `hash_table(columns, rows)`: sha256 over, for header then each row,
  `json.dumps(row, ensure_ascii=False, separators=(",", ":"))` UTF-8 + `\n`.
  (Python JSON string escaping: `"` → `\"`, `\` → `\\`, control chars
  `\n \r \t \b \f` short escapes, other < 0x20 as `\u00XX`; non-ASCII raw.
  A port must reproduce Python's escaping exactly for hashes to match.)

Example:

```json
{
  "kind": "nless-recipe",
  "format": 1,
  "nless_version": "1.18.0",
  "exported_at": "2026-12-17T09:30:00+00:00",
  "view": "errors by host",
  "source": {
    "path": "/var/log/app/access.csv",
    "name": "access.csv",
    "bytes": 52341,
    "lines": 1001,
    "sha256": "<64 hex>"
  },
  "delimiter": ",",
  "spec": {
    "filters": [{"column": "status", "pattern": "^5"}, {"pattern": "healthcheck", "exclude": true}],
    "where": ["bytes > 1024"],
    "unique": ["host"],
    "aggregates": ["sum(bytes)"],
    "sort": "count",
    "sort_desc": true,
    "columns": ["host", "sum(bytes)"]
  },
  "steps": [
    "filter status ~ /^5/",
    "exclude any column ~ /healthcheck/",
    "where bytes > 1024",
    "group by host",
    "aggregate sum(bytes)",
    "sort by count ▼",
    "show only host, sum(bytes)"
  ],
  "output": {"columns": ["count", "host", "sum(bytes)"], "rows": 12, "sha256": "<64 hex>"},
  "accounting": {"source": {"kind": "input", "lines": 1001}, "steps": ["..."], "expected": {"rows": 12, "sum_of_counts": 37}, "shown": {"rows": 12, "sum_of_counts": 37}, "reconciles": true, "problems": [], "unverified": [], "notes": []}
}
```

(Note `spec.columns` excludes `count` while `output.columns` includes it.)

### 9.3 Spec as exported (_spec_from_buffer, recipe.py:108-225)

Keys, emitted in this order, each only if non-empty except `sort`/`sort_desc`
/`columns` which are always present:

* `extract`: `[{column, pattern}]` — one per (source column, regex) for
  regex-derived columns.
* `compute`: `[{name, expr}]` — expression columns.
* `filters`: `[{"column"?: str, "pattern": str, "exclude"?: true}]` (`column`
  omitted for any-column; `exclude` only when true).
* `where`: `[expression source]`.
* `unique`: sorted key names.
* `aggregates`: visible aggregate column names, e.g. `"sum(bytes)"`.
* `sort`: column or null. `sort_desc`: `bool(sort and reverse)`.
* `columns`: visible column names in render order, minus `count`.

Spec reader (`parse_view_spec`, control.py:100-231) accepts keys `name,
extract, compute, filters, where, unique, aggregates, sort, sort_desc,
columns, search`; anything else →
`unknown view spec field(s): {sorted, comma-joined}; expected: {sorted known}`.
Other errors (verbatim): `view spec must be an object`, `'extract' must be a list`,
`each extract needs string 'column' and 'pattern'`,
`invalid regex for extract: {pattern!r} ({err})`,
`extract pattern {p!r} needs named groups, e.g. '.*@(?P<domain>.+)'`,
`extract pattern {p!r} has unnamed groups; name them or make them non-capturing with (?:...)`,
`'filters' must be a list`, `each filter needs a string 'pattern'`,
`filter 'column' must be a string`,
`invalid regex for filter on {column or 'any column'}: {p!r} ({e})`,
`'compute' must be a list`, `each compute needs string 'name' and 'expr'`,
`compute '{name}': {err}`, `where {w!r}: {err}`, `aggregates: {err}`,
`aggregates: the same aggregate is listed twice`,
`'sort' must be a column name`, `'search' must be a string`,
`invalid regex for search: …`, `'name' must be a string`,
`'{key}' must be a string or list of strings` (for where/unique/aggregates/columns,
which accept a single string or a list). Filter column `"any"` → any column.
Filter and search patterns compile IGNORECASE; extract patterns compile with
no flags. Compute names are `strip()`ped.

### 9.4 Step wording (describe_spec, control.py:542-577)

```text
extract {group names, ", "} from {column} via /{pattern}/
compute {name} = {expr}
filter {column or 'any column'} ~ /{pattern}/        (exclude → "exclude …")
where {condition}
group by {unique, ", "}
aggregate {names, ", "}
sort by {col} ▼|▲        (no sort + unique → "sort by count ▼"; recipes set default_sort off for replay but describe_spec still prints this)
show only {columns, ", "}
search /{search}/
```

### 9.5 Export refusals (recipe.py:108-263, 304-327)

Export fails with `This view cannot be exported as a recipe:\n` + one
`• {reason}` line per reason. Reasons (verbatim):

* `its rows do not come straight from one input (merged files, an excluded-lines tab, or a tab built from another tab's rows)`
* `it is still being built`
* `a time window is set`
* `its input is parsed by a regex with flags`
* `its input has no delimiter yet`
* `column '{name}' has a substitution (s/…/…/)`
* `column '{name}' has a type set by hand` (except aggregate columns)
* `column '{name}' has a converted time format`
* `the view is sorted by '{name}', which is hidden` (hidden aggregate)
* `column '{name}' is worked out from the time each row arrived, which is different on every run`
* `column '{name}' is taken from {how} data, which a recipe cannot describe yet` (`how` ∈ `aggregate`, `expr`, `json`, `kv`, `split`, or `another column`)
* `column '{name}' comes from a regex with flags`
* `the columns taken from '{source}' by /{pattern}/ are not exactly that pattern's named groups`
* `'{source}' is a computed column that another column is extracted from`
* `a filter on the time each row arrived ({expr}), which is different on every run`
* `a filter on '{column}', which nless adds itself` (metadata column)
* `a filter on '{column or 'any column'}' with flags` (flags differ from plain IGNORECASE)
* `the '{name}' column is shown; it is different on every run (hide it to export)` (`_arrival`/`_source` visible)
* `two visible columns have the same name`
* any `parse_view_spec` error text.

"With flags" means compiled flags ≠ flags of a fresh compile with the default
(none for delimiters/extracts; IGNORECASE for filters).

Other export errors: `This view cannot be exported: its rows could not be checked against the input` + ` ({problems or unverified joined by "; "})` when present;
`The view changed while it was being exported; try again`.
Success toast (app_exmode.py:601-639): title `Recipe`, 8 s:
`Wrote recipe to {path}: {rows:,} rows from {lines:,} lines, checked against the input.\nRebuild it with: nless --replay {path}`; errors severity error, 12 s.

### 9.6 Accounting object (accounting.py)

`{"source": {"kind": "input"|"parent"|"view", "lines": int},
"steps": [{"step", "detail", "rows_in", "rows_out", "dropped", …extras such as
"blank", "not_evaluated", "verified"}; group step: {"step": "group", "detail": "by a, b", "rows_in", "groups"}],
"expected": {"rows"[, "sum_of_counts"]}, "shown": {"rows"[, "sum_of_counts"]},
"reconciles": true|false|null, "problems": [str], "unverified": [str],
"notes": [str][, "aggregates": …]}`. Constants: `MAX_EXAMPLES=3`,
`EXAMPLE_WIDTH=120`, `LOCK_TIMEOUT_S=2.0`.
`summary()` (accounting.py:801-812): `✓ reconciles: view shows N rows` /
`✓ reconciles: view shows N groups, counts sum to M`;
`✗ DOES NOT RECONCILE: …`; `? not verified (…): …`. (Exact step semantics
belong to the accounting spec.)

### 9.7 Replay (`nless --replay RECIPE [FILE|-]`) (recipe.py:379-544, 678-720)

1. `load_recipe` validation, errors printed as `nless: {msg}` to stderr,
   exit 1:
   * `cannot read recipe {path}: {strerror}`
   * `{path} is not a recipe: invalid JSON ({error})`
   * `{path} is not an nless recipe` (not an object or `kind` ≠ `nless-recipe`)
   * `{path} uses recipe format {fmt!r}; this nless reads format 1`
   * `{path} is missing '{key}'` for `spec`/`source`/`output` not objects
   * `{path} is missing 'delimiter'` (not a string)
   * `{path} is missing 'output.columns'` (not a list of strings)
   * `{path} has an invalid spec: {e}`
2. Input: `-` → stdin; else FILE, else `source.path`. If no path and not `-`
   and stdin is a TTY: `nless: cannot replay: the recipe records no input file. Name one, or pass - to read standard input.`
   exit 1. Path not a regular file: `nless: cannot replay: no such file: {path}` exit 1.
3. Run headless with `delimiter` from the recipe (`raw` → raw mode). Wait
   for input to finish. Compute input `lines` and `hash_lines`;
   `source_matches` = both equal the recorded values.
4. Build the view from `spec` with default count-sort **off**, view name =
   `view` or `replay`. Builder warnings → error
   `the recipe does not fit this input: {warnings joined "; "}`. Use of
   `_arrival` in any expression → error
   `the recipe uses '_arrival', the time each row arrived, which is different on every run`.
   Open failure → `cannot open the input: {e}`; unexpected exception →
   `replay failed: {e}`.
5. Re-run accounting up to 40 times (0.1 s apart) until it reconciles.
6. Columns: the replayed visible set must equal the recorded
   `output.columns` set with no duplicates, else error
   `the replayed view has columns {columns}, but the recipe recorded {wanted}`
   (Python list repr, e.g. `['a', 'b']`). Output re-ordered to recorded order.
7. `output_matches` = row count and `hash_table` equal the recording.
8. Code = UNVERIFIED (2) if accounting does not reconcile, or shown rows ≠
   output rows, or (input matches but output does not); else OK (0). An error
   → FAILED (1).
9. Report to **stderr**: first line prefixed `nless: `, later lines prefixed
   two spaces (recipe.py:616-675):

```text
replayed '{view or 'view'}' against {path or 'standard input'}
✗ {error}                                                        (then stop)
✓ input matches the recording: {lines:,} lines, sha256 {short}
⚠ input differs from the recording: {lines:,} lines, sha256 {short} (recorded {n} lines, sha256 {short})
{accounting summary()}   |   ✗ the rows could not be checked against the input[: {why}]
✓ result matches the recording: {rows:,} rows, sha256 {short}
✗ result differs from the recording although the input is the same: {rows:,} rows, sha256 {short} (recorded {n} rows, sha256 {short})
    {difference lines…}
    exported by nless {v}, the same version as this one  |  exported by nless {v}; this is nless {current}
· result differs from the recording, as the input does: {rows:,} rows (recorded {n})
✗ no table written                                                (when UNVERIFIED)
```

`{short}` = first 12 hex chars + `…`, or `none`. `{n}` = `{:,}` of an int,
else `an unknown number of`. Difference lines (recipe.py:571-613):
`the steps are not the ones that were exported: now '{…}', exported as '{…}'`,
`the steps are not in the order they were exported in`,
`{step} {detail}: {count} {rows left|groups}, {recorded} in the recording`
(first differing step only), `in the recording but not now: {note}`,
`now but not in the recording: {note}`, fallback
`the steps, row counts and left-out cells are the same, so the difference is in the text of a cell or the order of the rows`.
10. Only when code is OK: write the table to stdout with `-o` format
    (§3.1); BrokenPipe ignored. Process exits with the code.

### 9.8 Recipe panel (recipepanel.py)

"How this view was built" screen. Delimiter labels (46-55): `,`
`comma-separated`, `\t` `tab-separated`, ` ` `space-separated`, `  `
`space-aligned columns`, `|` `pipe-separated`, `;` `semicolon-separated`,
`json` `JSON`, `raw` `raw lines`. Source line `{where}, {n:,} line(s)/row(s), {how}` (71-98).
Extra step wording (101-216): `substitute in {col}: s/{p}/{r}/`,
`read {col} as {type}`, `show the times in {col} as {fmt}`,
`keep the last {window}, by {col or 'arrival time'}`, `hide …`.
Sections (237-265): Source; Steps (`{i}. step`, or
`none: every row of the source, as it was read`); Derived columns; Rows
(`counting…` while pending); either `Cannot be exported with :recipe` +
bullets, or Export `:recipe [path] writes this as a replayable file`. Plain
text title `How this view was built[: {view}]`. Keys `q`/`escape` close, `y`
copy (success `Recipe copied to clipboard.`; failure mentions `wl-clipboard`
under Wayland else `xclip`/`xsel`), `j`/`k`/`down`/`up` scroll. Footer
`y copy · j/k scroll · q close`. CSS width 90%, max-width 110, max-height 85%.

---

## 10. Log formats (logformats.py)

### 10.1 Model

`LogFormat(name: str, pattern: compiled regex, priority: int = 0)`
(logformats.py:17-20). Patterns use **Python regex syntax**: named groups
`(?P<name>…)`, matched with `pattern.match(line)` (anchored at start only,
not at end, unless the pattern ends in `$`). Group names become column names,
in group order. All built-ins compile with no flags (flags value 32 =
UNICODE only).

Port notes: Rust `regex` accepts `(?P<name>…)` and the escapes used here.
Python `\d`, `\w`, `\s` are Unicode-aware for `str` patterns, same as Rust
`regex` defaults. None of the built-ins use look-around or back-references.

### 10.2 Built-in formats (logformats.py:23-222) — verbatim, in list order

List order matters: detection sorts by score with a **stable** sort, so ties
keep this order (custom formats first, then these).

#### 1. Apache/nginx Combined  (priority 10, flags 32; logformats.py:26)

Named groups (in order): `ip`, `user`, `timestamp`, `method`, `path`, `protocol`, `status`, `size`, `referer`, `useragent`

```regex
(?P<ip>\S+) \S+ (?P<user>\S+) \[(?P<timestamp>[^\]]+)\] "(?P<method>\S+) (?P<path>\S+) (?P<protocol>\S+)" (?P<status>\d{3}) (?P<size>\S+) "(?P<referer>[^"]*)" "(?P<useragent>[^"]*)"
```

#### 2. Apache/nginx Common  (priority 5, flags 32; logformats.py:37)

Named groups (in order): `ip`, `user`, `timestamp`, `method`, `path`, `protocol`, `status`, `size`

```regex
(?P<ip>\S+) \S+ (?P<user>\S+) \[(?P<timestamp>[^\]]+)\] "(?P<method>\S+) (?P<path>\S+) (?P<protocol>\S+)" (?P<status>\d{3}) (?P<size>\S+)
```

#### 3. Syslog (RFC 5424)  (priority 10, flags 32; logformats.py:47)

Named groups (in order): `priority`, `version`, `timestamp`, `host`, `app`, `procid`, `msgid`, `message`

```regex
<(?P<priority>\d+)>(?P<version>\d+) (?P<timestamp>\S+) (?P<host>\S+) (?P<app>\S+) (?P<procid>\S+) (?P<msgid>\S+) \S+ (?P<message>.*)
```

#### 4. NGINX Error  (priority 5, flags 32; logformats.py:58)

Named groups (in order): `timestamp`, `level`, `pid`, `tid`, `message`

```regex
(?P<timestamp>\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) \[(?P<level>\w+)\] (?P<pid>\d+)#(?P<tid>\d+): (?P<message>.*)
```

#### 5. AWS CloudWatch/Lambda  (priority 5, flags 32; logformats.py:69)

Named groups (in order): `timestamp`, `request_id`, `level`, `message`

```regex
(?P<timestamp>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z)\t(?P<request_id>[0-9a-f-]+)\t(?P<level>\S+)\t(?P<message>.*)
```

#### 6. Syslog (RFC 3164)  (priority 3, flags 32; logformats.py:80)

Named groups (in order): `timestamp`, `host`, `process`, `pid`, `message`

```regex
(?P<timestamp>[A-Z][a-z]{2} [ \d]\d \d{2}:\d{2}:\d{2}) (?P<host>\S+) (?P<process>[^\[:]+)(?:\[(?P<pid>\d+)\])?: (?P<message>.*)
```

#### 7. ISO 8601 + Level + Logger  (priority 2, flags 32; logformats.py:91)

Named groups (in order): `timestamp`, `level`, `logger`, `message`

```regex
(?P<timestamp>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}[,\.]\d+) (?P<level>[A-Z]+) +(?P<logger>\S+) (?P<message>.*)
```

#### 8. ISO 8601 + Level  (priority 1, flags 32; logformats.py:101)

Named groups (in order): `timestamp`, `level`, `message`

```regex
(?P<timestamp>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}\S*) (?P<level>[A-Z]+) (?P<message>.*)
```

#### 9. Bracket Timestamp + Level  (priority 1, flags 32; logformats.py:111)

Named groups (in order): `timestamp`, `level`, `message`

```regex
\[(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}[^\]]*)\] \[(?P<level>\w+)\] (?P<message>.*)
```

#### 10. Spring Boot / Logback  (priority 8, flags 32; logformats.py:122)

Named groups (in order): `timestamp`, `level`, `pid`, `thread`, `logger`, `message`

```regex
(?P<timestamp>\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}\.\d+\S*) +(?P<level>[A-Z]+) +(?P<pid>\d+) +--- +\[ *(?P<thread>[^\]]+)\] (?P<logger>\S+) +: (?P<message>.*)
```

#### 11. Go Log  (priority 0, flags 32; logformats.py:134)

Named groups (in order): `timestamp`, `message`

```regex
(?P<timestamp>\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}) (?P<message>.*)
```

#### 12. Logrus / slog Text  (priority 3, flags 32; logformats.py:143)

Named groups (in order): `timestamp`, `level`, `message`, `fields`

```regex
time="(?P<timestamp>[^"]+)" level=(?P<level>\w+) msg="(?P<message>[^"]*)"(?P<fields>.*)
```

#### 13. Elixir Logger  (priority 1, flags 32; logformats.py:154)

Named groups (in order): `timestamp`, `level`, `message`

```regex
(?P<timestamp>(?:\d{4}-\d{2}-\d{2} )?\d{2}:\d{2}:\d{2}\.\d+) \[(?P<level>\w+)\] (?P<message>.*)
```

#### 14. Ruby/Rails Logger  (priority 5, flags 32; logformats.py:164)

Named groups (in order): `severity_char`, `timestamp`, `pid`, `level`, `progname`, `message`

```regex
(?P<severity_char>[DIWEF]), \[(?P<timestamp>[^\s]+) #(?P<pid>\d+)\] +(?P<level>\w+) -- (?P<progname>[^:]*): (?P<message>.*)
```

#### 15. Laravel / Monolog  (priority 5, flags 32; logformats.py:176)

Named groups (in order): `timestamp`, `channel`, `level`, `message`

```regex
\[(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\] (?P<channel>\w+)\.(?P<level>[A-Z]+): (?P<message>.*)
```

#### 16. Rust env_logger  (priority 5, flags 32; logformats.py:186)

Named groups (in order): `timestamp`, `level`, `target`, `message`

```regex
\[(?P<timestamp>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\S*) (?P<level>\w+) +(?P<target>[^\]]+)\] (?P<message>.*)
```

#### 17. .NET Core Logger  (priority 2, flags 32; logformats.py:196)

Named groups (in order): `level`, `category`, `event_id`, `message`

```regex
(?P<level>\w+): (?P<category>[^\[]+)\[(?P<event_id>\d+)\](?P<message>.*)
```

#### 18. Python Logging Default  (priority 0, flags 32; logformats.py:206)

Named groups (in order): `level`, `logger`, `message`

```regex
(?P<level>[A-Z]+):(?P<logger>[^:]+):(?P<message>.*)
```

#### 19. Python Logging Dash  (priority 2, flags 32; logformats.py:213)

Named groups (in order): `timestamp`, `logger`, `level`, `message`

```regex
(?P<timestamp>\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}[,\.]\d+) - (?P<logger>\S+) - (?P<level>[A-Z]+) - (?P<message>.*)
```

### 10.3 Custom formats file (logformats.py:633-688)

`~/.config/nless/log_formats.json`: JSON **array** of objects:

```json
[
  {
    "name": "My App Log",
    "pattern": "(?P<timestamp>\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}) \\[(?P<service>\\w+)\\] (?P<level>\\w+): (?P<message>.*)",
    "priority": 100
  }
]
```

Load: missing file → `[]`; JSON error / I/O error → `[]`; top level not a
list → `[]`. Per entry: skip non-objects; skip if `name` or `pattern` is
missing/falsy; skip if the regex fails to compile or has **no named groups**;
`priority = entry.get("priority", 100)` (not type-checked). Loaded fresh on
every detection.

Save (`save_custom_format(name, pattern)`): `mkdir -p`; read existing list
(JSON error → `[]`); remove entries with the same `name`; append
`{"name": name, "pattern": pattern}` (no `priority` key → 100 on reload);
write `json.dump(list, indent=2)` (ensure_ascii=True, non-atomic, no trailing
newline).

Saving is offered (prompt `Save as log format? Enter name (Esc to skip)`,
id `save_log_format_input`, no history) when: the user enters a delimiter
regex with named groups (only named groups) that is not already a custom
format's exact pattern (if it is, it is applied and named directly); or the
user picks an `Auto-detected` pattern in the `P` picker. Empty name → apply
without saving. Success `Saved log format: {name}`; error
`Failed to save: {e}` (app.py:1340-1394). A delimiter regex with unnamed
groups launches the regex wizard instead.

### 10.4 Detection & scoring (logformats.py:691-718)

```text
non_empty = [l for l in sample if l.strip()]          ; none → []
formats   = load_custom_formats() + LOG_FORMATS        ; custom first
for fmt:  ratio = (#lines where fmt.pattern.match(l)) / len(non_empty)
          skip if ratio < 0.6
          score = ratio*100 + (number of named groups)*2 + fmt.priority
sort by score descending (stable)
```

Sampling (`_sample_lines`, buffer_delimiter.py:18-28): if ≤15 lines use all;
else `chunk = 15 // 3 = 5`: first 5, 5 starting at `(n-5)//2`, last 5.

**Automatic detection on load** (buffer_streaming.py:282-353, 500-518):
runs once per buffer, before the first parse, only when the delimiter was
*inferred* (not given) as `raw`, `"  "` (space-aligned) or `,`, and no
session state is pending. Candidates = `detect_log_formats(sample)`; plus
the inferred pattern (§10.5) if it matches ≥ **0.8** of non-empty sample
lines, scored `ratio*100 + groups*2` (no priority), list re-sorted.
If candidates: best = first; auto-apply if best is a named format, or it is
the only candidate. Apply = set delimiter to the regex (`inferred=True`),
`delim.name = format name` (not for `Auto-detected`), leave raw mode; toast
`Detected log format: {name}` (not in demo mode). Otherwise toast
`{N} log formats detected — press P to choose`.

**Manual `P`** (app.py:868-919): sample = first line (unless delimiter is
raw or regex) + raw rows, via `_sample_lines`; candidates as above but the
inferred pattern is added **regardless of ratio**. None → warning
`No known log format detected`; no data → `No data to analyze`. One
candidate → apply. Several → picker, prompt
`Multiple log formats match — select one`, options
`{name} ({first 5 sorted group names, ", "}[ +{k}])`. Applying a named
format sets the delimiter and `delim.name`, toast `Detected: {name}`;
applying `Auto-detected` sets the delimiter and offers to save it (§10.3).

### 10.5 Pattern inference (`infer_log_pattern`, logformats.py:225-630)

Builds an `Auto-detected` regex (priority 0) from a sample. The algorithm is
reproduced verbatim in Appendix A because its output strings (regex text and
group names) are visible to users and get saved into
`log_formats.json`. Outline:

1. ≥3 non-empty lines, else None.
2. Separator (`_detect_separator`): `\t` if every line contains a tab;
   `" - "` if ≥80% of lines contain `" - "` at least 3 times; else
   `" | "` by the same rule; else space. <2 lines → space
   (logformats.py:339-361).
3. Tokenize each line (bracket/quote aware), classify each token
   (`_classify_token`: composite timestamp, ISO-8601, date, time, bracketed
   → timestamp/level/thread/tag, quoted → request, `<n>` priority, UUID →
   request_id, IPv4 → ip, `#n` pid, HTTP method, `/path`, duration,
   `key=value` → key, log level, dotted package → logger, single severity
   char, …).
4. Per position, a classification wins with ≥70% of lines; same-shape
   fallback names a field `field_{hash(shape) % 10000}` — **Python's string
   hash is randomized per process**, so these names are not reproducible even
   in Python; the port may use any deterministic scheme (e.g. a stable hash
   or `field{index}`).
5. Build the named regex (date+time merged into `timestamp`, duplicate names
   suffixed `name1`, `name2`, …; free-text tail captured as
   `(?:{sep}(?P<message>.*))?`, or a leading message as
   `(?P<message>.*?){sep}`), require ≥2 tokens per line and ≥2 classified
   fields, try a right-to-left fallback, and accept only if the regex matches
   ≥60% of non-empty lines.

---

## 11. Layout & stylesheet (nless.tcss, app.py:2147-2170)

Textual CSS (82 lines) — the Rust TUI should reproduce the geometry:

| Selector | Rules |
|---|---|
| `#top_bar` | dock top; height auto; width 100% |
| `#title_bar` | height 1; horizontal layout |
| `#title_name` | width auto (text ` nless  ` in `brand` colour) |
| `#menu_spacer` | width 1fr |
| `#help_hint` | width auto; `:hover` reverse |
| `.menu-label` | width auto (labels in `muted`) |
| `#group_bar` | height 0 (shown when >1 group); width 100%; padding 0 1 |
| `.buffer-group` | height 1fr |
| `#bottom-container` | height auto; dock bottom |
| `.dock-bottom` | dock bottom |
| `.centered` | align center middle |
| `Markdown` | width 60, centered |
| `.green` | color green |
| `#dialog` | border tall green |
| `.text-wrap` | text-overflow ellipsis; wrap; max-width 100% |
| `.overflow` | width 100vw |

Compose order: CaptionOverlay, ContextMenu, top bar (`title_name`, menu
labels, spacer, help hint `{first app.help key} help`), group bar, one
container per group (each a TabbedContent of buffers), status bar
(`#status_bar` Static, one line, content per §7).

Help screen "Config" tab shows the config path and the current
theme/keymap/status_format/show_getting_started (help.py:398-440).

---

## 12. Areas of uncertainty / port decisions

1. Python regex dialect: every user-supplied pattern (filters, delimiter,
   log formats, extract, highlights) is Python `re`. Rust `regex` lacks
   look-around and back-references; use `fancy-regex` where needed (status
   bar cleanup in §7.4 needs back-refs).
2. Regex flag integers in sessions (§8.2) are Python-specific; must be
   mapped and written as 32/34.
3. JSON writers differ: sessions/config/history/log_formats/`-o json` use
   `ensure_ascii=True`; recipes and recipe hashes use `ensure_ascii=False`.
   Python `isoformat()` drops `.ffffff` when microseconds are 0.
4. `infer_log_pattern` field names derived from Python's randomized `hash()`
   (non-deterministic); exact thresholds are in Appendix A.
5. Accounting step details and the expression language (`where`, `compute`,
   `aggregates`) are only summarized here; their full semantics belong to the
   data-processing spec.
6. Uncaught Python errors (bad regex in `-f`, non-object config, non-KeyError
   status-format errors) crash in Python; recommended port behaviour is noted
   inline.

---

## Appendix A — `infer_log_pattern` and helpers, verbatim (logformats.py:225-630)

```python
_LOG_LEVELS = frozenset(
    {
        "TRACE",
        "DEBUG",
        "INFO",
        "WARN",
        "WARNING",
        "ERROR",
        "FATAL",
        "CRITICAL",
        "NOTICE",
        "ALERT",
        "EMERG",
    }
)

_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}")
_TIME_RE = re.compile(r"\d{2}:\d{2}:\d{2}(?:[.,]\d+)?")
_BRACKETED_RE = re.compile(r"\[([^\]]+)\]")
_QUOTED_RE = re.compile(r'"([^"]*)"')
_DURATION_RE = re.compile(r"\d+(?:\.\d+)?(?:ms|s|us|ns|µs)")
_KV_RE = re.compile(r"(\w+)=(\S+)")
_HTTP_METHODS = frozenset({"GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"})

# Additional token patterns (most-specific first)
_ISO8601_FULL_RE = re.compile(
    r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:\d{2})?"
)
_IPV4_RE = re.compile(r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}")
_UUID_RE = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.I
)
_ANGLE_PRIORITY_RE = re.compile(r"<\d+>")
_PID_HASH_RE = re.compile(r"#\d+")
_DOTTED_PACKAGE_RE = re.compile(r"[a-zA-Z]\w*(?:\.[a-zA-Z]\w*){1,}")
_SINGLE_SEVERITY_RE = re.compile(r"[IWEFD]")
_DATE_TIME_DIGITS_RE = re.compile(r".*\d{2}[:/.-]\d{2}.*")
# Composite date + time (space-separated inside a single token from non-space delimiters)
_COMPOSITE_TIMESTAMP_RE = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:[.,]\d+)?")


def _classify_token(token: str) -> tuple[str, str] | tuple[None, None]:
    """Classify a single token.

    Returns ``(regex_pattern, suggested_name)`` for structured tokens,
    or ``(None, None)`` for free-text / unrecognisable tokens.
    """
    # Composite date + time (from non-space separators like " - ")
    if _COMPOSITE_TIMESTAMP_RE.fullmatch(token):
        return r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:[.,]\d+)?", "timestamp"
    # Full ISO 8601 timestamp (must come before bare date)
    if _ISO8601_FULL_RE.fullmatch(token):
        return (
            r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:[.,]\d+)?(?:Z|[+-]\d{2}:\d{2})?",
            "timestamp",
        )
    if _DATE_RE.fullmatch(token):
        return r"\d{4}-\d{2}-\d{2}", "date"
    if _TIME_RE.fullmatch(token):
        return r"\d{2}:\d{2}:\d{2}(?:[.,]\d+)?", "time"
    # Bracketed content — smart naming
    m = _BRACKETED_RE.fullmatch(token)
    if m:
        inner = m.group(1)
        if _DATE_TIME_DIGITS_RE.match(inner):
            return "bracket", "timestamp"
        if inner.upper() in _LOG_LEVELS:
            return "bracket", "level"
        if re.match(r"[\w.-]+-\d+|Thread-\d+|main|pool-", inner):
            return "bracket", "thread"
        return "bracket", "tag"
    # Quoted string
    qm = _QUOTED_RE.fullmatch(token)
    if qm:
        return "quoted", "request"
    # Angle-bracket priority
    if _ANGLE_PRIORITY_RE.fullmatch(token):
        return r"<\d+>", "priority"
    # UUID
    if _UUID_RE.fullmatch(token):
        return (
            r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}",
            "request_id",
        )
    # IPv4
    if _IPV4_RE.fullmatch(token):
        return r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}", "ip"
    # PID hash
    if _PID_HASH_RE.fullmatch(token):
        return r"#\d+", "pid"
    if token in _HTTP_METHODS:
        return r"(?:GET|POST|PUT|DELETE|PATCH|HEAD|OPTIONS)", "method"
    if token.startswith("/"):
        return r"\S+", "path"
    if _DURATION_RE.fullmatch(token):
        return r"\d+(?:\.\d+)?(?:ms|s|us|ns|µs)", "duration"
    kv_m = _KV_RE.fullmatch(token)
    if kv_m:
        return rf"{re.escape(kv_m.group(1))}=\S+", kv_m.group(1)
    if token.upper() in _LOG_LEVELS:
        return r"\w+", "level"
    # Dotted package name (logger)
    if _DOTTED_PACKAGE_RE.fullmatch(token):
        return r"\S+", "logger"
    # Single severity character
    if _SINGLE_SEVERITY_RE.fullmatch(token):
        return r"[IWEFD]", "severity"
    if re.fullmatch(r"\d{3}", token):
        return r"\d{3}", "status"
    if re.fullmatch(r"\d+", token):
        return r"\d+", "number"
    return None, None


def _detect_separator(lines: list[str]) -> str:
    """Detect the field separator used across sample lines.

    Tries candidates in order of specificity: tab, `` - ``, space.
    """
    if len(lines) < 2:
        return " "

    # Tab: all lines must contain tabs
    if all("\t" in line for line in lines):
        return "\t"

    # Space-dash-space: >=80% of lines have 3+ occurrences
    dash_counts = [line.count(" - ") for line in lines]
    if sum(1 for c in dash_counts if c >= 3) / len(lines) >= 0.8:
        return " - "

    # Pipe: >=80% of lines have 3+ occurrences
    pipe_counts = [line.count(" | ") for line in lines]
    if sum(1 for c in pipe_counts if c >= 3) / len(lines) >= 0.8:
        return " | "

    return " "


def _tokenize_line(line: str, separator: str) -> list[str]:
    """Split *line* on *separator*, respecting brackets and quotes.

    Content inside ``[...]`` or ``"..."`` is kept as a single token
    even if it contains the separator.
    """
    if separator == " ":
        # For space separator, do character-level walk
        return _tokenize_line_space(line)

    # For multi-char separators (tab, " - "), simple split but merge
    # bracketed / quoted segments first.
    # Pre-merge brackets and quotes by replacing separator inside them
    placeholder = "\x00"
    out: list[str] = []
    i = 0
    buf: list[str] = []
    depth = 0
    in_quote = False
    while i < len(line):
        ch = line[i]
        if ch == "[" and not in_quote:
            depth += 1
            buf.append(ch)
        elif ch == "]" and not in_quote and depth > 0:
            depth -= 1
            buf.append(ch)
        elif ch == '"' and depth == 0:
            in_quote = not in_quote
            buf.append(ch)
        elif depth == 0 and not in_quote and line[i : i + len(separator)] == separator:
            out.append("".join(buf).replace(placeholder, separator))
            buf = []
            i += len(separator)
            continue
        else:
            buf.append(ch)
        i += 1
    if buf:
        out.append("".join(buf).replace(placeholder, separator))
    return out


def _tokenize_line_space(line: str) -> list[str]:
    """Space-aware tokenizer that keeps brackets and quotes intact."""
    tokens: list[str] = []
    buf: list[str] = []
    i = 0
    depth = 0
    in_quote = False
    while i < len(line):
        ch = line[i]
        if ch == "[" and not in_quote:
            depth += 1
            buf.append(ch)
        elif ch == "]" and not in_quote and depth > 0:
            depth -= 1
            buf.append(ch)
        elif ch == '"' and depth == 0:
            in_quote = not in_quote
            buf.append(ch)
        elif ch == " " and depth == 0 and not in_quote:
            if buf:
                tokens.append("".join(buf))
                buf = []
        else:
            buf.append(ch)
        i += 1
    if buf:
        tokens.append("".join(buf))
    return tokens


def _token_shape(token: str) -> str:
    """Return a shape fingerprint: digits→D, letters→L, keep punctuation."""
    out: list[str] = []
    prev = ""
    for ch in token:
        if ch.isdigit():
            cat = "D"
        elif ch.isalpha():
            cat = "L"
        else:
            cat = ch
        # Collapse runs of same category
        if cat != prev:
            out.append(cat)
            prev = cat
    return "".join(out)


def _classify_position(
    tokens_at_pos: list[str],
) -> tuple[str, str] | None:
    """Majority-vote classification for tokens at a given position.

    Returns ``(pattern, name)`` if >=70% agree, or if all tokens share
    the same shape fingerprint (captured as generic ``\\S+``).
    Returns ``None`` if neither condition is met (message boundary).
    """
    votes: dict[tuple[str, str], int] = {}
    for token in tokens_at_pos:
        result = _classify_token(token)
        if result[0] is not None:
            key = (result[0], result[1])  # type: ignore[index]
            votes[key] = votes.get(key, 0) + 1

    total = len(tokens_at_pos)
    if votes:
        best_key = max(votes, key=lambda k: votes[k])
        if votes[best_key] / total >= 0.7:
            return best_key

    # Check shape consistency — if all tokens have the same shape, capture.
    # Exclude trivial shapes (pure letters/digits) that indicate free-text.
    shapes = {_token_shape(t) for t in tokens_at_pos}
    if len(shapes) == 1:
        shape = next(iter(shapes))
        # Only use shape consistency for structured tokens (with punctuation)
        if shape not in ("L", "D") and len(shape) > 1:
            return r"\S+", f"field_{hash(shape) % 10000}"

    return None


def _build_named_regex(
    classifications: list[tuple[str, str]],
    separator: str = " ",
    message_position: str = "end",
) -> str:
    """Build a full regex string with named groups from classified tokens.

    Merges adjacent date + time into a single ``timestamp`` group,
    deduplicates names, and appends a ``message`` tail capture.
    """
    # Merge adjacent date + time into timestamp
    merged: list[tuple[str, str]] = []
    i = 0
    while i < len(classifications):
        pat, name = classifications[i]
        if (
            name == "date"
            and i + 1 < len(classifications)
            and classifications[i + 1][1] == "time"
        ):
            date_pat = classifications[i][0]
            time_pat = classifications[i + 1][0]
            # Use the actual separator between date and time
            merged.append(
                (
                    rf"{date_pat}{re.escape(separator)}{time_pat}",
                    "timestamp",
                )
            )
            i += 2
        else:
            merged.append((pat, name))
            i += 1

    # Deduplicate names
    counts: dict[str, int] = {}
    for _pat, name in merged:
        counts[name] = counts.get(name, 0) + 1
    seen: dict[str, int] = {}
    for j, (pat, name) in enumerate(merged):
        if counts[name] > 1:
            idx = seen.get(name, 0) + 1
            seen[name] = idx
            merged[j] = (pat, f"{name}{idx}")
        else:
            seen[name] = 1

    # Build regex parts with named groups
    sep_re = re.escape(separator) if separator != " " else " "
    # For non-space separators, tokens may contain spaces.
    # Use a lookahead to match "everything up to the separator" instead of \S+
    if separator == " ":
        generic_capture = r"\S+"
    elif separator == "\t":
        generic_capture = r"[^\t]+"
    else:
        # e.g. " - " → match everything that isn't followed by " - "
        generic_capture = rf"(?:(?!{sep_re}).)+?"

    regex_parts: list[str] = []
    for pat, name in merged:
        if pat == "bracket":
            # Bracket token — capture inner content (supports spaces/special chars)
            regex_parts.append(rf"\[(?P<{name}>[^\]]+)\]")
        elif pat == "quoted":
            regex_parts.append(rf'"(?P<{name}>[^"]*)"')
        elif r"=\S+" in pat:
            # key=value — wrap value portion in named group
            regex_parts.append(pat.replace(r"=\S+", rf"=(?P<{name}>\S+)"))
        elif pat == r"\S+" and separator != " ":
            # Generic capture — use separator-aware pattern
            regex_parts.append(rf"(?P<{name}>{generic_capture})")
        else:
            regex_parts.append(rf"(?P<{name}>{pat})")

    # Join structured parts, then append/prepend message capture
    main_regex = sep_re.join(regex_parts)
    if message_position == "start":
        return r"(?P<message>.*?)" + sep_re + main_regex
    else:
        return main_regex + r"(?:" + sep_re + r"(?P<message>.*))?"


def infer_log_pattern(sample_lines: list[str]) -> LogFormat | None:
    """Try to infer a log format regex from sample lines.

    Uses separator detection, quote/bracket-aware tokenization, and
    majority-vote classification per position.  Everything after the
    last classified position is captured as ``message``.

    Returns a ``LogFormat`` with named groups, or ``None`` if the lines
    don't have enough recognisable structure.
    """
    non_empty = [line.strip() for line in sample_lines if line.strip()]
    if len(non_empty) < 3:
        return None

    separator = _detect_separator(non_empty)
    tokenized = [_tokenize_line(line, separator) for line in non_empty]
    min_tokens = min(len(t) for t in tokenized)
    if min_tokens < 2:
        return None

    classifications: list[tuple[str, str]] = []
    message_position = "end"

    for pos in range(min_tokens):
        tokens_at_pos = [t[pos] for t in tokenized]
        result = _classify_position(tokens_at_pos)
        if result is None:
            break
        classifications.append(result)

    if len(classifications) < 2:
        # Try right-to-left: message may be at the start
        rtl_classifications: list[tuple[str, str]] = []
        for pos in range(min_tokens - 1, -1, -1):
            tokens_at_pos = [t[pos] for t in tokenized]
            result = _classify_position(tokens_at_pos)
            if result is None:
                break
            rtl_classifications.append(result)
        if len(rtl_classifications) >= 2:
            classifications = list(reversed(rtl_classifications))
            message_position = "start"

    if len(classifications) < 2:
        return None

    full_regex = _build_named_regex(classifications, separator, message_position)

    try:
        compiled = re.compile(full_regex)
    except re.error:
        return None

    # Validate match rate
    matches = sum(1 for line in non_empty if compiled.match(line))
    if matches / len(non_empty) < 0.6:
        return None

    return LogFormat(name="Auto-detected", pattern=compiled, priority=0)
```
