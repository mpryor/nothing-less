<h1 align="center">nless</h1>

<p align="center">
  <strong>excel for your logs</strong> — pipe in **anything**, wrangle it into columns.
</p>

<p align="center">
  <img src="./docs/assets/demo.webp" width="800px" alt="nless demo — search, filter, sort, and pivot streaming K8s events"/>
</p>

<p align="center">
  <a href="https://pypi.org/project/nothing-less/"><img src="https://img.shields.io/pypi/v/nothing-less" alt="PyPI"/></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT"/></a>
  <a href="https://github.com/mpryor/nothing-less/actions/workflows/ci.yml"><img src="https://github.com/mpryor/nothing-less/actions/workflows/ci.yml/badge.svg" alt="CI"/></a>
</p>

<p align="center">
  <a href="https://mpryor.github.io/nothing-less/">Documentation</a> ·
  <a href="https://mpryor.github.io/nothing-less/tutorials/">Tutorials</a> ·
  <a href="https://mpryor.github.io/nothing-less/keybindings/">Keybindings</a> ·
  <a href="#installation">Install</a>
</p>

**nless** is a TUI pager for exploring and analyzing tabular data with vi-like keybindings. Pipe in anything and nless infers the structure so you can filter, sort, pivot, and reshape without config. Works with CSV, TSV, JSON, logs, and any delimited output.

## Installation

```bash
pipx install nothing-less
```

or

```bash
brew install mpryor/tap/nless
```

nless is a self-contained program for Linux and macOS, on x86-64 and ARM. pipx only downloads it: nothing in it needs Python to run, and `pip install nothing-less` works too. To build it from source, see the [contributing guidelines](CONTRIBUTING.md).

## Usage

```bash
kubectl get events -w | nless    # stream K8s events
cat access.log | nless           # explore log files
nless data.csv                   # open CSV directly
nless < output.json              # redirect a file
nless app.log worker.log         # one group per file (--merge reads them as one)

kubectl logs -f my-pod | nless --max-lines 100k           # keep the newest lines of an endless stream
nless --no-tui -f status=shipped -o markdown orders.csv   # no TUI: filter, and print a table
```

Press `?` inside nless to view all keybindings, and `/` there to search them.

## Demos

<details>
<summary>CSV — open, search, filter, sort, pivot</summary>

<p align="center">
  <img src="./docs/assets/demo-csv.webp" width="800px" alt="nless CSV demo — open a file, search, filter, sort, and pivot"/>
</p>

</details>

<details>
<summary>JSON — pipe in API responses, auto-detect keys as columns</summary>

<p align="center">
  <img src="./docs/assets/demo-json.webp" width="800px" alt="nless JSON demo — auto-detect JSON keys as columns"/>
</p>

</details>

<details>
<summary>Regex — parse raw logs into columns with named capture groups</summary>

<p align="center">
  <img src="./docs/assets/demo-regex.webp" width="800px" alt="nless regex demo — parse raw logs into structured columns"/>
</p>

</details>

<details>
<summary>Pipe mode — use nless as a pipeline stage</summary>

<p align="center">
  <img src="./docs/assets/demo-pipe.webp" width="800px" alt="nless pipe mode — filter, transform, and output as JSON"/>
</p>

</details>

## Why nless?

I frequently need to explore streaming tabular data: server logs, kubectl output, CSV exports, CI pipelines. None of the existing tools had exactly the feature set I wanted, so I built nless.

- **Zero config** — pipe in anything and nless infers the structure.
- **Fast** — written in Rust. A CSV of a million rows is loaded in about a tenth of a second, and a stream of 50,000 lines a second stays sorted, filtered and grouped as it arrives. [How it got there](https://mpryor.github.io/nothing-less/rust-rewrite/).
- **Numbers you can check** — `=` recounts a view from its source lines and shows where every line went: parsed or not, filtered out, grouped. Cells that are not numbers are counted and reported, never guessed at, and a view can be exported as a recipe that rebuilds and checks it later.
- **Stream-native** — built for data that's still arriving, with streaming features like tail mode, arrival timestamps, and time window filtering.
- **Vi-native** — if you know Vim, nless should feel familiar. If you don't, choose from the other built-in keymaps or build your own. 
- **Mouse-friendly** — click column headers to sort, double-click pivot rows to drill in, right-click for context menus, navigate via the menu bar.
- **One tool, many formats** — CSV, TSV, JSON, space-aligned, 22 common log formats, regex, raw. Switch between them without leaving the pager.

## Features

- **Delimiter inference & swapping** — auto-detects CSV, TSV, space-aligned, JSON, and more. Swap with `D`, or use regex with named capture groups. `D` and `d` preview the data as you choose.
- **Filtering & searching** — filter by column, cell value, or search match. Exclude rows. Full-text search with match navigation.
- **Sorting & pivoting** — one-key sort on any column, as numbers, dates or text. Group by composite key with summary view and drill-in, and add sums, averages and other aggregates per group.
- **Streaming & tail mode** — live-updating as new data arrives, with arrival timestamps and time window filtering. An endless stream can be held to its newest N lines (`--max-lines`) or to an amount of memory (`--max-memory 500mb`), with the dropped lines counted, or reading can stop at the limit so that no line is dropped (`--at-limit pause`). `:disconnect` closes an input and lets its writer go, keeping what was read. nless warns before its memory runs out, and `:prof` shows its own memory, speed and work as live bars.
- **JSON & log parsing** — extract nested JSON fields into columns. 22 common log formats (syslog, Apache, HAProxy, Spring Boot, Rails, and more) are detected on load, also behind the prefix that `stern`, `kubectl logs --prefix` or `docker compose logs` puts on each line. Parse anything else with a regex, and save it as a format of your own.
- **Results you can check** — row accounting (`=`) shows where every line of the input went, `V` shows how a view was built, and `:recipe` exports it as a file that `nless --replay` rebuilds and checks without the TUI.
- **Pipe mode** — use nless as a pipeline stage with `Q` to pipe and exit, or `--no-tui` for batch mode. Output as CSV, TSV, JSON Lines, raw lines, Markdown or HTML.
- **Agent control (experimental)** — with `--listen`, an AI agent such as Claude Code can read the view you are looking at and open filtered, grouped or sorted views in a group of its own, with a log of all it did under `o`. Ask it to show you a row and it moves your cursor there. It works through the `nless-mcp` bridge that is installed with nless. See [Agent Control](https://mpryor.github.io/nothing-less/agents/).

<details>
<summary>All features</summary>

- **Buffers** — mutating actions create a new buffer, letting you jump up and down your analysis history.
- **Buffer groups** — open more files (`O`, or several on the command line) or run shell commands (`!`) into separate groups, and switch between them with `{`/`}`.
- **Delimiter swapping** — swap between CSV, TSV, space-aligned, JSON, regex with named capture groups, and raw mode with `D`. The likeliest delimiters come first, and the data previews the highlighted one.
- **Log formats** — 22 built-in formats and your own saved ones, detected on load or chosen with `D` from a list ordered by how well each fits, with a preview. Prefixes added by `stern`, `kubectl logs --prefix`, `docker compose logs` and CRI log files are recognized in front of any of them.
- **Several tables in one output** — an output such as `kubectl get all` opens each table in a buffer of its own; `--table N` picks one.
- **Header control** — `^`, `--header` and `--no-header` say whether the first line names the columns or is a row.
- **Column delimiters** — split a column into more columns using JSON, key=value pairs (`kv`), a log format, regex, or string delimiters with `d`. Name the new columns as they are made, and undo a split with `u`.
- **Filtering** — filter by column (`f`/`F`), exclude (`e`/`E`), across all columns (`|`), or from a search (`&`).
- **Expressions** — `:where latency > 500 && status != 200` filters by a condition over several columns, and `:let seconds = latency / 1000` adds a computed column, in exact decimal arithmetic.
- **Sorting** — toggle ascending/descending sort on any column with `s`. Columns are read as numbers, dates or text, and text sorts in natural order (`web-2` before `web-10`).
- **Searching** — search (`/`), search by cell value (`*`), navigate matches (`n`/`p`).
- **Highlights** — pin a search as a lasting highlight with `+`, several at once in different colors, and manage them with `-`.
- **Pivoting** — group records by composite key with `U`, focused summary view, dive into grouped data with `enter`. Add a sum, average, minimum, maximum or distinct count per group with `:agg sum(amount)`.
- **Time buckets** — count rows per minute, hour or day by a column of timestamps with `:bucket time 5m`, in time order, with the same buckets on every machine. For a stream without timestamps, `:bucket _arrival 1m` goes by when each row was read.
- **Row accounting** — `=` recounts the view from its source lines: how many were read, how many each step took, and whether the counts on screen add up. `a` gives the count, distinct count, sum, average, minimum and maximum of a column, and says how many cells were not numbers.
- **Recipes** — `:recipe` writes how a view is made from its input, with hashes of the input and the result. `nless --replay` rebuilds it without the TUI and says whether the input or the result has changed.
- **Column management** — show/hide columns (`C`, `X`), reorder columns (`<`/`>`), pin columns to the left (`m`).
- **JSON extraction** — promote nested JSON fields to columns with `J`.
- **Shell commands** — run a shell command and pipe its output into a new buffer with `!`.
- **Tail mode** — keep the cursor at the bottom as new data arrives with `t`.
- **Stream limits** — hold an endless stream to its newest lines (`--max-lines`, `:limit 100k`) or to an amount of memory (`--max-memory`, `:limit 500mb`). At the limit the oldest lines go, or reading waits, or the input is closed. `:pause`, `:resume`, `:drop` and `:disconnect` do the same by hand, and `:memory` and `:prof` show what nless holds.
- **Output** — write buffer contents to a file or stdout (`W`) as CSV, TSV, JSON Lines, tab-separated text, a Markdown table or an HTML table, by the file's extension. Copy cell values (`y`).
- **Sessions & views** — save a whole workspace and restore it when the same data is opened again (`S`), or save a buffer's filters, sort and columns as a view to apply to other data (`v`).
- **Marks** — mark a row with `:mark a` and jump back to it with `'a`; `''` returns to where the cursor was.
- **Ex mode** — `:` opens a command prompt for everything above by name (`:sort`, `:filter`, `:agg`, `:set`, `:50%`, …). It suggests commands, then columns, values and whatever else the command takes.
- **Help & settings** — `?` lists every key and command, searchable with `/` by name or by what other tools call it (`cut`, `uniq`, `grep -v`). Its Config tab changes the theme, keymap and status bar in place.
- **Themes & keymaps** — 10 built-in color themes (Dracula, Nord, Gruvbox, etc.) plus custom theme support, switch with `T`. Keymap presets for vim, less and emacs, or your own, switch with `K`.
- **Arrival timestamps** — every row records when it was received. Toggle the `_arrival` column with `A`.
- **Time window filtering** — show only recent rows with `@` (e.g. `5m`, `1h`). Append `+` for rolling windows. Prefix with a column name to filter by parsed timestamps (e.g. `timestamp 5m`).
- **Timestamp parsing & conversion** — auto-detects datetime columns (epoch, ISO 8601, syslog, etc.) for type-aware sorting. Convert formats with `@colname -> target` (epoch, iso, relative, strftime, with optional timezone conversion). Also available from the CLI with `--format-timestamp` / `-F` for batch pipelines.
- **Raw pager mode** — `--raw` or auto-detected. A fast virtual-rendering pager for unstructured text, handling million-line files without columnar overhead.
- **Excluded lines** — view lines that failed to parse or were removed by filters with `~`, with chained accumulation across buffers.
- **Pipe mode** — use nless as a pipeline stage. Interactive exploration with `Q` to pipe and exit, batch mode with `--no-tui`, or `--tui` to force interactive mode.
- **Mouse support** — click column headers to sort, double-click pivot rows to drill in, right-click for context menus, navigate via the menu bar.
- **Merge files** — combine multiple files into a single view with a `_source` column using `--merge`.
- **Agent control (experimental)** — `nless --listen` lets an agent drive the session through `nless-mcp`. It sees what you see, the tabs it opens are in a group of its own and marked `✦`, `o` shows a log of all it did, and it cannot close yours.

</details>

<details>
<summary>Full keybinding reference</summary>

**Buffers**:
- `[1-9]` - select the buffer at the corresponding index
- `L` - select the next buffer
- `H` - select the previous buffer
- `q` - close the current active buffer, or the program if all buffers are closed
- `Q` - pipe current buffer to stdout and exit immediately (pipe mode shortcut)
- `N` - create a new buffer from the original data
- `r` - rename the current buffer
- `M` - merge the current buffer with another buffer

**Groups**:
- `}` - switch to the next buffer group
- `{` - switch to the previous buffer group
- `R` - rename the current group
- `O` - open a file in a new buffer group

**Navigation**:
- `h` - move cursor left
- `l` - move cursor right
- `left` / `right` - move cursor left or right, scrolling along a raw line or a cell wider than the screen
- `j` - move cursor down
- `k` - move cursor up
- `0` - jump to first column
- `$` - jump to final column
- `g` - jump to first row
- `G` - jump to final row
- `w` - move cursor right
- `b`/`B` - move cursor left
- `ctrl+u` / `PageUp` - page up
- `ctrl+d` / `PageDown` - page down
- `c` - select a column to jump the cursor to
- `:N` / `:N%` - jump to a row number, or to a percentage of the way through

**Marks**:
- `:mark a`–`z` - set a mark at the current row
- `'` + `a`–`z` - jump to a mark
- `''` - jump to the previous cursor position

**Column visibility**:
- `C` - prompt for a regex filter to selectively display columns, or `all` to see all columns
- `m` - pin or unpin the current column to the left side of the screen
- `>` - move the current column one to the right
- `<` - move the current column one to the left
- `X` - hide the current column
- `A` - toggle the `_arrival` metadata column showing when each row was received

**Pivoting**:
- `U` - mark the selected column as part of a composite key to group records by, adding a `count` column pinned to the left
- `enter` - while over a composite key column, dive into the data behind the pivot

**Filtering**:
- `f` - filter the current column and prompt for a filter
- `F` - filter the current column by the highlighted cell
- `e` - exclude from the current column and prompt for a value
- `E` - exclude the current column by the highlighted cell
- `|` - filter ALL columns and prompt for a filter
- `&` - apply the current search as a filter across all columns
- `@` - set a time window to show only recent rows (e.g. `5m`, `1h`); append `+` for rolling; prefix with column name for column-based filtering (e.g. `timestamp 5m`); use `->` for format conversion (e.g. `timestamp -> relative`)

**Searching & Highlighting**:
- `/` - prompt for a search value and jump to the first match
- `*` - search all columns for the current highlighted cell value
- `n` - jump to the next match
- `p` - jump to previous match
- `+` - pin the current search as a persistent highlight
- `-` - navigate or manage pinned highlights

**Output**:
- `W` - prompt for a file to write the current buffer to; the format follows the extension (`.csv`, `.tsv`, `.json`, `.jsonl`, `.txt`, `.log`, `.md`, `.html`), and `-` writes to stdout
- `y` - copy the contents of the currently highlighted cell to the clipboard

**Shell Commands**:
- `!` - run a shell command and pipe its output into a new buffer

**Tail Mode**:
- `t` - toggle tail mode
- `x` - reset new-line highlights

**Streams & Memory**:
- `:limit 100k` / `:limit 500mb` - keep the newest lines of each input, by count or by memory (`:limit off` takes the limits off)
- `:limit 100k pause` / `:limit 100k disconnect` - at the limit, stop reading so that no line is dropped, or close the input
- `:pause` / `:resume` - stop and start reading the inputs
- `:drop` - drop the rows read so far
- `:disconnect` - close this tab's input for good, keeping what was read
- `:memory` - show the memory nless holds and what is left
- `:prof` - open a tab of live bars: nless's own memory, speed and work

**Sessions & Views**:
- `S` - open the session menu (save, load, rename, delete)
- `v` - open the view menu (save, load, rename, delete)

**Themes & Keymaps**:
- `T` - open the theme selector
- `K` - open the keymap selector

**Expressions**:
- `:where latency > 500 && status != 200` - filter by a condition over several columns
- `:let seconds = latency / 1000` - add a computed column (exact decimal arithmetic)
- rows an expression can't evaluate are counted and reported, never dropped quietly

**Recipes**:
- `:recipe [path]` - export the view as a recipe: how it's built from the input, plus hashes of the input and the result
- `nless --replay view.recipe.json [file]` - rebuild the table without the TUI, checked against the recording

**Excluded Lines**:
- `~` - view excluded lines (parse failures + filtered rows), with chained accumulation

**Sorting & Aggregations**:
- `s` - toggle ascending/descending sort on the current column
- `a` - show column aggregations (count, distinct, sum, avg, min, max)
- `=` - row accounting: recount the view from its source lines and show where every line went
- `V` - recipe panel: how this view was built, step by step, with its derived columns and row accounting

**JSON**:
- `J` - select a JSON field under the current cell to add as a column

**Delimiter/file parsing**:
- `D` - choose how lines are split: a delimiter, a saved or built-in log format, or what you type (regex with named capture groups, `raw`, `json`, `kv` for key=value lines, or `  ` for double-space aligned output like kubectl); the likeliest come first, and the data previews the highlighted one
- `d` - split a column into more columns using a columnar delimiter (`json`, `kv` for key=value pairs, a log format, regex with named capture groups, or any string); the likeliest come first, rated on the column's values
- `u` - undo the last column split
- `^` - read the first line the other way: as a row, or as the header

**Ex Mode**:
- `:` - open the command prompt, with suggestions for the command and what it takes
- `:sort <col> [asc|desc]`, `:filter <col> <pat>`, `:exclude <col> <pat>` - sort and filter by column name
- `:s/pat/rep/` - substitute in the current column (`:s/pat/rep/g` in all columns)
- `:agg sum(amount), avg(amount)` - in a pivot, add aggregates per group
- `:bucket time 5m` - group rows into time buckets
- `:w [path]`, `:o <path>`, `:q` - write, open, close
- `:set theme <name>`, `:set keymap <name>`, `:set max-lines <N>` - change a setting and save it

**Help**:
- `?` - show the help screen with all keybindings; `/` searches them, and the Config tab changes settings in place
- `#` - type a caption to show over the table for a few seconds (for demos)

**Agents**:
- `nless --listen` - open a local control socket for this session
- `claude mcp add nless -- nless-mcp` - register the bridge with Claude Code, once
- `o` - show the log of what the agent did; again to go back
- `.` - go to the next row the agent marked

**Mouse**:
- Left-click column headers to sort
- Double-click pivot rows to drill in
- Right-click cells, headers, tabs, or groups for context menus
- Click buffer tabs or group bar to switch
- Menu bar for mouse-driven access to all actions

See the [full keybinding reference](https://mpryor.github.io/nothing-less/keybindings/) and [tutorials](https://mpryor.github.io/nothing-less/tutorials/) for more.

</details>

## Contributing

Contributions are welcome! See the [contributing guidelines](CONTRIBUTING.md) for details.

## Alternatives

If nless doesn't have what you need, check out these other great tools:

| | [nless](https://github.com/mpryor/nothing-less) | [VisiData](https://www.visidata.org/) | [csvlens](https://github.com/YS-L/csvlens) | [lnav](https://github.com/tstack/lnav) | [Toolong](https://github.com/Textualize/toolong) |
|---|:---:|:---:|:---:|:---:|:---:|
| **Focus** | Tabular data pager | Data multitool | CSV viewer | Log navigator | Log viewer |
| **Language** | Rust | Python | Rust | C++ | Python |
| Streaming / stdin | :white_check_mark: | :heavy_minus_sign: | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| Delimiter inference | :white_check_mark: | :heavy_minus_sign: | :white_check_mark: | :heavy_minus_sign: [^lnav-csv] | :x: |
| Vi keybindings | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :heavy_minus_sign: |
| Filtering | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :x: |
| Sorting | :white_check_mark: | :white_check_mark: | :white_check_mark: | :heavy_minus_sign: | :x: |
| Pivoting / grouping | :white_check_mark: | :white_check_mark: | :x: | :heavy_minus_sign: | :x: |
| JSON parsing | :white_check_mark: | :white_check_mark: | :x: | :white_check_mark: | :heavy_minus_sign: |
| Log format detection | :white_check_mark: | :x: | :x: | :white_check_mark: | :heavy_minus_sign: |
| Regex column parsing | :white_check_mark: | :white_check_mark: | :x: | :white_check_mark: | :x: |
| Pipe mode | :white_check_mark: | :white_check_mark: | :heavy_minus_sign: | :white_check_mark: | :x: |
| Raw text pager | :white_check_mark: | :heavy_minus_sign: | :x: | :white_check_mark: | :white_check_mark: |
| Themes | :white_check_mark: | :white_check_mark: | :heavy_minus_sign: | :white_check_mark: | :x: |
| SQL queries | :x: | :heavy_minus_sign: [^vd-sql] | :x: | :white_check_mark: | :x: |
| Python expressions | :x: | :white_check_mark: | :x: | :x: | :x: |
| Timestamp parsing | :white_check_mark: | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: |
| Multi-file merge | :white_check_mark: | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: |

:white_check_mark: full support · :heavy_minus_sign: partial · :x: not supported

Last checked December 2026. Corrections are welcome. For what sets nless apart from each tool, and when to choose the other one, see [How nless compares](https://mpryor.github.io/nothing-less/comparisons/).

[^lnav-csv]: In the 0.15.0 beta, for CSV, TSV and similar files whose columns are declared in a format definition, and for metrics CSVs that start with a timestamp column.
[^vd-sql]: On database sources such as SQLite, DuckDB and PostgreSQL, not on other files.
