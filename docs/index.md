# nless

<p align="center">
  <img src="assets/nless-logo.png" width="600px" alt="nless logo"/>
</p>

<p align="center">
  <a href="https://pypi.org/project/nothing-less/"><img src="https://img.shields.io/pypi/v/nothing-less" alt="PyPI"></a>
  <a href="https://github.com/mpryor/nothing-less/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT"></a>
  <a href="https://github.com/mpryor/nothing-less/actions/workflows/ci.yml"><img src="https://github.com/mpryor/nothing-less/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
</p>

**nless** is a TUI pager for exploring and analyzing tabular data with vi-like keybindings. Pipe in anything and nless infers the structure so you can filter, sort, pivot, and reshape without config. Works with CSV, TSV, JSON, logs, and any delimited output, whether it is a file or a stream that is still arriving.

<p align="center">
  <img src="assets/demo.webp" width="800px" alt="nless demo — search, filter, sort, and pivot streaming K8s events"/>
</p>

New here? Start with [Getting Started](getting-started.md), then the [Tutorials](tutorials.md).

## Features

**Reading the data**

- **Delimiter inference** — no configuration needed; nless infers the delimiter from your data and auto-switches when it detects a mismatch
- **Delimiter swapping** — swap between CSV, TSV, space-aligned, JSON, regex with named capture groups, and raw mode on the fly with `D`; the likeliest come first, and the data previews the highlighted one
- **JSON & log parsing** — convert unstructured data streams into tabular data; 22 common log formats are detected on load, or chosen with `D` from a list ordered by how well each fits (syslog, Apache, HAProxy, Spring Boot, Rails, and more), and your own regexes can be saved as formats
- **Logs behind a prefix** — the pod, container and timestamp that `stern`, `kubectl logs --prefix`, `docker compose logs` and CRI log files put in front of each line are recognized together with the format of the rest
- **Kubernetes-friendly** — built for K8s use-cases like parsing streams from kubectl; an output with several tables, such as `kubectl get all`, opens each table in a buffer of its own
- **Column delimiters** — split a column into more columns using JSON, key=value pairs, a log format, regex, or string delimiters; name the new columns as they are made, and undo splits to restore previous columns
- **Header control** — `^`, `--header` and `--no-header` say whether the first line names the columns or is a row
- **Speed** — written in Rust: a CSV of a million rows is loaded in about a tenth of a second (see [The Rust Rewrite](rust-rewrite.md))

**Working with it**

- **Vi-like keybindings** — familiar to any Vim user, minimize keypresses to analyze a dataset; keymap presets for less and emacs, or your own
- **Tabular data toolkit** — filter, sort, search, pivot, and reshape data on the fly; columns sort as numbers, dates or text
- **Expressions** — `:where latency > 500 && status != 200` filters by a condition over several columns, and `:let seconds = latency / 1000` adds a computed column, in exact decimal arithmetic
- **Pivoting** — group records by composite key with a focused summary view, dive into grouped data, and add a sum, average, minimum, maximum or distinct count per group
- **Time buckets** — count rows per minute, hour or day by a column of timestamps with `:bucket time 5m`; the same file gives the same buckets on every machine, and `:bucket _arrival 1m` covers streams without timestamps
- **Buffers** — mutating actions create a new buffer, letting you jump up and down your analysis history
- **Buffer groups** — open additional files or run shell commands into separate buffer groups, switch between them with `{`/`}`; `--merge` reads several files as one, with a `_source` column
- **Column pinning** — pin columns to the left with `m` so they stay visible during horizontal scrolling
- **Highlights** — pin several searches as lasting highlights, each in its own color, with `+`
- **Marks** — set named marks at rows with `:mark a`–`z`, jump with `'a`–`z`, and `''` to return to the previous position
- **Ex mode** — `:` opens a command prompt that suggests commands, then the columns, values and whatever else each command takes
- **Mouse** — click a header to sort, double-click a pivot row to drill in, right-click for a menu, or use the menu bar

**Streams**

- **Streaming support** — stay up-to-date as new data arrives on stdin, with arrival timestamps, time window filtering, and timestamp parsing
- **Arrival timestamps** — every row records when it was received; toggle the `_arrival` column with `A`
- **Time window filtering** — show only recent rows with `@` (e.g. `5m`, `1h`); append `+` for rolling windows; prefix with a column name (e.g. `timestamp 5m`) to filter by parsed timestamps
- **Timestamp parsing & conversion** — auto-detects datetime columns (epoch, ISO 8601, syslog, etc.) for type-aware sorting; convert formats with `@colname -> target` (epoch, iso, relative, strftime, with optional timezone conversion)
- **Stream limits** — hold an endless stream to its newest lines (`--max-lines`) or to an amount of memory (`--max-memory`); at the limit the oldest lines go, or reading waits so that nothing is dropped, or the input is closed. `:memory` and `:prof` show what nless itself holds (see [Memory](keybindings.md#memory))

**Results you can check**

- **Row accounting** — `=` recounts a view from its source lines and shows where every line went, and whether the counts on screen add up (see [Row accounting](keybindings.md#row-accounting))
- **Exact aggregates** — sums and averages are worked out in decimal arithmetic, and cells that are not numbers are counted and reported, never guessed at (see [Aggregations are exact](keybindings.md#aggregations-are-exact))
- **Excluded lines** — press `~` to see rows that failed to parse or were removed by filters, with chained accumulation
- **Recipes** — `:recipe` writes how a view is made from its input, and `nless --replay` rebuilds it without the TUI and says whether the input or the result has changed (see [Recipes](keybindings.md#recipes))

**Around it**

- **Pipe mode** — use nless as a pipeline stage; `Q` quits immediately (piping output in pipe mode), batch mode with `--no-tui`, or `--tui` to force interactive mode; output as CSV, TSV, JSON Lines, raw lines, Markdown or HTML
- **Sessions** — save and restore your complete workspace state including filters, sort, highlights, delimiter, cursor position, and multiple buffer groups
- **Views** — save reusable analysis patterns (filters, sort, columns) and apply them to any dataset; undo to restore your previous state
- **Help & settings** — `?` lists every key and command, searchable with `/` by name or by what other tools call it (`cut`, `uniq`, `grep -v`), or by one key or command to see what it does (`b`, `:sort`); its Config tab changes the theme, keymap and status bar in place
- **Themes & keymaps** — 10 built-in color themes (Dracula, Nord, Gruvbox, and more) plus custom theme support; configurable keymap presets
- **Agent control (experimental)** — with `--listen`, an AI agent such as Claude Code can read the view you are looking at and open filtered, grouped or sorted views in a group of its own, with a log of all it did under `o`, and move your cursor to a row you ask to be shown (see [Agent Control](agents.md))

## Demos

### CSV

Open a file, search, filter, sort, and pivot.

<p align="center">
  <img src="assets/demo-csv.webp" width="800px" alt="nless CSV demo — open a file, search, filter, sort, and pivot"/>
</p>

### JSON

Pipe in API responses; the keys become columns.

<p align="center">
  <img src="assets/demo-json.webp" width="800px" alt="nless JSON demo — auto-detect JSON keys as columns"/>
</p>

### Regex

Parse raw logs into columns with named capture groups.

<p align="center">
  <img src="assets/demo-regex.webp" width="800px" alt="nless regex demo — parse raw logs into structured columns"/>
</p>

### Pipe mode

Use nless as a stage of a pipeline.

<p align="center">
  <img src="assets/demo-pipe.webp" width="800px" alt="nless pipe mode — filter, transform, and output as JSON"/>
</p>

## Why nless?

As a kubernetes engineer, I frequently need to interact with streaming tabular data — `k get pods -w`, `k get events -w`, etc. I wanted a TUI tool to quickly dissect and analyze this data, and none of the existing alternatives had exactly what I wanted. So I decided to build my own tool, integrating some of my favorite features from other similar tools.

This project is not meant to replace any of the tools mentioned below. Instead, it brings its own unique set of features to complement your workflow.

## Alternatives

Shout-outs to all of the below wonderful tools! If nless doesn't have what you need, they likely will:

- [visidata](https://www.visidata.org/)
- [csvlens](https://github.com/YS-L/csvlens)
- [lnav](https://github.com/tstack/lnav)
- [toolong](https://github.com/Textualize/toolong)

[How nless compares](comparisons.md) explains what sets it apart from each, and when to choose the other one.
