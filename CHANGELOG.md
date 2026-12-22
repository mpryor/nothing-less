# Changelog

## 2.2.0 (2026-12-22)

### Feat

- `D` lists every way to split the lines, as `P` did: the delimiters, your saved log formats and the built-in ones, and what you typed before, the likeliest first with its confidence and columns. Type to narrow the list, or type a delimiter or regex that is not in it; the table previews the highlighted one, and Enter applies it. `P` opens the same prompt, so one key does it all; in the less keymap `P` is still the previous tab
- choosing the delimiter a tab is split by already leaves the view as it is
- `d` rates its choices on the column's values, as `D` does on the lines: the delimiters, `json`, `kv` and the log formats in one list, the likeliest first with its confidence
- `d` with `json` or `kv` makes a column of every key in the column, not only those of the cell under the cursor
- `kv` splits whole lines of `key=value` pairs, in `D`, with `-d kv`, in sessions and for agents: a column for each key in the lines so far. `D` lists it first when the lines hold pairs

### Fix

- a quoted `key="value with spaces"` keeps its spaces in a `kv` split; it was cut at the first space
- `d` no longer offers `raw`, which copied the column

## 2.1.3 (2026-12-22)

### Feat

- an agent can tell whether a tab's rows can still change: `nless_list_sessions` and `nless_get_view` give each tab's `input`, which is `streaming`, `following`, `paused`, `ended`, `disconnected` or `none`. For a disconnected input, `nless_get_view` also gives the line it was closed at and the lines read after a limit that were not kept
- `nless_disconnect` stops reading a tab's input for good, as `:disconnect` does, when you ask an agent to

## 2.1.2 (2026-12-22)

### Feat

- when nless-mcp and an nless session are different versions, as after an upgrade with either still running, `nless_list_sessions` says which to restart, and a tool the session does not have fails with an error that names both versions, where it said `unknown method`

## 2.1.1 (2026-12-21)

### Feat

- a new log format, `HAProxy`, reads a log of HTTP and TCP lines together, such as a router's with TLS passthrough routes: the columns only HTTP lines have are empty on a TCP line. A log of one kind is still `HAProxy HTTP` or `HAProxy TCP`

### Fix

- HAProxy lines behind a collector's prefix are read as HAProxy: with tabs between its fields, the host twice, and the accept time without brackets. They opened as tab-separated columns
- `0` goes back to the first column of a grouped view, where the view stayed scrolled to the right: its first columns are pinned

## 2.1.0 (2026-12-21)

### Feat

- an agent works in a buffer group of its own, named after it, such as `✦ claude-code`, and no longer notifies you of each thing it does: `o` or `:audit` opens a log of every request it made, with the result. A view whose numbers do not add up is still a notice
- an agent can show you a row (`nless_show_row`): the cursor goes to it, and it is marked with a note. `''` goes back, `.` goes to the next row it marked, and `:delmarks!` takes the marks away
- an agent can read the lines that did not parse (`nless_get_unparsed`), and split the lines another way, in a view of its own (`delimiter` and `header` of `nless_create_view`) or, when you ask for it, in your tab (`nless_set_delimiter`)
- an agent can read and use the tabs of any group, by `group`
- a session has the group of an agent and its views, and can be loaded on another file of the same kind: from the menu, nless asks whether to use what is open or the file it was saved with, and names what does not fit
- the search of the help shows what one key is bound to when you type only that key, such as `b`, or that it is not bound, and one command when you type it with its colon, such as `:sort`

### Fix

- `netstat` on macOS opens with a tab for each of its tables, each with its own columns, where it opened as one tab of raw or badly split lines; so do other outputs with short or empty tables under one another
- the columns of a grouped view no longer change width back and forth while new lines come in, which made the view jump from side to side: they only grow

## 2.0.3 (2026-12-21)

### Feat

- the buffer bar and the group bar keep the current one in view when they do not all fit: an end that leaves some out shows `‹` or `›`, which can be clicked, and a name too long for the bar is cut with `…`

### Fix

- lines from `stern`, `kubectl logs --prefix` and `docker compose logs` open with their own columns (`pod`, `container`, `message`), also around a log format that fits the rest of the line, where they could open by a guessed pattern with columns such as `field_4189`
- the columns a guessed pattern cannot name are `field1`, `field2`, and its notice says what `P` does: "press P to choose a format, or to name and save this one"
- "Rename buffer" and "Close buffer" in the right-click menu of a tab act on the buffer that was clicked, where they acted on the one in view

### Perf

- split a column by `key=value` in 0.25 s on a million lines where it took about 8 s, on an 8-core desktop

## 2.0.2 (2026-12-21)

The same keys, commands and output as 2.0.1, faster. The times are from an 8-core desktop.

### Perf

- `--no-tui` writes its output several times faster and in far less memory: a CSV file of a million rows in 0.18 s and 273 MB where it took 1.44 s and 1.2 GB, sorted in 0.27 s where it took 1.71 s; ten million rows in about 1 s and 2 GB where they took 12 to 17 s and 10.5 GB
- sort a million rows by a text column in 47 ms where it took 600 ms, and by a number column in 28 ms where it took 115 ms
- group a million rows into 632,000 groups in about 65 ms where it took 237 ms
- filter a million rows in about 21 ms where it took 265 ms
- a column with at most 256 different values is filtered and grouped by its values, not row by row, from the second time it is used: grouping a million rows by such a column takes 2 ms where it took 11 ms, and ten million 14 ms where they took about 100 ms
- load a file of a million rows in 49 ms where it took 70 ms, and a million JSON lines in 69 ms where they took 132 ms
- keep up with a fast stream with less work: 50,000 lines a second into sorted, filtered and grouped views of 500,000 rows take 30 ms of work a second where they took 151 ms, and the longest pause for a batch is 8 ms where it was 77 ms

## 2.0.1 (2026-12-20)

The same program as 2.0.0.

### Fix

- PyPI has the source package again, which 2.0.0 went out without: on a system with no ready-made package, such as Alpine, pip builds nless from source, which needs Rust; with 2.0.0 it installed 1.18.0, the Python version, or found nothing to install

## 2.0.0 (2026-12-20)

nless is now written in Rust. The keys, commands, options, config files,
sessions, views and recipes are the same as before.

### Feat

- ship as a self-contained program; Python is no longer needed to run it
- load and update views much faster: a CSV file with a million rows opens in under a second, and sorting, filtering and grouping it each take well under a second on an 8-core laptop
- split a file's lines into columns several times faster in the TUI, for every delimiter, for a regex with groups (the built-in log formats too) and for JSON: on an 8-core desktop a million JSON lines open in 0.15 s where they took 0.44 s, and a Spring Boot log of a million lines in 0.1 s where it took 0.43 s. `--no-tui` is as fast as before
- search keybindings and ex-mode commands in the help screen, by their words in any order and form (`columns splitting` finds `Split column`) and by what other tools call them (`cut`, `awk`, `grep -v`, `uniq`, `order by`, `yank`, `freeze`)
- edit settings from the help screen's Config tab
- open each table of an output that holds several (`kubectl get all`, `netstat -an`) in a buffer of its own, named by the title above it or `table 2`, `table 3`; a notice says at which line the first ends. `--table N` shows the Nth first, and with `--no-tui` writes it instead of the first
- choose any saved format, built-in format or delimiter from one list with `P`, sorted by confidence, with a live preview of the highlighted one
- offer the prefixes of stern, kubectl, docker compose and CRI logs with `P`, alone and combined with each log format that matches the rest of the line
- split a single column by a saved or built-in log format with `d`
- preview the lines under a delimiter while choosing or typing it with `D`, and say so when it splits nothing or few of the lines fit it
- preview the new columns while choosing or typing what to split a column by with `d`, and scroll to them
- scroll a preview with page up, page down, shift and the arrow keys, or the mouse
- scroll sideways with the left and right arrow keys, also along a raw line or a cell wider than the screen, and with a sideways wheel
- rename the columns of an auto-detected format when saving it
- detect HAProxy HTTP, HTTPS and TCP logs
- list the delimiters for `D` sorted by confidence, as `P` does, with those typed before and `json`
- keep the first line as a row when a table has no header (`mount`, `du -sh *`, `wc -l *`, `ls -l`, `/proc/meminfo`, a file of numbers): the columns are named `col1`, `col2`, … and a notice says so, where the first row used to be taken for the header. A first line of plain words over plain words is still the header
- hold an endless stream to the newest N lines with `--max-lines N`, `:limit N` in a run, or `:set max-lines N` saved for every run. The status bar counts the lines dropped from the first one, and row accounting says that they are in no count. `:drop` clears the rows read so far, `:pause` and `:resume` stop and start reading. Nothing is dropped unless a limit is set
- hold nless to an amount of memory with `--max-memory 500mb`, `:limit 500mb` in a run, or `:set max-memory 500mb` saved for every run: it reads what the process holds and keeps the newest lines that fit, dropping the oldest as new ones come. The dropped lines are counted as with `--max-lines`, and both limits can be set. A file larger than the limit is read without going over it: a 1.5 GB CSV file under `300mb` stays under 320 MB
- stop reading at a limit in place of dropping the oldest lines, with `--at-limit pause`, `:limit 100k pause` (or `:limit 500mb pause`) in a run, or `:set at-limit pause` saved for every run. Every line read is kept; the status bar says `Full: reading waits` and the input waits, as for `:pause`, until `:limit <more>`, `:drop`, `:limit drop` or `:limit off` makes room
- `:disconnect` closes the input of the current tab for good and keeps what was read. Where `:pause` leaves a pipe's writer waiting in a write, this lets it go: it gets a broken pipe, a command opened with `!` is told to end, and a file is no longer followed. `--at-limit disconnect` (`:limit 100k disconnect`, `:set at-limit disconnect`) does it when a limit is reached, so a stream is read up to the limit and then let go. The status bar says `Disconnected`, with the count of lines read past a limit that were not kept
- `--max-lines` takes `100k` and `2m` as `:limit` does, and a file read under it is no longer held whole in memory before its oldest lines go: a 1.5 GB CSV file under `--max-lines 100k` takes 450 MB at the most where it took 3.2 GB, and is read as fast
- give memory back to the system once a file has been read: nless held about twice what its rows take (730 MB for a 148 MB CSV file) until the next thing it did, and now settles at what they take (390 MB) within a second
- `:prof` opens a tab that watches nless itself, a reading a second: a bar each for the memory it holds and what fills it (lines, columns, views, the rest), the lines and text read, what waits to be taken in, processor time, how long the main loop works and draws, and its slowest turn, each with the readings before it as a line of marks. `:prof table` shows the readings as rows to sort, filter and write out
- help with the arguments of a command in the `:` prompt, where it only suggested the commands and a few of their arguments. A line above the suggestions shows how the command is written, the argument being typed in bold and what it is beside it (`sort <column> [asc|desc]  the column to sort by`), also for a command with nothing to suggest (`:mark`, `:s/…/…/`). The suggestions now cover `:limit` (sizes, units for a number typed, and what to do at the limit), `:prof`, `:recipe`, `:delmark` (the marks there are) and `:w -`, and each says what it does where a word alone would not (`limit 500mb pause — at the limit, stop reading: nothing is dropped`). `:where` and `:let` are completed a piece at a time: a column or function, a comparison, the values of the column compared (numbers bare, text in quotes), then `&&` or `||`
- watch nless's own memory against what the machine or container has left: a warning when it gets short, a question when it is nearly full (keep the newest half, drop the rows, pause, or carry on), and a pause in reading when it is full. `:memory` shows what is held, what takes it, and how long the growth leaves
- say what the first line is when nless reads it wrongly: `--header` and `--no-header` on the command line (in the TUI and with `--no-tui`), `^` in the TUI to read it the other way, and `:header` / `:noheader`. The choice stays when the delimiter changes; sessions and recipes record how the first line was read, and those saved before read it as the header it was then

### Fix

- show the new rows of a fast stream in green: above about 100,000 lines a second no row was ever marked, because the stream never looked like it had finished loading. A source that stops between its writes is now taken as live at any rate
- keep the command when a suggestion is taken for `:w`, `:o` or `:delim`: the suggestion was the file or delimiter alone, so Tab or Enter on it replaced `w out.csv` with `out.csv`, which is no command
- suggest the second argument after a column in quotes: `:sort "took ms" ` offered nothing, and `:filter "took ms" ` no values
- show log lines that start with a bracket (`[08:00:00.000] ...`, `[INFO] ...`) as they arrive: they were taken for the start of a JSON array and held back two seconds at a time
- show a big file's columns at their full width as soon as it has loaded; they could stay as narrow as its first rows until a key was pressed
- detect columns separated by two or more spaces as such (`space+`) also when a single space would split the first lines alike, so a value with a space further down stays in one cell
- detect a table under title lines that do not split, instead of opening it as `raw`
- read a table under a title of several words (`Active Internet connections (only servers)`) with its own header, instead of taking the title for the header
- read a `space` table the same when the delimiter is given with `-d` or chosen with `D` as when it is inferred: going to another delimiter and back no longer loses rows or splits `Mounted on` in two
- rate `space` in the `D` list by the columns the table is read with
- keep the header of a table whose header names a column in two words over cells of several (`Date Modified` in `eza -lh`), instead of leaving it out as a line above the table
- read an aligned table by its header: a column is what stands under a name, so a cell of several words (`Virtual Disk` in `lsblk`, a date in `lastlog`, `ps -eo lstart` and `systemctl list-timers`, a description in `systemctl list-units`), a cell left empty (`docker ps` without ports, `loginctl` without a seat, `ss` without a process) and a name of two words (`Peer Address:Port`, `CONTAINER ID`) stay in their column
- end such a table at a blank line that is followed by lines not laid out like its rows (the legend and the count under `systemctl list-units`): they are counted as skipped instead of read as rows, or instead of the table being split on every space
- end a table where the next one starts without a blank line between: at a title that is no row of it, over a header of other columns (`Active UNIX domain sockets` in `netstat -an`, whose rows were read as connections cut at the wrong places, or the whole output opened as `raw` where little was connected). `--no-tui` says on stderr where the table ends and which `--table` reads the next
- read the first table of `kubectl get all` as it reads alone (`space+`), not by lines of the tables under it
- keep a row whose last cells are one space apart in a `space+` table (`enabled-runtime disabled` in `systemctl list-unit-files`), instead of skipping it
- read plain `ps` output with all its rows and columns, and other indented tables without skipping their rows
- read a table under the summary a command prints first (`top`, `w`, `ss -s`, `vmstat`, the legend of `dpkg -l`): the lines above are left out and counted, in the TUI and with `--no-tui`, instead of being taken for the header or leaving the table `raw`
- read a table whose first column has no name (`free`), one with a tree in its first column (`findmnt`), and one where a single cell is far longer than the rest (a long command in `ps aux` or `ps -ef`)
- read `PCPU` and `WHAT` in `w` as two columns when a command has several words: the last name stands one character left of its values
- leave out the rule under a header (`pip list`, `psql`) instead of reading it as a row, and infer the delimiter from the other lines, so a `psql` result of one row is split at its `|`
- read a table drawn with borders (`+---+` and `|`, Markdown, the box lines of `sqlite3 -box`) by its cells, without empty columns at the edges or rows of dashes; `│` is offered by `D` and `P` for such a table
- rate a table drawn with borders by its cells in the `D` and `P` lists: `| 98%: 3 columns`, where the lines drawn in it and what is outside the bars counted against it (`49%: 5 columns`)
- keep a value whole when it is wider than its column in a row further down than the lines the columns are taken from: a size written to the right (`931.5G` in `lsblk` was cut into `0 93` and `1.5G`) stays the size, and a value that pushes the rest of its row right (an IPv6 address in `netstat`, a long name in `conda list`) leaves each value after it in its own column, where the row was cut mid-word or left out
- read a table by its columns when such a row is among the lines the columns are taken from (a long IPv6 address near the top of `netstat -tuln`, or two in one row), where the whole output opened as `raw`: the columns are those of the other rows, when no more than one row in four is pushed
- open lines that are not a table as `raw` instead of splitting them: sentences with commas (`lspci`), a tree (`cargo tree`), times in padded brackets (`dmesg`, which was also taken for a JSON array), names set against their colons (`timedatectl`, `hostnamectl`), and several headers without rows (`ipcs`)
- list the delimiter in use first with `D` when the other of `space` and `space+` also finds the header
- split `a | b | c` at the pipes, not at the spaces around them
- keep the title lines above a table when switching to `json` finds no JSON
- take the first line of the table, not a title above it, as the header when switching the delimiter with `D` or `P`
- read pretty-printed JSON when switching a raw view to `json` with `D` or `P`
- keep a delimiter chosen with `D` or `P` while the first lines are still coming in
- show the columns that `d` splits raw lines into
- highlight new rows while tailing when the cells have no other styling
- keep a detected log format when a stack trace arrives early
- open a single line of words (`uptime`, `date`, `uname -a`, `id`) as `raw` with the line as its one row, in the TUI and with `--no-tui`, where its words were taken for the names of columns with no rows under them. One line split by commas, tabs or another delimiter is still a header
- take `\s+` given with `-d` or typed at `D` as `space`, and `\s{2,}` or `\s\s+` as `space+`, where the characters themselves were looked for in the lines and nothing was split
- read the first lines of a slow stream again as more arrive: a header that came alone, or a line or two of a command that prints slowly, were taken for whatever they looked like and stayed that way (a `kubectl` header as `space`, a first row as the header, `timedatectl` as a table). Until 15 lines are in, or the stream ends, each batch is read together with the lines before it, and the tab says `Read again with N lines in: …` when the reading changes; a tab that was sorted, filtered or otherwise changed in the meantime is left as it is
- detect Apache and nginx access logs whose lines all have the same number of words
- read a CSV file as CSV when its cells hold many words
- keep CSV files and other tables as they are when a broad saved format also matches their lines
- read JSON arrays and pretty-printed JSON in batch mode
- read a log by its format with `--no-tui`, as the TUI does when it opens the file: an access log, syslog or Spring Boot log comes out in the format's columns and the format is named on stderr, where the lines used to be split at spaces or printed as they were; lines that do not match (a stack trace) are left out and counted on stderr
- take the delimiter with `--no-tui` from the same lines of a file as the TUI (some from its start, middle and end, where it was the first twenty), so the two agree on `last`, `ss` and other output with a note under its rows
- read .tsv files in the TUI
- work out the columns again after switching to the space delimiter

### BREAKING CHANGE

- the `nless` Python module is gone: `import nless` no longer works
- there are ready-made packages for macOS and for Linux with glibc, on x86-64 and ARM; elsewhere, such as Alpine, pip builds nless from source and needs Rust (from 2.0.1; PyPI has no source package for 2.0.0)

## 1.18.0 (2026-12-17)

### Feat

- v1.5 — agent control API and audit (#79)

## 1.17.0 (2026-05-08)

### Feat

- add nless shim package and publish workflow

## 1.16.2 (2026-05-08)

### Fix

- show correct clipboard install hint on Wayland

## 1.16.1 (2026-05-08)

### Fix

- unify markdown/html export code path, add tests and CLI choices (#63)

## 1.16.0 (2026-05-08)

### Feat

- add Markdown and HTML export formats (#62)

## 1.15.1 (2026-04-03)

### Fix

- bump unique perf baseline and harden homebrew release step

## 1.15.0 (2026-03-27)

### Feat

- marks, kv delimiter, column naming wizard, undo column splits
- replace splittable-column indicator ⋯ with ⑃
- nested column splitting + UX improvements

## 1.14.0 (2026-03-20)

### Feat

- replace BSD sed with Python for homebrew sha256 replacement

## 1.13.0 (2026-03-20)

### Feat

- auto-update homebrew formula on release

## 1.12.0 (2026-03-20)

### Feat

- natural sort for string columns and recommend pipx in README

## 1.11.0 (2026-03-19)

### Feat

- --format-timestamp CLI arg, :N% jump, and docs update
- explicit column time windows and timestamp format conversion
- eager column type inference with type-aware sort and aggregations
- ex mode UX improvements
- tab/shift-tab cycles through autocomplete and select suggestions
- infer delimiter for unparsed buffer instead of hardcoding raw

### Fix

- bump load perf baseline to 0.35s to reduce CI flakiness
- expand tabs in raw delimiter and use RawPager for unparsed buffer
- prevent pinning columns beyond half the viewport width
- pinned column scrolling, back pressure threshold, and rawpager cell-width trim
- prefer space+ over space when it has better field count agreement
- mark COUNT metadata column as computed to prevent split_line overflow
- use correct split function in space+ delimiter strategy detection

## 1.10.4 (2026-03-19)

### Fix

- improve space-delimiter inference for prose and edge cases

### Refactor

- performance optimizations, DRY extractions, and code cleanup

## 1.10.3 (2026-03-19)

### Fix

- ex-mode :open uses add_group instead of missing _open_new_group

## 1.10.2 (2026-03-19)

### Fix

- correct cli_args import path in ex-mode
- include CHANGELOG.md in package for release notes screen

## 1.10.1 (2026-03-19)

### Fix

- add missing packaging dependency

## 1.10.0 (2026-03-19)

### Feat

- infer space-aligned command output (ps aux, lsof, df -h, netstat, ls -la)
- ex-mode command dispatcher with autocomplete
- regex find-and-replace substitution on cell values
- themed getting started screen — For jerr
- README overhaul, demo GIFs, --demo mode, and caption overlay
- PyPI update check, double-click pivot drill-in, and tab-click buffer sync
- themed status format, group context menu, menu hover colors, positioning fixes
- click-to-sort headers, hover highlights
- context menu, menu bar, mouse support, and buffer.py reorg
- log pattern inference, context menu, mixin refactors, and datatable enhancements
- auto-detect log formats on initial load
- **wip**: log pattern inference, context menu, and datatable enhancements

### Fix

- status bar empty on new buffer, add missing menu actions

## 1.9.0 (2026-03-13)

### Feat

- multi-file buffer groups, merge delimiter conflict detection, and JSON extraction fixes
- add views with undo, report skipped settings, and fix filter case sensitivity
- persist computed columns in sessions and fix session loading bugs

## 1.8.0 (2026-03-11)

### Feat

- menu UX — icons, labels, and separators
- session save/restore for multi-group sessions
- highlight menu enhancements — recolor, match counts, duplicate prevention
- column aggregations — press `a` to show count, distinct, sum, avg, min, max
- infer output format from file extension in W (write to file)
- explicit pipe-and-exit with Q, --tui flag, and docs update
- improved pipe support — interactive pipe mode, batch mode, and output formats (#35)
- column pinning — press m to freeze columns to the left during horizontal scrolling
- scan for matching lines when manually switching delimiter
- prompt to save custom log format before applying delimiter

### Fix

- column unpin breaking render positions for < and > movement
- use full terminal size when stdout is piped
- preserve preamble lines skipped by find_header_index on delimiter switch
- column selection by cursor index after filtering + splitting

## 1.7.0 (2026-03-10)

### Feat

- prompt to save custom log format before applying delimiter

## 1.6.0 (2026-03-10)

### Feat

- **Improved pipe support** — nless now works as a middle stage in Unix pipelines. Interactive pipe mode auto-writes the current buffer to stdout on quit; `--no-tui` batch mode applies CLI transforms (`-f`, `-s`, `-u`, `-c`) without opening the TUI; `--output-format` / `-o` controls output format (`csv`, `tsv`, `json`, `raw`)
- **Column pinning** — press `m` to pin/unpin columns to the left side of the screen; pinned columns stay visible during horizontal scrolling, with a visual separator and `P` label in the header
- auto-detect log formats with P, custom format persistence, and regex wizard docs
- regex delimiter builder wizard for unnamed capture groups
- add autocomplete suggestions to time window prompt

### Fix

- preserve preamble lines skipped by find_header_index on delimiter switch
- scan for matching lines when manually switching delimiter
- delimiter inference picks space over comma for CSV with spaces in data

## 1.5.0 (2026-03-09)

### Features

- **Raw pager mode** — `--raw` flag or auto-detected when no delimiter is found; renders unstructured text in a virtual-rendering ScrollView optimized for million-line files
- **Fast incremental raw loading** — raw mode uses chunked incremental loading, showing data immediately instead of buffering everything
- **Header detection** — files with leading non-tabular lines (e.g. a JSON preamble before CSV data) automatically skip to the correct header row
- **Pretty-printed JSON flattening** — multi-line JSON objects and arrays are collapsed into JSONL for tabular display
- **Delimiter consistency scoring** — improved delimiter inference with cross-line field count agreement, reducing false positives on source code and config files
- **Cross-version performance benchmarks** — automated performance history tracking across releases
- **Back pressure detection** — status bar indicators when the streaming pipeline is under load
- **Coalesced deferred rebuilds** — chained table rebuilds during streaming are batched for smoother updates
- Show delimiter history in autocomplete dropdown

### Performance

- Populate parsed-row cache during incremental loading instead of recomputing on scroll
- Optimize streaming rebuild pipeline to reduce redundant work

### Fixes

- `~` (unparsed logs) no longer crashes when the source buffer has been closed
- `@` time window ceiling resets correctly when switching windows
- Raw pager uses themed background color (`row_even_bg`) to visually distinguish from normal `less`
- Escape Rich markup in raw pager lines so tags like `[INFO]` render as text
- Remove zebra striping from raw pager mode for cleaner appearance

## 1.4.0 (2026-03-09)

*This was a short-lived release; its planned features shipped in v1.5.0 instead.*

## 1.3.0 (2026-03-06)

### Features

- **Arrival timestamps** — every row records when it was received; toggle the `_arrival` metadata column with `A`
- **Time window filtering** — press `@` to show only rows from the last N seconds/minutes/hours (e.g. `5m`, `1h`, `30s`); append `+` for rolling windows that continuously drop expired rows
- **CLI arguments** — `--tail` to start in tail mode, `--time-window`/`-w` to set a time window on startup, `--columns`/`-c` to filter visible columns with a regex
- **Excluded lines rework** — `~` now shows all excluded rows (both parse failures and filter removals, not just parse failures); chained `~` buffers accumulate exclusions from all ancestor buffers; unparsed buffer stays updated with streaming data
- **Smarter delimiter inference** — auto-switch when a mismatch is detected mid-stream; show skipped row count in status bar
- **Double-space delimiter** (`space+`) — `D` → `space+` or `  ` for data like kubectl output where single spaces appear within field values
- **Action queueing** — user actions (filter, sort, etc.) during a loading operation are queued and applied when loading completes, instead of being rejected
- Flash notification when a delimiter change clears active filters

### Fixes

- Prevent double lines when switching delimiter to raw
- Filters now match text that looks like Rich markup tags (e.g. `[INFO]`, `[error]`)
- JSON delimiter switch from raw/regex uses first data row as header instead of losing it
- `view_unparsed_logs` handles parse errors gracefully for JSON/CSV delimiters
- One-shot time window no longer re-evaluates; cursor no longer scrolls behind the header row; page up/down works correctly at boundaries

## 1.2.0 (2026-03-05)

### Features

- **Buffer groups** — open multiple files or shell commands in separate groups, switch with `{`/`}`
- **Open file** — press `O` to open a file from within the app with path autocomplete
- **Configurable keymaps** — 3 built-in presets (vim, less, emacs); custom keymaps via `~/.config/nless/keymaps/`; switch interactively with `K`
- **Theming system** — 10 built-in color themes (Dracula, Nord, Gruvbox, Solarized, Catppuccin, and more); custom themes via `~/.config/nless/themes/`; switch interactively with `T`
- **Customizable status bar** — format string with Rich markup and theme color variables in `config.json`
- **Config viewer** — press `?` and navigate to the Config tab to see current settings and file path
- **Stream status icons** — animated `⏵` for running commands, `✓` on completion, `📄` for files
- **Loading indicators** — spinner and progress feedback for heavy operations (filtering, sorting, pivoting)

### Performance

- Optimize sort pipeline for 100K+ row datasets

### Fixes

- Fix resize handling and status bar spacing
- Fix shell command stream race condition causing doubled lines

## 1.1.1 (2026-03-04)

### Fixes

- Auto-detect JSON delimiter for JSONL and JSON array input

## 1.1.0 (2026-03-04)

### Features

- **Pivot focused view** — pivoting now hides non-key columns for a cleaner summary; columns reappear automatically when new data streams in
- **Exclude filters** — press `e`/`E` to exclude rows matching a value (inverse of `f`/`F`)
- **Reset highlights** — press `x` to clear new-line highlighting after reviewing streamed data
- **Documentation site** — full docs at [mpryor.github.io/nothing-less](https://mpryor.github.io/nothing-less/)

## 1.0.1 (2026-03-04)

### Fixes

- Fix compatibility with newer versions of Textual

## 1.0.0 (2026-03-03)

Initial stable release.

- **Tabular data pager** with vi-like keybindings built on the Textual framework
- **Delimiter inference** — auto-detects CSV, TSV, pipe, space-aligned, and JSON formats
- **Regex delimiters** — parse unstructured data with `D` using Python named capture groups
- **Column delimiters** — split a column into sub-columns with `d` using JSON, regex, or string delimiters
- **JSON support** — `D` → `json` for object log lines; `J` to extract nested JSON fields as columns
- **Filtering** — `f`/`F` to filter by column, `|` to filter across all columns, `&` to apply search as filter
- **Searching** — `/` to search, `*` to search by cursor word, `n`/`p` to navigate matches
- **Sorting** — `s` to toggle ascending/descending sort with numeric-aware ordering
- **Pivoting** — `U` to group by column with a `count` column; ++enter++ to drill into grouped data
- **Streaming** — real-time data from stdin pipes with new-line highlighting and tail mode (`t`)
- **Shell commands** — `!` to run a command and pipe output into a new buffer
- **Multiple buffers** — `N` to create, `L`/`H` to switch, `1`–`9` to jump, `q` to close
- **Clipboard** — `y` to copy cell contents
- **Export** — `W` to write the current view to a file or stdout (`-`)
- **CLI flags** — `--delimiter`, `--filters`, `--exclude-filters`, `--unique`, `--sort-by`

## 0.7.0 (2026-03-03)

### Performance

- Move data processing and column-width computation off the main thread so the UI stays responsive during large loads
- Non-blocking heavy operations (filter, sort, pivot) with loading indicator
- Filter rows early during buffer copy instead of copying everything then filtering
- Subscribe to streams without replaying history, reducing memory and startup time
- Add automated performance regression tests with baseline tracking

## 0.6.0 (2025-10-08)

### Features

- **Numeric-aware sorting** — columns containing numbers sort numerically instead of lexicographically (e.g. `2` before `10`)

## 0.5.3 (2025-10-07)

### Fixes

- Fix config file initialization when the file is empty

## 0.5.2 (2025-10-07)

### Fixes

- Fix crash when initializing an empty config file

## 0.5.1 (2025-10-03)

### Fixes

- Fix external command (`!`) streaming not delivering output

## 0.5.0 (2025-10-02)

### Features

- Permanently dismiss the getting started screen with `Ctrl+c`

## 0.4.0 (2025-10-02)

### Features

- Shell command buffers (`!`) use the command as the buffer name instead of appending an index

## 0.3.0 (2025-10-02)

### Features

- Copy cell contents to clipboard with `y`

## 0.2.7 (2025-10-02)

### Fixes

- Fix getting started screen rendering — overflow scrolling and spacing

## 0.2.0 (2025-10-02)

### Features

- Run external shell commands with `!` and pipe output into a new buffer
- Add CI/CD pipeline with GitHub Actions
- Add ruff pre-commit hooks for formatting and linting
- Add `NlessSelect` filterable dropdown widget

## 0.1.12 (2025-09-30)

### Features

- Add `NlessSelect` filterable dropdown widget

## 0.1.11 (2025-09-29)

### Features

- CLI flags: `--delimiter`/`-d`, `--unique`/`-u`, `--filters`/`-f`, `--sort-by`/`-s`

## 0.1.10 (2025-09-25)

### Features

- **Column delimiters** — split a column into sub-columns with `d` using JSON, regex, or string delimiters

## 0.1.9

### Fixes

- Fix duplicate column indexes causing data position errors

## 0.1.7

### Features

- **JSON support** — `D` delimiter supports `json` for object log lines and full JSON files; column delimiter `d` supports JSON; `J` to extract nested JSON fields as columns
- Page up/down with `ctrl+u`/`ctrl+d` (`d` moved to column delimiter)
- `--version` flag
- Improved automatic buffer naming
- Select buffers by number with `1`–`9`
