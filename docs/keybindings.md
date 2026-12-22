# Keybindings

nless uses vi-like keybindings. Press `?` inside the app to view this reference.

## Buffers

| Key | Action |
|-----|--------|
| `1`–`9` | Select the buffer at the corresponding index |
| `L` | Select the next buffer |
| `H` | Select the previous buffer |
| `q` | Close the current active buffer, or quit if all buffers are closed. When stdout is a pipe, the current buffer is auto-written to stdout on quit. |
| `Q` | Quit immediately — exit without closing tabs one-by-one. In pipe mode, pipes the current buffer to stdout. |
| `N` | Create a new buffer from the original data |
| `r` | Rename the current buffer |
| `M` | Merge the current buffer with another buffer — creates a new tab with interleaved rows and a `_source` column |

## Groups

| Key | Action |
|-----|--------|
| `}` | Switch to the next buffer group |
| `{` | Switch to the previous buffer group |
| `R` | Rename the current group |
| `O` | Open a file in a new buffer group |

> **Tip:** You can also pass multiple files from the command line — `nless file1.csv file2.csv` opens each as a separate group.

## Navigation

| Key | Action |
|-----|--------|
| `h` | Move cursor left |
| `l` | Move cursor right |
| `←` / `→` | Move cursor left or right; along a cell wider than the screen, or a raw line, scroll half a screen at a time |
| `PageUp` / `PageDown`, `shift` + arrows | While `d` or `D` shows a preview: scroll it |
| `j` | Move cursor down |
| `k` | Move cursor up |
| `0` | Jump to first column |
| `$` | Jump to final column |
| `g` | Jump to first row |
| `G` | Jump to final row |
| `w` | Move cursor right |
| `b` / `B` | Move cursor left |
| `ctrl+u` | Page up |
| `ctrl+d` | Page down |
| `c` | Select a column to jump the cursor to |

## Marks

| Key | Action |
|-----|--------|
| `:mark a`–`z` | Set a mark at the current row |
| `'` + `a`–`z` | Jump to a mark |
| `''` | Jump to the previous cursor position |
| `.` | Go to the next [row an agent marked](agents.md#rows-it-shows-you) |

## Column Visibility

| Key | Action |
|-----|--------|
| `C` | Prompt for a regex filter to selectively display columns, or `all` to see all columns |
| `m` | Pin or unpin the current column to the left side of the screen — pinned columns stay visible during horizontal scrolling |
| `>` | Move the current column one to the right |
| `<` | Move the current column one to the left |
| `X` | Hide the current column from the view |
| `A` | Toggle the `_arrival` metadata column showing when each row was received |

## Pivoting

| Key | Action |
|-----|--------|
| `U` | Mark the selected column as part of a composite key to group records by, adding a `count` column pinned to the left |
| `enter` | While over a composite key column, dive into the data behind the pivot: exactly the rows that group counted (the whole key, case and all) |

| `:bucket time 5m` | Group rows into five-minute stretches by a column of timestamps, in time order (see [Time buckets](#time-buckets)) |
| `:agg sum(col), avg(col)` | In a pivot, add a column per group: `sum`, `avg`, `min`, `max` or `distinct` of a column (see [Aggregates per group](#aggregates-per-group)) |

When a pivot is active, the view focuses on just the key columns and `count`. If new data streams in, all columns are automatically revealed so you can see the full row detail alongside the updated counts.

### Aggregates per group

A pivot counts the rows of each group. `:agg` adds other figures about the same rows, each as a column after the key columns:

```
:agg sum(amount)
:agg sum(amount), avg(amount), min(amount), max(amount), distinct(region)
```

It opens a new buffer, like a filter does. The columns sort like any other (`s`, or `:sort sum(amount) desc`), update as rows arrive, and `enter` on a group still opens the rows behind it.

- `sum`, `avg`, `min` and `max` use the cells that are numbers, and add them as decimals: the sum is exactly the sum of the cells as written. `avg` is rounded to four more decimal places than the cells have, and at least six.
- **A cell that is not a number is left out, and nless says so.** When the view opens you get a warning such as `sum(amount): 32 cells are not numbers and are left out (in 10 groups, e.g. '$5')`. [Row accounting](#row-accounting) (`=`) repeats it and also counts the empty cells that were left out. Whether a cell is a number is decided cell by cell, not from the column's type, so a few stray values can't change how the rest are read.
- A group with no number at all shows an empty cell, not `0`.
- `distinct` counts the different values in the group. An empty cell is one of them.
- A filter can't be applied to `count` or an aggregate column, because they're worked out after the rows have been filtered. Filter the rows first, or sort by the column.
- Removing the last key column (`U` on it) removes the aggregates with the grouping.

### Time buckets

`:bucket <column> <size>` counts rows per stretch of time, using a column of timestamps:

```
:bucket time 5m
```

```
 count │ time_5m
 ──────┼─────────────────────
    41 │ 2026-03-09 13:55:00
   112 │ 2026-03-09 14:00:00
    97 │ 2026-03-09 14:05:00
```

It adds a column named after the column and the size (`time_5m`) that holds the start of the bucket each row falls in, groups by it and sorts in time order. The result is an ordinary pivot: `enter` on a bucket opens the rows it counted, `:agg sum(latency), max(latency)` adds figures per bucket, counts keep up as rows arrive, and [row accounting](#row-accounting) (`=`), the [recipe panel](#how-a-view-was-built) (`V`) and [`:recipe`](#recipes) work as they do for any other pivot. Run it on a view that is already grouped to add the bucket to the key, for example errors per status per hour.

The size is a number and a unit, `s`, `m`, `h` or `d`, and units can be combined (`1h30m`). **It must divide a day evenly**, so that buckets start at midnight: `10s`, `1m`, `5m`, `15m`, `1h`, `6h` and `1d` are fine, `7m` and `2d` are refused.

The same file gives the same buckets on every machine and on every day:

- **The clock time written in the cell is what is rounded down.** nless never converts it to the machine's time zone. A UTC offset written in the cell is kept: `2026-03-09T14:07:31+02:00` is in the bucket `2026-03-09 14:05:00+02:00`, and `Z` or `+00:00` is shown as `Z`. Two rows written with different offsets are therefore in different buckets, even when they are the same moment.
- **A Unix time is read as UTC**, in seconds (10 digits, with or without a fraction) or milliseconds (13 digits): `1773065251` is in `2026-03-09 14:05:00Z`.
- **A syslog time has no year, and neither has its bucket**: `Mar  9 14:07:31` is in `Mar 09 14:05:00`. nless does not guess the year. These buckets sort as text, so a log that spans several months is not in time order.
- The other formats read are `2026-03-09 14:07:31` (with `T`, a fraction or an offset, or the date alone), `2026/03/09 14:07:31` and the web server log form `09/Mar/2026:14:07:31 +0200`.
- **A cell that is not a timestamp is not dropped.** Its bucket is empty, those rows are a group of their own at the top, and nless warns with the number of rows when the view opens. Row accounting repeats the count.

Buckets follow each other without overlapping, and a stretch of time in which nothing happened has no row.

**When the data has no timestamp of its own, bucket by arrival.** `:bucket _arrival 1m` groups rows by when nless read them, and `_arrival` does not have to be on screen (`A`). This suits a live stream, such as `kubectl get events -w`, whose rows only say how old they are. Three things are different from a column of the data:

- **Arrival times are UTC**, like the `_arrival` column itself, and neither shows an offset.
- **A file is read when it is opened**, so all its rows land in one or two buckets. The same goes for the lines a stream had already written before nless started reading.
- **The buckets belong to this run.** Row accounting recounts them, because nless keeps the time each line was read, but reading the same data again gives other times. `:recipe` therefore refuses such a view, and a saved session that is opened again has new arrival times.

`:bucket` is short for a computed column and a group key. `bucket(time, '5m')` is a function in [expressions](#expressions), so `:let slot = bucket(time, '5m')` followed by `U` on `slot` builds the same view under a name of your choosing, and `:where bucket(time, '1h') == '2026-03-09 14:00:00'` keeps one hour.

## Filtering

| Key | Action |
|-----|--------|
| `f` | Filter the current column and prompt for a filter |
| `F` | Filter the current column by the highlighted cell |
| `e` | Exclude from the current column and prompt for a value |
| `E` | Exclude the current column by the highlighted cell |
| `\|` | Filter ALL columns and prompt for a filter |
| `&` | Apply the current search as a filter across all columns |
| `:where <condition>` | Filter by an expression over several columns, e.g. `:where latency > 500 && status != 200` (see [Expressions](#expressions)) |
| `@` | Set a time window to show only recent rows (e.g. `5m`, `1h`, `30s`). Append `+` for rolling mode (e.g. `5m+`). Prefix with a column name to filter by parsed timestamps (e.g. `timestamp 5m`). Use `->` to convert a column's format (e.g. `timestamp -> relative`, `ts -> UTC>US/Eastern %H:%M`) |

## Searching & Highlighting

| Key | Action |
|-----|--------|
| `/` | Prompt for a search value and jump to the first match |
| `*` | Search all columns for the current highlighted cell value |
| `n` | Jump to the next match |
| `p` | Jump to previous match |
| `+` | Pin the current search as a persistent highlight — opens a color picker to choose the highlight color. Duplicate patterns are blocked. Press `+` with no active search to clear all highlights. |
| `-` | Select a pinned highlight to navigate between its matches with `n`/`p`, select the 🎨 option to recolor it, or select the 🗑 option to remove it. Each highlight shows its match count. |

## Sorting

| Key | Action |
|-----|--------|
| `s` | Toggle ascending/descending sort on the current column |
| `a` | Show aggregations for the current column (count, distinct, sum, avg, min, max) |
| `=` | Row accounting: recount the view from its source lines and show where every line went |
| `V` | Recipe panel: how this view was built, step by step |
| `o` | [Log of what an agent did](agents.md#the-agents-group-and-its-log) in this session. Again for the next agent, and after the last to go back |

### How a column is ordered

A column is read as numbers, dates or text from its first 100 rows.

- **Numbers and dates**: empty cells first, then the values in order, then any cells that are not a number (or a date) in text order. A cell counts as a number when it is written as one: `007`, `-3`, `.5`, `5.`, `1e3`, or with thousands separators, `1,200`. `$5`, `12,34`, `5%`, `0x10`, `NaN` and `inf` are text.
- **Text**: empty cells first, then natural order without regard to case, so `Ops-2` comes before `Ops-10`.
- Descending is ascending reversed. Rows that tie stay in the order they arrived.

`--no-tui -s` gives the same order.

### Aggregations are exact

`a` adds up decimal numbers as decimals: `0.1` + `0.2` is `0.3`, and a sum of large integers keeps every digit. A figure that had to be rounded to fit is marked with `≈`. Cells that are not numbers are left out of the sum and counted (`6 non-numeric skipped`).

### Row accounting

`=` answers the question *"do these numbers add up?"* nless takes the source lines and the view's definition (delimiter, columns, filters, grouping), counts again from scratch, and compares the result with what the view shows:

```
1,004 lines read from the input
  −1 header  → 1,003 left
  −2 not parsed into columns, 1 of them blank  → 1,001 left
      e.g. broken line
  −200 filter status =~ /200/  → 801 left
  801 rows → 3 groups by domain
  note: extract 'domain': 1 of 801 rows did not match the pattern and have an empty value
✓ reconciles: view shows 3 groups, counts sum to 801
```

Every source line lands in exactly one place: a header, a line that didn't parse, a row removed by a named filter, or a row in the view. For grouped views the counts must also sum to the rows that reached the grouping step, group by group. [Aggregates](#aggregates-per-group) are recounted too: each group's cells are gathered again from the source lines and the figures compared with the ones on screen.

- **✓ reconciles** means the recount agrees with the view.
- **✗ DOES NOT RECONCILE** is shown as an error and lists what differs. Treat the view's numbers as wrong and please report it.
- **? not verified** means part of the view can't be recounted, and says which part. This applies to time windows and to pattern filters (`f`, `:filter`) on the arrival-time or source columns. Expressions that use `_arrival`, including [time buckets](#time-buckets), are recounted.

### How a view was built

`V` opens a panel that says how the view in front of you was built. nless reads it off the view itself, so it is the same for a view you built by hand, one an agent built, and one that was changed after it was opened:

```
How this view was built  slow requests

Source
  /data/requests.csv, 241 lines, comma-separated

Steps
  1. extract domain from email via /.*@(?P<domain>.+)/
  2. compute slow = latency > 600
  3. exclude host ~ /h0/
  4. where domain != 'mail.net'
  5. group by domain, slow
  6. aggregate sum(latency), distinct(host)
  7. sort by sum(latency) ▼

Derived columns
  domain          from email, by /.*@(?P<domain>.+)/
  slow            = latency > 600
  sum(latency)    sum of latency, per group
  distinct(host)  distinct values of host, per group

Rows
  241 lines read from the input
    −1 header  → 240 left
    −60 filter host !~ /h0/  → 180 left
    −60 filter where domain != 'mail.net'  → 120 left
    120 rows → 4 groups by domain, slow
  ✓ reconciles: view shows 4 groups, counts sum to 120

Export
  :recipe [path] writes this as a replayable file
```

- **Source** is where the rows come from and how the lines are split.
- **Steps** are listed in the order nless applies them: columns that are worked out first, then filters in the order they were added, then grouping, aggregates and sorting. Columns you hid and the current search come last.
- **Derived columns** lists every column that isn't in the source, with the column it comes from and how.
- **Rows** is the [row accounting](#row-accounting) for the view. It is counted after the panel opens, so on a large input it shows `counting…` for a moment.
- The last block says whether the view can be saved as a [recipe](#recipes), and if not, why.

`y` copies the panel as text. `j`/`k` scroll, and `q` or `Esc` closes it.

The recount shares nless's line parser, so it checks the pipeline (streaming, caching, grouping), not how a line is split into columns. It runs in the background and costs one pass over the input.

## Output

| Key | Action |
|-----|--------|
| `W` | Prompt for a file to write the current buffer to — format is inferred from extension (`.csv`, `.tsv`, `.json`, `.jsonl`, `.txt`, `.log`, `.md`, `.markdown`, `.html`); `-` writes CSV to stdout |
| `y` | Copy the contents of the currently highlighted cell to the clipboard |
| `:recipe [path]` | Export the view as a recipe: a file that rebuilds it from the input without the TUI |

### Recipes

A recipe is how you hand someone a result they can reproduce. `:recipe` writes a small JSON file describing how the current view is made from its input: the delimiter, the extracted and computed columns, the filters, the grouping, the sort and the visible columns. It holds no rows from your data.

```
:recipe slow-requests.recipe.json
```

Rebuild the view from the file alone:

```bash
nless --replay slow-requests.recipe.json                 # the input it was exported from
nless --replay slow-requests.recipe.json other.csv       # another file
cat other.csv | nless --replay slow-requests.recipe.json -   # standard input
nless --replay slow-requests.recipe.json -o json > out.jsonl
```

Replay runs the same code the TUI runs, writes the table to stdout, and reports three checks on stderr:

```
nless: replayed 'slow by domain' against /data/requests.csv
  ✓ input matches the recording: 200,001 lines, sha256 1fe691f8c782…
  ✓ reconciles: view shows 3 groups, counts sum to 147,328
  ✓ result matches the recording: 3 rows, sha256 b5c3725f6cee…
```

- **Input.** The recipe records the input's line count and sha256 (for a plain UTF-8 file with Unix line endings this is what `sha256sum` prints), along with its path and size. If the input has changed, replay says so and carries on: the table then describes the new input.
- **Rows.** Replay runs [row accounting](#row-accounting) on what it built. If the rows don't add up, it writes no table.
- **Result.** The recipe records the row count and sha256 of the table you exported. If the input is the same and the result is not, replay writes no table and exits with an error. It also says what it can about why: steps that aren't the ones you exported, the first step that left a different number of rows, cells that were left out of a total in one run and not the other, and the two nless versions:

    ```
      ✗ result differs from the recording although the input is the same: 3 rows, sha256 b381fbe3ecd0… (recorded 3 rows, sha256 c9cf3b4d6048…)
          in the recording but not now: sum(amount): 1 cell is not a number and is left out (in 1 group, e.g. '1,200')
          exported by nless 1.17.0; this is nless 1.18.0
      ✗ no table written
    ```

| Exit status | Meaning |
|---|---|
| `0` | Table written. The input may differ from the recording; stderr says if it does. |
| `1` | The recipe couldn't be read or doesn't fit the input (a missing column, for example). |
| `2` | The view was built but couldn't be verified. No table is written. |

A recipe describes one view built from one input. `:recipe` refuses, and lists why, when the view uses something a recipe can't describe yet: columns taken from JSON fields or split by a column delimiter, substitutions (`s/…/…/`), a column type set by hand, converted timestamps, time windows, merged files, an excluded-lines tab, expressions that use the arrival time, or the arrival-time or source column on screen. It exports the view as it stands, so for input that is still arriving the recipe records the lines read so far.

## Shell Commands

| Key | Action |
|-----|--------|
| `!` | Run a shell command and pipe its output into a new buffer |

## Delimiter / File Parsing

| Key | Action |
|-----|--------|
| `D` | Choose how the lines are split. The list has the delimiters, your saved log formats and the built-in ones (syslog, Apache, HAProxy, Spring Boot, etc.) and what you typed before, the likeliest first with its confidence and columns. Type to narrow it, or type what is not in it: a delimiter, a regex with named capture groups, `raw`, `json`, `kv` for lines of key=value pairs, or `  ` for double-space aligned output like kubectl. The table previews the highlighted one or what you typed, and `Enter` applies it |
| `d` | Split a column into more columns using a columnar delimiter (`json`, `kv` for key=value pairs, a log format, regex with named capture groups, or any string). The choices are rated on the column's values, the likeliest first with its confidence, and the table previews the highlighted one. `json` and `kv` make a column of every key in the column, not only those of the cursor's cell. After splitting, a naming wizard prompts you to rename each new column. |
| `^` | Read the first line the other way: as a row, with the columns numbered `col1`, `col2`, …, or as the header. The choice stays when the delimiter changes |

## JSON

| Key | Action |
|-----|--------|
| `J` | Select a JSON field under the current cell to add as a column |

## Tail Mode

| Key | Action |
|-----|--------|
| `t` | Toggle tail mode — keep the cursor at the bottom as new data arrives |
| `x` | Reset new-line highlights — clear the highlighting on streamed rows |

## Memory

nless keeps every line it reads, so a stream that never ends (`kubectl get events -w`, `tail -f`) takes more memory the longer it runs. Nothing is dropped unless you say so. A limit holds nless to a number of lines or an amount of memory, and at the limit either the oldest lines go as new ones come (`drop`, as it is unless you say) or reading stops and every line read is kept (`pause`), or the input is closed for good with what was read up to there (`disconnect`).

| Command | Action |
|---------|--------|
| `:limit <N\|off>` | Keep only the newest N lines of each input, in this run (`100000`, `100k`, `2m`). The older lines are dropped now and as new ones arrive |
| `:set max-lines <N\|off>` | The same, saved to the config for every run. `--max-lines N` sets it for one run and goes before the saved limit; `--max-lines 0` turns the saved limit off for a run |
| `:limit <size>` | Keep nless to about that much memory, in this run (`500mb`, `2gb`): the newest lines that fit are kept. A size ends in `mb` or `gb`; a number alone is a number of lines. `:limit` alone shows the limits, and `:limit off` takes both off |
| `:set max-memory <size\|off>` | The same, saved to the config for every run. `--max-memory 500mb` sets it for one run and goes before the saved limit; `--max-memory 0` turns the saved limit off for a run |
| `:limit <N\|size> pause` | Set the limit, and stop reading when it is reached: no line is dropped (`:limit 100k pause`, `:limit 500mb pause`). `:limit pause` alone changes what the limits already set do, and `:limit drop` lets the oldest lines go again |
| `:limit <N\|size> disconnect` | Set the limit, and close the input when it is reached: the lines up to it are kept and the writer is let go (`:limit 100k disconnect`). `:limit disconnect` alone changes what the limits already set do |
| `:set at-limit <drop\|pause\|disconnect>` | The same choice, saved to the config for every run. `--at-limit pause` sets it for one run and goes before the saved one |
| `:drop` | Drop the rows read so far. The columns stay, and what arrives from now on is shown |
| `:pause` / `:resume` | Stop and start reading the inputs. Nothing is lost while paused: a pipe's writer waits |
| `:disconnect` | Close this tab's input for good. What was read stays, and the writer is let go, where `:pause` keeps it waiting. It cannot be connected again |
| `:memory` | Show how much memory nless holds, how much is left, what takes it (lines, columns, views), how fast it grows and how long that leaves |
| `:prof` | Open a tab of bars that shows nless's own memory, speed and work, a reading a second (see below) |
| `:prof table` | Show the readings as rows of a table; `:prof` shows the bars again |

**Dropped lines are counted, and are in no other count.** The status bar shows `Dropped: 12,400 oldest lines (limit 100,000)` from the first line that goes, and says `setting` or `--max-lines` when the limit was not typed in this run. Every buffer of the input loses the same rows: filters, pivots, sorted views and `~`. Counts, aggregates and [row accounting](#row-accounting) cover the lines that are held, and row accounting says how many were dropped. A header stays. With a large limit the lines go an eighth of the limit at a time, so a little more than N can be held.

**A limit on the memory is a limit on the lines that nless works out for you.** Five times a second, and more often while a file is read, it reads how much memory the process holds, takes off what nless takes with no rows at all, and keeps the newest lines that fit in the rest. Long lines leave room for fewer, and several inputs share the room by what they hold. The status bar shows `Dropped: 12,400 oldest lines (limit 500 MB)`, and `:limit` shows how many lines fit now. Both limits can be set: the one that keeps fewer lines counts.

- The limit is kept to within a few percent on a stream and on a file read from the start. In our runs a 1.5 GB CSV file under `--max-memory 300mb` stayed under 320 MB, and a stream of 50,000 lines a second under `200mb` under 205 MB.
- A limit typed while nless already holds more goes down to it at once. The rows are moved to give their memory back, and while they are nless holds somewhat more than it did (in our runs about a fifth more, for under a second).
- A file is read only as fast as its oldest lines can go: under a limit a big file takes longer to read to its end.
- The limit is on the whole of nless, so it cannot be under what nless takes with no rows (some tens of megabytes). A limit that low is said to be, and each input keeps its newest 1,000 lines.
- Sorting, grouping and other views of many rows take memory of their own for a moment, and can go over the limit while they are worked out.

**A limit that pauses drops nothing.** With `--at-limit pause` (or `:limit 100k pause`) nless reads up to the limit and stops there: the status bar shows `Limit: reading pauses at 100,000 lines` until then, and `Full: reading waits (limit 100,000)` once it is reached, with a notice the first time. You have the first N lines of the input, where a limit that drops gives you the last N. The input waits as it does for `:pause`: a file is read no further, and a pipe's writer blocks once the pipe is full, so no line is lost on the way, though a program that cannot wait (one that drops what it cannot write) loses what it would have written. Reading goes on when there is room again:

- `:limit <more>` raises the limit, and `:limit off` takes it off
- `:drop` clears the rows read so far, and the next N are read
- `:limit drop` changes the limit to one that lets the oldest lines go

A header is not counted in the lines. Under a memory limit reading stops at the number of lines nless has worked out will fit, a little under the limit (in our runs a `200mb` limit stopped a CSV stream at 194 MB, and a `500mb` limit typed with 250 MB already held at 480 MB). When one input is full every input waits. A limit set under what is already held drops nothing either: reading waits until you make room.

**`:prof` watches nless itself.** It opens a tab named `prof` and takes a reading every second, from then until the tab is closed (`q`). The tab shows the newest reading as a bar for each number, with the number in words after the bar and, where the screen is wide enough, the readings before it as a line of marks (up to ten minutes of them, the newest on the right):

```
 ● reading   763,501 lines held   0 dropped   as of 09:22:59

 Memory         ▊                           278 MB · 13.7 GB left · 1.9%      ▄▅▅▅▆▆▇▇▇██
   lines        ████████████████▍           120 MB · 43%
   columns      █████████████               95.1 MB · 34%
   views        ▍                           2.9 MB · 1%
   other        ████████▎                   60.1 MB · 22%

 Lines read     ██████████████████████████  49,920 /s · 7.00 MB/s             ███████████
 Waiting        ▋                           96.2 KB at most, not yet taken in ▃▃▃▄▃▃█▃▃▃▃

 Processor      ▏                           3% of a core · 8 cores            ▆▄▅▇█▄▄▅▅▅▅
 Loop work      ▋                           14.9 ms a second                  ▄▃▃▇▃█▃▃▃▃▃
 Loop draw      ▍                           11.0 ms a second · 33 frames      ▆██▇███▇███
 Slowest turn   ▎                           1.8 ms                            ▃▁▁▆▁█▁▁▁▂▁
```

| Bar | Full when | |
|-----|-----------|---|
| `Memory` | nless holds all the memory there is, or all of a limit on it (`--max-memory`) | What the nless process holds and what the machine or its container has left: the same reading as `:memory`. The bar turns yellow at 75% and red at 90% |
| `lines`, `columns`, `views`, `other` | it is all that nless holds | What the lines, the columns split from them and the views fill, and the rest: the program, room kept to grow into, and memory freed but not yet given back |
| `Lines read` | it is the most read in a second so far | Lines taken in during the second, and their text |
| `Waiting` | it is the most that has waited so far, or all that may wait under a limit | The most text that was read and not yet in a table at one time in the second: what the readers got ahead of the main loop. It is a batch or two while nless keeps up, grows when a turn of the loop is slow, and stays at all that may wait while reading waits at a limit |
| `Processor` | every core works all the second | Processor time nless took in the second, on all its threads, as a share of one core: it goes over 100% when several cores work |
| `Loop work`, `Loop draw` | it takes the whole second | How long the main loop worked in the second (keys, taking lines in, bringing the views up to date), and how long it drew |
| `Slowest turn` | 250 ms | The longest single turn of the loop in the second: a key pressed then waited about this long. Yellow from 100 ms, red from 250 ms |

The first line says whether nless is `reading`, `paused` (`:pause`, or memory that ran out), `full` (a limit that pauses is reached) or `ended`, how many lines it holds from all inputs (header lines among them) and how many were taken out by a limit or `:drop`.

**`:prof table` shows the readings as rows**, one a second, in the same tab: a table like any other, to sort by `slowest_ms`, filter to `state` `full`, or write out with `:w prof.csv`. `:prof` shows the bars again. Its columns are `time`, `memory_mb`, `left_mb`, `used_pct`, `lines`, `lines_per_s`, `mb_per_s`, `waiting_mb`, `dropped`, `cpu_pct`, `work_ms`, `draw_ms`, `slowest_ms`, `frames`, `lines_mb`, `columns_mb`, `views_mb`, `other_mb` and `state`: sizes in MB of 1,048,576 bytes and times in milliseconds, written without separators so that the columns sort as numbers. A filter or sort made from the bars opens a tab of rows beside them.

The feed is nless's own and not an input: no limit drops or stops its rows, `:pause` does not stop it, it is not counted in the lines held, and it is not saved in a session. It costs a row of some 120 bytes a second. Where the memory or the processor time cannot be read (Windows), that bar says so and those cells are empty.

**`:disconnect` lets the writer go.** A paused input keeps its writer: the program at the other end of the pipe sits in a write until you `:resume`, holding whatever it holds (a connection, a lock, a place in a queue). `:disconnect` closes the input: nless stops reading it and closes its end of the pipe, and the rows read so far stay to work with. The status bar shows `Disconnected (:disconnect)`, since the input did not end by itself and there may have been more.

- A writer that is waiting to write, or writes again, gets a broken pipe at once, as it does from `head`. Most programs end on it. A writer that is quiet does not learn of it until it next writes: nless cannot tell another program to end
- A command opened with `!` is told to end (SIGTERM), and killed if it has not two seconds on. In a pipeline (`a | b`) that is the shell that runs it: its programs end on the broken pipe when they next write
- A file is no longer followed: what is added to it afterwards is not read (`Not followed (:disconnect)`)
- Only the input of the current tab is closed, with every view of it; other inputs read on. A line that was cut short by the close is not shown
- An input that was closed cannot be read again in the same run, and `:resume` does not bring it back

**A limit that disconnects** (`--at-limit disconnect`, `:limit 100k disconnect`) reads up to the limit as one that pauses does, and then closes the input in place of waiting: you keep the first N lines, as from `head -n`, and the writer is not left blocked. Only the input that is full is closed. The reader is always a little ahead of the limit (a few megabytes); the lines it had read past it are not kept, and the status bar counts them: `Disconnected at the limit (100,000), 1,442 lines read after it not kept`. Under a memory limit the input is closed when it has been full for a second, since the number of lines that fit is worked out again with each reading.

**nless watches its own memory** once a second, against what the machine (or the container's memory limit) has left:

- at about 75% of what it could take, a warning names the commands above, and the status bar shows `Memory: 6.1 GB held, 1.9 GB left`
- at about 90%, while an input is still being read, it asks what to do: keep the newest half, drop the rows, pause, or carry on
- at about 97%, it pauses reading and asks the same. The input waits, and nothing is lost. `:resume` reads on

"Carry on, and don't ask again" stops both the question and the pause for the rest of the run. `--no-tui` has no limit: it reads the whole input, and `--max-lines` and `--max-memory` are errors there.

## Excluded Lines

| Key | Action |
|-----|--------|
| `~` | View excluded lines — rows that failed to parse or were removed by filters. Chained `~` buffers accumulate exclusions from all ancestors |

## Themes & Keymaps

| Key | Action |
|-----|--------|
| `T` | Open the theme selector to switch color schemes |
| `K` | Open the keymap selector to switch keybinding presets |

## Sessions & Views

| Key | Action |
|-----|--------|
| `S` | Open the session menu — save, load, rename, or delete sessions. Sessions capture your entire workspace (all buffer groups and their state) tied to a specific data source. When opening a file that matches a saved session, nless prompts to restore it. With another file open, it asks whether to use the session on that file or to open the one it was saved with. |
| `v` | Open the view menu — save, load, rename, or delete views. Views capture a single buffer's analysis settings (filters, sort, columns, highlights) and can be applied to any dataset. Undo restores the buffer to its previous state. |

## Help

| Key | Action |
|-----|--------|
| `?` | Show the help screen with all keybindings |
| `#` | Type a caption and show it over the table for a few seconds, for demos and recordings. `nless --demo` names each key on screen as you press it |

In the help screen, `/` searches the keybindings or the ex-mode commands. The words can come in any order and form (`columns splitting` finds `Split column`), and an action is also found by what other tools call it: `cut`, `awk`, `grep -v`, `uniq`, `order by`, `yank`, `freeze`. `Enter` leaves the search box and keeps the list filtered, `/` goes back to the box, and `Esc` in the box clears the search.

To see what one key does, type only that key: `b`, `G`, `ctrl+d`, `alt+F`. You get what it is bound to in the keymap you use and nothing else, or that it is not bound. Case counts: `g` and `G` are two keys. The name of a key that is also a word, such as `space`, `tab` or `left`, shows the key first and then whatever else the word finds.

To see one ex command, type it with its colon: `:sort`, `:w`, `:set theme`. Any of its names will do (`:f` is `:filter`), and it works on either tab. On the **Ex Mode** tab one letter is read as a command too, and a word that is a command, such as `drop`, comes first among what is found.

The **Config** tab changes the settings in place: the theme, the keymap, `show_getting_started` and `status_format`. A change applies and is saved to the config file right away.

| Key | Action |
|-----|--------|
| `j` / `Tab`, `k` / `Shift+Tab` | Next and previous control |
| `Enter` / `Space` | Open the list of themes or keymaps, choose from it, switch `show_getting_started`, or press **Reset** |
| `Up` / `Down` | Move through an open list (`Esc` closes it without choosing) |
| `Enter` in `status_format` | Apply the format typed. `Esc` puts the saved one back, and **Reset** the default |

In the `status_format` box letters are text, so `j`, `k` and `q` are typed: leave it with `Tab` or `Down`.

## Ex Mode

Press `:` to open the ex-mode command prompt. It suggests commands as you type, and once a command is typed it helps with what the command takes:

- **The suggestions are the command's arguments**: columns, then what goes with a column (`asc` or `desc` for `:sort`, the column's values for `:filter` and `:exclude`, a type for `:type`), sizes and what to do at the limit for `:limit`, the delimiters for `:delim`, files for `:w`, `:o` and `:recipe`, the marks there are for `:delmark`, and the settings and their values for `:set`. A suggestion that needs it says what it does beside it (`limit 500mb pause — at the limit, stop reading: nothing is dropped`).
- **A line above the suggestions shows how the command is written**, with the argument you are typing in bold and what it is beside it: `sort <column> [asc|desc]  the column to sort by`. A command with nothing to suggest (`:mark`, `:s/…/…/`) shows the line alone, and a command that takes nothing says so.
- **`:where` and `:let` are completed a piece at a time**: a column or a function, then a comparison, then the values of the column being compared (a number bare, text in quotes), then `&&` or `||` to go on.
- The values suggested are those of the first 2,000 rows shown, so a value further down may be missing from the list. Typing it works all the same.

`Tab` and `Shift+Tab` go through the suggestions, `Enter` on a highlighted one runs it, and `Esc` puts the list and the line away (a second `Esc` closes the prompt).

Ex mode supports the following commands:

| Command | Alias | Action |
|---------|-------|--------|
| `s/pat/rep/` | | Substitute pattern in the current column |
| `s/pat/rep/g` | | Substitute pattern in all columns |
| `sort <col> [asc\|desc]` | | Sort by column name (cycles if no direction given) |
| `filter <col> <pat>` | `f` | Filter column by pattern |
| `exclude <col> <pat>` | `e` | Exclude matches from column |
| `where <condition>` | | Keep rows that meet a condition, e.g. `where latency > 500 && status != 200` (see [Expressions](#expressions)) |
| `let <name> = <expr>` | `add-column` | Add a column computed from other columns, e.g. `let secs = latency / 1000` |
| `agg <fn>(<col>), ...` | `aggregate` | In a pivot, add [aggregates per group](#aggregates-per-group), e.g. `agg sum(amount), avg(amount)` |
| `bucket <col> <size>` | | Group rows into [time buckets](#time-buckets) by a column of timestamps, e.g. `bucket time 5m`, or by when each row was read: `bucket _arrival 5m` |
| `w [path]` | `write` | Write buffer to file (prompts if no path) |
| `recipe [path]` | | Export the view as a [recipe](#recipes) that `nless --replay` rebuilds (default path: `<input name>.recipe.json`) |
| `o <path>` | `open` | Open file in a new group |
| `q` | `quit` | Close buffer or quit |
| `q!` | `quit!` | Pipe to stdout and exit |
| `set theme <name>` | | Switch theme |
| `set keymap <name>` | | Switch keymap |
| `set max-lines <N\|off>` | | Keep only the newest N lines of each input, in every run (see [Memory](#memory)) |
| `set max-memory <size\|off>` | | Keep nless to about that much memory, in every run (see [Memory](#memory)) |
| `set at-limit <drop\|pause\|disconnect>` | | What a full limit does, in every run: the oldest lines go, reading waits, or the input is closed |
| `limit <N\|off>` | | Keep only the newest N lines of each input, in this run |
| `limit <size>` | | Keep the newest lines that fit that much memory (`500mb`, `2gb`), in this run |
| `limit <N\|size> pause` | | Stop reading at the limit and drop no line; `limit drop` lets the oldest go again |
| `limit <N\|size> disconnect` | | Close the input at the limit and keep what was read up to it |
| `drop` | | Drop the rows read so far; the stream goes on |
| `pause` | | Stop reading the inputs; nothing is lost |
| `resume` | | Read the inputs again |
| `disconnect` | | Close this tab's input for good: its writer is let go, what was read stays |
| `prof` | `profile` | Open a tab of bars: nless's own memory, speed and work, a reading a second |
| `prof table` | | Show the readings as rows, to sort, filter and write out; `prof` shows the bars again |
| `memory` | `mem` | Show the memory nless holds and what is left |
| `delim <d>` | `delimiter` | Change delimiter or format |
| `header` | | Read the first line as the header |
| `noheader` | | Read the first line as a row, with the columns numbered |
| `:<number>` | | Jump to line number |
| `:<number>%` | | Jump to percentage of file (e.g. `:50%` jumps to the middle) |
| `mark <a-z>` | | Set a mark at the current row |
| `marks` | | List all marks in the current buffer |
| `delmark <a-z>` | `delmarks` | Delete mark(s) (e.g. `:delmark a` or `:delmark abc`) |
| `delmarks!` | | Delete all marks, those of an agent too |
| `audit` | | Open the [log](agents.md#the-agents-group-and-its-log) of what agents did in this session, the same as `o` |
| `help` | | Show the help screen |

### Expressions

`:where` and `:let` take an expression over the columns of a row. Each opens a new buffer, like the other filters.

```
:where latency > 500 && status != 200
:where contains(lower(msg), "timeout") or code =~ "^5"
:let seconds = latency / 1000
:let slow = latency > 500
```

| Syntax | Meaning |
|--------|---------|
| `latency`, `` `response time` `` | A column. Use backticks when the name has spaces or punctuation. Names ignore case. |
| `500`, `1.5`, `"text"`, `'text'` | A number, or quoted text (no escapes; use the other quote to include one) |
| `+` `-` `*` `/` | Arithmetic. It is exact decimal arithmetic: `0.1 + 0.2` is `0.3`. |
| `==` `!=` `<` `<=` `>` `>=` | Comparison (`=` also means `==`) |
| `=~` `!~` | Matches / does not match a quoted regex, ignoring case, like the `f` filter |
| `&&` `\|\|` `!` | And, or, not. The words `and`, `or`, `not` work too. |
| `contains(a, b)` `startswith(a, b)` `endswith(a, b)` | Text tests, case-sensitive |
| `len(a)` `upper(a)` `lower(a)` | Text length and case |
| `abs(x)` `round(x, digits)` | `round` rounds halves away from zero, as a spreadsheet does |
| `bucket(time, '5m')` | The start of the [time bucket](#time-buckets) a timestamp falls in, as text. Unknown when the cell is not a timestamp. |

How values are compared:

- A column compared with a number is compared as a number: `status != 200`.
- A column compared with quoted text is compared as text, exactly: `zip == "01234"`, `date >= "2026-01-01"`.
- Two columns are compared as numbers when both cells are numbers, otherwise as text.
- A cell may have thousands separators: `1,234` is 1234. In the expression itself, write the number without them. `$5`, `12%`, `5ms` and `12,34` are text.

Expressions are strict, so a wrong number is never produced quietly:

- Mistakes are rejected when you press Enter. For example `status > "500"` is refused, because quoted text would be compared alphabetically (where `1000` sorts before `500`).
- When a row can't be evaluated (text or an empty cell where a number is needed, or division by zero), the result is unknown. `:where` leaves that row out and `:let` leaves the cell empty. nless warns you when this happens, and [row accounting](#row-accounting) (`=`) reports how many rows it affected, with examples.
- A cell that isn't a number is never equal to a number, so `status != 200` keeps a row whose status is `n/a`. Whether it is greater or less is unknown, so `status > 200` leaves that row out and reports it.
- Of the columns nless adds itself, `_arrival` (when the row was read, in UTC) can be used in expressions, e.g. `bucket(_arrival, '1m')`. `count`, `_source` and [aggregate](#aggregates-per-group) columns can't.

---

## Mouse Interactions

nless supports mouse interactions alongside keyboard controls.

### Click Actions

| Target | Click | Action |
|--------|-------|--------|
| Column header | Left-click | Sort by that column (click again to reverse) |
| Pivot row | Double-click | Drill into the data behind the pivot (same as `enter`) |
| Buffer tab | Left-click | Switch to that buffer |
| Group bar | Left-click | Switch to that buffer group |
| Help hint | Left-click | Open the help screen |
| Menu bar item | Left-click | Open the menu dropdown |

### Hover Effects

| Target | Effect |
|--------|--------|
| Column header | Header cell highlights on hover |
| Group bar | Group label highlights on hover |
| Menu bar | Switches to hovered menu when a dropdown is already open |

### Scroll

| Action | Effect |
|--------|--------|
| Scroll up | Move cursor up 3 rows |
| Scroll down | Move cursor down 3 rows |

### Context Menus (Right-Click)

Right-click different elements to open a context menu with relevant actions.

**Data cell:**

| Action |
|--------|
| Copy cell |
| Search cursor word |
| Filter by value |
| Exclude value |
| Add highlight |
| Sort column |

**Column header:**

| Action |
|--------|
| Sort column |
| Pin/unpin column |
| Hide column |
| Move left / Move right |
| Split column |
| Pivot |

**Buffer tab:**

| Action |
|--------|
| Rename buffer |
| Close buffer |

**Group bar:**

| Action |
|--------|
| Rename group |
| Close group |

---

## Menu Bar

The menu bar provides mouse-driven access to all major actions. Click a menu label to open it, or hover to switch between menus when one is already open. Each menu item shows its keyboard shortcut.

### File

| Item |
|------|
| Open file |
| New buffer |
| Rename buffer |
| Merge buffers |
| Rename group |
| Write to file |
| Run command |
| Close buffer |

### View

| Item |
|------|
| Show/hide columns |
| Jump to column |
| Toggle arrival timestamps |
| Toggle tail mode |
| Column aggregations |
| Row accounting |
| How this view was built |
| View excluded lines |
| Reset highlights |
| Select theme |
| Select keymap |
| Sessions |
| Views |

### Data

| Item |
|------|
| Change delimiter or format |
| Split column |
| Undo column split |
| Extract JSON key |
| First line: header or row |
| Time window |

### Search

| Item |
|------|
| Search |
| Next match |
| Previous match |
| Search to filter |
| Filter column |
| Exclude from column |
| Filter all columns |
| Add highlight |
| Navigate highlights |
