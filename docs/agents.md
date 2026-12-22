# Agent Control (experimental)

nless can let an AI agent such as Claude Code drive a session **you are looking at**. The agent reads the columns, filters and cursor position you see, then opens new filtered, grouped or sorted views in a buffer group of its own. Everything it does is in a log you can open with `o`, and you can explore, extend or close any tab the agent opens.

## Setup

Start nless with `--listen`:

```bash
kubectl get events -w | nless --listen
nless --listen access.log
```

Register the MCP bridge with your agent once:

```bash
claude mcp add nless -- nless-mcp
```

Now you can ask things like *"which pods are backing off the most?"* The agent inspects your session and opens a tab like `✦ backoffs by pod`, filtered on `reason=BackOff` and grouped by `namespace, pod`. On streaming input the tab keeps updating.

Tabs created by an agent are marked with `✦`.

nless and the bridge are upgraded together, but a running session and a running bridge are not: each keeps the version it started with. When the two differ, `nless_list_sessions` gives each session's `version` and a `warning` that says which one to restart, and a tool the session does not have fails with an error that names both versions, instead of `unknown method`.

## The agent's group and its log

At its first request an agent gets a buffer group named after it, such as `✦ claude-code`: the name is what the MCP client calls itself. The group opens behind what you are looking at. Its first tab is `log`, and the views the agent makes come after it. A new view comes to the front unless the agent passes `"focus": false`; `{` and `}` go between the groups.

nless doesn't notify you of each thing the agent does. Press `o`, or run `:audit`, to open the log: a row for every request, with the time, the action, the group and the tab it was about, the detail and the result.

```
time                  action        group           tab           detail                                                                result
2026-12-21 12:17:17   list_tabs                                                                                                         ok
2026-12-21 12:17:17   get_view      📄 events.csv   📄 original                                                                         1,000 rows; ✓ reconciles: view sho
2026-12-21 12:17:17   create_view   ✦ claude-code   ✦ backoffs    filter reason ~ /backoff/; group by namespace, pod; sort by count ▼   6 rows; ✓ reconciles: view shows 6
2026-12-21 12:17:17   get_rows      ✦ claude-code   ✦ backoffs                                                                          read 1–3 of 6 rows
2026-12-21 12:17:17   highlight     📄 events.csv   📄 original   status ~ /^5/ red                                                     350 of 1,000 rows
2026-12-21 12:17:17   close_tab     📄 events.csv   📄 original                                                                         refused: can only close tabs creat
```

Press `o` again for the log of the next agent, when there are several, and after the last to go back to where you were. The log is a buffer like any other: search it, filter it (`:filter action create_view`), and write it out with `W`. A refused request is in it too, with the reason. If you close the group, the log goes on being written, and `o` opens it again. It lasts as long as nless runs. It isn't saved with a session.

The group and its views are saved with a [session](tutorials.md#18-sessions), so you can have an agent build an analysis once and load it on the next file of the same kind: `nless --session NAME other.log`. An agent of the same name that connects later works on in that group.

The one thing you are still notified of is a view whose numbers don't add up (see [Row accounting](#row-accounting)).

## Tools

A tool that takes a tab also takes a `group`, both numbered as `nless_list_sessions` has them. Without `group` it is the group you are looking at.

| Tool | Purpose |
|---|---|
| `nless_list_sessions` | Running `--listen` sessions, their groups and tabs |
| `nless_get_view` | A tab's columns and types, filters, unique keys, sort, row count, your cursor position and its [row accounting](#row-accounting). No row data. |
| `nless_get_rows` | Rows exactly as displayed, with a limit (default 50, max 1000) |
| `nless_create_view` | Open a new tab in the agent's group, derived from a source tab in any group |
| `nless_export_recipe` | A tab's view as a [recipe](keybindings.md#recipes): the spec, the input's line count and hash, the accounting and the result's hash. Saved to a file, `nless --replay` rebuilds and checks the view without the TUI. |
| `nless_highlight` | Color matching rows, or just the matching text, in any tab. It changes colors only: no rows are hidden, and new rows are colored as they arrive. |
| `nless_show_row` | Put your cursor on a row, mark the row and show a [note](#rows-it-shows-you) on it |
| `nless_get_unparsed` | The [lines that didn't parse](#lines-that-dont-parse), with their line numbers |
| `nless_set_delimiter` | [Split the lines of a tab another way](#changing-your-tabs-delimiter), in place. Your own tabs too, when you ask. |
| `nless_disconnect` | [Stop reading a tab's input](#stopping-the-input) for good, keeping what was read, as `:disconnect` does. Only when you ask. |
| `nless_focus_tab` | Switch your nless to a tab |
| `nless_rename_tab` | Rename a tab. Tabs the agent created keep their `✦`. |
| `nless_close_tab` | Close a tab the agent created (`✦`). The agent can't close your tabs. |

### View specs

`nless_create_view` takes a declarative spec:

```json
{
  "name": "backoffs by pod",
  "filters": [{"column": "reason", "pattern": "backoff"}],
  "unique": ["namespace", "pod"],
  "sort": "count",
  "sort_desc": true,
  "columns": ["namespace", "pod"],
  "search": "api-"
}
```

- **Filters are added** to the source tab's filters. Views can only narrow the source. To start broad, derive from tab `0` of the group that has the input. (Tab `0` of the agent's own group is its log.)
- **`delimiter`** splits the input another way in the new tab, for when lines didn't parse or the columns are wrong. It takes `csv`, `tsv`, `pipe`, `semicolon` or any other text, `space`, `space+`, `json`, `raw`, the name of a log format, or a regex with a named group per column. **`header`** says whether the first line names the columns (`true`) or is a row (`false`). For example:
  `{"delimiter": "(?P<time>\\S+) (?P<level>\\w+) (?P<msg>.*)", "unique": ["level"]}`
  The view starts from every line of the input, so the source tab's filters, grouping and computed columns aren't carried over. The rest of the spec applies to the new columns. Your own tab keeps its delimiter (to change that one, ask for it: see [below](#changing-your-tabs-delimiter)). A delimiter that no line contains, or a regex that no line matches, is refused.
- **`extract`** derives new columns from an existing one with a regex. Each named group becomes a column. This is the same as splitting a column on a named-group regex with `D`. Extracted columns exist before filters, `unique` and `sort` run, so the view can use them. For example, to count users by email domain:
  `{"extract": [{"column": "email", "pattern": ".*@(?P<domain>.+)"}], "unique": ["domain"]}`
- **`compute`** adds columns calculated from the row's other columns, and **`where`** keeps rows that meet a condition. Both use the same [expressions](keybindings.md#expressions) as the `:let` and `:where` commands. Computed columns exist before `filters` and `where` run. For example, to list slow requests that didn't succeed, with latency in seconds:
  `{"compute": [{"name": "seconds", "expr": "latency / 1000"}], "where": ["latency > 500 && status != 200"]}`
  To count rows per stretch of time, compute a [time bucket](keybindings.md#time-buckets) and group by it. For example, errors per minute with their average latency, in time order:
  `{"compute": [{"name": "minute", "expr": "bucket(time, '1m')"}], "where": ["status >= 500"], "unique": ["minute"], "aggregates": ["avg(latency)"], "sort": "minute"}`
  A live stream without a timestamp column can be bucketed by when each row was read (UTC) with `bucket(_arrival, '1m')`.
  An expression that names a missing column, or has a mistake in it, fails the whole call and no tab opens. Rows that can't be evaluated (text where a number is needed, say) are left out by `where` and get an empty value from `compute`; the [row accounting](#row-accounting) counts them as `not_evaluated` on the filter step, or in `notes` for a computed column.
- **`unique`** groups rows by a composite key and adds a `count` column. Without a `sort`, the view is sorted by count, highest first, the same as the `U` keybinding.
- **`aggregates`** adds a column per group besides the count: `sum`, `avg`, `min`, `max` or `distinct` of a column, the same as the [`:agg` command](keybindings.md#aggregates-per-group). It needs `unique`. For example, revenue by region, largest first:
  `{"unique": ["region"], "aggregates": ["sum(amount)", "avg(amount)"], "sort": "sum(amount)", "sort_desc": true}`
  `sum`, `avg`, `min` and `max` use the cells that are numbers, in exact decimal arithmetic. Cells that aren't numbers are left out and counted in the [row accounting](#row-accounting), under `aggregates` and in `notes`; an agent should read that before quoting a total. A filter on `count` or on an aggregate column fails the call, because they're worked out after the rows have been filtered.
- Patterns are case-insensitive regular expressions.
- **You can see how each agent view was built.** The agent's log has the steps it applied, in order, and `V` on the tab shows them:
  ```
  1. extract domain from email via /.*@(?P<domain>.+)/
  2. group by domain
  3. sort by count ▼
  ```
  `nless_get_view` returns the same list as `recipe`. It also marks every derived column with `derived_from`, giving its source column and how it's extracted, so an agent can tell where a column came from.
- Anything that can't be applied, such as an unknown column, is skipped and reported in `warnings`. It doesn't fail the request.

### Highlights

Ask for something like *"highlight the error rows in red"* and the agent calls `nless_highlight`:

```json
{"tab": 0, "pattern": "^5", "column": "status", "color": "red", "scope": "row"}
```

- `column` limits the match to one visible column. Without it, any column can match.
- `scope` is `row` (the default) to color the whole row, or `match` to color only the matching text.
- `color` is `red` (the default), `orange`, `yellow`, `green`, `cyan`, `purple`, `pink` or `blue-grey`.
- The same pattern and column again changes the color or scope. `"remove": true` takes the highlight off.

These are the same highlights you pin with `+`, so `-` lists them for you to recolor or remove, and they're saved with sessions and views. The log says what was colored and how many rows matched. Highlights aren't part of a recipe.

### Rows it shows you

Ask *"show me an example"* and the agent calls `nless_show_row`:

```json
{"tab": 0, "where": "status >= 500", "occurrence": "last", "cursor_column": "status", "note": "the last failure before the restart"}
```

nless switches to the tab, puts your cursor on the row and colors it. The note is in a line above the status bar while the cursor is on the row.

- The row is given by one of `row` (its index, from 0, as `nless_get_rows` counts), `pattern` (a regex, with an optional `column`) or `where` (an [expression](keybindings.md#expressions)). `occurrence` is `first`, `last` or `next`, the first match under the cursor.
- Press `''` to go back to where you were. If you were following the tail, press `t` to follow it again.
- With `"focus": false` the row is marked and your cursor stays. An agent can mark several rows that way (up to 100 in a tab). Press `.` to go from one to the next.
- A mark stays on its row when you sort, filter or get new rows. In a grouped view it stays on the group.
- `:delmarks!` removes the marks, and the agent can remove them with `"clear": true`. They aren't saved with a session or a view, and changing the delimiter removes them.
- If no row matches, the call fails and your cursor stays.

### Lines that don't parse

`nless_get_unparsed` returns the lines that are in no row because they didn't fit the delimiter or log format. These are the lines the `~` key shows. Each has its line number, its text and the number of fields it split into. `fields_expected` is the number a row needs. Blank lines are only counted, and lines above the header are listed under `above_header`. It returns 50 lines at a time, or up to 1000 with `limit`; `offset` gets the next ones until `truncated` is `false`.

### Changing your tab's delimiter

An agent normally splits lines another way in a tab of its own (`delimiter` in the view spec above). When you ask it to fix your tab, it calls `nless_set_delimiter`:

```json
{"group": 0, "tab": 0, "delimiter": "pipe", "header": false}
```

It takes the same values as in a view spec, and `header` can be passed alone. The tab keeps its name, its place and its highlights, and starts again from every line of the input. Its filters, grouping, sort and computed columns go, because they were on the old columns. The result lists them, and the old delimiter, under `previous`, so the agent can put them back. A delimiter that can't split the lines is refused and the tab stays as it was. A notice tells you the tab changed.

### Stopping the input

`nless_list_sessions` and `nless_get_view` give each tab's `input`, which says whether its rows can still change:

| `input` | |
|---|---|
| `streaming` | Lines are still coming in |
| `following` | A file read to its end, read on if it grows (`tail -f`) |
| `paused` | You paused reading (`:pause`); lines wait to come in |
| `ended` | The input ended by itself: the rows won't change |
| `disconnected` | nless closed the input (`:disconnect`, or `--at-limit disconnect`). `input_closed` says at which line, whether a limit closed it, and how many lines read after the limit were not kept |
| `none` | nless writes the tab itself, as the agent's log |

Counts from a tab that is streaming are only true for that moment. When you want numbers that hold still, ask the agent to stop the input, and it calls `nless_disconnect`. This is `:disconnect` for that tab, and it can't be undone. A pipe's writer gets a broken pipe, a command nless started is told to end, and a file is no longer followed. Every tab of that input stops and keeps the rows it has. `tabs_on_input` in the result counts them.

### Recipes

`nless_export_recipe` returns the recipe for a tab, whoever built it. The recipe's `spec` has the same shape as the view spec above, written out in full from the original input, so it also covers views you built by hand and views made in several steps. nless writes nothing to disk for this call: the agent saves the JSON, and anyone can then run `nless --replay <file>` to rebuild the table and have it checked against the recorded input and result. See [Recipes](keybindings.md#recipes) for the checks and for what a recipe can't describe; in those cases the call fails and lists the reasons.

## Row accounting

`nless_get_view` and `nless_create_view` return an `accounting` object: an independent recount of the view from its source lines. It's the same check as the [`=` key](keybindings.md#row-accounting).

```json
{
  "source": {"kind": "input", "lines": 1004},
  "steps": [
    {"step": "header", "detail": "column names", "rows_in": 1004, "rows_out": 1003, "dropped": 1},
    {"step": "parse", "detail": "split on comma", "rows_in": 1003, "rows_out": 1001, "dropped": 2,
     "blank": 1, "examples": ["broken line"]},
    {"step": "filter", "detail": "status =~ /200/", "rows_in": 1001, "rows_out": 801, "dropped": 200},
    {"step": "group", "detail": "by domain", "rows_in": 801, "groups": 3}
  ],
  "expected": {"rows": 3, "sum_of_counts": 801},
  "shown": {"rows": 3, "sum_of_counts": 801},
  "reconciles": true,
  "problems": [],
  "unverified": [],
  "notes": ["extract 'domain': 1 of 801 rows did not match the pattern and have an empty value"]
}
```

- `reconciles` is `true` when the recount agrees with the tab, `false` when it doesn't (`problems` says how), and `null` when part of the view can't be recounted (`unverified` says which part: time windows, pattern filters on arrival time or source, or input that is still arriving and could explain the difference). A tab that shows more than its input holds is `false` even while input is arriving.
- Rows that an `extract` pattern doesn't match stay in the view with an empty value, and are counted in `notes`.
- A view with `aggregates` has an `aggregates` list when any cell was left out of a sum, average, minimum or maximum. Each entry names the aggregate columns it covers and gives `not_numbers` (cells holding something that isn't a number), the number of `groups` those are in, one `example`, `empty` (empty cells) and `rounded` (groups whose sum has more than 200 digits). The same figures are in `notes` as sentences. If a figure on screen differs from the recount, `reconciles` is `false` and `problems` names the group.
- When an agent builds a tab, its log has a one-line result, such as `✓ reconciles: view shows 3 groups, counts sum to 801`. `V` opens a [panel](keybindings.md#how-a-view-was-built) with the steps, the derived columns and the breakdown for any tab. A view that doesn't reconcile is also shown as an error notification.
- `source.kind` is `input` when the recount starts from the lines nless read, `parent` when it starts from the rows of the tab the view was derived from (for example a tab opened on a pivot or on excluded lines), and `view` when the tab keeps only its own rows.
- The recount costs one pass over the input and is cached until the view or its input changes. Pass `"accounting": false` to `nless_get_view` to skip it.

## Security

Each session listens on a Unix socket at `$XDG_RUNTIME_DIR/nless/<pid>.sock` (or `/tmp/nless-<uid>/` if that variable isn't set). The directory has mode `0700` and the socket `0600`, so only your user can connect. Nothing listens on the network. Data reaches the agent only when it calls `nless_get_rows`, `nless_get_unparsed`, `nless_show_row` (the values of that row), or `nless_create_view` and `nless_set_delimiter`, which return a short preview of rows. The examples of dropped lines in the row accounting are data too.
