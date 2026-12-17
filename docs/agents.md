# Agent Control (experimental)

nless can let an AI agent such as Claude Code drive a session **you are looking at**. The agent reads the columns, filters and cursor position you see, then opens new filtered, grouped or sorted views as tabs in your nless. You see every change, and you can explore, extend or close any tab the agent opens.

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

Tabs created by an agent are marked with `✦`. A notification appears the first time an agent connects.

## Tools

| Tool | Purpose |
|---|---|
| `nless_list_sessions` | Running `--listen` sessions, their groups and tabs |
| `nless_get_view` | A tab's columns and types, filters, unique keys, sort, row count, your cursor position and its [row accounting](#row-accounting). No row data. |
| `nless_get_rows` | Rows exactly as displayed, with a limit (default 50, max 1000) |
| `nless_create_view` | Open a new tab derived from a source tab |
| `nless_export_recipe` | A tab's view as a [recipe](keybindings.md#recipes): the spec, the input's line count and hash, the accounting and the result's hash. Saved to a file, `nless --replay` rebuilds and checks the view without the TUI. |
| `nless_highlight` | Color matching rows, or just the matching text, in any tab. It changes colors only: no rows are hidden, and new rows are colored as they arrive. |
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

- **Filters are added** to the source tab's filters. Views can only narrow the source. To start broad, derive from tab `0`.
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
- **You can see how each agent view was built.** When the tab opens, nless shows a notification listing the steps the agent applied, in order. The same list appears when you hover over the tab:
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

These are the same highlights you pin with `+`, so `-` lists them for you to recolor or remove, and they're saved with sessions and views. A notification tells you what was colored and how many rows match. Highlights aren't part of a recipe.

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
- When an agent builds a tab, you see a one-line result, such as `✓ reconciles: view shows 3 groups, counts sum to 801`. The full breakdown is added to the tab's tooltip, and `V` opens a [panel](keybindings.md#how-a-view-was-built) with the steps, the derived columns and the breakdown for any tab. A view that doesn't reconcile is shown as an error.
- `source.kind` is `input` when the recount starts from the lines nless read, `parent` when it starts from the rows of the tab the view was derived from (for example a tab opened on a pivot or on excluded lines), and `view` when the tab keeps only its own rows.
- The recount costs one pass over the input and is cached until the view or its input changes. Pass `"accounting": false` to `nless_get_view` to skip it.

## Security

Each session listens on a Unix socket at `$XDG_RUNTIME_DIR/nless/<pid>.sock` (or `/tmp/nless-<uid>/` if that variable isn't set). The directory has mode `0700` and the socket `0600`, so only your user can connect. Nothing listens on the network. Data reaches the agent only when the agent calls `nless_get_rows` or `nless_create_view`, which returns a short preview of rows.
