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
| `nless_get_view` | A tab's columns and types, filters, unique keys, sort, row count and your cursor position. No row data. |
| `nless_get_rows` | Rows exactly as displayed, with a limit (default 50, max 1000) |
| `nless_create_view` | Open a new tab derived from a source tab |
| `nless_focus_tab` | Switch your nless to a tab |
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
- **`unique`** groups rows by a composite key and adds a `count` column. Without a `sort`, the view is sorted by count, highest first, the same as the `U` keybinding.
- Patterns are case-insensitive regular expressions.
- **You can see how each agent view was built.** When the tab opens, nless shows a notification listing the steps the agent applied, in order. The same list appears when you hover over the tab:
  ```
  1. extract domain from email via /.*@(?P<domain>.+)/
  2. group by domain
  3. sort by count ▼
  ```
  `nless_get_view` returns the same list as `recipe`. It also marks every derived column with `derived_from`, giving its source column and how it's extracted, so an agent can tell where a column came from.
- Anything that can't be applied, such as an unknown column, is skipped and reported in `warnings`. It doesn't fail the request.

## Security

Each session listens on a Unix socket at `$XDG_RUNTIME_DIR/nless/<pid>.sock` (or `/tmp/nless-<uid>/` if that variable isn't set). The directory has mode `0700` and the socket `0600`, so only your user can connect. Nothing listens on the network. Data reaches the agent only when the agent calls `nless_get_rows` or `nless_create_view`, which returns a short preview of rows.
