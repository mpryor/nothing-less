# nless — UI layout, rendering and external interfaces (port spec)

Source of truth: the Python package at `nothing-less/nless/` (branch `spike/polars`, commit `b003078`).
Every rule cites `file:line` in that package. Paths are relative to `nless/` unless they start with
`tests/` or `docs/`. Where Python behaviour is a quirk or bug it is flagged **QUIRK** so the port can
decide whether to copy it.

Scope of this document:

1. Screen layout (ASCII sketch, widget tree, sizes)
2. Rendering rules: title/menu bar, group bar, tab bar, table view, raw view, status bar, overlays,
   prompts, notifications, modal screens
3. Mouse behaviour
4. Shell-command buffers, file opening, stdin source detection
5. Clipboard, file export / write formats, every file nless writes
6. Agent control server (Unix-socket NDJSON protocol) — full reference
7. MCP bridge (`nless-mcp`, JSON-RPC 2.0 over stdio) — full reference, tool schemas verbatim
8. Shared JSON shapes: view description, rows, accounting, recipe

Keybindings, ex-commands, config keys and data transforms are covered by sibling specs; they are
referenced here only where the UI depends on them.

---

## 1. Screen layout

### 1.1 ASCII sketch (two groups open, table view, prompt open)

```
row 0   │ nless   File  View  Data  Search                                         ? help │  #title_bar (height 1)
row 1   │╭───────────────────────────────────────────────────────────────────────────────╮│  #group_bar (border round,
row 2   ││ [📄 access.log]   ⏵ kubectl get events -w                                       ││   muted; only when >1 group,
row 3   │╰───────────────────────────────────────────────────────────────────────────────╯│   else height 0)
row 4   │ 1 original  2 +f:status=500  3 ✦ errors by host                                 │  Tabs (TabbedContent tab strip)
row 5   │ ━━━━━━━━━━                                                                       │  (active-tab underline)
row 6   │ count U P   host U          status #   path                                     │  table header row (line 0 of table)
row 7   │ 12          10.0.0.1        500        /api/v1/users                            │  data rows (zebra bg)
row 8   │ 9           10.0.0.7        500        /login                                   │
 ...    │ ...                                                                             │
row H-3 │ Type shell command (e.g. tail -f /var/log/syslog)                               │  bottom prompt (AutocompleteInput,
row H-2 │ > kubectl get pods_                                                             │   docked bottom inside TabPane)
row H-1 │ Sort: count desc | Filter: status='500' | Row: 1/42 Col: 1/4 | Delim: , | Unique: host │  #status_bar (dock bottom)
```

Notifications (Textual toasts) stack in the bottom-right corner above the status bar. The caption
overlay (demo mode) floats at 1/3 screen height, centred. The context menu floats at the mouse
position. Modal screens (help, recipe panel, getting-started, release notes) cover the screen.

### 1.2 Widget tree (`app.py:2147-2171`)

```
Screen
├── CaptionOverlay#caption_overlay        (overlay: screen; hidden unless demo/caption)
├── ContextMenu#context_menu              (overlay: screen; display:none until shown)
├── Vertical#top_bar                      (dock top, height auto, width 100%)   nless.tcss
│   ├── Horizontal#title_bar              (height 1, horizontal)
│   │   ├── Static#title_name             (width auto)  " " + brand("nless") + "  "
│   │   ├── Static#menu_file  .menu-label " File "   (muted)
│   │   ├── Static#menu_view  .menu-label " View "
│   │   ├── Static#menu_data  .menu-label " Data "
│   │   ├── Static#menu_search .menu-label " Search "
│   │   ├── Static#menu_spacer            (width 1fr)
│   │   └── Static#help_hint              (width auto) muted "<help key> help"; reverse on hover
│   └── Static#group_bar                  (height 0, padding 0 1; becomes auto + round border
│                                           when >1 group)
├── Vertical#group_<n>.buffer-group       (one per group; height 1fr; only the active one shown)
│   └── TabbedContent
│       ├── TabPane#buffer<pane_id> (label = tab label) ── NlessBuffer
│       │      └── Vertical
│       │          └── NlessDataTable  (.nless-view)   or   RawPager (.nless-view) in raw mode
│       │      (+ AutocompleteInput.bottom-input docked bottom while a prompt is open)
│       └── TabPane#buffer<m> ...
└── Static#status_bar.dock-bottom         (dock bottom; height 1 effectively — single line markup)
```

Sources: `app.py:2147-2171`, `nless.tcss:1-82`, buffer compose `buffer.py:355-364`.

Vertical budget: title bar 1 line; group bar 0 lines (single group) or 3 lines (1 content line +
round border top/bottom, `app_groups.py:274-289`); Textual tab strip 2 lines (labels + underline
— Textual default); status bar 1 line; prompt (when open) = input line(s) + optional 10-line
dropdown (`autocomplete.py:43-57`). The table gets the rest (`.buffer-group { height: 1fr }`).

### 1.3 Groups and tabs (data model visible in the UI)

* A **group** = one input source (stdin, a file, a shell command, a merge). Each group owns a
  `TabbedContent` of **buffers** (tabs). Only the active group's container is displayed
  (`app_groups.py:32-89`).
* Group names (`app.py:274-288`):
  * file: `📄 <basename>` (demo mode icon `\uf0f6`)
  * shell command / pipe: `⏵ <command>` (demo icon `\uf120`)
  * stdin source detection via `procutil.get_stdin_source()` (§4.3): `None` → `stdin`;
    result starting with `/` → file icon + basename; else command icon + text.
  * merged files: `⏵ merged (N files)`.
* When a second group is added, the first tab of group 0 is renamed `original`
  (`app_groups.py:32-67`). When closing back to one group, the first tab is renamed to the group
  name (`app_groups.py:97-126`).
* Group icon animation (`app_groups.py:142-168, 225-267`): for streaming groups, the `⏵` icon blinks
  (alternates with `\u2007` FIGURE SPACE) every 0.8 s tick on odd frames, only for the active group;
  when the stream finishes, `⏵` is shown as `✓`. Timer stops when nothing streams.
* Group bar text (`app_groups.py:225-241`): `" " + "   ".join(parts)` where parts are:
  active → `[bold <accent>]\[name][/]` (literal brackets around the name);
  hovered → `[reverse <muted>]name[/]`; other → `[<muted>]name[/]`.
  Click hit-testing `app_groups.py:291-303`: x starts at 1 (leading space), active label width
  `len(name)+2`, others `len(name)`, separator 3. (QUIRK: uses `len()`, so emoji icons that are
  2 cells wide shift hit boxes by one column; the bar also has 1 col border + 1 col padding that the
  hit test does not subtract — the app passes widget-relative x.)
* Tab label (`app_groups.py:170-187`): `"[<accent>]<n>[/] " + escape(name)` where n is the
  1-based tab number. Tabs are renumbered on close (`app.py:1534-1577`). `_tab_name` strips the
  leading number; `_strip_tab_icon` strips the group icon.
* New tab names follow the action that made them, e.g. `+u:col`/`-u:col` (pivot,
  `app.py:791-857`), `+f:col=val,...` (drill into pivot row, `app.py:1003-1036`), `merged`,
  `buffer<pane_id>` (`N`, `app.py:2118-2127`). With `add_prev_index` the previous tab number is
  prefixed (`app.py:1488-1523`).
* Agent-created tabs are prefixed `✦ ` (`control_server.py:50`).
* Digits `1`–`9` switch to tab n of the active group (`app.py:1038-1127`). `L`/`H` next/prev tab
  with wrap-around (`app.py:1613-1617`); `}`/`{` next/prev group (`app_groups.py:130-138`).
* Closing (`app.py:1534-1577`): `q` closes the current tab; closing the last tab of a group closes the
  group; closing the last tab of the last group exits the app. `Q` exits (or, in pipe-output mode,
  sends the view to stdout — §5.4).

---

## 2. Rendering rules

### 2.1 Theme slots (`theme.py:15-49`)

`NlessTheme` fields with default-theme values:

| slot | default | used for |
|---|---|---|
| cursor_bg / cursor_fg | `#0087d7` / `#d7ffff` | cursor cell (bold) |
| header_bg / header_fg | `#005f5f` / `#d7ffff` | header row (bold); highlighted-column bg |
| fixed_column_bg | `#111177` | pinned columns bg |
| row_odd_bg / row_even_bg | `#222222` / `#333333` | zebra rows |
| col_odd_fg / col_even_fg | `#bbbbbb` / `#dddddd` | zebra column text |
| scrollbar_bg / scrollbar_fg | `#1a1a1a` / `#555555` | scrollbars |
| search_match_bg / search_match_fg | `#005f00` / `#ffffff` | search spans; also mouse-hover bg |
| mark_bg | `#3a2a5c` | marked rows (`m` marks) |
| highlight | `#00ff00` | fg colour of newly streamed rows |
| accent | `#00ff00` | tab numbers, menu hover, borders of menus/panels, group bar active |
| status_tailing | `#00bb00` | "Tailing" in status bar |
| status_loading | `#ffaa00` | spinner/loading/flash text |
| muted | `#888888` | menu labels, separators, help hint |
| border | `green` | |
| brand | `green` | the "nless" title |

`theme.markup(slot, text)` = `[<color>]text[/<color>]`. Eight built-in themes exist
(`theme.py`), plus user themes (covered in the config spec).

### 2.2 Title bar (`app.py:2129-2145`, `app.py:170-223`)

* `#title_name`: `" " + [brand]nless[/brand] + "  "`.
* Menu labels: `" File "`, `" View "`, `" Data "`, `" Search "` in muted; hovered label redrawn in
  accent (`app.py:1728-1762`).
* `#help_hint`: muted `"<key> help"`, key = first key of the keymap's `app.help` binding (default `?`).
* Clicking a menu label opens the ContextMenu as a dropdown at `(label.x, label.y + 1)`
  (`app.py:1719-1726`); moving the mouse onto another label while a dropdown is open switches
  dropdowns. Menu contents (`app.py:170-223`), each item shows its key hint (first key bound to the
  action in the active keymap, `app.py:154-168`):

  * **File**: Open file, New buffer, Rename buffer, Merge buffers, Rename group, Write to file,
    Run command, Close buffer
  * **View**: Show/hide columns, Jump to column, Toggle arrival timestamps, Toggle tail mode,
    Column aggregations, Row accounting, How this view was built, View excluded lines,
    Reset highlights, Select theme, Select keymap, Sessions, Views
  * **Data**: Change delimiter, Split column, Undo column split, Extract JSON key,
    Auto-detect log format, Ex mode, Time window
  * **Search**: Search, Next match, Previous match, Search to filter, Filter column,
    Exclude from column, Filter all columns, Add highlight, Navigate highlights

### 2.3 Context menu (`contextmenu.py:19-160`)

* Overlay, `border: tall <accent>`, background `$surface`, padding `0 1`, max-width 50 (CSS) but
  width set explicitly.
* Column width `w = max_label + (3 + max_hint if any hint else 0)`; menu width = `w + 2 + 4`;
  height = `items + 2`.
* Position: requested `(x, y)`; if `y + h > term_h` → `y = max(0, y - h)` (flip up); if
  `x + w > term_w` → `x = max(0, term_w - w)`; clamp ≥0.
* Each line: `" " + label + pad + [accent]hint[/] + " "` (hint right-aligned within w), or
  `" " + label.ljust(w) + " "`. Highlighted line wrapped in `[reverse]`.
* Keys (forwarded by the app while open): `escape` closes; `up`/`k`, `down`/`j` move (no wrap);
  `enter` selects. Mouse: hover highlights (item = `event.y - 1`), left click selects, click on
  border dismisses; mouse-down is swallowed.
* Selected action runs on the buffer if it has `action_<name>`, else on the app
  (`app.py:1896-1912`). If opened from a group-bar right-click, switches to that group first.
* Item sets:
  * header right-click (`app.py:1846-1866`): Sort column, Pin/unpin column, Hide column,
    [Move left if col>0], [Move right if col<n-1], Split column, Pivot
  * cell right-click: Copy cell, Search cursor word, Filter by value, Exclude value,
    Add highlight, Sort column (`app.py:1867-1875`)
  * raw-pager right-click: same as cell minus Sort column (`app.py:1881-1894`)
  * tab right-click: Rename buffer, Close buffer; group bar right-click: Rename group, Close group
    (`app.py:1776-1800`).

### 2.4 Table view (`datatable.py`)

#### Geometry

* Column separator is **three spaces** `"   "` (`datatable.py:52-53`).
* Column width = max over header label and all cell texts of Python `len()` — code points, not
  terminal cells (`datatable.py:438-453`; buffer width cache `buffer.py:1399-1417`,
  `columnar.column_widths`). **No max width, no truncation, no ellipsis**: a 500-char cell makes a
  500-wide column; horizontal scroll reaches it. **QUIRK**: wide (CJK/emoji) chars misalign columns;
  the port should probably use display width (`unicode-width`) — decide deliberately.
* Virtual size = `(Σ widths + ncols * 3, rows + 1)` (header counts as a row) (`datatable.py:62-79`).
* Line 0 of the viewport is **always the header** (sticky). Viewport line `v ≥ 1` shows data row
  `scroll_y + v - 1` (`datatable.py:526-535`).
* **Fixed (pinned) columns** = the first `fixed_columns` columns (pinned & visible, `buffer.py:1295-1297`).
  They are drawn first on every line, unscrolled; horizontal scroll offset `x` applies only to the
  remaining columns, measured from the start of the first scrollable column
  (`datatable.py:485-524`, `541-547`).
* Pin refusal: pinning is refused if pinned width + new column width > app width / 2 —
  notification "Cannot pin — pinned columns would exceed half the screen width"
  (`buffer_actions.py:227-291`). Metadata columns cannot be pinned.

#### Header line (`datatable.py:485-524`)

* Each header cell = `label.ljust(width) + "   "`.
* Style: header (bold, header_bg/header_fg); column under mouse hover = header + reverse;
  "highlighted column" (cursor column) = header + reverse + bold.
* Fixed headers first, then the scrollable header strip cropped to `[x, x + viewport_width]`.
* Header label text = `f"{name} {' '.join(labels)}".strip()` (`buffer_columns.py:176-181`).
  Label markers:

  | marker | meaning | source |
  |---|---|---|
  | `#` | numeric column | `buffer.py:1048-1059` |
  | `@` | datetime column | `buffer.py:1048-1059` |
  | `⑃` | splittable (≥80 % of ≥3 non-empty samples contain one of `\|` `;` `=`) | `buffer.py:1152,1177` |
  | `P` | pinned | `buffer_actions.py:241,278` |
  | `U` | unique (pivot) key | `operations.py:47,55` |
  | `▲` / `▼` | sorted asc / desc | `buffer_actions.py:363-376`, `control.py:516-519` |

  **QUIRK**: `labels` is a Python `set` so marker order is unspecified; port should pick a fixed
  order (suggest `P U # @ ⑃ ▲▼`).
* The pivot `count` column is inserted at position 0 and pinned (`operations.py:67-87`).

#### Data lines (`datatable.py:526-641`)

Per row index `r`:

* `zebra = r % 2 != 0` (odd rows use `row_odd_bg`, even `row_even_bg`).
* `cursor_row = r == cursor_row`; `hover_row = r == mouse hover row`;
  `marked = r in marked_rows and not cursor_row` (marks are not drawn on the cursor row).
* Fixed cells (`i < fixed_columns`): style = cursor (if cursor cell) / fixed_bg+hover_bg (if hover
  cell) / fixed_bg+mark_bg (if marked) / fixed_bg; text followed by separator right-padded so the
  cell occupies `width + 3`. (**QUIRK**: padding is applied per rendered segment, so a fixed cell
  with style spans gets extra padding after each span — visible misalignment. Port: pad once.)
* Scrollable cells:
  * Skip whole columns left of the scroll offset; trim the first partially visible cell from the
    left by `x - accumulated_x` characters.
  * Base cell style (`datatable.py:142-160`): combine(cursor if cursor cell, column fg
    (`col_odd_fg` when `i` odd and not cursor, else `col_even_fg`), row bg (cursor bg if cursor
    cell, else zebra bg)). Separator style: zebra bg (or cursor bg on cursor cell).
  * Layer, in order, if not cursor cell: highlighted column → `bg header_bg`; hover cell →
    `bg search_match_bg`; marked row → `bg mark_bg` (marked applies even if hover).
  * Cell text style spans (StyledCell, §2.4.1) are drawn on top.
  * Trailing separator padded so the cell + separator = `width + 3`; trimmed if the first cell was
    trimmed into its separator.
* Lines below the last row render empty (widget background).
* Only the cursor **cell** is cursor-coloured, not the whole row.

#### 2.4.1 Styled cells (`cellstyle.py:20-98`)

A cell is plain text plus optional `base` style (whole cell) and `spans` `(start, end, style)`
drawn over the base. Text is **never** interpreted as markup. Sources:

* **New streamed rows**: base = theme `highlight` colour as foreground (`buffer.py:1856-1871`,
  `buffer_streaming.py:690-692`); only after the initial load is done
  (`buffer.py:421-444` — 1 s after mount and while the pipe backlog is < 16384 bytes). Cleared by
  "Reset highlights" (`buffer_actions.py:319-326`).
* **Search matches**: span style `"<search_match_fg> on <search_match_bg>"` on every non-empty match
  (`buffer_search.py:55-75`, `dataprocessing.py:622-649`); fixed columns are not searched.
* **Pinned highlights** (`+` key / agent `nless_highlight`) (`dataprocessing.py:676-716`):
  colour = `HIGHLIGHT_COLORS[name]` used as foreground. `scope=row` (whole_row) → the whole text of
  every cell in the row gets a span; applied first. `scope=match` → spans on matches only, from
  `fixed_columns` onward (or only in the named column). Column-restricted highlights match nothing
  if the column is hidden.

`HIGHLIGHT_COLORS` (`types.py:240-249`): red `#ff5555`, orange `#ffb86c`, yellow `#f1fa8c`,
green `#50fa7b`, cyan `#8be9fd`, purple `#bd93f9`, pink `#ff79c6`, blue-grey `#6272a4`.

#### Cursor and scrolling (`datatable.py:168-254, 397-425`)

* `move_cursor` clamps row/col to the data, then scrolls so the region
  `x = max(cell_x - fixed_width, 0)`, `width = cell_width + 3 + fixed_width`, `height = 2`
  (header + row) is visible. Posts `CellHighlighted` → status bar refresh.
* Page up/down move by `viewport_height - 1` rows. `G`/`g` bottom/top; `$`/`0` last/first column;
  `h/l` (also `b/B`, `w`) column left/right; `j/k` row.
* Resize clamps scroll offsets (`datatable.py:168-176`).
* Tail mode: after appending rows, cursor jumps to bottom (`buffer_streaming.py:699-700`).

### 2.5 Raw view (`rawpager.py`)

Used in raw mode (`--raw`, or merged inputs with differing delimiters).

* One "column" whose cell is the whole line. Virtual size = `(max len(line), nrows)`; **no header**
  (`rawpager.py:101-117`).
* Line rendering (`rawpager.py:274-335`): style = cursor (bold, cursor_fg on cursor_bg) for the
  cursor row, hover (col_even_fg on search_match_bg) for the hover row, else col_even_fg on
  row_even_bg (no zebra). The line is rendered via `cell_text` (spans as above), trimmed by
  `scroll_x` **in terminal cells** (a wide char straddling the boundary becomes a space), then padded
  with spaces to the viewport width in the row style — the cursor highlight spans the full width.
  Rows past the end: spaces in `bg row_even_bg`. No wrapping.
* Keys: same ids as the table; `h/l` scroll horizontally one step, `$`/`0` scroll to end/start,
  page = full viewport height (`rawpager.py:196-226`).
* Mouse: left click moves cursor; right click moves cursor and opens the raw context menu; wheel
  moves the cursor ±3 rows; hover tracked (`rawpager.py:235-270`).

### 2.6 Status bar (`statusbar.py`, `buffer.py:1728-1831`)

Single line, Rich markup. Built by `build_status_text` from the **current** buffer only
(`buffer.py:1729-1730`). Default format (`statusbar.py:14-27`):

```
[{cursor_fg}]{sort}[/{cursor_fg}] [{muted}]|[/{muted}] [{cursor_fg}]{filter}[/{cursor_fg}] [{muted}]|[/{muted}] [{cursor_fg}]{search}[/{cursor_fg}] [{muted}]|[/{muted}] [{cursor_fg}]{position}[/{cursor_fg}] [{muted}]|[/{muted}] [{cursor_fg}]{delimiter}[/{cursor_fg}] [{muted}]|[/{muted}] [{cursor_fg}]{unique}[/{cursor_fg}][{cursor_fg}]{time_window}[/{cursor_fg}][{cursor_fg}]{skipped}[/{cursor_fg}][{cursor_fg}]{session}[/{cursor_fg}][{cursor_fg}]{pipe}[/{cursor_fg}]{tailing}{loading} [{cursor_fg}]{behind}[/{cursor_fg}]
```

(`docs/configuration.md:31` shows an older default without `{delimiter}`/`{session}` — the code wins.)

Variables (`statusbar.py:69-180`):

| var | text |
|---|---|
| `sort` | `[bold]Sort[/bold]: <col> asc\|desc` or `""` |
| `filter` | `[bold]Filter[/bold]: ` + comma-joined: `where <expr>` / `[!]any='<text>'` / `[!]<col>='<text>'` |
| `search` | `[bold]Search[/bold]: '<pattern>'` while searching; else `... '<pattern>' (<idx+1> / <n> matches)` |
| `position` | `[bold]Row[/bold]: <row>/<rows> [bold]Col[/bold]: <col>/<cols>` (1-based cursor) |
| `row`,`rows`,`col`,`cols` | bare numbers |
| `unique` | `[bold]Unique[/bold]: a,b ` (set order) |
| `time_window` | `[bold]Window[/bold]: <w> (<col>) ` or `... <w> ` |
| `delimiter` | `[bold]Delim[/bold]: <d> ` |
| `skipped` | `[bold]Skipped[/bold]: <n:,> ` when >0 |
| `session` | `[bold]Session[/bold]: <name> ` |
| `behind` | `[yellow]⚠[/yellow] ` when back-pressure says the view is behind |
| `pipe` | `[bold]⇥ Pipe (<n:,> rows)[/bold] · Q to send ` (row info only when n>0) |
| `tailing` | `\| [bold][status_tailing]Tailing (`t` to stop)[/][/bold]` |
| `loading` | spinner: `\| [bold][status_loading]<frame> <reason>[ (<n:,> buffered)][/][/bold] `; else flash: `\| [green]✔[/green] [status_loading]<msg>[/] `; else `""` |
| `keymap`, `theme` | names |
| every theme slot name | its colour (for user formats) |

* Spinner frames `⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏`, advanced every 0.1 s while loading (`statusbar.py:12`,
  `buffer.py:1799-1831`). `buffered` = raw rows received − rows displayed.
* Flash messages last 3 s (`buffer.py:1767-1778`). After a deferred rebuild:
  `"Sorted|Searched|Loaded <n:,> rows"` (`buffer.py:1487-1497`).
* Unknown `{var}` in a user format → fall back to the default format (`statusbar.py:188-192`).
* Post-processing (`statusbar.py:194-212`), port exactly as regexes:
  1. remove empty markup pairs `\[([^\]/]+)\]\s*\[/\1\]`;
  2. collapse `  +` to one space;
  3. sep = `(?:\[[\w#/]+\])?\|(?:\[[\w#/]+\])?`; collapse runs of `(\s*sep\s*){2,}` to `" " + first sep + " "`;
  4. strip a leading and a trailing sep; `strip()`.
* Delimiter display name: `buffer._format_delimiter()` (see data spec).

### 2.7 Bottom prompt (`app.py:961-1001`, `autocomplete.py:40-57`)

* An `AutocompleteInput` with class `bottom-input`, docked bottom inside the **active TabPane**
  (so it sits above the status bar, below the table). Width 100 %, height auto. The placeholder is
  the prompt text (e.g. `Type shell command (e.g. tail -f /var/log/syslog)`).
* Dropdown of completions: 10 lines high, `border: solid green`, hidden until there are suggestions.
* Only one prompt per id; opening a duplicate is ignored. `escape` removes any open prompt/select
  (`app.py:1038-1127`). Submit dispatches on the prompt id (`app.py:1159-1206`).
* `NlessSelect` (theme/keymap pickers, merge picker) docks bottom similarly, list height 10,
  `border: solid green` (`nlessselect.py:39-43`).

### 2.8 Notifications

Textual toasts (bottom-right, stacked, default timeout 5 s unless given). Severities information /
warning / error. Messages that matter to the interfaces are listed in §§4–6.

### 2.9 Caption overlay (demo) (`caption.py`, `app.py:97-152`)

* Overlay, max-width 80 %, padding `1 3`, bold centred text, `$surface` bg, `border: tall <accent>`.
* Position: `text_w = len(text) + 8`, `x = (term_w - text_w) // 2`, `y = term_h // 3`. Default
  duration 3 s; demo key captions use 2 s and text `"<key>  →  <description>"`.
* `--demo` captions every key press that maps to a binding (except `#`), when focus is not an
  input/select. `#` opens the prompt "Type caption and press Enter" (`app.py:1991-2002`).

### 2.10 Modal / full screens

* **Excluded lines** (`unparsedlogsscreen.py`): full screen; `Static` line
  `"<n> logs not matching columns (delimiter '<d>'), press 'q' to close."` then a scrollable log of the
  stripped lines. `q` closes.
* **Recipe panel** (`V`, `recipepanel.py:291-387`): centred box width 90 % (max 110), max-height
  85 %, `border: tall <accent>`, padding `1 2`, scrollable. Body: bold-accent title
  `How this view was built` + muted `  <view name>`; then sections (`recipepanel.py:248-275`), each
  `"\n\n<heading>"` bold accent + lines indented 2: **Source**, **Steps** (`1. step` … or
  `none: every row of the source, as it was read`), **Derived columns** (name ljust + 2 spaces +
  how), **Rows** (accounting lines from `format_accounting`, "counting…" placeholder until the
  background recount finishes), then **Cannot be exported with :recipe** (`• reason`) or **Export**
  (`:recipe [path] writes this as a replayable file`). Footer muted `y copy · j/k scroll · q close`.
  Keys: `q`/`escape` close, `y` copies plain-text version (`as_text`, `recipepanel.py:278-288`),
  `j/k` scroll.
* Help screen (`help.py`), Getting-started (`gettingstarted.py`, shown at start when no input and
  `config.show_getting_started`), Release notes (`releasenotes.py`): modal, content covered by the
  keybindings/config spec.

---

## 3. Mouse summary

| where | action | source |
|---|---|---|
| menu label | click opens dropdown; hover switches open dropdown | `app.py:1719-1762` |
| group bar | click switches group; hover reverse-highlights; right-click menu | `app.py:1764-1800`, `app_groups.py:291-303` |
| tab | right-click menu (Rename/Close buffer) | `app.py:1776-1790` |
| table header | left click → move cursor to column + sort; right-click header menu | `app.py:1838-1866`, `datatable.py:303-395` |
| table cell | click moves cursor; double-click (<0.4 s, same row) drills into pivot group; right-click cell menu | `datatable.py:303-395`, `app.py:1830-1836` |
| table | wheel ±3 rows; hover tracking of row+column | `datatable.py:303-395` |
| raw pager | see §2.5 | `rawpager.py:235-270` |
| help hint | reverse on hover; click opens help | `nless.tcss`, `app.py:1807` |

---

## 4. Input sources and shell commands

### 4.1 Run command (`!`) (`app.py:438-464`, `input.py:209-244`)

* Prompt: `Type shell command (e.g. tail -f /var/log/syslog)`.
* `ShellCommandLineStream(command)`: `Popen(command, shell=True, stdout=PIPE, stderr=PIPE, text=True)`
  — i.e. `/bin/sh -c`. **stderr is captured and never read** (QUIRK: a chatty stderr can block the
  child once the pipe fills; the port should drain or inherit-to-null it).
* A new **group** named `⏵ <command>` is created with one buffer; subscribers are attached, then
  `start()` spawns a reader thread.
* Reader: first batch = up to 15 lines or 0.5 s (whichever first; the deadline is only checked
  between lines, readline itself blocks) → one `notify(batch)` (so delimiter inference sees several
  lines); then one `notify([line])` per subsequent line; `done = True` at EOF (group icon → ✓).
* Errors: notification `Error running command: <e>` (error).

### 4.2 Open file (`O`) (`app.py:434-494`)

Prompt for a path → new group `📄 <basename>` read by `StdinLineStream` on a thread. Error:
`Error opening file: <e>`. Files are followed like `tail -f` (stream is "caught up", never done).

### 4.3 Stdin source detection (`procutil.py`)

Best effort, returns `None` on any failure:

1. `fstat(0)`: regular file → path of fd 0 via `readlink /proc/self/fd/0` (Linux) or
   `fcntl F_GETPATH` (macOS); usable only if it starts with `/`, not `/dev/`, no `(deleted)`.
2. FIFO on Linux → scan `/proc/<pid>/fd/*` of every other process for an fd whose inode equals
   stdin's inode; return that process's `/proc/<pid>/cmdline` with NULs → spaces, stripped.
3. FIFO elsewhere → `ps -eo pgid,pid,command=` (2 s timeout); first process in our process group
   that is not us.

### 4.4 Merge (`app.py:525-557, 1208-1228`)

Multi-select of buffers, option label `📄 <group> / buffer<pane_id>`, value `"<gid>:<pane>"`. The
merged buffer gets a pinned `_source` column at position 0; tab name `merged`.

---

## 5. Clipboard, export and files written

### 5.1 Clipboard (`buffer_actions.py:31-50`, `recipepanel.py:372-384`)

* `y` (action `copy`) copies the **cursor cell's plain text** via the system clipboard (pyperclip).
  Success: `Cell contents copied to clipboard.` (information). Cell unreadable:
  `Cannot get cell value.` (error). Clipboard missing: if `$WAYLAND_DISPLAY` set →
  `Clipboard not available — install wl-clipboard (wl-copy/wl-paste).` else
  `Clipboard not available — install xclip or xsel.` (error). Tests: `tests/test_clipboard.py`.
* Recipe panel `y` copies the panel as plain text; `Recipe copied to clipboard.`
* Port: `arboard` or shell out to `wl-copy`/`xclip`/`xsel`/`pbcopy` with the same messages.

### 5.2 Write to file (`W`) (`app.py:559-563, 1129-1157`; `operations.py:138-228`)

* Prompt: `Type output file path (.csv, .tsv, .json, .txt)`.
* Format inferred from extension (`operations.py:199-212`): `.json`/`.jsonl` → json; `.tsv` → tsv;
  `.csv` → csv; `.txt`/`.log` → raw; `.md`/`.markdown` → markdown; `.html` → html; anything else → csv.
* Runs in a background thread; success `Wrote current view to <path>`; failure
  `Failed to write to file: <msg>` (error).
* Path `-`: the app exits first, then writes to `/dev/stdout` (waits up to 30 s for the exit event)
  (`operations.py:215-228`, `app.py:1129-1157`).
* Rows written = the current view's displayed rows (visible columns, current order); header = the
  visible column **labels including markers** (e.g. `count U P`, `status #`) — **QUIRK**, port
  should consider writing bare names.

Formats (`operations.py:138-180`):

| format | output |
|---|---|
| csv | Python `csv.writer` (minimal quoting, `\r\n` line terminator) header + rows |
| tsv | `csv.writer(delimiter="\t")` header + rows |
| json | JSON Lines: one `{"<label>": "<cell>", ...}` object per row (no header line) |
| raw | header and rows as tab-joined cells, `\n` terminated |
| markdown | `\| a \| b \|` with cells padded to column width, separator `\| --- \| --- \|` |
| html | `<table><thead><tr><th>..</th></tr></thead><tbody><tr><td>..</td></tr>...</tbody></table>` — **no HTML escaping** (QUIRK/bug) |

`BrokenPipeError` while writing is ignored (`operations.py:183-196`).

### 5.3 Batch / pipe output (`cli.py:244-418`)

* `-o/--output {csv,tsv,json,raw,markdown,html}` selects the format.
* Batch mode (no TUI) when `--no-tui`, or when stdout is not a TTY and transforms were given and
  `--tui` was not: transforms applied headless, current buffer written to stdout.
* Pipe mode (stdout not a TTY, TUI shown): real stdout is dup'd, `sys.stdout` points at stderr, the
  TUI draws on the terminal (size from `COLUMNS`/`LINES` from the stderr tty); status bar shows
  `⇥ Pipe (n rows) · Q to send`; on exit the current buffer is written to the saved stdout in the
  output format. Stdin data is read first, then fd 0 reopened from `/dev/tty` for keys.

### 5.4 Every file nless writes

| file | when | format | source |
|---|---|---|---|
| user-chosen export path | `W` / `:write` | §5.2 | `operations.py:215-228` |
| `~/.config/nless/history.json` | on exit | JSON list of `{"id": <prompt id>, "val": <text>}` | `app.py:291, 1525-1532` |
| config file (`~/.config/nless/config.json`) | theme/keymap change, update check cache | JSON indent 4, atomic replace | `config.py:106-112` |
| log formats file | saving a custom log format | JSON | `logformats.py:642-688` |
| session files | save session | JSON, atomic | `session.py:682-716` |
| recipe file (`<stem>.recipe.json` default) | `:recipe [path]` | JSON indent 2, `ensure_ascii=False`, trailing `\n` | `recipe.py:365-376` |
| control socket `<dir>/<pid>.sock` | `--listen` | Unix socket 0600 in dir 0700 | §6 |

The control server and MCP bridge never write files (`export_recipe` returns JSON only).

### 5.5 Update checks & misc notifications

* Release notes: `Updated to v<x> — press ? for What's New` (5 s) (`app.py:1914-1932`).
* Update check, at most once per 86400 s (cached in config as `last_update_check`,
  `latest_pypi_version`), skipped in demo/dev: `nless v<x> available — pip install --upgrade nothing-less`
  (8 s) (`app.py:1934-1979`).
* `action_open_link`: `wslview <url>` if available else the system opener (`app.py:1981-1989`).

---

## 6. Agent control server (`--listen`) — protocol reference

Files: `control_server.py` (transport + method handlers), `control.py` (spec parsing, view
description, rows). Tests: `tests/test_control.py`. User docs: `docs/agents.md`.

### 6.1 Transport

* **Unix domain stream socket**, one per nless process. Started on mount when `--listen` is given
  (`app.py:778-789`): notification `Agent control listening on <path>`; on failure error notification
  `Agent control disabled: <e>`.
* Directory (`control_server.py:56-62`): `base = $XDG_RUNTIME_DIR` if set else the system temp dir.
  If `base` is the temp dir → `<tmp>/nless-<uid>`; else `<base>/nless`.
* Socket path: `<dir>/<pid>.sock` (`control_server.py:65-66`).
* Start-up (`control_server.py:115-135`):
  1. `mkdir -p` with mode 0700.
  2. Refuse unless the dir is owned by the current uid and `mode & 0o077 == 0`:
     `RuntimeError("refusing to use control socket dir <dir>: must be owned by you with mode 0700")`.
  3. Sweep stale sockets: every `<digits>.sock` whose pid is not alive (`kill(pid, 0)`; EPERM counts as
     alive) is unlinked (`control_server.py:69-92`).
  4. Unlink any existing file at our path; bind with umask `0o177` (socket mode 0600); `listen(4)`.
  5. Accept loop on a daemon thread; **one thread per connection**.
* Stop: close and unlink (`control_server.py:137-147`).
* Framing: **newline-delimited JSON**, UTF-8. Each request is one line; each response one line
  (`json.dumps(obj) + "\n"`, sent with `MSG_NOSIGNAL`) (`control_server.py:97-102`). A connection may
  carry many requests, answered in order (`control_server.py:158-168`).
* Max request line: `1 << 20` bytes (1 MiB). Larger → `{"id": null, "error": {"message": "request too large"}}`.
* All state reads/mutations are marshalled onto the UI thread (`call_from_thread`); blocking
  waits (create_view, accounting) happen on the connection thread.
* First successful request on a server instance → notification `An agent connected to this session`
  title `Agent control` (`control_server.py:214-221`).

### 6.2 Message format

Request:
```json
{"id": 1, "method": "list_tabs", "params": {}}
```
Success:
```json
{"id": 1, "result": { ... }}
```
Error:
```json
{"id": 1, "error": {"message": "..."}}
```

* `id` is echoed verbatim (any JSON value; `null` if absent).
* `params` optional; a falsy value (`null`, `{}`, missing) → `{}`; non-object → error
  `params must be an object`.
* Errors from `handle_line` (`control_server.py:172-194`):
  * not valid JSON → `invalid JSON: <python json error text>`
  * not an object → `request must be a JSON object`
  * unknown method → `unknown method: <python repr>` e.g. `unknown method: 'foo'`, `unknown method: None`
  * `ControlError` → its message
  * any other exception → `internal error: <e>`

### 6.3 Methods (`control_server.py:196-208`)

`ping, list_tabs, get_view, get_rows, create_view, focus_tab, close_tab, rename_tab, highlight, export_recipe`

**Tab addressing** (`control_server.py:230-240`): `tab` is an index into the **active group's**
tabs. Missing/null → the tab the user is viewing. Otherwise must be an int `0..n-1`, else
`'<key>' must be a tab index 0..<n-1> in the active group` (key is `tab` or `source_tab`).

`_locate(buf)` → `{"group": <group index>, "tab": <tab index>}` or both `null` if not found
(`control_server.py:223-228`).

#### ping
```json
-> {"id":1,"method":"ping"}
<- {"id":1,"result":{"pid":12345,"version":"1.4.0","group":"📄 access.log"}}
```
(`control_server.py:244-254`; `group` = current group name.)

#### list_tabs (`control_server.py:256-282`)
```json
<- {"id":2,"result":{"groups":[
     {"index":0,"name":"📄 access.log","active":true,"tabs":[
        {"index":0,"name":"original","active":false,"row_count":1003,"agent_created":false},
        {"index":1,"name":"✦ errors by host","active":true,"row_count":12,"agent_created":true}]}]}}
```
Tab name = label text minus the number; fallback `buffer <i>`. `row_count` = displayed rows.

#### get_view (`control_server.py:288-309`)
Params: `tab?`, `accounting?` (default `true`).
Result = `describe_buffer(buf)` ∪ `_locate` ∪
`"cursor": {"row": <0-based cursor row>, "column": <column name or null>}` (cursor `null` on failure)
∪ `"accounting": <accounting object>` when `accounting` is true. See §8.1, §8.3.

#### get_rows (`control_server.py:311-325`, `control.py:662-699`)
Params: `tab?`, `offset` (int, default 0), `limit` (int, default 50), `columns?` (list of str).
Errors: `offset and limit must be integers`; `columns must be a list of column names`;
`offset must be >= 0`; `column(s) not visible: a, b; visible: x, y, z`.
`limit` is clamped to `0..1000`.
```json
<- {"id":3,"result":{"columns":["host","status"],"rows":[["10.0.0.1","500"]],
     "offset":0,"total":12,"truncated":true}}
```
`truncated = offset + len(rows) < total`. Cells are plain strings (styling stripped). Columns are
visible column **names** (no markers), in display order.

#### create_view (`control_server.py:456-484`, `control.py:100-231, 424-539`)
Params: `spec` (object, §6.4), `source_tab?`, `focus?` (default true).
* Copies the source buffer, applies the spec, names the tab `"✦ " + (spec.name or default_view_name(spec))`,
  adds it to the active group, focuses it if `focus`.
* Waits up to 30 s for the build; else `timed out waiting for the view to build`.
* Shows the agent recipe notification (title `Agent built <name>`, body `1. step\n2. step…` or
  `copy of source`, plus `⚠ <warning>` lines, timeout 10 s; also set as tab tooltip) and a one-line
  accounting notification (`app.py:711-776`).
* Result = `describe_buffer` ∪ `_locate` ∪ `"warnings": [..]` ∪ `"accounting": {...}` ∪
  `"preview": <get_rows result for offset 0, limit 20>`.

#### focus_tab (`control_server.py:327-334`)
Params `tab` → `{"tab": <index>}`.

#### rename_tab (`control_server.py:336-360`)
Params `tab` (int, required: `'tab' is required`), `name` (str, required: `'name' is required`).
Name normalised: collapse whitespace, strip a leading `✦`, strip; empty → `'name' must not be empty`.
Agent tabs keep the `✦ ` prefix. Notification `Renamed tab <idx+1>: <old> → <new>` (title `Agent control`).
Result `{"tab": i, "name": "<new>", "previous_name": "<old>"}`.

#### close_tab (`control_server.py:426-454`)
Params `tab` (required). Only agent tabs:
`can only close tabs created by an agent (marked ✦); ask the user to close other tabs`.
Result `{"closed": i, "tabs": [{"index","name","agent_created"}, ...]}` (remaining tabs). The last
remaining tab is never closed (silently).

#### highlight (`control_server.py:362-408`, `control.py:234-272`)
Params: `tab?`, `pattern` (required non-empty: `'pattern' is required`), `column?` (`"any"` = none;
must be a visible column: `no column '<c>' on screen; visible: ...`; non-string:
`'column' must be a column name`), `color?` (default `red`; else `'color' must be one of: red, orange, ...`),
`scope?` (`row` default | `match`; else `'scope' must be 'row' or 'match'`), `remove?` (bool).
Pattern is compiled case-insensitively (`invalid regex for ...` on error).
* Same pattern+column as an existing highlight → replaced (or removed). Remove with no match →
  `no such highlight on this tab`.
* Notification: `Highlighted [<color>]<label>[/]: <count:,> of <rows:,> rows (press - to change it)`
  or `Removed highlight: <label>`.
* Result: `_locate` ∪ `{"highlights": [describe_highlight...]}` ∪ (unless remove)
  `{"rows_highlighted": n, "rows_shown": m}`.
* `describe_highlight` → `{"pattern": str, "column": name|"any", "color": name, "scope": "row"|"match"}`.

#### export_recipe (`control_server.py:410-424`, `recipe.py:304-362`)
Params `tab?`. Result: the recipe object (§8.4). Errors: the `RecipeError` text, e.g.
`This view cannot be exported as a recipe:\n• <reason>...`, or
`This view cannot be exported: its rows could not be checked against the input (<why>)`, or
`The view changed while it was being exported; try again`. Nothing is written to disk.

### 6.4 View spec (`control.py:64-231`)

Known keys: `name, extract, compute, filters, where, unique, aggregates, sort, sort_desc, columns, search`.
Unknown keys → `unknown view spec field(s): a, b; expected: aggregates, columns, compute, extract, filters, name, search, sort, sort_desc, unique, where`.

| key | type | validation errors |
|---|---|---|
| `name` | str | `'name' must be a string` |
| `extract` | list of `{column, pattern}` | `'extract' must be a list`; `each extract needs string 'column' and 'pattern'`; `invalid regex for extract: <p!r> (<err>)`; `extract pattern <p!r> needs named groups, e.g. '.*@(?P<domain>.+)'`; `extract pattern <p!r> has unnamed groups; name them or make them non-capturing with (?:...)` |
| `compute` | list of `{name, expr}` | `'compute' must be a list`; `each compute needs string 'name' and 'expr'`; `compute '<name>': <err>` |
| `filters` | list of `{pattern, column?, exclude?}` | `'filters' must be a list`; `each filter needs a string 'pattern'`; `filter 'column' must be a string`; `invalid regex for <what>: <p!r> (<e>)` — case-insensitive; `column:"any"` = all |
| `where` | str or list of str | `'where' must be a string or list of strings`; `where <w!r>: <err>` |
| `unique` | list of str | |
| `aggregates` | list of `fn(col)` | `aggregates: <err>`; `aggregates: the same aggregate is listed twice` |
| `sort` | str | `'sort' must be a column name` |
| `sort_desc` | bool | |
| `columns` | list of str | |
| `search` | str | `'search' must be a string` |

Application order and warnings (`control.py:424-539`): extract → compute → filters → where →
unique → aggregates → sort → columns → search. Non-fatal warnings (returned in `warnings`):
`extract skipped: no column '<c>'`; `extract: column '<n>' already exists, kept the existing one`;
`filter skipped: no column '<c>'`; filtering on a unique key removes it (warning);
`unique skipped: 'count' cannot be a unique key`; `unique skipped: '<n>' is worked out per group`;
`unique skipped: no column '<n>'`; `sort skipped: no column '<c>'`; `column '<m>' not found`;
`columns skipped: none of the requested columns exist`. Fatal: filter on count/aggregate column →
`cannot filter on '<c>': it is worked out per group, after the rows have been filtered`.
With `unique` and no `sort` → sort by `count` desc. `columns` always keeps `count` and aggregate
columns.

Default name (`control.py:279-297`): space-joined parts `+x:g1,g2` (extract groups), `+c:<name>`,
`+f:<col|any>=<pattern>` / `!f:...` (exclude), `+w:<where>`, `+u:a,b`, `+a:<agg names>`,
`▼<sort>`/`▲<sort>`; empty → `view`.

Recipe step text (`control.py:553-577`): `extract <names> from <col> via /<p>/`,
`compute <n> = <e>`, `filter|exclude <col or 'any column'> ~ /<p>/`, `where <c>`,
`group by a, b`, `aggregate ...`, `sort by <s> ▼|▲`, `show only ...`, `search /<p>/`.

### 6.5 Client-side discovery (used by the MCP bridge, `mcp_bridge.py:46-105`)

* `discover()`: sweep stale sockets, glob `<dir>/*.sock` sorted, `ping` each with a 2 s timeout,
  skip failures; returns `[{"path", "pid", "version", "group"}]`.
* `ControlClient`: **a new connection per call**, incrementing ids, read one line; empty read →
  `nless closed the connection`; `error` → raise its message. Socket timeout 40 s.
* Session selection errors: `no running nless sessions found. Ask the user to start one with
  `nless --listen <file>` (or `cmd | nless --listen`).`; `multiple nless sessions running (pids: 1, 2); pass 'pid'`;
  `no nless session with pid <pid>`.

---

## 7. MCP bridge `nless-mcp` (`mcp_bridge.py`)

* Console script `nless-mcp`; registered with `claude mcp add nless -- nless-mcp` (`docs/agents.md`).
* Transport: **stdio, one JSON-RPC 2.0 message per line**. Blank lines skipped. Parse error →
  `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error: <e>"}}`. Non-object
  messages ignored (`mcp_bridge.py:548-564`).
* Messages without `id` (notifications, e.g. `notifications/initialized`) are ignored.
* `initialize` → result:
  ```json
  {"protocolVersion": "<requested if in SUPPORTED else 2025-06-18>",
   "capabilities": {"tools": {}},
   "serverInfo": {"name": "nless", "version": "<nless version>"},
   "instructions": "<INSTRUCTIONS>"}
  ```
  Supported: `2025-11-25`, `2025-06-18`, `2025-03-26`, `2024-11-05` (`mcp_bridge.py:27-29`).
* `ping` → `{}`. `tools/list` → `{"tools": TOOLS}`. Other methods →
  `{"code": -32601, "message": "method not found: <method>"}`.
* `tools/call` (`mcp_bridge.py:464-545`): `params.name`, `params.arguments`. Result always
  `{"content":[{"type":"text","text": <text>}], "isError": <bool>}` where text is
  `json.dumps(result, indent=1, ensure_ascii=False)` on success, or the error string on failure
  (JSON-RPC level success either way). Unknown tool → `isError` with `unknown tool: <name>`.
* Tool → control method mapping:

| tool | method | notes |
|---|---|---|
| nless_list_sessions | ping+list_tabs per discovered session | returns `[{"pid": p, ...list_tabs result}]` |
| nless_get_view | get_view | `accounting` forwarded only if given |
| nless_get_rows | get_rows | offset/limit/columns |
| nless_create_view | create_view | spec built from the spec keys of `arguments`; `source_tab`, `focus` |
| nless_close_tab | close_tab | |
| nless_highlight | highlight | |
| nless_rename_tab | rename_tab | |
| nless_export_recipe | export_recipe | |
| nless_focus_tab | focus_tab | |

  `pid` (optional on every tool except list_sessions) selects the session.

* `INSTRUCTIONS` (`mcp_bridge.py:31-39`), verbatim:

  > Drive nless, a terminal pager for tabular data, that the user has open in another terminal (started with `nless --listen`). The user sees every tab you create.
  > Typical flow: nless_list_sessions -> nless_get_view (columns, filters, cursor) -> nless_get_rows (small samples) -> nless_create_view to open a filtered / grouped / sorted tab for the user. Prefer creating views over pulling many rows: a `unique` view returns counts per key, and with `aggregates` sums, averages, minimums, maximums and distinct counts per key, which is usually what you need. To color rows without hiding any, use nless_highlight.

### 7.1 Tool schemas (verbatim `TOOLS`, `mcp_bridge.py:150-447`)

Generated with `json.dumps(TOOLS, indent=2, ensure_ascii=False)`; the Rust port should embed this
JSON byte-for-byte (e.g. `include_str!`).

```json
[
  {
    "name": "nless_list_sessions",
    "description": "List running nless sessions (started with --listen), their groups and tabs with row counts.",
    "inputSchema": {
      "type": "object",
      "properties": {}
    }
  },
  {
    "name": "nless_get_view",
    "description": "Describe a tab: columns (name, type, hidden), active filters, unique keys, sort, search, highlights, row count, and the user's cursor position. No row data. 'accounting' is an independent recount from the source lines: every line is either a header, not parsed, removed by a named filter, or in the view. 'steps' gives rows in / out / dropped for each; 'notes' names rows an extract pattern did not match. 'reconciles' is true when the recount agrees with what the tab shows, false when it does not (see 'problems'), null when it could not be checked (see 'unverified'). Report counts to the user only from a view that reconciles, and say so when it does not.",
    "inputSchema": {
      "type": "object",
      "properties": {
        "pid": {
          "type": "integer",
          "description": "nless process id; optional if only one session is running"
        },
        "tab": {
          "type": "integer",
          "description": "Tab index within the active group (from nless_list_sessions); defaults to the tab the user is viewing"
        },
        "accounting": {
          "type": "boolean",
          "default": true,
          "description": "Recount the view from its source lines. Costs one pass over the input the first time; set false to skip on very large inputs."
        }
      }
    }
  },
  {
    "name": "nless_get_rows",
    "description": "Read rows from a tab exactly as displayed (after filters/sort/grouping). Keep 'limit' small; create a grouped view instead of reading many rows.",
    "inputSchema": {
      "type": "object",
      "properties": {
        "pid": {
          "type": "integer",
          "description": "nless process id; optional if only one session is running"
        },
        "tab": {
          "type": "integer",
          "description": "Tab index within the active group (from nless_list_sessions); defaults to the tab the user is viewing"
        },
        "offset": {
          "type": "integer",
          "minimum": 0,
          "default": 0
        },
        "limit": {
          "type": "integer",
          "minimum": 1,
          "maximum": 1000,
          "default": 50
        },
        "columns": {
          "type": "array",
          "items": {
            "type": "string"
          },
          "description": "Subset of visible columns to return"
        }
      }
    }
  },
  {
    "name": "nless_create_view",
    "description": "Open a new tab in the user's nless, derived from a source tab. Filters are ADDED to the source tab's filters (views only narrow; derive from tab 0 to start broad). 'unique' groups rows by those columns into a composite key and adds a 'count' column (sorted by count desc unless 'sort' is given). Patterns are case-insensitive regexes. Returns the new tab's state, warnings for anything skipped, and a preview of rows. The tab is marked ✦ so the user knows an agent made it. 'accounting' is an independent recount from the source lines: every line is either a header, not parsed, removed by a named filter, or in the view. 'steps' gives rows in / out / dropped for each; 'notes' names rows an extract pattern did not match. 'reconciles' is true when the recount agrees with what the tab shows, false when it does not (see 'problems'), null when it could not be checked (see 'unverified'). Report counts to the user only from a view that reconciles, and say so when it does not.",
    "inputSchema": {
      "type": "object",
      "properties": {
        "pid": {
          "type": "integer",
          "description": "nless process id; optional if only one session is running"
        },
        "source_tab": {
          "type": "integer",
          "description": "Tab to derive from; defaults to the tab the user is viewing"
        },
        "name": {
          "type": "string",
          "description": "Short tab label"
        },
        "extract": {
          "type": "array",
          "description": "Derive new columns from an existing one, applied before filters/unique/sort. Each named group in the regex becomes a column, which you can then filter, group or sort by. E.g. group by email domain: extract [{column: 'email', pattern: '.*@(?P<domain>.+)'}], unique ['domain']. The regex is matched from the start of the cell.",
          "items": {
            "type": "object",
            "properties": {
              "column": {
                "type": "string",
                "description": "Source column"
              },
              "pattern": {
                "type": "string",
                "description": "Regex with named groups (?P<name>...); no unnamed groups"
              }
            },
            "required": [
              "column",
              "pattern"
            ]
          }
        },
        "compute": {
          "type": "array",
          "description": "Add columns computed from the row's other columns, applied after extract and before filters. E.g. [{name: 'kb', expr: 'bytes / 1024'}]. Expression syntax: column names (in `backticks` if they have spaces or punctuation), numbers, 'quoted text'; + - * /; == != < <= > >=; =~ and !~ with a quoted case-insensitive regex; && || ! (or and/or/not); contains(a, b), startswith(a, b), endswith(a, b), len(a), upper(a), lower(a), abs(x), round(x, digits), bucket(time, '5m'). bucket gives the start of the time bucket a timestamp falls in, as text such as '2026-03-09 14:05:00': compute it and list it under 'unique' to count rows per bucket (sizes: a number and s, m, h or d that divides a day evenly, such as 10s, 1m, 5m, 1h, 1d; the cell's own clock time and UTC offset are kept, Unix times are read as UTC). When no column holds an absolute time, bucket(_arrival, '1m') goes by when nless read each row, in UTC: use it for live streams, not for a file, whose rows were all read when it was opened; say that these are arrival times when you report them. Arithmetic is exact decimal. A row whose cells cannot be evaluated (text or an empty cell where a number is needed, division by zero) is left out by 'where' and gets an empty value from 'compute'; the accounting reports how many rows that was as 'not_evaluated'. Quote a value to compare it as text: zip == '01234'.",
          "items": {
            "type": "object",
            "properties": {
              "name": {
                "type": "string",
                "description": "New column"
              },
              "expr": {
                "type": "string",
                "description": "Expression"
              }
            },
            "required": [
              "name",
              "expr"
            ]
          }
        },
        "where": {
          "type": "array",
          "items": {
            "type": "string"
          },
          "description": "Conditions a row must meet, e.g. ['latency > 500 && status != 200']. Use this for numeric comparisons and compound conditions; use 'filters' for a plain regex on one column. Expression syntax: column names (in `backticks` if they have spaces or punctuation), numbers, 'quoted text'; + - * /; == != < <= > >=; =~ and !~ with a quoted case-insensitive regex; && || ! (or and/or/not); contains(a, b), startswith(a, b), endswith(a, b), len(a), upper(a), lower(a), abs(x), round(x, digits), bucket(time, '5m'). bucket gives the start of the time bucket a timestamp falls in, as text such as '2026-03-09 14:05:00': compute it and list it under 'unique' to count rows per bucket (sizes: a number and s, m, h or d that divides a day evenly, such as 10s, 1m, 5m, 1h, 1d; the cell's own clock time and UTC offset are kept, Unix times are read as UTC). When no column holds an absolute time, bucket(_arrival, '1m') goes by when nless read each row, in UTC: use it for live streams, not for a file, whose rows were all read when it was opened; say that these are arrival times when you report them. Arithmetic is exact decimal. A row whose cells cannot be evaluated (text or an empty cell where a number is needed, division by zero) is left out by 'where' and gets an empty value from 'compute'; the accounting reports how many rows that was as 'not_evaluated'. Quote a value to compare it as text: zip == '01234'."
        },
        "filters": {
          "type": "array",
          "items": {
            "type": "object",
            "properties": {
              "column": {
                "type": "string",
                "description": "Column name, or omit / 'any' for all columns"
              },
              "pattern": {
                "type": "string",
                "description": "Case-insensitive regex"
              },
              "exclude": {
                "type": "boolean",
                "default": false
              }
            },
            "required": [
              "pattern"
            ]
          }
        },
        "unique": {
          "type": "array",
          "items": {
            "type": "string"
          },
          "description": "Columns forming a composite key to group by"
        },
        "aggregates": {
          "type": "array",
          "items": {
            "type": "string"
          },
          "description": "With 'unique': a column per group besides the count, e.g. ['sum(amount)', 'avg(amount)', 'distinct(region)']. Functions: sum, avg, min, max, distinct. sum/avg/min/max use the cells that are numbers, in exact decimal arithmetic; cells that are not numbers are left out and reported in the accounting ('aggregates'), so check it before quoting a total. A group with no number shows an empty cell. distinct counts different cell texts, an empty cell being one. Sort by one with 'sort'. Filter rows with 'filters'/'where' first: an aggregate cannot be filtered on."
        },
        "sort": {
          "type": "string",
          "description": "Column to sort by ('count' after grouping)"
        },
        "sort_desc": {
          "type": "boolean",
          "default": false
        },
        "columns": {
          "type": "array",
          "items": {
            "type": "string"
          },
          "description": "Show only these columns"
        },
        "search": {
          "type": "string",
          "description": "Regex the user can step through with n/p. To color rows or text, use nless_highlight on the new tab instead."
        },
        "focus": {
          "type": "boolean",
          "default": true,
          "description": "Switch the user to the new tab"
        }
      }
    }
  },
  {
    "name": "nless_close_tab",
    "description": "Close a tab you created (marked ✦, agent_created=true in nless_list_sessions). Tabs the user made cannot be closed. Indexes of later tabs shift down by one; the result lists the remaining tabs.",
    "inputSchema": {
      "type": "object",
      "properties": {
        "pid": {
          "type": "integer",
          "description": "nless process id; optional if only one session is running"
        },
        "tab": {
          "type": "integer",
          "description": "Tab index within the active group"
        }
      },
      "required": [
        "tab"
      ]
    }
  },
  {
    "name": "nless_highlight",
    "description": "Color rows, or just the matching text, in a tab and keep every row visible. Use this when the user asks to highlight, mark or color something; it is not a filter or a search. Works on any tab, the user's own included, and changes colors only; new streamed rows are colored as they arrive. Several highlights can be active with different colors. Calling again with the same pattern and column changes its color or scope. Look at the columns and a few rows first to choose a pattern: 'highlight error rows' may be column 'status' with '^5', or column 'type' with 'Warning'. Returns how many of the rows now shown match; if that is 0, say so.",
    "inputSchema": {
      "type": "object",
      "properties": {
        "pid": {
          "type": "integer",
          "description": "nless process id; optional if only one session is running"
        },
        "tab": {
          "type": "integer",
          "description": "Tab index within the active group (from nless_list_sessions); defaults to the tab the user is viewing"
        },
        "pattern": {
          "type": "string",
          "description": "Case-insensitive regex"
        },
        "column": {
          "type": "string",
          "description": "Visible column to match in; omit for any column"
        },
        "color": {
          "type": "string",
          "enum": [
            "red",
            "orange",
            "yellow",
            "green",
            "cyan",
            "purple",
            "pink",
            "blue-grey"
          ],
          "default": "red"
        },
        "scope": {
          "type": "string",
          "enum": [
            "row",
            "match"
          ],
          "default": "row",
          "description": "Color the whole row, or only the matching text"
        },
        "remove": {
          "type": "boolean",
          "default": false,
          "description": "Remove the highlight with this pattern and column"
        }
      },
      "required": [
        "pattern"
      ]
    }
  },
  {
    "name": "nless_rename_tab",
    "description": "Rename a tab in the active group, the user's own included. Rename a tab the user made only when they ask. Tabs you created keep their ✦ mark.",
    "inputSchema": {
      "type": "object",
      "properties": {
        "pid": {
          "type": "integer",
          "description": "nless process id; optional if only one session is running"
        },
        "tab": {
          "type": "integer",
          "description": "Tab index within the active group"
        },
        "name": {
          "type": "string",
          "description": "New name, without the ✦"
        }
      },
      "required": [
        "tab",
        "name"
      ]
    }
  },
  {
    "name": "nless_export_recipe",
    "description": "Export a tab's view as a recipe: a JSON document that rebuilds the view from its input without the TUI. Save the result to a file and run `nless --replay <file> [input]`; replay checks the input against the recorded line count and sha256, recounts the rows from the input, and compares the output with the recorded row count and sha256 before writing the table. The recipe holds the delimiter, the view spec, the accounting and those fingerprints, and no rows. Use it to hand a result to someone who needs to reproduce it. Fails, saying why, for a view the spec cannot express (JSON or split columns, substitutions, time windows, merged inputs).",
    "inputSchema": {
      "type": "object",
      "properties": {
        "pid": {
          "type": "integer",
          "description": "nless process id; optional if only one session is running"
        },
        "tab": {
          "type": "integer",
          "description": "Tab index within the active group (from nless_list_sessions); defaults to the tab the user is viewing"
        }
      }
    }
  },
  {
    "name": "nless_focus_tab",
    "description": "Switch the user's nless to a tab in the active group.",
    "inputSchema": {
      "type": "object",
      "properties": {
        "pid": {
          "type": "integer",
          "description": "nless process id; optional if only one session is running"
        },
        "tab": {
          "type": "integer",
          "description": "Tab index within the active group (from nless_list_sessions); defaults to the tab the user is viewing"
        }
      },
      "required": [
        "tab"
      ]
    }
  }
]
```

---

## 8. Shared JSON shapes

### 8.1 describe_buffer (`control.py:615-659`)

```json
{
  "columns": [
    {"name": "host", "type": "string", "hidden": false, "pinned": false},
    {"name": "domain", "type": "string", "hidden": false, "pinned": false,
     "derived_from": {"source": "email", "via": "regex", "pattern": ".*@(?P<domain>.+)"}}
  ],
  "filters": [{"column": "status", "pattern": "500", "exclude": false}, {"where": "latency > 500"}],
  "unique": ["host"],
  "aggregates": ["sum(bytes)"],
  "sort": "count",
  "sort_desc": true,
  "search": null,
  "highlights": [{"pattern": "^5", "column": "status", "color": "red", "scope": "row"}],
  "delimiter": ",",
  "row_count": 12,
  "tailing": false,
  "recipe": ["filter status ~ /500/", "group by host", "sort by count ▼"]
}
```
* `columns` lists **all** columns including hidden ones, ordered by render position; `type` is
  `auto|string|numeric|datetime` (`types.py:74-78`). `filters[].column` is `"any"` for any-column filters. `delimiter`: name for named delimiters,
  regex pattern for regex, else the value. `unique` sorted. `aggregates` = aggregate column names. `sort_desc` is false when no sort.
  `recipe` (the un-numbered step strings) only for agent-built tabs.
* `derived_from` (`control.py:580-612`): aggregate `{source, via:"aggregate", function}`;
  expression `{via:"expr", expr, columns}`; JSON `{source, via:"json", key}`; key=value
  `{source, via:"kv", key}`; regex `{source, via:"regex", pattern}`; split
  `{source, via:"split", delimiter, part}`.

### 8.2 buffer_rows — see get_rows (§6.3).

### 8.3 Accounting (`accounting.py:339-703, 801-857`)

```json
{
  "source": {"kind": "input|parent|view", "lines": 1004},
  "steps": [
    {"step": "preamble|header|parse|filter|time_window", "detail": "...",
     "rows_in": 1004, "rows_out": 1003, "dropped": 1,
     "blank": 1, "not_evaluated": 3, "examples": ["..."]},
    {"step": "group", "detail": "by host", "rows_in": 801, "groups": 3}
  ],
  "expected": {"rows": 3, "sum_of_counts": 801},
  "shown":    {"rows": 3, "sum_of_counts": 801},
  "reconciles": true,
  "problems": [],
  "unverified": [],
  "notes": [],
  "aggregates": [ {"aggregates": ["sum(bytes)"], "empty": 0, "not_numbers": 0, "groups": 0, "example": null, "rounded": 0} ]
}
```
* `blank`, `not_evaluated`, `examples` optional on a step; examples ≤3, each ≤120 chars.
* `sum_of_counts` only for grouped views; `aggregates` only when something was left out.
* `reconciles`: `true` / `false` / `null` (unverified).
* Text forms used in the UI:
  * `summary` (`accounting.py:801-812`): `✓ reconciles: view shows <N rows | N groups, counts sum to M>`,
    `✗ DOES NOT RECONCILE: <problems; joined>`, `? not verified (<what>): <unverified>`.
  * `format_accounting` (`accounting.py:815-857`): first line `<n:,> lines read from the input`
    (/`rows in the parent view`/`rows held by this view`, singular when 1); per step
    `  −<dropped:,> <label>  → <rows_out:,> left` (labels: preamble, header,
    `not parsed into columns`, `filter <detail>`, `outside the time window (not verified)`;
    `, <n> of them blank`, `, <n> of them could not be evaluated`; examples as `      e.g. <ex>`;
    parse steps with 0 dropped omitted); group step `  <n rows> → <n groups> by ...`;
    `  note: <n>` lines; then the summary.
  * UI (`app.py:740-776`): not reconciling → error toast titled
    `Row accounting: numbers do not add up`, 30 s, full breakdown; otherwise toast `Row accounting`,
    info (true) / warning (null), full breakdown 20 s (`=` key) or summary 8 s (after agent view).

### 8.4 Recipe (`recipe.py:304-352`)

```json
{
  "kind": "nless-recipe",
  "format": 1,
  "nless_version": "1.4.0",
  "exported_at": "2026-12-17T10:00:00+00:00",
  "view": "✦ errors by host",
  "source": {"path": "/abs/access.log", "name": "access.log", "bytes": 123456,
             "lines": 1004, "sha256": "<hash_lines>"},
  "delimiter": ",",
  "spec": { "...view spec, §6.4..." : null },
  "steps": ["filter status ~ /500/", "group by host", "sort by count ▼"],
  "output": {"columns": ["count", "host"], "rows": 12, "sha256": "<hash_table>"},
  "accounting": { "...accounting without step examples..." : null }
}
```
* `hash_lines`: sha256 over each source line with trailing `\r\n` stripped, UTF-8 (replace errors),
  plus `\n` (`recipe.py:69-79`) — equals `sha256sum` for a normal Unix text file.
* `hash_table`: sha256 over `json.dumps(row, ensure_ascii=False, separators=(",",":")) + "\n"` for
  the header then each row (`recipe.py:82-91`). Columns here are bare names (no markers), visible,
  in render order (`recipe.py:94-101`). **Port must reproduce Python's `json.dumps` escaping exactly**
  (non-ASCII kept raw; `\"`, `\\`, `\n`, `\uXXXX` for other control chars) for hashes to match.
* `delimiter` is `"raw"` in raw mode, the regex pattern for regex delimiters.
* Replay exit codes: 0 ok, 1 failed, 2 unverified (`recipe.py:42-45`).

---

## 9. Open questions / uncertain areas

* Textual-provided chrome (tab strip height/underline, toast placement and look, scrollbar width,
  input widget appearance) is described from Textual defaults, not nless code.
* Group-bar click hit-testing and table widths use `len()` not display width; whether to copy that
  is a port decision.
* Header marker order is nondeterministic in Python (set iteration).
* Help / getting-started / release-notes screen contents and sessions/views menus are not detailed
  here (see keybindings/config specs).
