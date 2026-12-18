# nless — Keybindings & Actions Behavioral Spec

Source of truth: the Python repo `/home/matt/projects/nothing-less` (branch `spike/polars`, commit `b003078`).
All `file:line` refs are relative to `nless/` in that repo. Strings in `"…"` are verbatim (Rich markup kept where present).
Line numbers are approximate (±5) where marked `~`.

Contents

1. Dispatch model
2. Keymaps (default per-context tables, less, emacs, custom, conflicts)
3. Action reference (grouped like the help screen)
4. Ex mode (`:`) commands
5. Prompt widget (AutocompleteInput) & suggestion providers
6. Select popup (NlessSelect) & context menu
7. Buffer / tab / group model
8. Status bar
9. Mouse, menu bar, title bar
10. Help screen
11. Getting-started screen & other modal screens
12. Known quirks / ambiguities to preserve or decide on

---

## 1. Dispatch model

nless is a Textual app. Key handling works in this order:

1. **`NlessApp.on_key`** (app.py:1038-1127) runs first for every key event. It handles:
   - the context menu (if it is open),
   - Escape on prompts and selects,
   - the mark-jump state machine (`'`),
   - Enter (drill into a pivot row),
   - digits `1`-`9` (switch tab).
2. **Bindings** are then resolved from the focused widget up the DOM:
   - The focused view is a `Datatable` (datatable.py:36-49) or a `RawPager` (rawpager.py:43). Bindings use ids `table.*`.
   - Next is the enclosing `NlessBuffer` (buffer.py:122-201). Ids are `buffer.*`.
   - Last is the `NlessApp` (app.py:307-432). Ids are `app.*`.
   - The first namespace whose `run_action` returns truthy wins. If the action method does not exist on that namespace, the search falls through to the next one.
   - Example: buffer binding `q` → `quit` has no `action_quit` on NlessBuffer, so `q` falls through to app `q` → `close_active_buffer`.
3. **Overlays capture keys while focused.** This applies when a prompt (AutocompleteInput) or a select (NlessSelect) is focused. Printable keys go to the Input. View bindings don't fire because focus is not in the view.
4. **Modal screens** (Help, GettingStarted, ReleaseNotes, Recipe, UnparsedLogs) have their own bindings. App bindings still apply underneath only if Textual's screen stack allows it. In practice the modal's bindings are what matter.

**Keymaps** rewrite the keys of a binding id at runtime via Textual `set_keymap` (app.py:2040 `apply_keymap`). A keymap only remaps ids. It cannot add new actions. The ids are listed in the tables below.

`_try_lock(action, deferred)` (buffer_streaming.py:111): most mutating actions take the buffer lock. If the lock is busy:
- If a `deferred` callable is given, it is queued (the last one wins) and the app notifies `"{Action.capitalize()} queued…"`.
- Otherwise the app notifies `"Data loading, please wait…"` (severity warning).

The Rust port must implement both behaviors.

---

## 2. Keymaps

### 2.1 Default ("vim") — table view (`Datatable`, ids `table.*`) — datatable.py:36-49

| Keys | Binding id | Action | Behavior |
|---|---|---|---|
| `G` | table.scroll_bottom | scroll_bottom | Cursor to last row |
| `g` | table.scroll_top | scroll_top | Cursor to row 0 |
| `ctrl+d` | table.page_down | page_down | Cursor down by (viewport height − 1) rows, clamped |
| `ctrl+u` | table.page_up | page_up | Cursor up by (viewport height − 1), clamped |
| `up`, `k` | table.cursor_up | cursor_up | Row −1, clamped at 0 |
| `down`, `j` | table.cursor_down | cursor_down | Row +1, clamped at last |
| `l`, `w` | table.cursor_right | cursor_right | Column +1, clamped |
| `h`, `b`, `B` | table.cursor_left | cursor_left | Column −1, clamped |
| `$` | table.scroll_to_end | scroll_to_end | Cursor to last visible column |
| `0` | table.scroll_to_beginning | scroll_to_beginning | Cursor to column 0 |

The mouse wheel scrolls ±3 rows.

### 2.2 Default — raw pager (`RawPager`, ids `table.*`) — rawpager.py:43

RawPager is used when the delimiter is `raw`. It has the same ids and keys as 2.1, with these differences:
- `l`/`w` and `h`/`b`/`B` scroll **horizontally** by one cell. There are no columns; the cursor column is always 0.
- `$` scrolls to max-x and `0` scrolls to x=0.
- A page is the **full** viewport height, not height−1.

### 2.3 Default — buffer (`NlessBuffer`, ids `buffer.*`) — buffer.py:122-201

| Key | Binding id | Action | Summary (details §3) |
|---|---|---|---|
| `q` | buffer.quit | quit | No handler on the buffer, so it falls through to app `q` |
| `y` | buffer.copy | copy | Copy the cell to the clipboard |
| `c` | buffer.jump_columns | jump_columns | Column jump select |
| `>` | buffer.move_column_right | move_column_right | Swap the column with its right neighbour |
| `<` | buffer.move_column_left | move_column_left | Swap the column with its left neighbour |
| `s` | buffer.sort | sort | Cycle sort asc → desc → off on the cursor column |
| `n` | buffer.next_search | next_search | Next search match |
| `p` | buffer.previous_search | previous_search | Previous search match |
| `*` | buffer.search_cursor_word | search_cursor_word | Search for the escaped cell value |
| `~` | buffer.view_unparsed_logs | view_unparsed_logs | Open the excluded-lines tab |
| `t` | buffer.toggle_tail | toggle_tail | Toggle tail mode |
| `x` | buffer.reset_highlights | reset_highlights | Clear new-row highlighting |
| `m` | buffer.pin_column | pin_column | Pin or unpin the column |
| `X` | buffer.hide_column | hide_column | Hide the column |
| `a` | buffer.aggregations | aggregations | Column stats notification |
| `=` | buffer.row_accounting | row_accounting | Full row accounting |
| `V` | buffer.view_recipe | view_recipe | Recipe screen |
| `u` | buffer.undo_columns | undo_columns | Undo the last column split or JSON extract |

### 2.4 Default — app (`NlessApp`, ids `app.*`) — app.py:307-432

| Key | Binding id | Action | Opens new tab? |
|---|---|---|---|
| `N` | app.add_buffer | add_buffer | Yes: a fresh unfiltered tab in the current group |
| `L` | app.show_tab_next | show_tab_next | — |
| `H` | app.show_tab_previous | show_tab_previous | — |
| `q` | app.close_active_buffer | close_active_buffer | Closes the tab, the group, or the app |
| `Q` | app.pipe_and_exit | pipe_and_exit | Exits |
| `/` | app.search | search | In place |
| `&` | app.search_to_filter | search_to_filter | Yes |
| `\|` | app.filter_any | filter_any | Yes |
| `f` | app.filter | filter | Yes |
| `F` | app.filter_cursor_word | filter_cursor_word | Yes |
| `e` | app.exclude_filter | exclude_filter | Yes |
| `E` | app.exclude_filter_cursor_word | exclude_filter_cursor_word | Yes |
| `D` | app.delimiter | delimiter | In place |
| `d` | app.column_delimiter | column_delimiter | In place |
| `W` | app.write_to_file | write_to_file | — |
| `J` | app.json_header | json_header | In place |
| `:` | app.exmode | exmode | Depends on the command |
| `M` | app.merge_buffers | merge_buffers | Yes ("merged") |
| `!` | app.run_command | run_command | Yes: new **group** |
| `U` | app.mark_unique | mark_unique | Yes |
| `C` | app.filter_columns | filter_columns | In place |
| `T` | app.select_theme | select_theme | — |
| `K` | app.select_keymap | select_keymap | — |
| `?` | app.help | help | Modal screen |
| `#` | app.caption | caption | Caption overlay (demo) |
| `}` | app.show_group_next | show_group_next | — |
| `{` | app.show_group_previous | show_group_previous | — |
| `r` | app.rename_buffer | rename_buffer | — |
| `R` | app.rename_group | rename_group | — |
| `O` | app.open_file | open_file | Yes: new **group** |
| `@` | app.time_window | time_window | In place (or a new tab for `col -> fmt`) |
| `A` | app.toggle_arrival | toggle_arrival | In place |
| `P` | app.detect_log_format | detect_log_format | In place |
| `plus` (`+`) | app.add_highlight | add_highlight | In place |
| `minus` (`-`) | app.navigate_highlight | navigate_highlight | In place |
| `S` | app.session_menu | session_menu | — |
| `v` | app.view_menu | view_menu | — |

### 2.5 Keys handled in `on_key` (not rebindable) — app.py:1038-1127

| Key | Context | Behavior |
|---|---|---|
| `1`…`9` | Focus in the view | `show_tab_by_index(n-1)`. Ignored if out of range (`_switch_to_buffer` bounds-checks it) |
| `enter` | Focus in the view | `_filter_composite_key`: drill into a pivot row (§3.7) |
| `'` then `a`-`z` | Focus in the view | Jump to that mark (§3.4) |
| `'` `'` | Focus in the view | Jump to the previous position |
| `'` `escape` | — | Cancel |
| `escape` | Prompt focused | Close the prompt (special cases in §5.4) |
| `escape` | Select focused | Remove the select |
| any key | Context menu open | `menu.process_key` first (§6.2). Consumed if handled |

### 2.6 Other contexts

| Context | Keys → behavior | Ref |
|---|---|---|
| HelpScreen | `q` pop_screen; `l` next help tab; `h` previous help tab | help.py:254 |
| HelpScroll (inside Help) | `down`,`j` / `up`,`k` / `ctrl+d` / `ctrl+u` / `G` / `g`. Ids are `table.*`, so these **follow the active keymap** (help calls `set_keymap` in on_mount) | help.py:225 |
| GettingStartedScreen | `q` pop_screen; `ctrl+c` dismiss permanently (sets `show_getting_started=false`, saves config, pops) | gettingstarted.py |
| ReleaseNotesScreen | `q`/`escape` close; `j`/`k` scroll | releasenotes.py |
| RecipeScreen | `q`/`escape` close; `y` copy the recipe; `j`/`k` scroll | recipepanel.py |
| UnparsedLogsScreen (legacy) | `q` close | unparsedlogsscreen.py |
| ContextMenu (open) | `escape` dismiss; `up`/`k`, `down`/`j` move (clamped, no wrap); `enter` select | contextmenu.py `process_key` |
| NlessSelect | `down`/`tab` next (wraps); `up`/`shift+tab` previous (wraps); `enter` choose; `escape` remove; typing filters | nlessselect.py |
| AutocompleteInput | §5 | autocomplete.py |

### 2.7 `less` keymap — keymap.py BUILTIN_KEYMAPS["less"]

These are overrides only. Every id not listed keeps its vim keys. **Overriding an id replaces all of its keys** (Textual `set_keymap` semantics). For example, `table.cursor_left` becomes only `left`, so `h`/`b`/`B` no longer move left.

| Binding id | Keys |
|---|---|
| table.page_down | `space`, `f`, `ctrl+f` |
| table.page_up | `b`, `ctrl+b` |
| table.cursor_down | `down`, `j`, `e` |
| table.cursor_right | `right`, `l` |
| table.cursor_left | `left` |
| buffer.previous_search | `N` |
| buffer.toggle_tail | `F` |
| app.help | `h` |
| app.show_tab_previous | `P` |
| app.add_buffer | `ctrl+t` |
| app.filter | `i` |
| app.filter_cursor_word | `I` |
| app.exclude_filter | `x` |
| app.exclude_filter_cursor_word | `X` |

### 2.8 `emacs` keymap — keymap.py BUILTIN_KEYMAPS["emacs"]

| Binding id | Keys |
|---|---|
| table.cursor_down | `ctrl+n`, `down` |
| table.cursor_up | `ctrl+p`, `up` |
| table.cursor_right | `ctrl+f`, `right` |
| table.cursor_left | `ctrl+b`, `left` |
| table.page_down | `ctrl+v` |
| table.page_up | `alt+v` |
| table.scroll_top | `alt+less_than_sign` |
| table.scroll_bottom | `alt+greater_than_sign` |
| table.scroll_to_beginning | `ctrl+a` |
| table.scroll_to_end | `ctrl+e` |
| app.search | `ctrl+s` |
| buffer.next_search | `alt+s` |
| buffer.previous_search | `ctrl+r` |
| app.close_active_buffer | `ctrl+g`, `q` |
| app.help | `ctrl+h` |
| app.show_tab_next | `alt+right` |
| app.show_tab_previous | `alt+left` |
| app.add_buffer | `alt+n` |
| app.filter | `alt+f` |
| app.filter_cursor_word | `alt+F` |
| app.exclude_filter | `alt+x` |
| app.exclude_filter_cursor_word | `alt+X` |
| app.write_to_file | `ctrl+w` |
| buffer.copy | `alt+w` |

### 2.9 `vim`

The vim keymap is an empty override map: the defaults in 2.1–2.4.

### 2.10 Custom keymaps — keymap.py:81-124

- Location: every `~/.config/nless/keymaps/*.json` file.
- Schema: `{"name": str, "extends": str = "vim", "bindings": {binding_id: "comma,separated,keys"}}`.
- Resolution: the merged map is `BUILTIN[extends]` overlaid with `bindings`.
- Invalid files (bad JSON, or missing name/bindings) are **silently skipped**.
- A custom keymap may shadow a builtin with the same name. The custom one is loaded after the builtins.
- Selection order: the CLI `--keymap` flag, then `config.keymap`, then `vim`. An unknown name falls back to vim at startup.
- The runtime `K` and `:set keymap X` paths notify `"Unknown keymap: {name}"` (error).

### 2.11 Keymap conflicts (preserve or fix deliberately)

These conflicts follow from dispatch order (§1): view first, then buffer, then app.

| Keymap | Key | Intended | Actually fires | Why |
|---|---|---|---|---|
| less | `x` | app.exclude_filter | buffer.reset_highlights | The buffer binding `x` is checked before the app |
| less | `X` | app.exclude_filter_cursor_word | buffer.hide_column | Same reason |
| less | `P` | app.show_tab_previous | UNCERTAIN: two app bindings share `P` (detect_log_format keeps its default `P`) | `_check_bindings` runs the first binding in `key_to_bindings[key]` whose action exists. The order after `set_keymap` depends on Textual internals. Treat it as a conflict; the Rust port should pick one deterministically (recommend: the keymap override wins) |
| less | `e` | table.cursor_down | cursor_down (table) | View wins. The app's `e` (exclude_filter) is unreachable in less |
| less | `f` | table.page_down | page_down | View wins. That's fine, since less moves filter to `i` |
| less | `b` | table.page_up | page_up | — |
| less | `h` | app.help | help | `h` was removed from cursor_left, so there's no conflict |
| less | `F` | buffer.toggle_tail | toggle_tail | The buffer beats app `F` (filter_cursor_word), which less moves to `I` |
| less | `N` | buffer.previous_search | previous_search | The buffer beats app `N` (add_buffer), which less moves to `ctrl+t` |
| emacs | `ctrl+f` | table.cursor_right | — | Fine |
| emacs | `q` | app.close_active_buffer | close | Fine |

The menu bar and context menus display key hints from the **default** BINDINGS, not the active keymap (app.py:156-168 `_key_for_action`). The help screen and title-bar hint **do** use the active keymap.

---
## 3. Action reference

Conventions used in this section:

- **New tab (COW):** the action calls `_copy_buffer_async(setup, tab_name, reason, done_reason)` (app.py:594-670) and opens a new tab in the current group. See §7.2 for the exact lifecycle and the `"{done_reason} {src:,} → {result:,} rows"` flash.
- **Tab name prefix:** the final tab name is `"{source_tab_index+1}{tab_name}"`, for example `2+f:status=200` (app.py:1503). §7.3 has the details.
- **In place:** the action mutates the current buffer and then calls `_deferred_update_table(reason=…)`.
- **Cursor column:** the column comes from `buffer._get_column_at_position(datatable.cursor_column)`. That is the column whose `render_position` equals the cursor's visual index. Hidden columns don't count.
- **Severity:** a message without a severity is `information`.
- **Sort labels:** `▲` (asc) and `▼` (desc) are column **labels** that appear in the header next to the name. The other labels are `U` (unique key) and `P` (pinned).

### 3.1 Buffers (tabs)

| Key | Action | Behavior |
|---|---|---|
| `1`-`9` | show_tab_by_index(n-1) | app.py:1619 → `_switch_to_buffer` (1596). Does nothing if the index ≥ the number of tabs. Activates the tab, focuses its view and refreshes the status bar |
| `L` | show_tab_next | app.py:1613. `(idx+1) % n`, wraps |
| `H` | show_tab_previous | app.py:1616. `(idx-1) % n`, wraps |
| `q` | close_active_buffer | app.py:1538. See below |
| `Q` | pipe_and_exit | app.py:1534. `exit()`. After the app exits, cli.py:408-416 writes the **current** buffer to the original stdout if stdout is a pipe (`write_buffer_to_fd(buf, fd, output_format)`). This also happens when the app exits via `q` on the last tab, or via `:q`/`:q!`. `Q` and `q` differ only in that `Q` exits from any tab |
| `N` | add_buffer | app.py:2118. Creates a new `NlessBuffer(pane_id=new, line_stream=current_group.starting_stream)`, which is a fresh, unfiltered view of the group's source stream. Tab name `buffer{pane_id}`, with `add_prev_index=False` (no index prefix) |
| `r` | rename_buffer | app_groups.py:313. Prompt `"Enter new buffer name"` (id `rename_buffer_input`, history provider). Empty or whitespace input is ignored. Tab 0 keeps the group's source icon prefix (`_rename_first_buffer`). Other tabs get the label `"{n} {name}"` |
| `M` | merge_buffers | app.py:1208. See below |

**close_active_buffer** (`q`):

| Condition | Result |
|---|---|
| 1 tab and 1 group | Exit the app (and pipe the output if stdout is a pipe) |
| 1 tab and >1 group | `_close_current_group()` (§7.5) |
| >1 tab | `_close_buffer_at(curr_idx)`: unsubscribe from the stream; remove the pane; if the closed index < the current index, decrement the current index; else if the current index ≥ len, set it to len-1; refocus only if the closed tab was active; renumber the labels (`_update_panes`) |

**merge_buffers** (`M`):

- The select lists every buffer in every group except the current one. Label `"📄 {group.name} / buffer{pane_id}"`, value `"{group_id}:{pane_id}"`.
- If there are no other buffers: `"No other buffers to merge with"` (warning).
- Prompt: `"Select buffer to merge with current"`, id `merge_select`, mounted in the current buffer.
- When a buffer is chosen (`_on_merge_select`, app.py ~530-560):
  - If the target buffer is gone: `"Buffer not found"`.
  - Otherwise a new buffer is built with `init_as_merged(current, target, names…)`, which interleaves both sources' rows.
  - The `_source` metadata column is unhidden, pinned and set to render_position 0.
  - It opens with `add_buffer(name="merged")` in the current group, so the tab is shown as `{idx+1}merged`.

### 3.2 Groups

A group is one data source: initial stdin or file, a `!` command, or an `O` file. Each group has its own tab strip.

| Key | Action | Behavior |
|---|---|---|
| `}` | show_group_next | app_groups.py:130. Does nothing if there is ≤1 group; otherwise `(i+1)%n` |
| `{` | show_group_previous | app_groups.py:135. Wraps |
| `R` | rename_group | app_groups.py:332. Prompt `"Enter new group name"` (id `rename_group_input`). Empty input is ignored. Sets `group.name` and redraws the group bar. The first tab's label does **not** change |
| `O` | open_file | app.py:434. Prompt `"Enter file path"`, id `open_file_input`, **FilePathSuggestionProvider**. Empty input is ignored. Starts a `StdinLineStream` on the file in a daemon thread and calls `add_group("📄 {basename(path)}", buffer, stream)`. Error: `"Error opening file: {e}"` (error) |
| `!` | run_command | app.py:438. Prompt `"Type shell command (e.g. tail -f /var/log/syslog)"`, id `run_command_input`, **ShellCommandSuggestionProvider(history)**. Empty input is ignored. Starts `ShellCommandLineStream(command)` and calls `add_group("⏵ {command}", …)`. Error: `"Error running command: {e}"` (error) |
| (context menu) | close_current_group | app_groups.py:91. Does nothing if there is ≤1 group |

Demo mode (`--demo`) uses the Nerd Font icons `\uf0f6` (file) and `\uf120` (terminal) instead of 📄 and ⏵.

### 3.3 Navigation

The navigation keys are in §2.1. There is one more:

| Key | Action | Behavior |
|---|---|---|
| `c` | jump_columns | buffer_actions.py:152. NlessSelect `"Type a column to jump to"`, id `column_jump_select`. Options are the **visible** columns in render order (label = name, value = render index). Choosing one moves the cursor to that column |

### 3.4 Marks

- **Setting a mark** is done only through ex `:mark <a-z>` (§4).
  - It sets `buffer.marks[letter] = cursor_row` and adds the row to `datatable.marked_rows`, which are rendered with a gutter marker.
  - Marks are per buffer and are **not** copied to child tabs (`copy()` skips them, buffer.py:452-555).
- **Jumping** (app.py on_key 1038-1127):

| Sequence | Result |
|---|---|
| `'` (focus in view) | `_mark_state = "jump"`. Notify `"jump to mark: "` |
| `'` + `a`-`z`, mark set and row < row count | Save the current row in `_previous_cursor_row`, then move the cursor to the mark's row |
| `'` + `a`-`z`, mark not set | `"mark '{c}' not set"` (warning) |
| `'` + `a`-`z`, row ≥ row count | `"mark '{c}' invalid (beyond row count)"` (warning) |
| `'` `'` | If there is a previous position: swap it with the current row and jump. Otherwise `"no previous position"` (warning) |
| `'` + `escape` | Cancel silently |
| `'` + any other key | Cancel silently. The key is consumed |

### 3.5 Column visibility & layout (all in place)

| Key | Action | Ref | Behavior | Messages |
|---|---|---|---|---|
| `C` | filter_columns | app_columns.py:174, 640-700 | Prompt `"Type pipe delimited column names to show (e.g. col1\|col2) or 'all' to reset"`, id `column_filter_input`, **PipeSeparatedSuggestionProvider** (column names). `all` (case-insensitive) unhides every non-metadata column, plus any pinned metadata column. Otherwise each `\|`-separated term is compiled as a **case-insensitive regex** and searched against column names. A matching unpinned column is shown and gets render_position `i + n_visible_pinned`, where `i` is the index of the term it matched. Non-matching unpinned columns are hidden. Pinned columns stay. Reason FILTERING_COLUMNS | `"At least one column must be visible."` (error) if nothing would be shown |
| `A` | toggle_arrival | app_columns.py:608 | If the `_arrival` column is hidden: unhide it, pin it, insert it after the existing pinned columns, and shift the unpinned columns right. Otherwise: hide it, unpin it, set its position to the sentinel 99999, and close the gap. Reason TOGGLING_ARRIVAL. Does nothing if there is no `_arrival` column | — |
| `m` | pin_column | buffer_actions.py:227 | Does nothing in raw mode or on metadata columns. **Unpin:** remove label `P`, set pinned=false, move the column to the first unpinned slot. **Pin:** refused if (width of the pinned columns + this column's width) > app width / 2. Otherwise add label `P`, set pinned=true, move the column to the end of the pinned block. Reason PINNING_COLUMN | `"Cannot pin — pinned columns would exceed half the screen width"` (warning) |
| `X` | hide_column | buffer_actions.py:293 | Does nothing in raw mode or on metadata columns. hidden=true, pinned=false, render_position=99999; columns after it shift left by 1. Reason FILTERING_COLUMNS. The cursor stays at the same index | — |
| `>` | move_column_right | buffer_actions.py:175-225 | Swaps render_position with the right neighbour. Does nothing on metadata columns, at the right edge, or across the pinned/unpinned boundary. Takes the lock. Reason MOVING_COLUMN. The cursor follows the column | `"No column selected to move"` |
| `<` | move_column_left | same | Mirror of `>` | same |
| `u` | undo_columns | buffer_actions.py:440 | Pops `_column_history`, which holds the column list saved before each `d` split or `J` extract. Reason SPLITTING_COLUMN | `"Nothing to undo"` |

### 3.6 Sorting & analysis

| Key | Action | Ref | New tab? | Behavior | Messages |
|---|---|---|---|---|---|
| `s` | sort | buffer_actions.py:334 | In place | On the cursor column, cycles **asc → desc → off**. If the column isn't the current sort column, start at asc. Sets the label `▲` or `▼` and removes the sort labels from every other column. Off means `sort_column=None`. Reason SORT | `"No column selected for sorting"` |
| `a` | aggregations | buffer_actions.py:380, operations.py:314-373 | — | Computes stats over the cursor column's **displayed** values (operations.py:314-373). The parts are joined with `" | "`: `"Count: {total:,}"`, `"Distinct: {distinct:,}"`. Then: **DATETIME type**: `"Earliest: {raw}"`, `"Latest: {raw}"`, and `"({k:,} non-date skipped)"` if some values didn't parse. **Any other type**: if at least one value is numeric, `"Sum: …"`, `"Avg: …"`, `"Min: …"`, `"Max: …"`, and `"({k:,} non-numeric skipped)"` if some were skipped. If no value is numeric, only Count and Distinct are shown. Shown as `notify("[bold]{col}[/bold]: {result}", timeout=10)` | `"No column selected"`; `"No data in column '{col}'"` (warning) |
| `=` | row_accounting | buffer_actions.py:414 | — | Flashes `"Counting rows…"`, then counts in a thread and calls `_show_accounting(full=True)`. If the numbers balance: title `"Row accounting"`, severity information or warning, timeout 20. If they don't: title `"Row accounting: numbers do not add up"`, error, timeout 30. The body lists the input lines, the lines filtered out by each step, the excluded lines, etc. (see the data spec) | — |
| `V` | view_recipe | buffer_actions.py:434 → recipepanel `open_recipe` | Modal | Pushes RecipeScreen (§11.3) for the current tab. The view name is the tab name | — |
| `U` | mark_unique | app.py:791-857 | **New tab** | **Toggle** on the cursor column. If the column is not a key, the setup adds it: label `U`, pinned, moved just after the pinned block, and a pinned `count` column inserted at position 0 when this is the first key. It also sorts by `count` descending with label `▼` on count. If the column is already a key, the setup removes it (drops `U`). Removing the last key removes the `count` column and any group aggregates; if the sort was on a metadata column it is cleared. Tab name: `+u:{col}` when adding, `-u:{col}` when removing. Reason PIVOT, done `"Pivoted"`. 0.3s after the tab is ready, the cursor moves to the key column's visual index | `"No column selected to mark as unique"`; `"Cannot mark 'count' column as unique"` (error; checked against the **rendered label** `== "count"`); `"Cannot group by '{name}': it is worked out from the groups"` (error, aggregate column) |

### 3.7 Pivot drill-down

| Trigger | Ref | Behavior |
|---|---|---|
| `enter` in the view, or a double-click on a row (<0.4s, same row) | app.py:1003-1036, 1830 | Runs only if the buffer has unique keys **and** the cursor row maps to a group (`_group_at_row`). For each key column, it adds `Filter(column, re.compile(r"(?-i:^" + re.escape(value) + r"\Z)", IGNORECASE))`, which is an exact, case-sensitive whole-cell match. The new tab removes **every** unique key (which removes `count` too) and adds those filters. Tab name `+f:{col1}={v1},{col2}={v2}`. Reason FILTER, done `"Filtered"` |

### 3.8 Filtering (each one opens a new tab)

The filter pipeline is `_perform_filter(value, column_name=None, exclude=False)` (app_filters.py:58).

1. If value and column are set, and the column is `count` or an aggregate column: notify `"Cannot filter on '{column_name}': it is worked out per group, after the rows are filtered. Sort by it instead."` (error) and stop.
2. Compile the value as `re.compile(value, IGNORECASE)`. If it fails: `"Invalid regex pattern"` (error), and stop.
3. Choose the tab name:
   - Empty value: `-f:{list}` or `-f`. `{list}` is the existing filters joined with `,`. Each entry is `where {text}` for expression filters, or `{!}{column\|any}={text}`. Note: `!` is prepended for exclude filters.
   - No column: `{p}:any={value}`.
   - With a column: `{p}:{column}={value}`.
   - `p` is `+f` for include and `!f` for exclude.
4. Setup:
   - An empty value **clears all filters** (`query.filters = []`).
   - Otherwise, if the column is a unique key, toggle the key off first (`handle_mark_unique`), then append `Filter(column, pattern, exclude)`.
5. After the tab is added: if a key was removed, notify `"Removed unique column: {column_name}, to allow filtering."`
6. Reason FILTER, done `"Filtered"`.

Filters are ANDed. A pattern matches anywhere in the cell (`search`, not fullmatch) unless it is anchored. The `any` filters match if any column matches.

| Key | Action | Ref | Prompt / source | Notes |
|---|---|---|---|---|
| `f` | filter | app_filters.py:20 | `"Type filter text for column: {column_label} and press enter"`, id `filter_input`, **ColumnValueSuggestionProvider** (the cursor column's distinct values, most frequent first, max 20). `{column_label}` is the **rendered header label** and may include labels such as ▲ | On submit, the column is resolved again from the cursor. If none: `"No column selected for filtering"` |
| `F` | filter_cursor_word | app_filters.py:145 | No prompt. Value `^{re.escape(cell)}$` on the cursor column | `"No column selected for filtering"`; `"Cannot get cell value."` (error) |
| `e` | exclude_filter | app_filters.py:164 | `"Type exclude filter text for column: {column_label} and press enter"`, id `exclude_filter_input`, ColumnValueSuggestionProvider | exclude=True |
| `E` | exclude_filter_cursor_word | app_filters.py:176 | Like `F`, but excludes | — |
| `\|` | filter_any | app_filters.py:32 | `"Type filter text to match across all columns"`, id `filter_input_any`, history provider | column=None |
| — | (exclude any) | — | The id `exclude_filter_input_any` is handled in submit, but **no key opens it** | Dead path |
| `&` | search_to_filter | app.py:938 | No prompt. Takes the current search pattern and adds `Filter(column=None, pattern=search_regex)` | `"No active search to convert to filter"` (warning). Tab `+f:any={pattern}` |
| `@` | time_window | app.py:1254-1311, buffer_timewindow.py:40-95 | See below | **In place**, except `col -> fmt` |

**time_window (`@`):**

- Prompt:
  ```
  "Enter time window — e.g. 5m, 1h, 30s — append + for rolling{hint} (current: {fmt})"
  ```
  - `{hint}` is ` — use '{first_datetime_col} 5m' to filter by column` when the buffer has datetime columns; otherwise it is empty.
  - `{fmt}` is `_format_window()`: `off`, or d/h/m parts like `1h30m`, with seconds shown only when there are no other parts, plus ` (rolling)`.
- Id `time_window_input`. Provider **TimeWindowSuggestionProvider**(options, dt_cols), which shows descriptions.
- Options: `off, 30s, 1m, 5m, 5m+, 15m, 15m+, 1h, 1h+`. For each datetime column it adds `"{col} 5m"`, `"{col} 5m+"`, `"{col} 15m"`, `"{col} 15m+"`, `"{col} 1h"`, `"{col} 1h+"`.
- Submit (app.py:1303):
  - If the value contains ` -> `, it goes to `_apply_datetime_format` (app.py:1311). Syntax: `{col} -> {fmt}`.
    - Errors: `"No target format specified"`; `"'{col}' is not a datetime column"`.
    - Opens a **new tab** `@{col}->{fmt}` that reformats the column's values. Reason SUBSTITUTION, done `"Formatted"`.
  - Otherwise `apply_time_window_setting(value)` (buffer_timewindow.py:40):
    - `""`, `0`, `off`, `clear` or `none` clear the window: time_window=None, rolling=False, stop the rolling timer. Reason CLEARING_WINDOW.
    - `"{col} {dur}"`, where col is a datetime column name, uses that column's timestamps. Otherwise it uses the `_arrival` timestamps.
    - A trailing `+` makes the window **rolling**: there is no ceiling, and a timer re-applies it periodically.
    - Without `+` the window is **fixed**: the ceiling is now (wall-clock), or the max parsed timestamp when a column is used.
    - Duration syntax: `30s`, `5m`, `1h`, `2h30m`, `1d`, ….
    - Invalid: `"Invalid duration. Use e.g. 5m, 1h, 30s, 2h30m (+ for rolling). Prefix with column name to filter by column: timestamp 5m"` (error).
    - Reason APPLYING_WINDOW. In place.

### 3.9 Searching & highlighting

| Key | Action | Ref | Behavior | Messages |
|---|---|---|---|---|
| `/` | search | app.py:957, 1232; buffer_search.py:31 | Prompt `"Type search term and press Enter"`, id `search_input`, history provider. Submit calls `_perform_search(value)`, which takes the lock and compiles with IGNORECASE. An **empty value clears the search**. Every matching cell `(row, col)` is collected. Matches are highlighted and the cursor jumps to the **first** match (navigate +1 from index -1). Reason SEARCH, restore_position=False. **In place.** Searches are not copied into child tabs as filters | `"Invalid regex pattern"` (error) |
| `*` | search_cursor_word | buffer_search.py:20 | `_perform_search(re.escape(cell_value))`. Not anchored | — |
| `n` | next_search | buffer_actions.py:328 → buffer_search.py:77 | `idx = (idx + 1 + n) % n`, wraps. Moves the cursor to the match cell | `"No search results."` (warning) |
| `p` | previous_search | buffer_actions.py:331 | `idx = (idx - 1 + n) % n` | same |
| `+` | add_highlight | app_highlights.py:27 | See below | — |
| `-` | navigate_highlight | app_highlights.py:62 | See below | — |
| `x` | reset_highlights | buffer_actions.py:319 | Strips the "new row" styling. In tail or streaming mode, newly arrived rows are styled until this is pressed. **This does not clear pinned highlights** | — |

**`+` add_highlight:**

| State | Behavior |
|---|---|
| No active search, ≥1 highlight | Yes/No NlessSelect `"Clear all {n} highlight(s)?"`, id `highlight_clear_confirm`. Yes → clear all highlights → `"Cleared all highlights"` |
| No active search, 0 highlights | `"Search first with /, then press + to pin as highlight"` |
| Active search | Color select `"Pick a highlight color"`, id `highlight_color_select`. Options use HIGHLIGHT_COLORS in order: red `#ff5555`, orange `#ffb86c`, yellow `#f1fa8c`, green `#50fa7b`, cyan `#8be9fd`, purple `#bd93f9`, pink `#ff79c6`, blue-grey `#6272a4`. Each label is `"[{hex}]{name} ███"` |
| Color chosen, pattern already pinned | `"{pat} is already highlighted — use - to recolor"` |
| Color chosen, new pattern | Append `(pattern, color)` to `regex_highlights`, **clear the search**, notify `"Pinned {pat} as highlight {n}"` (n is 1-based) |

**`-` navigate_highlight:**

- With 0 highlights: `"No highlights pinned. Search with / then pin with +"`.
- Otherwise it opens the select `"Select a highlight to navigate (n/p), recolor, or remove"`, id `highlight_navigate_select`. For each highlight `i` there are three options:
  - `"🔍 Navigate {text} ({count})"`
  - `"🎨 Recolor {text}"`
  - `"🗑  Delete {text}"` (two spaces after the emoji)
- A separator `"────"` sits between highlights.
- Outcomes:
  - **Navigate:** sets the search to that pattern so `n`/`p` work, and notifies `"Navigating {pat} — n/p to jump"`.
  - **Recolor:** opens the color select `"Pick a new color"`, then `"Recolored {label}"`.
  - **Delete:** opens the Yes/No `"Remove {label} highlight?"`, then `"Removed {label} highlight"`.

Highlights are per buffer and are **not** copied to child tabs.

### 3.10 Substitution, columns from expressions, JSON, delimiters

| Key | Action | Ref | New tab? | Behavior & messages |
|---|---|---|---|---|
| `D` | delimiter | app.py:859, 1349-1395; buffer_delimiter.py:76-140 | **In place** | See below |
| `d` | column_delimiter | app_columns.py:154-500 | In place | See below |
| `J` | json_header | app_columns.py:40-150 | In place | See below |
| `P` | detect_log_format | app.py:868-935 | In place | See below |

**`D` delimiter:**

- Prompt `"Type delimiter character (e.g. ',', '\\t', ' ', '|') or 'raw' for no parsing"` (the literal backslash-t is shown as `\t`).
- Id `delimiter_input`. Provider `StaticSuggestionProvider([",", "\\t", "space", "space+", "|", ";", ":", "raw"], history)`.
- Submit (app.py:1349):
  - If the value is not one of `raw`, `json`, `\t`, `space` or `space+`, try to compile it as a regex.
    - Compile error: `"Invalid regex: {e}"` (error).
    - **Unnamed groups** (`groups > len(groupindex)`): start the **regex wizard** (§5.6).
    - **Named groups:** if the pattern equals a saved custom log format, apply it under that name. Otherwise apply it **and** prompt `"Save as log format? Enter name (Esc to skip)"`, id `save_log_format_input`, save_history=False.
      - With a name: `"Saved log format: {name}"`, or `"Failed to save: {e}"` (error).
      - Esc or empty input still applies the pattern.
    - A regex without groups is treated as a literal delimiter string.
  - Then `switch_delimiter(value)` (buffer_delimiter.py:99) runs.
    - It takes the lock with deferral (`"Delimiter queued…"`).
    - `_parse_delimiter_input`: `\t` → TAB; `space` → `" "`; `space+` → `"  "` (two spaces, meaning a run of spaces); `raw` → raw pager; `json`.
    - `query.clear_all()` clears **filters, sort and unique keys**, and the delimiter name is reset.
    - Columns are re-inferred. Reason DELIMITER, in place.
    - Afterwards: if filters existed, flash `"Filters cleared — delimiter changed"`. If preamble lines were skipped: `"{n} line(s) not matching delimiter, skipped (press ~ to view)"` (warning).
- Later, during parsing (shown once): `"{count} rows not matching columns, skipped. Use 'raw' delimiter (press D) to disable parsing."` (warning).
- JSON parse failure: `"Failed to parse JSON logs: {e}"`.

**`d` column_delimiter (split column):**

- Prompt `"Type column delimiter (e.g. , or \\t or 'space' or 'raw')"`, id `column_delimiter_input`.
- Provider **ColumnDelimiterSuggestionProvider**(cursor cell value, history) (§5.5).
- Submit goes to `_apply_column_delimiter(v)` (app_columns.py:242), which takes the lock with deferral and acts on the cursor column. Its `current_columns` are snapshotted into `_column_history` for `u`.

| Value | Behavior | Errors |
|---|---|---|
| `json` | Parse the cell. If it's a dict, add computed columns `{col}.{key}` for each key; if it's a list, `{col}.{i}`. Each column has `json_ref` set | `"Selected cell does not contain a JSON object or array"` (error) |
| `kv` | Regex `(\w[\w.-]*)=([^,\|;\s]+\|"[^"]*"\|'[^']*')`; needs ≥2 pairs. The pair separator is detected from `" \| "`, `", "`, `"; "`, `" "`. Adds one column per key | `"Cell does not contain key=value pairs"` (error) |
| regex with groups | Named groups become columns. Unnamed groups go through the regex wizard (context `column_delimiter`) | `"Regex error: {e}"` |
| other literal | `split_line(cell, delim)`. Needs ≥2 parts. Adds `{col}-1 … {col}-N`, then runs the **column naming wizard** | `"Delimiter did not split cell into multiple parts"`; `"Error splitting cell: {e}"` (error) |
| — | No cursor column | `"No column selected for delimiting"` (error) |

After a split:
- Raw mode is turned off and reason SPLITTING_COLUMN.
- The cursor moves to the first new column, staying on the same row.
- Flash (as a notify) `'Split "{col}" on {d} → {list}'`:
  - `{d}` is `repr()` for tab, space or double space (e.g. `'\t'`); otherwise it is `"{delim}"` in double quotes.
  - `{list}` is the names joined with `, ` when there are ≤4; otherwise `"{a}, {b}, … ({N} columns)"`.

**Column naming wizard** (literal splits only), app_columns.py:500-606:

- For each new column `i` of `N` there is a prompt:
  ```
  'Column {i}/{N} — Enter: keep "{name}", or type new name (sample: "{sample}"):'
  ```
  The id is `column_naming_input`, save_history=False. The cursor and the `highlighted_column` move to that column.
- Enter on empty input keeps the default name. Text renames the column.
- The same widget is reused for each column.
- After the last column, if anything was renamed, the table is updated (SPLITTING_COLUMN). Then the split flash is shown with the final names.
- Escape cancels the remaining renames but keeps the split, and shows the flash.

**`J` json_header:**

- Parses the cursor cell. It must be a dict or list; otherwise `"Cell does not contain a JSON object."` (error).
- Recursively collects the key paths: `a`, `a.b`, `list.0.x`, ….
- Opens a NlessSelect, id `json_header_select`, with the default prompt `"Select a JSON key to add as a column"`. Options are `"[bold]{path}[/bold] - {json.dumps(value)}"` (escaped).
- Parse error: `"Error parsing JSON: {e}"` (error).
- Choosing a key (`_apply_json_header`):
  - Takes the lock with deferral (`"Json header queued…"`).
  - Snapshots the columns for undo.
  - Adds a computed column `{cursor_col}.{path}`, with a leading `.` allowed.
  - Error: `"No column selected to add JSON key to"` (error).
  - In place.

**`P` detect_log_format:**

- Inputs: the first log line (unless the delimiter is raw or a regex) plus the raw rows.
- Errors: `"No data to analyze"` (warning); `"No known log format detected"` (warning).
- Exactly one candidate goes to `_apply_log_format` (app.py:923):
  - If its name is `"Auto-detected"`, the save prompt is shown (as in `D`).
  - Otherwise it applies the format and notifies `"Detected: {name}"`.
- Several candidates open a NlessSelect `"Multiple log formats match — select one"`, id `log_format_select`. Labels are `"{name} ({first 5 sorted group names}[ +N])"`. Choosing one runs `_apply_log_format`.

### 3.11 Output

| Key | Action | Ref | Behavior | Messages |
|---|---|---|---|---|
| `W` | write_to_file | app.py:559, 1129 | Prompt `"Type output file path (.csv, .tsv, .json, .txt)"`, id `write_to_file_input`, FilePathSuggestionProvider. Empty input is ignored. The path `-` **exits the app** and writes to stdout. Otherwise it writes the current view in a worker thread; the format comes from the extension | `"Wrote current view to {path}"`; `"Failed to write to file: {msg}"` (error) |
| `y` | copy | buffer_actions.py:31 | Copies the cursor cell's plain value to the system clipboard | `"Cell contents copied to clipboard."`; `"Cannot get cell value."` (error); clipboard error text (error) |

### 3.12 Tail mode & excluded lines

| Key | Action | Ref | Behavior | Messages |
|---|---|---|---|---|
| `t` | toggle_tail | buffer_actions.py:315 | Toggles `is_tailing`. While tailing, new rows keep the cursor on the last row. The status bar shows ``"\| Tailing (`t` to stop)"`` | — |
| `~` | view_unparsed_logs | buffer_actions.py:110 | Computes the lines of the group's source that **no tab in the group** shows (rows that failed to parse plus rows that were filtered out). If there are none: `"All logs are being shown."`. Otherwise it calls `_create_unparsed_buffer` (app.py ~1486): a new raw tab named `~unparsed` (`add_buffer`, so the prefix applies: `{idx+1}~unparsed`) | — |

### 3.13 Appearance, help, misc

| Key | Action | Ref | Behavior | Messages |
|---|---|---|---|---|
| `T` | select_theme | app.py:2062 | NlessSelect `"Select a theme"`, id `theme_select`. Options are the sorted theme names (builtin + custom). Choosing one calls `apply_theme`, which rebuilds every buffer in every group (reason THEME), redraws the tab labels and the group bar, and saves `config.theme` | `"Theme: {name}"`; `"Unknown theme: {name}"` (error) |
| `K` | select_keymap | app.py:2028 | NlessSelect `"Select a keymap"`, id `keymap_select`, sorted names. Mounted on the current buffer. Choosing one calls `apply_keymap`: set_keymap, title hint, status bar, save `config.keymap` | `"Keymap: {name}"`; `"Unknown keymap: {name}"` (error) |
| `?` | help | app.py:2004 | Pushes HelpScreen (§10) | — |
| `#` | caption | app.py:1991 | Prompt `"Type caption and press Enter"`, id `caption_input`, save_history=False. A non-empty value shows a centered caption overlay that auto-hides after a timer. Used for demos | — |
| `:` | exmode | app_exmode.py:95 | §4 | — |
| `S` | session_menu | app_sessions.py:243 | §3.14 | — |
| `v` | view_menu | app_sessions.py:274 | §3.14 | — |

### 3.14 Sessions & views (app_sessions.py)

**Session menu (`S`):** NlessSelect `"Sessions — save or load a session"`, id `session_select`.

| Option label (verbatim) | Present when | Effect |
|---|---|---|
| `"💾 Save '{active}'"` | A session is active | Quick-save under the active name → `"Saved session: {name}"` |
| `"💾 Save as new session…"` | A session is active | Prompt `"Session name"` (id `session_name_input`) → save → `"Saved session: {name}"` |
| `"💾 Save current session…"` | No session is active | Same prompt as above |
| `"────"` | Before the list of sessions | Separator (not selectable) |
| `"📂 Load {name}  ({sources\|global} · {N} group(s))"` | For each saved session | Loads it: rebuilds the groups and tabs → `"Loaded session: {name}"`. Groups whose source can't be found are skipped → `"Skipped N group(s): …"` (timeout 5) |
| `"✏️  Rename {name}"` | For each saved session | Prompt `"New session name"` (id `session_rename_input`) → `"Renamed session: {old} → {new}"` |
| `"🗑  Delete {name}"` | For each saved session | Yes/No `"Delete session '{name}'?"` → `"Deleted session: {name}"` |

Auto-load at startup: 0.3s after mount, if a session matches the current file, show the Yes/No select `"Session '{name}' found for this file. Load it?"` (id `session_load_prompt`).

**View menu (`v`):** NlessSelect `"Views — save or load a view"`, id `view_select`. A *view* is the current tab's query state (filters, sort, keys, columns, delimiter, …), stored by name.

| Option | Present when | Effect |
|---|---|---|
| `"💾 Save current view…"` | Always | Prompt `"View name"` (id `view_name_input`) → `"Saved view: {name}"` |
| `"↩️  Undo last view"` | `_pre_view_state` exists | Restores the state from before the last view load → `"Restored previous state"`. Reason VIEW_UNDONE |
| `"📌 Load {name}"` | For each view | Applies the view **in place** to the current tab and saves the previous state for undo → `"Loaded view: {name}"`, plus `" ({k} skipped: …)"` when steps don't apply. Reason VIEW_LOADED |
| `"✏️  Rename {name}"` | For each view | Prompt `"New view name"` (id `view_rename_input`) → `"Renamed view: {old} → {new}"` |
| `"🗑  Delete {name}"` | For each view | Yes/No `"Delete view '{name}'?"` → `"Deleted view: {name}"` |

---

## 4. Ex mode (`:`) — app_exmode.py

**Opening:** `action_exmode` (line 95) opens a prompt with placeholder `"Ex command (s/, sort, filter, where, let, w, q, help, ...)"`, id `exmode_input`, provider **ExModeSuggestionProvider(app)**, and **prefix `":"`**. The input shows `:`, and backspace can't delete it.

**Submit** (`handle_exmode_submitted`, line 115):

1. `value = value.strip()`. If empty, close the prompt.
2. `^\d+%$`: `row = clamp(round(total * N / 100), 0, total-1)`, then move the cursor there.
3. `^\d+$`: move the cursor to row `max(N-1, 0)`, clamped.
4. Substitution: `s` followed by a separator that is not alphanumeric and not a space, total length ≥ 4.
   - `_parse_substitution` gives `pattern`, `replacement` and the flags `g`/`i`.
   - If invalid: `"Invalid substitution. Use s/pattern/replacement/[gi]"` (error), and the **prompt stays open** with the text.
   - Otherwise `apply_substitution` (app_substitute.py:~73-102).
     - Without `g` it acts on the cursor column: tab `s/{col}`. With `g` it acts on all columns: tab `s:*`.
     - Error: `"No column selected"`.
     - New tab, reason SUBSTITUTION, done `"Substituted"`.
     - The `i` flag means case-insensitive.
5. Otherwise the first whitespace-delimited word is looked up in `_COMMAND_ALIASES`.
   - Unknown command: `"Unknown command: {cmd}. Did you mean: {a, b}?"`, using `difflib.get_close_matches(n=2, cutoff=0.6)` over the alias keys. Without matches: `"Unknown command: {cmd}"`. Severity error, and the prompt stays open.
6. Each handler returns `False` to keep the prompt open (re-shown with `":" + value`, `_keep_exmode_open`). Any other return value closes it.

**Aliases** (lines 46-81):

| Typed | Canonical |
|---|---|
| `sort` | sort |
| `mark` | mark |
| `marks` | marks |
| `delmark`, `delmarks` | delmark |
| `delmarks!` | delmarks! |
| `filter`, `f` | filter |
| `exclude`, `e` | exclude |
| `where` | where |
| `recipe` | recipe |
| `let`, `add-column`, `addcol` | let |
| `agg`, `aggregate` | agg |
| `bucket` | bucket |
| `w`, `write` | write |
| `o`, `open` | open |
| `q`, `quit` | quit |
| `q!`, `quit!` | quit! |
| `delim`, `delimiter` | delim |
| `set` | set |
| `help` | help |
| `clear`, `reset` | clear |
| `cols`, `columns` | cols |
| `type` | type |

**Argument parsing helpers:**

- `_split_col_args` (line 177): if the args start with `"`, the column name runs to the closing quote and the rest follows. Otherwise the first word is the column and the remainder is the rest.
- `_find_column`: case-insensitive name match against `current_columns`.
- Column not found: `"Column not found: {c}. Did you mean: {hint}?"` (difflib), or `"Column not found: {c}"` (error). The prompt stays open.

**Commands:**

| Command | Syntax | New tab? | Behavior | Messages (verbatim) |
|---|---|---|---|---|
| sort | `sort <col> [asc\|desc]` | In place | With an explicit direction, set it. Otherwise cycle on that column: none→asc→desc→none. Labels ▲/▼; other columns' sort labels are cleared. Reason SORT | `"Usage: sort <column> [asc\|desc]"` |
| filter | `filter <col> <pattern>` | New tab | `_perform_filter(pattern, col)` (§3.8) | `"Usage: filter <column> <pattern>"` |
| exclude | `exclude <col> <pattern>` | New tab | `_perform_filter(pattern, col, exclude=True)` | `"Usage: exclude <column> <pattern>"` |
| where | `where <expr>` | New tab `+w:{source}` | Compiles a boolean expression (`&&`, `\|\|`, comparisons, arithmetic; see the expression spec). Reason FILTER, done `"Filtered"`. Afterwards `_warn_not_evaluated` runs | `"Usage: where <condition>, e.g. where latency > 500 && status != 200"`; `"where: {e}"` |
| let | `` let <name> = <expr> `` (name may be quoted with `` ` `` or `"`) | New tab `+c:{name}` | Adds a computed column. Reason LOADING, done `"Column added"` | `"Usage: let <name> = <expression>, e.g. let seconds = latency / 1000"`; `"let: {e}"` |
| agg | `agg fn(col), …` where fn ∈ sum, avg, min, max, distinct | New tab `+a:{names}` | Adds per-group aggregate columns (requires unique keys). Reason LOADING, done `"Aggregated"`. Afterwards `_warn_left_out` runs | `"Usage: agg <function>(<column>), ... with sum, avg, min, max or distinct, e.g. agg sum(amount), avg(amount)"`; `"agg: {e}"` (e.g. `"the same aggregate is listed twice"`) |
| bucket | `bucket <col> <size>` (col may be `_arrival`) | New tab `+b:{name}` | Adds the column `{col}_{size}` = `bucket(ref,'size')`, marks it unique, sorts it ascending ▲. Done `"Grouped into time buckets"` | `"Usage: bucket <column> <size>, e.g. bucket time 5m"`; `"bucket: {e}"` (e.g. `"'{col}' is worked out per group"`) |
| clear | `clear` | In place | Resets the sort and the search. Unhides all non-metadata columns and any pinned metadata column. Resets render positions to data order. Reason SORT | `"Cleared sort, search, and column visibility"` |
| cols | `cols` / `cols <a\|b>` / `cols all` | In place | Empty opens the `C` prompt. Otherwise `_apply_column_filter(args)` | as for `C` |
| write | `w [path]` | — | Empty opens the `W` prompt. Otherwise it writes in a thread | `"Wrote current view to {path}"`; on error, the exception text as is (error) |
| recipe | `recipe [path]` | — | Writes a replayable recipe file. The default path is `default_recipe_path(...)` | Success (title `"Recipe"`, timeout 8): `"Wrote recipe to {path}: {rows:,} rows from {lines:,} lines, checked against the input.\nRebuild it with: nless --replay {path}"`. Errors: title `"Recipe"`, timeout 12 |
| open | `o [path]` | New **group** `📄 {basename}` | Empty opens the `O` prompt | `str(exc)` (error) |
| quit | `q` | — | close_active_buffer | — |
| quit! | `q!` | — | pipe_and_exit | — |
| delim | `delim [value]` | In place | Empty opens the `D` prompt. Otherwise `switch_delimiter(value)` | — |
| set | `set theme <name>` / `set keymap <name>` | — | apply_theme / apply_keymap | `"Usage: set theme <name> \| set keymap <name>"`; `"Unknown setting: {sub}"` |
| type | `type <col> <numeric\|date\|string\|auto>` | In place | Sets the column type override (`date` and `datetime` both map to DATETIME). Re-sorts if this column is the sort column | `"Usage: type <column> <numeric\|date\|string\|auto>"`; `"Type must be: numeric, date, string, or auto"`; `"Column '{name}' type set to {type}"` |
| help | `help` | Modal | action_help | — |
| mark | `mark <a-z>` | — | `marks[l] = cursor_row`; added to `dt.marked_rows` | `"Usage: :mark <a-z>"`; `"mark '{l}' set"`; `"Could not set mark"` |
| delmark | `delmark <letters>` | — | Deletes each listed mark | `"Usage: :delmark <a-z> (e.g. :delmark a or :delmark abc)"`; `"deleted mark(s): a, b"`; `"no matching marks found"` (warning) |
| delmarks! | `delmarks!` | — | Deletes every mark | `"No marks set"`; `"deleted all {n} mark(s)"` |
| marks | `marks` | — | Lists the marks | `"No marks set"`; `"Marks:\n  'a' → row N"`, one line per mark, sorted |

**`_warn_not_evaluated` / `_warn_left_out`:**
- Shown only when n > 0.
- Severity warning, timeout 15. The title is `"Expression"` (where/let) or `"Aggregates"` (agg).
- Body: `"{detail}: {n:,} row(s) could not be evaluated and were left out"` + `"\nPress = for the full row accounting."`

---
## 5. Prompt widget (AutocompleteInput) — autocomplete.py, app.py:961-1001

### 5.1 Creation — `_create_prompt(placeholder, id, provider=None, save_history=True, prefix="")`

- **History:** the list is `[h.val for h in app.input_history if h.id == id]`, oldest first. History is a single list of `{"id", "val"}` entries shared by every prompt and filtered by id.
- **Default provider when none is passed:**

  | Prompt id | Provider |
  |---|---|
  | `write_to_file_input`, `open_file_input` | FilePathSuggestionProvider |
  | `run_command_input` | ShellCommandSuggestionProvider(history) |
  | anything else | HistorySuggestionProvider(history) |

- **`on_add(val)` / `on_remove(val)`:** a no-op when `save_history=False`. Otherwise:
  1. On submit, every existing entry with the same id and value is removed.
  2. `{"id", "val"}` is appended.

  Each value therefore appears once and moves to the most recent position.
- **Mounting:** the prompt is mounted inside the **active TabPane**, docked to the bottom above the status bar, and then focused. If a widget with the same id already exists in that pane, the function returns without opening a second one.
- **Persistence:** history is written to `~/.config/nless/history.json` (a JSON list) when the app exits (app.py ~1526). It is loaded at startup.

### 5.2 Layout

- An Input line, plus a dropdown list up to 10 rows high **above** it.
- The dropdown shows on mount if the provider returns suggestions for the initial (empty) value.
- Each suggestion row shows `item`. If the provider supplies a description, the row is `item  — desc`, with the description muted.
- The highlight index starts at −1, meaning nothing is highlighted.

### 5.3 Keys inside a prompt

| Key | Dropdown visible | Dropdown hidden |
|---|---|---|
| `down` | Highlight +1; past the last item goes back to −1 | History: newer entry (idx+1); past the newest, the input shows the bare prefix |
| `up` | From −1 goes to the last item; otherwise −1 | History: older entry (idx−1), stops at the oldest |
| `tab` | Next item (wraps); the input is previewed as `prefix + item` | — |
| `shift+tab` | Previous item (wraps), with preview | — |
| `escape` | Hide the dropdown only (`event.stop()`) | Close the prompt (app `on_key`, §5.4) |
| `backspace` | Normal, except it cannot delete into `prefix` | same |
| `enter` | If an item is highlighted, accept it into the input first. Then submit | Submit |
| typing | Re-query the provider and show or hide the dropdown | same |
| mouse click on a suggestion | Accept and submit immediately | — |

**Submit:**
1. `value = input.value` with the `prefix` removed.
2. If the value is non-empty, call `on_remove(value)` and then `on_add(value)`.
3. Post `Submitted(value)`. The app dispatches by prompt id (app.py:1159-1206).

Each handler removes the prompt itself, except in the keep-open cases in ex mode.

### 5.4 Escape special cases — app.py on_key

When Escape reaches the app with an Input focused whose parent is an AutocompleteInput:

| Prompt id | Extra behavior before removing it |
|---|---|
| `regex_wizard_name_input` | Clear `_regex_wizard_state` (cancels the wizard; nothing is applied) |
| `column_naming_input` | `_handle_column_naming_cancelled()`: keep the split and the default names for the rest, then show the split flash |
| `save_log_format_input` | Still **apply** the pending regex (`switch_delimiter`) without saving it |
| other | Just remove the prompt |

When Escape reaches the app with a Select focused, the Select is removed.

### 5.5 Suggestion providers — suggestions.py

| Provider | Empty input | Non-empty input | Max |
|---|---|---|---|
| HistorySuggestionProvider | History reversed (most recent first) | Case-insensitive: prefix matches first, then substring matches | — |
| StaticSuggestionProvider(options, history) | History (deduplicated, most recent first, static options excluded) followed by the options | Prefix matches, then substring matches, over the same list | 20 |
| ColumnValueSuggestionProvider(values) | Values by descending frequency | Prefix, then substring, case-insensitive | 20 |
| PipeSeparatedSuggestionProvider(names) | All names | Completes only the text after the last `\|`. Names already listed earlier are excluded. The suggestion is `earlier\|name` | — |
| FilePathSuggestionProvider | Entries of the cwd | Ends with `/`: list that directory. Otherwise list the parent directory, filtered by filename prefix. Directories get a `/` suffix; `~` is expanded | 20 |
| ShellCommandSuggestionProvider(history) | History | First word: complete from the executables on `$PATH` (scanned in a background thread) plus history. After a space: history only | — |
| TimeWindowSuggestionProvider(options, dt_cols) (line 207) | The options, with descriptions (e.g. `5m+` → rolling) | Prefix filter | — |
| ColumnDelimiterSuggestionProvider(cell, history) (line 75) | See below | Prefix filter | — |
| ExModeSuggestionProvider(app) (line 527) | See below | See below | — |

**ColumnDelimiterSuggestionProvider:**
- It inspects the cursor cell and puts the useful options first, with descriptions:
  - If the cell parses as a JSON dict or list: `json` with `"JSON keys: a, b, … (N keys)"`.
  - If the cell matches the kv regex (≥2 pairs): `kv` with `"key=value: …"`.
  - It probes `|`, `;`, `,`, `:`, `.` and `\t`. Each probe that splits the cell into ≥2 parts is listed with `"{n} parts: a, b, c, d, …"`.
- These are followed by the history, then the static `,`, `\t`, `space`, `space+`, `|`, `;`, `:`, `raw`.

**ExModeSuggestionProvider:**
- COMMANDS (in order): `sort, filter, f, exclude, e, where, let, agg, bucket, s/, type, clear, cols, w, write, recipe, o, open, q, q!, delim, delimiter, set theme, set keymap, mark, marks, delmark, delmarks!, help`.
- Each has a description from the `DESCRIPTIONS` dict, for example `"sort": "sort by column"` and `"q!": "pipe to stdout and exit"`. Port that dict verbatim from suggestions.py:527+.
- Completions depend on context:
  - `type ` → column names, then `numeric|date|string|auto`.
  - `sort ` → columns, then `asc|desc`.
  - `bucket ` → columns, then sizes.
  - `filter ` / `exclude ` → columns, then that column's distinct values.
  - `agg ` → function names (`sum(`, …), then columns.
  - `where ` / `let ` → completes the column name at the end of the expression.
  - `cols ` → `all` plus pipe-separated column names.
  - `set theme ` / `set keymap ` → theme or keymap names.
  - `w ` / `o ` → file paths.
  - `delim ` → `\t , | space raw json`.
- Column names that contain spaces are suggested in double quotes.

### 5.6 Regex wizard — regex_wizard.py

Triggered when a regex given to `D` or `d` has unnamed capture groups.

1. `_extract_group_fragments(pattern)` lists each unnamed group's source text. It skips escaped parens, character classes and `(?…)` groups.
2. For group `i` (1-based) it opens the prompt `"Name for group {i} ({fragment}):"`, id `regex_wizard_name_input`, and reuses the same widget for every group.
3. Validation:
   - Empty input → cancel the wizard.
   - Not a Python identifier → `"'{name}' is not a valid Python identifier"` (error), re-prompt.
   - Name already used → `"'{name}' is already used"` (error), re-prompt.
4. After the last group, `_inject_group_names` produces `(?P<name>…)`, which is compiled (`"Regex error: {e}"`). The **raw history entry is replaced** by the named pattern.
5. Then, depending on where the wizard started:
   - `column_delimiter` → `_apply_column_delimiter(named)`.
   - `delimiter` → match it against the saved formats, or prompt to save it (§3.10).

---

## 6. Select popup & context menu

### 6.1 NlessSelect — nlessselect.py

- Mounted docked to the bottom, either on the app or in the current buffer depending on the caller.
- Line 1 shows `"{prompt} - Type to filter, Enter to select, Up/Down to navigate"`. The default prompt is `"Select a JSON key to add as a column"`.
- Below it is an Input with placeholder `prompt` (or `"Type to filter..."`), then an option list 10 rows high.
- Options are `(label_markup, value)`. Labels may contain Rich markup.
- **Separators** are options whose label starts with `"────"`. They are never highlighted and are hidden while the filter is non-empty.
- **Typing** filters the options with a case-insensitive substring match on the label's **plain** text. The highlight resets to the first non-separator option.
- **Keys:**

  | Key | Behavior |
  |---|---|
  | `down`, `tab` | Next option (wraps) |
  | `up`, `shift+tab` | Previous option (wraps) |
  | `enter` | Post `Select.Changed(value)` and remove the popup. Nothing happens if the list is empty or the highlight is on a separator |
  | `escape` | Remove the popup |

  `tab` and `shift+tab` also put the option's label in the input as a preview.
- Mouse: hovering highlights an option; clicking selects it.
- **Dispatch** (app.py:498 `on_select_changed`): the app removes the control, then calls `_on_{control.id}(value)`. Handlers must tolerate the control already being removed.
- **Yes/No confirms** have exactly the options `("Yes","yes")` and `("No","no")`.
- **Select ids:**
  - theme_select, keymap_select, json_header_select, log_format_select, merge_select
  - column_jump_select
  - highlight_color_select, highlight_clear_confirm, highlight_navigate_select (plus recolor and delete-confirm variants)
  - session_select, view_select, session_load_prompt (plus delete confirms)

### 6.2 ContextMenu — contextmenu.py

- An overlay list of `(label, action)` items. Each label is padded and the key hint is right-aligned in the accent color.
- The hint comes from `_key_for_action(action)`, which reads the **default** bindings (app.py:156-168).
- The highlighted row is drawn reversed.
- **Position:** at the click's (x, y). It flips upward if it would overflow the bottom, and x is clamped to the screen.
- **Keys** (`process_key`, called first from `on_key`):

  | Key | Behavior |
  |---|---|
  | `escape` | Dismiss |
  | `up`/`k`, `down`/`j` | Move (clamped, no wrap) |
  | `enter` | Select, then dismiss |
  | other keys | Fall through, with the menu still open |

- **Mouse:** hovering highlights; a left-click selects; a left-click outside dismisses it (app.py on_click).
- **Selection** (app.py `on_context_menu_selected`):
  1. Dismiss the menu.
  2. If the menu came from the group bar, switch to that group first (`_context_menu_group_idx`).
  3. If the **current buffer** has `action_{name}`, run it on the buffer; otherwise run it on the app.

---

## 7. Buffer / tab / group model

### 7.1 Data structures

- `App.groups: list[BufferGroup]` and `curr_group_idx`.
- `BufferGroup` (buffergroup.py): `group_id: int` (starting at 1, incremented; `_next_group_id` starts at 2), `name: str`, `buffers: list[NlessBuffer]`, `curr_buffer_idx: int`, `starting_stream: LineStream|None`.
- `NlessBuffer.pane_id: int` is unique across the app. The first is 1; `_next_pane_id` starts at 2.
- DOM: `Vertical#group_{gid}` → `TabbedContent` → `TabPane#buffer{pane_id}` → buffer. Only the current group's container is displayed.
- Every buffer of a group is subscribed to the group's line stream. New lines are pushed to every tab, and each tab applies its own query.

### 7.2 Copy-on-write lifecycle — `_copy_buffer_async` (app.py:594-670)

1. `src = current buffer` (or `source_buffer`). `src_rows = len(src.displayed_rows)`.
2. `src.start_loading(f"{reason} {src_rows:,} rows")`. The status bar spinner on the **source** tab shows, for example, `"⠋ Filtering 12,345 rows"`.
3. On a daemon thread: `new = src.copy(pane_id=next_id)`, then `setup_fn(new)`.
   - `copy()` (buffer.py:452-555) deep-copies the query (filters, sort, unique keys, columns, delimiter, time window, etc.).
   - It does **not** copy `regex_highlights` or `marks`.
   - The copy shares the source line stream and subscribes to it.
4. On an exception: `src.stop_loading()`, `notify(f"Error: {msg}", error)`, and the optional on_error callback. No tab is created.
5. On success (on the main thread):
   - `src.stop_loading()`.
   - `add_buffer(new, name, add_prev_index, on_ready, reason, activate)`.
   - `on_ready` runs `after_add_fn(new)`, then flashes `f"{done_reason} {src_rows:,} → {len(new.displayed_rows):,} rows"` on the new buffer.
   - If the user has meanwhile switched away from the new buffer: `notify(f"Buffer ready: {buffer_name} ({group_name})")`.
6. The parent tab is never modified. Every derived view is a new tab, so closing it acts as "undo".

### 7.3 `add_buffer` and tab naming (app.py:1488)

- The buffer is appended to the **current group's** `buffers` list, so the tab appears at the end.
- Tab label markup: `_tab_label(number, name)` = `"{accent(number)} {escape(name)}"`, where `number = len(buffers)` (1-based position).
- **Name:** `f"{curr_buffer_idx+1}{name}"` when `add_prev_index`, else `name`. The source tab's 1-based index is glued to the front with no separator, so filtering tab 2 gives `2+f:col=x` and its label is `3 2+f:col=x`.
- If `activate` is set, `curr_buffer_idx` becomes the new tab. `refresh_buffer_and_focus` runs after a refresh: it copies the parent's cursor coordinate and scroll offset into the new view, renders it (with `reason`), focuses it and calls `on_ready`.
- **Renumbering** after a close (`_update_panes`): each tab gets `_tab_label(i+1, _tab_name(tab))`. `_tab_name` strips the `^\d+\s*` label number from the plain text.

**Tab-name patterns:**

| Source | Name (before the index prefix) |
|---|---|
| Initial tab | Group name: `stdin` / `📄 {basename}` / `⏵ {cmd}` / `📄 {abs-path source}` / `⏵ merged ({n} files)` |
| `N` | `buffer{pane_id}` (no prefix) |
| filter | `+f:{col}={v}`, `+f:any={v}`, `!f:{col}={v}`, `!f:any={v}`, `-f…` (cleared) |
| drill-down | `+f:{c1}={v1},{c2}={v2}` |
| `&` | `+f:any={pattern}` |
| `U` | `+u:{col}` / `-u:{col}` |
| `:where` | `+w:{source}` |
| `:let` | `+c:{name}` |
| `:agg` | `+a:{names}` |
| `:bucket` | `+b:{name}` |
| `:s` | `s/{col}` or `s:*` |
| `@col -> fmt` | `@{col}->{fmt}` |
| `~` | `~unparsed` |
| `M` | `merged` |

### 7.4 Groups

- **`add_group(name, first_buffer, stream)`** (app_groups.py:32):
  1. Allocate a gid and append the group.
  2. **When the group count becomes 2**, rename the first tab of group 0 to `original`, keeping its icon: `_rename_first_buffer` gives the label `"1 {icon} original"`.
  3. Mount the container before the status bar, hidden.
  4. Add the first tab, labelled `_tab_label(1, name)`.
  5. `_switch_to_group(last)`.
- **`_switch_to_group(i)`** (line 69): bounds-checked. Hides the old container, shows the new one, focuses its current view, updates the status bar and the group bar.
- **Icons** (`_resolve_icon` / `_get_group_source_icon`):

  | Icon | Meaning |
  |---|---|
  | `📄` | File |
  | `⏵` | Command or stream |
  | `✓` | Replaces ⏵ once the stream has finished |
  | blink | While streaming, the current group's ⏵ alternates with U+2007 FIGURE SPACE (`_ICON_BLANK`) on odd frames. Timer interval 0.8s |

  The first tab's label is refreshed with the icon (`_refresh_first_buffer_icon`).
- **Group bar** (`#group_bar`, `_build_group_bar` line 228):
  - Hidden (height 0) when there is one group.
  - Otherwise each group is rendered as:
    - current group: `[bold accent]\[{name}][/]`, i.e. bracketed;
    - hovered group: `[reverse muted]{name}[/]`;
    - others: `[muted]{name}[/]`.
  - Groups are joined by 3 spaces, with a leading space. Round muted border.
  - The click hit-test (`_group_idx_at_x`) walks the plain label widths, each followed by a 3-column gap.

### 7.5 Closing a group — `_close_current_group` (app_groups.py:97)

1. Unsubscribe all of its buffers.
2. Remove its container and pop it from the list.
3. Clamp `curr_group_idx` to len−1. This shows the group that now occupies the same index (the next one), or the previous group if it was last.
4. Show the new current group and focus it. Update the status bar and the group bar.
5. If one group remains, restore its first tab's label to the group name (with icon).

---

## 8. Status bar — statusbar.py, buffer.py ~1727

- Rendered only for the **active** buffer (`_update_status_bar` returns early otherwise).
- Docked to the bottom (`#status_bar`).
- The default format is made of the segments below, joined by `|`. Empty segments are omitted.

| Segment | Text (verbatim) | When |
|---|---|---|
| sort | `"[bold]Sort[/bold]: {col} asc"` / `"… desc"` | A sort is set |
| filter | `"Filter: "` + the filters joined by `", "`. Each is `where {text}`, `{!}any='{t}'` or `{!}{col}='{t}'` | ≥1 filter |
| search | `"Search: '{pat}' ({i+1} / {n} matches)"`. While the reason is "Searching", just `"Search: '{pat}'"` | A search is active |
| position | `"Row: {r}/{R} Col: {c}/{C}"` | Always |
| delimiter | `"Delim: {d} "` | Always |
| unique | `"Unique: {a,b} "` | Keys are set |
| window | `"Window: {fmt} ({col}) "` | A time window is set |
| skipped | `"Skipped: {n:,} "` | Lines were skipped |
| session | `"Session: {name} "` | A session is active |
| pipe | `"⇥ Pipe ({n:,} rows) · Q to send "` | stdout is a pipe |
| tail | ``"\| Tailing (`t` to stop)"`` | `is_tailing` |
| loading | `"\| {spinner} {reason} ({pending:,} buffered)"` | Loading. Spinner frames `⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏`, 0.1s per frame |
| flash | `"\| ✔ {flash}"` | For 3s after `_flash_status(msg)` |
| behind | `"⚠ "` prefix | The view is behind the stream |

- **Custom format:** `config.status_format` uses `{var}` placeholders.
  - Variables include row, rows, col, cols, keymap, theme, every theme color slot, and the segment values.
  - An unknown variable falls back to the default format.
- **UpdateReason strings** are shown in the loading segment and the COW start message:
  - Sorting, Searching, Applying theme, Deduplicating, Filtering, Pivoting, Highlighting
  - Changing delimiter, Loading, Switching delimiter, Session loaded
  - Clearing time window, Applying time window
  - Moving column, Pinning column, Adding column, Substitution, Splitting column
  - Toggling arrival column, Filtering columns, View undone, View loaded

---

## 9. Mouse, menu bar, title bar

### 9.1 Title bar (app.py compose ~2140-2160)

Left to right:
1. `" nless  "` in the brand color.
2. The menu labels `" File "`, `" View "`, `" Data "`, `" Search "`, muted. A hovered label turns accent.
3. A spacer.
4. `#help_hint`: `"{help_key} help"` in muted. `help_key` is the first key bound to `app.help` in the active keymap, or `?`. It is updated on keymap change. Clicking it opens help.

### 9.2 Menu bar dropdowns — `_MENU_DEFS` (app.py:177-223)

- Clicking a label opens a ContextMenu at (label x, y+1). Hovering another label while a menu is open switches to that menu.
- Item key hints come from the **default** bindings.

| Menu | Items (label → action), in order |
|---|---|
| File | Open file → open_file; New buffer → add_buffer; Rename buffer → rename_buffer; Merge buffers → merge_buffers; Rename group → rename_group; Write to file → write_to_file; Run command → run_command; Close buffer → close_active_buffer |
| View | Show/hide columns → filter_columns; Jump to column → jump_columns; Toggle arrival timestamps → toggle_arrival; Toggle tail mode → toggle_tail; Column aggregations → aggregations; Row accounting → row_accounting; How this view was built → view_recipe; View excluded lines → view_unparsed_logs; Reset highlights → reset_highlights; Select theme → select_theme; Select keymap → select_keymap; Sessions → session_menu; Views → view_menu |
| Data | Change delimiter → delimiter; Split column → column_delimiter; Undo column split → undo_columns; Extract JSON key → json_header; Auto-detect log format → detect_log_format; Ex mode → exmode; Time window → time_window |
| Search | Search → search; Next match → next_search; Previous match → previous_search; Search to filter → search_to_filter; Filter column → filter; Exclude from column → exclude_filter; Filter all columns → filter_any; Add highlight → add_highlight; Navigate highlights → navigate_highlight |

### 9.3 Mouse in views

| Gesture | Target | Effect |
|---|---|---|
| Left-click | Cell | Move the cursor |
| Left-click | Header | Move the cursor to that column, then `sort` (cycles asc/desc/off) |
| Double-click (<0.4s, same row) | Row | Drill down, only if keys are set (§3.7) |
| Wheel | View | ±3 rows |
| Right-click | Header | Moves the cursor to the column, then shows: Sort column (sort); Pin/unpin column (pin_column); Hide column (hide_column); Move left (move_column_left), only if col > 0; Move right (move_column_right), only if not the last column; Split column (column_delimiter); Pivot (mark_unique) |
| Right-click | Cell (table) | Copy cell (copy); Search cursor word (search_cursor_word); Filter by value (filter_cursor_word); Exclude value (exclude_filter_cursor_word); Add highlight (add_highlight); Sort column (sort) |
| Right-click | Raw pager row | Same as a table cell, minus Sort column |
| Right-click | Tab | Rename buffer (rename_buffer); Close buffer (close_active_buffer). Both act on the **current** tab, which may not be the one clicked |
| Right-click | Group bar (>1 group) | Rename group; Close group (close_current_group). The clicked group becomes current first |
| Left-click | Tab | Activates it; `curr_buffer_idx` is synced (on_tabbed_content_tab_activated) |
| Left-click | Group bar | Switch to the group under the cursor |
| Hover | Group bar | That group is drawn reversed |

---

## 10. Help screen — help.py

- `HelpScreen(keymap_name, keymap_bindings, theme, config, release_notes=(version, notes)|None)` is a modal screen.
- The dialog has a border and a close button `" x "` docked top-right; clicking it pops the screen.
- Footer: `"q to close · h/l to switch tabs"`.
- Keys: `q` closes; `l` and `h` move to the next and previous help tab. Scrolling uses the HelpScroll bindings (§2.6), which follow the keymap.

**Tabs, in order:**

1. **"Keybindings"**
   - Title line `"  keymap: {name}"` (muted).
   - Body: `KEYBINDING_CATEGORIES` (help.py:27-206), laid out in **two columns**. The **first 5 categories** go on the left and the rest on the right (Rich `Columns`, equal widths).
   - Each category has a header (bold accent), then one row per entry: the key right-justified in width 12 in the highlight color, a space, then the description.
   - The key shown is `_resolve_key(binding_id, default)`. If the active keymap overrides `binding_id`, its keys are joined with `" / "`; otherwise the default text is used. Entries with `None` ids always show their literal text.
2. **"Ex Mode"**
   - Title `"  Press : to open ex-mode prompt"`.
   - A table of sections (help.py:319-382). Aliases are rendered as `" (alias: X)"` in muted.
3. **"Config"**, only if a config is passed.
   - Title: the expanded `CONFIG_FILE` path (`~/.config/nless/config.json`).
   - A Setting/Value table: `theme`, `keymap`, `status_format`, `show_getting_started` (the boolean is lowercased).
4. **"What's New"**, only if there are release notes. Heading `"v{version}"` followed by the Markdown notes.

### 10.1 KEYBINDING_CATEGORIES (verbatim)

The id column gives the binding id used for keymap resolution. `—` means a literal key.

| Category | Id | Default key text | Description |
|---|---|---|---|
| **Buffers** | — | `1-9` | Switch to buffer |
| | app.show_tab_next | `L` | Next buffer |
| | app.show_tab_previous | `H` | Previous buffer |
| | app.close_active_buffer | `q` | Close buffer or quit |
| | app.pipe_and_exit | `Q` | Quit (pipe output if piped) |
| | app.add_buffer | `N` | New buffer |
| | app.rename_buffer | `r` | Rename buffer |
| | app.merge_buffers | `M` | Merge with another buffer |
| **Groups** | app.show_group_next | `}` | Next group |
| | app.show_group_previous | `{` | Previous group |
| | app.rename_group | `R` | Rename group |
| | app.open_file | `O` | Open file |
| **Navigation** | table.cursor_left | `h / b / B` | Left |
| | table.cursor_right | `l / w` | Right |
| | table.cursor_down | `j` | Down |
| | table.cursor_up | `k` | Up |
| | table.scroll_to_beginning | `0` | First column |
| | table.scroll_to_end | `$` | Last column |
| | table.scroll_top | `g` | First row |
| | table.scroll_bottom | `G` | Last row |
| | table.page_up | `ctrl+u` | Page up |
| | table.page_down | `ctrl+d` | Page down |
| | buffer.jump_columns | `c` | Jump to column |
| **Marks** | — | `:mark a-z` | Set mark at current row |
| | — | `' + a-z` | Jump to mark |
| | — | `''` | Jump to previous position |
| **Column Visibility** | app.filter_columns | `C` | Show/hide columns |
| | app.toggle_arrival | `A` | Toggle arrival timestamps |
| | buffer.pin_column | `m` | Pin/unpin column |
| | buffer.hide_column | `X` | Hide column |
| | buffer.move_column_right | `>` | Move column right |
| | buffer.move_column_left | `<` | Move column left |
| **Pivoting** | app.mark_unique | `U` | Mark column as key |
| | — | `enter` | Drill into pivot |
| **Filtering** | app.filter | `f` | Filter column |
| | app.filter_cursor_word | `F` | Filter by cursor word |
| | app.exclude_filter | `e` | Exclude from column |
| | app.exclude_filter_cursor_word | `E` | Exclude by cursor word |
| | app.filter_any | `\|` | Filter all columns |
| | app.search_to_filter | `&` | Search to filter |
| | app.time_window | `@` | Time window / timestamp conversion |
| **Searching & Highlighting** | app.search | `/` | Search |
| | buffer.search_cursor_word | `*` | Search cursor word |
| | buffer.next_search | `n` | Next match |
| | buffer.previous_search | `p` | Previous match |
| | app.add_highlight | `+` | Pin search as highlight (clears all if no search) |
| | app.navigate_highlight | `-` | Navigate, recolor, or remove pinned highlights |
| **Sorting & Analysis** | buffer.sort | `s` | Sort column |
| | buffer.aggregations | `a` | Column aggregations (count, sum, avg, min, max) |
| | buffer.row_accounting | `=` | Row accounting (recount the view from its source) |
| | buffer.view_recipe | `V` | Recipe (how this view was built, step by step) |
| | app.exmode | `:` | Ex mode (s/, sort, filter, w, q, ...) |
| **Output** | app.write_to_file | `W` | Write to file |
| | buffer.copy | `y` | Copy cell |
| **Shell Commands** | app.run_command | `!` | Run shell command |
| **Delimiter / File Parsing** | app.delimiter | `D` | Change delimiter |
| | app.column_delimiter | `d` | Split column |
| | app.detect_log_format | `P` | Auto-detect log format |
| **JSON** | app.json_header | `J` | Extract JSON key |
| **Tail Mode** | buffer.toggle_tail | `t` | Toggle tail mode |
| | buffer.reset_highlights | `x` | Reset highlights |
| **Excluded Lines** | buffer.view_unparsed_logs | `~` | View excluded lines |
| **Appearance** | app.select_theme | `T` | Select theme |
| | app.select_keymap | `K` | Select keymap |
| **Sessions & Views** | app.session_menu | `S` | Save, load, or delete sessions |
| | app.view_menu | `v` | Save, load, or delete views |
| **Help** | app.help | `?` | Show help |
| | app.caption | `#` | Show caption overlay |

The left column holds Buffers, Groups, Navigation, Marks and Column Visibility. Everything else is in the right column.

Note: the `u` (undo_columns) key is **not** listed in help.

### 10.2 Ex Mode tab (help.py:319-382), verbatim, in order

The table has three columns: Command, Alias and Description.
- A row with only a command is a **section header**, rendered bold accent.
- A row of three empty strings is a blank spacer.
- A non-empty alias is rendered as `" (alias: X)"` in muted after the command.

| Command | Alias | Description |
|---|---|---|
| **Substitution** | | |
| `s/pat/rep/` | | Substitute in current column |
| `s/pat/rep/g` | | Substitute in all columns |
| `s/pat/rep/i` | | Case-insensitive substitute |
| `s/pat/rep/gi` | | All columns, case-insensitive |
| **Filtering & Sorting** | | |
| `sort <col> [asc\|desc]` | | Sort by column name |
| `filter <col> <pat>` | f | Filter column by pattern |
| `exclude <col> <pat>` | e | Exclude matches from column |
| `where <condition>` | | Filter by expression: latency > 500 && code != 200 |
| `let <name> = <expr>` | add-column | Add a computed column: secs = ms / 1000 |
| `agg <fn>(<col>), ...` | aggregate | Per-group sum, avg, min, max, distinct |
| `bucket <col> <size>` | | Group into time buckets: bucket time 5m |
| `bucket _arrival <size>` | | The same, by when each row was read |
| `clear` | reset | Reset sort, search, and columns |
| **Columns** | | |
| `cols <c1\|c2\|...>` | columns | Show only named columns |
| `cols all` | | Show all columns |
| **Navigation** | | |
| `:<number>` | | Jump to line number |
| `:<number>%` | | Jump to percentage of file |
| **Files & Buffers** | | |
| `w [path]` | write | Write buffer to file (prompts if no path) |
| `recipe [path]` | | Export this view for nless --replay |
| `o <path>` | open | Open file in new group |
| `q` | quit | Close buffer or quit |
| `q!` | quit! | Pipe to stdout and exit |
| **Settings** | | |
| `set theme <name>` | | Switch theme |
| `set keymap <name>` | | Switch keymap |
| `delim <d>` | delimiter | Change delimiter |
| **Column Types** | | |
| `type <col> <type>` | | Set column type (numeric/date/string/auto) |
| **Other** | | |
| `help` | | Show this help screen |

---

## 11. Getting-started screen & other modal screens

### 11.1 GettingStartedScreen — gettingstarted.py

- **When it's shown:** on mount, if `show_help and config.show_getting_started`. `show_help` is true only when there is no stdin pipe **and** no file argument (cli.py:406), i.e. `nless` was run bare in a terminal.
- **Dialog:** centered, with a tall accent border.
- **Content, top to bottom:**
  1. An ASCII-art `nless` logo in accent.
  2. `"v{version}"` in muted.
  3. A links line: `"GitHub · Docs · Report Issue · Author"`, linking to:
     - https://github.com/mpryor/nothing-less
     - https://mpryor.github.io/nothing-less/
     - https://github.com/mpryor/nothing-less/issues
     - https://mpryor.dev
  4. Markdown text: "Nless is a TUI to explore and analyze data - filter, search, sort, group, and export it!"
  5. "There are a few ways you can populate nless with data:" followed by bullets:
     - piping, `cat file.txt | nless`
     - redirecting, `nless < file.txt`
     - passing a file argument, `nless file.txt`
     - the `!` command (run a shell command from inside nless)
  6. Help line: `"Help: ? - keybindings | q - close this dialog | <Ctrl+c> - dismiss this dialog permanently"`. The keys are in the brand color.
- **Keys:**
  - `q`: pop the screen.
  - `ctrl+c`: `dismiss_getting_started` sets `config.show_getting_started = False`, saves the config and pops the screen.
  - `?` reaches the app's help binding.

### 11.2 ReleaseNotesScreen — releasenotes.py

- Title `"What's New in v{version}"`, a Markdown body, and the footer `"Press q to close"`.
- Keys: `q`/`escape` close; `j`/`k` scroll.
- At startup, if the version changed since the last run (and this isn't the first run), the app notifies `"Updated to v{current} — press ? for What's New"` (timeout 5). The notes then appear as the help screen's "What's New" tab.
- Update check: `"nless v{latest} available — pip install --upgrade nothing-less"` (timeout 8). PyPI is checked at most once every 24h.

### 11.3 RecipeScreen — recipepanel.py

- Heading `"How this view was built  {view_name}"`. The body is the recipe sections and steps. Footer `"y copy · j/k scroll · q close"`.
- Row accounting is computed in a thread and filled in when ready.
- `y` copies the recipe text: `"Recipe copied to clipboard."`, or the clipboard error.
- Keys: `q`/`escape` close; `j`/`k` scroll.

### 11.4 UnparsedLogsScreen (legacy) — unparsedlogsscreen.py

- Header `"{n} logs not matching columns (delimiter '{d}'), press 'q' to close."`. `q` closes.
- The current `~` opens a `~unparsed` tab instead (§3.12).

---

## 12. Known quirks / ambiguities (decide deliberately in the Rust port)

1. **Keymap shadowing in `less`** (§2.11):
   - `x`/`X` hit the buffer actions reset_highlights and hide_column, not the exclude filters.
   - `e` moves the cursor down, so exclude is unreachable.
   - `P` is bound to two app ids, with Textual-dependent resolution.
2. **Menu and context-menu key hints** show the default vim keys whatever keymap is active.
3. **Tab right-click** "Rename buffer" and "Close buffer" act on the current tab, not the one clicked. Group-bar right-click does switch to the clicked group first.
4. **`exclude_filter_input_any`** has a submit handler but nothing opens it.
5. **Prompt column label:** `f`/`e` show the *rendered* header label, which may include sort or pin markers, while the filter itself uses the column's real name.
6. **`U` on `count`** is detected by comparing the rendered label string to `"count"`, so it won't match once the count column has a sort label. The `handle_mark_unique` guard still prevents a key being made of count.
7. **Marks and pinned highlights** aren't inherited by derived tabs. The active search **is** copied: `search_term` and `search_matches` (buffer.py:~480).
8. **`switch_delimiter` clears filters, sort and keys in place**, without making a new tab.
9. **Escape in a prompt with suggestions visible** only hides the dropdown. A second Escape closes the prompt.
10. **History** de-duplicates by (id, value) and moves the value to the most recent position. It is persisted only on a clean exit.
11. **`u` (undo_columns)** is missing from the help screen.
