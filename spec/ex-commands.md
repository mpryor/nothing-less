# nless spec — Ex commands and text input

Behavioral spec of nless's `:` command line (ex mode), its expression language
(`:where` / `:let` / `bucket()`), filters, search, the `:s` substitute command,
and every text prompt (autocomplete, Tab cycling, history).

Source of truth: the Python package at `nothing-less/nless/`. Citations are written
`file.py:line`. All quoted strings are **verbatim**, including punctuation and
unicode. `{x}` marks an interpolated value. Python's `{n:,}` means the integer
with thousands separators (`12,345`).

Conventions used below:

* **In place**: the command changes the current buffer (view) and does not open a tab.
* **New buffer**: the command copies the current buffer into a new tab in the same
  group (copy-on-write history; `_copy_buffer_async`), applies the change to the copy,
  and focuses it. The tab name is given in the table. If the copy fails, the error
  is reported as `"Error: {msg}"` (severity error).
* **Keep open**: after an error the ex prompt stays mounted, its value reset to
  `":" + <what the user typed>`, the cursor at the end, focused
  (`app_exmode.py:106-113`). Otherwise the prompt is removed when the command is
  submitted.
* Notifications are toasts: `notify(message, severity=information|warning|error,
  title=?, timeout=?)`. Default severity is information.

---

## 1. Ex mode

### 1.1 Opening the prompt

`:` (action `exmode`, `app_exmode.py:95-104`) opens an `AutocompleteInput`:

| Property | Value |
|---|---|
| id | `exmode_input` |
| placeholder | `Ex command (s/, sort, filter, where, let, w, q, help, ...)` |
| prefix | `":"` (shown in the value, cannot be backspaced over; see §3.1) |
| provider | `ExModeSuggestionProvider` (§3.4) |
| history | saved under id `exmode_input` (§3.6) |

If a prompt with the same id is already mounted, opening another does nothing
(`app.py:961-1000`).

### 1.2 Dispatch (`handle_exmode_submitted`, `app_exmode.py:115-185`)

The submitted value has the `:` prefix stripped (the Submitted event carries the
value without the prefix). Then, in order:

1. `text = value.strip()`. Empty → close the prompt, do nothing.
2. **Percent jump**: if `text` matches `^\d+%$` → `pct = int(digits)`,
   `row = max(0, min(total_rows - 1, round(total_rows * pct / 100)))`, move the
   cursor to that row, close. `round` is Python's **banker's rounding**
   (round-half-to-even): 10 rows, `25%` → `round(2.5)` = 2.
3. **Line jump**: if `text` is all digits → `row = max(0, int(text) - 1)`, move
   cursor there (clamped by the table), close. `:0` and `:1` both go to row 0.
4. **Substitution**: if `_is_substitution(text)` (§4.1) → parse. If parsing fails:
   error `Invalid substitution. Use s/pattern/replacement/[gi]`, keep open.
   Otherwise apply (§4) and close.
5. `parts = text.split(None, 1)` (split on the first run of whitespace);
   `cmd = parts[0]`, `args = parts[1]` or `""`. Note args are **not** stripped at
   the right beyond what `text.strip()` did.
6. Look `cmd` up in `_COMMAND_ALIASES` — **exact, case-sensitive** (`SORT` is
   unknown).
   * Not found: fuzzy-match `cmd` against all alias keys (§3.7, `n=2`,
     `cutoff=0.6`). With matches: error
     `Unknown command: {cmd}. Did you mean: {m1, m2}?` (matches joined by `", "`).
     Without: `Unknown command: {cmd}`. Keep open.
7. Call the handler with `args`. If it returns exactly `False` → keep open.
   Any other return (None/True) → close the prompt.

Test examples (`tests/test_exmode.py`): `srot` → suggests `sort`; `filtre` →
suggests `filter`; `xyzzy` → no suggestion.

### 1.3 Command table

Alias map is `app_exmode.py:45-81`. "Usage" errors are severity error unless noted.
"Closes" = handler returns None (prompt removed even on error); "keeps" = returns
False (prompt stays).

| Command (aliases) | Syntax | Behavior | Verbatim errors / messages | Buffer |
|---|---|---|---|---|
| `sort` | `sort <column> [asc\|desc]` | §1.4.1 | `Usage: sort <column> [asc\|desc]` (keeps); column-not-found (§1.5, keeps) | In place |
| `filter`, `f` | `filter <column> <regex>` | Column filter via `_perform_filter` (§2.6) | `Usage: filter <column> <pattern>` (keeps); column-not-found (keeps) | New |
| `exclude`, `e` | `exclude <column> <regex>` | Exclude filter (§2.6) | `Usage: exclude <column> <pattern>` (keeps); column-not-found (keeps) | New |
| `where` | `where <condition>` | §1.4.3 | `Usage: where <condition>, e.g. where latency > 500 && status != 200`; `where: {ExprError}` (both keep) | New `+w:{source}` |
| `let`, `add-column`, `addcol` | `let <name> = <expr>` | §1.4.4 | `Usage: let <name> = <expression>, e.g. let seconds = latency / 1000`; `let: {error}` (keep) | New `+c:{name}` |
| `agg`, `aggregate` | `agg fn(col)[, fn(col)...]` | §1.4.5 | `Usage: agg <function>(<column>), ... with sum, avg, min, max or distinct, e.g. agg sum(amount), avg(amount)`; `agg: {error}` (keep) | New `+a:{names}` |
| `bucket` | `bucket <column> <size>` | §1.4.6 | `Usage: bucket <column> <size>, e.g. bucket time 5m`; `bucket: {error}` (keep) | New `+b:{name}` |
| `s{sep}...` | `s/pat/repl/[gi]` | §4 | `Invalid substitution. Use s/pattern/replacement/[gi]` (keep) | New `s/{col}` or `s:*` |
| `type` | `type <column> <numeric\|date\|string\|auto>` | §1.4.7 | `Usage: type <column> <numeric\|date\|string\|auto>`; `Type must be: numeric, date, string, or auto` | In place |
| `clear`, `reset` | `clear` | §1.4.8 | info `Cleared sort, search, and column visibility` | In place |
| `cols`, `columns` | `cols [pattern\|pattern...\|all]` | Empty → open column-filter prompt (§3.8). Else `_apply_column_filter(args)` (§2.8) | `At least one column must be visible.` | In place |
| `w`, `write` | `w [path]` | §1.4.9 | `Wrote current view to {path}`; error = `str(exception)` | — |
| `recipe` | `recipe [path]` | §1.4.10 | see §1.4.10 | — |
| `o`, `open` | `o [path]` | Empty → open-file prompt. Else open `path` in a **new group** named `📄 {basename}` (demo mode uses `\uf0f6` instead of 📄) | error = `str(exception)` | New group |
| `q`, `quit` | `q` | Close the active buffer; closing the last buffer of a group closes the group; closing the last buffer of the last group exits the app (same as key `q`) | — | — |
| `q!`, `quit!` | `q!` | Exit immediately, piping the current buffer to stdout (same as key `Q`, `action_pipe_and_exit`) | — | — |
| `delim`, `delimiter` | `delim [value]` | Empty → open delimiter prompt (§3.8). Else `switch_delimiter(value)` directly — **bypasses** the regex wizard and save-format prompt of the interactive prompt | — | In place |
| `set` | `set theme <name>` / `set keymap <name>` | §1.4.11 | `Usage: set theme <name> \| set keymap <name>`; `Unknown setting: {subcmd}`; `Unknown theme: {name}`; `Unknown keymap: {name}`; `Keymap: {name}` | — |
| `help` | `help` | Open the help screen | — | — |
| `mark` | `mark <a-z>` | §1.4.12 | `Usage: :mark <a-z>` (keeps); `mark '{letter}' set`; `Could not set mark` | — |
| `marks` | `marks` | List marks | `No marks set` / `Marks:\n  'a' → row 3\n...` | — |
| `delmark`, `delmarks` | `delmark <letters>` | Delete each listed mark | `Usage: :delmark <a-z> (e.g. :delmark a or :delmark abc)` (keeps); `deleted mark(s): a, b`; warning `no matching marks found` | — |
| `delmarks!` | `delmarks!` | Delete all marks | `No marks set` / `deleted all {count} mark(s)` | — |

Also accepted outside the table: `:N` and `:N%` (§1.2). `filter`/`exclude` via the
`f`/`e` keys use separate prompts (§2.6).

### 1.4 Command details

#### 1.4.0 Column argument parsing (`_split_col_args`, `app_exmode.py:188-201`)

* If `args` starts with `"` and a closing `"` exists at index > 0: column =
  text between the quotes, rest = text after the closing quote, `.strip()`ed.
* Otherwise: `args.split(None, 1)` → first word is the column, rest is the remainder
  (`""` if none).

Examples (tests): `'"multi word" asc'` → (`multi word`, `asc`); `'col asc'` →
(`col`, `asc`); `'col'` → (`col`, `""`); `'"unclosed asc'` → split normally
(`"unclosed`, `asc`).

`_find_column(name)` (`app_exmode.py`): case-insensitive equality over **all**
current columns (including hidden ones); first match wins.

#### 1.4.1 `sort` (`app_exmode.py:230-299`)

* Empty args → usage error, keep open.
* Quoted column: direction = rest lowercased if it is `asc`/`desc`, else none.
* Unquoted: `words = args.split()`; if ≥2 words and the last lowercased is
  `asc`/`desc`, it is the direction and the column is the other words joined with
  single spaces; else the whole `args` (words joined by spaces) is the column.
  So `sort response time desc` sorts column `response time` descending.
* Column not found → §1.5 message, keep open.
* If the buffer's lock is busy, return silently.
* Explicit direction: set sort column and `sort_reverse = (dir == "desc")`.
  No direction: cycle on that column — not sorted on it → ascending; ascending →
  descending; descending → no sort.
* Header labels: remove `▲`/`▼` from every column, then add `▲` (asc) or `▼`
  (desc) to the sorted column. Sort is rebuilt with reason SORT, in place.
* Aggregate columns (e.g. `sum(quantity)`) are sortable: test
  `agg sum(quantity)` then `sort sum(quantity) desc` orders groups 7,6,5,5.

#### 1.4.2 `filter` / `exclude` (`app_exmode.py:301-325`)

`_split_col_args(args)`; both parts must be non-empty else usage error (keep).
Column resolved by `_find_column` else §1.5 (keep). Calls
`_perform_filter(pattern, column.name, exclude=<bool>)` (§2.6), which creates the
new buffer. Note: the pattern is everything after the column, so spaces are kept
(`filter msg connection refused`).

#### 1.4.3 `where` (`app_exmode.py:327-349`)

* Empty → usage error, keep.
* `compile_condition(args, resolver)` (§2.1-2.5). `ExprError e` → error
  `where: {e}`, keep, **no tab opened**.
* New buffer named `+w:{source}` where source is the stripped expression text.
  Adds `Filter.where(expr)` to the copy (ANDed with existing filters).
* After the copy is added: `_warn_not_evaluated` (§1.4.13), then the status is
  marked done with message `Filtered`.

Tested mistakes (each: error toast containing the fragment, buffer count unchanged,
prompt still mounted — `tests/test_expr.py:~495`):

| Command | Message contains |
|---|---|
| `where latency >` | `ends too early` |
| `where nope > 1` | `no column 'nope'` |
| `where latency` | `needs a condition` |
| `where status > '500'` | `remove the quotes` |
| `where` | `Usage: where` |
| `let secs latency / 1000` | `Usage: let` |
| `let host = latency / 1000` | `already exists` |
| `let x = nope + 1` | `no column 'nope'` |
| `where count > 1` (grouped view) | `added by nless` |

`where STATUS == 503` works (column names are case-insensitive via the resolver).

#### 1.4.4 `let` (`app_exmode.py:351-375`)

Parsed with `_LET_RE` (`app_exmode.py:35-37`, `re.DOTALL`, `fullmatch`):

```
\s*(?:`([^`]+)`|"([^"]+)"|([^\s=`"]+))\s*=(?![=~])\s*(\S.*)
```

* Name: backtick-quoted, double-quoted, or a bare run of chars other than
  whitespace, `=`, backtick, `"`. Then `=` **not** followed by `=` or `~`
  (so `let a == b` is a usage error). Expression: the rest, must start with a
  non-space.
* No match → usage error, keep.
* `check_expr_column(name)`: empty → `the new column needs a name`; a column with
  the same name case-insensitively → `column '{name}' already exists`.
* `compile_expr(expr, resolver)`; any error → `let: {e}`, keep.
* New buffer `+c:{name}`; appends a computed column (`computed=True`,
  `expr=<compiled>`), turns off raw mode. Then `_warn_not_evaluated`, done
  `Column added`.
* Computed values are rendered with `format_value` (§2.5). Computed columns are
  evaluated in column order; an expression may reference **earlier** computed
  columns; a later computed column's value reads as None (`delimiter.py:120-160`).
  `_arrival` is available if the row has an arrival time.

#### 1.4.5 `agg` (`app_exmode.py:377-408`, `aggregates.py`)

* Empty → usage error, keep.
* `split_aggregates(args)` splits at top-level commas (not inside parentheses).
  Each part parsed with `\s*([A-Za-z]+)\s*\((.*)\)\s*` (fullmatch); function
  name lower-cased; column stripped.
  * Not matching → `'{text}' is not an aggregate: write it like sum(amount), with one of sum, avg, min, max, distinct`
  * Unknown function → `no aggregate called '{f}' (there are sum, avg, min, max, distinct)`
  * Empty column → `{f}() needs a column, like {f}(amount)`
* Duplicate in the same command → `the same aggregate is listed twice`.
* Checks against the view: not grouped → `{name} needs groups: group the view by a column first`;
  missing column (**exact** name) → `{name}: no column '{col}'`; metadata column →
  `{name}: '{col}' is a column nless adds, not one of the data`; already present →
  `{name} is already shown`. (`{name}` is the canonical `fn(col)`.)
* All errors are shown as `agg: {e}`, keep, no tab.
* New buffer `+a:{n1,n2,...}` (canonical names joined with `,`, no space). Appends
  one aggregate column per function named `fn(col)` (canonical, e.g.
  `AVG( price )` → `avg(price)`). Done message `Aggregated`. Rows left out of an
  aggregate (non-numeric for sum/avg/min/max) produce a warning toast, title
  `Aggregates`, severity warning, timeout 15, with
  `"\nPress = for the full row accounting."` appended.

Test: grouped by `status`, `agg sum(quantity), AVG( price )` → columns
`count, status, sum(quantity), avg(price)`, rows `5,shipped,13,11.99`,
`3,pending,7,19.99`, `2,cancelled,3,19.99`. A later `aggregate distinct(customer)`
adds `distinct(customer)` after them.

Tested errors: `agg quantity` → `is not an aggregate`; `agg median(quantity)` →
`no aggregate called 'median'`; `agg sum(nope)` → `no column 'nope'`;
`agg sum(count)` → `is a column nless adds`; `agg sum(quantity), sum(quantity)` →
`listed twice`.

#### 1.4.6 `bucket` (`app_exmode.py:410-468`, `timebucket.py`)

* Args: if starting with `"` → `_split_col_args`; else
  `col, _, size = args.rpartition(" ")` (so the size is the last word and the
  column may contain spaces). Either part empty (after strip) → usage error, keep.
* `window = format_window(parse_window(size))` — errors (`WindowError`) reported as
  `bucket: {e}`.
* Column: `_find_column`, else §1.5 (keep). `_arrival` is accepted even when hidden.
  An aggregate column → `bucket: '{name}' is worked out per group`.
* New column name `{column}_{window}` (e.g. `time_5m`, `seen at_1h`). Name taken
  → `bucket: column 'time_5m' already exists` (keep, no tab).
* Expression source: `bucket({ref}, '{window}')` where `ref` is the column name if
  it matches `[A-Za-z_][A-Za-z0-9_.]*`, else `` `name` ``.
* New buffer `+b:{newname}`: add the computed column, make it the unique/group key
  (adds the pinned `count` column), sort ascending on it with label `▲`. Done
  message `Grouped into time buckets`. `_warn_not_evaluated` with cells that are
  not timestamps.

Tested: `bucket` / `bucket time` → `Usage: bucket <column> <size>`; `bucket nope 5m`
→ message containing `nope`; `bucket time 7m` →
`bucket: a size of 7m does not divide a day evenly`; `bucket time soon` →
`bucket: 'soon' is not a bucket size`. `bucket "seen at" 1h` → columns
`count, seen at_1h`.

**Window sizes** (`parse_window`): fullmatch, case-insensitive,
`(?:\s*\d+\s*[dhms])+\s*`; seconds = sum of parts (d=86400,h=3600,m=60,s=1).

| Input | Result |
|---|---|
| `1s` `30s` `5m` `15M` `1h` `1h30m` `90s` ` 6 h ` `1d` `24h` | 1, 30, 300, 900, 3600, 5400, 90, 21600, 86400, 86400 |
| `""` `5` `abc` `5 minutes` `m` `1.5h` `-5m` | `'{text}' is not a bucket size: write a number and a unit, such as 30s, 5m, 1h or 1d` |
| `0s` | `a bucket must be at least 1s long` |
| `7m` `2d` `25h` `7s` `1h1s` `13m` (86400 % w ≠ 0) | `a size of {w} does not divide a day evenly, so buckets would not start at midnight: use a size such as 1s, 10s, 1m, 5m, 15m, 1h, 6h or 1d` (`{w}` = the text as typed, stripped) |

`format_window(s)`: concatenation of non-zero `{d}d{h}h{m}m{s}s` parts, `0s` for 0:
1→`1s`, 90→`1m30s`, 300→`5m`, 5400→`1h30m`, 86400→`1d`.

**`bucket_start(cell, seconds)`** returns the window start as text or None
(cell stripped first). Recognized forms and output:

| Cell | 300 s | 86400 s |
|---|---|---|
| `2026-03-09 14:07:31` (also `T`, `.250`, `,250` fractions) | `2026-03-09 14:05:00` | `2026-03-09 00:00:00` |
| `2026-03-09T14:07:31Z` or `+00:00` | `2026-03-09 14:05:00Z` | `2026-03-09 00:00:00Z` |
| `2026-03-09T14:07:31+02:00` | `2026-03-09 14:05:00+02:00` | `2026-03-09 00:00:00+02:00` |
| `2026-03-09T23:59:59-05:30` | `2026-03-09 23:55:00-05:30` | `2026-03-09 00:00:00-05:30` |
| `2026-03-09` | `2026-03-09 00:00:00` | same |
| `2026/03/09 14:07:31` | `2026-03-09 14:05:00` | `2026-03-09 00:00:00` |
| `09/Mar/2026:14:07:31 +0200` (month case-insensitive) | `2026-03-09 14:05:00+02:00` | `2026-03-09 00:00:00+02:00` |
| `09/mar/2026:14:07:31 +0000` | `2026-03-09 14:05:00Z` | `…00:00:00Z` |
| `09/Mar/2026:14:07:31` | `2026-03-09 14:05:00` | `2026-03-09 00:00:00` |
| `1773065251`, `1773065251.75` (10-digit epoch s), `1773065251123` (13-digit ms) — UTC | `2026-03-09 14:05:00Z` | `2026-03-09 00:00:00Z` |
| `Mar  9 14:07:31` (syslog, no year) | `Mar 09 14:05:00` | `Mar 09 00:00:00` |
| `feb 29 23:59:59` | `Feb 29 23:55:00` | `Feb 29 00:00:00` |

Not timestamps (→ None): `""`, `"   "`, `hello`, `200`, `14:07:31`,
`2026-02-30 10:00:00`, `2026-03-09 24:00:01`, `2026/02/30 10:00:00`,
`2026/03/09 14:61:00`, `31/Feb/2026:10:00:00 +0000`, `09/Foo/2026:10:00:00 +0000`,
`09/Mar/2026:25:00:00 +0000`, `09/Mar/2026:10:00:00 +9900`, `Feb 30 10:00:00`,
`Foo 10 10:00:00`, `Mar 10 10:00:61`, `Mar 10`, `12345678901` (11 digits),
`177306525112` (12 digits), `2026-03-09 14:07:31 and more`.
Windows are floored in the cell's own local clock (offset kept, not converted);
zero offset is written `Z`. ISO parsing follows Python `datetime.fromisoformat`.

#### 1.4.7 `type` (`app_exmode.py:713-762`)

* `_split_col_args`; empty column or type → `Usage: type <column> <numeric|date|string|auto>`.
* Column not found → §1.5.
* Type word (lowercased): `numeric`→NUMERIC, `date`/`datetime`→DATETIME,
  `string`→STRING, `auto`→ clears the override (detected type re-evaluated,
  `AUTO`). Other → `Type must be: numeric, date, string, or auto`.
* Sets the column's type override; header labels: `#` for effective numeric,
  `@` for effective datetime, none otherwise (`buffer.py:1049-1059`).
* Success: `Column '{name}' type set to {type_name}` where type_name is the enum
  value (`numeric`, `datetime`, `string`) or `auto`. Note `date` reports `datetime`.
* If the view is sorted on this column, re-sort. In place.

#### 1.4.8 `clear` / `reset` (`app_exmode.py:541-563`)

Resets sort (column None, not reversed), search (term None, matches empty,
index -1), removes `▲`/`▼` from all labels, un-hides every column that is not a
metadata column **or** is pinned, sets each column's render position to its data
position (undoing column moves). Rebuild in place. Info toast
`Cleared sort, search, and column visibility`. Filters are **not** cleared.

#### 1.4.9 `w` / `write` (`app_exmode.py:573-599`)

* Empty → open the write-to-file prompt (§3.8).
* Otherwise write the current view on a worker thread with `write_buffer(path)`
  (format by extension: `.csv`, `.tsv`, `.json`, other → delimited text). Success
  (and `path != "-"`): `Wrote current view to {path}`. Exception: error toast with
  `str(e)` verbatim.
* **Quirk** `:w -`: waits up to 30 s for the app's exit event and then writes to
  `/dev/stdout`; it does **not** trigger exit. (The `w` *prompt* with `-` does exit
  and pipe.) A Rust port should probably make `:w -` behave like the prompt.

#### 1.4.10 `recipe` (`app_exmode.py:601-639`)

Path = args, or `default_recipe_path(<opened file name>)`. Writes a replay recipe
for the current view and checks it against the input. Success toast (title
`Recipe`, timeout 8):

```
Wrote recipe to {path}: {rows:,} rows from {lines:,} lines, checked against the input.
Rebuild it with: nless --replay {path}
```

Errors: severity error, title `Recipe`, timeout 12, message = exception text.
(Recipe format is out of scope here.)

#### 1.4.11 `set` (`app_exmode.py:699-711`)

`parts = args.split(None, 1)`; fewer than 2 parts → error
`Usage: set theme <name> | set keymap <name>` (prompt **closes** — handler returns
None). `subcmd = parts[0].lower()`; value = `parts[1].strip()`.
* `theme` → `apply_theme(name)`: unknown → `Unknown theme: {name}`; on success
  every buffer is re-rendered with the theme and the choice saved to config.
* `keymap` → `apply_keymap(name)`: unknown → `Unknown keymap: {name}`; success
  `Keymap: {name}` and saved to config.
* Else `Unknown setting: {subcmd}`.
Theme/keymap names are case-sensitive dictionary keys.

#### 1.4.12 Marks (`app_exmode.py:768-830`)

* `mark`: `letter = args.strip().lower()`; must be exactly 1 alphabetic char
  else `Usage: :mark <a-z>` (keep). Stores `marks[letter] = cursor_row`; info
  `mark '{letter}' set`. On exception: `Could not set mark`.
* `delmark` (also `delmarks` without `!`): `letters = args.strip().lower()`; empty
  or any non-alpha char (spaces are **not** allowed: `delmark a b` fails) →
  `Usage: :delmark <a-z> (e.g. :delmark a or :delmark abc)` (keep). Deletes each
  existing mark; if any deleted: `deleted mark(s): {a, b}` (in the order given,
  joined `", "`), else warning `no matching marks found`.
* `delmarks!`: none → `No marks set`; else clear all and
  `deleted all {count} mark(s)`.
* `marks`: none → `No marks set`; else `"Marks:\n"` + lines `  '{letter}' → row {row+1}`
  sorted by letter, joined with `\n`.
* Jump to mark: key `'` + letter; `''` returns to the previous position (keymap,
  not ex).

#### 1.4.13 "Could not be evaluated" warning (`app_exmode.py:504-539`)

After `where`, `let`, `bucket`: if the new view reports rows whose expression could
not be evaluated (result None for a `where`; error/None for a column), show a
warning toast, title `Expression`, timeout 15:

`{detail}: {n:,} row(s) could not be evaluated and were left out` (plus any
accounting notes containing "could not be evaluated"), followed by
`"\nPress = for the full row accounting."`. `{detail}` is the command form, e.g.
`where latency > 500`. No toast when n = 0.

### 1.5 Column-not-found message

`_notify_column_not_found(name)`: fuzzy-match `name` against the **visible** column
names (§3.7, n=2, cutoff=0.6). Error:
`Column not found: {name}. Did you mean: {a, b}?` or `Column not found: {name}`.

---

## 2. Expressions, filters, search

### 2.1 Lexer (`expr.py:46-55`)

Tokens are matched repeatedly from position 0, each with optional leading
whitespace; lexing stops at `len(source.rstrip())`. The source is `.strip()`ed by
`compile_expr`.

| Kind | Regex | Notes |
|---|---|---|
| number | `(?:\d+\.?\d*\|\.\d+)(?:[eE][+-]?\d+)?` | `5`, `5.`, `.5`, `1e3`, `2.5E-2`. No sign (sign is unary `-`), no thousands separators. |
| string | `"[^"]*"\|'[^']*'` | No escapes. Value = inside of quotes. |
| quoted column | `` `[^`]+` `` | Any chars but backtick; non-empty. |
| name | `[A-Za-z_][A-Za-z0-9_.]*` | Column name or function name. Words `and`, `or`, `not` (any case) become `&&`, `\|\|`, `!`. |
| op | `&&`, `\|\|`, `==`, `!=`, `<=`, `>=`, `=~`, `!~`, or one of `- + * / ( ) < > = ! ,` | Longest first in that order. |

Lex errors: if the remaining text starts with `"`, `'` or `` ` `` →
`unclosed {q} quote` (e.g. `unclosed ' quote`); else `unexpected '{c}'` with the
single offending char.

### 2.2 Grammar (precedence lowest → highest)

```
expr      := or
or        := and ( "||" and )*                      left-assoc
and       := not ( "&&" not )*                      left-assoc
not       := "!" not | cmp                          prefix, recursive
cmp       := sum [ CMPOP sum ]                      non-associative
CMPOP     := "==" | "=" | "!=" | "<" | "<=" | ">" | ">=" | "=~" | "!~"
sum       := prod ( ("+"|"-") prod )*               left-assoc
prod      := unary ( ("*"|"/") unary )*             left-assoc
unary     := "-" unary | primary
primary   := NUMBER | STRING | QUOTED_COL
           | NAME "(" [ or ( "," or )* ] ")"        function call
           | NAME                                   column
           | "(" or ")"
```

`=` is a synonym for `==`. A second comparison operator after a comparison →
`comparisons cannot be chained; join them with &&`. Note `!` binds looser than
comparisons: `!a == b` is `!(a == b)`.

Parse errors:

| Situation | Message |
|---|---|
| no tokens | `empty expression` |
| leftover token, which is `,` right after a number | `unexpected ','; write a number without thousands separators, such as 1200 for 1,200` |
| leftover token otherwise | `unexpected '{tok}'` |
| need a primary at end of input | `the expression ends too early` |
| expected `)`/`,` etc. | `expected '{op}' but found '{tok}'` or `expected '{op}' but found the end` |
| unknown function | `unknown function '{name}' (have: contains, startswith, endswith, len, upper, lower, abs, bucket, round)` |
| wrong arity | `{fname}() takes {n} argument(s)` |
| round arity | `round() takes a number and an optional digit count` |
| round digits not an int literal | `round() digits must be a whole number, like round(x, 2)` |
| unknown column | `no column '{name}'` |

### 2.3 Static kinds (type checking at compile time)

Every node has a kind: **number**, **text** (string literal or text function
result), **condition** (boolean), **column** (raw cell, may be number or text at
run time). Kind names in messages are those words (`a number`, `a text`, …:
messages print `a {kind}`).

| Operator | Rule / error |
|---|---|
| `+ - * /` | both sides number or column, else `'{op}' needs numbers, got a {kind}` |
| unary `-` | `'-' needs a number, got a {kind}` |
| `== != < <= > >=` | neither side may be a condition: `'{op}' cannot compare a condition; use && and \|\|`. Number vs text (static) → `'{op}' compares a number with text; quote both sides or neither (a quoted value is compared as text)`. Ordering op (`< <= > >=`) between a column and a **string literal that looks numeric** → `'{lit}' is quoted, so '{op}' would compare it as text (where '1000' sorts before '{lit}'); remove the quotes to compare it as a number` |
| `=~ !~` | right side must be a string literal: `'{op}' needs a quoted regex on the right`; left side text or column: `'{op}' needs text on the left, got a {kind}`; regex compile error: `invalid regex '{p}': {e}` (Python `re` error text) |
| `&& \|\|` | both sides condition: `'{op}' joins conditions, got a {kind}; compare it with something first` |
| `!` | `'!' needs a condition, got a {kind}` |
| text fns | args text/column: `{name}() needs text, got a {kind}` |
| `abs`, `round` | `{name}() needs a number, got a {kind}` |
| `bucket` | 1st arg column: `{name}() needs a column of timestamps, got a {kind}`; 2nd a string literal: `{name}() needs its bucket size in quotes, like {name}(time, '5m')`; bad size: `{name}(): {WindowError}` |

`compile_condition` additionally requires the top kind to be condition:
`a filter needs a condition, but this is a {kind}; compare it with something, e.g. latency > 500`.

### 2.4 Column resolution (`control.py:344-373`)

Names (bare or backticked) resolve via the view's resolver:
1. exact name match wins;
2. else case-insensitive match (first in sorted order);
3. resolved to `count` or the `_source` metadata column →
   `'{found}' is added by nless and cannot be used in an expression`;
4. resolved to an aggregate column →
   `'{found}' is worked out per group, after the rows have been filtered, and cannot be used in an expression`;
5. `_arrival` is allowed.
Not found → `no column '{name}'`. Without a resolver (unit tests), exact match
only. Dotted names like `user.name` are single names (JSON-flattened columns).

### 2.5 Runtime semantics

Values: `Decimal` (number), `str`, `bool`, or `None` (unknown).

**Numbers**: arithmetic uses decimal context precision 34; `+ - * /`; any
`ArithmeticError` (e.g. division by zero) → None. Any None operand → None.
`to_number(v)`: Decimal passes through; a string is stripped and converted only if
it "looks numeric": first char in `0123456789+-.` and matches
`^[+-]?(?:(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?|[1-9][0-9]{0,2}(?:,[0-9]{3})+(?:\.[0-9]+)?)$`
→ `Decimal(text with commas removed)`; otherwise None.

* Numbers: `5`, ` 5 `, `+5`, `-5`, `5.`, `.5`, `5e2`, `0005`, `1,234.50`.
* Not numbers: `1,2`, `12,34`, `0,123`, `$5`, `12%`, `5ms`, `nan`, `inf`, `0x1f`.

**Comparison** (`== != < <= > >=`), evaluated on the run-time values:

1. Either side None → None.
2. Either side is a string literal (static text) → compare as text (Python `str`
   comparison: code-point order, case-sensitive). `zip == '01234'` is text.
3. Either side a number literal/number expression (and no text) → numeric: the
   other side via `to_number`; if not a number: `==` → False, `!=` → True,
   ordering → None. (`txt == 5` False, `txt != 5` True, `txt > 5` None.)
   `zip == 1234` with cell `01234` → True (numeric).
4. Column vs column: both numeric → numeric; else for `==`/`!=` or when neither is
   numeric → text; else (one numeric, one not, ordering op) → None.
   `start < end` with text cells compares as text.

**Regex** `=~` / `!~`: Python `re.search` with IGNORECASE; left None → None;
`!~` is the negation.

**Logic**: Kleene three-valued, short-circuit: `false && x` = false, `true || x` =
true, otherwise any None → None; `!None` = None.

**Functions** (names case-insensitive):

| Function | Args | Result |
|---|---|---|
| `contains(a, b)` | text, text | `b in a` (case-sensitive) |
| `startswith(a, b)` / `endswith(a, b)` | text, text | bool |
| `len(a)` | text | Decimal length (code points) |
| `upper(a)` / `lower(a)` | text | text |
| `abs(x)` | number | number |
| `round(x[, d])` | number, optional integer literal (may be negative) | `x.quantize(10^-d, ROUND_HALF_UP)`; default d=0 |
| `bucket(col, 'size')` | column, string literal | `bucket_start(cell, seconds)` text, None if not a timestamp |

Text functions return None if any argument is None. Arguments that are column cells
are used as their raw string.

**`format_value`** (rendering a computed column / `+w` source text): None → `""`;
True → `true`; False → `false`; Decimal: zero renders as its absolute value (no
`-0`), formatted with Python `format(d, "f")` (no exponent, keeps the Decimal's
exponent/trailing zeros); str as is.

A `where` row matches only when the result is exactly `True`; None and False
rows are dropped (None rows are counted as "could not be evaluated").

**Examples from `tests/test_expr.py`** (row: `latency=612`, `status=200`, `msg=Timeout [x]`, `a=0.1`, `b=0.2`,
`empty=""`, `txt=n/a`, `start=2026-01-02`, `end=2026-01-10`, `user.name=Bob`,
`my col=7`, `zip=01234`):

| Expression | Value / text |
|---|---|
| `2 + 3 * 4` | 14 |
| `- 2 - - 2` | 0 |
| `10 / 4` | 2.5 |
| `1e3 + 1` | 1001 |
| `` `my col` * 2 `` | 14 |
| `user.name == 'bob'` | False (case-sensitive; cell is `Bob`) |
| `msg =~ 'timeout'` | True (regex is case-insensitive) |
| `start < end` | True (text) |
| `zip == '01234'` / `zip == 1234` | True / True |
| `empty == ''` | True |
| `LATENCY > 500` (no resolver) | error, no column |
| `latency / 1000` | `0.612` |
| `100 / 10` | `10` |
| `round(1 / 3, 2)` | `0.33` |
| `round(2.5)` / `round(-2.5)` | `3` / `-3` |
| `round(1234, -2)` | `1200` |
| `0 - a * 0` (a=`0.1`) | `0.0` (never `-0.0`) |
| a condition | `true` / `false` |
| `txt > 5` | `""` (None) |
| `upper(txt)` | `N/A` (txt=`n/a`) |
| cell `1,234.50` `* 2` | `2469.00` |
| `upper(level)` on `[warn]` | `[WARN]` |


### 2.6 Column filters, exclude, any-column filter (`app_filters.py`)

Prompts (all `AutocompleteInput`, history per id):

| Key | Prompt id | Placeholder | Provider |
|---|---|---|---|
| `f` | `filter_input` | `Type filter text for column: {label} and press enter` | `ColumnValueSuggestionProvider` over that column's current values |
| `\|` | `filter_input_any` | `Type filter text to match across all columns` | history |
| `e` | `exclude_filter_input` | `Type exclude filter text for column: {label} and press enter` | column values |
| `F` / `E` | — | filter / exclude by the cell under the cursor using `^{re.escape(cell)}$` | — |
| `&` | — | convert the active search to an any-column filter: buffer `+f:any={pattern}`; none → warning `No active search to convert to filter` | — |

`{label}` is the column's display label. No column under cursor →
`No column selected for filtering`; cell unreadable → `Cannot get cell value.`

`_perform_filter(value, column_name|None, exclude=False)`:
1. Column is `count` or an aggregate column → error
   `Cannot filter on '{c}': it is worked out per group, after the rows are filtered. Sort by it instead.`
2. Empty value → **clear all filters** in a new buffer named `-f:{...}`/`-f`.
3. Compile `value` as a Python regex with IGNORECASE; error → `Invalid regex pattern`.
4. If the column is part of the unique (group) key, remove it from the key and
   notify `Removed unique column: {col}, to allow filtering.`
5. New buffer named `+f:{col}={value}` (exclude: `!f:{col}={value}`); any column:
   `+f:any={value}` / `!f:any={value}`.

Matching (`dataprocessing.py:754-800`): column filter = `pattern.search(cell)`
(unanchored, case-insensitive); a row lacking the column is rejected. Any-column
filter = search over every cell except hidden metadata columns and `count`.
Exclude inverts. All filters (column, any, exclude, where) are ANDed.

### 2.7 Search (`buffer_search.py`)

* `/` prompt: id `search_input`, placeholder `Type search term and press Enter`.
* Term compiled with IGNORECASE; invalid → `Invalid regex pattern`. Empty term
  clears the search.
* Matches: list of `(row, col)` for every displayed cell in columns at index ≥
  the number of pinned (fixed) columns where `pattern.search(cell)` succeeds, in
  row-major order. After the table rebuild, the cursor jumps to the first match
  (navigate forward from index -1).
* `n` / `p`: next / previous, wrapping modulo the match count. None →
  warning `No search results.`
* Highlight: every non-empty `finditer` span within cells, styled
  `{search_match_fg} on {search_match_bg}` from the theme.
* `*`: search for `re.escape(cell under cursor)`.

### 2.8 Column visibility filter (`app.py`, `_apply_column_filter`)

Input `all` (case as typed, compared to `"all"`) un-hides all columns. Otherwise
split on `|`; each part is an IGNORECASE regex searched in column names. Matched
columns are shown, ordered after pinned columns by the index of the first
pattern that matched; unmatched non-metadata, non-pinned columns are hidden.
If that would hide everything: `At least one column must be visible.` and all
columns are un-hidden. Regex errors are not caught (a port should report
`Invalid regex pattern`).

---

## 3. Text input, autocomplete, suggestions, history

### 3.1 `AutocompleteInput` widget (`autocomplete.py`)

State: `prefix` (e.g. `":"`), `provider`, `history: list[str]`,
`history_index`, dropdown with `items`, `highlight` (−1 = none), flag
`_tab_cycling`.

| Event | Behavior |
|---|---|
| mount | Show the dropdown with `provider.get_suggestions("")`, highlight −1 (hidden if empty). `history_index = len(history)`. |
| value changed | If `_tab_cycling` is set, clear it and do nothing. Else recompute `get_suggestions(value without prefix)`; show if non-empty (highlight −1), hide if empty. |
| Enter | If the dropdown is visible and highlight ≥ 0: value = prefix + item, hide. Then if the value without prefix is non-empty: remove any equal entry from history and append it (move to end; also emits add/remove for persistence). Post Submitted(value without prefix). |
| Backspace | Ignored when `len(value) <= len(prefix)`. |
| Down (dropdown visible) | highlight + 1; past last → −1. |
| Up (dropdown visible) | −1 → last; >0 → −1 step; 0 → −1. |
| Tab (visible) | highlight + 1, wrapping to 0; preview: value = prefix + item (sets `_tab_cycling` so suggestions are not recomputed); cursor to end. |
| Shift+Tab (visible) | highlight ≤ 0 → last; else −1 step; preview as Tab. |
| Escape (visible) | Hide the dropdown, stop the event. |
| Up (hidden) | `history_index = max(-1, history_index - 1)`; value = prefix + `history[i]`, or prefix only when −1. |
| Down (hidden) | `history_index = min(len, history_index + 1)`; value = prefix + `history[i]`, or prefix only at `len`. |
| Escape (hidden) | Not consumed: the app removes the prompt (cancel). Special: `regex_wizard_name_input`, `column_naming_input` reset their wizard state; `save_log_format_input` applies the pending pattern without saving. |
| Mouse hover / click | Hover highlights; click accepts the item and submits. |

Dropdown rendering: up to 10 rows high; each item `"{item}  — {desc}"` where desc
(from `provider.get_description(item)`, if any) is in a muted color; the
highlighted row is reverse video.

### 3.2 Generic providers (`suggestions.py`)

| Provider | Empty input | Non-empty input | Cap |
|---|---|---|---|
| `HistorySuggestionProvider(history)` | history reversed (most recent first) | case-insensitive prefix matches, then substring matches, each in **history order** (oldest first) | none |
| `StaticSuggestionProvider(options, history)` | history items (deduped most-recent-first, excluding those in options) then options | same list filtered: prefix matches then substring matches (case-insensitive) | 20 |
| `ColumnValueSuggestionProvider(values)` | first 20 values | prefix then substring (case-insensitive) | 20 |
| `PipeSeparatedSuggestionProvider(options)` | all options | match the part after the last `\|`; prefix + options not already selected (case-insensitive), prefix matches then substring | 20 |
| `FilePathSuggestionProvider` | sorted entries of cwd | ends with `/` → list that dir; else entries of the parent dir whose names start with the basename (case-insensitive). Directories get a trailing `/`. Nonexistent dir → `[]`. Paths returned as typed dir + name. | 20 |
| `ShellCommandSuggestionProvider(history)` | `[]` | no space yet → PATH executables (scanned on a background thread) starting with the input; after a space → history provider on the full value | 20 |

Tested examples: history `["foo","bar"]`, `""` → `["bar","foo"]`;
`["apple","banana","apricot"]`, `ap` → `["apple","apricot"]`;
`["search foo","foo search","foobar"]`, `foo` → `["foo search","foobar","search foo"]`;
`["Hello","HELLO","hello"]`, `hel` → all three in order. Static
`["csv","tsv","raw"]`, history `["tsv","raw"]`, `""` → `["csv","tsv","raw"]`;
history `["a","b","a","c"]` dedups to `["c","a","b"]`; `sv` → `["csv","tsv"]`.

### 3.3 `ColumnDelimiterSuggestionProvider` / `TimeWindowSuggestionProvider`

Column delimiter prompt suggests detected splits for the current column with
descriptions `JSON keys: ...`, `key=value: ...`, `{n} parts: ...` (literal
candidates `| ; , : . \t`), plus static `,`, `\t`, `space`, `space+`, `|`, `;`,
`:`, `raw`. Time-window prompt suggests window formats, durations, and timezone
names with descriptions. (Summarized; see `suggestions.py` for exact lists.)

### 3.4 `ExModeSuggestionProvider` (`suggestions.py:527-851`)

`COMMANDS` (this order): `sort, filter, f, exclude, e, where, let, agg, bucket,
s/, type, clear, cols, w, write, recipe, o, open, q, q!, delim, delimiter,
set theme, set keymap, mark, marks, delmark, delmarks!, help`.

Descriptions (shown in dropdown):

| Item | Description |
|---|---|
| sort | `sort by column` |
| filter | `filter column by pattern` |
| f | `filter (short alias)` |
| exclude | `exclude matches from column` |
| e | `exclude (short alias)` |
| where | `filter by condition (e.g. :where latency > 500 && status != 200)` |
| let | `add a computed column (e.g. :let secs = latency / 1000)` |
| agg | `add per-group aggregates (e.g. :agg sum(amount), avg(amount))` |
| bucket | `group into time buckets (e.g. :bucket time 5m)` |
| recipe | `export this view as a recipe for nless --replay` |
| s/ | `substitute in column(s)` |
| type | `set column type (numeric/date/string/auto)` |
| clear | `reset sort, search, and columns` |
| cols | `show/hide columns` |
| w, write | `write buffer to file` |
| o, open | `open file in new group` |
| q | `close buffer or quit` |
| q! | `pipe to stdout and exit` |
| delim, delimiter | `change delimiter` |
| set theme | `switch theme` |
| set keymap | `switch keymap` |
| mark | `set mark at current row (e.g. :mark a)` |
| marks | `list all marks in current buffer` |
| delmark | `delete mark(s) (e.g. :delmark a or :delmark abc)` |
| delmarks! | `delete all marks` |
| help | `show help screen` |

Algorithm on input `value` (without `:`). "cols" = names of **visible** columns of
the current buffer; `Q(c)` = `"c"` if `c` contains a space, else `c`. Results
capped at 20 unless noted.

1. Empty/whitespace → all COMMANDS (no cap).
2. `parts = value.split(None,1)`, `cmd = parts[0].lower()`. If one part and value
   does not end with a space → COMMANDS that start with `value.lower()`.
3. `args = parts[1]` or `""`. By `cmd`:

| cmd | Suggestions |
|---|---|
| `type` | If the first arg word equals a column (case-insensitive) and there is more text or a trailing space: `type {Q(col)} {t}` for t in `numeric, date, string, auto` starting with the typed type. Else `type {Q(c)}` for columns starting with args (all if empty). |
| `sort` | Same shape with directions `asc`, `desc`. |
| `bucket` | Columns excluding names containing `(` and `count`, plus `_arrival` appended if absent. After a matched column + space: sizes `1s, 10s, 1m, 5m, 15m, 1h, 1d` filtered by prefix → `bucket {Q(col)} {size}`. |
| `filter`, `f`, `exclude`, `e` | While typing the first word: `{cmd} {Q(c)}` for matching columns. After it: sorted distinct non-empty stripped values of that column (case-insensitive name lookup, all columns incl. hidden) from the displayed rows, filtered by case-insensitive prefix → `{cmd} {Q(col)} {v}`. |
| `agg`, `aggregate` | Look at the text after the last comma (`last`, left-stripped); `head` = value before it. `last` ends with `)` → `[]`. No `(` → `{head}{fn}(` for `sum, avg, min, max, distinct` starting with `last.lower()` (no cap). Else `{head}{fn}({c})` for columns (no `(`, not `count`) starting with the partial. |
| `where`, `let`, `add-column`, `addcol` | `partial` = trailing `[A-Za-z_][A-Za-z0-9_.]*` of args (may be empty). For non-`where`, no `=` in args → `[]`. If partial empty and args non-empty and args doesn't end in space or `(` → `[]`. Else `head + name` for columns starting with partial; names not matching the identifier regex are wrapped in backticks. |
| `cols`, `columns` | Empty args → `{cmd} all` + `{cmd} {c}`. Else pipe-separated provider over columns, each prefixed `{cmd} `. |
| `set` | Typing the subcommand → `set theme`, `set keymap` filtered by prefix. `theme` → `set theme {n}` over sorted theme names (case-insensitive prefix); `keymap` likewise. Other → `[]`. |
| `w`, `write`, `o`, `open` | `FilePathSuggestionProvider(args)` — **returned without the command prefix** (quirk; see below). |
| `delim`, `delimiter` | Empty → `\t , \| space raw json`. Else those plus `space+` filtered by case-sensitive `startswith(args)` — also **without the command prefix**. |
| anything else | `[]` (no history fallback despite the docstring). |

Tested: `sort ` includes `sort timestamp`, `sort level`, `sort message`, excludes
hidden `sort secret`; `sort ti` → `sort timestamp` only; multi-word column →
`sort "multi word col"`; `cols ` includes `cols all`; `foobar ` → `[]`;
`where la` → `["where latency"]`;
`where latency > 5 && re` → ``["where latency > 5 && `response time`"]``;
`let secs` → `[]`; `let secs = h` → `["let secs = host"]`; `wh` includes `where`;
`agg ` → `["agg sum(","agg avg(","agg min(","agg max(","agg distinct("]`;
`agg m` → `["agg min(","agg max("]`; `agg sum(` → `["agg sum(dept)","agg sum(amount)"]`;
`agg sum(a` → `["agg sum(amount)"]`; `agg sum(amount), d` →
`["agg sum(amount), distinct("]`; `agg sum(amount)` → `[]`.
`get_description("sort") == "sort by column"`.

**Quirks** to decide on in the port: accepting a `w`/`o`/`delim` suggestion
replaces the whole value with `:` + the bare path/delimiter, dropping the command
(the Python likely has this bug). Sort/type suggestions match only the first
word, so a quoted multi-word column does not progress to direction suggestions.

### 3.5 Fuzzy matching (§1.2, §1.5)

Python `difflib.get_close_matches(word, candidates, n=2, cutoff=0.6)`:
score = Ratcliff/Obershelp `SequenceMatcher(None, candidate, word).ratio()` =
2·M/T (M = matched chars from recursively finding the longest common block, T =
total length), candidates with score ≥ 0.6, best 2 by `(score, candidate)` descending
(ties broken by the larger string). Python's autojunk heuristic only applies to
sequences ≥ 200 chars, irrelevant here.

### 3.6 History persistence (`app.py`, `config.py`)

* File: `~/.config/nless/history.json`, a JSON array of objects
  `{"id": "<prompt id>", "val": "<entry>"}` in chronological order across all
  prompts.
* Loaded at app mount; missing, empty or invalid JSON → `[]` (and the file is
  created). Written once on exit with `json.dump` (no pretty-printing). **No size
  limit or truncation.**
* Each prompt gets `history = [e.val for e in all if e.id == prompt_id]`. When an
  entry is submitted, an equal existing entry for that id is removed and the new
  one appended (move-to-end dedupe).
* Prompts created with `save_history=False` (no persistence): `save_log_format_input`,
  `caption_input`, `column_naming_input`.

### 3.7 Default provider per prompt

`_create_prompt(placeholder, id, provider=None, save_history=True, prefix="")`:
if no provider: `FilePathSuggestionProvider` for `write_to_file_input` and
`open_file_input`, `ShellCommandSuggestionProvider(history)` for
`run_command_input`, else `HistorySuggestionProvider(history)`.

### 3.8 Prompt inventory

| Id | Opened by | Placeholder | Provider / notes |
|---|---|---|---|
| `exmode_input` | `:` | `Ex command (s/, sort, filter, where, let, w, q, help, ...)` | ExMode, prefix `:` |
| `search_input` | `/` | `Type search term and press Enter` | history |
| `filter_input` | `f` | `Type filter text for column: {label} and press enter` | column values |
| `filter_input_any` | `\|` | `Type filter text to match across all columns` | history |
| `exclude_filter_input` | `e` | `Type exclude filter text for column: {label} and press enter` | column values |
| `open_file_input` | `O`, `:o` | `Enter file path` | file paths; error `Error opening file: {e}` |
| `run_command_input` | `!` | `Type shell command (e.g. tail -f /var/log/syslog)` | shell |
| `write_to_file_input` | `W`, `:w` | `Type output file path (.csv, .tsv, .json, .txt)` | file paths; failure `Failed to write to file: {msg}`; `-` exits and pipes |
| `delimiter_input` | `D`, `:delim` | `Type delimiter character (e.g. ',', '\t', ' ', '\|') or 'raw' for no parsing` | Static (delimiter options) |
| `column_delimiter_input` | `d` | `Type column delimiter (e.g. , or \t or 'space' or 'raw')` | column delimiter provider |
| `column_filter_input` | `C`, `:cols` | `Type pipe delimited column names to show (e.g. col1\|col2) or 'all' to reset` | pipe-separated |
| `time_window_input` | `@` | `Enter time window — ...` | time window provider |
| `rename_buffer_input` | `r` | `Enter new buffer name` | history |
| `rename_group_input` | `R` | `Enter new group name` | history |
| `session_name_input` / `session_rename_input` | sessions | `Session name` / `New session name` | history |
| `view_name_input` / `view_rename_input` | views | `View name` / `New view name` | history |
| `save_log_format_input` | after a named-group regex delimiter | `Save as log format? Enter name (Esc to skip)` | no history |
| `caption_input` | demo | `Type caption and press Enter` | no history |
| `regex_wizard_name_input` | regex with unnamed groups | `Name for group {n} ({fragment}):` | wizard |
| `column_naming_input` | column split | — | no history |

Delimiter prompt handling (interactive): `raw`, `json`, `\t`, `space`, `space+`
are keywords (`\t` → tab, `space` → `" "`, `space+` → two spaces = space-aligned).
Anything else is compiled as a regex: unnamed groups → regex wizard asks a name
per group; named groups → applied directly if it equals a saved custom format,
else ask `save_log_format_input`; `re.error` → `Invalid regex: {e}`; a regex
without groups is treated as a literal/regex delimiter.

---

## 4. Substitute `:s`

### 4.1 Detection (`_is_substitution`, `app_exmode.py:84-89`)

True iff `len(text) >= 4`, `text[0] == "s"`, and `text[1]` is neither
alphanumeric nor whitespace. So any punctuation separator works (`/`, `|`, `#`, …).

| Input | Result |
|---|---|
| `s/foo/bar/` | True |
| `s|foo|bar|` | True |
| `sort col` | False |
| `set theme monokai` | False |
| `s foo` | False |
| `s/` | False (too short) |
| `f/a/b/` | False |

### 4.2 Parsing (`_parse_substitution`, `app_substitute.py`)

1. `sep = text[1]`. Scan from index 2 building parts: a backslash followed by
   `sep` contributes a literal `sep` (backslash dropped); any other backslash is
   kept as is (with the following char processed normally); an unescaped `sep`
   ends the current part. The final (possibly unterminated) part is kept.
2. Need ≥ 2 parts, else None. `pattern = parts[0]` must be non-empty, else None.
   `replacement = parts[1]` (may be empty). `flags = parts[2]` if present, else
   `""`. Parts beyond the third are ignored.
3. Flags: contains `g` → apply to all columns; contains `i` → IGNORECASE. Other
   characters are ignored. Order irrelevant (`gi` == `ig`).
4. Compile with Python `re`; error → None (→ `Invalid substitution...`).
5. Returns `(compiled_pattern, replacement, all_columns: bool)`.

| Input | pattern | repl | all cols | i |
|---|---|---|---|---|
| `s/foo/bar/` | `foo` | `bar` | no | no |
| `s/foo/bar/g` | `foo` | `bar` | yes | no |
| `s/(\d+)ms/\1/` | `(\d+)ms` | `\1` | no | no |
| `s\|foo\|bar\|` | `foo` | `bar` | no | no |
| `s/foo//` | `foo` | `` | no | no |
| `s/foo/bar` | `foo` | `bar` | no | no |
| `s/a\/b/c/` | `a/b` | `c` | no | no |
| `s/foo/bar/i` | `foo` | `bar` | no | yes |
| `s/foo/bar/gi`, `.../ig` | `foo` | `bar` | yes | yes |
| `s/` | None | | | |
| `x/foo/bar/` | None | | | |
| `s//bar/` | None (empty pattern) | | | |
| `s/[invalid/bar/` | None (regex error) | | | |

### 4.3 Applying (`apply_substitution`, `app_substitute.py`)

* Without `g`: the target is the column under the cursor; none →
  `No column selected`. New buffer name `s/{column name}`.
* With `g`: targets are all **visible, non-computed** columns; buffer name `s:*`.
* New buffer via copy; each target column gets `substitution = (pattern,
  replacement)` (replacing any earlier substitution on that column). Rebuild with
  reason SUBSTITUTION; done message `Substituted`.
* At line-split time (`delimiter.py:258-264`), after computed columns are merged,
  for each column with a substitution:
  `cells[idx] = pattern.sub(replacement, cells[idx], count=1)`.
  **Only the first match per cell is replaced** — `g` means "all columns", not
  "global within the cell". Replacement uses Python `re.sub` template syntax:
  `\1`…`\99`, `\g<name>`, `\g<0>`, standard escapes like `\n`; an invalid group
  reference raises at render time.
* Because it runs after computed columns, a `:let` column sees the
  **unsubstituted** values of earlier columns; filters/sorts operate on the
  substituted cells.

Examples (`tests/test_exmode.py`), row `100ms,200ms`:

| Substitution | Result |
|---|---|
| `(\d+)ms` → `\1` on column a | `["100", "200ms"]` |
| same on both columns | `["100", "200"]` |
| `(.*)` → `\1lol` on `hello` | `hellolol` (count=1: no second empty match) |
| `\s+` → `` on `hello   world` | `helloworld` |

### 4.4 Session restore quirk

Sessions store the pattern string and replacement; restoring recompiles **without**
the IGNORECASE flag (`session.py:489-492`), so a restored `/i` substitution
becomes case-sensitive. A port should persist flags.

---

## 5. Open questions / lower-confidence areas

* Exact delimiter-option list for the `D` prompt and the time-window and
  column-delimiter suggestion catalogues are summarized, not reproduced.
* Regex-wizard and column-naming flows are only outlined.
* Aggregate "left out" wording (`aggregates.py:344-370`) and the full "row
  accounting" notes are only referenced.
* Escape handling relies on Textual event bubbling (dropdown consumes Escape when
  visible; otherwise the app closes the prompt).
* Regex dialect: everything uses Python `re` (lookbehind, `(?P<name>)`, inline
  flags). A Rust port using `regex` will differ on backreferences/lookaround;
  `fancy-regex` is closer.
