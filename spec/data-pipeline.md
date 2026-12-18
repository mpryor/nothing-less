# nless data pipeline — semantics spec for the Rust port

Status: reference spec, derived from the Python source on branch `spike/polars`
(HEAD `b003078`). Every claim cites `file:line` under
`/home/matt/projects/nothing-less/nless/` unless it is prefixed `tests/`.
Where the behaviour was checked by running the Python code, the item says **(verified)**.

Correctness is the product's identity: nless is the tool people reach for when the
numbers cannot be wrong. The Rust port must give **the same rows, the same cells (byte
for byte), the same columns, the same counts and the same order** as Python for every
input. Where Python does something surprising, this spec describes it and flags it with
**QUIRK**. Where it looks like an outright bug, it is flagged **BUG** and listed again in
the appendix (§26) so the port can make a deliberate choice. The default for every QUIRK
is: **reproduce it**. The default for every BUG is: reproduce it behind a clear name, and
note it for a later fix, unless the coordinator decides otherwise.

The Polars columnar path (`columnar.py`, `buffer_columnar*.py`) is an optimisation of the
row path. It is meant to give identical output. This spec describes the row path as the
source of truth. §25.6 lists where the two may differ.

---

## Table of contents

0. Vocabulary and data model
1. Input and line framing
2. JSON pre-flattening of input
3. Delimiter inference
4. Space-aligned strategies (positions, max_fields)
5. Preamble and header detection
6. Log-format detection (regex delimiters)
7. Column model, first row, CLI name resolution
8. Line splitting (`split_line`, fast parse strategies, cleanup)
9. Computed columns (JSON/kv/regex/literal split, substitution, datetime display, expressions)
10. Expression language
11. Filters
12. Ingestion: streaming batches, rebuilds, raw_rows compaction, skipped lines, delimiter switching
13. Time window
14. Grouping (unique keys), counts, streaming placement
15. Aggregates
16. Column type inference and header labels
17. Sort keys and sorting (rebuild, insert, merge)
18. Time buckets
19. Datetime parsing and formatting
20. Arrival cell
21. Search and highlighting (StyledCell)
22. Output/export
23. Column statistics (status-bar aggregations)
24. Row accounting (reconciliation)
25. Python quirks the port must emulate
26. Known bugs (verified) — decide port-as-is or fix
27. Open questions

---

## 0. Vocabulary and data model

- **Line**: one input record as a `str` (Unicode code points). Lengths and indexes below
  are code-point counts, because Python `len()` counts code points (§25.3).
- **raw_rows**: the list of lines the buffer holds, the source for every rebuild.
  Parallel arrays in `StreamState` (`types.py:336-499`): `raw_rows[i]`,
  `arrival_timestamps[i]`, and (for merged buffers) `source_labels[i]`. Invariant: all
  of them have the same length (`types.py:485-499 assert_invariant`, tested in
  `tests/test_buffer.py`).
- **Column** (`types.py:303-333`) fields: `name`, `labels: set[str]`,
  `render_position`, `data_position`, `hidden`, `pinned`, `computed`, `delimiter`,
  `col_ref`, `col_ref_index` (default -1), `json_ref`, `kv_key`, `kv_separator`,
  `substitution: (Pattern, repl)|None`, `detected_type` (default AUTO),
  `type_override`, `datetime_fmt_hint`, `datetime_display_fmt`, `expr`, `aggregate`.
  `effective_type = type_override if type_override else detected_type` (`types.py:330-333`).
- **ColumnType** (`types.py:74-78`): AUTO, STRING, NUMERIC, DATETIME.
- **MetadataColumn** (`types.py:94-97`): `count`, `_arrival`, `_source`.
- **data_position**: the index of the cell in a parsed row ("data order").
  **render_position**: the display order. `displayed_rows` hold only visible columns,
  in render order (`buffer_columns.py:183-190 _align_cells_to_visible_columns`).
- Column lookups by name go through `cache.col_data_idx` / `cache.col_render_idx`,
  dicts keyed by name. On a duplicate name the **later column wins**
  (`buffer_columns.py:123-131`).
- **Filter** (`types.py:212-238`): `column: str|None` (None = any column),
  `pattern: re.Pattern|None`, `exclude: bool=False`, `expr: Expr|None`.
  `any_column` means `column is None and expr is None`.
- Errors: `RowLengthMismatchError` (`types.py:81`), `SortKeyMismatchError`
  (`types.py:85-91`).

Regex semantics throughout are Python `re` (§25.2). The Rust port must use a regex
engine with the same semantics (backtracking, `\d`/`\w`/`\s` Unicode-aware, `$` matching
before a trailing `\n`). `fancy-regex`, or `regex` plus targeted emulation, is needed. User-supplied
patterns (filters, search, delimiters, highlights) come from users who wrote them for
Python, so Python syntax must be accepted (`(?P<name>…)`, lookarounds, backreferences).

---

## 1. Input and line framing

### 1.1 Decoding
- stdin and files are opened in text mode with `errors="ignore"`: **invalid UTF-8 byte
  sequences are silently dropped** (not replaced with U+FFFD) (`input.py:306-327`, the
  `StdinLineStream.__init__` open calls).
- The BOM `"\ufeff"` (`input.py:54`) is stripped from the **very first line only**
  (`input.py:473-498 handle_input`).

### 1.2 Pipes and stdin (streaming)
Pipes are read with `newline=""`, so no newline translation. Then
`parse_streaming_line(line)` (`input.py:449-466`) splits the chunk into lines:
1. `"\r\n"` → `"\n"`, then a lone `"\r"` → `"\n"`.
2. A trailing `"\r"` at the end of a chunk is held back as leftover (it may be the first
   half of `"\r\n"`).
3. Lines are emitted **without** their terminator.
4. At EOF the leftover is emitted with `removesuffix("\r")`.

### 1.3 Files
- Files are read with `readlines()` and universal newlines. **QUIRK: lines KEEP their
  trailing `"\n"`.** In most paths the cell cleanup `.strip()` removes it (§8.2). It is
  visible in:
  - raw mode — but raw does `rstrip("\n\r")` (§8.1).
  - regex delimiters — the pattern sees `"…\n"`. `.match()` with `(?P<msg>.*)` stops
    before `\n`, so usually harmless. A pattern ending in `$` still matches, because `$`
    matches before a trailing newline.
  - `split_csv_row`, which strips first.
  - JSON `json.loads`, which accepts trailing whitespace.
  - The Rust port must either keep the `\n` (and emulate) or strip it at read time AND
    prove that no downstream output changes. **Recommendation: keep it**, to match regex
    and accounting behaviour exactly.
- Follow mode: a file is re-read via `readlines()` every 1 s (`input.py:342-447 run`).

### 1.4 Batching (affects arrival timestamps and when inference runs)
Constants (`input.py:23-48`):
- `FLUSH_INTERVAL_MS = 20`
- `MAX_BUFFER_HOLD_MS = 200` (JSON-like input)
- `FIRST_BATCH_LINES = 15`
- `FIRST_BATCH_MS = 500`
- `LINE_BATCH_MS = 50` (non-JSON hold)
- `MAX_BUFFER_SIZE = 16_000_000` characters
- `MAX_PENDING_LINES = 1_000_000`

Flush rules (`input.py:342-447`):
- **First batch**: flush when there are ≥ 15 pending lines (and, for JSON-like input, 20 ms
  of idle as well); or 500 ms have passed; or ≥ 16,000,000 characters are pending.
- **Later batches**: 20 ms idle, or the hold time (200 ms JSON-like, else 50 ms).

**Why it matters:** delimiter inference, header detection and log-format detection run
on the **first batch only** (§3, §5, §6). A port that batches differently can infer a
different delimiter on slow streams. For files and fully-buffered stdin, the first batch
is in practice the first ≥ 15 lines. The port should reproduce the "first batch ≥ 15
lines or 500 ms" rule.

### 1.5 `handle_input` JSON regrouping (`input.py:473-498`)
Applied when `delimiter == "json"`, or (no delimiter given and `_looks_like_json(lines)`):
1. If `json.loads(lines[0])` succeeds → pass the lines through unchanged (one JSON per line).
2. Else try `json.loads("".join(lines))`:
   - a list → emit `json.dumps(item)` for each item;
   - any other value → emit `json.dumps(value)`.
3. If that fails as well → pass the lines through unchanged.

`json.dumps` defaults: separators `", "` and `": "`, `ensure_ascii=True` (non-ASCII becomes
`\uXXXX`), keys in insertion order, floats via `repr` (§25.6).

`_looks_like_json` (`input.py:501-515`): take the first non-blank line after strip. True if
- it starts with `"["`, or
- it starts with `"{"` and `json.loads(line.rstrip(","))` succeeds.

### 1.6 Shell commands and merged streams
- `ShellCommandLineStream` (`input.py:209-245`) runs a command and reads its stdout like a pipe.
- `MergedLineStream` (`input.py:247-300`) concatenates children **child by child** (all
  of child 1, then all of child 2). It does not interleave.
- `init_as_merged` (`buffer.py:557-598`) builds a merged buffer from two buffers:
  - columns = buf1's columns + a `_source` column;
  - rows from both buffers are sorted **stably by arrival timestamp**.

---

## 2. JSON pre-flattening (`delimiter.py:280-320 flatten_json_lines`)

Run during inference (§3.4). Input: the sample lines.
1. Find the first non-empty stripped line. Let `first = line.strip().rstrip(",")`.
2. If `first` starts with `"{"` and `json.loads(first)` succeeds → return the input
   **unchanged (same object)**. Identity matters: §3.4 uses `is not` to detect a change.
3. Else, only if the stripped first line is exactly `"{"` or `"["`:
   - `obj = json.loads("\n".join(lines))`;
   - dict → `[json.dumps(obj)]`; list → `[json.dumps(x) for x in obj]`;
   - parse failure → unchanged.
4. Otherwise → unchanged.

---

## 3. Delimiter inference (`delimiter.py:491-692 infer_delimiter`)

Input: sample lines. `_sample_lines(lines, max_total=15)` (`buffer_delimiter.py:18-28`)
takes the first 5, middle 5 and last 5 when there are more than 15 lines; otherwise all of them.

### 3.1 JSON check (first)
1. For each line: `s = line.strip()`. Skip if empty, or `s` is `"[]"`, `"["` or `"]"`.
2. A counted line must start with `"{"` and `json.loads(s.rstrip(","))` must give a dict.
3. If there is ≥ 1 counted line and all of them pass → return `"json"`.

### 3.2 Candidate scoring
Candidates in this order (the order breaks ties): `[",", "\t", "|", ";", " ", "  "]`.

Split function per candidate:
- `" "` → `split_aligned_row(line)` (whitespace split, §4.2);
- `"  "` → `split_aligned_row_preserve_single_spaces(line)` (§4.1);
- `","` → `split_csv_row(line)` (§8.3);
- otherwise → `line.split(delim)`.

For each non-empty line, with `parts = split(line)` and `n = len(parts)`:
1. If `n > 1`:
   - `score += n`
   - `+2` if every part is non-blank (`p.strip()` truthy)
   - `+1` if every `|len(p) − avg| < avg`, where `avg` = mean part length
   - for `"\t"` only: `+3` more if all parts are non-blank
   - record `n` in `counts`
2. Track whether the **first non-empty line** split (`n > 1`).

### 3.3 Consistency adjustments (only when there are ≥ 2 non-empty lines)
1. If the first line did not split but later lines did → score = 0.
2. If `len(counts) ≤ 0.5 × non_empty_lines` → score = 0.
3. If `len(counts) ≥ 2`:
   - `mode = max(set(counts), key=counts.count)`. **Tie → smallest count** (§25.1).
   - `agreement = counts.count(mode) / len(counts)`.
   - **Space adjustment** when `agreement < 0.8` and the delimiter is `" "` or `"  "` and `mode > 2`:
     - drop the first count if it is `< mode / 2` (a title line);
     - counts in `(mode, mode + 4]` are capped to `mode` (overflow of the last free-text field);
     - `n_below` = counts `< mode`;
     - accept if `n_below ≤ 1` and `(max − min)/mode ≤ 0.35` (on the adjusted counts) and the
       adjusted agreement `≥ 0.8`. Then `agreement` = the adjusted agreement.
   - If `agreement ≥ 0.8` → `score += 2 × len(counts)`, else score = 0.
   - For `"  "` the **raw** (unadjusted) agreement is remembered as `dbl_agreement`.
4. If both `" "` and `"  "` scores are > 0 and `dbl_agreement > single_agreement` → `" "` score = 0.

### 3.4 Position fallback for `" "`
When the `" "` score is 0, `dbl_agreement < 0.8` (or `"  "` was not scored), the first
non-empty line splits on `" "`, and there are ≥ 2 lines:
1. `positions = detect_column_positions(lines)` (§4.3); require `len(positions) > 2`.
2. Every line must split consistently under those positions (same count of non-empty fields).
3. The span `positions[-1]` must be `≥ 0.5 × max(len(line.rstrip()))`.
4. Then `" "` score = `len(positions) × len(lines) × 3`.

### 3.5 Choice
- If `max(score) ≤ 0` → `"raw"`.
- Else the highest score; ties go to the **earlier candidate** in the order.

### 3.6 Orchestration (`buffer_streaming.py:250-280 _infer_and_set_delimiter`)
1. `sample = _sample_lines(log_lines, 15)`; `delim.value = infer_delimiter(sample)`;
   `delim.inferred = True`.
2. For `" "`/`"  "`: `positions, max_fields = detect_space_splitting_strategy(lines, delim)`
   (§4.5) → stored in `delim.column_positions` / `delim.max_fields`.
3. `flat = flatten_json_lines(log_lines)`; if `flat is not log_lines` → delimiter =
   `"json"` and the lines are replaced by `flat`.
4. If the result is `"raw"` → `raw_mode = True`.

### 3.7 Examples (tests/test_delimiter.py, tests/test_streaming.py)
- A CSV with spaces inside the data still infers `","`, even from the header line alone
  (`tests/test_streaming.py`).
- The K8s events sample (aligned columns with single spaces inside values) infers `"  "`;
  grouping it by NAMESPACE gives counts `{payments:3, auth:2, argocd:1}`.
- `'Alice,30,"New York"'` → the cell `New York`.

---

## 4. Space-aligned strategies

### 4.1 `split_aligned_row_preserve_single_spaces(line, max_fields=0)` (`delimiter.py:326-345`)
`re.split(r" {2,}", line, maxsplit=max_fields−1 if max_fields>0 else 0)`, then drop empty
strings. Only spaces count — tabs are not separators here.

### 4.2 `split_aligned_row(line, max_fields=0)` (`delimiter.py:348-361`)
`line.split(None, max_fields−1)` when `max_fields > 0`, else `line.split()`; then drop empties.
`str.split()` splits on any Unicode whitespace (§25.2): `\t \n \v \f \r`, `\x1c-\x1f`,
`\x85`, `\xa0`, `\u1680`, `\u2000-\u200a`, `\u2028`, `\u2029`, `\u202f`, `\u205f`, `\u3000`.
The rest after maxsplit keeps its inner whitespace, with leading whitespace removed.

### 4.3 `detect_column_positions(lines, min_len?)` (`delimiter.py:364-395`)
1. `rs = [l.rstrip() for l in lines if l.strip()]`; `maxlen = max(len)`.
2. Keep lines with `len ≥ 0.5 × maxlen`. The column scan runs to `min(len)` of the kept lines.
3. Position 0 counts if any kept line has a non-space at column 0.
4. Column `c > 0` is a position if some kept line has a non-space at `c`, and **every** kept
   line has a space at `c − 1`.

### 4.4 `split_by_positions(line, positions)` (`delimiter.py:398-410`)
For `i` in positions: `start = p_i`, `end = p_{i+1}` (or end of line for the last);
cell = `line[start:end].strip()`, or `""` if `start ≥ len(line)`.

### 4.5 `detect_space_splitting_strategy(lines, delim)` (`delimiter.py:743-800`)
Returns `(positions, None)` only when ALL of these hold:
1. `detect_column_positions` gives > 2 positions;
2. `long_lines` = lines with `len ≥ 0.5 ×` the max raw length;
3. the normal split counts over long_lines are **inconsistent**;
4. the position split counts are consistent;
5. the header (first long line) split by positions has no empty field;
6. and either the header's normal split count **overflows** the consensus, or the counts
   are still inconsistent under maxsplit.

Otherwise it returns `(None, detect_space_max_fields(lines, delim))`.

### 4.6 `detect_space_max_fields` (`delimiter.py:695-740`)
1. `counts` = per-line split counts that are > 1; need ≥ 2 of them.
2. `consensus` = mode (tie → smallest); need `consensus > 2`.
3. `relevant` = counts `≥ 0.5 × consensus`.
4. If any relevant count `≠ consensus` (over- or underflow) → return `consensus`; else 0.

With `max_fields > 0`, `split_line` caps splits at `max_fields`. The last field takes the
rest of the line (free text with spaces).

---

## 5. Preamble and header detection

### 5.1 When it runs (`buffer_streaming.py:355-379 _skip_preamble`)
Only when all of these hold: the delimiter was **inferred**, the first row is **not yet
parsed**, and the delimiter is not raw/json/regex.
- If `column_positions` are set: `n = find_preamble_end(lines)` (§5.3);
- else: `n = find_header_index(lines, delim)` (§5.2).

The skipped lines `lines[:n]` are saved in `delim.preamble_lines` and removed from the
batch (they are restored when the delimiter is switched, §12.8). They never enter raw_rows.

### 5.2 `find_header_index(lines, delim)` (`delimiter.py:447-488`)
1. `nb` = the first 15 non-blank lines; `counts = [_field_count(l)]`.
   `_field_count` (`delimiter.py:433-444`) splits as in §3.2.
2. `consensus` = the mode of the counts that are > 1 (tie → smallest). If none → 0.
3. If the first non-blank line's count == consensus → 0.
4. For space delimiters, a first-line count of `consensus − 1` also → 0.
5. Else → the index (in the original list) of the first non-blank line whose count == consensus.

### 5.3 `find_preamble_end(lines)` (`delimiter.py:803-817`)
The number of leading non-blank lines shorter than `0.5 × max line length`.

---

## 6. Log-format detection

### 6.1 When (`buffer_streaming.py:502-650` step 2)
Once per buffer (`_log_format_checked`). Conditions: the delimiter was inferred, it is one
of `"raw"`, `"  "`, `","`, and no session restore is pending.

### 6.2 Algorithm (`buffer_streaming.py:282-353`)
1. `sample = _sample_lines(lines, 15)`.
2. `candidates = detect_log_formats(sample)` (`logformats.py:691-718`):
   - `non_empty` = sample lines with `line.strip()` (the lines themselves are **not** stripped);
   - formats = `load_custom_formats() + LOG_FORMATS`. Custom formats come first; each needs
     ≥ 1 named group; default priority 100 (`logformats.py:633-670`);
   - `ratio` = fraction of `pattern.match(line)` hits (anchored at the start only);
     keep it if `ratio ≥ 0.6`;
   - `score = ratio×100 + len(groupindex)×2 + priority`;
   - sort by score, descending (a stable sort keeps list order on ties).
3. `inferred = infer_log_pattern(sample)` (§6.3). If it exists and its match ratio over the
   non-empty sample is `≥ 0.8`: append `(inferred, ratio×100 + groups×2)` and re-sort.
4. If there are no candidates → do nothing.
5. `best = candidates[0]`. **Auto-apply** if `best.name != "Auto-detected"` or there is
   exactly one candidate:
   - `delim.value = best.pattern` (a compiled regex); `inferred = True`;
   - `delim.name = best.name` unless it was auto-detected; `raw_mode = False`.
   - Otherwise only a hint is shown, and the delimiter is unchanged.
6. The built-in `LOG_FORMATS` list (`logformats.py:22-222`, 19 entries) must be copied
   **verbatim, in order, with priorities**.

### 6.3 `infer_log_pattern(sample)` (`logformats.py:572-630`)
1. `ne = [l.strip() for l in sample if l.strip()]`; need ≥ 3.
2. `sep = _detect_separator(ne)` (`logformats.py:339-361`):
   - fewer than 2 lines → `" "`;
   - all lines contain `\t` → `"\t"`;
   - ≥ 80% of lines contain ≥ 3 `" - "` → `" - "`;
   - ≥ 80% contain ≥ 3 `" | "` → `" | "`;
   - else `" "`.
3. Tokenize (`logformats.py:364-434`):
   - space: a character walk; `[`…`]` (with depth) and `"…"` (only at depth 0) keep spaces
     inside; empty tokens are dropped;
   - other separators: the same walk, splitting on the separator string. The placeholder
     logic there is dead code.
4. `min_tokens = min(len(tokens))`; need ≥ 2.
5. Left to right over positions `< min_tokens`: `_classify_position` (`logformats.py:455-486`).
   Stop at the first `None`.
   - Vote using `_classify_token` (`logformats.py:266-336`, the order matters — port verbatim).
   - The best key = `max(votes, key=count)`; **tie → the first inserted**. Accept if `≥ 0.7`
     of the tokens.
   - Else, if all tokens have the same `_token_shape` (digit runs → `D`, letter runs → `L`,
     other characters kept, consecutive equal categories collapsed; `isdigit`/`isalpha` are
     Unicode-aware), and that shape is not `"L"`/`"D"` and has `len > 1` → `(r"\S+",
     f"field_{hash(shape) % 10000}")`. **QUIRK: Python's `str` hash is randomized per
     process, so the group name is nondeterministic between runs.** The Rust port may
     choose any deterministic name; tests do not depend on it. See §27.
6. If fewer than 2 classifications: try right to left (message at the start).
7. `_build_named_regex` (`logformats.py:489-569`):
   - merge an adjacent `date` + `time` into `timestamp` (joined by the escaped separator);
   - de-duplicate names that occur more than once → `name1`, `name2`, …;
   - bracket → `\[(?P<n>[^\]]+)\]`; quoted → `"(?P<n>[^"]*)"`;
   - kv → `key=(?P<n>\S+)`;
   - generic `\S+` with a non-space separator → `[^\t]+` or `(?:(?!sep).)+?`;
   - join with the separator. Message at the end: `+ (?:sep(?P<message>.*))?`;
     at the start: `(?P<message>.*?)sep + …`.
8. Compile it; validate that the match ratio over `ne` is `≥ 0.6`, else None.
   The name is `"Auto-detected"`, priority 0.

---

## 7. Column model, first row, CLI name resolution

### 7.1 `_parse_first_line_columns(first_line)` (`buffer_columns.py:88-121`)
- raw → `["log"]`.
- regex → `list(pattern.groupindex.keys())` — the named groups in pattern order.
  Unnamed groups get no column.
- json:
  - `json.loads(first_line)` is a dict → its keys (insertion order; a duplicate key keeps
    its first position, §25.5);
  - a non-empty list → `[0, 1, …]` (ints, stringified by `_make_columns`);
  - anything else or a decode error → `["value"]`.
- `" "`/`"  "` with `column_positions` → `split_by_positions`.
- `" "`/`"  "` with `max_fields` → the aligned split with max_fields, each name
  `.replace("\t","  ").strip()`.
- else → `split_line(first_line, delim, current_columns)` (§8). With no columns yet,
  max_fields is 0 for `" "`.

### 7.2 `_make_columns(names)` (`buffer_columns.py:30-52`)
- Stringify each name.
- For duplicates: the first `x` stays `x`; then `x_2`, `x_3`, … by count of `x`.
  **QUIRK:** this does not check against existing names, so `["x","x","x_2"]` →
  `["x","x_2","x_2"]`, and the name lookup then resolves `x_2` to the later column.
- `render_position = data_position = i`, visible, labels empty.

### 7.3 `_parse_first_row` (`buffer_streaming.py:381-441`)
1. `names = _parse_first_line_columns(lines[0])`; `columns = _make_columns(names)`.
2. `_ensure_arrival_column` (`buffer_columns.py:55-69`): append `_arrival`, hidden,
   computed, at the end.
3. For a merge source (`--merge`/multiple sources): `_ensure_source_column`. `_source` is
   shown, pinned, at render 0, and the other visible columns shift `+1` in render position.
4. The header line is **consumed** (removed from the data) unless the delimiter is
   raw, regex or json. For those, line 0 is data.
5. `_resolve_cli_column_names` (`buffer_streaming.py:447-485`). For each CLI-supplied
   column name, use `match_column_name(name, names)` (`dataprocessing.py:49-58`):
   - an exact match wins; else the single case-insensitive match (`str.lower`); else None
     (none, or ambiguous).
   - **Filter** (`-f col=regex`) with an unknown column: the filter stays with the name
     as given, and **passes no rows** (§11.1 — unknown column → False).
   - **Unique key** (`-u`) / **sort** (`-s`) with an unknown column: dropped, and a
     notification is shown.
   - Test (`tests/test_streaming.py`): columns `id,ID,Team,TEAM` with keys `{"ID","team"}`
     → `ID` resolves exactly; `team` is ambiguous → refused and reported.
   - Test: `-u namespace -f type=Normal -s Namespace=asc` on K8s data → rows
     `[["1","argocd"],["1","auth"],["2","payments"]]`.
6. `handle_mark_unique` for each key (§14.1). Then the CLI column filter
   `_apply_initial_column_filter` (`buffer_columns.py:192-213`):
   - `regexes = [re.compile(name.strip(), IGNORECASE) for name in spec.split("|")]`;
   - for each non-metadata, non-pinned column: the first regex that `search`es the name
     → visible, with `render_position = index of that regex`;
   - no match → hidden, `render_position = 99999` (`buffer_columns.py:20`).
   - So **several columns matching the same regex share a render position**; the stable
     sort by render_position then keeps data order among them.
7. Then the CLI time window (§13.3) and the CLI timestamp format (§19.5).

### 7.4 Merged sources, header repeat (`buffer_streaming.py:131-150 add_logs`)
For a merged stream, a batch whose first line `.strip()` equals the header line's
`.strip()` has that line dropped. This is the second file's header.

### 7.5 `trailing_columns` (`types.py:113-124`)
Where a new data column goes: `min(data_position)` over `_arrival`, `_source` and
aggregate columns. Those trailing columns move `+1`. With none → `len(columns)`.

---

## 8. Line splitting

### 8.1 `split_line(line, delimiter, columns)` (`delimiter.py:36-277`) — dispatch
1. `" "` or `"  "` with column positions → `split_by_positions`.
2. `" "` → `split_aligned_row(line, max_fields=count of non-computed columns)`.
   With no columns → 0 (no cap) (`delimiter.py:63-65`).
   Note: `delim.max_fields` (§4.6) is used only for the header (§7.1). For data rows the
   cap is always the column count. Column positions are passed in only by callers that
   have them (`choose_parse_strategy` passes `delim.column_positions`).
3. `"  "` → `split_aligned_row_preserve_single_spaces(line, max_fields=count of
   non-computed columns)` (0 when there are no columns) (`delimiter.py:66-68`).
   Non-computed excludes `count`, `_arrival`, `_source` and every derived column, so
   max_fields = the number of real data columns. The last field takes the rest of the
   line.
4. `","` → `split_csv_row(line)`.
5. `"raw"` → `[line.rstrip("\n\r").expandtabs()]` (tab stops every 8 columns, counted in
   code points from the start of the line, resetting after `\n`/`\r`). **No cleanup step.**
   Example: raw `"x\ty"` → `["x       y"]` **(verified)**.
6. `"json"` → `[...json.loads(line).values()]`:
   - each value: a dict or list → `json.dumps(v)` (`", "`/`": "` separators, ensure_ascii);
   - otherwise `str(v)`: `None` → `"None"`, `True` → `"True"`, `1.50` → `"1.5"`,
     `1e2` → `"100.0"`, big ints exact, `NaN` → `"nan"`, `Infinity` → `"inf"`,
     `1e400` → `"inf"` **(verified)**;
   - **BUG/QUIRK:** a non-dict top-level value (`[1,2]`, `42`, `"s"`, `null`) raises
     `AttributeError`, which the buffer parse paths do **not** catch (§12.5, §26.3);
   - a decode error raises `JSONDecodeError` (caught → skipped line).
7. A compiled regex → `m = pattern.match(line)`. `m` None → `[]` (zero cells; rejected
   as a count mismatch later). Else `[g if g is not None else "" for g in m.groups()]`
   — **all** groups, including unnamed ones.
   **Check:** the column count is named groups only, so a pattern with unnamed capturing
   groups gives a cell-count mismatch for every line (§27).
8. Anything else (a literal string such as `"\t"`, `"|"`, `";"`, multi-character) →
   `line.split(delimiter)`.

### 8.2 Cleanup (all except raw)
Every cell: `cell.replace("\t", "  ").strip()` (Unicode whitespace strip).
Example: `"  a\tb  ,c "` with `","` → `["a  b", "c"]` **(verified)**.
Then computed columns (§9) if any.

### 8.3 `split_csv_row(line)` (`delimiter.py:413-430`)
1. `s = line.strip()`.
2. If there is no `'"'` in `s` → `s.split(",")`.
3. Else `next(csv.reader(io.StringIO(s)))` with the default dialect: `,`, quotechar `"`,
   doublequote, non-strict, `skipinitialspace=False`.
4. On `csv.Error` or `StopIteration` → `s.split(",")`.
   - `csv.Error` covers a field larger than `csv.field_size_limit()` = 131072 characters.
     **(verified)**: a 200k-character quoted field → `['a', '"xxx…', 'b']` (a raw split).

Non-strict csv semantics to emulate exactly (§25.4):
- `a,"b"c,d` → `[a, bc, d]`
- `a,b"c",d` → `[a, b"c", d]`
- `"a"b,c` → `[ab, c]`
- `"a""b"` → `a"b`
- `a, "b",c` → `[a, ' "b"', c]` — the quote is literal because it is not at the field
  start; the later strip gives `"b"`
- `"x",` → `[x, ""]`
- an unterminated `"a,b` → `['a,b']`
- NUL is allowed
- a `\n` inside quotes cannot occur, because lines are already split

### 8.4 Fast parse strategies (`dataprocessing.py:840-889 choose_parse_strategy`)
Used by the streaming and rebuild parse loops when **no computed columns exist**
(`_has_nested_delimiters` false, `buffer_columns.py:132-140`). Python treats each as
equivalent to `split_line`, except where noted:
- `","`:
  1. `s = line.strip()`;
  2. if `'"'` in `s` → `next(csv.reader([s]))` **with NO fallback**: a `csv.Error` (oversized
     field) propagates → **line skipped**. This differs from `split_csv_row`, which falls
     back to a raw split. **QUIRK**: which path a line takes decides whether a >128 KiB
     quoted field is a skipped line or a mis-split row (§26.4);
  3. else `s.split(",")`.
- `"\t"` → `line.split("\t")`.
- other `str` delimiters (not `" "`, `"  "`, raw, json) → `line.split(delim)`.
- raw → `[line.rstrip("\n\r").expandtabs()]`.
- otherwise → `split_line`.

Fast-path cleanup per cell:
- delimiter not `"\t"` and the cell has a tab → `cell.replace("\t","  ").strip()`;
- otherwise `cell.strip()` (for `"\t"`, no cell can contain a tab).

The result equals §8.2.

---

## 9. Computed columns (`delimiter.py:36-277`, the second half of `split_line`)

`has_computed` = any column with `delimiter`, `json_ref`, `col_ref`, `substitution`,
`datetime_display_fmt` or `expr` (`buffer_columns.py:132-140`). When true, after the base
split and cleanup:

### 9.1 Setup
1. `cols = sorted(columns, key=data_position)`.
2. `count_metadata` = the number of columns that are **pinned** and whose name is a
   metadata name (`count`, `_arrival`, `_source`). The intent is "the leading count
   column". **BUG (verified, §26.5):** in merge mode `_source` is pinned (§7.3) but sits
   at the END of the data order. It is still counted, so every index is off by one and
   computed columns read the wrong source cell and land in the wrong place. Rows keep
   the right length, so they are **silently wrong**, not dropped.
3. For each computed column, `pos = data_position − count_metadata`. This is its index in
   the base row (which has no count cell yet).
4. `computed_values: dict[name, str]` is seeded with `_arrival` → the arrival cell when
   given.

### 9.2 Per computed column (in data_position order)
- **expr** (`col.expr`): `get(name)` returns `computed_values[name]` if present; else the
  **first** column with that name. If that column is computed, or its index is out of
  range of the base cells → `None`. The value is `expr.text(get)` (§10.6).
- **json** (`col.delimiter == "json"`, `json_ref = "col.k1.k2…"`):
  1. `parts = json_ref.split(".")`; the ref column = `parts[0]`; keys = `parts[1:]`.
  2. `ref = _find_ref_column_cell(parts[0])` (§9.4). Missing → `continue` (**no cell**).
  3. `v = json.loads(ref)`; for each key: a dict → `v.get(k, "")`; a list → `v[int(k)]`,
     with `ValueError`/`IndexError` → `""`; any other type → `""`.
  4. `JSONDecodeError` → `""`.
  5. Output: `json.dumps(v)` if a dict or list, else `str(v)` (so `None` → `"None"`,
     `True` → `"True"`).
  6. **BUG (verified):** JSON keys that contain `"."` break the ref: `json_ref "a.b.x"`
     looks up column `"a"`, finds none → no cell → a short row → the row is dropped as a
     mismatch. Verified output `['{"x": 1}','2']` (2 cells for 3 columns) (§26.2).
- **kv** (`col.delimiter == "kv"`, `kv_key`):
  1. `pairs = dict(re.findall(r'(\w[\w.-]*)=([^,|;\s]+|"[^"]*"|\'[^\']*\')', ref))`. On a
     duplicate key the **last wins**.
  2. Value = `pairs.get(kv_key, "")`. If it starts and ends with the same quote
     (`"` or `'`) and `len ≥ 2` → strip one quote from each end.
- **regex** (`col.delimiter` is a Pattern):
  - `m = pattern.match(ref)`;
  - `groups = m.groups()` (a 0-based tuple of ALL capture groups, so
    `col_ref_index` = group number − 1);
  - value = `groups[col_ref_index]` if `m` and `col_ref_index < len(groups)` and that
    group is truthy (not None, not `""`), with `.replace("\t","  ")` (no strip); else `""`
    (a non-match gives an empty cell, NOT a missing cell);
  - **QUIRK:** `col_ref_index = -1` (the default) passes the `<` check and wraps to the
    last group.
- **kv with an empty `kv_key`** falls through to the literal-split branch with delimiter
  `"kv"` (a literal split on the two characters `kv`). An edge case; reproduce it.
- **literal split** (any other `col.delimiter`):
  - `parts = split_line(ref, col.delimiter, [])`, which **includes the cleanup**, then
    each `.replace("\t","  ")`;
  - value = `parts[col_ref_index]` if in range, else `""`.
- Each value is stored in `computed_values[col.name]` and in a `(pos, value)` list.

### 9.3 Merge (`delimiter.py:243-256`)
1. Sort the computed `(pos, value)` pairs by pos.
2. `base_idx = 0`. For each `(insert_pos, value)`: append base cells while
   `base_idx < insert_pos and base_idx < len(base)`, then append `value`. The sort is
   stable, so equal positions keep column order.
3. Append the remaining base cells.

Because computed columns sit at the end in practice (`trailing_columns`), this places them
right. **QUIRK:** with positions out of step (e.g. a pos greater than the number of base
cells) the merge simply appends.

### 9.4 Post-processing (every column, in data order, after the merge)
For every column, with `idx = data_position − count_metadata`, only if
`0 ≤ idx < len(cells)` (`delimiter.py:258-276`):
- `substitution (pat, repl)`: `cells[idx] = pat.sub(repl, cells[idx], count=1)` —
  Python replacement syntax (`\1`, `\g<name>`). All substitutions run first, in data
  order.
- Then every `datetime_display_fmt`: `cells[idx] = format_datetime_value(cells[idx],
  col.datetime_fmt_hint, fmt)` (§19.4).
- The arrival and source cells are appended after `split_line` returns, so a
  substitution or format on `_arrival` has no effect (its idx is out of range).

### 9.5 `_find_ref_column_cell(name)` (`delimiter.py:10-33`)
1. If `name in computed_values` → that value.
2. Else the first column with `col.name == name`; `idx = data_position − count_metadata`.
   If `idx < len(base_cells)` → `base_cells[idx]`. **QUIRK: a negative idx wraps**
   (Python indexing).
3. Else None.

### 9.6 BUG: column named `""` (verified, §26.1)
The computed-column loop iterates over **every** column, not only computed ones
(`delimiter.py:128-241`). A plain column (no expr, no delimiter) falls to the final
"literal split" branch: `ref = _find_ref_column_cell(col.col_ref)`, where `col.col_ref`
is `""`. Normally no column is named `""`, so ref is None → `continue` (no cell). But a
CSV header like `,a,b` gives a column named `""`. Then every plain column (including
`_arrival`/`count`) resolves its ref to the `""` column. That ref is split with
`split_line(ref, None, [])` (a whitespace split), and `parts[col_ref_index]` — the default `-1`, i.e. the LAST part — is inserted as an extra
cell at that column's position. Verified with base `"x y,1-2,2"`, columns `["","a","b"]`
plus a split column `a-1`: `['y','x y','y','1-2','y','2','y']` → a cell-count mismatch →
**every row dropped** when any computed column exists. The Rust port must restrict the
loop to computed columns (fix) or reproduce this (port-as-is); see §26.1.

### 9.7 How computed columns are created (`app_columns.py`) — naming rules
- JSON header extraction (`app_columns.py:40-108`):
  - name = `f"{col}.{key}"`; `json_ref = name`; `delimiter="json"`; computed;
  - the position comes from `trailing_columns` (§7.5).
- Column split (`app_columns.py:255-430`). Delimiter input translation: `"\\t"` → tab,
  `"space"` → `" "`, `"space+"` → `"  "`.
  - json → one column per key of the first value: `"col.key"`;
  - kv → needs ≥ 2 matches in the sample; separator detected from
    `[" | ", ", ", "; ", " "]`; columns named by key;
  - a regex with groups → one column per **named** group, with `col_ref_index` = the group
    number;
  - literal → `"col-1"`, `"col-2"`, … with `col_ref_index` 0, 1, ….
- Expression columns (`let name = expr`): `expr` set, computed, appended at
  `trailing_columns`. The name must not already exist.
  Errors: `"already exists"`, `"no column 'nope'"`, `"Usage: let"`
  (`tests/test_expr.py:496-503`).

---

## 10. Expression language (`expr.py`)

Used by `where` filters (`Filter.where`) and `let` columns.

### 10.1 Kinds (`expr.py:40-43`)
- `NUM = "number"`
- `STR = "text"` (quoted literals and text functions)
- `BOOL = "condition"`
- `CELL = "column"` (a cell: text, read as a number when it looks like one)

`Value` = `Decimal | str | bool | None`; `None` means **unknown**.
Arithmetic context: `Context(prec=34)` (`expr.py:45`); its rounding is ROUND_HALF_EVEN.

### 10.2 Tokens (`expr.py:46-90`)
Regex, tried at each position after skipping whitespace:
- `num`: `(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?` (Python `\d` is Unicode, §25.2)
- `str`: `"[^"]*"` | `'[^']*'` — no escapes
- `quoted`: `` `[^`]+` `` — a column name with any characters
- `name`: `[A-Za-z_][A-Za-z0-9_.]*` — **dots allowed**: `user.name` is one column name
- `op`: `&& || == != <= >= =~ !~ - + * / ( ) < > = ! ,`

Rules:
- Word operators, case-insensitive: `and` → `&&`, `or` → `||`, `not` → `!`.
- Trailing whitespace is ignored.
- At a failed match: if the rest starts with a quote or backtick → `unclosed <q> quote`;
  else `unexpected '<c>'`.

### 10.3 Grammar and precedence (`expr.py:418-545`)
```
or_      := and_ ( "||" and_ )*
and_     := not_ ( "&&" not_ )*
not_     := "!" not_ | comparison
comparison := sum_ [ (== = != < <= > >=) sum_ | (=~ !~) STR_TOKEN ]   -- no chaining
sum_     := product ( (+|-) product )*
product  := unary ( (*|/) unary )*
unary    := "-" unary | primary
primary  := NUM | STR | QUOTED_NAME | NAME [ "(" args ")" ] | "(" or_ ")"
```
- Leftover tokens → `unexpected '<tok>'`. If the leftover is `,` right after a number:
  `"…such as 1200 for 1,200"`.
- Empty source → `empty expression`. Running out → `the expression ends too early`.
- After a comparison, another comparison operator → `comparisons cannot be chained; join
  them with &&`.
- `=~`/`!~` need a `str` token on the right (else `needs a quoted regex`). It is compiled
  with `re.IGNORECASE` (error → `invalid regex`). The left side must be CELL or STR.
- Function names are case-insensitive. Unknown → `unknown function '<name>' (have:
  contains, startswith, endswith, len, upper, lower, abs, bucket, round)`.
- Columns: with a resolver (the view's column-name matcher), an unknown name →
  `no column '<name>'`. The expression records the resolved names in `columns`.
  Without a resolver, names are exact (`LATENCY` ≠ `latency` → evaluates to unknown).

### 10.4 Type rules at compile time
- Arithmetic `+ - * /` and unary `-`: operands must be NUM or CELL, else `'<op>' needs
  numbers, got a <kind>`.
- `&&`/`||`: operands must be BOOL, else `'<op>' joins conditions, got a …`.
  `!` needs BOOL.
- Comparison (`expr.py:194-250`):
  - either side BOOL → `cannot compare a condition`;
  - STR vs NUM → `compares a number with text`;
  - an ordering operator (`< <= > >=`) with a **quoted literal that looks numeric** →
    error `remove the quotes` (e.g. `status > '500'`, `'500' <= status`).
- Functions (`expr.py:317-384`): `contains/startswith/endswith` (2 text args → BOOL),
  `len` (1 text → NUM), `upper/lower` (1 text → STR), `abs` (NUM/CELL → NUM),
  `bucket(cell, 'size')` (STR result; the size must be a quoted literal that passes
  `parse_window`, §18). Wrong arity → `takes N argument(s)`. A text function with a
  non-text arg → `needs text`.
- `round(x[, digits])` (`expr.py:540-575`): digits must be an optional `-` plus a
  `num` token made only of digits (`isdigit`), else `whole number`. `round(a, b)` → error.
- `compile_condition` (`expr.py:589-597`): the result kind must be BOOL, else `a filter
  needs a condition, but this is a <kind>`.

Error examples (`tests/test_expr.py:190-215`):
`"" → empty expression`, `"latency > 1,200" → 1200 for 1,200`, `"latency >" → ends too early`,
`"latency"`/`"latency + 1"` → `needs a condition`, `"a && b" → joins conditions`,
`"!a" → needs a condition`, `"len(a) == 'x'" → compares a number with text`,
`"latency + 'a'" → needs numbers`, `"upper(a) + 1" → needs numbers`,
`"1 < 2 < 3"` and `"a > 1 == b > 2"` → `cannot be chained`, `"foo(1)" → unknown function`,
`"len()" → takes 1 argument`, `"contains(a)" → takes 2 arguments`,
`"contains(a, 1)" → needs text`, `"a =~ b" → quoted regex`, `"a =~ '('" → invalid regex`,
`"'abc" → unclosed`, `"a $ b" → unexpected '$'`, `"a b" → unexpected 'b'`,
`"(a > 1" → expected ')'`, `"(a > 1) == (b > 1)" → cannot compare a condition`.

### 10.5 Evaluation
- `to_number(v)` (`expr.py:118-132`): a Decimal → itself; a non-str → None;
  `t = v.strip()`; if `_looks_numeric(t)` (§17.1) → `Decimal(t.replace(",", ""))`; else None.
  - Not numbers: `"1,2"`, `"12,34"`, `"0,123"`, `"$5"`, `"12%"`, `"5ms"`, `"nan"`, `"inf"`, `"0x1f"`.
  - Numbers: `"5"`, `" 5 "`, `"+5"`, `"-5"`, `"5."`, `".5"`, `"5e2"`, `"0005"`; `"1,234.50"`.
  (`tests/test_expr.py:166-183`)
- A cell getter returns None for a missing column → the result is unknown.
- Arithmetic: `to_number` each side (left first); any None → None. Then `_CTX.add/
  subtract/multiply/divide`; `ArithmeticError` (division by zero, overflow,
  `InvalidOperation`) → None.
- Negate: None or `-a`.
- Comparison semantics (`expr.py:221-248`):
  - **STR involved** (a literal or text function): exact, case-sensitive string compare;
    None → None. For a CELL vs STR comparison the cell is compared as **text**:
    `zip == '01234'` is true for the cell `"01234"`.
  - **NUM involved** (and no STR): both sides go through `to_number`. If either is None:
    ordering → None; `==` → False; `!=` → True (`unequal`). Else compare the Decimals.
    So `txt == 5` → False, `txt != 5` → True, `empty != 5` → True, `txt > 5` → None.
    `zip == 1234` → True for `"01234"`.
  - **CELL vs CELL**: both numeric → numeric compare. Else if equality, or neither is
    numeric → string compare (`start < end` with ISO dates compares as text). Else
    (ordering, exactly one numeric) → None.
- Regex: the left side None → None; else `(search is not None) == (op == "=~")`.
- Logic (three-valued, `expr.py:271-303`):
  - `&&`: left False → False (right not evaluated); right False → False; any None → None;
    else True.
  - `||`: left True → True; right True → True; any None → None; else False.
  - `!`: None → None, else not.
- `len` = code-point count. `upper`/`lower` = Python full Unicode case mapping
  (`"ß".upper()` → `"SS"`).
- `contains` = substring; `startswith`/`endswith` as in Python.
- `round`: `quantum = Decimal(1).scaleb(-digits)`;
  `a.quantize(quantum, ROUND_HALF_UP, ctx34)`; `ArithmeticError` → None.
  `round(2.5)` → `3`, `round(-2.5)` → `-3`, `round(1234, -2)` → `1200`
  (**verify the formatting:** `quantize` to `1E+2` gives `1.2E+3`; `format(…, "f")` →
  `"1200"`), `round(1/3, 2)` → `0.33`.

### 10.6 Output text (`expr.py:104-115 format_value`)
- None → `""`; True → `"true"`; False → `"false"`.
- Decimal → `format(v, "f")`, after replacing a zero (including `-0`) with `abs(v)`, so never
  `"-0"`. `0 - a * 0` → `"0.0"` (the exponent is kept).
- str → as is.

Examples (`tests/test_expr.py:113-129`, row `latency=612`):
`latency / 1000` → `"0.612"`; `100 / 10` → `"10"`; `latency > 500` → `"true"`;
`txt > 5` → `""`; `upper(txt)` → `"N/A"`.

Value examples (`tests/test_expr.py:73-110`):
- `2 + 3 * 4` → 14; `(2+3)*4` → 20; `- 2 - - 2` → 0; `10 / 4` → 2.5; `1e3 + 1` → 1001;
- `` `my col` * 2 `` → 14;
- `a + b` with `"0.1"` and `"0.2"` → exactly `0.3`, and `a + b == 0.3` → True;
- `v * 2` with `"1,234.50"` → `"2469.00"`; `v == w` for `"1,234.50"` and `"1234.5"` → True.

Unknown results (`tests/test_expr.py:140-155`): `latency / 0`, `txt + 1`,
`latency > missing`, `!(txt > 5)`, `txt > 5 && latency > 1`, `txt > 5 || latency < 1`,
`start < latency`, `round(txt)`, `len(missing)`.

### 10.7 `Expr` API
- `evaluate(get) → Value`.
- `matches(get) → value is True` (unknown → **False**).
- `text(get) → format_value(evaluate(get))`.
- `columns` = the resolved names in first-reference order.
- `source` = the stripped source (`expr.py:577-586`).

---

## 11. Filters (`dataprocessing.py:735-826`)

### 11.1 `matches_all_filters(cells, filters, col_lookup, adjust_for_count=False, skip=…)` (`dataprocessing.py:742-790`)
For each filter, in order:
1. **expr filter**: `matched = f.expr.matches(getter)`. The getter
   (`cell_getter`, `dataprocessing.py:735-740`) maps a name to `cells[idx]` through the
   data-position lookup. With `adjust_for_count` and a grouped view, the index offset is
   `−1` (rows in the rebuild have no count cell yet). A missing name → None.
2. **any-column regex**: `matched` = some cell, at a data position **not** in
   `_any_filter_skip`, where `pattern.search(cell)` succeeds.
   `_any_filter_skip` = data positions of metadata-named columns that are hidden, or the
   `count` column (`buffer_columns.py:151-155`). So a **visible** `_source` column is
   searched, and a hidden `_arrival` is not.
3. **column regex**: `idx = lookup(f.column)`. None → `matched = False`.
   With adjust_for_count → `idx -= 1`. `matched = pattern.search(cells[idx]) is not None`.
4. `if matched == f.exclude: return False` (an exclude filter rejects a match).

Return True when all filters pass.

Regex filters are compiled from user text with `re.IGNORECASE` (the `f` filter and
search). Check app.py for the exact flags of each entry point (§27).

### 11.2 `first_rejecting_filter` (`dataprocessing.py:793-826`)
The same logic, but returns the first rejecting Filter or None. Used by accounting.
Invariant (`tests/test_expr.py:270-283`): `(first_rejecting is None) == matches_all`.

### 11.3 Where filters run
- **Streaming with filters present**: `_filter_lines` (`buffer.py:678-724`) runs **before**
  the lines are appended to raw_rows (§12.3).
- **Rebuild**: `_partition_rows` (`buffer.py:782-925`), with `adjust_for_count=True` (§12.6).
- **Per-line streaming placement**: `_parse_log_line`, with no count adjustment (the row
  already has its count cell, §12.4).

Example (`tests/test_expr.py:251-264`): `latency > 500 || status == 503` keeps `h1,h2,h3`.
`status == 503` on a row `["h4", ""]` → False.

---

## 12. Ingestion

### 12.1 `add_logs(lines, arrivals)` entry (`buffer_streaming.py:131-248`)
It takes the buffer lock (deferring when busy). Merged-stream header dropping (§7.4).
Then `_add_logs_inner`.

### 12.2 `_add_logs_inner` (`buffer_streaming.py:502-670`), in order
1. No delimiter yet → `_infer_and_set_delimiter` (§3.6). This may replace the lines
   (JSON flatten).
2. Log-format detection (§6.1).
3. Preamble skip (§5.1).
4. First row not parsed → `_parse_first_row` (§7.3). The header is consumed (non
   raw/regex/json).
5. `lines = _filter_lines(lines)` (only when filters exist; §12.3).
6. `stream.extend(lines, arrivals=_batch_arrivals(arrivals, len(lines)), sources)`.
7. Reveal the pivot-hidden columns (`_pivot_hidden_columns`, §14.1) — new data
   un-hides them.
8. Choose the update path:
   - `_can_merge_sorted()` → `_merge_sorted_rows` (§17.6);
   - more than `DEFERRED_REBUILD_THRESHOLD = 1000` lines (`buffer_streaming.py:66`) or a
     full rebuild needed → deferred rebuild (§12.6);
   - grouped → `_add_lines_grouped` (§14.4), in batches of at most
     `GROUPED_BATCH_LIMIT = 20_000` (`buffer_streaming.py:81`);
   - else one by one (`_add_lines_one_by_one`, `buffer_streaming.py:990-1007`), or
     incremental chunks of `STREAMING_CHUNK_SIZE = 50_000` (`buffer_streaming.py:54`) —
     columnar when large.
   - **All paths must give the same displayed rows as a full rebuild** (tested:
     "a streamed grouped view equals the rebuilt view; the count sum equals the number of
     lines", `tests/test_streaming.py`).

### 12.3 `_filter_lines(lines)` (`buffer.py:678-724`) — streaming pre-filter
Only when `query.filters` is non-empty:
1. Parse each line (§12.5 parse).
2. An unparseable line (one of the caught exceptions) or a cell-count mismatch is **dropped**
   — **it never enters raw_rows**. (Contrast §12.6, where parse failures are kept.)
3. Keep the line iff `matches_all_filters(cells, adjust_for_count=True)`.

The arrival times are the batch's last n times (§20.2), so dropping from the front keeps
alignment. **Check:** filter drops are not only from the front, so the arrivals of later
lines may shift onto earlier ones. `ArrivedLines` claims "code that drops lines does so
from the front" (`types.py:100-111`). See §27.

### 12.4 `_parse_log_line(line, arrival_ts, source)` (`buffer_streaming.py:1062-1091`)
1. `ts = arrival_ts or time.time()` — **QUIRK: an arrival of 0.0 means "now"**.
2. With a fixed time-window ceiling: if `ts > ceiling` → drop (return None).
3. `cells = split_line(line, delim, columns)` (or a fast strategy), then the arrival cell
   `format_arrival(ts)` is appended (§20), then the source label if `_source` exists.
4. Grouped: `cells.insert(0, "1")`, then `cells.extend([""] * len(aggregate_targets))`.
5. `len(cells) != len(current_columns)` → `RowLengthMismatchError`.
6. Filters: `matches_all_filters(cells)` with no adjustment; rejected → None.

### 12.5 `_parse_new_lines` (`buffer_streaming.py:704-787`) and skipped lines
- Caught exceptions `_SKIPPED_LINE_ERRORS` (`buffer_streaming.py:70-79`; the accounting
  copy is `accounting.py:49`): `json.JSONDecodeError`, `csv.Error`, `ValueError`,
  `StopIteration` (and `RowLengthMismatchError` where listed). These, or a count mismatch
  against `_expected_cell_count()`, → the line is skipped:
  - `total_skipped += 1`;
  - up to `MAX_SKIPPED_LINES_SAMPLE = 200` sample lines are kept (`buffer_streaming.py:62`).
- `_expected_cell_count()` (`buffer_streaming.py:789-798`) = `len(columns)` minus
  metadata-named columns minus aggregate columns. That is the number of cells
  `split_line` must produce, since arrival and source are appended afterwards.
- `AttributeError` (a non-dict JSON line) is **not** in the list → it propagates (§26.3).
- Test: CSV `name,age` / `Alice,30` / `BadRow` / `Bob,25` → 2 displayed rows; `BadRow`
  skipped (`tests/test_streaming.py`).

### 12.6 Full rebuild (`buffer.py:1279-1426 _process_deferred_data`), in order
1. `expected = _expected_cell_count()`; caches reset (`invalidate_caches`,
   `buffer.py:1876-1881`): dedup index, group rank, count_by_column_key, group
   accumulators, sort keys.
2. (Columnar fast path for large inputs — must give identical results.)
3. `rows = _filter_rows(expected)` → `_partition_rows` (`buffer.py:761-925`):
   - full parse cache and no filters → the cached parsed rows;
   - partial cache and no filters → parse only the new rows; unparseable rows are placed
     **after** the parsed ones in raw_rows;
   - full pass: for each raw line, parse it (split + arrival + source):
     - parse error or count mismatch → **kept in raw_rows**, moved to the end (after the
       good lines), counted as skipped;
     - filter-rejected (`matches_all_filters(…, adjust_for_count=True)`) → **removed from
       raw_rows** (compaction, `_apply_raw_rows_compaction`, `buffer.py:927-942`), along with
       its arrival and source entries;
   - **QUIRK:** filters therefore permanently drop raw lines. Clearing a filter later cannot
     bring them back. (In practice filters create a new buffer/tab via copy-on-write, so the
     parent keeps its lines.)
4. `rows = _apply_time_window(rows)` (§13.4).
5. `rows = _dedup_rows(rows)` (§14.2).
6. `_infer_all_column_types(rows)` (§16.1).
7. `_apply_cli_format_timestamp()` (`buffer.py:1235-1251`, §19.5).
8. `sort_keys = _sort_rows(rows)` (§17.4).
9. Header labels refreshed.
10. Dedup index rebuilt: `dedup_key_to_row_idx[key] = displayed index` after sorting.
11. Align to the visible columns (render order).
12. Search highlight (§21.1); regex highlights (§21.2).
13. Grouped views: rows of groups that changed are marked "new" (green; styling only).
14. Column widths.

### 12.7 Auto-switch of an inferred delimiter (`buffer_delimiter.py:364-445`)
`_try_auto_switch_delimiter(n_bad, n_total)` runs after a batch when all of these hold:
- the delimiter was inferred, no suggestion has been shown yet, the initial load is not done;
- `n_bad ≥ 3`, `n_total > 0` and `n_bad / n_total > 0.3`.

`add_logs` passes `n_total = len(raw_rows)`. Then:
1. `majority = _majority_sample(raw_rows, 10)` (`buffer_delimiter.py:31-46`): group the
   lines by `len(line.split())` (a whitespace word count). The largest group wins; a **tie
   goes to the first-inserted group**. Take at most 10 of its lines.
2. `candidate = infer_delimiter(majority)`. Abort if it is the same as the current
   delimiter, or `"raw"`.
3. `_apply_auto_switch_delimiter` (`buffer_delimiter.py:406-445`):
   - the old header line is **appended to raw_rows as data**, at the end, with arrival
     `_first_line_arrival()`;
   - the new header = `majority[0]`, removed from raw_rows;
   - columns are rebuilt from it with the new delimiter, then a full rebuild.
   - **QUIRK:** `column_positions` and `max_fields` are **not reset**. Stale space
     strategy state can carry into the new delimiter's splitting when it is `" "`/`"  "`.

### 12.8 Manual delimiter switch (`buffer_delimiter.py:99-215 switch_delimiter`)
- `_parse_delimiter_input(value)` (`buffer_delimiter.py:76-97`):
  - `"raw"` and `"json"` are literal;
  - `"\\t"` (backslash-t) → tab; `"space"` → `" "`; `"space+"` → `"  "`;
  - anything else that compiles as a regex **with groups > 0** → a Pattern;
  - else the literal string.
- Steps:
  1. Clear the search/query state. Restore the preamble lines to the front of raw_rows.
     Reset the delimiter state (`_reset_delimiter_state`, `buffer_delimiter.py:69-74`).
  2. Resolve the header (`_resolve_new_header`, `buffer_delimiter.py:225-251`):
     - regex → columns = the named groups, and the old header is re-inserted as data when
       coming from a standard delimiter (`_should_reinsert_header_as_data`,
       `buffer_delimiter.py:327-349`);
     - json → `_resolve_json_header` (`buffer_delimiter.py:253-325`): keys from the first
       parseable dict line;
     - raw → `["log"]`, with the header re-inserted as data;
     - a standard delimiter → the first raw line becomes the header (consumed).
  3. A full rebuild. Mismatch warnings once (`_warn_mismatch_once`,
     `buffer_delimiter.py:351-362`).

---

## 13. Time window (`buffer_timewindow.py`)

### 13.1 `_parse_duration(text)` (`buffer_timewindow.py:19-36`)
1. `t = text.strip()`. If `float(t)` succeeds → **minutes**: return `float(t) × 60`.
   **QUIRK:** Python `float` accepts `"inf"`, `"nan"`, `"-5"`, `"1e3"`, `"1_0"`,
   `" 5 "`, and Unicode digits → negative, NaN or infinite windows.
2. Else sum the matches of `(\d+(?:\.\d+)?)\s*([dhms])` (IGNORECASE) with units
   d=86400, h=3600, m=60, s=1. Unmatched text is **ignored** (`"5m garbage"` → 300).
3. Return the total if `> 0`, else None.

### 13.2 `apply_time_window_setting(value)` (`buffer_timewindow.py:38-97`)
- `""`, `"0"`, `"off"`, `"clear"`, `"none"` (after strip/lower) → clear the window.
- `"col dur"` form: `rsplit(None, 1)`. The column must be a DATETIME column
  (`effective_type`), else an error.
- A trailing `"+"` on the duration → **rolling** (the ceiling moves with now).
- A fixed window sets `ceiling = time.time()` at the moment it is applied.
- Rolling: a timer re-applies every `clamp(window/10, 1, 5)` seconds
  (`buffer_timewindow.py:190-215`).

### 13.3 CLI (`buffer_timewindow.py:99-122 _apply_initial_time_window`)
Like §13.2, but it accepts the column name optimistically (types are not known yet).

### 13.4 `_apply_time_window(rows)` (`buffer_timewindow.py:124-188`)
With a window `w` (seconds):
- **Column mode** (`time_window_column` set and present):
  1. `ts_i = coerce_datetime_sort_key(row[col], hint)` (§19.2): a float, or a non-float
     → None.
  2. `valid = [ts for ts in ts_i if float]`. If there are none → **all rows kept**.
  3. `ceiling = time.time()` if rolling, else `max(valid)`.
     **QUIRK:** a fixed column window is relative to the newest row, not to the time it
     was set.
  4. `cutoff = ceiling − w`.
  5. Keep a row iff `ts is None` (unparseable rows are **kept**) or
     `cutoff ≤ ts ≤ ceiling`.
- **Arrival mode** (no column): `ts = arrival_timestamps[i]` by row index,
  `ceiling = fixed_ceiling` (None when rolling), `cutoff = (ceiling or now) − w`.
  Keep iff `ts ≥ cutoff` and (no ceiling or `ts ≤ ceiling`).
  **Check** the exact index alignment after compaction (§27).
- Streaming: `_parse_log_line` drops `ts > ceiling` for fixed windows (§12.4).
  `_few_groups_shown` is False whenever a time window is set (§14.5).

---

## 14. Grouping (unique keys)

### 14.1 `handle_mark_unique(buf, name)` (`operations.py:20-135`) — toggle a key column
- The `count` column and aggregate columns cannot be keys (ignored).
- If `name` is already a key → remove it; else add it.
- **First key added**:
  - insert the `count` column at `data_position = 0` and `render_position = 0`,
    pinned and computed;
  - every other column's data and render positions shift `+1`.
- The key column moves to `render_position = n_pinned` (after the existing pinned
  columns) and is pinned. Other columns are renumbered.
- **Pivot hide**: non-key, non-metadata, non-aggregate visible columns are hidden and
  recorded in `_pivot_hidden_columns`. They are revealed again when new streaming data
  arrives (§12.2 step 7) or when no keys remain.
- **Last key removed**: remove `count`; all positions shift `−1`; aggregates are removed
  (`remove_group_aggregates`, `aggregates.py:243-261`).
- `unique_column_names` is a **set** (`types.py:501-520`). Its iteration order defines the
  composite key tuple order (§14.3). **QUIRK: set order for strings is hash-randomized
  per process** (§25.8) — but the key is only used for equality, so the order does not
  change results. The Rust port can use insertion order.

### 14.2 Rebuild dedup (`buffer.py:944-977 _dedup_rows`)
Input rows have **no count cell yet** (data order without count). Then:
1. `key_idx = [data_idx(name) − 1 for name in unique_column_names if found]`.
2. For each row in order: `key = tuple(cells[i] for i in key_idx)`;
   `dedup_map[key] = cells` — **QUIRK: the group keeps the position of its FIRST row but
   the cells of its LAST row** (dict assignment keeps insertion order);
   `count_by_column_key[key] += 1`; aggregates accumulate (§15).
3. Output, in first-seen order: `[str(count)] + cells_of_last_row + aggregate_cells`.
   `group_rank[key] = index` (first seen first); `dedup_key_to_row_idx[key] = index`
   (re-set after sorting).
4. Key cells are compared as exact strings (after cleanup). No case folding, no numeric
   normalisation: `"1"` and `"1.0"` are different groups.

### 14.3 `build_composite_key(cells, names, lookup, render_position)` (`dataprocessing.py:482-497`)
A tuple of cells at the looked-up indexes, in the iteration order of `names`.
Unknown names are skipped.

### 14.4 Streaming placement (`buffer_streaming.py:1009-1151`)
`_add_lines_grouped(lines)`:
1. Parse every line (§12.4). Failures are skipped/counted.
2. Bucket the parsed rows by composite key in **first-seen order**.
3. For each key: place `rows[-1]` with `earlier = rows[:-1]` (`_place_row`).
4. A placement failure → `total_skipped += 1`. **QUIRK:** those lines are already in raw_rows
   (they count as source lines), so the accounting may see them as both skipped and present.
   See §24.

`_place_row(cells, earlier)` (`buffer_streaming.py:1093-1151`):
1. `cells, old_idx, old_row = _handle_dedup_for_line(cells, earlier)` (`buffer.py:1911-1947`):
   - not grouped → unchanged;
   - existing key with `row_idx < len(displayed_rows)`: aggregate each earlier line, then
     this one; `count += 1 + len(earlier)`; `cells[0] = str(count)`; mark every cell new;
     return the old index and old row;
   - existing key with a stale index → treated as new (no replacement);
   - new key: `count = 1 + len(earlier)`; `group_rank.setdefault(key, len(group_rank))`;
     aggregate earlier + this; if there are earlier lines, `cells[0] = str(count)`.
2. Index:
   - grouped → `_group_insert_index(cells, old_idx)` (`buffer.py:1976-2022`):
     1. `(lo, hi) = sorted_tie_range(cells, sort_keys, …)` (§17.5). With no sort,
        `(0, n)`.
     2. New group (`old_idx` None) → **hi** (the end of its tie range).
     3. Else: `lo -= old_idx < lo`; `hi -= old_idx < hi`. If `lo == hi` → lo.
     4. Else binary search in `[lo, hi)` by `group_rank`. The row at virtual index `mid`
        is the display index `mid if mid < old_idx else mid + 1`. Its key comes from the
        **inverted `dedup_key_to_row_idx`**, never from the row cells. A row with rank
        `< mine` → `lo = mid+1`.
     Result: groups that tie on the sort key stay in first-seen order, which is exactly
     the rebuild order.
   - not grouped → `_find_sorted_insert_index` (`buffer.py:2024-2042`): the `hi` of the
     tie range (after all ties; stable, so the newest goes last).
   - A `TypeError` while computing the key or bisecting → `SortKeyMismatchError` → a full
     rebuild.
3. Remove the old row (if any); insert the new row (aligned to the visible columns) at the
   index. Update the dedup indexes (`buffer.py:2044-2055`) and the sort keys
   (`update_sort_keys_for_line`, §17.5).
4. Styling: search highlight, regex highlights, and a "new" green mark when it is not a
   dedup update and (the table has rows or there are earlier lines). Styling never
   changes the text.

**Streaming vs rebuild for a group's displayed cells:** a streamed update shows the
**latest** line's cells, as the rebuild does (last row's cells). The two agree.

### 14.5 `_few_groups_shown(batch_size)` (`buffer_streaming.py:882-896`)
A heuristic for choosing incremental vs rebuild. It is False when a time window is set.
It does not affect results.

---

## 15. Aggregates (`aggregates.py`)

### 15.1 Parsing
- `_AGGREGATE_RE = \s*([A-Za-z]+)\s*\((.*)\)\s*` with fullmatch and DOTALL
  (`aggregates.py:37`). Greedy `.*`: `max(size (kb))` → column `size (kb)`.
- The function is lowercased and must be in `sum, avg, min, max, distinct`.
  The column is `.strip()`ped and must be non-empty.
- `name` = `f"{function}({column})"`. Example: `"  SUM ( unit price ) "` → name
  `"sum(unit price)"`.
- Errors (`aggregates.py:58-73`): `is not an aggregate`, `no aggregate called '<F>'`,
  `needs a column`.
- `split_aggregates(text)` (`aggregates.py:76-88`): split on commas at depth 0. An
  unmatched `)` is clamped to depth 0. Parts are stripped; empty parts dropped.
- `check_group_aggregate` (`aggregates.py:194-210`): the view must be grouped; the column
  must exist (exact name) and not be a metadata column (**verify** the details).

### 15.2 Column placement (`aggregates.py:212-240 add_group_aggregate`)
- `render_position` = after the pinned and existing aggregate columns.
- `data_position = max(data_position) + 1` (the end of the row).
- `type_override = NUMERIC`; computed; `aggregate` set; label per §16.
- Removing (`remove_group_aggregates`): drop all aggregate columns.

### 15.3 Plan (`aggregates.py:314-341 plan_aggregates`)
- `plan`: one `(source_data_idx, track_values)` per distinct source column. Several
  aggregates of one column **share one accumulator**. `track_values` is true if any of
  them is `distinct`.
- `targets`: `(target_data_position, plan_index or −1, function)` per aggregate column.
  A source column that is gone → `−1` → the cell is always `""`.
- In the rebuild, indexes are `idx − 1` (no count cell yet).

### 15.4 `Accumulator` (`aggregates.py:109-183`)
State: `numbers=0`, `total=Decimal(0)`, `exact=True`, `minimum`, `maximum`, `places=0`,
`blank=0`, `other=0`, `example=None`, `values = set() if track_values else None`.

`add(cell)`:
1. If tracking values → `values.add(cell)` (the exact text; `""` counts as a value).
2. If not `_looks_numeric(cell)` (§17.1 — note: **no strip**, so `" 5"` is not numeric):
   - `cell.strip()` non-empty → `other += 1`, `example` = the first such cell;
   - else `blank += 1`;
   - return.
3. `n = Decimal(cell.replace(",", ""))`.
4. `total = Context(prec=200, traps=[]).add(total, n)`; if the Inexact flag is set →
   `exact = False`, clear the flags. (`exact` is not used by `text()`.)
5. First number → `min = max = n`; else `n < min → min = n` or else `n > max → max = n`.
   Equal values keep the **first-seen representation** (`1.0` vs `1`).
6. `numbers += 1`; `places = max(places, −exponent)` when the exponent is negative.

`text(function)`:
- `distinct` → `str(len(values))`.
- `numbers == 0` → `""` (an all-blank or all-text group gives an empty cell, **not 0**).
- `sum` → `number_text(total)`; `min`/`max` → `number_text(min/max)`.
- `avg` → `mean = Context(prec=50, traps=[]).divide(total, Decimal(numbers))`
  (ROUND_HALF_EVEN), then `number_text(round_average(mean, places))`.

### 15.5 `number_text(v)` (`aggregates.py:102-106`)
- If `v` is finite and non-zero and `not −60 < v.adjusted() < 60` →
  `f"{v.normalize():E}"` (e.g. `1E+300`).
- Else `f"{v:f}"`: plain notation, keeping the exponent's places (`4.00`, `0.0`).

### 15.6 `round_average(mean, places)` (`operations.py:281-298`)
- `mean.adjusted() ≥ 30` → `+mean` at prec 34 (ROUND_HALF_EVEN).
- Else quantize to `10^−max(places+4, 6)` at prec 250, ROUND_HALF_EVEN (the default
  context rounding).
- `text = f"{rounded:f}"`. If it has a `"."` → strip the trailing `"0"`s, then a trailing
  `"."` → `Decimal(text)`.
- **QUIRK:** a tiny negative mean can round to `"-0"` (`-0.000000` → `-0`). Also, the min of
  a cell `"-0"` is `Decimal("-0")` → `"-0"`.

### 15.7 Examples (`tests/test_aggregates.py`)
- sum `0.1 + 0.2` → `"0.3"`; avg → `"0.15"`.
- A sum of large ints stays exact: `"18014398509481987"`.
- `["1.50","2.50"]` sum → `"4.00"`. min `"-3"`.
- avg `["1","1","2"]` → `"1.333333"`; `["0.01","0.01","0.02"]` → `"0.013333"`;
  `["0.001", …]` → `"0.0013333"`; `["2","4"]` → `"3"`.
- Mixed with thousands: sum `"1223421.43"`, min `"-12345.67"`, max `"1234567"`.
- All blank → `""`. A sum of `"0.0"` with min `"0"`.
- distinct over `a, A, "", 1, 1.0` → `"5"`.
- `number_text`: `1E+3` → `"1000"`; `1E+300` → `"1E+300"`; `"0.000001"`; `"0"`.

### 15.8 Streaming
`_aggregate_line(key, cells)` (`buffer.py:1949-1967`) adds to the group's accumulators
and writes the aggregate texts into `cells[target_position]`.

---
