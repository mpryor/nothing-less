"""Export a view as a recipe, and replay a recipe without the TUI.

A recipe is a JSON file holding everything needed to rebuild one view from
its input: how the input is parsed, the view spec (the same shape the control
API takes), what the input was (line count and hash) and what came out (row
count and hash).  It holds no rows from the data.

Replay runs the recipe through the same code the TUI runs, headless, then
checks the result three ways before writing it: the input against the
recording, the rows against a recount from the input (row accounting), and
the output against the recording.  A view that uses something the spec
cannot express is refused at export instead of being exported approximately.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime, timezone
from threading import Thread
from typing import IO, TYPE_CHECKING, Any, Callable

from .accounting import LOCK_TIMEOUT_S, SOURCE_INPUT, _source_segments, account_buffer
from .control import ControlError, _derivation, describe_spec, parse_view_spec
from .types import MetadataColumn

if TYPE_CHECKING:
    from .buffer import NlessBuffer

KIND = "nless-recipe"
FORMAT = 1

_COUNT = MetadataColumn.COUNT.value
_ARRIVAL = MetadataColumn.ARRIVAL.value
_METADATA = {mc.value for mc in MetadataColumn}

# Exit codes for replay
OK = 0
FAILED = 1  # the recipe could not be read or applied
UNVERIFIED = 2  # it ran, but the result could not be stood behind


class RecipeError(ValueError):
    """A view cannot be exported, or a recipe cannot be read or applied."""


@dataclass
class Capture:
    """What a recipe needs from a buffer; taken on the UI thread."""

    view: str
    spec: dict[str, Any]
    delimiter: str | None
    source_path: str | None
    source_lines: list[str]
    columns: list[str]
    rows: list[list[str]]
    unsupported: list[str] = field(default_factory=list)


# ── hashing ──────────────────────────────────────────────────────────


def hash_lines(lines: list[str]) -> str:
    """sha256 of the lines as read, each followed by a newline.

    For a UTF-8 text file with Unix line endings and a final newline this is
    the same value ``sha256sum`` gives for the file.
    """
    h = hashlib.sha256()
    for line in lines:
        h.update(line.rstrip("\r\n").encode("utf-8", "replace"))
        h.update(b"\n")
    return h.hexdigest()


def hash_table(columns: list[str], rows: list[list[str]]) -> str:
    """sha256 of the output table: one JSON array per line, header first."""
    h = hashlib.sha256()
    for row in (columns, *rows):
        h.update(json.dumps(row, ensure_ascii=False, separators=(",", ":")).encode())
        h.update(b"\n")
    return h.hexdigest()


# ── export ───────────────────────────────────────────────────────────


def _visible_table(buf: NlessBuffer) -> tuple[list[str], list[list[str]]]:
    columns = [
        c.name
        for c in sorted(buf.current_columns, key=lambda c: c.render_position)
        if not c.hidden
    ]
    rows = [[str(cell) for cell in row] for row in buf.displayed_rows]
    return columns, rows


def _default_flags(pattern: re.Pattern[str], flags: int = 0) -> bool:
    return pattern.flags == re.compile(pattern.pattern, flags).flags


def _spec_from_buffer(buf: NlessBuffer, unsupported: list[str]) -> dict[str, Any]:
    """The view spec that rebuilds this buffer's view from its input."""
    extracts: dict[tuple[str, str], list] = {}
    compute: list[dict[str, str]] = []
    expr_columns: set[str] = set()
    aggregates: list[str] = []

    for col in sorted(buf.current_columns, key=lambda c: c.data_position):
        name = col.name
        # These change what a column shows or how it sorts, the count column
        # included, and the spec has no way to say so.
        if col.substitution is not None:
            unsupported.append(f"column '{name}' has a substitution (s/…/…/)")
        # An aggregate column is always typed as a number, by nless
        if col.type_override is not None and col.aggregate is None:
            unsupported.append(f"column '{name}' has a type set by hand")
        if col.datetime_display_fmt is not None:
            unsupported.append(f"column '{name}' has a converted time format")
        if name in _METADATA or not col.computed:
            continue
        if col.aggregate is not None:
            if not col.hidden:
                aggregates.append(name)
            elif buf.query.sort_column == name:
                unsupported.append(f"the view is sorted by '{name}', which is hidden")
            continue
        if col.expr is not None:
            if _ARRIVAL in col.expr.columns:
                unsupported.append(
                    f"column '{name}' is worked out from the time each row "
                    "arrived, which is different on every run"
                )
            compute.append({"name": name, "expr": col.expr.source})
            expr_columns.add(name)
            continue
        derived = _derivation(col) or {}
        if derived.get("via") != "regex" or not isinstance(col.delimiter, re.Pattern):
            how = derived.get("via", "another column")
            unsupported.append(
                f"column '{name}' is taken from {how} data, which a recipe "
                "cannot describe yet"
            )
            continue
        if not _default_flags(col.delimiter):
            unsupported.append(f"column '{name}' comes from a regex with flags")
        extracts.setdefault((derived["source"], col.delimiter.pattern), []).append(col)

    extract: list[dict[str, str]] = []
    for (source, pattern), cols in extracts.items():
        groups = list(re.compile(pattern).groupindex)
        made = {c.name: c.col_ref_index for c in cols}
        if made != {g: i for i, g in enumerate(groups)}:
            unsupported.append(
                f"the columns taken from '{source}' by /{pattern}/ are not "
                "exactly that pattern's named groups"
            )
        if source in expr_columns:
            unsupported.append(
                f"'{source}' is a computed column that another column is extracted from"
            )
        extract.append({"column": source, "pattern": pattern})

    filters: list[dict[str, Any]] = []
    where: list[str] = []
    for f in buf.query.filters:
        if f.expr is not None:
            if _ARRIVAL in f.expr.columns:
                unsupported.append(
                    f"a filter on the time each row arrived ({f.expr.source}), "
                    "which is different on every run"
                )
            where.append(f.expr.source)
            continue
        if f.column in _METADATA:
            unsupported.append(f"a filter on '{f.column}', which nless adds itself")
            continue
        if f.pattern is None or not _default_flags(f.pattern, re.IGNORECASE):
            unsupported.append(f"a filter on '{f.column or 'any column'}' with flags")
            continue
        entry: dict[str, Any] = {"pattern": f.pattern.pattern}
        if f.column is not None:
            entry = {"column": f.column} | entry
        if f.exclude:
            entry["exclude"] = True
        filters.append(entry)

    visible = [
        c.name
        for c in sorted(buf.current_columns, key=lambda c: c.render_position)
        if not c.hidden
    ]
    for name in visible:
        if name in _METADATA and name != _COUNT:
            unsupported.append(
                f"the '{name}' column is shown; it is different on every run "
                "(hide it to export)"
            )
    if len(set(visible)) != len(visible):
        unsupported.append("two visible columns have the same name")

    spec: dict[str, Any] = {}
    if extract:
        spec["extract"] = extract
    if compute:
        spec["compute"] = compute
    if filters:
        spec["filters"] = filters
    if where:
        spec["where"] = where
    if buf.query.unique_column_names:
        spec["unique"] = sorted(buf.query.unique_column_names)
    if aggregates:
        spec["aggregates"] = aggregates
    # Written even when empty: in a recipe nothing is left to a default
    spec["sort"] = buf.query.sort_column
    spec["sort_desc"] = bool(buf.query.sort_column and buf.query.sort_reverse)
    spec["columns"] = [name for name in visible if name != _COUNT]
    return spec


def definition(
    buf: NlessBuffer, kind: str, inputs: int, unsupported: list[str]
) -> tuple[dict[str, Any], Any]:
    """A view's spec and delimiter as a recipe would hold them.

    Whatever a recipe cannot carry is added to *unsupported*, in words.
    Call on the UI thread with the buffer's lock held.
    """
    if kind != SOURCE_INPUT or inputs != 1:
        unsupported.append(
            "its rows do not come straight from one input (merged files, "
            "an excluded-lines tab, or a tab built from another tab's rows)"
        )
    if buf.loading_state.reason is not None:
        unsupported.append("it is still being built")
    if buf.time_window:
        unsupported.append("a time window is set")

    value = buf.delim.value
    if buf.raw_mode:
        delimiter = "raw"
    elif isinstance(value, re.Pattern):
        delimiter = value.pattern
        if not _default_flags(value):
            unsupported.append("its input is parsed by a regex with flags")
    else:
        delimiter = value
    if delimiter is None:
        unsupported.append("its input has no delimiter yet")

    spec = _spec_from_buffer(buf, unsupported)
    try:
        parse_view_spec(spec)
    except ControlError as e:
        unsupported.append(str(e))
    return spec, delimiter


def capture(buf: NlessBuffer, view: str = "") -> Capture:
    """Copy a view's definition, input and output.  Call on the UI thread."""
    unsupported: list[str] = []
    locked = buf._lock.acquire(timeout=LOCK_TIMEOUT_S)
    try:
        kind, segments = _source_segments(buf)
        stream = buf.line_stream
        spec, delimiter = definition(buf, kind, len(segments), unsupported)
        if not locked and "it is still being built" not in unsupported:
            unsupported.append("it is still being built")

        opened = getattr(stream, "_opened_file", None)
        columns, rows = _visible_table(buf)
        return Capture(
            view=view,
            spec=spec,
            delimiter=delimiter,
            source_path=os.path.abspath(opened.name) if opened else None,
            source_lines=segments[0] if len(segments) == 1 else [],
            columns=columns,
            rows=rows,
            unsupported=unsupported,
        )
    finally:
        if locked:
            buf._lock.release()


def _without_examples(result: dict[str, Any]) -> dict[str, Any]:
    """The accounting with its example lines removed: a recipe holds no data."""
    cleaned = {k: v for k, v in result.items() if k != "steps"}
    cleaned["steps"] = [
        {k: v for k, v in step.items() if k != "examples"}
        for step in result.get("steps", [])
    ]
    return cleaned


def build_recipe(cap: Capture, accounting: dict[str, Any]) -> dict[str, Any]:
    """Assemble the recipe, or say why this view cannot be exported."""
    from .version import get_version

    if cap.unsupported:
        raise RecipeError(
            "This view cannot be exported as a recipe:\n"
            + "\n".join(f"• {reason}" for reason in cap.unsupported)
        )
    if accounting.get("reconciles") is not True:
        why = accounting.get("problems") or accounting.get("unverified") or []
        raise RecipeError(
            "This view cannot be exported: its rows could not be checked "
            "against the input" + (f" ({'; '.join(why)})" if why else "")
        )
    if accounting.get("shown", {}).get("rows") != len(cap.rows) or accounting.get(
        "source", {}
    ).get("lines") != len(cap.source_lines):
        raise RecipeError("The view changed while it was being exported; try again")

    size = None
    if cap.source_path:
        try:
            size = os.path.getsize(cap.source_path)
        except OSError:
            size = None
    return {
        "kind": KIND,
        "format": FORMAT,
        "nless_version": get_version(),
        "exported_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "view": cap.view,
        "source": {
            "path": cap.source_path,
            "name": os.path.basename(cap.source_path) if cap.source_path else None,
            "bytes": size,
            "lines": len(cap.source_lines),
            "sha256": hash_lines(cap.source_lines),
        },
        "delimiter": cap.delimiter,
        "spec": cap.spec,
        "steps": describe_spec(parse_view_spec(cap.spec)),
        "output": {
            "columns": cap.columns,
            "rows": len(cap.rows),
            "sha256": hash_table(cap.columns, cap.rows),
        },
        "accounting": _without_examples(accounting),
    }


def export_buffer(
    buf: NlessBuffer, on_ui: Callable[[Callable[[], Any]], Any], view: str = ""
) -> dict[str, Any]:
    """Export a buffer's view as a recipe.  Call off the UI thread."""
    cap = on_ui(lambda: capture(buf, view))
    if cap.unsupported:
        return build_recipe(cap, {})  # raises with the reasons
    return build_recipe(cap, account_buffer(buf, on_ui))


def save_recipe(recipe: dict[str, Any], path: str) -> None:
    with open(path, "w") as f:
        json.dump(recipe, f, indent=2, ensure_ascii=False)
        f.write("\n")


def default_recipe_path(recipe_source: str | None) -> str:
    stem = os.path.splitext(os.path.basename(recipe_source))[0] if recipe_source else ""
    return f"{stem or 'view'}.recipe.json"


# ── replay ───────────────────────────────────────────────────────────


def load_recipe(path: str) -> dict[str, Any]:
    """Read and validate a recipe file."""
    try:
        with open(path) as f:
            recipe = json.load(f)
    except OSError as e:
        raise RecipeError(f"cannot read recipe {path}: {e.strerror or e}") from e
    except json.JSONDecodeError as e:
        raise RecipeError(f"{path} is not a recipe: invalid JSON ({e})") from e
    if not isinstance(recipe, dict) or recipe.get("kind") != KIND:
        raise RecipeError(f"{path} is not an nless recipe")
    if recipe.get("format") != FORMAT:
        raise RecipeError(
            f"{path} uses recipe format {recipe.get('format')!r}; "
            f"this nless reads format {FORMAT}"
        )
    for key, kind in (("spec", dict), ("source", dict), ("output", dict)):
        if not isinstance(recipe.get(key), kind):
            raise RecipeError(f"{path} is missing '{key}'")
    if not isinstance(recipe.get("delimiter"), str):
        raise RecipeError(f"{path} is missing 'delimiter'")
    columns = recipe["output"].get("columns")
    if not isinstance(columns, list) or not all(isinstance(c, str) for c in columns):
        raise RecipeError(f"{path} is missing 'output.columns'")
    try:
        parse_view_spec(recipe["spec"])
    except ControlError as e:
        raise RecipeError(f"{path} has an invalid spec: {e}") from e
    return recipe


@dataclass
class Replay:
    """The outcome of replaying a recipe."""

    code: int = FAILED
    error: str | None = None
    source: dict[str, Any] = field(default_factory=dict)
    source_matches: bool = False
    accounting: dict[str, Any] = field(default_factory=dict)
    columns: list[str] = field(default_factory=list)
    rows: list[list[str]] = field(default_factory=list)
    output_sha256: str = ""
    output_matches: bool = False


async def _quiet(buf: NlessBuffer, polls: int = 3) -> None:
    """Wait until a buffer has stopped rebuilding."""
    calm = 0
    while calm < polls:
        await asyncio.sleep(0.02)
        calm = calm + 1 if buf.loading_state.reason is None else 0


async def _drive(app, stream, recipe: dict[str, Any], out: Replay) -> None:
    from concurrent.futures import Future

    while not (stream.done or stream.caught_up) or not app.buffers:
        await asyncio.sleep(0.02)
    root = app.buffers[0]
    while not root.mounted:
        await asyncio.sleep(0.02)
    await _quiet(root)

    lines = list(stream.lines)
    out.source = {"lines": len(lines), "sha256": hash_lines(lines)}
    recorded = recipe["source"]
    out.source_matches = out.source["lines"] == recorded.get("lines") and out.source[
        "sha256"
    ] == recorded.get("sha256")

    spec = parse_view_spec(recipe["spec"])
    spec.default_sort = False  # a recipe says exactly how its view is sorted
    done: Future = Future()
    app._create_view_from_spec(root, spec, recipe.get("view") or "replay", done)
    while not done.done():
        await asyncio.sleep(0.02)
    try:
        buf, warnings = done.result()
    except ControlError as e:
        out.error = str(e)
        return
    if warnings:
        out.error = "the recipe does not fit this input: " + "; ".join(warnings)
        return

    used = [c.expr for c in buf.current_columns] + [f.expr for f in buf.query.filters]
    if any(expr is not None and _ARRIVAL in expr.columns for expr in used):
        out.error = (
            f"the recipe uses '{_ARRIVAL}', the time each row arrived, which is "
            "different on every run"
        )
        return

    # The view fills in after it is mounted; its accounting says when every
    # line of the input is accounted for.
    for _ in range(40):
        await _quiet(buf)
        out.accounting = await asyncio.to_thread(
            account_buffer, buf, app.call_from_thread
        )
        if out.accounting.get("reconciles") is True:
            break
        await asyncio.sleep(0.1)

    columns, rows = _visible_table(buf)
    wanted = recipe["output"]["columns"]
    if sorted(columns) != sorted(wanted) or len(set(columns)) != len(columns):
        out.error = (
            f"the replayed view has columns {columns}, but the recipe recorded {wanted}"
        )
        return
    order = [columns.index(name) for name in wanted]
    out.columns = wanted
    out.rows = [[row[i] if i < len(row) else "" for i in order] for row in rows]
    out.output_sha256 = hash_table(out.columns, out.rows)
    out.output_matches = len(out.rows) == recipe["output"].get(
        "rows"
    ) and out.output_sha256 == recipe["output"].get("sha256")

    if (
        out.accounting.get("reconciles") is not True
        or out.accounting.get("shown", {}).get("rows") != len(out.rows)
        or (out.source_matches and not out.output_matches)
    ):
        out.code = UNVERIFIED
    else:
        out.code = OK


def replay(recipe: dict[str, Any], source: str | None) -> Replay:
    """Rebuild a recipe's view from *source* (a path, or None for stdin)."""
    from .app import NlessApp
    from .input import StdinLineStream
    from .types import CliArgs

    out = Replay()
    delimiter = recipe["delimiter"]
    cli = CliArgs(
        delimiter=delimiter,
        filters=[],
        unique_keys=set(),
        sort_by=None,
        filename=source,
        raw=delimiter == "raw",
    )
    try:
        stream = StdinLineStream(cli, source, None if source else sys.stdin.fileno())
        app = NlessApp(cli_args=cli, starting_stream=stream)
    except (OSError, re.error) as e:
        out.error = f"cannot open the input: {e}"
        return out
    app.replay_mode = True

    async def pilot(_pilot) -> None:
        try:
            await _drive(app, stream, recipe, out)
        except Exception as e:  # noqa: BLE001 — report, never hang the run
            out.code = FAILED
            out.error = f"replay failed: {e}"
        finally:
            app.exit()

    Thread(target=stream.run, daemon=True).start()
    app.run(headless=True, auto_pilot=pilot)
    return out


def _short(digest: str | None) -> str:
    return f"{digest[:12]}…" if isinstance(digest, str) and digest else "none"


def _count(value: Any) -> str:
    return f"{value:,}" if isinstance(value, int) else "an unknown number of"


def _strings(value: Any) -> list[str]:
    return [v for v in value if isinstance(v, str)] if isinstance(value, list) else []


def _step_counts(accounting: Any) -> list[tuple[Any, Any, Any, str]]:
    """(step, detail, count, what is counted) for each step of an accounting."""
    steps = accounting.get("steps") if isinstance(accounting, dict) else None
    return [
        (s.get("step"), s.get("detail"), s[key], unit)
        for s in (steps if isinstance(steps, list) else [])
        if isinstance(s, dict)
        for key, unit in (("rows_out", "rows left"), ("groups", "groups"))
        if key in s
    ]


def differences(recipe: dict[str, Any], out: Replay) -> list[str]:
    """Why the same input gave another result, from what the recipe recorded.

    The recipe holds hashes rather than the table, so this compares the rest
    of the recording: the steps in words, the rows each step left and the
    notes about cells that could not be used.
    """
    found = []
    exported = _strings(recipe.get("steps"))
    steps = describe_spec(parse_view_spec(recipe["spec"]))
    if exported and steps != exported:
        was = "; ".join(s for s in exported if s not in steps)
        now = "; ".join(s for s in steps if s not in exported)
        if was or now:
            found.append(
                f"the steps are not the ones that were exported: "
                f"now '{now or 'none'}', exported as '{was or 'none'}'"
            )
        else:
            found.append("the steps are not in the order they were exported in")

    recorded = recipe.get("accounting")
    for before, after in zip(_step_counts(recorded), _step_counts(out.accounting)):
        if before[0] == after[0] and before[2] != after[2]:
            name = f"{after[0]} {after[1]}" if after[1] else after[0]
            found.append(
                f"{name}: {_count(after[2])} {after[3]}, "
                f"{_count(before[2])} in the recording"
            )
            break  # the steps after it differ because this one does

    was_notes = _strings(recorded.get("notes") if isinstance(recorded, dict) else None)
    now_notes = _strings(out.accounting.get("notes"))
    found += [
        f"in the recording but not now: {n}" for n in was_notes if n not in now_notes
    ]
    found += [
        f"now but not in the recording: {n}" for n in now_notes if n not in was_notes
    ]
    return found or [
        "the steps, row counts and left-out cells are the same, so the "
        "difference is in the text of a cell or the order of the rows"
    ]


def report(recipe: dict[str, Any], out: Replay, source_label: str) -> list[str]:
    """What replay did and whether the result can be stood behind."""
    from .accounting import summary
    from .version import get_version

    lines = [f"replayed '{recipe.get('view') or 'view'}' against {source_label}"]
    if out.error:
        return [*lines, f"✗ {out.error}"]

    recorded = recipe["source"]
    if out.source_matches:
        lines.append(
            f"✓ input matches the recording: {out.source['lines']:,} lines, "
            f"sha256 {_short(out.source['sha256'])}"
        )
    else:
        lines.append(
            f"⚠ input differs from the recording: {out.source['lines']:,} lines, "
            f"sha256 {_short(out.source['sha256'])} "
            f"(recorded {_count(recorded.get('lines'))} lines, "
            f"sha256 {_short(recorded.get('sha256'))})"
        )

    if out.accounting.get("reconciles") is True:
        lines.append(summary(out.accounting))
    else:
        why = out.accounting.get("problems") or out.accounting.get("unverified") or []
        lines.append(
            "✗ the rows could not be checked against the input"
            + (f": {'; '.join(why)}" if why else "")
        )

    was = recipe["output"]
    if out.output_matches:
        lines.append(
            f"✓ result matches the recording: {len(out.rows):,} rows, "
            f"sha256 {_short(out.output_sha256)}"
        )
    elif out.source_matches:
        before, now = recipe.get("nless_version"), get_version()
        lines.append(
            f"✗ result differs from the recording although the input is the "
            f"same: {len(out.rows):,} rows, sha256 {_short(out.output_sha256)} "
            f"(recorded {_count(was.get('rows'))} rows, "
            f"sha256 {_short(was.get('sha256'))})"
        )
        lines += [f"    {line}" for line in differences(recipe, out)]
        lines.append(
            f"    exported by nless {before}, the same version as this one"
            if before == now
            else f"    exported by nless {before}; this is nless {now}"
        )
    else:
        lines.append(
            f"· result differs from the recording, as the input does: "
            f"{len(out.rows):,} rows (recorded {_count(was.get('rows'))})"
        )
    if out.code == UNVERIFIED:
        lines.append("✗ no table written")
    return lines


def run_replay(
    recipe_path: str,
    source: str | None,
    output_format: str,
    out_fd: IO[str],
    err_fd: IO[str],
) -> int:
    """``nless --replay``: rebuild the view, check it, write the table."""
    from .operations import write_rows_to_fd

    try:
        recipe = load_recipe(recipe_path)
    except RecipeError as e:
        print(f"nless: {e}", file=err_fd)
        return FAILED

    if source == "-":
        path = None
    else:
        path = source or recipe["source"].get("path")
    label = path or "standard input"
    if path is None and source != "-" and sys.stdin.isatty():
        print(
            "nless: cannot replay: the recipe records no input file. "
            "Name one, or pass - to read standard input.",
            file=err_fd,
        )
        return FAILED
    if path and not os.path.isfile(path):
        print(f"nless: cannot replay: no such file: {path}", file=err_fd)
        return FAILED

    result = replay(recipe, path)
    for i, line in enumerate(report(recipe, result, label)):
        print(f"nless: {line}" if i == 0 else f"  {line}", file=err_fd)
    if result.error or result.code != OK:
        return result.code or FAILED
    try:
        write_rows_to_fd(result.columns, result.rows, out_fd, output_format)
        out_fd.flush()
    except BrokenPipeError:
        pass
    return OK
