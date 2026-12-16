"""Row accounting: reconcile what a view shows against the lines it came from.

A view is built incrementally: streamed batches, a parsed-row cache, raw rows
compacted after each filter, group counts bumped in place.  This module trusts
none of that.  It takes the source lines and the view's definition (delimiter,
columns, filters, grouping), recounts from scratch, and compares the result
with what is on screen.

Every source line ends up in exactly one bucket: header, preamble, not parsed,
removed by a named filter, outside the time window, or in the view.  The
recount shares the line parser (``split_line``) with the live view, so it
checks the pipeline, not the parser.

Usage: take a :func:`snapshot` on the UI thread, then call :func:`reconcile`
anywhere (it is O(source lines) and must stay off the UI thread for big
inputs).  :func:`account` does both, with retries while input is arriving.
"""

from __future__ import annotations

import csv
import json
import re
import time
from collections import Counter
from copy import deepcopy
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Callable, Iterable

from .aggregates import (
    Accumulator,
    aggregate_columns,
    left_out,
    left_out_messages,
    numeric_aggregates,
    plan_aggregates,
)
from .dataprocessing import cell_getter, first_rejecting_filter, format_arrival
from .delimiter import flatten_json_lines, split_line
from .expr import BOOL, NUM
from .types import Column, Filter, MetadataColumn

if TYPE_CHECKING:
    from .buffer import NlessBuffer

_METADATA = frozenset(mc.value for mc in MetadataColumn)
_COUNT = MetadataColumn.COUNT.value
_ARRIVAL = MetadataColumn.ARRIVAL.value
_PARSE_ERRORS = (json.JSONDecodeError, csv.Error, ValueError, StopIteration)

MAX_EXAMPLES = 3
EXAMPLE_WIDTH = 120
MAX_GROUP_DIFFS = 5
LOCK_TIMEOUT_S = 2.0
HEADER_SEARCH_LINES = 1000

# Where the lines being recounted come from.
SOURCE_INPUT = "input"  # the original file / stdin / command output
SOURCE_PARENT = "parent"  # the rows of the view this one was derived from
SOURCE_VIEW = "view"  # only the rows this view still holds


@dataclass
class ViewSnapshot:
    """Everything a recount needs, copied out of a buffer at one moment."""

    source_kind: str
    segments: list[list[str]]
    delimiter: Any
    column_positions: list[int] | None
    columns: list[Column]
    preamble: list[str]
    header: str
    filters: list[Filter]
    unique: list[str]
    time_window: bool
    shown_rows: int
    shown_count_sum: int | None
    live_group_counts: dict[tuple[str, ...], int] | None
    # Per aggregate column, the cell the view holds for each group
    shown_aggregates: dict[str, dict[tuple[str, ...], str]] | None
    metadata_on_screen: list[str]  # visible arrival / source columns
    busy: bool  # a rebuild is in flight, or the buffer lock could not be taken
    streaming: bool  # the input has not reached its end
    # When each source line was read, parallel to `segments`.  Only for a view
    # that uses arrival times; None when they are not known.
    arrivals: list[list[float]] | None = None

    @property
    def in_flux(self) -> bool:
        return self.busy or self.streaming

    @property
    def source_lines(self) -> int:
        return sum(len(s) for s in self.segments)


def _source_segments(buf: NlessBuffer) -> tuple[str, list[list[str]]]:
    stream = buf.line_stream
    # An excluded-lines view is defined by what *other* tabs do not show, so
    # its definition cannot be replayed against the input on its own.
    if stream is not None and buf._source_parse_filter is None:
        children = getattr(stream, "_children", None)
        if children:
            return SOURCE_INPUT, [list(c.lines) for c in children]
        return SOURCE_INPUT, [list(stream.lines)]
    if buf._all_source_lines is not None and buf._source_parse_filter is None:
        return SOURCE_PARENT, [list(buf._all_source_lines)]
    return SOURCE_VIEW, [list(buf.raw_rows)]


def _source_arrivals(
    buf: NlessBuffer, kind: str, segments: list[list[str]]
) -> list[list[float]] | None:
    """When each of the lines in *segments* was read, or None if not known."""
    if kind == SOURCE_INPUT:
        stream = buf.line_stream
        streams = getattr(stream, "_children", None) or [stream]
        # Lines that came in since `segments` was copied are left out
        times = [s.arrivals[: len(seg)] for s, seg in zip(streams, segments)]
    elif kind == SOURCE_PARENT:
        times = [list(buf._all_source_arrivals or [])]
    else:
        times = [list(buf._arrival_timestamps)]
    if [len(t) for t in times] != [len(seg) for seg in segments]:
        return None
    return times


def arrival_columns(columns: list[Column]) -> set[str]:
    """The columns whose cells are worked out from the arrival time."""
    found: set[str] = set()
    for c in sorted(columns, key=lambda c: c.data_position):
        refs = set(c.expr.columns) if c.expr is not None else {c.col_ref}
        if c.json_ref:
            refs.add(c.json_ref.split(".")[0])
        if refs & (found | {_ARRIVAL}):
            found.add(c.name)
    return found


def _uses_arrival(columns: list[Column], filters: list[Filter]) -> bool:
    return bool(arrival_columns(columns)) or any(
        f.expr is not None and _ARRIVAL in f.expr.columns for f in filters
    )


def source_shape(buf: NlessBuffer) -> tuple[str, int, int]:
    """Where a view's rows come from: (kind, inputs, lines), copying nothing.

    Must agree with :func:`_source_segments`.
    """
    stream = buf.line_stream
    if stream is not None and buf._source_parse_filter is None:
        children = getattr(stream, "_children", None)
        if children:
            return SOURCE_INPUT, len(children), sum(len(c.lines) for c in children)
        return SOURCE_INPUT, 1, len(stream.lines)
    if buf._all_source_lines is not None and buf._source_parse_filter is None:
        return SOURCE_PARENT, 1, len(buf._all_source_lines)
    return SOURCE_VIEW, 1, len(buf.raw_rows)


def _shown_counts(buf: NlessBuffer, rows: list) -> int | None:
    """Sum the count cells as displayed, or None if the column is not on screen."""
    visible = [
        c.name
        for c in sorted(buf.current_columns, key=lambda c: c.render_position)
        if not c.hidden
    ]
    if _COUNT not in visible:
        return None
    idx = visible.index(_COUNT)
    total = 0
    try:
        for row in rows:
            total += int(str(row[idx]))
    except (ValueError, IndexError):
        return None
    return total


def _shown_aggregates(
    buf: NlessBuffer, rows: list
) -> dict[str, dict[tuple[str, ...], str]] | None:
    """The aggregate cells of each group, as the view holds them.

    Read from the rows on screen where the column is on screen as it was
    worked out; otherwise from the view's running totals.
    """
    columns = aggregate_columns(buf.current_columns)
    if not columns:
        return None
    visible = [
        c.name
        for c in sorted(buf.current_columns, key=lambda c: c.render_position)
        if not c.hidden
    ]
    row_of = buf.cache.dedup_key_to_row_idx
    on_screen = len(row_of) == len(rows)
    shown: dict[str, dict[tuple[str, ...], str]] = {}
    for col, (_, n, function) in zip(columns, buf._aggregate_targets):
        if on_screen and col.name in visible and col.substitution is None:
            idx = visible.index(col.name)
            try:
                shown[col.name] = {
                    key: str(rows[row][idx]) for key, row in row_of.items()
                }
                continue
            except IndexError:
                pass
        shown[col.name] = {
            key: group[n].text(function) if n >= 0 else ""
            for key, group in buf.cache.group_accumulators.items()
        }
    return shown


def snapshot(buf: NlessBuffer) -> ViewSnapshot:
    """Copy the view's definition, its source lines and what it displays.

    Call on the UI thread.  Holds the buffer lock while copying so a streaming
    batch cannot land half-way through; if the lock stays busy the snapshot is
    taken anyway and marked ``in_flux``.
    """
    locked = buf._lock.acquire(timeout=LOCK_TIMEOUT_S)
    try:
        kind, segments = _source_segments(buf)
        rows = list(buf.displayed_rows)
        unique = list(buf.query.unique_column_names)
        stream = buf.line_stream
        return ViewSnapshot(
            source_kind=kind,
            segments=segments,
            delimiter=buf.delim.value,
            column_positions=buf.delim.column_positions,
            columns=deepcopy(buf.current_columns),
            preamble=list(buf.delim.preamble_lines),
            header=buf.first_log_line,
            filters=list(buf.query.filters),
            unique=unique,
            time_window=bool(buf.time_window),
            shown_rows=len(rows),
            shown_count_sum=_shown_counts(buf, rows) if unique else None,
            live_group_counts=dict(buf.query.count_by_column_key) if unique else None,
            shown_aggregates=_shown_aggregates(buf, rows) if unique else None,
            metadata_on_screen=[
                c.name
                for c in buf.current_columns
                if c.name in _METADATA and c.name != _COUNT and not c.hidden
            ],
            busy=not locked or buf.loading_state.reason is not None,
            streaming=bool(stream is not None and not stream.done),
            arrivals=(
                _source_arrivals(buf, kind, segments)
                if _uses_arrival(buf.current_columns, buf.query.filters)
                else None
            ),
        )
    finally:
        if locked:
            buf._lock.release()


def _delimiter_label(delimiter: Any) -> str:
    if isinstance(delimiter, re.Pattern):
        return "regex"
    names = {",": "comma", "\t": "tab", " ": "space", "  ": "space-aligned"}
    return names.get(delimiter, str(delimiter))


def _filter_label(f: Filter) -> str:
    if f.expr is not None:
        return f"where {f.text}"
    where = f.column if f.column is not None else "any column"
    return f"{where} {'!~' if f.exclude else '=~'} /{f.text}/"


def _example(line: str) -> str:
    line = line.rstrip("\r\n")
    return line if len(line) <= EXAMPLE_WIDTH else line[: EXAMPLE_WIDTH - 1] + "…"


def _strip_non_data(
    s: ViewSnapshot,
) -> tuple[list[str], list[float], int, int, list[str]]:
    """Return (data lines, arrival times, preamble lines, header lines, notes).

    The arrival times are parallel to the data lines, or empty when the view
    does not use them.
    """
    arrivals = s.arrivals or [[] for _ in s.segments]
    if s.source_kind != SOURCE_INPUT:
        # Rows handed down from a view never included the header.
        return (
            [line for seg in s.segments for line in seg],
            [ts for seg in arrivals for ts in seg],
            0,
            0,
            [],
        )

    headered = isinstance(s.delimiter, str) and s.delimiter not in ("raw", "json")
    header = s.header.strip()
    data: list[str] = []
    data_arrivals: list[float] = []
    n_preamble = n_header = 0
    notes: list[str] = []
    for i, (seg, times) in enumerate(zip(s.segments, arrivals)):
        if i == 0 and s.preamble and seg[: len(s.preamble)] == s.preamble:
            seg = seg[len(s.preamble) :]
            times = times[len(s.preamble) :]
            n_preamble = len(s.preamble)
        if headered and seg:
            # The header is usually the first line, but lines above it that
            # the view kept as (unparsed) data stay in the count as data.
            at = next(
                (
                    n
                    for n, line in enumerate(seg[:HEADER_SEARCH_LINES])
                    if line.strip() == header
                ),
                None,
            )
            if at is not None:
                seg = seg[:at] + seg[at + 1 :]
                times = times[:at] + times[at + 1 :]
                n_header += 1
            elif i == 0:
                notes.append(
                    "the header line was not found in the input, "
                    "so every line was counted as data"
                )
        data.extend(seg)
        data_arrivals.extend(times)
    return data, data_arrivals, n_preamble, n_header, notes


def reconcile(s: ViewSnapshot) -> dict[str, Any]:
    """Recount the view from its source lines and compare with what it shows.

    Returns a JSON-ready dict.  ``reconciles`` is True when the recount and the
    screen agree, False when they do not, and None when the comparison could
    not be made (``unverified`` says why).
    """
    return _recount(s)[0]


def _recount(s: ViewSnapshot) -> tuple[dict[str, Any], list[str]]:
    """The result of `reconcile`, and the problems late lines cannot explain.

    The source lines are copied before the view is read, so a view that is
    behind its input shows too little, never too much.
    """
    surplus: list[str] = []
    steps: list[dict[str, Any]] = []
    notes: list[str] = []
    unverified: list[str] = []
    problems: list[str] = []

    data, arrivals, n_preamble, n_header, strip_notes = _strip_non_data(s)
    notes.extend(strip_notes)
    remaining = s.source_lines

    def drop(step: str, detail: str, dropped: int, **extra: Any) -> None:
        nonlocal remaining
        steps.append(
            {
                "step": step,
                "detail": detail,
                "rows_in": remaining,
                "rows_out": remaining - dropped,
                "dropped": dropped,
                **extra,
            }
        )
        remaining -= dropped

    if n_preamble:
        drop("preamble", "lines before the header", n_preamble)
    if n_header:
        drop("header", "column names", n_header)

    if s.delimiter == "json":
        flattened = flatten_json_lines(data)
        if flattened is not data:
            notes.append(
                f"the input is one JSON document: {len(data):,} lines hold "
                f"{len(flattened):,} records"
            )
            remaining += len(flattened) - len(data)
            data = flattened
            # One document has one arrival time, if it was read in one go
            arrivals = arrivals[:1] * len(data) if len(set(arrivals)) == 1 else []

    columns = s.columns
    expected = len(
        [c for c in columns if c.name not in _METADATA and c.aggregate is None]
    )
    # Parsed cells have no count cell; the view's positions include it
    shift = 1 if any(c.name == _COUNT for c in columns) else 0
    data_idx = {c.name: c.data_position for c in columns}

    def lookup(name: str, _render: bool = False) -> int | None:
        return data_idx.get(name)

    # Filters on metadata (arrival time, source label, count) depend on values
    # that are not in the source lines; they are reported, not recounted.
    countable = [f for f in s.filters if f.column not in _METADATA]
    for f in s.filters:
        if f.column in _METADATA:
            unverified.append(
                f"a filter on '{f.column}' cannot be recounted from the source lines"
            )
    if s.metadata_on_screen and any(f.any_column for f in s.filters):
        countable = [f for f in countable if not f.any_column]
        unverified.append(
            "an any-column filter also searches "
            + " and ".join(f"'{m}'" for m in s.metadata_on_screen)
            + ", which cannot be recounted from the source lines"
        )
    by_arrival = arrival_columns(columns)
    with_arrival = _uses_arrival(columns, s.filters)
    if with_arrival and len(arrivals) != len(data):
        with_arrival = False
        countable = [
            f
            for f in countable
            if f.column not in by_arrival
            and not f.any_column
            and not (
                f.expr is not None and (by_arrival | {_ARRIVAL}) & set(f.expr.columns)
            )
        ]
        unverified.append(
            "the view uses the time each row arrived, which was not recorded "
            "for every line of the input"
        )
    arrival_cell_at = frozenset({data_idx[_ARRIVAL]} if _ARRIVAL in data_idx else ())
    if s.time_window:
        unverified.append(
            "a time window is active, and arrival times are not part of the source lines"
        )

    # One entry per distinct (pattern, source column) extract.
    extracts: dict[tuple[str, str], dict[str, Any]] = {}
    for c in columns:
        if isinstance(c.delimiter, re.Pattern) and c.col_ref is not None:
            ref_pos = next(
                (r.data_position for r in columns if r.name == c.col_ref), None
            )
            if ref_pos is None:
                continue
            entry = extracts.setdefault(
                (c.delimiter.pattern, c.col_ref),
                {"pattern": c.delimiter, "idx": ref_pos - shift, "columns": [], "n": 0},
            )
            entry["columns"].append(c.name)

    group_idx = [data_idx[name] - shift for name in s.unique if name in data_idx]
    groups: Counter[tuple[str, ...]] = Counter()
    # A second pass over the cells of each group, for the aggregate columns
    agg_plan, agg_targets = plan_aggregates(columns)
    agg_plan = [(idx - shift, track) for idx, track in agg_plan]
    agg_groups: dict[tuple[str, ...], list[Accumulator]] = {}
    n_unparsed = n_blank = 0
    unparsed_examples: list[str] = []
    filter_drops = [0] * len(countable)
    # Rows an expression filter left out because it could not be evaluated
    # (text where a number was needed, an empty cell), per filter.
    not_evaluated = [0] * len(countable)
    not_evaluated_examples: list[list[str]] = [[] for _ in countable]
    # Computed columns.  An empty cell in a number or a condition means
    # "could not be evaluated"; text may be empty in its own right, so there
    # the expression is asked again.
    expr_columns = [
        {
            "name": c.name,
            "expr": c.expr,
            "idx": c.data_position - shift,
            "ask": c.expr.kind not in (NUM, BOOL),
        }
        for c in columns
        if c.expr is not None and (with_arrival or c.name not in by_arrival)
    ]
    expr_empty = [0] * len(expr_columns)
    kept = 0
    delimiter, positions = s.delimiter, s.column_positions

    for n_line, line in enumerate(data):
        arrival = format_arrival(arrivals[n_line]) if with_arrival else None
        try:
            cells = split_line(
                line, delimiter, columns, column_positions=positions, arrival=arrival
            )
        except _PARSE_ERRORS:
            cells = None
        if cells is None or len(cells) != expected:
            n_unparsed += 1
            if not line.strip():
                n_blank += 1
            elif len(unparsed_examples) < MAX_EXAMPLES:
                unparsed_examples.append(_example(line))
            continue
        if arrival is not None:
            cells.append(arrival)  # expressions look it up by its position
        if countable:
            rejected = first_rejecting_filter(
                cells,
                countable,
                lookup,
                adjust_for_count=True,
                has_unique_columns=bool(shift),
                any_column_skip=arrival_cell_at,
            )
            if rejected is not None:
                filter_drops[rejected] += 1
                expr = countable[rejected].expr
                if (
                    expr is not None
                    and expr.evaluate(cell_getter(cells, lookup, shift)) is None
                ):
                    not_evaluated[rejected] += 1
                    if len(not_evaluated_examples[rejected]) < MAX_EXAMPLES:
                        not_evaluated_examples[rejected].append(_example(line))
                continue
        kept += 1
        for n, entry in enumerate(expr_columns):
            if cells[entry["idx"]] == "" and (
                not entry["ask"]
                or entry["expr"].evaluate(cell_getter(cells, lookup, shift)) is None
            ):
                expr_empty[n] += 1
        for entry in extracts.values():
            if entry["pattern"].match(cells[entry["idx"]]) is None:
                entry["n"] += 1
        if s.unique:
            key = tuple(cells[i] for i in group_idx)
            groups[key] += 1
            if agg_targets:
                accumulators = agg_groups.get(key)
                if accumulators is None:
                    accumulators = agg_groups[key] = [
                        Accumulator(track) for _, track in agg_plan
                    ]
                for acc, (idx, _) in zip(accumulators, agg_plan):
                    acc.add(cells[idx])

    detail = f"split on {_delimiter_label(delimiter)}"
    extra: dict[str, Any] = {}
    if n_blank:
        extra["blank"] = n_blank
    if unparsed_examples:
        extra["examples"] = unparsed_examples
    drop("parse", detail, n_unparsed, **extra)
    for i, (f, n) in enumerate(zip(countable, filter_drops)):
        extra = {}
        if not_evaluated[i]:
            extra["not_evaluated"] = not_evaluated[i]
            extra["examples"] = not_evaluated_examples[i]
        drop("filter", _filter_label(f), n, **extra)

    for entry, n in zip(expr_columns, expr_empty):
        if n:
            notes.append(
                f"column '{entry['name']}' = {entry['expr'].source}: could not be "
                f"evaluated for {n:,} of {kept:,} rows, which have an empty value"
            )

    for entry in extracts.values():
        if entry["n"]:
            cols = ", ".join(f"'{c}'" for c in entry["columns"])
            notes.append(
                f"extract {cols}: {entry['n']:,} of {kept:,} rows did not match "
                "the pattern and have an empty value"
            )

    expected_rows = kept
    if s.time_window:
        # The live view is the only witness for this step.
        after = s.shown_count_sum if s.unique else s.shown_rows
        if after is not None:
            steps.append(
                {
                    "step": "time_window",
                    "detail": "rows outside the window",
                    "rows_in": kept,
                    "rows_out": after,
                    "dropped": kept - after,
                    "verified": False,
                }
            )
    if s.unique:
        expected_rows = len(groups)
        steps.append(
            {
                "step": "group",
                "detail": "by " + ", ".join(s.unique),
                "rows_in": kept,
                "groups": len(groups),
            }
        )

    if not unverified:
        if s.shown_rows != expected_rows:
            what = "groups" if s.unique else "rows"
            problems.append(
                f"the view shows {s.shown_rows:,} {what}, the recount gives {expected_rows:,}"
            )
            if s.shown_rows > expected_rows:
                surplus.append(problems[-1])
        if s.unique:
            if s.shown_count_sum is not None and s.shown_count_sum != kept:
                problems.append(
                    f"the counts on screen sum to {s.shown_count_sum:,}, "
                    f"but {kept:,} rows reached the grouping step"
                )
                if s.shown_count_sum > kept:
                    surplus.append(problems[-1])
            live = {k: v for k, v in (s.live_group_counts or {}).items() if v}
            if live and s.shown_rows > len(live):
                surplus.append(
                    f"the view has {s.shown_rows:,} rows for {len(live):,} groups"
                )
            if live != dict(groups):
                differing = [
                    k
                    for k in sorted(set(live) | set(groups))
                    if live.get(k, 0) != groups.get(k, 0)
                ]
                over = [k for k in differing if live.get(k, 0) > groups.get(k, 0)]
                for keys, found in ((differing, problems), (over, surplus)):
                    if keys:
                        found.append(
                            "group counts differ: "
                            + _some(
                                f"'{', '.join(k)}': view {live.get(k, 0):,}, "
                                f"recount {groups.get(k, 0):,}"
                                for k in keys
                            )
                        )

    aggregates: list[dict[str, Any]] = []
    if s.unique and agg_targets:
        aggregates = left_out(
            numeric_aggregates(columns, agg_targets), agg_groups.values()
        )
        for entry in aggregates:
            notes.extend(left_out_messages(entry))
        if not unverified:
            for col, (_, n, function) in zip(aggregate_columns(columns), agg_targets):
                shown = (s.shown_aggregates or {}).get(col.name, {})
                recount = {
                    key: accumulators[n].text(function) if n >= 0 else ""
                    for key, accumulators in agg_groups.items()
                }
                differing = [
                    k
                    for k in sorted(set(shown) | set(recount))
                    if shown.get(k) != recount.get(k)
                ]
                # A group with every line counted has nothing left to wait for
                complete = [k for k in differing if live.get(k) == groups.get(k)]
                for keys, found in ((differing, problems), (complete, surplus)):
                    if keys:
                        found.append(
                            f"{col.name} differs: "
                            + _some(
                                f"'{', '.join(k)}': view {shown.get(k, '')!r}, "
                                f"recount {recount.get(k, '')!r}"
                                for k in keys
                            )
                        )

    if s.source_kind == SOURCE_VIEW:
        notes.append(
            "this view is not tied to an input, so only the rows it still holds "
            "were recounted; rows removed before it was built are not traced"
        )
    elif s.source_kind == SOURCE_PARENT:
        notes.append(
            "recounted from the rows of the view this one was derived from, "
            "not from the original input"
        )

    result: dict[str, Any] = {
        "source": {"kind": s.source_kind, "lines": s.source_lines},
        "steps": steps,
        "expected": {"rows": expected_rows},
        "shown": {"rows": s.shown_rows},
        "reconciles": None if unverified else not problems,
        "problems": problems,
        "unverified": unverified,
        "notes": notes,
    }
    if aggregates:
        result["aggregates"] = aggregates
    if s.unique:
        result["expected"]["sum_of_counts"] = kept
        result["shown"]["sum_of_counts"] = s.shown_count_sum
    return result, surplus


def _some(parts: Iterable[str]) -> str:
    """The first few of a list of differences, and how many more there are."""
    parts = list(parts)
    more = len(parts) - MAX_GROUP_DIFFS
    return "; ".join(parts[:MAX_GROUP_DIFFS]) + (
        f"; and {more:,} more" if more > 0 else ""
    )


def account(
    take_snapshot: Callable[[], ViewSnapshot],
    attempts: int = 3,
    delay: float = 0.25,
    first: ViewSnapshot | None = None,
) -> dict[str, Any]:
    """Snapshot and reconcile, retrying while input is still arriving.

    A mismatch seen mid-update is not evidence of a wrong view: it may only be
    behind its input.  It is reported as a failure when the view is idle and
    either the input did not grow between the last two attempts, or both times
    the view had something that lines still to come cannot explain, such as a
    group counted too often.  Otherwise the result is "not verified".
    """
    previous_lines = -1
    surplus: list[str] = []
    for attempt in range(attempts):
        snap = first if first is not None and attempt == 0 else take_snapshot()
        had_surplus = bool(surplus)
        result, surplus = _recount(snap)
        if snap.busy:  # the rows and the counts may be from different moments
            surplus = []
        if result["reconciles"] is not False or not snap.in_flux:
            return result
        settled = not snap.busy and snap.source_lines == previous_lines
        previous_lines = snap.source_lines
        if attempt < attempts - 1:
            time.sleep(delay)
    if settled:
        return result
    if surplus and had_surplus:
        result["problems"] = surplus
        return result
    result["reconciles"] = None
    result["unverified"] = [
        "input was still arriving while counting ("
        + "; ".join(result["problems"])
        + ")"
    ]
    result["problems"] = []
    return result


def _fingerprint(s: ViewSnapshot) -> tuple:
    return (
        s.source_kind,
        s.source_lines,
        repr(s.delimiter),
        repr(s.columns),
        repr(s.filters),
        tuple(s.unique),
        s.time_window,
        s.shown_rows,
        s.shown_count_sum,
        hash(frozenset((s.live_group_counts or {}).items())),
    )


def account_buffer(
    buf: NlessBuffer, on_ui: Callable[[Callable[[], Any]], Any]
) -> dict[str, Any]:
    """Account for a live buffer from a worker thread.

    *on_ui* runs a callable on the UI thread and returns its result.  The
    result is cached on the buffer until its input, definition or display
    changes, so asking twice costs one recount.
    """

    def take() -> ViewSnapshot:
        return on_ui(lambda: snapshot(buf))

    snap = take()
    fingerprint = _fingerprint(snap)
    cached = buf._accounting_cache
    if cached is not None and cached[0] == fingerprint:
        return cached[1]
    result = account(take, first=snap)
    # The fingerprint covers the input size, so a result for a view that is
    # still receiving input is reused only until the next line arrives.
    if not snap.busy and result["reconciles"] is not None:
        buf._accounting_cache = (fingerprint, result)
    return result


def _n(count: int, word: str) -> str:
    return f"{count:,} {word}" if count == 1 else f"{count:,} {word}s"


def summary(result: dict[str, Any]) -> str:
    """One line: does the view add up."""
    shown = result["shown"]
    if "sum_of_counts" in shown and shown["sum_of_counts"] is not None:
        what = f"{_n(shown['rows'], 'group')}, counts sum to {shown['sum_of_counts']:,}"
    else:
        what = _n(shown["rows"], "row")
    if result["reconciles"] is True:
        return f"✓ reconciles: view shows {what}"
    if result["reconciles"] is False:
        return "✗ DOES NOT RECONCILE: " + "; ".join(result["problems"])
    return f"? not verified ({what}): " + "; ".join(result["unverified"])


def format_accounting(result: dict[str, Any]) -> list[str]:
    """Render an accounting result as plain text lines."""
    source = result["source"]
    origin = {
        SOURCE_INPUT: "lines read from the input",
        SOURCE_PARENT: "rows in the parent view",
        SOURCE_VIEW: "rows held by this view",
    }[source["kind"]]
    if source["lines"] == 1:
        origin = origin.replace("lines", "line").replace("rows", "row")
    lines = [f"{source['lines']:,} {origin}"]
    for step in result["steps"]:
        if step["step"] == "group":
            lines.append(
                f"  {_n(step['rows_in'], 'row')} → {_n(step['groups'], 'group')} "
                f"{step['detail']}"
            )
            continue
        if step["step"] == "parse" and not step["dropped"]:
            continue
        label = {
            "preamble": "preamble",
            "header": "header",
            "parse": "not parsed into columns",
            "filter": "filter " + step["detail"],
            "time_window": "outside the time window (not verified)",
        }[step["step"]]
        if step.get("blank"):
            label += f", {step['blank']:,} of them blank"
        if step.get("not_evaluated"):
            label += f", {step['not_evaluated']:,} of them could not be evaluated"
        lines.append(f"  −{step['dropped']:,} {label}  → {step['rows_out']:,} left")
        for example in step.get("examples", []):
            lines.append(f"      e.g. {example}")
    lines.extend(f"  note: {n}" for n in result["notes"])
    lines.append(summary(result))
    return lines
