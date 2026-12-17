"""Per-group aggregates for grouped (pivot) views.

A grouped view counts the rows of each group.  An aggregate adds a column that
says something else about those rows: ``sum(amount)``, ``avg(amount)``,
``min(amount)``, ``max(amount)`` or ``distinct(region)``.

``sum``, ``avg``, ``min`` and ``max`` use the cells that are numbers, in exact
decimal arithmetic, so a sum is the sum of the cells as written.  A cell that
is not a number is left out and counted, per group, as empty or as something
else: a total that leaves ``$5`` or ``N/A`` out must be able to say so.

``distinct`` counts the different cell texts in the group, an empty cell being
one of them.
"""

from __future__ import annotations

import re
import threading
from dataclasses import dataclass
from decimal import Context, Decimal, Inexact
from typing import TYPE_CHECKING, Any, Iterable

from .dataprocessing import _looks_numeric, to_decimal
from .operations import round_average
from .types import Column, ColumnType, MetadataColumn

if TYPE_CHECKING:
    from .buffer import NlessBuffer

FUNCTIONS = ("sum", "avg", "min", "max", "distinct")
NUMERIC_FUNCTIONS = frozenset({"sum", "avg", "min", "max"})

SUM_DIGITS = 200  # a sum is exact up to this many digits
MEAN_DIGITS = 50

_AGGREGATE_RE = re.compile(r"\s*([A-Za-z]+)\s*\((.*)\)\s*", re.DOTALL)
_local = threading.local()
_METADATA = frozenset(mc.value for mc in MetadataColumn)


class AggregateError(ValueError):
    """An aggregate that cannot be read or cannot be added to the view."""


@dataclass(frozen=True)
class GroupAggregate:
    """One aggregate column: *function* over the cells of *column* in a group."""

    function: str
    column: str

    @property
    def name(self) -> str:
        return f"{self.function}({self.column})"


def parse_aggregate(text: str) -> GroupAggregate:
    """Read ``sum(amount)``.  Raises AggregateError when it is not one."""
    m = _AGGREGATE_RE.fullmatch(text)
    if m is None:
        raise AggregateError(
            f"'{text.strip()}' is not an aggregate: write it like sum(amount), "
            f"with one of {', '.join(FUNCTIONS)}"
        )
    function, column = m.group(1).lower(), m.group(2).strip()
    if function not in FUNCTIONS:
        raise AggregateError(
            f"no aggregate called '{m.group(1)}' (there are {', '.join(FUNCTIONS)})"
        )
    if not column:
        raise AggregateError(f"{function}() needs a column, like {function}(amount)")
    return GroupAggregate(function, column)


def split_aggregates(text: str) -> list[str]:
    """Split ``sum(a), avg(b)`` at the commas that are outside parentheses."""
    parts, depth, start = [], 0, 0
    for i, ch in enumerate(text):
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(depth - 1, 0)
        elif ch == "," and depth == 0:
            parts.append(text[start:i])
            start = i + 1
    parts.append(text[start:])
    return [p.strip() for p in parts if p.strip()]


def _contexts() -> tuple[Context, Context]:
    """This thread's contexts for sums and for means."""
    pair = getattr(_local, "contexts", None)
    if pair is None:
        pair = _local.contexts = (
            Context(prec=SUM_DIGITS, traps=[]),
            Context(prec=MEAN_DIGITS, traps=[]),
        )
    return pair


def number_text(value: Decimal) -> str:
    """Every digit of *value*, written plainly so it still reads as a number."""
    if value.is_finite() and value and not -60 < value.adjusted() < 60:
        return f"{value.normalize():E}"  # 1e300 is not written out in full
    return f"{value:f}"


class Accumulator:
    """What the aggregates of one column need to know about one group.

    Cells are added one at a time, so a view that is still receiving rows
    keeps its aggregates up to date without going back over the group.
    """

    __slots__ = (
        "numbers",
        "total",
        "exact",
        "minimum",
        "maximum",
        "places",
        "blank",
        "other",
        "example",
        "values",
    )

    def __init__(self, track_values: bool = False) -> None:
        self.numbers = 0  # cells that are numbers
        self.total = Decimal(0)
        self.exact = True  # False once the sum needed more than SUM_DIGITS
        self.minimum = Decimal(0)  # of the numbers, once there is one
        self.maximum = Decimal(0)
        self.places = 0  # the most decimal places any number was written with
        self.blank = 0  # empty cells
        self.other = 0  # cells that are neither empty nor a number
        self.example: str | None = None  # the first such cell
        self.values: set[str] | None = set() if track_values else None

    def add(self, cell: str) -> None:
        if self.values is not None:
            self.values.add(str(cell))
        if not _looks_numeric(cell):
            if cell.strip():
                self.other += 1
                if self.example is None:
                    self.example = str(cell)
            else:
                self.blank += 1
            return
        number = to_decimal(cell)
        sums, _ = _contexts()
        self.total = sums.add(self.total, number)
        if sums.flags[Inexact]:
            self.exact = False
            sums.clear_flags()
        if self.numbers == 0:
            self.minimum = self.maximum = number
        elif number < self.minimum:
            self.minimum = number
        elif number > self.maximum:
            self.maximum = number
        self.numbers += 1
        exponent = number.as_tuple().exponent
        if isinstance(exponent, int) and -exponent > self.places:
            self.places = -exponent

    def text(self, function: str) -> str:
        """The cell for *function*; empty when the group has no number to use."""
        if function == "distinct":
            return str(len(self.values or ()))
        if not self.numbers:
            return ""
        if function == "sum":
            return number_text(self.total)
        if function == "min":
            return number_text(self.minimum)
        if function == "max":
            return number_text(self.maximum)
        _, means = _contexts()
        mean = means.divide(self.total, Decimal(self.numbers))
        return number_text(round_average(mean, self.places))


def aggregate_columns(columns: list[Column]) -> list[Column]:
    """The aggregate columns among *columns*, in the order of their cells."""
    return sorted(
        (c for c in columns if c.aggregate is not None),
        key=lambda c: c.data_position,
    )


def check_group_aggregate(buf: NlessBuffer, agg: GroupAggregate) -> None:
    """Raise AggregateError when *agg* cannot be added to this view."""
    if not buf.query.unique_column_names:
        raise AggregateError(
            f"{agg.name} needs groups: group the view by a column first"
        )
    by_name = {c.name: c for c in buf.current_columns}
    source = by_name.get(agg.column)
    if source is None:
        raise AggregateError(f"{agg.name}: no column '{agg.column}'")
    if source.aggregate is not None or source.name in _METADATA:
        raise AggregateError(
            f"{agg.name}: '{agg.column}' is a column nless adds, not one of the data"
        )
    if agg.name in by_name:
        raise AggregateError(f"{agg.name} is already shown")


def add_group_aggregate(buf: NlessBuffer, agg: GroupAggregate) -> Column:
    """Add an aggregate column to a grouped view.

    Its cells go at the end of each row; on screen it follows the group keys
    and any aggregates already there.  Raises AggregateError when it cannot
    be added.
    """
    check_group_aggregate(buf, agg)
    columns = buf.current_columns
    # After the pinned columns (the count and the keys) and earlier aggregates
    before = [c for c in columns if c.pinned or c.aggregate is not None]
    render_position = max((c.render_position for c in before), default=-1) + 1
    for col in columns:
        if col.render_position >= render_position:
            col.render_position += 1
    column = Column(
        name=agg.name,
        labels=set(),
        render_position=render_position,
        data_position=max((c.data_position for c in columns), default=-1) + 1,
        hidden=False,
        computed=True,
        # Every aggregate is a number or empty, whatever the first rows hold
        type_override=ColumnType.NUMERIC,
        aggregate=agg,
    )
    columns.append(column)
    buf._rebuild_column_caches()
    return column


def remove_group_aggregates(buf: NlessBuffer) -> None:
    """Take the aggregate columns away, as when a view stops being grouped."""
    removed = aggregate_columns(buf.current_columns)
    if not removed:
        return
    names = {c.name for c in removed}
    kept = [c for c in buf.current_columns if c.aggregate is None]
    for gone in sorted(removed, key=lambda c: c.render_position, reverse=True):
        for col in kept:
            if col.render_position > gone.render_position:
                col.render_position -= 1
    for gone in sorted(removed, key=lambda c: c.data_position, reverse=True):
        for col in kept:
            if col.data_position > gone.data_position:
                col.data_position -= 1
    buf.current_columns = kept
    if buf.query.sort_column in names:
        buf.query.sort_column = None
    buf._rebuild_column_caches()


def left_out(
    names_by_plan: dict[int, list[str]],
    groups: Iterable[list[Accumulator]],
) -> list[dict[str, Any]]:
    """Per aggregated column, the cells its numeric aggregates could not use.

    *names_by_plan* is :func:`numeric_aggregates`; *groups* holds each group's
    accumulators.  One entry per column with at least one cell that is not a
    number: how many are empty, how many are something else, how many groups
    that touches and one such cell.  ``rounded`` counts the groups whose sum
    has more than SUM_DIGITS digits and is therefore not exact.
    """
    totals = {
        n: {
            "aggregates": names,
            "empty": 0,
            "not_numbers": 0,
            "groups": 0,
            "example": None,
            "rounded": 0,
        }
        for n, names in names_by_plan.items()
    }
    for accumulators in groups:
        for n, entry in totals.items():
            acc = accumulators[n]
            entry["empty"] += acc.blank
            entry["not_numbers"] += acc.other
            entry["groups"] += bool(acc.other)
            entry["rounded"] += not acc.exact
            if entry["example"] is None:
                entry["example"] = acc.example
    return [
        e for e in totals.values() if e["empty"] or e["not_numbers"] or e["rounded"]
    ]


def numeric_aggregates(
    columns: list[Column], targets: list[tuple[int, int, str]]
) -> dict[int, list[str]]:
    """The names of the sum, avg, min and max columns, by index in the plan."""
    index = {position: n for position, n, _ in targets}
    result: dict[int, list[str]] = {}
    for col in aggregate_columns(columns):
        n = index.get(col.data_position, -1)
        if col.aggregate.function in NUMERIC_FUNCTIONS and n >= 0:
            result.setdefault(n, []).append(col.name)
    return result


def plan_aggregates(
    columns: list[Column],
) -> tuple[list[tuple[int, bool]], list[tuple[int, int, str]]]:
    """Work out, from the columns, what to accumulate and where it goes.

    Returns the plan, one ``(data position of the aggregated column, whether
    its distinct values are needed)`` per aggregated column, and the targets,
    one ``(data position, index in the plan, function)`` per aggregate column
    in the order of their cells.  The index is -1 when the aggregated column
    is gone.  Aggregates of the same column share one accumulator per group.
    """
    positions = {c.name: c.data_position for c in columns}
    plan: list[tuple[int, bool]] = []
    targets: list[tuple[int, int, str]] = []
    by_source: dict[str, int] = {}
    for col in aggregate_columns(columns):
        agg = col.aggregate
        source = positions.get(agg.column)
        if source is None:
            targets.append((col.data_position, -1, agg.function))
            continue
        n = by_source.setdefault(agg.column, len(plan))
        if n == len(plan):
            plan.append((source, False))
        if agg.function == "distinct":
            plan[n] = (source, True)
        targets.append((col.data_position, n, agg.function))
    return plan, targets


def left_out_messages(entry: dict[str, Any]) -> list[str]:
    """Sentences about what an aggregate could not use, most serious first.

    Empty cells are part of most data and are only mentioned; text where a
    number was expected changes what a total means.
    """
    names = ", ".join(entry["aggregates"])
    messages = []
    n = entry["not_numbers"]
    if n:
        groups = entry["groups"]
        cells = "1 cell is not a number" if n == 1 else f"{n:,} cells are not numbers"
        messages.append(
            f"{names}: {cells} and {'is' if n == 1 else 'are'} left out "
            f"(in {groups:,} group{'s' if groups != 1 else ''}, "
            f"e.g. '{entry['example']}')"
        )
    if entry["rounded"]:
        groups = entry["rounded"]
        messages.append(
            f"{names}: the sum of {groups:,} group{'s' if groups != 1 else ''} has "
            f"more than {SUM_DIGITS} digits and is rounded"
        )
    if entry["empty"]:
        n = entry["empty"]
        messages.append(f"{names}: {n:,} empty cell{'s' if n != 1 else ''} left out")
    return messages
