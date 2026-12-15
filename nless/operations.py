"""Module-level operations that act on NlessBuffer instances."""

from __future__ import annotations

import csv
import json
import os
from collections import defaultdict
from dataclasses import dataclass, replace
from decimal import Decimal, Inexact, localcontext
from typing import IO, TYPE_CHECKING

from .dataprocessing import _looks_numeric, to_decimal
from .types import Column, MetadataColumn

if TYPE_CHECKING:
    from .buffer import NlessBuffer


def handle_mark_unique(new_buffer: NlessBuffer, new_unique_column_name: str) -> None:
    if new_unique_column_name == MetadataColumn.COUNT.value:
        return

    # By name, not through the buffer's position cache: adding the first key
    # inserts the count column, and a second key added before the cache is
    # rebuilt would be looked up one column to the left.
    new_unique_column = next(
        (c for c in new_buffer.current_columns if c.name == new_unique_column_name),
        None,
    )

    if new_unique_column is None or new_unique_column.aggregate is not None:
        # An aggregate is worked out from the groups; it cannot make them
        return

    new_buffer.query.count_by_column_key = defaultdict(lambda: 0)

    if (
        new_unique_column_name in new_buffer.query.unique_column_names
        and new_buffer.first_row_parsed
    ):
        new_buffer.query.unique_column_names.remove(new_unique_column_name)
        if new_buffer.query.sort_column in [
            metadata.value for metadata in MetadataColumn
        ]:
            new_buffer.query.sort_column = None
        new_unique_column.labels.discard("U")
        if not new_buffer.query.unique_column_names:
            # Without groups there is nothing for an aggregate to be of
            from .aggregates import remove_group_aggregates

            remove_group_aggregates(new_buffer)
    else:
        new_buffer.query.unique_column_names.add(new_unique_column_name)
        new_unique_column.labels.add("U")

    if len(new_buffer.query.unique_column_names) == 0:
        new_buffer.current_columns = [
            replace(
                c,
                render_position=c.render_position - 1,
                data_position=c.data_position - 1,
            )
            for c in new_buffer.current_columns
            if c.name != MetadataColumn.COUNT.value
        ]
    elif MetadataColumn.COUNT.value not in [c.name for c in new_buffer.current_columns]:
        new_buffer.current_columns = [
            replace(
                c,
                render_position=c.render_position + 1,
                data_position=c.data_position + 1,
            )
            for c in new_buffer.current_columns
        ]
        new_buffer.current_columns.insert(
            0,
            Column(
                name=MetadataColumn.COUNT.value,
                labels=set(),
                render_position=0,
                data_position=0,
                hidden=False,
                pinned=True,
                computed=True,
            ),
        )

    pinned_columns_visible = len(
        [c for c in new_buffer.current_columns if c.pinned and not c.hidden]
    )
    if new_unique_column_name in new_buffer.query.unique_column_names:
        old_position = new_unique_column.render_position
        for col in new_buffer.current_columns:
            col_name = col.name
            if col_name == new_unique_column_name:
                col.render_position = (
                    pinned_columns_visible  # bubble to just after last pinned column
                )
                col.pinned = True
            elif (
                col_name != new_unique_column_name
                and col.render_position <= old_position
                and col.name not in [mc.value for mc in MetadataColumn]
                and not col.pinned
            ):
                col.render_position += 1  # shift right to make space
    else:
        old_position = new_unique_column.render_position
        pinned_columns_visible -= 1
        for col in new_buffer.current_columns:
            col_name = col.name
            if col_name == new_unique_column_name:
                col.pinned = False
                col.render_position = (
                    pinned_columns_visible if pinned_columns_visible > 0 else 0
                )
            elif col.pinned and col.render_position >= old_position:
                col.render_position -= 1

    # Hide non-key columns when pivot is active; restore when cleared
    metadata_names = {mc.value for mc in MetadataColumn}
    if new_buffer.query.unique_column_names:
        for col in new_buffer.current_columns:
            col_name = col.name
            if (
                col_name not in new_buffer.query.unique_column_names
                and col_name not in metadata_names
                and col.aggregate is None
                and not col.hidden
            ):
                col.hidden = True
                new_buffer._pivot_hidden_columns.add(col_name)
    else:
        for col in new_buffer.current_columns:
            col_name = col.name
            if col_name in new_buffer._pivot_hidden_columns:
                col.hidden = False
        new_buffer._pivot_hidden_columns.clear()


def write_rows_to_fd(
    headers: list[str], rows: list[list[str]], fd: IO[str], output_format: str = "csv"
) -> None:
    """Write pre-cleaned headers and rows to fd in the requested format."""
    if output_format == "json":
        for row in rows:
            fd.write(json.dumps(dict(zip(headers, row))) + "\n")
    elif output_format == "raw":
        for row in rows:
            fd.write("\t".join(row) + "\n")
    elif output_format == "markdown":
        col_widths = [len(h) for h in headers]
        for row in rows:
            for i, cell in enumerate(row):
                col_widths[i] = max(col_widths[i], len(cell))
        sep = "| " + " | ".join("-" * w for w in col_widths) + " |\n"
        fd.write(
            "| " + " | ".join(h.ljust(w) for h, w in zip(headers, col_widths)) + " |\n"
        )
        fd.write(sep)
        for row in rows:
            fd.write(
                "| "
                + " | ".join(cell.ljust(col_widths[i]) for i, cell in enumerate(row))
                + " |\n"
            )
    elif output_format == "html":
        fd.write("<table>\n")
        fd.write(
            "<thead>\n<tr>"
            + "".join(f"<th>{h}</th>" for h in headers)
            + "</tr>\n</thead>\n"
        )
        fd.write("<tbody>\n")
        for row in rows:
            fd.write("<tr>" + "".join(f"<td>{cell}</td>" for cell in row) + "</tr>\n")
        fd.write("</tbody>\n</table>\n")
    else:
        delim = "\t" if output_format == "tsv" else ","
        writer = csv.writer(fd, delimiter=delim)
        writer.writerow(headers)
        for row in rows:
            writer.writerow(row)


def write_buffer_to_fd(
    current_buffer: NlessBuffer, fd: IO[str], output_format: str = "csv"
) -> None:
    """Write the current buffer contents to a file descriptor.

    Unlike write_buffer, this does not wait for app.is_running — it writes
    immediately, intended for use during app exit (pipe output).
    """
    headers = current_buffer._get_visible_column_labels()
    rows = [[str(cell) for cell in row] for row in current_buffer.displayed_rows]
    try:
        write_rows_to_fd(headers, rows, fd, output_format)
    except BrokenPipeError:
        pass


def _infer_output_format(path: str) -> str:
    """Infer output format from file extension."""
    ext = os.path.splitext(path)[1].lower()
    return {
        ".json": "json",
        ".jsonl": "json",
        ".tsv": "tsv",
        ".csv": "csv",
        ".txt": "raw",
        ".log": "raw",
        ".md": "markdown",
        ".markdown": "markdown",
        ".html": "html",
    }.get(ext, "csv")


def write_buffer(
    current_buffer: NlessBuffer,
    output_path: str,
    output_format: str | None = None,
) -> None:
    if output_path == "-":
        output_path = "/dev/stdout"
        current_buffer.app._exit_event.wait(timeout=30.0)

    if output_format is None:
        output_format = _infer_output_format(output_path)

    with open(output_path, "w") as f:
        write_buffer_to_fd(current_buffer, f, output_format)


@dataclass(frozen=True)
class NumericStatistics:
    """Sum, mean and range of the numeric cells in a list of cells."""

    count: int  # numeric cells; the others are left out
    total: Decimal
    total_exact: bool  # False only when the sum needed more than 200 digits
    mean: Decimal  # to 50 significant digits
    minimum: Decimal
    maximum: Decimal
    decimal_places: int  # the most places any cell was written with


def numeric_statistics(values: list[str]) -> NumericStatistics | None:
    """Statistics over the cells of *values* that are numbers, or None.

    Decimal arithmetic, so the sum is the sum of the cells as written: 0.1 +
    0.2 is 0.3, and a total in the millions keeps its cents.
    """
    numbers = [to_decimal(v) for v in values if _looks_numeric(v)]
    if not numbers:
        return None
    with localcontext() as ctx:
        ctx.prec = 200
        ctx.clear_flags()
        total = sum(numbers, Decimal(0))
        total_exact = not ctx.flags[Inexact]
        ctx.prec = 50
        mean = total / len(numbers)
    places = max(max(-n.as_tuple().exponent, 0) for n in numbers)
    return NumericStatistics(
        count=len(numbers),
        total=total,
        total_exact=total_exact,
        mean=mean,
        minimum=min(numbers),
        maximum=max(numbers),
        decimal_places=places,
    )


def format_statistic(value: Decimal, exact: bool = True) -> str:
    """Every digit of *value*, with thousands separators; ``≈`` if rounded."""
    if value and not -30 < value.adjusted() < 30:
        text = f"{value.normalize():E}"  # 1e300 is not written out in full
    else:
        text = f"{value:,f}"
    return text if exact else f"≈{text}"


def round_average(mean: Decimal, decimal_places: int) -> Decimal:
    """A mean to four more decimal places than the cells (at least six).

    *decimal_places* is the most places any of the cells was written with.
    Trailing zeros are dropped.
    """
    with localcontext() as ctx:
        if mean.adjusted() >= 30:
            ctx.prec = 34
            rounded = +mean
        else:
            ctx.prec = 250
            places = max(decimal_places + 4, 6)
            rounded = mean.quantize(Decimal(1).scaleb(-places))
    text = f"{rounded:f}"
    if "." in text:
        rounded = Decimal(text.rstrip("0").rstrip("."))
    return rounded


def format_average(stats: NumericStatistics) -> str:
    """The mean, rounded as :func:`round_average` does.

    Marked ``≈`` when that is not the whole value, as for 1/3.
    """
    rounded = round_average(stats.mean, stats.decimal_places)
    exact = stats.total_exact and rounded == stats.mean
    return format_statistic(rounded, exact)


def compute_column_aggregations(
    current_buffer: NlessBuffer, column_index: int, column: Column | None = None
) -> str | None:
    """Compute aggregations for a column and return a formatted summary string.

    Returns None if the column has no data. If *column* is provided and its
    effective type is DATETIME, shows Earliest/Latest instead of Min/Max.
    """
    from .dataprocessing import _try_parse_datetime
    from .types import ColumnType

    rows = current_buffer.displayed_rows
    if not rows:
        return None

    raw_values = []
    for row in rows:
        if column_index < len(row):
            raw_values.append(str(row[column_index]))

    if not raw_values:
        return None

    total = len(raw_values)
    distinct = len(set(raw_values))

    effective_type = column.effective_type if column else ColumnType.AUTO
    parts = [f"Count: {total:,}", f"Distinct: {distinct:,}"]

    if effective_type == ColumnType.DATETIME:
        parsed_dates = []
        date_strs = []
        for v in raw_values:
            dt = _try_parse_datetime(v)
            if dt is not None:
                parsed_dates.append(dt)
                date_strs.append(v)
        if parsed_dates:
            earliest_idx = parsed_dates.index(min(parsed_dates))
            latest_idx = parsed_dates.index(max(parsed_dates))
            parts.extend(
                [
                    f"Earliest: {date_strs[earliest_idx]}",
                    f"Latest: {date_strs[latest_idx]}",
                ]
            )
            if len(parsed_dates) < total:
                parts.append(f"({total - len(parsed_dates):,} non-date skipped)")
    else:
        stats = numeric_statistics(raw_values)
        if stats is not None:
            parts.extend(
                [
                    f"Sum: {format_statistic(stats.total, stats.total_exact)}",
                    f"Avg: {format_average(stats)}",
                    f"Min: {format_statistic(stats.minimum)}",
                    f"Max: {format_statistic(stats.maximum)}",
                ]
            )
            if stats.count < total:
                parts.append(f"({total - stats.count:,} non-numeric skipped)")

    return " | ".join(parts)
