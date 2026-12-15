"""Headless batch processing — applies CLI transforms and writes to stdout."""

from __future__ import annotations

import csv
import json
import re
import signal
import sys
from dataclasses import replace

from .dataprocessing import (
    _detect_datetime_format,
    coerce_sort_key,
    infer_column_type,
    match_column_name,
    matches_all_filters,
)
from .operations import write_rows_to_fd
from .delimiter import (
    detect_space_splitting_strategy,
    find_header_index,
    find_preamble_end,
    infer_delimiter,
    split_aligned_row,
    split_by_positions,
    split_line,
)
from .buffer_columns import ColumnMixin
from .input import BOM
from .types import CliArgs, Column, ColumnType


def _read_all_lines(cli_args: CliArgs) -> list[str]:
    """Read all input lines from file or stdin."""
    if cli_args.filename:
        with open(cli_args.filename) as f:
            lines = f.readlines()
    else:
        lines = sys.stdin.readlines()
    # A byte order mark is not part of the first column's name.
    if lines and lines[0].startswith(BOM):
        lines[0] = lines[0][len(BOM) :]
    return lines


def _build_columns(header_cells: list[str]) -> list[Column]:
    """Build a list of Column objects from header cell strings."""
    return ColumnMixin._make_columns(header_cells)


def _col_lookup(columns: list[Column], name: str, _render: bool = False) -> int | None:
    """Look up a column index by name."""
    for c in columns:
        if c.name == name:
            return c.data_position
    return None


def run_batch(cli_args: CliArgs) -> None:
    """Run headless batch processing: read, transform, write to stdout."""
    # Handle SIGPIPE gracefully (e.g. piping to `head`)
    signal.signal(signal.SIGPIPE, signal.SIG_DFL)

    try:
        _run_batch_inner(cli_args)
    except BrokenPipeError:
        # Suppress traceback when downstream closes early
        sys.stderr.close()


def _run_batch_inner(cli_args: CliArgs) -> None:
    lines = _read_all_lines(cli_args)
    if not lines:
        return

    # Raw output mode: pass lines through with minimal processing
    if cli_args.output_format == "raw" or cli_args.raw:
        for line in lines:
            sys.stdout.write(line if line.endswith("\n") else line + "\n")
        return

    # Infer delimiter
    delimiter = cli_args.delimiter
    if delimiter is None:
        sample = [line.rstrip("\n\r") for line in lines[:20]]
        delimiter = infer_delimiter(sample)
    if delimiter is None or delimiter == "raw":
        # Can't parse columns — fall back to raw passthrough
        for line in lines:
            sys.stdout.write(line if line.endswith("\n") else line + "\n")
        return

    # Find header and parse rows
    if delimiter == "json":
        # JSON: header comes from keys of the first object
        header_cells = None
        data_rows = []
        for line in lines:
            stripped = line.rstrip("\n\r")
            if not stripped:
                continue
            cells = split_line(stripped, delimiter, [])
            if header_cells is None:
                header_cells = list(json.loads(stripped).keys())
            data_rows.append(cells)
        if header_cells is None:
            return
        columns = _build_columns(header_cells)
    else:
        sample = [line.rstrip("\n\r") for line in lines[:20]]

        # Detect position-based or max_fields splitting for space delimiters
        column_positions, max_fields = (
            detect_space_splitting_strategy(sample, delimiter)
            if isinstance(delimiter, str)
            else (None, 0)
        )

        # Position-based splitting gives consistent field counts for full-
        # width lines, but short preamble lines still need to be skipped.
        if column_positions:
            header_idx = find_preamble_end(sample)
        else:
            header_idx = find_header_index(sample, delimiter, max_fields=max_fields)

        header_line = lines[header_idx].rstrip("\n\r")
        if column_positions:
            header_cells = split_by_positions(header_line, column_positions)
        elif max_fields and delimiter in (" ", "  "):
            from .delimiter import split_aligned_row_preserve_single_spaces

            split_fn = (
                split_aligned_row
                if delimiter == " "
                else split_aligned_row_preserve_single_spaces
            )
            header_cells = [
                txt.replace("\t", "  ").strip()
                for txt in split_fn(header_line, max_fields=max_fields)
            ]
        else:
            header_cells = split_line(header_line, delimiter, [])
        columns = _build_columns(header_cells)

        # A line is a row when it splits into as many cells as the header,
        # the rule the TUI uses.  Other lines are left out and reported, not
        # padded or cut to fit.
        data_rows = []
        left_out = 0
        first_left_out = 0
        for line_no, line in enumerate(lines[header_idx + 1 :], header_idx + 2):
            stripped = line.rstrip("\n\r")
            if not stripped.strip():
                continue
            try:
                cells = split_line(
                    stripped, delimiter, columns, column_positions=column_positions
                )
            except (csv.Error, ValueError):
                cells = None
            if cells is None or len(cells) != len(columns):
                left_out += 1
                first_left_out = first_left_out or line_no
                continue
            data_rows.append(cells)
        if left_out:
            print(
                f"nless: {left_out} line{'s' if left_out != 1 else ''} left out: "
                f"not {len(columns)} column{'s' if len(columns) != 1 else ''} "
                f"like the header (first: line {first_left_out})",
                file=sys.stderr,
            )

    # A column name that does not exist is a mistake to stop on: carrying on
    # would give output that looks like an answer.
    names = [c.name for c in columns]

    def column_named(name: str) -> str:
        match = match_column_name(name, names)
        if match is None:
            sys.exit(f"nless: no column named {name!r} (columns: {', '.join(names)})")
        return match

    filters = [
        replace(f, column=column_named(f.column)) if f.column is not None else f
        for f in cli_args.filters
    ]
    unique_keys = {column_named(name) for name in cli_args.unique_keys}
    if cli_args.sort_by:
        sort_name, direction = cli_args.sort_by.split("=")
        sort_name = column_named(sort_name)

    # Apply filters
    if filters:

        def col_fn(name, _render=False):
            return _col_lookup(columns, name, _render)

        data_rows = [
            row for row in data_rows if matches_all_filters(row, filters, col_fn)
        ]

    # Apply unique-key dedup
    if unique_keys:
        seen = set()
        deduped = []
        for row in data_rows:
            key_parts = []
            for uk in unique_keys:
                idx = _col_lookup(columns, uk)
                if idx is not None and idx < len(row):
                    key_parts.append(row[idx])
            key = tuple(key_parts)
            if key not in seen:
                seen.add(key)
                deduped.append(row)
        data_rows = deduped

    # Apply sort
    if cli_args.sort_by:
        sort_idx = _col_lookup(columns, sort_name)
        if sort_idx is not None:
            reverse = direction.lower() == "desc"
            # Type the column from its first rows, as the TUI does, so both
            # give the same order.
            sample = [row[sort_idx] for row in data_rows[:100] if sort_idx < len(row)]
            col_type = infer_column_type(sample)
            fmt_hint = (
                _detect_datetime_format(sample)
                if col_type == ColumnType.DATETIME
                else None
            )
            data_rows.sort(
                key=lambda row: coerce_sort_key(
                    row[sort_idx] if sort_idx < len(row) else "",
                    col_type,
                    fmt_hint,
                ),
                reverse=reverse,
            )

    # Apply timestamp format conversion
    if cli_args.format_timestamp and " -> " in cli_args.format_timestamp:
        col_part, fmt_part = cli_args.format_timestamp.split(" -> ", 1)
        fmt_col_name = col_part.strip()
        target_fmt = fmt_part.strip()
        fmt_col_idx = _col_lookup(columns, fmt_col_name)
        if fmt_col_idx is not None and target_fmt and data_rows:
            from .dataprocessing import format_datetime_value

            sample = [r[fmt_col_idx] for r in data_rows[:100] if fmt_col_idx < len(r)]
            fmt_hint = _detect_datetime_format(sample)
            for row in data_rows:
                if fmt_col_idx < len(row):
                    row[fmt_col_idx] = format_datetime_value(
                        row[fmt_col_idx], fmt_hint, target_fmt
                    )

    # Apply column filter
    visible_indices = list(range(len(columns)))
    visible_headers = [c.name for c in columns]
    if cli_args.columns:
        col_re = re.compile(cli_args.columns, re.IGNORECASE)
        visible_indices = [i for i, c in enumerate(columns) if col_re.search(c.name)]
        visible_headers = [columns[i].name for i in visible_indices]

    # Write output
    cleaned_rows = [
        [row[i] if i < len(row) else "" for i in visible_indices] for row in data_rows
    ]
    write_rows_to_fd(visible_headers, cleaned_rows, sys.stdout, cli_args.output_format)
