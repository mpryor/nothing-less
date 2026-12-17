"""Reconciliation: what nless computes, checked against SQLite.

One generated file is read twice: by nless, and by the ``csv`` module into an
in-memory SQLite table.  Every view (filter, expression, computed column,
group, sort, extract, aggregate) is then built in nless and written again as a
SQL query, and the two results have to be equal: same rows, same order, same
counts.  Both the TUI and batch mode are compared.  So are the rows behind a
group (opening it has to show the rows its count counted) and nless's own row
accounting, which has to agree with SQLite and not only with nless.

The data is generated from a seed and is awkward on purpose: empty cells, keys
that differ only in case or surrounding whitespace, cells that look like
numbers to some tools and not others, quoted delimiters and quotes, text in
square brackets, non-ASCII text, wide files and long files.  Every run uses
the same seeds, so a failure can be run again.

Where nless reads a file differently from the ``csv`` module, that is written
down as a test of its own (``TestHowNlessReadsCells``) and the oracle applies
the same rule, so a difference in reading never hides inside a difference in
counting.

The default run is small enough for the normal suite.  A larger run (more
seeds, 100,000 rows, 400 columns) is behind a marker::

    poetry run pytest -m reconcile
    NLESS_RECONCILE_SEED=20261214 poetry run pytest -m reconcile -k seed-
"""

from __future__ import annotations

import asyncio
import contextlib
import csv
import functools
import io
import math
import os
import random
import re
import sqlite3
import tempfile
import threading
from concurrent.futures import Future
from dataclasses import dataclass, field
from decimal import Decimal
from fractions import Fraction

import pytest

from nless import accounting
from nless import recipe as R
from nless.batch import _run_batch_inner
from nless.control import parse_view_spec
from nless.operations import compute_column_aggregations
from nless.types import CliArgs, Filter

from .test_recipe import SIZE, _app, _settle

# ── generated data ───────────────────────────────────────────────────

BASE_COLUMNS = ["id", "dept", "region", "amount", "qty", "email", "note"]

# Keys that differ only in case or in surrounding whitespace, a key with the
# delimiter in it, an empty key, and keys whose natural order is not their
# text order.
DEPTS = [
    "Ops",
    "ops",
    "OPS",
    " Ops",
    "Ops ",
    "Sales",
    "sales",
    "R&D",
    "",
    "Ops-2",
    "Ops-10",
    "a,b",
    "a",
    "a|a",
    "[Ops]",
    "Ops[1]",
]
REGIONS = ["east", "west", "north", "East", "", "c", "b,c", "a|b", "b", "north west"]
# Read as numbers by nless: plain decimal notation, with or without exponent,
NUMBERS = ["007", "1e3", "+5", "5.", ".5", "-3", "-0.5", "0", "5", "5.0", "2E2"]
# and digits in groups of three.
NUMBERS += ["1,200", "-12,345.67", "1,234,567"]
# Not numbers to nless, though Python's float() or int() would read most.
NOT_NUMBERS = ["n/a", "0x10", "NaN", "inf", "-inf", "1_000", "$5", "5%", "-"]
NOT_NUMBERS += ["1,2", "12,34", "1200,000", "0,123", "1,200,"]
DOMAINS = ["example.com", "Example.com", "corp.example.org", "mail.test"]
NOTES = [
    "ok",
    "",
    "timeout after 30s",
    "Timeout",
    "a, b and c",
    'said "no"',
    '"quoted"',
    "it's fine",
    "[ERROR] disk full",
    "[error] retry",
    "arr[0]",
    "arr[1]",
    "[bold]not styling[/bold]",
    "closing [/b] tag",
    "status :100: done",
    "back\\slash",
    "trailing\\",
    "tab\there",
    "  padded  ",
    "naïve café",
    "日本語のテキスト",
    "semi;colon|pipe",
    "error: example failed",
]
FILL = ["", "x", "y z", "1", "2.5", "[k]", "a,b"]


def _amount(rng: random.Random) -> str:
    roll = rng.random()
    if roll < 0.05:
        return ""
    if roll < 0.12:
        return rng.choice(NOT_NUMBERS)
    if roll < 0.22:
        return rng.choice(NUMBERS)
    if roll < 0.60:
        return str(rng.randint(-50, 5000))
    return f"{rng.randint(0, 500000) / 100:.2f}"


def _email(rng: random.Random, i: int) -> str:
    roll = rng.random()
    if roll < 0.05:
        return ""
    if roll < 0.08:
        return "not-an-email"
    if roll < 0.10:
        return f"user{i}@"
    if roll < 0.12:
        return f"a@b@{rng.choice(DOMAINS)}"
    return f"user{i % 37}@{rng.choice(DOMAINS)}"


def _generate(seed: int, n_rows: int, extra_columns: int = 0) -> list[list[str]]:
    rng = random.Random(seed)
    table = [BASE_COLUMNS + [f"x{i}" for i in range(extra_columns)]]
    for i in range(1, n_rows + 1):
        table.append(
            [
                str(i),
                rng.choice(DEPTS),
                rng.choice(REGIONS),
                _amount(rng),
                "" if rng.random() < 0.05 else str(rng.randint(0, 20)),
                _email(rng, i),
                rng.choice(NOTES),
            ]
            + [rng.choice(FILL) for _ in range(extra_columns)]
        )
    return table


@dataclass(frozen=True)
class Data:
    name: str
    seed: int
    rows: int
    extra_columns: int = 0
    # Open the groups with awkward keys too, not only the largest and smallest.
    open_awkward_groups: bool = True


SMALL = [
    Data("mixed", seed=1, rows=400),
    Data("wide", seed=3, rows=120, extra_columns=80, open_awkward_groups=False),
    Data("long", seed=4, rows=6000, open_awkward_groups=False),
]
LARGE = [
    Data("mixed-2", seed=2, rows=400),
    Data("mixed-3", seed=5, rows=2_500),
    Data("long-a", seed=11, rows=100_000),
    Data("long-b", seed=12, rows=100_000),
    Data("long-c", seed=13, rows=60_000),
    Data("very-wide", seed=14, rows=2_000, extra_columns=400),
]
# Data nobody has looked at yet: NLESS_RECONCILE_SEED=<number> adds a dataset
# made from that seed to the large run.  A failure names the seed.
if os.environ.get("NLESS_RECONCILE_SEED"):
    _seed = int(os.environ["NLESS_RECONCILE_SEED"])
    LARGE.append(Data(f"seed-{_seed}", seed=_seed, rows=20_000))


# ── the oracle ───────────────────────────────────────────────────────

# nless's rule for "this cell is a number": plain decimal notation, or digits
# in groups of three.
_NUMBER = re.compile(r"[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?")


def _is_number(cell: str) -> bool:
    if "," not in cell:
        return _NUMBER.fullmatch(cell) is not None
    whole, _, rest = cell.lstrip("+-").partition(".")
    first, *groups = whole.split(",")
    return (
        len(cell) - len(cell.lstrip("+-")) <= 1
        and 1 <= len(first) <= 3
        and first[0] != "0"
        and all(len(g) == 3 for g in groups)
        and (first + "".join(groups) + rest).isdecimal()
        and not cell.endswith(".")
    )


def _as_nless_reads(cell: str) -> str:
    """A cell as nless shows it: see TestHowNlessReadsCells."""
    return cell.replace("\t", "  ").strip()


def _natural(a: str, b: str) -> int:
    """Collation for a text column: ignore case, compare digit runs as numbers."""

    def key(s: str) -> list:
        parts = re.split(r"([0-9]+)", s.lower())
        return [int(p) if i % 2 else p for i, p in enumerate(parts)]

    ka, kb = key(a), key(b)
    return (ka > kb) - (ka < kb)


class _Exact:
    """An SQLite aggregate over the cells that are numbers, in exact fractions.

    SQLite's own SUM and AVG work in binary floating point.  The result is a
    fraction written as text (``1234/100``), or NULL when no cell is a number.
    """

    def __init__(self) -> None:
        self.values: list[Fraction] = []

    def step(self, cell: str | None) -> None:
        if cell is not None and _is_number(cell):
            self.values.append(Fraction(cell.replace(",", "")))

    def result(self) -> Fraction:
        raise NotImplementedError

    def finalize(self) -> str | None:
        return str(self.result()) if self.values else None


class _ExactSum(_Exact):
    def result(self) -> Fraction:
        return sum(self.values, Fraction(0))


class _ExactAvg(_Exact):
    def result(self) -> Fraction:
        return sum(self.values, Fraction(0)) / len(self.values)


class _ExactMin(_Exact):
    def result(self) -> Fraction:
        return min(self.values)


class _ExactMax(_Exact):
    def result(self) -> Fraction:
        return max(self.values)


@functools.cache
def _oracle(path: str) -> sqlite3.Connection:
    """The file as the ``csv`` module reads it, in a table ``t``.  Read once."""
    with open(path, newline="", encoding="utf-8") as f:
        header, *rows = csv.reader(f)
    conn = sqlite3.connect(":memory:")
    conn.create_function("is_num", 1, lambda v: int(_is_number(v)), deterministic=True)
    conn.create_collation("by_text", _natural)
    conn.create_aggregate("exact_sum", 1, _ExactSum)
    conn.create_aggregate("exact_avg", 1, _ExactAvg)
    conn.create_aggregate("exact_min", 1, _ExactMin)
    conn.create_aggregate("exact_max", 1, _ExactMax)
    conn.execute("CREATE TABLE t (%s)" % ", ".join(f'"{c}" TEXT' for c in header))
    conn.executemany(
        "INSERT INTO t VALUES (%s)" % ", ".join("?" * len(header)),
        ([_as_nless_reads(c) for c in row] for row in rows),
    )
    return conn


def _query(conn: sqlite3.Connection, sql: str) -> tuple[list[str], list[list[str]]]:
    cur = conn.execute(sql)
    columns = [d[0] for d in cur.description]
    return columns, [["" if v is None else str(v) for v in row] for row in cur]


def NUM(column: str) -> str:
    """SQL for the numeric value of a cell that is_num() accepts."""
    return f"CAST(REPLACE({column}, ',', '') AS REAL)"


def HAS(column: str, text: str) -> str:
    """SQL for a case-insensitive literal match, as a filter on *text* gives."""
    return f"instr(lower({column}), '{text.lower()}') > 0"


def ORDER_TYPED(column: str, descending: bool = False) -> str:
    """Order of a numeric column: empty, then numbers by value, then text.

    Descending is the same order reversed.  Ties stay in arrival order.
    """
    way = "DESC" if descending else "ASC"
    return (
        f"CASE WHEN {column} = '' THEN 0 WHEN is_num({column}) THEN 1 ELSE 2 END {way},"
        f" CASE WHEN is_num({column}) THEN {NUM(column)} END {way},"
        f" CASE WHEN NOT is_num({column}) THEN {column} END {way},"
        " rowid"
    )


def ORDER_TEXT(column: str, descending: bool = False) -> str:
    way = "DESC" if descending else "ASC"
    return f"{column} COLLATE by_text {way}, rowid"


# Groups: most rows first; groups of the same size in the order first seen.
BY_COUNT = "ORDER BY COUNT(*) DESC, MIN(rowid)"
ALL = ", ".join(BASE_COLUMNS)
DOMAIN = (
    "CASE WHEN instr(email, '@') > 0 AND length(email) > instr(email, '@')"
    " THEN substr(email, instr(email, '@') + 1) ELSE '' END"
)


def AGG(function: str, column: str) -> str:
    """SQL for a per-group aggregate column, worked out in exact fractions."""
    return f'exact_{function}({column}) AS "{function}({column})"'


EVERY_AGGREGATE = [
    "sum(amount)",
    "avg(amount)",
    "min(amount)",
    "max(amount)",
    "distinct(note)",
    "sum(qty)",
    "avg(qty)",
]
# For putting groups in order only; the values are compared exactly.
FLOAT_SUM = f"SUM(CASE WHEN is_num(amount) THEN {NUM('amount')} END)"
FLOAT_AVG = f"AVG(CASE WHEN is_num(amount) THEN {NUM('amount')} END)"
DOUBLE = (
    "CASE WHEN is_num(qty)"
    " THEN CAST(CAST(qty AS INTEGER) * 2 + CAST(id AS INTEGER) AS TEXT) END"
)

# ── the views ────────────────────────────────────────────────────────


@dataclass(frozen=True)
class View:
    """One view, as a nless view spec and as the SQL that should equal it."""

    name: str
    spec: dict
    sql: str
    default_sort: bool = True
    # Columns whose cells are compared as numbers rather than as text.
    numeric: tuple[str, ...] = ()
    # Columns compared as numbers to within float precision (SQLite computes
    # in binary floating point; nless in decimal).
    approximate: tuple[str, ...] = ()
    # Columns holding a mean, which nless rounds to six or more decimal places.
    rounded: tuple[str, ...] = ()


def _views(columns: list[str]) -> list[View]:
    every = ", ".join(columns)
    any_column = " OR ".join(HAS(c, "example") for c in columns)
    return [
        View("all rows", {}, f"SELECT {every} FROM t ORDER BY rowid"),
        View(
            "filter on a column",
            {"filters": [{"column": "dept", "pattern": "ops"}]},
            f"SELECT {every} FROM t WHERE {HAS('dept', 'ops')} ORDER BY rowid",
        ),
        View(
            "filter anchored at both ends",
            {"filters": [{"column": "dept", "pattern": "^ops$"}]},
            f"SELECT {every} FROM t WHERE lower(dept) = 'ops' ORDER BY rowid",
        ),
        View(
            "filter on an empty cell",
            {"filters": [{"column": "region", "pattern": "^$"}]},
            f"SELECT {every} FROM t WHERE region = '' ORDER BY rowid",
        ),
        View(
            "filter on a bracket",
            {"filters": [{"column": "note", "pattern": r"^\[error\]"}]},
            f"SELECT {every} FROM t WHERE lower(substr(note, 1, 7)) = '[error]'"
            " ORDER BY rowid",
        ),
        View(
            "exclude filter",
            {"filters": [{"column": "region", "pattern": "east", "exclude": True}]},
            f"SELECT {every} FROM t WHERE NOT {HAS('region', 'east')} ORDER BY rowid",
        ),
        View(
            "two filters",
            {
                "filters": [
                    {"column": "dept", "pattern": "sales"},
                    {"column": "note", "pattern": "timeout", "exclude": True},
                ]
            },
            f"SELECT {every} FROM t WHERE {HAS('dept', 'sales')}"
            f" AND NOT {HAS('note', 'timeout')} ORDER BY rowid",
        ),
        View(
            "filter on any column",
            {"filters": [{"pattern": "example"}]},
            f"SELECT {every} FROM t WHERE {any_column} ORDER BY rowid",
        ),
        View(
            "where: number comparison",
            {"where": "amount > 100"},
            f"SELECT {every} FROM t WHERE is_num(amount) AND {NUM('amount')} > 100"
            " ORDER BY rowid",
        ),
        View(
            "where: and",
            {"where": "amount >= 5 && qty < 3"},
            f"SELECT {every} FROM t WHERE is_num(amount) AND {NUM('amount')} >= 5"
            f" AND is_num(qty) AND {NUM('qty')} < 3 ORDER BY rowid",
        ),
        View(
            "where: or keeps a row when one side is true",
            {"where": 'amount > 6 || dept == "Ops"'},
            f"SELECT {every} FROM t WHERE (is_num(amount) AND {NUM('amount')} > 6)"
            " OR dept = 'Ops' ORDER BY rowid",
        ),
        View(
            "where: not leaves out rows it cannot decide",
            {"where": "!(amount > 6)"},
            f"SELECT {every} FROM t WHERE is_num(amount) AND NOT {NUM('amount')} > 6"
            " ORDER BY rowid",
        ),
        View(
            "where: text is compared exactly",
            {"where": 'dept != "ops" && region == "East"'},
            f"SELECT {every} FROM t WHERE dept <> 'ops' AND region = 'East'"
            " ORDER BY rowid",
        ),
        View(
            "where: text functions",
            {"where": 'contains(lower(note), "error")'},
            f"SELECT {every} FROM t WHERE instr(lower(note), 'error') > 0"
            " ORDER BY rowid",
        ),
        View(
            "computed column: whole numbers",
            {"compute": [{"name": "double", "expr": "qty * 2 + id"}]},
            f"SELECT {every}, CASE WHEN is_num(qty)"
            " THEN CAST(qty AS INTEGER) * 2 + CAST(id AS INTEGER) END AS double"
            " FROM t ORDER BY rowid",
            numeric=("double",),
        ),
        View(
            "computed column: decimals",
            {"compute": [{"name": "total", "expr": "amount * qty"}]},
            f"SELECT {every}, CASE WHEN is_num(amount) AND is_num(qty)"
            f" THEN {NUM('amount')} * {NUM('qty')} END AS total FROM t ORDER BY rowid",
            approximate=("total",),
        ),
        View(
            "computed column: division by zero is empty",
            {"compute": [{"name": "each", "expr": "amount / qty"}]},
            f"SELECT {every}, CASE WHEN is_num(amount) AND is_num(qty)"
            f" THEN {NUM('amount')} / {NUM('qty')} END AS each FROM t ORDER BY rowid",
            approximate=("each",),
        ),
        View(
            "computed column, then filtered on",
            {
                "compute": [{"name": "total", "expr": "amount * qty"}],
                "where": "total > 1000",
            },
            f"SELECT {every}, {NUM('amount')} * {NUM('qty')} AS total FROM t"
            f" WHERE is_num(amount) AND is_num(qty)"
            f" AND {NUM('amount')} * {NUM('qty')} > 1000 ORDER BY rowid",
            approximate=("total",),
        ),
        View(
            "group",
            {"unique": ["dept"]},
            f"SELECT COUNT(*) AS count, dept FROM t GROUP BY dept {BY_COUNT}",
        ),
        View(
            "group on a column with empty cells",
            {"unique": ["region"]},
            f"SELECT COUNT(*) AS count, region FROM t GROUP BY region {BY_COUNT}",
        ),
        View(
            "group on a free-text column",
            {"unique": ["note"]},
            f"SELECT COUNT(*) AS count, note FROM t GROUP BY note {BY_COUNT}",
        ),
        View(
            "group on a number column",
            {"unique": ["amount"]},
            f"SELECT COUNT(*) AS count, amount FROM t GROUP BY amount {BY_COUNT}",
        ),
        View(
            "group on two columns",
            {"unique": ["dept", "region"]},
            "SELECT COUNT(*) AS count, dept, region FROM t"
            f" GROUP BY dept, region {BY_COUNT}",
        ),
        View(
            "filter, then group",
            {"filters": [{"column": "region", "pattern": "west"}], "unique": ["dept"]},
            f"SELECT COUNT(*) AS count, dept FROM t WHERE {HAS('region', 'west')}"
            f" GROUP BY dept {BY_COUNT}",
        ),
        View(
            "where, then group",
            {"where": "amount > 100", "unique": ["region"]},
            "SELECT COUNT(*) AS count, region FROM t"
            f" WHERE is_num(amount) AND {NUM('amount')} > 100"
            f" GROUP BY region {BY_COUNT}",
        ),
        View(
            "group, sorted by key",
            {"unique": ["dept"], "sort": "dept"},
            "SELECT COUNT(*) AS count, dept FROM t GROUP BY dept"
            " ORDER BY dept COLLATE by_text, MIN(rowid)",
        ),
        View(
            "extract, then group",
            {
                "extract": [{"column": "email", "pattern": "[^@]*@(?P<domain>.+)"}],
                "unique": ["domain"],
            },
            f"SELECT COUNT(*) AS count, {DOMAIN} AS domain FROM t"
            f" GROUP BY {DOMAIN} {BY_COUNT}",
        ),
        View(
            "group with a sum",
            {"unique": ["dept"], "aggregates": ["sum(amount)"]},
            f"SELECT COUNT(*) AS count, dept, {AGG('sum', 'amount')} FROM t"
            f" GROUP BY dept {BY_COUNT}",
            numeric=("sum(amount)",),
        ),
        View(
            "group with every aggregate",
            {"unique": ["region"], "aggregates": EVERY_AGGREGATE},
            f"SELECT COUNT(*) AS count, region, {AGG('sum', 'amount')},"
            f" {AGG('avg', 'amount')}, {AGG('min', 'amount')}, {AGG('max', 'amount')},"
            ' COUNT(DISTINCT note) AS "distinct(note)", '
            f"{AGG('sum', 'qty')}, {AGG('avg', 'qty')}"
            f" FROM t GROUP BY region {BY_COUNT}",
            numeric=("sum(amount)", "min(amount)", "max(amount)", "sum(qty)"),
            rounded=("avg(amount)", "avg(qty)"),
        ),
        View(
            "group on two columns with aggregates",
            {
                "unique": ["dept", "region"],
                "aggregates": ["sum(amount)", "avg(qty)", "distinct(email)"],
            },
            f"SELECT COUNT(*) AS count, dept, region, {AGG('sum', 'amount')},"
            f" {AGG('avg', 'qty')}, "
            'COUNT(DISTINCT email) AS "distinct(email)"'
            f" FROM t GROUP BY dept, region {BY_COUNT}",
            numeric=("sum(amount)",),
            rounded=("avg(qty)",),
        ),
        View(
            "filter, then group with aggregates",
            {
                "filters": [{"column": "region", "pattern": "west"}],
                "unique": ["dept"],
                "aggregates": ["sum(amount)", "max(qty)", "distinct(region)"],
            },
            f"SELECT COUNT(*) AS count, dept, {AGG('sum', 'amount')},"
            f" {AGG('max', 'qty')}, "
            'COUNT(DISTINCT region) AS "distinct(region)"'
            f" FROM t WHERE {HAS('region', 'west')} GROUP BY dept {BY_COUNT}",
            numeric=("sum(amount)", "max(qty)"),
        ),
        View(
            "group, sorted by a sum, largest first",
            {
                "unique": ["dept", "region"],
                "aggregates": ["sum(amount)"],
                "sort": "sum(amount)",
                "sort_desc": True,
            },
            f"SELECT COUNT(*) AS count, dept, region, {AGG('sum', 'amount')}"
            " FROM t GROUP BY dept, region"
            f" ORDER BY {FLOAT_SUM} IS NULL, {FLOAT_SUM} DESC, MIN(rowid)",
            numeric=("sum(amount)",),
        ),
        View(
            "group, sorted by an average",
            {
                "unique": ["dept", "region"],
                "aggregates": ["avg(amount)"],
                "sort": "avg(amount)",
            },
            f"SELECT COUNT(*) AS count, dept, region, {AGG('avg', 'amount')}"
            " FROM t GROUP BY dept, region"
            f" ORDER BY {FLOAT_AVG} IS NOT NULL, {FLOAT_AVG}, MIN(rowid)",
            rounded=("avg(amount)",),
        ),
        View(
            "group with the sum of a computed column",
            {
                "compute": [{"name": "double", "expr": "qty * 2 + id"}],
                "unique": ["dept"],
                "aggregates": ["sum(double)", "min(double)"],
            },
            "SELECT COUNT(*) AS count, dept,"
            f' exact_sum({DOUBLE}) AS "sum(double)",'
            f' exact_min({DOUBLE}) AS "min(double)"'
            f" FROM t GROUP BY dept {BY_COUNT}",
            numeric=("sum(double)", "min(double)"),
        ),
        View(
            "extract, then group with aggregates",
            {
                "extract": [{"column": "email", "pattern": "[^@]*@(?P<domain>.+)"}],
                "unique": ["domain"],
                "aggregates": ["distinct(dept)", "sum(qty)"],
            },
            f"SELECT COUNT(*) AS count, {DOMAIN} AS domain,"
            f' COUNT(DISTINCT dept) AS "distinct(dept)", {AGG("sum", "qty")}'
            f" FROM t GROUP BY {DOMAIN} {BY_COUNT}",
            numeric=("sum(qty)",),
        ),
        View(
            "sort by a number column",
            {"sort": "amount"},
            f"SELECT {every} FROM t ORDER BY {ORDER_TYPED('amount')}",
        ),
        View(
            "sort by a number column, descending",
            {"sort": "amount", "sort_desc": True},
            f"SELECT {every} FROM t ORDER BY {ORDER_TYPED('amount', True)}",
        ),
        View(
            "sort by a number column with empty cells",
            {"sort": "qty"},
            f"SELECT {every} FROM t ORDER BY {ORDER_TYPED('qty')}",
        ),
        View(
            "sort by a text column",
            {"sort": "dept"},
            f"SELECT {every} FROM t ORDER BY {ORDER_TEXT('dept')}",
        ),
        View(
            "sort by a text column, descending",
            {"sort": "note", "sort_desc": True},
            f"SELECT {every} FROM t ORDER BY {ORDER_TEXT('note', True)}",
        ),
        View(
            "filter, then sort",
            {"filters": [{"column": "dept", "pattern": "ops"}], "sort": "amount"},
            f"SELECT {every} FROM t WHERE {HAS('dept', 'ops')}"
            f" ORDER BY {ORDER_TYPED('amount')}",
        ),
        View(
            "chosen columns, in the file's order",
            {"columns": ["id", "note", "dept"]},
            "SELECT id, dept, note FROM t ORDER BY rowid",
        ),
    ]


# Grouped views whose groups are opened, and the columns they group on.
DRILLED = {
    "group": ["dept"],
    "group on two columns": ["dept", "region"],
    "group with a sum": ["dept"],
}
# Groups opened besides the largest and the smallest: keys that are part of
# another key, differ from another only in case, are empty, or have the
# delimiter or a bracket in them.
OPENED = {
    ("",), ("Ops",), ("ops",), ("a",), ("a,b",), ("[Ops]",), ("Ops-2",),
    ("a,b", "c"), ("a", "b,c"), ("a|a", "b"), ("a", "a|b"), ("", ""),
    ("Ops", "east"), ("ops", "East"), ("[Ops]", ""),
}  # fmt: skip

# Columns whose totals are compared, on all rows and on a filtered view.
AGGREGATED = ["amount", "qty", "id", "dept"]


# ── running nless ────────────────────────────────────────────────────


@dataclass
class Run:
    """Everything one TUI session over a dataset produced."""

    path: str
    columns: list[str]
    tables: dict[str, tuple[list[str], list[list[str]]]] = field(default_factory=dict)
    aggregates: dict[tuple[str, str], str | None] = field(default_factory=dict)
    # (grouped view, the group's row as shown) -> the rows drilling in gave
    drills: dict[tuple[str, tuple[str, ...]], list[list[str]]] = field(
        default_factory=dict
    )
    # view -> nless's own row accounting for it
    accounts: dict[str, dict] = field(default_factory=dict)
    errors: dict[str, str] = field(default_factory=dict)


_WORKDIR = tempfile.TemporaryDirectory(prefix="nless-reconcile-")


def _write_csv(data: Data) -> str:
    path = os.path.join(_WORKDIR.name, f"{data.name}.csv")
    if not os.path.exists(path):
        with open(path, "w", newline="", encoding="utf-8") as f:
            csv.writer(f, lineterminator="\n").writerows(
                _generate(data.seed, data.rows, data.extra_columns)
            )
    return path


def _aggregate(buf, column: str) -> str | None:
    visible = [
        c
        for c in sorted(buf.current_columns, key=lambda c: c.render_position)
        if not c.hidden
    ]
    names = [c.name for c in visible]
    return compute_column_aggregations(
        buf, names.index(column), visible[names.index(column)]
    )


@functools.cache
def _tui(data: Data) -> Run:
    """Open the dataset in the TUI once and build every view from it."""
    path = _write_csv(data)

    async def run() -> Run:
        app, stream = _app(path)
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            root = app._get_current_buffer()
            columns, _ = R._visible_table(root)
            result = Run(path, columns)
            views = _views(columns)

            async def build(some: list[View]) -> dict[str, object]:
                """Build views from the first one, all at once."""
                pending = []
                for view in some:
                    done: Future = Future()
                    parsed = parse_view_spec(view.spec)
                    parsed.default_sort = view.default_sort
                    app._create_view_from_spec(root, parsed, view.name, done, False)
                    pending.append((view, done))
                await _settle(pilot, app)
                built = {}
                for view, done in pending:
                    try:
                        buf, warnings = await asyncio.to_thread(done.result, 120)
                    except Exception as e:  # reported by the view's own test
                        result.errors[view.name] = f"{type(e).__name__}: {e}"
                        continue
                    if warnings:
                        result.errors[view.name] = f"warnings: {warnings}"
                        continue
                    built[view.name] = buf
                await _settle(pilot, app)
                for name, buf in built.items():
                    result.tables[name] = R._visible_table(buf)
                    result.accounts[name] = accounting.reconcile(
                        accounting.snapshot(buf)
                    )
                return built

            # Groups are opened while few views exist: every open view makes
            # the next step slower.
            grouped = await build([v for v in views if v.name in DRILLED])
            for name, buf in grouped.items():
                await _drill(pilot, app, buf, name, result, data.open_awkward_groups)
            built = await build([v for v in views if v.name not in DRILLED])
            for name in ("all rows", "filter on a column"):
                for column in AGGREGATED:
                    result.aggregates[name, column] = _aggregate(built[name], column)
            if app._exception is not None:
                result.errors["app"] = repr(app._exception)
            return result

    return asyncio.run(run())


async def _drill(
    pilot, app, grouped, view_name: str, result: Run, awkward: bool
) -> None:
    """Open some of a grouped view's groups, as Enter on the group's row does."""
    rows = [list(map(str, row)) for row in grouped.displayed_rows]
    width = 1 + len(DRILLED[view_name])
    chosen = [
        i
        for i, row in enumerate(rows)
        if i < 2 or i == len(rows) - 1 or (awkward and tuple(row[1:width]) in OPENED)
    ]
    table = grouped.query_one(".nless-view")
    for i in chosen:
        app.curr_buffer_idx = app.buffers.index(grouped)
        await pilot.pause()
        table.move_cursor(row=i, column=0)
        before = len(app.buffers)
        app._filter_composite_key(grouped)
        await _settle(pilot, app)
        assert len(app.buffers) == before + 1
        opened = app.buffers[-1]
        # The opened view shows its key columns first; put them back in the
        # file's order to compare.
        shown, opened_rows = R._visible_table(opened)
        order = [shown.index(c) for c in result.columns]
        result.drills[view_name, tuple(rows[i][:width])] = [
            [row[j] for j in order] for row in opened_rows
        ]
        app.curr_buffer_idx = app.buffers.index(opened)
        app.action_close_active_buffer()
        await _settle(pilot, app)


def _batch(path: str, **overrides) -> tuple[list[str], list[list[str]]]:
    args = dict(delimiter=None, filters=[], unique_keys=set(), sort_by=None)
    args.update(overrides)
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        _run_batch_inner(CliArgs(filename=path, no_tui=True, **args))
    header, *rows = csv.reader(io.StringIO(out.getvalue(), newline=""))
    return header, rows


# ── comparing ────────────────────────────────────────────────────────


def _first_difference(got: list[list[str]], want: list[list[str]]) -> str:
    for i, (g, w) in enumerate(zip(got, want)):
        if g != w:
            return f"row {i}: nless {g!r}, sqlite {w!r}"
    return f"nless has {len(got)} rows, sqlite {len(want)}"


def _same_number(got: str, want: str, approximate: bool, rounded: bool = False) -> bool:
    if got == "" or want == "":
        return got == want
    if rounded:
        return abs(Fraction(got) - Fraction(want)) <= Fraction(1, 2_000_000)
    if approximate:
        return math.isclose(float(got), float(want), rel_tol=1e-12, abs_tol=1e-12)
    return Fraction(got) == Fraction(want)


def _assert_equal(got, want, view: View | None = None) -> None:
    got_columns, got_rows = got
    want_columns, want_rows = want
    assert got_columns == want_columns
    loose = set(view.numeric + view.approximate + view.rounded) if view else set()
    if loose:
        positions = {i: c for i, c in enumerate(want_columns) if c in loose}
        assert len(got_rows) == len(want_rows)
        for n, (g, w) in enumerate(zip(got_rows, want_rows)):
            for i, column in positions.items():
                assert _same_number(
                    g[i], w[i], column in view.approximate, column in view.rounded
                ), f"row {n}, {column}: nless {g[i]!r}, sqlite {w[i]!r}"
        keep = [i for i in range(len(want_columns)) if i not in positions]
        got_rows = [[r[i] for i in keep] for r in got_rows]
        want_rows = [[r[i] for i in keep] for r in want_rows]
    if got_rows != want_rows:  # not an assert: pytest would diff every row
        pytest.fail(_first_difference(got_rows, want_rows))


def _check_view(data: Data, view_name: str) -> None:
    run = _tui(data)
    assert "app" not in run.errors, run.errors["app"]
    assert view_name not in run.errors, run.errors.get(view_name)
    view = next(v for v in _views(run.columns) if v.name == view_name)
    conn = _oracle(run.path)
    _assert_equal(run.tables[view_name], _query(conn, view.sql), view)


def _check_accounting(data: Data, view_name: str) -> None:
    """nless's account of a view agrees with SQLite's count, not only with nless."""
    run = _tui(data)
    assert view_name not in run.errors, run.errors.get(view_name)
    account = run.accounts[view_name]
    assert account["reconciles"] is not False, account["problems"]
    view = next(v for v in _views(run.columns) if v.name == view_name)
    conn = _oracle(run.path)
    _, want = _query(conn, view.sql)
    (total,) = conn.execute("SELECT COUNT(*) FROM t").fetchone()
    assert account["source"]["lines"] == total + 1  # and the header
    assert account["expected"]["rows"] == len(want)
    if "sum_of_counts" in account["expected"]:
        assert account["expected"]["sum_of_counts"] == sum(int(r[0]) for r in want)


def _check_drills(data: Data, view_name: str) -> None:
    run = _tui(data)
    keys = DRILLED[view_name]
    drills = {k: v for k, v in run.drills.items() if k[0] == view_name}
    assert len(drills) >= 3
    every = ", ".join(run.columns)
    where = " AND ".join(f"{k} = ?" for k in keys)
    conn = _oracle(run.path)
    for (_, (count, *key)), rows in drills.items():
        want = conn.execute(
            f"SELECT {every} FROM t WHERE {where} ORDER BY rowid", key
        ).fetchall()
        want = [list(row) for row in want]
        if rows != want:
            pytest.fail(f"group {key!r}: " + _first_difference(rows, want))
        # the count on the group's row is the number of rows behind it
        assert len(rows) == int(count), f"group {key!r}"


def _figures(summary: str) -> dict[str, str]:
    """``Count: 3 | Sum: 1,200`` as a dict, without thousands separators."""
    figures = {}
    for part in summary.split(" | "):
        if ": " in part:
            label, value = part.split(": ", 1)
            figures[label] = value.replace(",", "")
        else:
            figures["skipped"] = part.strip("()").split(" ")[0].replace(",", "")
    return figures


def _check_aggregate(data: Data, view_name: str, column: str) -> None:
    run = _tui(data)
    summary = run.aggregates[view_name, column]
    where = "" if view_name == "all rows" else f"WHERE {HAS('dept', 'ops')}"
    conn = _oracle(run.path)
    count, distinct, numeric, total, low, high = conn.execute(
        f"SELECT COUNT(*), COUNT(DISTINCT {column}), SUM(is_num({column})),"
        f" SUM(CASE WHEN is_num({column}) THEN {NUM(column)} END),"
        f" MIN(CASE WHEN is_num({column}) THEN {NUM(column)} END),"
        f" MAX(CASE WHEN is_num({column}) THEN {NUM(column)} END)"
        f" FROM t {where}"
    ).fetchone()
    cells = [
        r[0]
        for r in conn.execute(
            f"SELECT {column} FROM t {where} {'AND' if where else 'WHERE'}"
            f" is_num({column})"
        )
    ]
    figures = _figures(summary)
    assert int(figures["Count"]) == count
    assert int(figures["Distinct"]) == distinct
    if not numeric:
        assert "Sum" not in figures
        return
    assert int(figures.get("skipped", 0)) == count - numeric
    # Exactly the sum of the cells as written, which SQLite's floating-point
    # SUM can only confirm to about 15 digits.
    exact = sum((Fraction(c.replace(",", "")) for c in cells), Fraction(0))
    assert Fraction(figures["Sum"]) == exact
    assert math.isclose(float(figures["Sum"]), total, rel_tol=1e-9, abs_tol=1e-6)
    assert float(figures["Min"]) == low
    assert float(figures["Max"]) == high
    mean = figures["Avg"]
    if mean.startswith("≈"):
        shown = Decimal(mean[1:])
        places = max(-shown.as_tuple().exponent, 0)
        assert abs(Fraction(shown) - exact / numeric) <= Fraction(1, 10**places)
    else:
        assert Fraction(mean) == exact / numeric


# Batch mode: the same options the command line takes, and the SQL for each.
# A unique key in batch mode keeps the first row of each group, without a count.
def _batch_cases() -> list[tuple[str, dict, str]]:
    first_of_dept = "rowid IN (SELECT MIN(rowid) FROM t GROUP BY dept)"
    first_of_pair = "rowid IN (SELECT MIN(rowid) FROM t GROUP BY dept, region)"
    return [
        ("all rows", {}, "ORDER BY rowid"),
        (
            "filter",
            {"filters": [Filter("dept", re.compile("ops", re.IGNORECASE))]},
            f"WHERE {HAS('dept', 'ops')} ORDER BY rowid",
        ),
        (
            "filter on any column",
            {"filters": [Filter(None, re.compile("example", re.IGNORECASE))]},
            "WHERE {any} ORDER BY rowid",
        ),
        (
            "exclude filter",
            {"filters": [Filter("region", re.compile("east", re.IGNORECASE), True)]},
            f"WHERE NOT {HAS('region', 'east')} ORDER BY rowid",
        ),
        (
            "sort by number",
            {"sort_by": "amount=asc"},
            f"ORDER BY {ORDER_TYPED('amount')}",
        ),
        (
            "sort by number, descending",
            {"sort_by": "amount=desc"},
            f"ORDER BY {ORDER_TYPED('amount', True)}",
        ),
        ("sort by text", {"sort_by": "dept=asc"}, f"ORDER BY {ORDER_TEXT('dept')}"),
        (
            "filter, then sort",
            {
                "filters": [Filter("dept", re.compile("ops", re.IGNORECASE))],
                "sort_by": "qty=desc",
            },
            f"WHERE {HAS('dept', 'ops')} ORDER BY {ORDER_TYPED('qty', True)}",
        ),
        (
            "first row of each key",
            {"unique_keys": {"dept"}},
            f"WHERE {first_of_dept} ORDER BY rowid",
        ),
        (
            "first row of each pair of keys",
            {"unique_keys": {"dept", "region"}},
            f"WHERE {first_of_pair} ORDER BY rowid",
        ),
    ]


def _check_batch(data: Data, case_name: str) -> None:
    path = _write_csv(data)
    _, overrides, tail = next(c for c in _batch_cases() if c[0] == case_name)
    conn = _oracle(path)
    columns = [d[0] for d in conn.execute("SELECT * FROM t LIMIT 0").description]
    tail = tail.replace("{any}", " OR ".join(HAS(c, "example") for c in columns))
    want = _query(conn, f"SELECT {', '.join(columns)} FROM t {tail}")
    _assert_equal(_batch(path, **overrides), want)


# ── the tests ────────────────────────────────────────────────────────

VIEW_NAMES = [v.name for v in _views(BASE_COLUMNS)]
BATCH_NAMES = [c[0] for c in _batch_cases()]
AGGREGATES = [(v, c) for v in ("all rows", "filter on a column") for c in AGGREGATED]
_by_name = {"ids": lambda d: d.name}


class TestTuiAgainstSqlite:
    @pytest.mark.parametrize("view", VIEW_NAMES)
    @pytest.mark.parametrize("data", SMALL, **_by_name)
    def test_view(self, data, view):
        _check_view(data, view)

    @pytest.mark.parametrize("view, column", AGGREGATES)
    @pytest.mark.parametrize("data", SMALL, **_by_name)
    def test_aggregate(self, data, view, column):
        _check_aggregate(data, view, column)

    @pytest.mark.parametrize("view", DRILLED)
    @pytest.mark.parametrize("data", SMALL, **_by_name)
    def test_opening_a_group_shows_the_rows_it_counted(self, data, view):
        _check_drills(data, view)

    @pytest.mark.parametrize("view", VIEW_NAMES)
    @pytest.mark.parametrize("data", SMALL, **_by_name)
    def test_row_accounting(self, data, view):
        _check_accounting(data, view)


class TestBatchAgainstSqlite:
    @pytest.mark.parametrize("case", BATCH_NAMES)
    @pytest.mark.parametrize("data", SMALL, **_by_name)
    def test_output(self, data, case):
        _check_batch(data, case)


# ── how nless reads a file ───────────────────────────────────────────

FILLER = 30
READING = (
    "\ufefflabel,value,other\n"  # a byte order mark, as spreadsheets write
    + "".join(f"filler{i},x,y\n" for i in range(FILLER))
    + 'trim,  padded  ," in quotes "\n'
    + 'tab,"x\ty",\tz\n'
    + 'quotes,"he said ""hi""","a,b"\n'
    + 'empty,"",\n'
    + "crlf,1,2\r\n"
    + "short,1\n"
    + "long,1,2,3\n"
    + '"line one\n'
    + 'line two",z,w\n'
    + '"open,1,2\n'  # the csv module reads from here to the end as one cell
    + "\n"
    + "   \n"
    + ",,\n"
    + "last,1,2"  # no line break at the end of the file
)
FIRST_LEFT_OUT = 1 + FILLER + 5 + 1  # the line number of "short,1"


@dataclass(frozen=True)
class Reading:
    tui: dict[str, list[str]]
    batch: dict[str, list[str]]
    tui_columns: list[str]
    batch_columns: list[str]
    account: dict
    batch_said: str


@functools.cache
def _reading() -> Reading:
    path = os.path.join(_WORKDIR.name, "reading.csv")
    with open(path, "w", newline="", encoding="utf-8") as f:
        f.write(READING)

    async def run():
        app, stream = _app(path)
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = app._get_current_buffer()
            account = accounting.reconcile(accounting.snapshot(buf))
            return R._visible_table(buf), account

    (tui_columns, tui_rows), account = asyncio.run(run())
    said = io.StringIO()
    with contextlib.redirect_stderr(said):
        batch_columns, batch_rows = _batch(path)

    def by_label(rows: list[list[str]]) -> dict[str, list[str]]:
        labelled = {row[0]: row for row in rows}
        assert len(labelled) == len(rows)
        return labelled

    return Reading(
        by_label(tui_rows),
        by_label(batch_rows),
        tui_columns,
        batch_columns,
        account,
        said.getvalue(),
    )


def _csv_module(label: str) -> list[str]:
    return next(
        r for r in csv.reader(io.StringIO(READING, newline="")) if r[:1] == [label]
    )


@pytest.fixture(params=["tui", "batch"])
def read(request) -> dict[str, list[str]]:
    """The rows nless read from ``READING``, by their first cell."""
    return getattr(_reading(), request.param)


class TestHowNlessReadsCells:
    """Where nless reads a file differently from the ``csv`` module.

    Each difference is a rule, stated here, and applied by the oracle above
    (``_as_nless_reads``) so the comparisons with SQLite are about counting.
    Both ways of running nless have to read the file the same way.
    """

    def test_tui_and_batch_read_the_same_rows(self):
        reading = _reading()
        assert (
            reading.tui_columns == reading.batch_columns == ["label", "value", "other"]
        )
        assert reading.tui == reading.batch

    def test_a_byte_order_mark_is_not_part_of_a_column_name(self):
        assert _csv_module("\ufefflabel")  # what the csv module makes of it
        assert _reading().tui_columns[0] == "label"
        assert _reading().batch_columns[0] == "label"

    def test_cells_are_trimmed(self, read):
        assert _csv_module("trim") == ["trim", "  padded  ", " in quotes "]
        assert read["trim"] == ["trim", "padded", "in quotes"]

    def test_a_tab_in_a_cell_becomes_two_spaces(self, read):
        assert _csv_module("tab") == ["tab", "x\ty", "\tz"]
        assert read["tab"] == ["tab", "x  y", "z"]

    @pytest.mark.parametrize("label", ["trim", "tab", "quotes", "empty", "crlf"])
    def test_the_oracle_reads_cells_the_same_way(self, read, label):
        assert read[label] == [_as_nless_reads(c) for c in _csv_module(label)]

    def test_quoted_cells(self, read):
        assert read["quotes"] == ["quotes", 'he said "hi"', "a,b"]
        assert read["empty"] == ["empty", "", ""]

    def test_line_endings(self, read):
        assert read["crlf"] == ["crlf", "1", "2"]
        assert read["last"] == ["last", "1", "2"]

    def test_a_row_of_empty_cells_is_a_row_and_a_blank_line_is_not(self, read):
        assert read[""] == ["", "", ""]
        assert len(read) == FILLER + 8

    def test_a_line_with_the_wrong_number_of_cells_is_left_out(self, read):
        """Not padded and not cut to fit: either would change a figure."""
        assert not {"short", "long", "open", "open,1,2", '"open'} & set(read)

    def test_what_is_left_out_is_reported(self):
        reading = _reading()
        assert reading.batch_said == (
            "nless: 4 lines left out: not 3 columns like the header "
            f"(first: line {FIRST_LEFT_OUT})\n"
        )
        parse = next(s for s in reading.account["steps"] if s["step"] == "parse")
        assert parse["dropped"] - parse["blank"] == 4
        assert parse["blank"] == 2
        assert reading.account["reconciles"] is True

    def test_a_line_break_inside_quotes_is_not_read_as_one_cell(self, read):
        """A finding, not a feature: nless reads one line as one row.

        The ``csv`` module reads ``"line one\\nline two",z,w`` as one row.
        nless leaves out the first line, which is reported, and reads the
        second as a row of its own when it happens to have the right number of
        cells, which is not.  Files with line breaks inside cells need joining
        before nless reads them.
        """
        assert _csv_module("line one\nline two") == ["line one\nline two", "z", "w"]
        assert read['line two"'] == ['line two"', "z", "w"]
        assert not any(label.startswith(("line one", '"line one')) for label in read)


@pytest.mark.reconcile
class TestLargeFilesAgainstSqlite:
    @pytest.mark.parametrize("view", VIEW_NAMES)
    @pytest.mark.parametrize("data", LARGE, **_by_name)
    def test_view(self, data, view):
        _check_view(data, view)

    @pytest.mark.parametrize("view, column", AGGREGATES)
    @pytest.mark.parametrize("data", LARGE, **_by_name)
    def test_aggregate(self, data, view, column):
        _check_aggregate(data, view, column)

    @pytest.mark.parametrize("view", DRILLED)
    @pytest.mark.parametrize("data", LARGE, **_by_name)
    def test_opening_a_group_shows_the_rows_it_counted(self, data, view):
        _check_drills(data, view)

    @pytest.mark.parametrize("view", VIEW_NAMES)
    @pytest.mark.parametrize("data", LARGE, **_by_name)
    def test_row_accounting(self, data, view):
        _check_accounting(data, view)

    @pytest.mark.parametrize("case", BATCH_NAMES)
    @pytest.mark.parametrize("data", LARGE, **_by_name)
    def test_batch_output(self, data, case):
        _check_batch(data, case)
