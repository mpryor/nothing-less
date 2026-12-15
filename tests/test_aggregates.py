"""Per-group aggregates in grouped views: sum, avg, min, max, distinct.

Every figure checked here is worked out a second time in this file with
fractions, from the lines the view was given, sharing no code with nless.
tests/test_reconcile.py compares the same feature with SQLite on larger data.
"""

import csv
import os
import re
import shutil
import tempfile
import threading
import time
from collections import defaultdict
from concurrent.futures import Future
from decimal import Decimal
from fractions import Fraction

import pytest

from nless import accounting, mcp_bridge
from nless import recipe as R
from nless.aggregates import (
    FUNCTIONS,
    SUM_DIGITS,
    Accumulator,
    AggregateError,
    GroupAggregate,
    add_group_aggregate,
    aggregate_columns,
    left_out,
    left_out_messages,
    number_text,
    parse_aggregate,
    plan_aggregates,
    split_aggregates,
)
from nless.app import NlessApp
from nless.control import (
    ControlError,
    default_view_name,
    describe_buffer,
    describe_spec,
    parse_view_spec,
)
from nless.input import StdinLineStream
from nless.session import (
    _deserialize_buffer_state,
    apply_buffer_state,
    capture_buffer_state,
)
from nless.suggestions import ExModeSuggestionProvider
from nless.types import CliArgs, Column

SIZE = (160, 40)

ORDERS = [
    "order_id,customer,product,quantity,price,status",
    "1001,alice,widget,3,9.99,shipped",
    "1002,bob,gadget,1,24.99,pending",
    "1003,alice,widget,1,9.99,shipped",
    "1004,carol,gizmo,2,14.99,cancelled",
    "1005,bob,widget,5,9.99,shipped",
    "1006,dave,gadget,2,24.99,pending",
    "1007,alice,gizmo,1,14.99,shipped",
    "1008,carol,widget,4,9.99,pending",
    "1009,dave,gizmo,3,14.99,shipped",
    "1010,bob,gadget,1,24.99,cancelled",
]

# Cells a spreadsheet export really holds where a number is expected.
AMOUNTS = [
    "10",
    "0.1",
    "0.2",
    "-3",
    "1e3",
    "007",
    "5.",
    "",
    "n/a",
    "1,200",
    "1,2",
    "$5",
    " ",
]


def _sales(n: int = 240) -> list[str]:
    rows = []
    for i in range(n):
        amount = AMOUNTS[(i * 7) % len(AMOUNTS)]
        if i % 9 == 0:
            amount = f"{i}.{i % 100:02d}"
        region = ("east", "west", "north", "")[i % 4]
        dept = ("ops", "sales", "r&d")[i % 3]
        if "," in amount:
            amount = f'"{amount}"'
        rows.append(f"{i},{dept},{region},{amount},{i % 5}")
    return ["id,dept,region,amount,qty", *rows]


_NUMBER = re.compile(
    r"[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?"
    r"|[+-]?[1-9][0-9]?[0-9]?(,[0-9][0-9][0-9])+(\.[0-9]+)?"
)


def _recount(lines: list[str], keys: list[str], column: str) -> dict[tuple, dict]:
    """Each group's figures for *column*, from the lines, in fractions."""
    cells: dict[tuple, list[str]] = defaultdict(list)
    for row in csv.DictReader(lines):
        # nless reads a cell without the spaces around it
        cells[tuple(row[k].strip() for k in keys)].append(row[column].strip())
    result = {}
    for key, values in cells.items():
        numbers = [Fraction(v.replace(",", "")) for v in values if _NUMBER.fullmatch(v)]
        result[key] = {
            "count": len(values),
            "sum": sum(numbers, Fraction(0)) if numbers else None,
            "avg": sum(numbers, Fraction(0)) / len(numbers) if numbers else None,
            "min": min(numbers) if numbers else None,
            "max": max(numbers) if numbers else None,
            "distinct": len(set(values)),
            "other": sum(1 for v in values if v and not _NUMBER.fullmatch(v)),
            "blank": sum(1 for v in values if not v),
        }
    return result


def _assert_matches(
    lines: list[str], keys: list[str], columns: list[str], rows: list[list[str]]
) -> None:
    """The view's table against the recount, group by group, exactly."""
    aggregates = [parse_aggregate(c) for c in columns if "(" in c]
    assert aggregates, columns
    seen = set()
    for row in rows:
        cells = dict(zip(columns, row))
        key = tuple(cells[k] for k in keys)
        seen.add(key)
        for agg in aggregates:
            want = _recount(lines, keys, agg.column)[key]
            assert int(cells["count"]) == want["count"], key
            got, expected = cells[agg.name], want[agg.function]
            if expected is None:
                assert got == "", (key, agg.name, got)
            elif agg.function == "avg":
                # rounded to six or more decimal places
                assert abs(Fraction(got) - expected) <= Fraction(1, 2_000_000), (
                    key,
                    agg.name,
                    got,
                )
            else:
                assert Fraction(got) == expected, (key, agg.name, got)
    assert seen == set(_recount(lines, keys, aggregates[0].column))


@pytest.fixture
def workdir():
    d = tempfile.mkdtemp(prefix="nlagg")
    yield d
    shutil.rmtree(d, ignore_errors=True)


def _write(workdir: str, lines: list[str], name: str = "data.csv") -> str:
    path = os.path.join(workdir, name)
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return path


def _file_app(path: str) -> tuple[NlessApp, StdinLineStream]:
    cli = CliArgs(
        delimiter=None, filters=[], unique_keys=set(), sort_by=None, filename=path
    )
    stream = StdinLineStream(cli, file_name=path, new_fd=None)
    return NlessApp(cli_args=cli, starting_stream=stream), stream


def _memory_app() -> NlessApp:
    cli = CliArgs(delimiter=",", filters=[], unique_keys=set(), sort_by=None)
    return NlessApp(cli_args=cli, starting_stream=None)


async def _settle(pilot, app):
    settled = 0
    for _ in range(600):
        await pilot.pause(delay=0.01)
        if all(not b.loading_state.reason for b in app.buffers):
            settled += 1
            if settled >= 8:
                return
        else:
            settled = 0


async def _view(pilot, app, spec: dict, source=None):
    done: Future = Future()
    source = source or app._get_current_buffer()
    app._create_view_from_spec(source, parse_view_spec(spec), "t", done)
    await _settle(pilot, app)
    buf, warnings = done.result(timeout=10)
    assert not warnings, warnings
    await _settle(pilot, app)
    return buf


async def _ex(pilot, app, command: str) -> None:
    await pilot.press(":")
    await pilot.pause()
    app.query_one("#exmode_input")._input.value = command
    await pilot.pause()
    await pilot.press("enter")
    await _settle(pilot, app)


def _table(buf) -> tuple[list[str], list[list[str]]]:
    return R._visible_table(buf)


def _by(buf, key: str, *names: str) -> dict[str, list[str]]:
    """The named cells of each row, by the row's *key* cell.

    By name: a view that rows are still arriving in shows every column.
    """
    columns, rows = _table(buf)
    at = [columns.index(n) for n in names]
    return {row[columns.index(key)]: [row[i] for i in at] for row in rows}


def _check(buf) -> dict:
    return accounting.reconcile(accounting.snapshot(buf))


def _messages(app) -> list[str]:
    return [str(n.message) for n in app._notifications]


def _cursor_on(buf, name: str) -> None:
    columns, _ = _table(buf)
    buf.query_one(".nless-view").move_cursor(row=0, column=columns.index(name))


# ── reading an aggregate ─────────────────────────────────────────────


class TestParse:
    @pytest.mark.parametrize("function", FUNCTIONS)
    def test_every_function(self, function):
        agg = parse_aggregate(f"{function}(amount)")
        assert agg == GroupAggregate(function, "amount")
        assert agg.name == f"{function}(amount)"

    def test_spaces_and_capitals(self):
        assert parse_aggregate("  SUM ( unit price ) ").name == "sum(unit price)"

    def test_a_column_name_with_parentheses(self):
        assert parse_aggregate("max(size (kb))").column == "size (kb)"

    @pytest.mark.parametrize(
        "text, says",
        [
            ("amount", "is not an aggregate"),
            ("sum amount", "is not an aggregate"),
            ("median(amount)", "no aggregate called 'median'"),
            ("count(amount)", "no aggregate called 'count'"),
            ("sum()", "needs a column"),
            ("sum(  )", "needs a column"),
        ],
    )
    def test_what_is_not_one(self, text, says):
        with pytest.raises(AggregateError, match=says):
            parse_aggregate(text)

    def test_split_at_commas_outside_parentheses(self):
        assert split_aggregates("sum(a), avg(b,c) ,max(d)") == [
            "sum(a)",
            "avg(b,c)",
            "max(d)",
        ]
        assert split_aggregates("  ") == []


# ── the arithmetic of one group ──────────────────────────────────────


def _acc(cells: list[str], distinct: bool = False) -> Accumulator:
    acc = Accumulator(distinct)
    for cell in cells:
        acc.add(cell)
    return acc


class TestAccumulator:
    def test_decimals_add_as_decimals(self):
        acc = _acc(["0.1", "0.2"])
        assert acc.text("sum") == "0.3"  # 0.30000000000000004 in floating point
        assert acc.text("avg") == "0.15"

    def test_a_sum_of_large_integers_keeps_every_digit(self):
        acc = _acc(["9007199254740993", "9007199254740993", "1"])
        assert acc.text("sum") == "18014398509481987"

    def test_sum_keeps_the_places_the_cells_were_written_with(self):
        assert _acc(["1.50", "2.50"]).text("sum") == "4.00"

    def test_minimum_and_maximum_compare_as_numbers(self):
        acc = _acc(["10", "9", "-3", "1e2", "007"])
        assert acc.text("min") == "-3"
        assert Fraction(acc.text("max")) == 100
        # as text, "9" would be the largest and "-3" not the smallest

    def test_number_formats(self):
        acc = _acc(["+5", "5.", ".5", "1e3", "2E2", "007"])
        assert acc.numbers == 6
        assert Fraction(acc.text("sum")) == Fraction("1217.5")

    def test_average_is_rounded_to_four_more_places_than_the_cells(self):
        assert _acc(["1", "1", "2"]).text("avg") == "1.333333"
        assert _acc(["0.01", "0.01", "0.02"]).text("avg") == "0.013333"
        assert _acc(["0.001", "0.001", "0.002"]).text("avg") == "0.0013333"
        assert _acc(["2", "4"]).text("avg") == "3"

    @pytest.mark.parametrize(
        "cell",
        [
            "n/a",
            "1,2",
            "12,34",
            "1200,000",
            "0,123",
            "1,200,",
            "1,200e3",
            "$5",
            "5%",
            "0x10",
            "NaN",
            "inf",
            "-",
            "1_000",
            "١٢",
        ],
    )
    def test_what_is_not_a_number_is_counted_and_left_out(self, cell):
        acc = _acc(["10", cell, "5"])
        assert acc.text("sum") == "15"
        assert (acc.numbers, acc.other, acc.blank) == (2, 1, 0)
        assert acc.example == cell

    def test_thousands_separators(self):
        acc = _acc(["1,200", "-12,345.67", "+1,234,567", "0.1"])
        assert (acc.numbers, acc.other, acc.places) == (4, 0, 2)
        assert acc.text("sum") == "1223421.43"
        assert acc.text("min") == "-12345.67"
        assert acc.text("max") == "1234567"

    def test_empty_cells_are_counted_apart(self):
        acc = _acc(["10", "", "  ", "x", "y"])
        assert (acc.numbers, acc.blank, acc.other) == (1, 2, 2)
        assert acc.example == "x"

    def test_a_group_without_a_number_has_no_figure(self):
        acc = _acc(["", "n/a"])
        for function in ("sum", "avg", "min", "max"):
            assert acc.text(function) == ""  # not 0

    def test_a_group_of_zeros_is_zero(self):
        acc = _acc(["0", "0.0"])
        assert acc.text("sum") == "0.0"
        assert acc.text("min") == "0"

    def test_distinct_counts_cell_texts(self):
        acc = _acc(["a", "A", "a", "", "", "1", "1.0"], distinct=True)
        assert acc.text("distinct") == "5"  # a, A, the empty cell, 1, 1.0

    def test_one_cell_at_a_time_gives_the_same_as_all_at_once(self):
        cells = [c for c in AMOUNTS * 5]
        step = Accumulator(True)
        for i, cell in enumerate(cells, 1):
            step.add(cell)
            whole = _acc(cells[:i], True)
            for function in FUNCTIONS:
                assert step.text(function) == whole.text(function)

    def test_a_sum_too_long_to_keep_exact_says_so(self):
        acc = _acc(["1e300", "1"])
        assert acc.exact is False
        assert _acc(["1e150", "1"]).exact is True
        assert Decimal(_acc(["1e150", "1"]).text("sum")) == Decimal("1e150") + 1

    def test_figures_read_back_as_numbers(self):
        assert number_text(Decimal("1E+3")) == "1000"
        assert number_text(Decimal("1E+300")) == "1E+300"
        assert number_text(Decimal("0.000001")) == "0.000001"
        assert number_text(Decimal("0")) == "0"


# ── the plan: what to gather, and where the figures go ───────────────


def _columns(*names: str) -> list[Column]:
    columns = []
    for i, name in enumerate(names):
        agg = parse_aggregate(name) if "(" in name else None
        columns.append(
            Column(
                name=name,
                labels=set(),
                render_position=i,
                data_position=i,
                hidden=False,
                computed=agg is not None,
                aggregate=agg,
            )
        )
    return columns


class TestPlan:
    def test_aggregates_of_one_column_share_an_accumulator(self):
        columns = _columns("count", "dept", "amount", "sum(amount)", "avg(amount)")
        plan, targets = plan_aggregates(columns)
        assert plan == [(2, False)]
        assert targets == [(3, 0, "sum"), (4, 0, "avg")]

    def test_distinct_asks_for_the_values(self):
        columns = _columns("dept", "amount", "sum(amount)", "distinct(dept)")
        plan, targets = plan_aggregates(columns)
        assert plan == [(1, False), (0, True)]
        assert targets == [(2, 0, "sum"), (3, 1, "distinct")]

    def test_an_aggregate_whose_column_is_gone_keeps_its_cell(self):
        plan, targets = plan_aggregates(_columns("dept", "sum(amount)"))
        assert plan == []
        assert targets == [(1, -1, "sum")]

    def test_no_aggregates(self):
        assert plan_aggregates(_columns("a", "b")) == ([], [])


class TestLeftOut:
    def test_totals_over_the_groups(self):
        groups = [[_acc(["1", "x", ""])], [_acc(["2", "y", "z"])], [_acc(["3"])]]
        (entry,) = left_out({0: ["sum(amount)", "avg(amount)"]}, groups)
        assert entry == {
            "aggregates": ["sum(amount)", "avg(amount)"],
            "empty": 1,
            "not_numbers": 3,
            "groups": 2,
            "example": "x",
            "rounded": 0,
        }

    def test_nothing_left_out_is_nothing_to_say(self):
        assert left_out({0: ["sum(a)"]}, [[_acc(["1", "2"])]]) == []

    def test_sentences(self):
        entry = {
            "aggregates": ["sum(amount)"],
            "empty": 2,
            "not_numbers": 1200,
            "groups": 3,
            "example": "1,200",
            "rounded": 1,
        }
        assert left_out_messages(entry) == [
            "sum(amount): 1,200 cells are not numbers and are left out "
            "(in 3 groups, e.g. '1,200')",
            f"sum(amount): the sum of 1 group has more than {SUM_DIGITS} digits "
            "and is rounded",
            "sum(amount): 2 empty cells left out",
        ]

    def test_singular(self):
        entry = {
            "aggregates": ["min(a)"],
            "empty": 1,
            "not_numbers": 1,
            "groups": 1,
            "example": "x",
            "rounded": 0,
        }
        assert left_out_messages(entry) == [
            "min(a): 1 cell is not a number and is left out (in 1 group, e.g. 'x')",
            "min(a): 1 empty cell left out",
        ]


# ── views read from a file ───────────────────────────────────────────

EVERY = [f"{fn}(amount)" for fn in FUNCTIONS]


class TestFileViews:
    async def test_the_tutorial_example(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {"unique": ["status"], "aggregates": ["sum(quantity)", "avg(price)"]},
            )
            assert _table(buf) == (
                ["count", "status", "sum(quantity)", "avg(price)"],
                [
                    ["5", "shipped", "13", "11.99"],
                    ["3", "pending", "7", "19.99"],
                    ["2", "cancelled", "3", "19.99"],
                ],
            )
            assert _check(buf)["reconciles"] is True

    @pytest.mark.parametrize("keys", [["dept"], ["dept", "region"], ["region"]])
    async def test_every_function_against_a_recount(self, workdir, keys):
        lines = _sales()
        app, stream = _file_app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot, app, {"unique": keys, "aggregates": [*EVERY, "sum(qty)"]}
            )
            columns, rows = _table(buf)
            assert columns == ["count", *keys, *EVERY, "sum(qty)"]
            _assert_matches(lines, keys, columns, rows)
            assert _check(buf)["reconciles"] is True

    async def test_filter_first_then_aggregate(self, workdir):
        lines = _sales()
        app, stream = _file_app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {
                    "filters": [{"column": "region", "pattern": "^(east|west)$"}],
                    "unique": ["dept"],
                    "aggregates": ["sum(amount)", "distinct(region)"],
                },
            )
            kept = [
                lines[0],
                *(ln for ln in lines[1:] if ln.split(",")[2] in ("east", "west")),
            ]
            columns, rows = _table(buf)
            _assert_matches(kept, ["dept"], columns, rows)
            assert {r[columns.index("distinct(region)")] for r in rows} == {"2"}

    @pytest.mark.parametrize("descending", [False, True])
    async def test_sorts_as_a_number_with_empty_groups_last(self, workdir, descending):
        lines = [
            "team,amount",
            "a,9",
            "b,10",
            "c,100",
            "d,-5",
            "e,n/a",
            "f,2.5",
            "b,1",
        ]
        app, stream = _file_app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {
                    "unique": ["team"],
                    "aggregates": ["sum(amount)"],
                    "sort": "sum(amount)",
                    "sort_desc": descending,
                },
            )
            _, rows = _table(buf)
            order = [r[1] for r in rows]
            numbered = ["d", "f", "a", "b", "c"]  # -5, 2.5, 9, 11, 100
            if descending:
                assert order == [*reversed(numbered), "e"]
            else:
                assert order[-5:] == numbered or order[:5] == numbered
                assert "e" in (order[0], order[-1])

    async def test_opening_a_group_shows_its_rows_without_the_aggregates(self, workdir):
        lines = _sales()
        app, stream = _file_app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot, app, {"unique": ["dept"], "aggregates": ["sum(amount)"]}
            )
            _, rows = _table(buf)
            buf.query_one(".nless-view").move_cursor(row=0, column=0)
            app._filter_composite_key(buf)
            await _settle(pilot, app)
            opened = app._get_current_buffer()
            assert opened is not buf
            columns, opened_rows = _table(opened)
            assert sorted(columns) == sorted(lines[0].split(","))
            assert len(opened_rows) == int(rows[0][0])
            assert {r[columns.index("dept")] for r in opened_rows} == {rows[0][1]}
            assert aggregate_columns(opened.current_columns) == []
            # the group's sum is the sum of the rows now on screen
            shown = [r[columns.index("amount")] for r in opened_rows]
            numbers = [c.replace(",", "") for c in shown if _NUMBER.fullmatch(c)]
            total = sum(map(Fraction, numbers))
            assert Fraction(rows[0][2]) == total
            assert _check(opened)["reconciles"] is True

    async def test_a_column_added_afterwards_leaves_the_figures_alone(self, workdir):
        lines = _sales()
        app, stream = _file_app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot, app, {"unique": ["dept"], "aggregates": ["sum(amount)"]}
            )
            before = _table(buf)
            await _ex(pilot, app, "let twice = qty * 2")
            added = app._get_current_buffer()
            assert added is not buf
            columns, rows = _table(added)
            assert "twice" in [c.name for c in added.current_columns]
            keep = [columns.index(c) for c in before[0]]
            assert [[r[i] for i in keep] for r in rows] == before[1]
            assert _check(added)["reconciles"] is True


# ── views that fill in while rows arrive ─────────────────────────────


async def _streamed(lines: list[str], spec: dict, first: int = 41, batch: int = 7):
    """Open the view on the first lines of a pipe, then let the rest arrive.

    Returns the lines the view was opened on as a table, the finished table,
    and the finished view's row accounting.
    """
    r_fd, w_fd = os.pipe()
    cli = CliArgs(delimiter=",", filters=[], unique_keys=set(), sort_by=None)
    stream = StdinLineStream(cli, file_name=None, new_fd=r_fd)
    app = NlessApp(cli_args=cli, starting_stream=stream)
    release = threading.Event()

    def writer():
        os.write(w_fd, ("\n".join(lines[:first]) + "\n").encode())
        release.wait(timeout=20)
        for start in range(first, len(lines), batch):
            os.write(w_fd, ("\n".join(lines[start : start + batch]) + "\n").encode())
            time.sleep(0.002)
        os.close(w_fd)

    async with app.run_test(size=SIZE) as pilot:
        threading.Thread(target=stream.run, daemon=True).start()
        threading.Thread(target=writer, daemon=True).start()
        for _ in range(500):
            await pilot.pause(delay=0.01)
            if len(app.buffers[0].displayed_rows) == first - 1:
                break
        buf = await _view(pilot, app, spec)
        early = _table(buf)
        release.set()
        for _ in range(2000):
            await pilot.pause(delay=0.01)
            if stream.done:
                break
        await _settle(pilot, app)
        return early, _table(buf), _check(buf)


class TestStreaming:
    @pytest.mark.parametrize("batch", [1, 7, 60])
    @pytest.mark.parametrize(
        "sort", [None, "count", "sum(amount)", "avg(amount)", "dept"]
    )
    async def test_figures_keep_up_with_the_rows(self, batch, sort):
        lines = _sales(300)
        keys = ["dept", "region"]
        spec = {"unique": keys, "aggregates": [*EVERY, "max(qty)"]}
        if sort:
            spec |= {"sort": sort, "sort_desc": sort != "dept"}
        early, late, result = await _streamed(lines, spec, batch=batch)
        _assert_matches(lines[:41], keys, *early)
        _assert_matches(lines, keys, *late)
        assert result["source"]["lines"] == len(lines)
        assert result["reconciles"] is True, result["problems"]

    async def test_a_group_gets_its_figure_when_its_first_number_arrives(self):
        app = _memory_app()
        async with app.run_test(size=SIZE) as pilot:
            root = app.buffers[0]
            root.add_logs(["team,amount", "a,n/a", "b,1"])
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {"unique": ["team"], "aggregates": ["sum(amount)", "min(amount)"]},
                root,
            )
            shown = ("count", "sum(amount)", "min(amount)")
            assert _by(buf, "team", *shown) == {
                "a": ["1", "", ""],
                "b": ["1", "1", "1"],
            }

            buf.add_logs(["a,", "a,2.50", "b,-4"])
            await _settle(pilot, app)
            assert _by(buf, "team", *shown) == {
                "a": ["3", "2.50", "2.50"],
                "b": ["2", "-3", "-4"],
            }

            buf.add_logs(["c,0.1", "c,0.2"])
            await _settle(pilot, app)
            assert _by(buf, "team", *shown)["c"] == ["2", "0.3", "0.1"]

    async def test_same_figures_as_reading_the_file_in_one_go(self, workdir):
        lines = _sales(200)
        spec = {
            "unique": ["region"],
            "aggregates": ["sum(amount)", "avg(amount)", "distinct(dept)"],
        }
        shown = ["count", "region", *spec["aggregates"]]
        app, stream = _file_app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            columns, rows = _table(await _view(pilot, app, spec))
        assert columns == shown
        assert len(rows) == 4

        _, (columns, streamed), _ = await _streamed(lines, spec, first=2, batch=1)
        at = [columns.index(n) for n in shown]
        assert sorted([r[i] for i in at] for r in streamed) == sorted(rows)


# ── row accounting ───────────────────────────────────────────────────


class TestAccounting:
    async def test_says_what_the_figures_left_out(self, workdir):
        lines = _sales()
        app, stream = _file_app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {
                    "unique": ["dept"],
                    "aggregates": ["sum(amount)", "avg(amount)", "distinct(amount)"],
                },
            )
            result = _check(buf)
            recount = _recount(lines, ["dept"], "amount")
            other = sum(g["other"] for g in recount.values())
            blank = sum(g["blank"] for g in recount.values())
            assert other and blank
            (entry,) = result["aggregates"]
            # distinct uses every cell, so it is not among them
            assert entry["aggregates"] == ["sum(amount)", "avg(amount)"]
            assert entry["not_numbers"] == other
            assert entry["empty"] == blank
            assert entry["groups"] == sum(1 for g in recount.values() if g["other"])
            assert entry["example"] in AMOUNTS
            assert result["reconciles"] is True
            notes = "\n".join(result["notes"])
            assert f"{other} cells are not numbers and are left out" in notes
            assert f"{blank} empty cells left out" in notes

    async def test_clean_numbers_leave_nothing_to_report(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot, app, {"unique": ["status"], "aggregates": ["sum(price)"]}
            )
            result = _check(buf)
            assert "aggregates" not in result
            assert result["reconciles"] is True

    @pytest.mark.parametrize("hidden", [False, True])
    async def test_a_wrong_figure_does_not_reconcile(self, workdir, hidden):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {"unique": ["status"], "aggregates": ["sum(quantity)", "max(price)"]},
            )
            assert _check(buf)["reconciles"] is True
            snap = accounting.snapshot(buf)
            if hidden:
                # off screen, the figure is what the view holds for the group
                for col in buf.current_columns:
                    if col.aggregate is not None:
                        col.hidden = True
                group = buf.cache.group_accumulators[("pending",)]
                group[0].total += 1
                snap = accounting.snapshot(buf)
            else:
                snap.shown_aggregates["sum(quantity)"][("pending",)] = "8"
            result = accounting.reconcile(snap)
            assert result["reconciles"] is False
            (problem,) = result["problems"]
            assert problem.startswith("sum(quantity) differs:")
            assert "'pending'" in problem and "view '8'" in problem
            assert "recount '7'" in problem


# ── the :agg command ─────────────────────────────────────────────────


class TestAggCommand:
    async def test_opens_a_buffer_with_the_columns(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            grouped = await _view(pilot, app, {"unique": ["status"]})
            await _ex(pilot, app, "agg sum(quantity), AVG( price )")
            buf = app._get_current_buffer()
            assert buf is not grouped
            assert aggregate_columns(grouped.current_columns) == []
            assert _table(buf) == (
                ["count", "status", "sum(quantity)", "avg(price)"],
                [
                    ["5", "shipped", "13", "11.99"],
                    ["3", "pending", "7", "19.99"],
                    ["2", "cancelled", "3", "19.99"],
                ],
            )
            # a second command adds to the ones already there
            await _ex(pilot, app, "aggregate distinct(customer)")
            more = app._get_current_buffer()
            columns, rows = _table(more)
            assert columns[-1] == "distinct(customer)"
            assert [r[-1] for r in rows] == ["3", "3", "2"]
            assert columns[:-1] == _table(buf)[0]

    async def test_sorting_by_the_new_column(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _view(pilot, app, {"unique": ["customer"]})
            await _ex(pilot, app, "agg sum(quantity)")
            await _ex(pilot, app, "sort sum(quantity) desc")
            _, rows = _table(app._get_current_buffer())
            assert [(r[1], r[2]) for r in rows] == [
                ("bob", "7"),
                ("carol", "6"),
                ("alice", "5"),
                ("dave", "5"),
            ]

    @pytest.mark.parametrize(
        "command, says",
        [
            ("agg", "Usage: agg"),
            ("agg quantity", "is not an aggregate"),
            ("agg median(quantity)", "no aggregate called 'median'"),
            ("agg sum(nope)", "no column 'nope'"),
            ("agg sum(count)", "is a column nless adds"),
            ("agg sum(quantity), sum(quantity)", "listed twice"),
        ],
    )
    async def test_refusals_open_nothing(self, workdir, command, says):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _view(pilot, app, {"unique": ["status"]})
            before = len(app.buffers)
            await _ex(pilot, app, command)
            assert len(app.buffers) == before
            assert any(says in m for m in _messages(app)), _messages(app)

    async def test_needs_a_grouped_view(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _ex(pilot, app, "agg sum(quantity)")
            assert len(app.buffers) == 1
            assert any("needs groups" in m for m in _messages(app))

    async def test_an_aggregate_already_shown_is_refused(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _view(
                pilot, app, {"unique": ["status"], "aggregates": ["sum(quantity)"]}
            )
            before = len(app.buffers)
            await _ex(pilot, app, "agg sum(quantity)")
            assert len(app.buffers) == before
            assert any("already shown" in m for m in _messages(app))

    async def test_warns_about_cells_that_are_not_numbers(self, workdir):
        lines = ["team,amount", "a,10", "a,$5", "b,n/a", "b,5", "b,"]
        app, stream = _file_app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _view(pilot, app, {"unique": ["team"]})
            await _ex(pilot, app, "agg sum(amount)")
            for _ in range(300):
                await pilot.pause(delay=0.01)
                if any("left out" in m for m in _messages(app)):
                    break
            (warning,) = [m for m in _messages(app) if "left out" in m]
            assert "sum(amount): 2 cells are not numbers and are left out" in warning
            assert "in 2 groups" in warning and "e.g. '$5'" in warning
            assert "empty" not in warning  # the = panel lists those
            _, rows = _table(app._get_current_buffer())
            assert sorted(r[1:] for r in rows) == [["a", "10"], ["b", "5"]]

    async def test_says_nothing_when_every_cell_is_a_number(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _view(pilot, app, {"unique": ["status"]})
            await _ex(pilot, app, "agg sum(quantity)")
            for _ in range(30):
                await pilot.pause(delay=0.01)
            assert not any("left out" in m for m in _messages(app))


# ── what a grouped view will not do with them ────────────────────────


class TestRules:
    async def test_no_filter_on_an_aggregate_or_the_count(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _view(
                pilot, app, {"unique": ["status"], "aggregates": ["sum(quantity)"]}
            )
            before = len(app.buffers)
            for column in ("sum(quantity)", "count"):
                app._perform_filter("1", column)
                await _settle(pilot, app)
                assert len(app.buffers) == before
                assert any(
                    f"Cannot filter on '{column}'" in m for m in _messages(app)
                ), column

    @pytest.mark.parametrize(
        "command",
        [
            "where `sum(quantity)` > 1",
            "where `SUM(Quantity)` > 1",
            "where price > 0 && `sum(quantity)` > 1",
            "let double = `sum(quantity)` * 2",
        ],
    )
    async def test_no_expression_over_an_aggregate(self, workdir, command):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _view(
                pilot, app, {"unique": ["status"], "aggregates": ["sum(quantity)"]}
            )
            before = len(app.buffers)
            await _ex(pilot, app, command)
            assert len(app.buffers) == before
            assert any(
                "'sum(quantity)' is worked out per group" in m for m in _messages(app)
            )

    async def test_no_agent_condition_on_an_aggregate(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            grouped = await _view(
                pilot, app, {"unique": ["status"], "aggregates": ["sum(quantity)"]}
            )
            before = len(app.buffers)
            done: Future = Future()
            spec = parse_view_spec({"where": ["`sum(quantity)` > 1"]})
            app._create_view_from_spec(grouped, spec, "t", done)
            await _settle(pilot, app)
            with pytest.raises(ControlError, match="is worked out per group"):
                done.result(timeout=10)
            assert len(app.buffers) == before

    async def test_no_grouping_by_an_aggregate(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot, app, {"unique": ["status"], "aggregates": ["sum(quantity)"]}
            )
            _cursor_on(buf, "sum(quantity)")
            before = len(app.buffers)
            app.action_mark_unique()
            await _settle(pilot, app)
            assert len(app.buffers) == before
            assert any("Cannot group by 'sum(quantity)'" in m for m in _messages(app))

    async def test_ungrouping_takes_the_aggregates_away(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {
                    "unique": ["status"],
                    "aggregates": ["sum(quantity)", "avg(price)"],
                    "sort": "sum(quantity)",
                },
            )
            _cursor_on(buf, "status")
            app.action_mark_unique()
            await _settle(pilot, app)
            plain = app._get_current_buffer()
            assert plain is not buf
            columns, rows = _table(plain)
            assert sorted(columns) == sorted(ORDERS[0].split(","))
            assert len(rows) == 10
            assert plain.query.sort_column is None
            positions = sorted(c.data_position for c in plain.current_columns)
            assert positions == list(range(len(positions)))
            assert _check(plain)["reconciles"] is True

    async def test_a_second_key_keeps_them(self, workdir):
        lines = _sales()
        app, stream = _file_app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot, app, {"unique": ["dept"], "aggregates": ["sum(amount)"]}
            )
            # every column is on screen once more rows could arrive; show region
            for col in buf.current_columns:
                if col.name == "region":
                    col.hidden = False
            buf._deferred_update_table(reason=None)
            await _settle(pilot, app)
            _cursor_on(buf, "region")
            app.action_mark_unique()
            await _settle(pilot, app)
            both = app._get_current_buffer()
            assert both.query.unique_column_names == {"dept", "region"}
            columns, rows = _table(both)
            keep = [
                columns.index(c) for c in ("count", "dept", "region", "sum(amount)")
            ]
            _assert_matches(
                lines,
                ["dept", "region"],
                ["count", "dept", "region", "sum(amount)"],
                [[r[i] for i in keep] for r in rows],
            )


# ── the control API ──────────────────────────────────────────────────


class TestControlSpec:
    def test_parses(self):
        spec = parse_view_spec(
            {"unique": ["dept"], "aggregates": ["sum(amount)", " AVG(amount) "]}
        )
        assert [a.name for a in spec.aggregates] == ["sum(amount)", "avg(amount)"]
        assert default_view_name(spec) == "+u:dept +a:sum(amount),avg(amount)"
        assert "aggregate sum(amount), avg(amount)" in describe_spec(spec)

    @pytest.mark.parametrize(
        "value, says",
        [
            (["median(amount)"], "no aggregate called 'median'"),
            (["sum(amount)", "sum(amount)"], "aggregates"),
            ([3], "aggregates"),
        ],
    )
    def test_refuses(self, value, says):
        with pytest.raises(ControlError, match=says):
            parse_view_spec({"unique": ["dept"], "aggregates": value})

    def test_one_aggregate_may_be_given_as_a_string(self):
        spec = parse_view_spec({"unique": ["dept"], "aggregates": "sum(amount)"})
        assert [a.name for a in spec.aggregates] == ["sum(amount)"]

    async def test_what_a_view_reports(self, workdir):
        app, stream = _file_app(_write(workdir, _sales()))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {"unique": ["dept"], "aggregates": ["sum(amount)", "distinct(region)"]},
            )
            view = describe_buffer(buf)
            assert view["aggregates"] == ["sum(amount)", "distinct(region)"]
            by_name = {c["name"]: c for c in view["columns"]}
            assert by_name["sum(amount)"]["derived_from"] == {
                "source": "amount",
                "via": "aggregate",
                "function": "sum",
            }
            assert by_name["sum(amount)"]["type"] == "numeric"

    @pytest.mark.parametrize(
        "spec, says",
        [
            ({"aggregates": ["sum(amount)"]}, "needs groups"),
            ({"unique": ["dept"], "aggregates": ["sum(nope)"]}, "no column 'nope'"),
            (
                {
                    "unique": ["dept"],
                    "aggregates": ["sum(amount)"],
                    "filters": [{"column": "sum(amount)", "pattern": "1"}],
                },
                "cannot filter on 'sum\\(amount\\)'",
            ),
            (
                {"unique": ["dept"], "filters": [{"column": "count", "pattern": "1"}]},
                "cannot filter on 'count'",
            ),
        ],
    )
    async def test_a_spec_that_cannot_be_built_opens_nothing(self, workdir, spec, says):
        app, stream = _file_app(_write(workdir, _sales()))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            done: Future = Future()
            app._create_view_from_spec(
                app._get_current_buffer(), parse_view_spec(spec), "t", done
            )
            await _settle(pilot, app)
            with pytest.raises(ControlError, match=says):
                done.result(timeout=10)
            assert len(app.buffers) == 1

    async def test_columns_keeps_the_aggregates_on_screen(self, workdir):
        app, stream = _file_app(_write(workdir, _sales()))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {
                    "unique": ["dept"],
                    "aggregates": ["sum(amount)"],
                    "columns": ["dept"],
                },
            )
            assert _table(buf)[0] == ["count", "dept", "sum(amount)"]

    def test_the_mcp_tool_takes_them(self):
        tool = next(t for t in mcp_bridge.TOOLS if t["name"] == "nless_create_view")
        assert "aggregates" in tool["inputSchema"]["properties"]
        assert "aggregates" in mcp_bridge._SPEC_KEYS


# ── recipes and sessions ─────────────────────────────────────────────


class TestRecipeAndSession:
    async def test_a_recipe_carries_them(self, workdir):
        import asyncio

        app, stream = _file_app(_write(workdir, _sales()))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {
                    "unique": ["dept", "region"],
                    "aggregates": ["sum(amount)", "avg(amount)", "distinct(qty)"],
                    "sort": "sum(amount)",
                    "sort_desc": True,
                },
            )
            recipe = await asyncio.to_thread(
                R.export_buffer, buf, app.call_from_thread, "by dept"
            )
            assert recipe["spec"]["aggregates"] == [
                "sum(amount)",
                "avg(amount)",
                "distinct(qty)",
            ]
            assert recipe["spec"]["sort"] == "sum(amount)"
            assert not any("type" in str(n) for n in recipe.get("notes", []))

    async def test_a_session_brings_them_back(self, workdir):
        lines = _sales()
        path = _write(workdir, lines)
        app, stream = _file_app(path)
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = await _view(
                pilot,
                app,
                {
                    "unique": ["dept"],
                    "aggregates": ["sum(amount)", "max(qty)"],
                    "sort": "sum(amount)",
                },
            )
            want = _table(buf)
            state = capture_buffer_state(buf)
            assert state.aggregates == ["sum(amount)", "max(qty)"]
            # through JSON, as a saved session goes
            import dataclasses
            import json

            saved = json.loads(json.dumps(dataclasses.asdict(state)))

        app, stream = _file_app(path)
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = app.buffers[0]
            skipped = apply_buffer_state(buf, _deserialize_buffer_state(saved))
            assert skipped == []
            buf._deferred_update_table(reason=None)
            await _settle(pilot, app)
            assert _table(buf) == want
            assert _check(buf)["reconciles"] is True

    async def test_a_session_whose_column_is_gone_says_so(self, workdir):
        app, stream = _file_app(_write(workdir, ORDERS))
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = app.buffers[0]
            state = capture_buffer_state(buf)
            state.unique_column_names = ["status"]
            state.aggregates = ["sum(quantity)", "sum(weight)", "median(price)"]
            skipped = apply_buffer_state(buf, state)
            assert [c.name for c in aggregate_columns(buf.current_columns)] == [
                "sum(quantity)"
            ]
            assert len(skipped) == 2
            assert any("weight" in s for s in skipped)
            assert any("median" in s for s in skipped)


# ── adding one by hand, and completions ──────────────────────────────


class TestAddColumn:
    async def test_sits_after_the_keys_and_holds_a_number(self):
        app = _memory_app()
        async with app.run_test(size=SIZE) as pilot:
            root = app.buffers[0]
            root.add_logs(ORDERS)
            await _settle(pilot, app)
            buf = await _view(pilot, app, {"unique": ["status", "customer"]}, root)
            column = add_group_aggregate(buf, parse_aggregate("sum(quantity)"))
            assert column.computed and not column.pinned
            assert column.data_position == max(
                c.data_position for c in buf.current_columns
            )
            in_order = sorted(buf.current_columns, key=lambda c: c.render_position)
            assert [c.name for c in in_order][:4] == [
                "count",
                "status",
                "customer",
                "sum(quantity)",
            ]
            assert [c.render_position for c in in_order] == list(range(len(in_order)))
            with pytest.raises(AggregateError, match="already shown"):
                add_group_aggregate(buf, parse_aggregate("sum(quantity)"))


class TestCompletions:
    @pytest.fixture
    def provider(self):
        class Buffer:
            current_columns = [
                type("Col", (), {"name": n, "hidden": False})()
                for n in ("count", "dept", "amount", "avg(amount)")
            ]

        class App:
            input_history: list = []

            def _get_current_buffer(self):
                return Buffer()

        return ExModeSuggestionProvider(App())

    def test_functions_first(self, provider):
        assert provider.get_suggestions("agg ") == [
            "agg sum(",
            "agg avg(",
            "agg min(",
            "agg max(",
            "agg distinct(",
        ]
        assert provider.get_suggestions("agg m") == ["agg min(", "agg max("]

    def test_then_the_columns_of_the_data(self, provider):
        assert provider.get_suggestions("agg sum(") == [
            "agg sum(dept)",
            "agg sum(amount)",
        ]
        assert provider.get_suggestions("agg sum(a") == ["agg sum(amount)"]

    def test_after_a_comma(self, provider):
        assert provider.get_suggestions("agg sum(amount), d") == [
            "agg sum(amount), distinct("
        ]
        assert provider.get_suggestions("agg sum(amount)") == []

    def test_the_command_is_offered(self, provider):
        assert any(s.startswith("agg") for s in provider.get_suggestions("ag"))
