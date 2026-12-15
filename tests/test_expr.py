"""Tests for row expressions: ``:where`` filters and ``:let`` computed columns.

Expected rows are computed here with the csv module and plain Python, never
with nless code, so a view is checked against an independent answer.
"""

import asyncio
import csv
import io
import json
import os
import re
import shutil
import tempfile
import threading
import time
from concurrent.futures import Future
from dataclasses import asdict
from decimal import Decimal

import pytest

from nless import accounting, mcp_bridge
from nless.app import NlessApp
from nless.control_server import ControlServer
from nless.control import (
    ControlError,
    buffer_rows,
    describe_buffer,
    describe_spec,
    parse_view_spec,
)
from nless.dataprocessing import first_rejecting_filter, matches_all_filters
from nless.delimiter import split_line
from nless.expr import ExprError, compile_condition, compile_expr
from nless.input import StdinLineStream
from nless.session import (
    _deserialize_buffer_state,
    apply_buffer_state,
    capture_buffer_state,
)
from nless.statusbar import build_status_text
from nless.suggestions import ExModeSuggestionProvider
from nless.types import CliArgs, Column, Filter

ROW = {
    "latency": "612",
    "status": "200",
    "msg": "Timeout [x]",
    "a": "0.1",
    "b": "0.2",
    "empty": "",
    "txt": "n/a",
    "start": "2026-01-02",
    "end": "2026-01-10",
    "user.name": "Bob",
    "my col": "7",
    "zip": "01234",
}


def _value(source: str):
    return compile_expr(source).evaluate(ROW.get)


# ── the language ─────────────────────────────────────────────────────


class TestValues:
    @pytest.mark.parametrize(
        "source, expected",
        [
            ("latency > 500", True),
            ("latency > 500 && status != 200", False),
            ("latency > 500 and status = 200", True),
            ("latency > 500 || status != 200", True),
            ("not status == 200", False),
            ("!(latency < 100)", True),
            ("2 + 3 * 4", Decimal(14)),
            ("(2 + 3) * 4", Decimal(20)),
            ("- 2 - - 2", Decimal(0)),
            ("10 / 4", Decimal("2.5")),
            ("1e3 + 1", Decimal(1001)),
            ("`my col` * 2", Decimal(14)),
            ("LATENCY > 500", None),  # names are exact without a resolver
            ("user.name == 'Bob'", True),
            ("user.name == 'bob'", False),
            ("upper(`user.name`)", "BOB"),
            ("len(msg)", Decimal(11)),
            ("contains(msg, '[x]')", True),
            ("contains(lower(msg), 'timeout')", True),
            ("startswith(msg, 'Time')", True),
            ("endswith(msg, 'x')", False),
            ("msg =~ 'timeout'", True),  # regex ignores case, like the f filter
            ("msg !~ '^x'", True),
            ("abs(0 - 3)", Decimal(3)),
            ("start < end", True),  # neither is a number: compared as text
            ("start < '2026-01-05'", True),
            ("zip == '01234'", True),
            ("zip == 1234", True),  # unquoted: compared as a number
            ("empty == ''", True),
        ],
    )
    def test_value(self, source, expected):
        assert _value(source) == expected

    def test_arithmetic_is_exact_decimal(self):
        assert _value("a + b") == Decimal("0.3")
        assert _value("a + b == 0.3") is True
        assert 0.1 + 0.2 != 0.3  # what float arithmetic would have said

    @pytest.mark.parametrize(
        "source, text",
        [
            ("latency / 1000", "0.612"),
            ("100 / 10", "10"),
            ("round(1 / 3, 2)", "0.33"),
            ("round(2.5)", "3"),  # halves away from zero, not to even
            ("round(-2.5)", "-3"),
            ("round(1234, -2)", "1200"),
            ("0 - a * 0", "0.0"),  # never "-0"
            ("latency > 500", "true"),
            ("latency < 500", "false"),
            ("txt > 5", ""),
            ("upper(txt)", "N/A"),
        ],
    )
    def test_cell_text(self, source, text):
        assert compile_expr(source).text(ROW.get) == text


class TestUnknown:
    """A row that cannot be evaluated is unknown, never guessed at."""

    @pytest.mark.parametrize(
        "source",
        [
            "txt > 5",  # text where a number is needed
            "empty > 1",  # empty cell
            "latency / 0",
            "txt + 1",
            "latency > missing",  # no such column
            "!(txt > 5)",
            "txt > 5 && latency > 1",
            "txt > 5 || latency < 1",
            "start < latency",  # text against a number
            "round(txt)",
            "len(missing)",
        ],
    )
    def test_is_unknown(self, source):
        expr = compile_expr(source)
        assert expr.evaluate(ROW.get) is None
        assert expr.matches(ROW.get) is False
        assert expr.text(ROW.get) == ""

    def test_a_definite_side_decides(self):
        assert _value("txt > 5 || latency > 1") is True
        assert _value("txt > 5 && latency < 1") is False

    def test_text_is_never_equal_to_a_number(self):
        assert _value("txt == 5") is False
        assert _value("txt != 5") is True
        assert _value("empty != 5") is True

    @pytest.mark.parametrize(
        "cell",
        ["1,2", "12,34", "0,123", "$5", "12%", "5ms", "nan", "inf", "0x1f"],
    )
    def test_only_plain_numbers_are_numbers(self, cell):
        assert compile_expr("v > 0").evaluate({"v": cell}.get) is None

    @pytest.mark.parametrize(
        "cell", ["5", " 5 ", "+5", "-5", "5.", ".5", "5e2", "0005"]
    )
    def test_plain_numbers(self, cell):
        assert compile_expr("v > -10").evaluate({"v": cell}.get) is True

    def test_thousands_separators(self):
        cells = {"v": "1,234.50", "w": "1234.5"}.get
        assert compile_expr("v * 2").text(cells) == "2469.00"
        assert compile_expr("v == w").evaluate(cells) is True
        assert compile_expr("v > 1000").evaluate(cells) is True


class TestRejected:
    @pytest.mark.parametrize(
        "source, message",
        [
            ("", "empty expression"),
            ("latency > 1,200", "1200 for 1,200"),
            ("latency >", "ends too early"),
            ("latency", "needs a condition"),
            ("latency + 1", "needs a condition"),
            ("a && b", "joins conditions"),
            ("!a", "needs a condition"),
            ("status > '500'", "remove the quotes"),
            ("'500' <= status", "remove the quotes"),
            ("len(a) == 'x'", "compares a number with text"),
            ("latency + 'a'", "needs numbers"),
            ("upper(a) + 1", "needs numbers"),
            ("1 < 2 < 3", "cannot be chained"),
            ("a > 1 == b > 2", "cannot be chained"),
            ("foo(1)", "unknown function"),
            ("len()", "takes 1 argument"),
            ("contains(a)", "takes 2 arguments"),
            ("contains(a, 1)", "needs text"),
            ("a =~ b", "quoted regex"),
            ("a =~ '('", "invalid regex"),
            ("'abc", "unclosed"),
            ("a $ b", "unexpected '$'"),
            ("a b", "unexpected 'b'"),
            ("(a > 1", "expected ')'"),
            ("round(a, b)", "whole number"),
            ("(a > 1) == (b > 1)", "cannot compare a condition"),
        ],
    )
    def test_condition_is_rejected_with_a_reason(self, source, message):
        with pytest.raises(ExprError, match=re.escape(message)):
            compile_condition(source)

    def test_quoted_text_may_be_tested_for_equality(self):
        # Leading zeros matter for codes; ordering is where quoting misleads.
        assert compile_condition("zip == '01234'").matches(ROW.get)

    def test_resolver_maps_names_and_reports_missing_columns(self):
        names = {"latency": "Latency"}
        expr = compile_condition("latency > 500", names.get)
        assert expr.columns == ("Latency",)
        assert expr.matches({"Latency": "600"}.get)
        with pytest.raises(ExprError, match="no column 'nope'"):
            compile_condition("nope > 1", names.get)


# ── filters and columns built on it ──────────────────────────────────


def _columns(*names: str) -> list[Column]:
    return [
        Column(name=n, labels=set(), render_position=i, data_position=i, hidden=False)
        for i, n in enumerate(names)
    ]


class TestFilterIntegration:
    ROWS = [["h1", "600", "200"], ["h2", "n/a", "503"], ["h3", "20", "503"], ["h4", ""]]

    def _lookup(self, shift=0):
        idx = {"host": 0 + shift, "latency": 1 + shift, "status": 2 + shift}
        return lambda name, _render=False: idx.get(name)

    def test_expression_filter_decides_rows(self):
        f = Filter.where(compile_condition("latency > 500 || status == 503"))
        kept = [r[0] for r in self.ROWS if matches_all_filters(r, [f], self._lookup())]
        assert kept == ["h1", "h2", "h3"]

    def test_short_row_is_unknown_not_an_error(self):
        f = Filter.where(compile_condition("status == 503"))
        assert matches_all_filters(["h4", ""], [f], self._lookup()) is False

    def test_count_cell_offset(self):
        f = Filter.where(compile_condition("latency > 500"))
        assert matches_all_filters(
            ["h1", "600", "200"],
            [f],
            self._lookup(shift=1),
            adjust_for_count=True,
            has_unique_columns=True,
        )

    def test_attribution_agrees_with_the_matcher(self):
        filters = [
            Filter(column="host", pattern=re.compile("h[123]"), exclude=False),
            Filter.where(compile_condition("latency > 100")),
            Filter.where(compile_condition("status != 200")),
        ]
        for row in self.ROWS[:3]:
            rejected = first_rejecting_filter(row, filters, self._lookup())
            assert (rejected is None) == matches_all_filters(
                row, filters, self._lookup()
            )
        assert [
            first_rejecting_filter(r, filters, self._lookup()) for r in self.ROWS[:3]
        ] == [2, 1, 1]

    def test_filter_text_and_kind(self):
        f = Filter.where(compile_condition("latency > 500"))
        assert f.text == "latency > 500"
        assert not f.any_column
        assert Filter(column=None, pattern=re.compile("x")).any_column


class TestComputedColumn:
    def _cols(self, **exprs: str) -> list[Column]:
        cols = _columns("host", "latency", "msg")
        for name, source in exprs.items():
            pos = len(cols)
            cols.append(
                Column(
                    name=name,
                    labels=set(),
                    render_position=pos,
                    data_position=pos,
                    hidden=False,
                    computed=True,
                    expr=compile_expr(source),
                )
            )
        return cols

    def test_value_is_appended(self):
        cols = self._cols(secs="latency / 1000")
        assert split_line("h1,1500,ok", ",", cols) == ["h1", "1500", "ok", "1.5"]

    def test_unknown_leaves_an_empty_cell_and_keeps_the_row_length(self):
        cols = self._cols(secs="latency / 1000")
        assert split_line("h1,n/a,ok", ",", cols) == ["h1", "n/a", "ok", ""]

    def test_a_column_can_use_an_earlier_computed_column(self):
        cols = self._cols(secs="latency / 1000", slow="secs > 1")
        assert split_line("h1,1500,ok", ",", cols)[-2:] == ["1.5", "true"]

    def test_brackets_in_a_text_result_are_kept_as_they_are(self):
        cols = self._cols(loud="upper(msg)")
        assert split_line("h1,1,[warn]", ",", cols)[-1] == "[WARN]"


# ── through the app ──────────────────────────────────────────────────


def _requests(n: int = 300) -> list[str]:
    """A CSV whose latency column has text and empty cells mixed in."""
    rows = []
    for i in range(n):
        latency = str((i * 37) % 1200)
        if i % 60 == 8:
            latency = "n/a"
        if i in (11, 12):
            latency = ""
        rows.append(f"h{i % 3},{latency},{200 if i % 4 else 503},{(i * 13) % 5000}")
    return ["host,latency,status,bytes", *rows]


def _independent(lines: list[str]) -> list[dict[str, str]]:
    reader = csv.DictReader(io.StringIO("\n".join(lines)))
    return list(reader)


def _int(text: str) -> int | None:
    return int(text) if text.isdigit() else None


@pytest.fixture
def workdir():
    d = tempfile.mkdtemp(prefix="nlexpr")
    yield d
    shutil.rmtree(d, ignore_errors=True)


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


def _file_app(workdir: str, lines: list[str]) -> tuple[NlessApp, StdinLineStream]:
    path = os.path.join(workdir, "requests.csv")
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    cli = CliArgs(
        delimiter=None, filters=[], unique_keys=set(), sort_by=None, filename=path
    )
    stream = StdinLineStream(cli, file_name=path, new_fd=None)
    return NlessApp(cli_args=cli, starting_stream=stream), stream


async def _ex(pilot, app, command: str) -> None:
    await pilot.press(":")
    await pilot.pause()
    app.query_one("#exmode_input")._input.value = command
    await pilot.pause()
    await pilot.press("enter")
    await _settle(pilot, app)


async def _view(pilot, app, source, spec: dict):
    done: Future = Future()
    app._create_view_from_spec(source, parse_view_spec(spec), "t", done)
    await _settle(pilot, app)
    buf, _warnings = done.result(timeout=10)
    await _settle(pilot, app)
    return buf


def _rows(buf) -> list[list[str]]:
    return buffer_rows(buf, limit=1000)["rows"]


def _check(buf) -> dict:
    return accounting.reconcile(accounting.snapshot(buf))


def _capture_notes(app) -> list[tuple[str, dict]]:
    notes: list[tuple[str, dict]] = []
    app.notify = lambda message, **kw: notes.append((message, kw))
    return notes


async def _wait_for(pilot, predicate) -> bool:
    for _ in range(300):
        if predicate():
            return True
        await pilot.pause(delay=0.01)
    return False


class TestWhere:
    async def test_rows_match_an_independent_count(self, workdir):
        lines = _requests()
        truth = _independent(lines)
        expected = [
            list(r.values())
            for r in truth
            if (_int(r["latency"]) or 0) > 500 and r["status"] != "200"
        ]
        # Unknown: latency is not a number and the other side does not decide
        unknown = sum(
            1 for r in truth if _int(r["latency"]) is None and r["status"] != "200"
        )
        assert expected and unknown == 6

        app, stream = _file_app(workdir, lines)
        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            notes = _capture_notes(app)

            await _ex(pilot, app, "where latency > 500 && status != 200")

            assert len(app.buffers) == 2
            buf = app._get_current_buffer()
            assert _rows(buf) == expected

            result = _check(buf)
            assert result["reconciles"] is True, result["problems"]
            step = [s for s in result["steps"] if s["step"] == "filter"][0]
            assert step["detail"] == "where latency > 500 && status != 200"
            assert step["dropped"] == len(truth) - len(expected)
            assert step["not_evaluated"] == unknown
            assert len(step["examples"]) == accounting.MAX_EXAMPLES
            text = "\n".join(accounting.format_accounting(result))
            assert "6 of them could not be evaluated" in text

            # The user is told without having to ask
            assert await _wait_for(
                pilot, lambda: any("could not be evaluated" in m for m, _ in notes)
            )
            message, kw = next(n for n in notes if "could not be evaluated" in n[0])
            assert "6 rows could not be evaluated and were left out" in message
            assert kw["severity"] == "warning"

    async def test_no_warning_when_every_row_is_evaluated(self, workdir):
        app, stream = _file_app(workdir, _requests())
        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            notes = _capture_notes(app)

            await _ex(pilot, app, "where status == 503 && bytes < 1000")
            await pilot.pause(delay=0.5)

            result = _check(app._get_current_buffer())
            assert result["reconciles"] is True
            assert "not_evaluated" not in result["steps"][-1]
            assert not any("could not be evaluated" in m for m, _ in notes)

    async def test_column_names_ignore_case(self, workdir):
        lines = _requests()
        expected = sum(1 for r in _independent(lines) if r["status"] == "503")
        app, stream = _file_app(workdir, lines)
        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _ex(pilot, app, "where STATUS == 503")
            assert len(_rows(app._get_current_buffer())) == expected

    @pytest.mark.parametrize(
        "command, message",
        [
            ("where latency >", "ends too early"),
            ("where nope > 1", "no column 'nope'"),
            ("where latency", "needs a condition"),
            ("where status > '500'", "remove the quotes"),
            ("where", "Usage: where"),
            ("let secs latency / 1000", "Usage: let"),
            ("let host = latency / 1000", "already exists"),
            ("let x = nope + 1", "no column 'nope'"),
        ],
    )
    async def test_a_mistake_opens_no_tab_and_keeps_the_prompt(
        self, workdir, command, message
    ):
        app, stream = _file_app(workdir, _requests(20))
        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            notes = _capture_notes(app)

            await _ex(pilot, app, command)

            assert len(app.buffers) == 1
            assert any(
                message in m and kw.get("severity") == "error" for m, kw in notes
            ), notes
            assert app.query("#exmode_input")

    async def test_grouped_view_can_be_filtered_on_its_key(self, workdir):
        lines = _requests()
        truth = _independent(lines)
        expected = sum(
            1 for r in truth if r["host"] == "h1" and (_int(r["bytes"]) or 0) >= 2500
        )
        app, stream = _file_app(workdir, lines)
        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            grouped = await _view(pilot, app, app.buffers[0], {"unique": ["host"]})
            assert len(_rows(grouped)) == 3
            notes = _capture_notes(app)

            await _ex(pilot, app, "where host == 'h1' && bytes >= 2500")

            buf = app._get_current_buffer()
            assert _rows(buf) == [[str(expected), "h1"]]
            result = _check(buf)
            assert result["reconciles"] is True, result["problems"]
            assert result["shown"] == {"rows": 1, "sum_of_counts": expected}

            await _ex(pilot, app, "where count > 1")
            assert any("added by nless" in m for m, _ in notes)

    async def test_rows_that_arrive_later_are_filtered_too(self):
        lines = _requests(400)
        truth = _independent(lines)
        expected = [
            list(r.values())
            for r in truth
            if (_int(r["latency"]) or 0) > 500 and r["status"] != "200"
        ]
        r_fd, w_fd = os.pipe()
        cli = CliArgs(delimiter=None, filters=[], unique_keys=set(), sort_by=None)
        stream = StdinLineStream(cli, file_name=None, new_fd=r_fd)
        app = NlessApp(cli_args=cli, starting_stream=stream)
        release = threading.Event()

        def writer():
            os.write(w_fd, ("\n".join(lines[:101]) + "\n").encode())
            release.wait(timeout=20)
            for start in range(101, len(lines), 7):
                os.write(w_fd, ("\n".join(lines[start : start + 7]) + "\n").encode())
                time.sleep(0.005)
            os.close(w_fd)

        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            threading.Thread(target=writer, daemon=True).start()
            assert await _wait_for(
                pilot, lambda: len(app.buffers[0].displayed_rows) == 100
            )
            await _ex(pilot, app, "where latency > 500 && status != 200")
            buf = app._get_current_buffer()
            assert 0 < len(_rows(buf)) < len(expected)

            release.set()
            assert await _wait_for(pilot, lambda: stream.done)
            await _settle(pilot, app)

            assert _rows(buf) == expected
            result = _check(buf)
            assert result["reconciles"] is True, result["problems"]
            assert result["source"]["lines"] == len(lines)


class TestLet:
    async def test_computed_column_is_exact(self, workdir):
        lines = _requests()
        truth = _independent(lines)
        app, stream = _file_app(workdir, lines)
        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            notes = _capture_notes(app)

            await _ex(pilot, app, "let kb = bytes / 1000")

            buf = app._get_current_buffer()
            rows = _rows(buf)
            assert len(rows) == len(truth)
            assert buffer_rows(buf)["columns"][-1] == "kb"
            for row, source in zip(rows, truth):
                assert row[:4] == list(source.values())
                # Checked by multiplying back, exactly, with no float in sight
                assert Decimal(row[4]) * 1000 == int(source["bytes"])

            column = describe_buffer(buf)["columns"][-2]
            assert column["name"] == "kb"
            assert column["derived_from"] == {
                "via": "expr",
                "expr": "bytes / 1000",
                "columns": ["bytes"],
            }
            await pilot.pause(delay=0.5)
            assert not any("could not be evaluated" in m for m, _ in notes)

            # The new column can be filtered on like any other
            await _ex(pilot, app, "where kb >= 4.5")
            expected = sum(1 for r in truth if int(r["bytes"]) >= 4500)
            assert len(_rows(app._get_current_buffer())) == expected
            assert _check(app._get_current_buffer())["reconciles"] is True

    async def test_rows_that_cannot_be_computed_are_empty_and_reported(self, workdir):
        lines = _requests()
        truth = _independent(lines)
        bad = sum(1 for r in truth if _int(r["latency"]) is None)
        assert bad == 7
        app, stream = _file_app(workdir, lines)
        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            notes = _capture_notes(app)

            await _ex(pilot, app, "add-column `in seconds` = latency / 1000")

            buf = app._get_current_buffer()
            rows = _rows(buf)
            assert len(rows) == len(truth)  # no row is lost
            for row, source in zip(rows, truth):
                latency = _int(source["latency"])
                if latency is None:
                    assert row[4] == ""
                else:
                    assert Decimal(row[4]) * 1000 == latency

            result = _check(buf)
            assert result["reconciles"] is True, result["problems"]
            note = (
                "column 'in seconds' = latency / 1000: could not be evaluated "
                f"for {bad} of {len(truth)} rows, which have an empty value"
            )
            assert note in result["notes"]
            assert await _wait_for(pilot, lambda: any(note in m for m, _ in notes))


class TestAgentSpec:
    async def test_compute_and_where_build_the_view(self, workdir):
        lines = _requests()
        truth = _independent(lines)
        expected: dict[str, int] = {}
        for r in truth:
            latency = _int(r["latency"])
            if latency is not None and latency >= 600 and r["status"] != "200":
                expected[r["host"]] = expected.get(r["host"], 0) + 1
        app, stream = _file_app(workdir, lines)
        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            spec = {
                "compute": [{"name": "secs", "expr": "latency / 1000"}],
                "where": ["secs >= 0.6 && status != 200"],
                "unique": ["host"],
            }

            buf = await _view(pilot, app, app.buffers[0], spec)

            assert {r[1]: int(r[0]) for r in _rows(buf)} == expected
            described = describe_buffer(buf)
            assert described["filters"] == [{"where": "secs >= 0.6 && status != 200"}]
            assert described["recipe"] == [
                "compute secs = latency / 1000",
                "where secs >= 0.6 && status != 200",
                "group by host",
                "sort by count ▼",
            ]
            result = _check(buf)
            assert result["reconciles"] is True, result["problems"]
            assert result["shown"]["sum_of_counts"] == sum(expected.values())

    async def test_a_bad_expression_fails_the_view_instead_of_widening_it(
        self, workdir
    ):
        app, stream = _file_app(workdir, _requests(20))
        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            done: Future = Future()
            spec = parse_view_spec({"where": ["nope > 1"]})

            app._create_view_from_spec(app.buffers[0], spec, "t", done)
            await _settle(pilot, app)

            with pytest.raises(ControlError, match="no column 'nope'"):
                done.result(timeout=10)
            assert len(app.buffers) == 1

    async def test_agent_reaches_it_through_the_bridge(self, workdir, monkeypatch):
        """extract feeds compute, compute feeds where, over the real socket."""
        lines = ["user,email,spend"]
        for i in range(120):
            domain = ("corp.com", "mail.org", "bad")[i % 3]
            email = f"u{i}@{domain}" if domain != "bad" else f"u{i}"
            lines.append(f"u{i},{email},{i * 25}")
        expected = sum(
            1
            for r in _independent(lines)
            if r["email"].endswith("@corp.com") and int(r["spend"]) / 100 >= 12.5
        )
        assert expected

        monkeypatch.setattr(mcp_bridge, "socket_dir", lambda: workdir)
        app, stream = _file_app(workdir, lines)
        async with app.run_test(size=(140, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            server = ControlServer(
                app, path=os.path.join(workdir, f"{os.getpid()}.sock")
            )
            server.start()
            try:
                resp = await asyncio.to_thread(
                    mcp_bridge.handle_message,
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "tools/call",
                        "params": {
                            "name": "nless_create_view",
                            "arguments": {
                                "extract": [
                                    {"column": "email", "pattern": ".*@(?P<domain>.+)"}
                                ],
                                "compute": [
                                    {"name": "hundreds", "expr": "spend / 100"},
                                    {"name": "big", "expr": "hundreds >= 12.5"},
                                ],
                                "where": "domain == 'corp.com' && big == 'true'",
                            },
                        },
                    },
                )
                await _settle(pilot, app)
            finally:
                server.stop()

            assert resp["result"]["isError"] is False, resp
            body = json.loads(resp["result"]["content"][0]["text"])
            assert body["row_count"] == expected
            assert body["accounting"]["reconciles"] is True
            rows = _rows(app.buffers[-1])
            assert len(rows) == expected
            assert all(r[3:] == ["corp.com", r[4], "true"] for r in rows)
            assert all(Decimal(r[4]) * 100 == int(r[2]) for r in rows)

    @pytest.mark.parametrize(
        "spec, message",
        [
            ({"where": ["latency >"]}, "ends too early"),
            ({"where": ["latency + 1"]}, "needs a condition"),
            ({"where": [5]}, "'where' must be"),
            ({"compute": [{"name": "x"}]}, "each compute needs"),
            ({"compute": [{"name": "x", "expr": "foo(1)"}]}, "unknown function"),
            ({"compute": "x = 1"}, "'compute' must be a list"),
        ],
    )
    def test_spec_is_validated_before_anything_is_built(self, spec, message):
        with pytest.raises(ControlError, match=re.escape(message)):
            parse_view_spec(spec)

    def test_one_condition_may_be_given_as_a_string(self):
        spec = parse_view_spec({"where": "latency > 500"})
        assert spec.where == ["latency > 500"]
        assert describe_spec(spec) == ["where latency > 500"]


class TestSession:
    LINES = ["host,latency,status", "h1,600,200", "h2,n/a,503", "h3,20,503"]

    async def _buffer_with_expressions(self, pilot, app):
        app.buffers[0].add_logs(self.LINES)
        await _settle(pilot, app)
        await _ex(pilot, app, "let secs = latency / 1000")
        await _ex(pilot, app, "where secs < 1 && status != 200")
        return app._get_current_buffer()

    async def test_expressions_survive_a_save_and_load(self):
        cli = CliArgs(delimiter=None, filters=[], unique_keys=set(), sort_by=None)
        app = NlessApp(cli_args=cli, starting_stream=None)
        async with app.run_test(size=(120, 30)) as pilot:
            buf = await self._buffer_with_expressions(pilot, app)
            assert _rows(buf) == [["h3", "20", "503", "0.02"]]

            saved = asdict(capture_buffer_state(buf))

        assert saved["filters"][0]["expr"] == "secs < 1 && status != 200"
        assert [c["expr"] for c in saved["computed_columns"]] == ["latency / 1000"]

        app = NlessApp(cli_args=cli, starting_stream=None)
        async with app.run_test(size=(120, 30)) as pilot:
            fresh = app.buffers[0]
            fresh.add_logs(self.LINES)
            await _settle(pilot, app)

            skipped = apply_buffer_state(fresh, _deserialize_buffer_state(saved))
            await _settle(pilot, app)

            assert skipped == []
            assert fresh.query.filters[0].expr.source == "secs < 1 && status != 200"
            assert [c.expr.source for c in fresh.current_columns if c.expr] == [
                "latency / 1000"
            ]
            cells = split_line("h3,20,503", ",", fresh.current_columns)
            assert cells == ["h3", "20", "503", "0.02"]

    async def test_an_expression_that_no_longer_applies_is_reported(self):
        cli = CliArgs(delimiter=None, filters=[], unique_keys=set(), sort_by=None)
        app = NlessApp(cli_args=cli, starting_stream=None)
        async with app.run_test(size=(120, 30)) as pilot:
            buf = await self._buffer_with_expressions(pilot, app)
            saved = asdict(capture_buffer_state(buf))

        app = NlessApp(cli_args=cli, starting_stream=None)
        async with app.run_test(size=(120, 30)) as pilot:
            fresh = app.buffers[0]
            fresh.add_logs(["host,status", "h1,200"])  # no latency column
            await _settle(pilot, app)

            skipped = apply_buffer_state(fresh, _deserialize_buffer_state(saved))

            assert any("computed column 'secs'" in s for s in skipped)
            assert any("filter where secs < 1" in s for s in skipped)
            assert fresh.query.filters == []


class TestSurfaces:
    def test_status_bar_shows_the_condition(self):
        f = Filter.where(compile_condition("latency > 500"))
        assert "where latency > 500" in _status_text([f])

    def test_suggestions_complete_column_names(self):
        class _Buf:
            current_columns = _columns("host", "latency", "response time")

        class _App:
            def _get_current_buffer(self):
                return _Buf()

        provider = ExModeSuggestionProvider(_App())
        assert provider.get_suggestions("where la") == ["where latency"]
        assert provider.get_suggestions("where latency > 5 && re") == [
            "where latency > 5 && `response time`"
        ]
        assert provider.get_suggestions("let secs") == []
        assert provider.get_suggestions("let secs = h") == ["let secs = host"]
        assert "where" in provider.get_suggestions("wh")


def _status_text(filters) -> str:
    return build_status_text(
        sort_column=None,
        sort_reverse=False,
        filters=filters,
        search_term=None,
        search_matches_count=0,
        current_match_index=-1,
        total_rows=100,
        total_cols=5,
        current_row=1,
        current_col=1,
        is_tailing=False,
        unique_column_names=set(),
        loading_reason=None,
    )
