"""Time windows: which window a timestamp falls in."""

from __future__ import annotations

import os
import time
from datetime import datetime, timedelta, timezone

import pytest

from nless.timebucket import WindowError, bucket_start, format_window, parse_window


class TestWindowSize:
    @pytest.mark.parametrize(
        "text, seconds",
        [
            ("1s", 1),
            ("30s", 30),
            ("5m", 300),
            ("15M", 900),
            ("1h", 3600),
            ("1h30m", 5400),
            ("90s", 90),
            (" 6 h ", 21600),
            ("1d", 86400),
            ("24h", 86400),
        ],
    )
    def test_sizes(self, text, seconds):
        assert parse_window(text) == seconds

    @pytest.mark.parametrize("text", ["7m", "2d", "25h", "7s", "1h1s", "13m"])
    def test_a_window_must_divide_a_day(self, text):
        with pytest.raises(WindowError, match="does not divide a day evenly"):
            parse_window(text)

    @pytest.mark.parametrize("text", ["", "5", "abc", "5 minutes", "m", "1.5h", "-5m"])
    def test_not_a_size(self, text):
        with pytest.raises(WindowError, match="is not a bucket size"):
            parse_window(text)

    def test_nothing_is_too_short(self):
        with pytest.raises(WindowError, match="at least 1s"):
            parse_window("0s")

    @pytest.mark.parametrize(
        "seconds, text",
        [(1, "1s"), (90, "1m30s"), (300, "5m"), (5400, "1h30m"), (86400, "1d")],
    )
    def test_written_back(self, seconds, text):
        assert format_window(seconds) == text
        assert parse_window(text) == seconds


class TestBucketStart:
    @pytest.mark.parametrize(
        "cell, five_minutes, day",
        [
            # the clock time in the cell is rounded down; its offset is kept
            ("2026-03-09 14:07:31", "2026-03-09 14:05:00", "2026-03-09 00:00:00"),
            ("2026-03-09T14:07:31", "2026-03-09 14:05:00", "2026-03-09 00:00:00"),
            ("2026-03-09 14:07:31.250", "2026-03-09 14:05:00", "2026-03-09 00:00:00"),
            ("2026-03-09 14:07:31,250", "2026-03-09 14:05:00", "2026-03-09 00:00:00"),
            ("2026-03-09T14:07:31Z", "2026-03-09 14:05:00Z", "2026-03-09 00:00:00Z"),
            (
                "2026-03-09T14:07:31+00:00",
                "2026-03-09 14:05:00Z",
                "2026-03-09 00:00:00Z",
            ),
            (
                "2026-03-09T14:07:31+02:00",
                "2026-03-09 14:05:00+02:00",
                "2026-03-09 00:00:00+02:00",
            ),
            (
                "2026-03-09T23:59:59-05:30",
                "2026-03-09 23:55:00-05:30",
                "2026-03-09 00:00:00-05:30",
            ),
            ("2026-03-09", "2026-03-09 00:00:00", "2026-03-09 00:00:00"),
            ("2026/03/09 14:07:31", "2026-03-09 14:05:00", "2026-03-09 00:00:00"),
            # Apache and nginx access logs
            (
                "09/Mar/2026:14:07:31 +0200",
                "2026-03-09 14:05:00+02:00",
                "2026-03-09 00:00:00+02:00",
            ),
            (
                "09/mar/2026:14:07:31 +0000",
                "2026-03-09 14:05:00Z",
                "2026-03-09 00:00:00Z",
            ),
            ("09/Mar/2026:14:07:31", "2026-03-09 14:05:00", "2026-03-09 00:00:00"),
            # Unix time, in seconds and in milliseconds, is read as UTC
            ("1773065251", "2026-03-09 14:05:00Z", "2026-03-09 00:00:00Z"),
            ("1773065251.75", "2026-03-09 14:05:00Z", "2026-03-09 00:00:00Z"),
            ("1773065251123", "2026-03-09 14:05:00Z", "2026-03-09 00:00:00Z"),
            # syslog has no year, and neither has its window
            ("Mar  9 14:07:31", "Mar 09 14:05:00", "Mar 09 00:00:00"),
            ("Mar 19 00:00:00", "Mar 19 00:00:00", "Mar 19 00:00:00"),
            ("feb 29 23:59:59", "Feb 29 23:55:00", "Feb 29 00:00:00"),
            # surrounding blanks do not matter
            ("  2026-03-09 14:07:31 ", "2026-03-09 14:05:00", "2026-03-09 00:00:00"),
        ],
    )
    def test_formats(self, cell, five_minutes, day):
        assert bucket_start(cell, 300) == five_minutes
        assert bucket_start(cell, 86400) == day

    @pytest.mark.parametrize(
        "cell",
        [
            "",
            "   ",
            "hello",
            "200",
            "14:07:31",
            "2026-02-30 10:00:00",
            "2026-03-09 24:00:01",
            "2026/02/30 10:00:00",
            "2026/03/09 14:61:00",
            "31/Feb/2026:10:00:00 +0000",
            "09/Foo/2026:10:00:00 +0000",
            "09/Mar/2026:25:00:00 +0000",
            "09/Mar/2026:10:00:00 +9900",
            "Feb 30 10:00:00",
            "Foo 10 10:00:00",
            "Mar 10 10:00:61",
            "Mar 10",
            "12345678901",
            "177306525112",
            "2026-03-09 14:07:31 and more",
        ],
    )
    def test_not_a_timestamp(self, cell):
        assert bucket_start(cell, 300) is None

    @pytest.mark.parametrize("window", [1, 10, 60, 300, 900, 3600, 21600, 86400])
    def test_every_second_of_two_days_lands_in_the_right_window(self, window):
        """Checked against plain arithmetic on seconds since the first midnight."""
        first = datetime(2024, 2, 28)
        step = 7 if window < 60 else 61
        for elapsed in range(0, 2 * 86400, step):
            at = first + timedelta(seconds=elapsed)
            expected = first + timedelta(seconds=elapsed // window * window)
            assert bucket_start(at.isoformat(sep=" "), window) == expected.isoformat(
                sep=" "
            )

    def test_a_window_holds_its_start_and_not_its_end(self):
        assert bucket_start("2026-03-09 14:05:00", 300) == "2026-03-09 14:05:00"
        assert bucket_start("2026-03-09 14:09:59.999", 300) == "2026-03-09 14:05:00"
        assert bucket_start("2026-03-09 14:10:00", 300) == "2026-03-09 14:10:00"

    def test_unix_time_agrees_with_the_same_moment_written_out(self):
        for seconds in range(1_700_000_000, 1_700_000_000 + 3 * 86400, 997):
            written = datetime.fromtimestamp(seconds, timezone.utc).isoformat()
            for window in (60, 900, 3600, 86400):
                assert bucket_start(str(seconds), window) == bucket_start(
                    written, window
                )
                assert bucket_start(f"{seconds}042", window) == bucket_start(
                    written, window
                )

    @pytest.mark.skipif(not hasattr(time, "tzset"), reason="needs tzset")
    @pytest.mark.parametrize("zone", ["UTC", "America/New_York", "Asia/Kolkata"])
    def test_the_machines_time_zone_makes_no_difference(self, zone, monkeypatch):
        cells = [
            "2026-03-09 14:07:31",
            "2026-03-09T14:07:31+02:00",
            "1773065251",
            "09/Mar/2026:14:07:31 +0200",
            "Mar  9 14:07:31",
        ]
        expected = [
            "2026-03-09 14:00:00",
            "2026-03-09 14:00:00+02:00",
            "2026-03-09 14:00:00Z",
            "2026-03-09 14:00:00+02:00",
            "Mar 09 14:00:00",
        ]
        monkeypatch.setenv("TZ", zone)
        time.tzset()
        try:
            assert [bucket_start(c, 3600) for c in cells] == expected
        finally:
            monkeypatch.undo()
            if "TZ" not in os.environ:
                os.environ.pop("TZ", None)
            time.tzset()


# ── in the app ───────────────────────────────────────────────────────

import asyncio  # noqa: E402
import contextlib  # noqa: E402
import io  # noqa: E402
import random  # noqa: E402
import shutil  # noqa: E402
import sqlite3  # noqa: E402
import tempfile  # noqa: E402
import threading  # noqa: E402
from collections import Counter  # noqa: E402
from concurrent.futures import Future  # noqa: E402
from decimal import Decimal  # noqa: E402

from nless import accounting  # noqa: E402
from nless import recipe as R  # noqa: E402
from nless.app import NlessApp  # noqa: E402
from nless.control import parse_view_spec  # noqa: E402
from nless.expr import ExprError, compile_expr  # noqa: E402
from nless.input import StdinLineStream  # noqa: E402
from nless.recipepanel import describe_view  # noqa: E402
from nless.suggestions import ExModeSuggestionProvider  # noqa: E402
from nless.types import CliArgs  # noqa: E402

SIZE = (140, 45)
START = datetime(2026, 3, 9, 13, 58, 7)
NOT_TIMES = ["not a time", "", "2026-02-30 10:00:00", "14:07:31"]


def _log(n: int = 600, seed: int = 7, bad_every: int = 0) -> list[str]:
    """Requests about every eleven seconds, over a little under two hours."""
    rng = random.Random(seed)
    at = START
    lines = ["time,status,latency"]
    for i in range(n):
        at += timedelta(seconds=rng.randint(1, 21), milliseconds=rng.randint(0, 999))
        time_cell = at.isoformat(sep=" ", timespec="milliseconds")
        if bad_every and i % bad_every == 3:
            time_cell = NOT_TIMES[(i // bad_every) % len(NOT_TIMES)]
        lines.append(f"{time_cell},{200 if i % 6 else 503},{(i * 37) % 900}")
    return lines


def _sqlite(lines: list[str], window: int) -> list[tuple[str, int, int]]:
    """(window start, rows, sum of latency) worked out by sqlite."""
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE t (time TEXT, status TEXT, latency INTEGER)")
    conn.executemany(
        "INSERT INTO t VALUES (?, ?, ?)", [line.split(",") for line in lines[1:]]
    )
    return conn.execute(
        "SELECT COALESCE(strftime('%Y-%m-%d %H:%M:%S',"
        "  CAST(strftime('%s', time) AS INTEGER) / ? * ?, 'unixepoch'), '') AS w,"
        " COUNT(*), SUM(latency) FROM t GROUP BY w ORDER BY w",
        (window, window),
    ).fetchall()


@pytest.fixture
def workdir():
    d = tempfile.mkdtemp(prefix="nlbucket")
    yield d
    shutil.rmtree(d, ignore_errors=True)


def _write(workdir: str, lines: list[str]) -> str:
    path = os.path.join(workdir, "requests.csv")
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return path


def _app(path: str | None, fd: int | None = None):
    cli = CliArgs(
        delimiter=None, filters=[], unique_keys=set(), sort_by=None, filename=path
    )
    stream = StdinLineStream(cli, file_name=path, new_fd=fd)
    return NlessApp(cli_args=cli, starting_stream=stream), stream


async def _settle(pilot, app):
    settled = 0
    for _ in range(800):
        await pilot.pause(delay=0.01)
        if all(not b.loading_state.reason for b in app.buffers):
            settled += 1
            if settled >= 8:
                return
        else:
            settled = 0


async def _start(pilot, app, stream):
    threading.Thread(target=stream.run, daemon=True).start()
    await _settle(pilot, app)


async def _ex(pilot, app, command: str) -> None:
    await pilot.press(":")
    await pilot.pause()
    app.query_one("#exmode_input")._input.value = command
    await pilot.pause()
    await pilot.press("enter")
    await _settle(pilot, app)


def _table(buf) -> tuple[list[str], list[list[str]]]:
    return R._visible_table(buf)


def _account(buf) -> dict:
    return accounting.reconcile(accounting.snapshot(buf))


def _errors(app) -> list[str]:
    return [str(n.message) for n in app._notifications if n.severity == "error"]


class TestInExpressions:
    def test_a_window_is_text(self):
        expr = compile_expr("bucket(time, '5m')")
        assert expr.kind == "text"
        assert expr.columns == ("time",)
        assert expr.text({"time": "2026-03-09T14:07:31Z"}.get) == "2026-03-09 14:05:00Z"

    def test_what_is_not_a_time_is_unknown(self):
        expr = compile_expr("bucket(time, '5m')")
        assert expr.evaluate({"time": "soon"}.get) is None
        assert expr.evaluate({"time": ""}.get) is None
        assert expr.evaluate({}.get) is None
        assert expr.text({"time": "soon"}.get) == ""

    def test_in_a_condition(self):
        expr = compile_expr("bucket(time, '1h') == '2026-03-09 14:00:00Z'")
        assert expr.matches({"time": "1773065251"}.get)
        assert not expr.matches({"time": "1773068851"}.get)
        assert not expr.matches({"time": "soon"}.get)

    @pytest.mark.parametrize(
        "source, message",
        [
            ("bucket(time, 5)", "needs its bucket size in quotes"),
            ("bucket(time, size)", "needs its bucket size in quotes"),
            ("bucket(time, '7m')", "does not divide a day evenly"),
            ("bucket(time, 'soon')", "is not a bucket size"),
            ("bucket(time)", "takes 2 arguments"),
            ("bucket(1, '5m')", "needs a column of timestamps, got a number"),
            ("bucket(time, '5m') + 1", "needs numbers"),
        ],
    )
    def test_mistakes_are_refused_before_any_row_is_read(self, source, message):
        with pytest.raises(ExprError, match=message):
            compile_expr(source)


class TestBucketCommand:
    @pytest.mark.parametrize("size, window", [("1m", 60), ("15m", 900), ("1h", 3600)])
    async def test_counts_per_window_match_sqlite(self, workdir, size, window):
        lines = _log()
        app, stream = _app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, f"bucket time {size}")
            buf = app._get_current_buffer()
            columns, rows = _table(buf)
            assert columns == ["count", f"time_{size}"]
            expected = _sqlite(lines, window)
            # in time order, every window sqlite found, with sqlite's count
            assert rows == [[str(n), start] for start, n, _ in expected]
            assert sum(int(r[0]) for r in rows) == len(lines) - 1
            result = _account(buf)
            assert result["reconciles"] is True, result
            assert not _errors(app)

    async def test_aggregates_per_window_match_sqlite(self, workdir):
        lines = _log()
        app, stream = _app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, "bucket time 15m")
            await _ex(pilot, app, "agg sum(latency), max(latency)")
            buf = app._get_current_buffer()
            columns, rows = _table(buf)
            assert columns == ["count", "time_15m", "sum(latency)", "max(latency)"]
            expected = _sqlite(lines, 900)
            assert [(r[1], int(r[0]), int(r[2])) for r in rows] == expected
            assert _account(buf)["reconciles"] is True
            assert describe_view(buf).steps == [
                "compute time_15m = bucket(time, '15m')",
                "group by time_15m",
                "aggregate sum(latency), max(latency)",
                "sort by time_15m ▲",
            ]

    async def test_a_time_that_cannot_be_read_is_counted_and_reported(self, workdir):
        lines = _log(bad_every=40)
        unreadable = sum(1 for line in lines[1:] if line.split(",")[0] in NOT_TIMES)
        assert unreadable == 15
        app, stream = _app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, "bucket time 1h")
            buf = app._get_current_buffer()
            _, rows = _table(buf)
            # no row is dropped: they are a group of their own, with no window
            assert rows[0] == [str(unreadable), ""]
            assert sum(int(r[0]) for r in rows) == len(lines) - 1
            # sqlite reads more as a time than nless does ("14:07:31" as a
            # time on 1 January 2000, 30 February as 2 March), so it is
            # asked about the other rows only.
            readable = [line for line in lines if line.split(",")[0] not in NOT_TIMES]
            assert [(r[1], int(r[0])) for r in rows[1:]] == [
                (start, n) for start, n, _ in _sqlite(readable, 3600)
            ]
            result = _account(buf)
            assert result["reconciles"] is True
            note = (
                "column 'time_1h' = bucket(time, '1h'): could not be evaluated "
                f"for {unreadable} of {len(lines) - 1} rows, which have an empty value"
            )
            assert note in result["notes"]
            for _ in range(200):
                await pilot.pause(delay=0.01)
                warned = [
                    str(n.message)
                    for n in app._notifications
                    if n.severity == "warning"
                ]
                if warned:
                    break
            assert any(note in w for w in warned), warned

    async def test_opening_a_window_shows_the_rows_it_counted(self, workdir):
        lines = _log()
        app, stream = _app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, "bucket time 15m")
            grouped = app._get_current_buffer()
            _, windows = _table(grouped)
            for i in (0, 3, len(windows) - 1):
                app.curr_buffer_idx = app.buffers.index(grouped)
                await pilot.pause()
                grouped.query_one(".nless-view").move_cursor(row=i, column=0)
                app._filter_composite_key(grouped)
                await _settle(pilot, app)
                opened = app._get_current_buffer()
                assert opened is not grouped
                columns, rows = _table(opened)
                at = columns.index("time")
                count, start = windows[i]
                assert len(rows) == int(count)
                assert {bucket_start(r[at], 900) for r in rows} == {start}
                expected = [
                    line.split(",")
                    for line in lines[1:]
                    if bucket_start(line.split(",")[0], 900) == start
                ]
                assert [r[at:] for r in rows] == expected

    async def test_added_to_a_view_that_is_already_grouped(self, workdir):
        lines = _log()
        app, stream = _app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            done: Future = Future()
            app._create_view_from_spec(
                app._get_current_buffer(),
                parse_view_spec({"unique": ["status"]}),
                "by status",
                done,
            )
            await _settle(pilot, app)
            done.result(timeout=10)
            await _ex(pilot, app, "bucket time 1h")
            buf = app._get_current_buffer()
            columns, rows = _table(buf)
            assert set(columns) == {"count", "status", "time_1h"}
            got = Counter()
            for row in rows:
                cells = dict(zip(columns, row))
                got[cells["status"], cells["time_1h"]] = int(cells["count"])
            expected = Counter(
                (line.split(",")[1], bucket_start(line.split(",")[0], 3600))
                for line in lines[1:]
            )
            assert got == expected
            assert _account(buf)["reconciles"] is True

    @pytest.mark.parametrize(
        "command, message",
        [
            ("bucket", "Usage: bucket <column> <size>"),
            ("bucket time", "Usage: bucket <column> <size>"),
            ("bucket nope 5m", "nope"),
            ("bucket time 7m", "bucket: a size of 7m does not divide a day evenly"),
            ("bucket time soon", "bucket: 'soon' is not a bucket size"),
        ],
    )
    async def test_mistakes_open_no_view(self, workdir, command, message):
        app, stream = _app(_write(workdir, _log(60)))
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, command)
            assert len(app.buffers) == 1
            assert any(message in e for e in _errors(app)), _errors(app)

    async def test_the_same_window_twice_is_refused(self, workdir):
        app, stream = _app(_write(workdir, _log(60)))
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, "bucket time 5m")
            assert len(app.buffers) == 2
            await _ex(pilot, app, "bucket time 5m")
            assert len(app.buffers) == 2
            assert "bucket: column 'time_5m' already exists" in _errors(app)

    async def test_a_column_name_with_a_space(self, workdir):
        lines = _log(120)
        lines[0] = "seen at,status,latency"
        app, stream = _app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, 'bucket "seen at" 1h')
            buf = app._get_current_buffer()
            columns, rows = _table(buf)
            assert columns == ["count", "seen at_1h"]
            assert [(r[1], int(r[0])) for r in rows] == [
                (start, n) for start, n, _ in _sqlite(lines, 3600)
            ]
            (column,) = [c for c in buf.current_columns if c.name == "seen at_1h"]
            assert column.expr.source == "bucket(`seen at`, '1h')"


class TestWhileRowsArrive:
    async def test_windows_keep_up_and_end_as_the_whole_file_does(self, workdir):
        lines = _log(300)
        r_fd, w_fd = os.pipe()
        app, stream = _app(None, r_fd)
        with os.fdopen(w_fd, "w") as feed:
            async with app.run_test(size=SIZE) as pilot:
                threading.Thread(target=stream.run, daemon=True).start()
                feed.write("\n".join(lines[:61]) + "\n")
                feed.flush()
                await _settle(pilot, app)
                await _ex(pilot, app, "bucket time 15m")
                buf = app._get_current_buffer()
                seen = 61
                while seen < len(lines):
                    feed.write("\n".join(lines[seen : seen + 53]) + "\n")
                    feed.flush()
                    seen = min(seen + 53, len(lines))
                    for _ in range(400):
                        await pilot.pause(delay=0.01)
                        columns, rows = _table(buf)
                        if (
                            sum(int(r[columns.index("count")]) for r in rows)
                            == seen - 1
                        ):
                            break
                    columns, rows = _table(buf)
                    at, n = columns.index("time_15m"), columns.index("count")
                    assert sorted((r[at], int(r[n])) for r in rows) == [
                        (start, count) for start, count, _ in _sqlite(lines[:seen], 900)
                    ]
                await _settle(pilot, app)
                result = await asyncio.to_thread(
                    accounting.account_buffer, buf, app.call_from_thread
                )
                assert result["reconciles"] is True, result


class TestByArrival:
    """Streams that only say how old a row is are bucketed by when it was read."""

    AGES = ["0s", "12s", "31s", "59s"]

    @staticmethod
    def _events(start: int, n: int) -> list[str]:
        return [
            f"{TestByArrival.AGES[i % 4]},{'Warning' if i % 3 else 'Normal'},pod-{i}"
            for i in range(start, start + n)
        ]

    @staticmethod
    def _per_bucket(stream, size: int, keep=lambda line: True) -> list[tuple[str, int]]:
        """Counted from the stream's own record, without nless's bucket code."""
        counts: dict[str, int] = {}
        for line, ts in zip(stream.lines[1:], stream.arrivals[1:]):
            if keep(line):
                at = datetime.fromtimestamp(int(ts) // size * size, tz=timezone.utc)
                key = at.strftime("%Y-%m-%d %H:%M:%S")
                counts[key] = counts.get(key, 0) + 1
        return sorted(counts.items())

    async def _feed(self, pilot, app, stream, feed, lines: list[str]) -> None:
        n = len(stream.lines) + len(lines)
        feed.write("\n".join(lines) + "\n")
        feed.flush()
        for _ in range(600):
            await pilot.pause(delay=0.01)
            if len(stream.lines) >= n:
                break
        assert len(stream.lines) == n
        await _settle(pilot, app)

    @contextlib.asynccontextmanager
    async def _live(self):
        r_fd, w_fd = os.pipe()
        app, stream = _app(None, r_fd)
        with os.fdopen(w_fd, "w") as feed:
            async with app.run_test(size=SIZE) as pilot:
                threading.Thread(target=stream.run, daemon=True).start()
                await self._feed(
                    pilot, app, stream, feed, ["age,type,pod", *self._events(0, 20)]
                )
                yield pilot, app, stream, feed

    async def _three_batches(self, pilot, app, stream, feed) -> None:
        for start, n in ((20, 7), (27, 30), (57, 3)):
            await pilot.pause(delay=1.1)
            await self._feed(pilot, app, stream, feed, self._events(start, n))

    async def _recount(self, app, buf) -> dict:
        return await asyncio.to_thread(
            accounting.account_buffer, buf, app.call_from_thread
        )

    def _counts(self, buf, name: str) -> list[tuple[str, int]]:
        columns, rows = _table(buf)
        at, n = columns.index(name), columns.index("count")
        return [(r[at], int(r[n])) for r in rows]

    async def test_buckets_follow_the_stream_and_are_recounted(self):
        async with self._live() as (pilot, app, stream, feed):
            await _ex(pilot, app, "bucket _arrival 1s")
            assert not _errors(app)
            buf = app._get_current_buffer()
            await self._three_batches(pilot, app, stream, feed)

            expected = self._per_bucket(stream, 1)
            assert len(expected) >= 4
            assert sorted(self._counts(buf, "_arrival_1s")) == expected
            result = await self._recount(app, buf)
            assert result["reconciles"] is True, result

    async def test_rows_read_before_the_command_keep_their_times(self):
        async with self._live() as (pilot, app, stream, feed):
            await self._three_batches(pilot, app, stream, feed)
            await _ex(pilot, app, "bucket _arrival 1s")
            buf = app._get_current_buffer()
            expected = self._per_bucket(stream, 1)
            assert self._counts(buf, "_arrival_1s") == expected
            assert (await self._recount(app, buf))["reconciles"] is True

            # Opening a bucket shows the rows that were read in it
            view = buf.query_one(".nless-view")
            view.move_cursor(row=1, column=0)
            app._filter_composite_key(buf)
            await _settle(pilot, app)
            opened = app._get_current_buffer()
            assert opened is not buf
            assert len(_table(opened)[1]) == expected[1][1]

    async def test_a_recount_notices_a_wrong_time(self):
        async with self._live() as (pilot, app, stream, feed):
            await self._three_batches(pilot, app, stream, feed)
            await _ex(pilot, app, "bucket _arrival 1s")
            buf = app._get_current_buffer()
            stream.arrivals[5] += 3600
            result = _account(buf)
            assert result["reconciles"] is False
            assert "group counts differ" in " ".join(result["problems"])

    async def test_times_that_were_not_recorded_are_not_verified(self):
        async with self._live() as (pilot, app, stream, feed):
            await _ex(pilot, app, "bucket _arrival 1s")
            buf = app._get_current_buffer()
            del stream.arrivals[-1]
            result = _account(buf)
            assert result["reconciles"] is None
            assert "was not recorded" in " ".join(result["unverified"])

    async def test_a_condition_on_arrival_and_the_lines_it_leaves_out(self):
        async with self._live() as (pilot, app, stream, feed):
            await self._three_batches(pilot, app, stream, feed)
            buckets = self._per_bucket(stream, 1)
            first = buckets[0][0]
            await _ex(pilot, app, f"where bucket(_arrival, '1s') > '{first}'")
            assert not _errors(app)
            buf = app._get_current_buffer()
            assert len(_table(buf)[1]) == sum(n for _, n in buckets[1:])
            result = await self._recount(app, buf)
            assert result["reconciles"] is True, result

            # The first tab still shows every line; close it
            app._switch_to_buffer(0)
            app.action_close_active_buffer()
            await _settle(pilot, app)
            buf.action_view_unparsed_logs()
            await _settle(pilot, app)
            excluded = app._get_current_buffer()
            assert excluded is not buf
            recorded = dict(zip(stream.lines, stream.arrivals))
            assert len(excluded.raw_rows) == buckets[0][1]
            assert excluded._arrival_timestamps == [
                recorded[line] for line in excluded.raw_rows
            ]

    async def test_a_view_made_by_an_agent(self):
        spec = {
            "compute": [{"name": "second", "expr": "bucket(_arrival, '1s')"}],
            "where": ["type == 'Warning'"],
            "unique": ["second"],
            "aggregates": ["distinct(pod)"],
            "sort": "second",
        }
        async with self._live() as (pilot, app, stream, feed):
            await self._three_batches(pilot, app, stream, feed)
            done: Future = Future()
            app._create_view_from_spec(
                app._get_current_buffer(), parse_view_spec(spec), "warnings", done
            )
            await _settle(pilot, app)
            buf, warnings = done.result(timeout=10)
            assert not warnings, warnings
            await _settle(pilot, app)
            expected = self._per_bucket(stream, 1, lambda line: "Warning" in line)
            assert self._counts(buf, "second") == expected
            assert (await self._recount(app, buf))["reconciles"] is True

    async def test_a_filter_on_any_column_does_not_search_the_hidden_time(self):
        async with self._live() as (pilot, app, stream, feed):
            await _ex(pilot, app, "let n = len(_arrival)")
            year = str(datetime.now(timezone.utc).year)
            await _ex(pilot, app, f"filter any {year}")
            buf = app._get_current_buffer()
            result = await self._recount(app, buf)
            assert result["reconciles"] is True, result

    async def test_a_recipe_is_refused(self):
        async with self._live() as (pilot, app, stream, feed):
            await _ex(pilot, app, "bucket _arrival 1m")
            with pytest.raises(R.RecipeError, match="different on every run"):
                await asyncio.to_thread(
                    R.export_buffer,
                    app._get_current_buffer(),
                    app.call_from_thread,
                    "minutes",
                )

    async def test_a_recipe_written_by_hand_is_refused_too(self, workdir):
        path = _write(workdir, _log(30))
        app, stream = _app(path)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, "bucket time 1m")
            recipe = await asyncio.to_thread(
                R.export_buffer,
                app._get_current_buffer(),
                app.call_from_thread,
                "minutes",
            )
        for column in recipe["spec"]["compute"]:
            column["expr"] = column["expr"].replace("time", "_arrival")
        out = await asyncio.to_thread(R.replay, recipe, path)
        assert out.code == R.FAILED
        assert "different on every run" in out.error


class TestForAgentsAndRecipes:
    SPEC = {
        "compute": [{"name": "minute", "expr": "bucket(time, '1m')"}],
        "where": ["status == 503"],
        "unique": ["minute"],
        "aggregates": ["avg(latency)"],
        "sort": "minute",
    }

    async def _build(self, pilot, app):
        done: Future = Future()
        app._create_view_from_spec(
            app._get_current_buffer(), parse_view_spec(self.SPEC), "errors", done
        )
        await _settle(pilot, app)
        buf, warnings = done.result(timeout=10)
        assert not warnings, warnings
        await _settle(pilot, app)
        return buf

    async def test_a_spec_counts_errors_per_minute(self, workdir):
        lines = _log()
        app, stream = _app(_write(workdir, lines))
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            buf = await self._build(pilot, app)
            columns, rows = _table(buf)
            assert columns == ["count", "minute", "avg(latency)"]
            expected: dict[str, list[int]] = {}
            for line in lines[1:]:
                time_cell, status, latency = line.split(",")
                if status == "503":
                    expected.setdefault(bucket_start(time_cell, 60), []).append(
                        int(latency)
                    )
            assert [(r[1], int(r[0])) for r in rows] == [
                (start, len(values)) for start, values in sorted(expected.items())
            ]
            for row in rows:
                values = expected[row[1]]
                assert abs(Decimal(row[2]) - Decimal(sum(values)) / len(values)) < (
                    Decimal("0.000001")
                )
            assert _account(buf)["reconciles"] is True

    async def test_a_recipe_replays_to_the_same_table(self, workdir):
        source = _write(workdir, _log())
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            buf = await self._build(pilot, app)
            recipe = await asyncio.to_thread(
                R.export_buffer, buf, app.call_from_thread, "errors"
            )
            columns, rows = _table(buf)
        assert recipe["spec"]["compute"] == self.SPEC["compute"]
        path = os.path.join(workdir, "errors.recipe.json")
        R.save_recipe(recipe, path)
        out, err = io.StringIO(newline=""), io.StringIO()
        code = await asyncio.to_thread(R.run_replay, path, None, "csv", out, err)
        assert code == R.OK, err.getvalue()
        replayed = [line.split(",") for line in out.getvalue().splitlines()]
        assert replayed == [columns, *rows]


class TestCompletion:
    class _App:
        def __init__(self, names):
            self.names = names

        def _get_current_buffer(self):
            class _Column:
                def __init__(self, name):
                    self.name, self.hidden = name, False

            class _Buffer:
                current_columns = [_Column(n) for n in self.names]

            return _Buffer()

    def _provider(self):
        return ExModeSuggestionProvider(
            self._App(["count", "time", "status", "seen at", "sum(latency)"])
        )

    def test_the_command(self):
        provider = self._provider()
        assert "bucket" in provider.get_suggestions("bu")
        assert provider.get_description("bucket") == (
            "group into time buckets (e.g. :bucket time 5m)"
        )

    def test_then_a_column(self):
        provider = self._provider()
        assert provider.get_suggestions("bucket ") == [
            "bucket time",
            "bucket status",
            'bucket "seen at"',
            "bucket _arrival",
        ]
        assert provider.get_suggestions("bucket ti") == ["bucket time"]

    def test_then_a_size(self):
        provider = self._provider()
        assert provider.get_suggestions("bucket time ") == [
            f"bucket time {size}"
            for size in ("1s", "10s", "1m", "5m", "15m", "1h", "1d")
        ]
        assert provider.get_suggestions("bucket time 1") == [
            f"bucket time {size}" for size in ("1s", "10s", "1m", "15m", "1h", "1d")
        ]
