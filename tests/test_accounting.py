"""Tests for row accounting: a view reconciled against its source lines.

Expected numbers are computed here with the csv module and plain loops, never
with nless code, so a view and its accounting are checked against an
independent count.
"""

import asyncio
import csv
import io
import os
import re
import shutil
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import Future

import pytest

from nless import accounting
from nless.app import NlessApp
from nless.control import parse_view_spec
from nless.control_server import ControlServer
from nless.dataprocessing import (
    first_rejecting_filter,
    matches_all_filters,
)
from nless.delimiter import split_line
from nless.input import LineStream, StdinLineStream
from nless.mcp_bridge import ControlClient
from nless.types import CliArgs, Column, Filter

DOMAIN = r".*@(?P<domain>.+)"


def _users(n: int = 300) -> list[str]:
    """A CSV with a junk line, a blank line and an address with no domain."""
    rows = [
        f"u{i},u{i}@{'a.com' if i % 3 else 'b.org'},{200 if i % 5 else 500}"
        for i in range(n)
    ]
    rows[40] = "u40,not-an-email,200"
    return ["name,email,status", *rows[:10], "broken line", "", *rows[10:]]


def _independent(lines: list[str]) -> list[dict[str, str]]:
    """Parse with the csv module: rows that have exactly the header's fields."""
    reader = csv.reader(io.StringIO("\n".join(lines)))
    header = next(reader)
    return [dict(zip(header, r)) for r in reader if len(r) == len(header)]


@pytest.fixture
def workdir():
    d = tempfile.mkdtemp(prefix="nlacct")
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


def _file_app(path: str) -> tuple[NlessApp, StdinLineStream]:
    cli = CliArgs(
        delimiter=None, filters=[], unique_keys=set(), sort_by=None, filename=path
    )
    stream = StdinLineStream(cli, file_name=path, new_fd=None)
    return NlessApp(cli_args=cli, starting_stream=stream), stream


def _write(workdir: str, name: str, lines: list[str]) -> str:
    path = os.path.join(workdir, name)
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return path


async def _view(pilot, app, source, spec: dict):
    done: Future = Future()
    app._create_view_from_spec(source, parse_view_spec(spec), "t", done)
    await _settle(pilot, app)
    buf, _warnings = done.result(timeout=10)
    await _settle(pilot, app)
    return buf


def _check(buf) -> dict:
    return accounting.reconcile(accounting.snapshot(buf))


def _steps(result: dict, kind: str) -> list[dict]:
    return [s for s in result["steps"] if s["step"] == kind]


def _assert_every_line_is_accounted_for(result: dict) -> None:
    """source lines = everything dropped + rows that reached the view."""
    dropped = sum(s["dropped"] for s in result["steps"] if "dropped" in s)
    reached = result["expected"].get("sum_of_counts", result["expected"]["rows"])
    assert result["source"]["lines"] == dropped + reached


# ── pure pieces ──────────────────────────────────────────────────────


class TestFilterAttribution:
    CELLS = [
        ["prod", "api-1", "BackOff", "2026-12-14T10:00:00"],
        ["dev", "web-1", "Killing", "2026-12-14T10:00:01"],
        ["", "", "", "2026-12-14T10:00:02"],
    ]
    FILTERS = [
        [],
        [Filter("ns", re.compile("prod"))],
        [Filter("ns", re.compile("prod"), exclude=True)],
        [Filter(None, re.compile("web"))],
        [Filter(None, re.compile("2026"))],
        [Filter("missing", re.compile("x"))],
        [Filter("pod", re.compile("1")), Filter("reason", re.compile("kill", re.I))],
    ]

    @staticmethod
    def _lookup(name, _render=False):
        return {"ns": 0, "pod": 1, "reason": 2, "_arrival": 3}.get(name)

    @pytest.mark.parametrize("skip", [frozenset(), frozenset({3})])
    def test_agrees_with_matches_all_filters(self, skip):
        for cells in self.CELLS:
            for filters in self.FILTERS:
                rejected = first_rejecting_filter(
                    cells, filters, self._lookup, any_column_skip=skip
                )
                matched = matches_all_filters(
                    cells, filters, self._lookup, any_column_skip=skip
                )
                assert (rejected is None) == matched, (cells, filters)

    def test_names_the_first_filter_that_rejects(self):
        filters = self.FILTERS[-1]
        assert first_rejecting_filter(self.CELLS[0], filters, self._lookup) == 1
        assert first_rejecting_filter(self.CELLS[2], filters, self._lookup) == 0

    def test_any_column_filter_ignores_skipped_cells(self):
        by_date = [Filter(None, re.compile("2026"))]
        assert matches_all_filters(self.CELLS[0], by_date, self._lookup)
        assert not matches_all_filters(
            self.CELLS[0], by_date, self._lookup, any_column_skip=frozenset({3})
        )


class TestExtractNonMatch:
    def _columns(self, pattern: str) -> list[Column]:
        def col(name, pos, **kw):
            return Column(
                name=name,
                labels=set(),
                render_position=pos,
                data_position=pos,
                hidden=False,
                **kw,
            )

        return [
            col("name", 0),
            col("email", 1),
            col(
                "domain",
                2,
                computed=True,
                col_ref="email",
                col_ref_index=0,
                delimiter=re.compile(pattern),
            ),
        ]

    def test_non_match_keeps_the_row_with_an_empty_cell(self):
        cols = self._columns(DOMAIN)
        assert split_line("a,a@x.com", ",", cols) == ["a", "a@x.com", "x.com"]
        assert split_line("b,nope", ",", cols) == ["b", "nope", ""]

    def test_optional_group_that_did_not_participate(self):
        cols = self._columns(r"[^@]*(?:@(?P<domain>.+))?")
        assert split_line("b,nope", ",", cols) == ["b", "nope", ""]


class TestWording:
    def test_singular_and_plural(self):
        result = {
            "source": {"kind": "view", "lines": 1},
            "steps": [
                {"step": "parse", "detail": "raw", "rows_in": 1, "rows_out": 1}
                | {"dropped": 0},
                {"step": "group", "detail": "by a", "rows_in": 1, "groups": 1},
            ],
            "shown": {"rows": 1, "sum_of_counts": 1},
            "reconciles": True,
            "problems": [],
            "unverified": [],
            "notes": [],
        }
        assert accounting.format_accounting(result) == [
            "1 row held by this view",
            "  1 row → 1 group by a",
            "✓ reconciles: view shows 1 group, counts sum to 1",
        ]


class TestRetry:
    """account() must not call a view wrong on a count taken mid-update."""

    @staticmethod
    def _snap(shown: int, lines: int, busy=False, streaming=True):
        return accounting.ViewSnapshot(
            source_kind=accounting.SOURCE_VIEW,
            segments=[[f"r{i}" for i in range(lines)]],
            delimiter="raw",
            column_positions=None,
            columns=[
                Column(
                    name="log",
                    labels=set(),
                    render_position=0,
                    data_position=0,
                    hidden=False,
                )
            ],
            preamble=[],
            header="",
            filters=[],
            unique=[],
            time_window=False,
            shown_rows=shown,
            shown_count_sum=None,
            live_group_counts=None,
            shown_aggregates=None,
            metadata_on_screen=[],
            busy=busy,
            streaming=streaming,
        )

    def _run(self, snaps):
        it = iter(snaps)
        return accounting.account(lambda: next(it), attempts=3, delay=0)

    def test_catches_up_on_a_later_attempt(self):
        result = self._run([self._snap(3, 5), self._snap(5, 5)])
        assert result["reconciles"] is True

    def test_growing_input_is_not_a_failure(self):
        result = self._run([self._snap(3, 5), self._snap(5, 8), self._snap(8, 11)])
        assert result["reconciles"] is None
        assert "still arriving" in result["unverified"][0]
        assert result["problems"] == []

    def test_rebuild_in_flight_is_not_a_failure(self):
        result = self._run([self._snap(3, 5, busy=True)] * 3)
        assert result["reconciles"] is None

    def test_idle_view_on_a_quiet_stream_is_a_failure(self):
        result = self._run([self._snap(3, 5)] * 3)
        assert result["reconciles"] is False

    def test_more_than_the_input_holds_is_a_failure_while_it_grows(self):
        """Lines still on their way can only make a view show too little."""
        result = self._run([self._snap(6, 5), self._snap(9, 8), self._snap(12, 11)])
        assert result["reconciles"] is False
        assert "shows 12 rows, the recount gives 11" in result["problems"][0]
        assert result["unverified"] == []

    def test_more_than_the_input_holds_is_not_judged_during_a_rebuild(self):
        result = self._run([self._snap(6 + i, 5 + i, busy=True) for i in range(3)])
        assert result["reconciles"] is None

    @staticmethod
    def _grouped(snap, counts: dict, rows: int | None = None):
        snap.unique = ["log"]
        snap.live_group_counts = {(k,): n for k, n in counts.items()}
        snap.shown_rows = len(counts) if rows is None else rows
        snap.shown_count_sum = sum(counts.values())
        return snap

    def test_groups_that_lag_behind_are_not_a_failure(self):
        snaps = [
            self._grouped(self._snap(0, n), {f"r{i}": 1 for i in range(n - 2)})
            for n in (5, 8, 11)
        ]
        assert self._run(snaps)["reconciles"] is None

    @pytest.mark.parametrize(
        "counts, rows",
        [
            ({"r0": 2, "r1": 1}, 2),  # a group counted twice, others still to come
            ({"r0": 1, "zz": 1}, 2),  # a group the input does not have
            ({"r0": 1, "r1": 1}, 3),  # one group on two rows
        ],
    )
    def test_groups_late_lines_cannot_explain_are_a_failure(self, counts, rows):
        snaps = [self._grouped(self._snap(0, n), counts, rows) for n in (5, 8, 11)]
        result = self._run(snaps)
        assert result["reconciles"] is False
        assert result["problems"]

    def test_finished_input_fails_at_once(self):
        result = self._run([self._snap(3, 5, streaming=False)])
        assert result["reconciles"] is False
        assert "shows 3 rows" in result["problems"][0]


# ── views built from a file ──────────────────────────────────────────


class TestFileViews:
    async def test_plain_view_counts_header_and_unparsed_lines(self, workdir):
        lines = _users()
        truth = _independent(lines)
        app, stream = _file_app(_write(workdir, "users.csv", lines))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)

            result = _check(app.buffers[0])

            assert result["source"] == {"kind": "input", "lines": len(lines)}
            assert _steps(result, "header")[0]["dropped"] == 1
            parse = _steps(result, "parse")[0]
            assert parse["dropped"] == 2
            assert parse["blank"] == 1
            assert parse["examples"] == ["broken line"]
            assert result["expected"]["rows"] == len(truth)
            assert result["shown"]["rows"] == len(truth)
            assert result["reconciles"] is True
            _assert_every_line_is_accounted_for(result)

    async def test_each_filter_is_charged_for_the_rows_it_removed(self, workdir):
        lines = _users()
        truth = _independent(lines)
        ok = [r for r in truth if re.search("200", r["status"])]
        a_com = [r for r in ok if not re.search("b.org", r["email"], re.I)]
        app, stream = _file_app(_write(workdir, "users.csv", lines))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            view = await _view(
                pilot,
                app,
                app.buffers[0],
                {
                    "filters": [
                        {"column": "status", "pattern": "200"},
                        {"column": "email", "pattern": "b.org", "exclude": True},
                    ]
                },
            )

            result = _check(view)

            first, second = _steps(result, "filter")
            assert first["dropped"] == len(truth) - len(ok)
            assert second["rows_in"] == len(ok)
            assert second["dropped"] == len(ok) - len(a_com)
            assert "status =~ /200/" in first["detail"]
            assert "email !~ /b.org/" in second["detail"]
            assert result["shown"]["rows"] == len(a_com)
            assert result["reconciles"] is True
            _assert_every_line_is_accounted_for(result)

    async def test_grouped_view_with_extract_non_match(self, workdir):
        lines = _users()
        truth = _independent(lines)
        domains = Counter(
            m.group(1) if (m := re.match(r".*@(.+)", r["email"])) else "" for r in truth
        )
        app, stream = _file_app(_write(workdir, "users.csv", lines))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            view = await _view(
                pilot,
                app,
                app.buffers[0],
                {
                    "extract": [{"column": "email", "pattern": DOMAIN}],
                    "unique": ["domain"],
                },
            )

            result = _check(view)

            # The row whose address has no domain is still counted, under ''
            assert domains[""] == 1
            shown = {row[1]: int(row[0]) for row in view.displayed_rows}
            assert shown == dict(domains)
            group = _steps(result, "group")[0]
            assert group["rows_in"] == len(truth)
            assert group["groups"] == len(domains)
            assert result["shown"] == {
                "rows": len(domains),
                "sum_of_counts": len(truth),
            }
            assert any(
                "'domain'" in n and "1 of" in n and "did not match" in n
                for n in result["notes"]
            )
            assert result["reconciles"] is True
            _assert_every_line_is_accounted_for(result)

    async def test_any_column_filter_does_not_match_hidden_arrival_time(self, workdir):
        app, stream = _file_app(_write(workdir, "users.csv", _users()))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            # Every row's hidden arrival timestamp starts with today's date
            today = time.strftime("%Y-%m-%d", time.gmtime())
            view = await _view(
                pilot, app, app.buffers[0], {"filters": [{"pattern": today}]}
            )

            result = _check(view)

            assert len(view.displayed_rows) == 0
            assert result["reconciles"] is True

    async def test_any_column_filter_with_arrival_shown_is_unverified(self, workdir):
        app, stream = _file_app(_write(workdir, "users.csv", _users()))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await pilot.press("A")  # show the arrival-time column
            await _settle(pilot, app)
            arrival = app.buffers[0].displayed_rows[0][-1]
            view = await _view(
                pilot, app, app.buffers[0], {"filters": [{"pattern": arrival[:10]}]}
            )

            result = _check(view)

            # The filter now matches on a value the source lines do not hold
            assert len(view.displayed_rows) > 0
            assert result["reconciles"] is None
            assert "'_arrival'" in result["unverified"][0]
            assert _steps(result, "filter") == []

    async def test_lines_above_the_header_are_counted(self, workdir):
        lines = ["Report generated today", "", "a,b,c"] + [
            f"{i},{i % 3},{i % 2}" for i in range(100)
        ]
        app, stream = _file_app(_write(workdir, "report.txt", lines))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            view = await _view(pilot, app, app.buffers[0], {"unique": ["b"]})

            result = _check(view)

            assert result["source"]["lines"] == 103
            assert result["shown"] == {"rows": 3, "sum_of_counts": 100}
            assert result["reconciles"] is True
            _assert_every_line_is_accounted_for(result)

    async def test_tampered_view_does_not_reconcile(self, workdir):
        app, stream = _file_app(_write(workdir, "users.csv", _users()))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            base = app.buffers[0]
            grouped = await _view(pilot, app, base, {"unique": ["status"]})

            # Simulate a pipeline bug that loses a row / miscounts a group
            base.displayed_rows.pop()
            grouped.query.count_by_column_key[("200",)] -= 7

            lost = _check(base)
            assert lost["reconciles"] is False
            assert "recount gives" in lost["problems"][0]

            miscounted = _check(grouped)
            assert miscounted["reconciles"] is False
            assert any("'200'" in p for p in miscounted["problems"])
            assert accounting.summary(miscounted).startswith("✗ DOES NOT RECONCILE")

    async def test_time_window_is_reported_as_unverified(self, workdir):
        app, stream = _file_app(_write(workdir, "users.csv", _users()))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = app.buffers[0]
            buf.apply_time_window_setting("5m")
            await _settle(pilot, app)

            result = _check(buf)

            assert result["reconciles"] is None
            assert "time window" in result["unverified"][0]
            assert _steps(result, "time_window")[0]["verified"] is False

    async def test_streamed_grouped_view_reconciles(self):
        """Rows that arrive in batches go through the incremental paths."""
        rows = [f"h{i % 4},{200 if i % 7 else 503}" for i in range(400)]
        r_fd, w_fd = os.pipe()
        cli = CliArgs(delimiter=None, filters=[], unique_keys={"host"}, sort_by=None)
        stream = StdinLineStream(cli, file_name=None, new_fd=r_fd)
        app = NlessApp(cli_args=cli, starting_stream=stream)

        def writer():
            os.write(w_fd, b"host,code\n")
            for start in range(0, len(rows), 50):
                chunk = "\n".join(rows[start : start + 50]) + "\n"
                os.write(w_fd, chunk.encode())
                time.sleep(0.05)
            os.close(w_fd)

        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            threading.Thread(target=writer, daemon=True).start()
            for _ in range(300):
                await pilot.pause(delay=0.01)
                if stream.done:
                    break
            await _settle(pilot, app)

            result = _check(app.buffers[0])

            assert result["source"]["lines"] == len(rows) + 1
            assert result["shown"] == {"rows": 4, "sum_of_counts": len(rows)}
            assert result["reconciles"] is True, result["problems"]


class TestGroupedStreaming:
    """Grouped views fed a few lines at a time update one row per line."""

    ROWS = [f"h{i % 4},{200 if i % 7 else 503}" for i in range(400)]

    @pytest.mark.parametrize("keys", [["host"], ["host", "code"]])
    @pytest.mark.parametrize("sort", [None, "count=asc", "count=desc", "code=asc"])
    @pytest.mark.parametrize("batch", [1, 50])
    async def test_one_row_per_group_with_the_right_count(self, keys, sort, batch):
        expected = Counter(
            tuple(dict(zip(("host", "code"), r.split(",")))[k] for k in keys)
            for r in self.ROWS
        )
        cli = CliArgs(delimiter=",", filters=[], unique_keys=set(keys), sort_by=sort)
        app = NlessApp(cli_args=cli, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            buf = app.buffers[0]
            buf.add_logs(["host,code", *self.ROWS[:batch]])
            await _settle(pilot, app)
            for start in range(batch, len(self.ROWS), batch):
                buf.add_logs(self.ROWS[start : start + batch])
            await _settle(pilot, app)

            names = [
                c.name
                for c in sorted(buf.current_columns, key=lambda c: c.render_position)
                if not c.hidden
            ]
            shown = Counter()
            for row in buf.displayed_rows:
                cells = dict(zip(names, (c for c in row)))
                shown[tuple(cells[k] for k in keys)] += int(cells["count"])

            assert len(buf.displayed_rows) == len(expected)
            assert shown == expected
            assert _check(buf)["reconciles"] is True


async def _live_view(pilot, app, stream, lines: list[str], spec: dict):
    """A view made from a spec on a stream that is still running."""
    await _settle(pilot, app)
    stream.notify(lines)
    await _settle(pilot, app)
    return await _view(pilot, app, app.buffers[0], spec)


class TestLiveGroups:
    """A view of a running stream keeps one row per group, line after line."""

    # Three keys whose values overlap, arriving in no particular order
    ROWS = [
        f"{'ab'[i * i % 7 % 2]},{'xy'[i % 5 % 2]},{'pqa'[i * 7 % 11 % 3]},{i}"
        for i in range(60)
    ]

    @pytest.mark.parametrize(
        "spec",
        [
            {"unique": ["k1"]},
            {"unique": ["k1", "k2"]},
            {"unique": ["k1", "k2", "k3"]},
            {"unique": ["k3", "k1", "k2"]},
            {"unique": ["k1", "k2", "k3"], "sort": "count", "sort_desc": True},
            {"unique": ["k1", "k2", "k3"], "aggregates": ["sum(v)", "distinct(v)"]},
            # A key that is not on the screen still makes its groups
            {"unique": ["k1", "k2"], "columns": ["k1"]},
            # The filter must still know how wide a line is
            {
                "unique": ["k1"],
                "aggregates": ["sum(v)"],
                "filters": [{"column": "k2", "pattern": "x"}],
            },
        ],
        ids=[
            "1 key",
            "2 keys",
            "3 keys",
            "3 keys, other order",
            "3 keys sorted",
            "3 keys with aggregates",
            "hidden key",
            "filter and aggregate",
        ],
    )
    async def test_every_line_lands_in_its_own_group(self, spec):
        cli = CliArgs(delimiter=",", filters=[], unique_keys=set(), sort_by=None)
        stream = LineStream()
        app = NlessApp(cli_args=cli, starting_stream=stream)
        async with app.run_test(size=(120, 40)) as pilot:
            buf = await _live_view(
                pilot, app, stream, ["k1,k2,k3,v", *self.ROWS[:4]], spec
            )
            for row in self.ROWS[4:]:
                stream.notify([row])
                await _settle(pilot, app)

            kept = [dict(zip(("k1", "k2", "k3", "v"), r.split(","))) for r in self.ROWS]
            if "filters" in spec:
                kept = [r for r in kept if r["k2"] == "x"]
            expected = Counter(tuple(r[k] for k in spec["unique"]) for r in kept)
            counts = sorted(int(row[0]) for row in buf.displayed_rows)
            assert counts == sorted(expected.values())
            rows = sorted(buf.cache.dedup_key_to_row_idx.values())
            assert rows == list(range(len(expected)))
            result = _check(buf)
            assert result["reconciles"] is True, result["problems"]


# ── surfaces: control API and the `=` key ────────────────────────────


class TestSurfaces:
    async def test_control_api_returns_accounting(self, workdir):
        lines = _users()
        truth = _independent(lines)
        app, stream = _file_app(_write(workdir, "users.csv", lines))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            notes = []
            app.notify = lambda message, **kw: notes.append((message, kw))

            server = ControlServer(app, path=os.path.join(workdir, "t.sock"))
            server.start()
            try:
                client = ControlClient(server.path, timeout=10)

                view = await asyncio.to_thread(client.call, "get_view", {"tab": 0})
                assert view["accounting"]["reconciles"] is True
                assert view["accounting"]["shown"]["rows"] == len(truth)

                bare = await asyncio.to_thread(
                    client.call, "get_view", {"tab": 0, "accounting": False}
                )
                assert "accounting" not in bare

                created = await asyncio.to_thread(
                    client.call,
                    "create_view",
                    {
                        "spec": {
                            "extract": [{"column": "email", "pattern": DOMAIN}],
                            "unique": ["domain"],
                        }
                    },
                )
                await _settle(pilot, app)
            finally:
                server.stop()

            acct = created["accounting"]
            assert acct["reconciles"] is True
            assert acct["shown"]["sum_of_counts"] == len(truth)
            assert acct["source"]["lines"] == len(lines)
            titles = [kw.get("title") for _, kw in notes]
            assert "Row accounting" in titles
            summary = next(m for m, kw in notes if kw.get("title") == "Row accounting")
            assert "reconciles" in summary
            # Second ask for the same view is served from the cache
            buf = app.buffers[1]
            assert buf._accounting_cache is not None
            assert buf._accounting_cache[1] == acct

    async def test_equals_key_shows_the_breakdown(self, workdir):
        app, stream = _file_app(_write(workdir, "users.csv", _users()))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            notes = []
            app.notify = lambda message, **kw: notes.append((message, kw))

            await pilot.press("=")
            for _ in range(200):
                await pilot.pause(delay=0.01)
                if notes:
                    break

            message, kw = notes[-1]
            assert kw["title"] == "Row accounting"
            assert kw["severity"] == "information"
            assert "lines read from the input" in message
            assert "not parsed into columns" in message
            assert "reconciles" in message

    async def test_failure_is_shown_as_an_error(self, workdir):
        app, stream = _file_app(_write(workdir, "users.csv", _users()))
        async with app.run_test(size=(120, 40)) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            buf = app.buffers[0]
            buf.displayed_rows.pop()
            notes = []
            app.notify = lambda message, **kw: notes.append((message, kw))

            app._show_accounting(buf, _check(buf))

            message, kw = notes[-1]
            assert kw["severity"] == "error"
            assert "do not add up" in kw["title"]
            assert "DOES NOT RECONCILE" in message
