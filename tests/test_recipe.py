"""Recipes: export a view from the TUI, rebuild it with `nless --replay`.

The requirement these tests hold the feature to: for every construct a recipe
can carry, the table replay writes is the table the TUI showed.  Each case
builds a view in a running app, exports it, replays the export from the file
alone, and compares the two.
"""

import asyncio
import csv
import hashlib
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import Future

import pytest

from nless import mcp_bridge
from nless import recipe as R
from nless.app import NlessApp
from nless.control import parse_view_spec
from nless.control_server import ControlServer
from nless.input import StdinLineStream
from nless.operations import write_buffer
from nless.suggestions import ExModeSuggestionProvider
from nless.types import CliArgs

SIZE = (160, 40)


def _requests(n: int = 240) -> list[str]:
    rows = []
    for i in range(n):
        latency = str((i * 37) % 1200)
        if i % 60 == 8:
            latency = "n/a"
        if i in (11, 12):
            latency = ""
        domain = ("corp.com", "example.org", "mail.net")[i % 3]
        rows.append(
            f"h{i % 4},{latency},{200 if i % 5 else 503},"
            f"user{i}@{domain},{'timeout' if i % 7 == 0 else 'ok'}"
        )
    return ["host,latency,status,email,msg", *rows]


@pytest.fixture
def workdir():
    d = tempfile.mkdtemp(prefix="nless_recipe_")
    yield d
    shutil.rmtree(d, ignore_errors=True)


def _write(workdir: str, lines: list[str], name: str = "requests.csv") -> str:
    path = os.path.join(workdir, name)
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return path


def _app(path: str, delimiter: str | None = None) -> tuple[NlessApp, StdinLineStream]:
    cli = CliArgs(
        delimiter=delimiter,
        filters=[],
        unique_keys=set(),
        sort_by=None,
        filename=path,
        raw=delimiter == "raw",
    )
    stream = StdinLineStream(cli, file_name=path, new_fd=None)
    return NlessApp(cli_args=cli, starting_stream=stream), stream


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


async def _ex(pilot, app, command: str) -> None:
    await pilot.press(":")
    await pilot.pause()
    app.query_one("#exmode_input")._input.value = command
    await pilot.pause()
    await pilot.press("enter")
    await _settle(pilot, app)


async def _spec(pilot, app, spec: dict, default_sort: bool = True):
    done: Future = Future()
    parsed = parse_view_spec(spec)
    parsed.default_sort = default_sort
    app._create_view_from_spec(app._get_current_buffer(), parsed, "t", done)
    await _settle(pilot, app)
    buf, warnings = done.result(timeout=10)
    assert not warnings
    await _settle(pilot, app)
    return buf


def _csv(columns: list[str], rows: list[list[str]]) -> str:
    out = io.StringIO()
    writer = csv.writer(out)
    writer.writerow(columns)
    writer.writerows(rows)
    return out.getvalue()


class Exported:
    def __init__(self, recipe, columns, rows, written, recipe_path):
        self.recipe = recipe
        self.columns = columns
        self.rows = rows
        self.written = written  # what :w wrote for the same view
        self.path = recipe_path


def _export(workdir: str, source: str, build, delimiter: str | None = None):
    """Run the TUI on *source*, build a view, export it. Returns an Exported."""

    async def run():
        app, stream = _app(source, delimiter)
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await build(pilot, app)
            await _settle(pilot, app)
            buf = app._get_current_buffer()
            recipe = await asyncio.to_thread(
                R.export_buffer, buf, app.call_from_thread, "exported"
            )
            columns, rows = R._visible_table(buf)
            written = os.path.join(workdir, "tui.csv")
            await asyncio.to_thread(write_buffer, buf, written)
            with open(written, newline="") as f:
                written_text = f.read()
        path = os.path.join(workdir, "view.recipe.json")
        R.save_recipe(recipe, path)
        return Exported(recipe, columns, rows, written_text, path)

    return asyncio.run(run())


def _refusal(source: str, build, delimiter: str | None = None) -> str:
    async def run():
        app, stream = _app(source, delimiter)
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await build(pilot, app)
            await _settle(pilot, app)
            buf = app._get_current_buffer()
            with pytest.raises(R.RecipeError) as err:
                await asyncio.to_thread(
                    R.export_buffer, buf, app.call_from_thread, "exported"
                )
            return str(err.value)

    return asyncio.run(run())


def _replay(recipe_path: str, source: str | None = None, fmt: str = "csv"):
    out, err = io.StringIO(newline=""), io.StringIO()
    code = R.run_replay(recipe_path, source, fmt, out, err)
    return code, out.getvalue(), err.getvalue()


def _assert_same(exp: Exported) -> str:
    """Replay the export and require the TUI's table back, byte for byte."""
    code, out, err = _replay(exp.path)
    assert code == R.OK, err
    assert out == _csv(exp.columns, exp.rows)
    # ... and the rows are the ones :w writes from the TUI for that view
    assert out.split("\r\n")[1:] == exp.written.split("\r\n")[1:]
    assert "input matches the recording" in err
    assert "reconciles" in err
    assert "result matches the recording" in err
    return out


# ── builders: one per construct a recipe can carry ───────────────────


async def _nothing(pilot, app):
    pass


async def _filter(pilot, app):
    await _ex(pilot, app, "filter status 503")


async def _exclude(pilot, app):
    await _ex(pilot, app, "exclude msg ok")


async def _filter_chain(pilot, app):
    await _ex(pilot, app, "filter host h[12]")
    await _ex(pilot, app, "exclude status 200")
    await _ex(pilot, app, "filter email corp")


async def _any_column_filter(pilot, app):
    await _spec(pilot, app, {"filters": [{"pattern": "timeout"}]})


async def _where(pilot, app):
    await _ex(pilot, app, "where latency > 500 && status != 200")


async def _let(pilot, app):
    await _ex(pilot, app, "let secs = latency / 1000")
    await _ex(pilot, app, "where secs >= 0.9")


async def _extract(pilot, app):
    await _spec(
        pilot,
        app,
        {"extract": [{"column": "email", "pattern": r"(?P<user>.+)@(?P<domain>.+)"}]},
    )


async def _group(pilot, app):
    await _spec(pilot, app, {"unique": ["status"]})


async def _group_two_keys_sorted(pilot, app):
    await _spec(pilot, app, {"unique": ["host", "status"], "sort": "host"})


async def _group_unsorted(pilot, app):
    await _spec(pilot, app, {"unique": ["host"]}, default_sort=False)


async def _group_extracted(pilot, app):
    await _spec(
        pilot,
        app,
        {
            "extract": [{"column": "email", "pattern": r".*@(?P<domain>.+)"}],
            "where": ["latency > 300"],
            "unique": ["domain"],
        },
    )


async def _group_with_aggregates(pilot, app):
    await _spec(
        pilot,
        app,
        {
            "unique": ["host"],
            "aggregates": [
                "sum(latency)",
                "avg(latency)",
                "min(latency)",
                "max(latency)",
                "distinct(msg)",
            ],
        },
    )


async def _group_sorted_by_an_aggregate(pilot, app):
    await _spec(
        pilot,
        app,
        {
            "where": ["status == 200"],
            "unique": ["host", "msg"],
            "aggregates": ["avg(latency)"],
            "sort": "avg(latency)",
            "sort_desc": True,
        },
    )


async def _aggregates_added_by_command(pilot, app):
    await _spec(pilot, app, {"unique": ["status"]})
    await _ex(pilot, app, "agg sum(latency), distinct(host)")
    await _ex(pilot, app, "sort sum(latency) asc")


async def _sort_desc(pilot, app):
    await _spec(
        pilot,
        app,
        {"where": ["latency >= 0"], "sort": "latency", "sort_desc": True},
    )


async def _sort_asc(pilot, app):
    await _ex(pilot, app, "sort email asc")


async def _hidden_columns(pilot, app):
    await _spec(pilot, app, {"columns": ["host", "status"]})


async def _moved_column(pilot, app):
    buf = app._get_current_buffer()
    buf.action_move_column(1)
    await _settle(pilot, app)
    await _ex(pilot, app, "filter status 503")


async def _opened_group(pilot, app):
    """Enter on a group's row: the rows behind that group."""
    await _spec(pilot, app, {"unique": ["host", "status"]})
    grouped = app._get_current_buffer()
    grouped.query_one(".nless-view").move_cursor(row=1, column=0)
    app._filter_composite_key(grouped)
    await _settle(pilot, app)


async def _everything(pilot, app):
    await _ex(pilot, app, "filter msg ok")
    await _spec(
        pilot,
        app,
        {
            "extract": [{"column": "email", "pattern": r".*@(?P<domain>.+)"}],
            "compute": [{"name": "slow", "expr": "latency > 600"}],
            "filters": [{"column": "host", "pattern": "h0", "exclude": True}],
            "where": ["domain != 'mail.net'"],
            "unique": ["domain", "slow"],
            "sort": "domain",
            "sort_desc": True,
        },
    )


BUILDERS = [
    _nothing,
    _filter,
    _exclude,
    _filter_chain,
    _any_column_filter,
    _where,
    _let,
    _extract,
    _group,
    _group_two_keys_sorted,
    _group_unsorted,
    _group_extracted,
    _group_with_aggregates,
    _group_sorted_by_an_aggregate,
    _aggregates_added_by_command,
    _sort_desc,
    _sort_asc,
    _hidden_columns,
    _moved_column,
    _opened_group,
    _everything,
]


class TestReplayMatchesTheTui:
    @pytest.mark.parametrize("build", BUILDERS, ids=lambda b: b.__name__.strip("_"))
    def test_same_table(self, workdir, build):
        source = _write(workdir, _requests())
        exp = _export(workdir, source, build)
        _assert_same(exp)

    def test_views_are_not_trivial(self, workdir):
        """The comparison above means little if the views were empty."""
        source = _write(workdir, _requests())
        sizes = {
            b.__name__: len(_export(workdir, source, b).rows)
            for b in (_filter, _where, _group, _everything)
        }
        assert sizes["_filter"] == 48
        assert sizes["_group"] == 2
        assert all(n > 1 for n in sizes.values()), sizes

    def test_against_an_independent_count(self, workdir):
        """Replay agrees with a recount that shares no code with nless."""
        lines = _requests()
        source = _write(workdir, lines)
        out = _assert_same(_export(workdir, source, _group_extracted))

        expected: dict[str, int] = {}
        for row in csv.DictReader(io.StringIO("\n".join(lines))):
            try:
                slow = int(row["latency"]) > 300
            except ValueError:
                continue
            if slow:
                domain = row["email"].split("@")[1]
                expected[domain] = expected.get(domain, 0) + 1
        got = {r["domain"]: int(r["count"]) for r in csv.DictReader(io.StringIO(out))}
        assert got == expected
        assert sum(got.values()) > 100

    def test_tab_separated_input(self, workdir):
        lines = [line.replace(",", "\t") for line in _requests(60)]
        source = _write(workdir, lines, "requests.tsv")
        exp = _export(workdir, source, _where)
        assert exp.recipe["delimiter"] == "\t"
        _assert_same(exp)

    def test_regex_delimiter(self, workdir):
        lines = [
            f"2026-01-{1 + i % 28:02d} {'ERROR' if i % 3 == 0 else 'INFO'} svc{i % 4} "
            f"took {i * 11 % 900}ms"
            for i in range(90)
        ]
        source = _write(workdir, lines, "app.log")
        pattern = r"(?P<day>\S+) (?P<level>\S+) (?P<svc>\S+) took (?P<ms>\d+)ms"

        async def build(pilot, app):
            await _spec(pilot, app, {"where": ["ms > 100"], "unique": ["level", "svc"]})

        exp = _export(workdir, source, build, delimiter=pattern)
        assert exp.recipe["delimiter"] == pattern
        assert len(exp.rows) == 8
        _assert_same(exp)

    def test_raw_lines(self, workdir):
        lines = [f"line {i} {'boom' if i % 4 == 0 else 'fine'}" for i in range(80)]
        source = _write(workdir, lines, "notes.txt")

        async def build(pilot, app):
            await _spec(pilot, app, {"filters": [{"pattern": "boom"}]})

        exp = _export(workdir, source, build, delimiter="raw")
        assert exp.recipe["delimiter"] == "raw"
        assert len(exp.rows) == 20
        _assert_same(exp)

    def test_json_lines(self, workdir):
        lines = [
            json.dumps({"svc": f"s{i % 3}", "ms": i * 7 % 400, "ok": i % 4 != 0})
            for i in range(90)
        ]
        source = _write(workdir, lines, "events.jsonl")

        async def build(pilot, app):
            await _spec(pilot, app, {"where": ["ms > 200"], "unique": ["svc"]})

        exp = _export(workdir, source, build)
        assert exp.recipe["delimiter"] == "json"
        assert len(exp.rows) == 3
        _assert_same(exp)


STREAMED_SPECS = {
    "group": {"unique": ["host", "status"]},
    "group_unsorted": {"unique": ["host", "status"]},
    "group_sorted_by_key": {"unique": ["host", "status"], "sort": "host"},
    "group_count_ascending": {"unique": ["msg", "host"], "sort": "count"},
    "group_with_aggregates": {
        "unique": ["host", "status"],
        "aggregates": ["sum(latency)", "avg(latency)", "distinct(msg)"],
    },
    "group_sorted_by_a_sum": {
        "unique": ["msg", "host"],
        "aggregates": ["sum(latency)"],
        "sort": "sum(latency)",
        "sort_desc": True,
    },
    "sort_ascending": {"sort": "status"},
    "sort_descending": {"sort": "status", "sort_desc": True},
    "where_then_sort": {"where": ["latency > 100"], "sort": "host", "sort_desc": True},
    "extract_then_group": {
        "extract": [{"column": "email", "pattern": r".*@(?P<domain>.+)"}],
        "unique": ["domain", "msg"],
    },
}


class TestStreamedViewsMatchReplay:
    """A view that filled in while rows were arriving replays to the same table.

    Rows that tie on the sort key are the risk: built row by row they could
    land in a different order than a single pass over the finished input
    gives.  The view here is opened after 100 rows and receives the rest a few
    at a time; replay reads the same lines from a file in one go.
    """

    @pytest.mark.parametrize("name", list(STREAMED_SPECS))
    def test_same_table(self, workdir, name):
        lines = _requests(400)
        source = _write(workdir, lines)
        spec = STREAMED_SPECS[name]

        async def run():
            r_fd, w_fd = os.pipe()
            cli = CliArgs(delimiter=None, filters=[], unique_keys=set(), sort_by=None)
            stream = StdinLineStream(cli, file_name=None, new_fd=r_fd)
            app = NlessApp(cli_args=cli, starting_stream=stream)
            release = threading.Event()

            def writer():
                os.write(w_fd, ("\n".join(lines[:101]) + "\n").encode())
                release.wait(timeout=20)
                for start in range(101, len(lines), 7):
                    chunk = "\n".join(lines[start : start + 7]) + "\n"
                    os.write(w_fd, chunk.encode())
                    time.sleep(0.005)
                os.close(w_fd)

            async with app.run_test(size=SIZE) as pilot:
                threading.Thread(target=stream.run, daemon=True).start()
                threading.Thread(target=writer, daemon=True).start()
                for _ in range(500):
                    await pilot.pause(delay=0.01)
                    if len(app.buffers[0].displayed_rows) == 100:
                        break
                buf = await _spec(
                    pilot, app, spec, default_sort=name != "group_unsorted"
                )
                early = len(buf.displayed_rows)
                release.set()
                for _ in range(1000):
                    await pilot.pause(delay=0.01)
                    if stream.done:
                        break
                await _settle(pilot, app)
                recipe = await asyncio.to_thread(
                    R.export_buffer, buf, app.call_from_thread, name
                )
                return recipe, early, R._visible_table(buf)

        recipe, early, (columns, rows) = asyncio.run(run())
        assert recipe["source"]["path"] is None  # it came down a pipe
        assert recipe["source"]["lines"] == len(lines)
        assert 0 < early <= len(rows)
        path = os.path.join(workdir, "streamed.recipe.json")
        R.save_recipe(recipe, path)

        code, out, err = _replay(path, source)
        assert code == R.OK, err
        assert "result matches the recording" in err
        assert out == _csv(columns, rows)

    def test_recipe_from_a_pipe_needs_an_input_named(self, workdir):
        source = _write(workdir, _requests(30))
        exp = _export(workdir, source, _filter)
        exp.recipe["source"]["path"] = None
        R.save_recipe(exp.recipe, exp.path)
        code, out, _err = _replay(exp.path, source)
        assert code == R.OK
        assert out == _csv(exp.columns, exp.rows)


class TestRecipeContents:
    def test_records_what_it_was_run_against(self, workdir):
        from nless.version import get_version

        lines = _requests()
        source = _write(workdir, lines)
        exp = _export(workdir, source, _everything)
        recipe = exp.recipe

        with open(source, "rb") as f:
            raw = f.read()
        assert recipe["kind"] == "nless-recipe"
        assert recipe["format"] == 1
        assert recipe["nless_version"] == get_version()
        assert recipe["source"] == {
            "path": source,
            "name": "requests.csv",
            "bytes": len(raw),
            "lines": len(lines),
            # the hash anyone can check with sha256sum
            "sha256": hashlib.sha256(raw).hexdigest(),
        }
        assert recipe["delimiter"] == ","
        assert recipe["output"]["columns"] == exp.columns
        assert recipe["output"]["rows"] == len(exp.rows)

    def test_spec_is_the_control_api_shape(self, workdir):
        source = _write(workdir, _requests())
        spec = _export(workdir, source, _everything).recipe["spec"]
        assert spec == {
            "extract": [{"column": "email", "pattern": ".*@(?P<domain>.+)"}],
            "compute": [{"name": "slow", "expr": "latency > 600"}],
            "filters": [
                {"column": "msg", "pattern": "ok"},
                {"column": "host", "pattern": "h0", "exclude": True},
            ],
            "where": ["domain != 'mail.net'"],
            "unique": ["domain", "slow"],
            "sort": "domain",
            "sort_desc": True,
            "columns": ["domain", "slow"],
        }
        parse_view_spec(spec)  # and the control API accepts it as is

    def test_includes_the_accounting_but_no_rows(self, workdir):
        lines = _requests()
        source = _write(workdir, lines)
        exp = _export(workdir, source, _where)
        acct = exp.recipe["accounting"]
        assert acct["reconciles"] is True
        assert acct["source"]["lines"] == len(lines)
        assert acct["shown"]["rows"] == len(exp.rows)
        dropped = [s for s in acct["steps"] if s["dropped"]]
        assert dropped and all("examples" not in s for s in acct["steps"])
        # No line of the input is copied into the recipe
        text = json.dumps(exp.recipe)
        assert not any(line in text for line in lines[1:])

    def test_steps_read_as_a_procedure(self, workdir):
        source = _write(workdir, _requests())
        steps = _export(workdir, source, _group_extracted).recipe["steps"]
        assert steps[0].startswith("extract domain from email")
        assert "where latency > 300" in steps
        assert "group by domain" in steps


class TestRefusedExports:
    """A view the spec cannot describe is refused, not exported approximately."""

    def _reason(self, workdir, build, lines=None, delimiter=None, name="r.csv"):
        source = _write(workdir, lines or _requests(60), name)
        return _refusal(source, build, delimiter)

    def test_substitution(self, workdir):
        async def build(pilot, app):
            await _ex(pilot, app, "s/h/host-/")

        reason = self._reason(workdir, build)
        assert "cannot be exported" in reason
        assert "substitution" in reason

    def test_time_window(self, workdir):
        async def build(pilot, app):
            app._get_current_buffer().time_window = 60.0

        assert "time window" in self._reason(workdir, build)

    def test_type_set_by_hand(self, workdir):
        async def build(pilot, app):
            await _ex(pilot, app, "type status string")

        assert "type set by hand" in self._reason(workdir, build)

    def test_arrival_column_on_screen(self, workdir):
        async def build(pilot, app):
            buf = app._get_current_buffer()
            for col in buf.current_columns:
                if col.name == "_arrival":
                    col.hidden = False

        assert "_arrival" in self._reason(workdir, build)

    def test_lists_every_reason(self, workdir):
        async def build(pilot, app):
            await _ex(pilot, app, "s/h/host-/")
            app._get_current_buffer().time_window = 60.0

        reason = self._reason(workdir, build)
        assert reason.count("•") == 2

    def test_excluded_lines_tab(self, workdir):
        lines = [f"svc{i % 3} took {i * 11}ms" for i in range(30)]
        lines[5:5] = ["stack trace line one", "stack trace line two"]
        tabs: list[int] = []

        async def build(pilot, app):
            app._get_current_buffer().action_view_unparsed_logs()
            await _settle(pilot, app)
            tabs.append(len(app.buffers))

        reason = self._reason(
            workdir,
            build,
            lines=lines,
            delimiter=r"(?P<svc>\S+) took (?P<ms>\d+)ms",
            name="app.log",
        )
        assert tabs == [2]
        assert "do not come straight from one input" in reason


class TestReplayChecks:
    def test_changed_input_warns_and_still_reconciles(self, workdir):
        lines = _requests()
        source = _write(workdir, lines)
        exp = _export(workdir, source, _group)
        with open(source, "a") as f:
            f.write("h9,5,503,new@corp.com,ok\n")

        code, out, err = _replay(exp.path)
        assert code == R.OK
        assert "input differs from the recording: 242 lines" in err
        assert "(recorded 241 lines" in err
        assert "reconciles" in err
        got = {r["status"]: int(r["count"]) for r in csv.DictReader(io.StringIO(out))}
        was = {row[exp.columns.index("status")]: int(row[0]) for row in exp.rows}
        assert got == {"200": was["200"], "503": was["503"] + 1}

    def test_another_file_can_be_named(self, workdir):
        source = _write(workdir, _requests())
        exp = _export(workdir, source, _filter)
        other = _write(workdir, _requests(50), "other.csv")
        code, out, err = _replay(exp.path, other)
        assert code == R.OK
        assert f"against {other}" in err
        assert "input differs from the recording: 51 lines" in err
        assert len(out.strip().split("\r\n")) == 1 + 10

    def test_same_input_different_result_is_an_error(self, workdir):
        source = _write(workdir, _requests())
        exp = _export(workdir, source, _filter)
        exp.recipe["output"]["sha256"] = "0" * 64
        R.save_recipe(exp.recipe, exp.path)

        code, out, err = _replay(exp.path)
        assert code == R.UNVERIFIED
        assert out == ""
        assert "result differs from the recording although the input is the same" in err
        assert "no table written" in err
        assert "the difference is in the text of a cell or the order" in err
        assert "the same version as this one" in err

    def test_a_different_result_names_an_edited_step(self, workdir):
        source = _write(workdir, _requests())
        exp = _export(workdir, source, _where)
        (was,) = exp.recipe["spec"]["where"]
        exp.recipe["spec"]["where"] = ["latency < 0"]
        exp.recipe["nless_version"] = "0.0.1"
        R.save_recipe(exp.recipe, exp.path)

        code, out, err = _replay(exp.path)
        assert (code, out) == (R.UNVERIFIED, "")
        assert f"now 'where latency < 0', exported as 'where {was}'" in err
        assert "filter where latency < 0: 0 rows left, " in err
        assert "exported by nless 0.0.1; this is nless " in err

    def test_input_without_the_recipes_columns(self, workdir):
        source = _write(workdir, _requests())
        exp = _export(workdir, source, _where)
        other = _write(workdir, ["a,b", "1,2", "3,4"], "other.csv")
        code, out, err = _replay(exp.path, other)
        assert code == R.FAILED
        assert out == ""
        assert "latency" in err

    def test_no_input_named_and_none_recorded(self, workdir, monkeypatch):
        """Typed at a terminal with nothing to read: say so, do not wait."""
        source = _write(workdir, _requests(30))
        exp = _export(workdir, source, _filter)
        exp.recipe["source"]["path"] = None
        R.save_recipe(exp.recipe, exp.path)
        monkeypatch.setattr(sys.stdin, "isatty", lambda: True, raising=False)
        out, err = io.StringIO(), io.StringIO()
        assert R.run_replay(exp.path, None, "csv", out, err) == R.FAILED
        assert out.getvalue() == ""
        assert "records no input file" in err.getvalue()

    def test_missing_input(self, workdir):
        source = _write(workdir, _requests(30))
        exp = _export(workdir, source, _filter)
        os.remove(source)
        code, out, err = _replay(exp.path)
        assert code == R.FAILED
        assert out == ""
        assert f"no such file: {source}" in err

    @pytest.mark.parametrize(
        "content, message",
        [
            ("not json", "invalid JSON"),
            ("[]", "is not an nless recipe"),
            ('{"kind": "nless-recipe", "format": 99}', "recipe format 99"),
            ('{"kind": "nless-recipe", "format": 1}', "missing 'spec'"),
            (
                '{"kind": "nless-recipe", "format": 1, "source": {}, "output": '
                '{"columns": []}, "delimiter": ",", "spec": {"wat": 1}}',
                "invalid spec",
            ),
        ],
    )
    def test_bad_recipe_files(self, workdir, content, message):
        path = os.path.join(workdir, "bad.json")
        with open(path, "w") as f:
            f.write(content)
        code, out, err = _replay(path)
        assert code == R.FAILED
        assert out == ""
        assert message in err

    def test_no_such_recipe(self, workdir):
        code, _out, err = _replay(os.path.join(workdir, "nope.json"))
        assert code == R.FAILED
        assert "cannot read recipe" in err

    def test_saved_sessions_are_not_restored(self, workdir, monkeypatch):
        source = _write(workdir, _requests(40))
        exp = _export(workdir, source, _filter)

        def boom(*_a, **_k):
            raise AssertionError("replay looked for a saved session")

        monkeypatch.setattr("nless.app.find_session_for_source", boom)
        code, _out, err = _replay(exp.path)
        assert code == R.OK, err

    def test_output_formats(self, workdir):
        source = _write(workdir, _requests())
        exp = _export(workdir, source, _group)
        _code, out, _err = _replay(exp.path, fmt="json")
        assert [json.loads(line) for line in out.splitlines()] == [
            dict(zip(exp.columns, row)) for row in exp.rows
        ]
        _code, out, _err = _replay(exp.path, fmt="tsv")
        assert out.split("\r\n")[0] == "\t".join(exp.columns)


class TestCommandLine:
    """`nless --replay` as a user runs it."""

    def _run(self, *args: str, stdin: bytes | None = None):
        return subprocess.run(
            [sys.executable, "-c", "from nless.cli import main; main()", *args],
            input=stdin,
            capture_output=True,
            timeout=60,
        )

    def test_replay_writes_the_table_to_stdout(self, workdir):
        source = _write(workdir, _requests())
        exp = _export(workdir, source, _everything)
        proc = self._run("--replay", exp.path)
        assert proc.returncode == 0, proc.stderr.decode()
        assert proc.stdout.decode() == _csv(exp.columns, exp.rows)
        assert "result matches the recording" in proc.stderr.decode()

    def test_replay_from_stdin(self, workdir):
        source = _write(workdir, _requests())
        exp = _export(workdir, source, _group_extracted)
        with open(source, "rb") as f:
            data = f.read()
        proc = self._run("--replay", exp.path, "-", stdin=data)
        assert proc.returncode == 0, proc.stderr.decode()
        assert proc.stdout.decode() == _csv(exp.columns, exp.rows)
        assert "against standard input" in proc.stderr.decode()
        assert "input matches the recording" in proc.stderr.decode()

    def test_failure_exit_codes(self, workdir):
        source = _write(workdir, _requests(40))
        exp = _export(workdir, source, _filter)
        exp.recipe["output"]["rows"] += 1
        R.save_recipe(exp.recipe, exp.path)
        proc = self._run("--replay", exp.path, "--output-format", "json")
        assert proc.returncode == 2
        assert proc.stdout == b""

        proc = self._run("--replay", os.path.join(workdir, "missing.json"))
        assert proc.returncode == 1
        assert proc.stdout == b""


class TestSurfaces:
    @pytest.mark.asyncio
    async def test_recipe_command_writes_a_file(self, workdir):
        source = _write(workdir, _requests())
        target = os.path.join(workdir, "slow.recipe.json")
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _ex(pilot, app, "where latency > 500")
            buf = app._get_current_buffer()
            notes: list[tuple[str, dict]] = []
            buf.notify = lambda message, **kw: notes.append((message, kw))
            await _ex(pilot, app, f"recipe {target}")
            for _ in range(300):
                if notes:
                    break
                await pilot.pause(delay=0.01)
            rows = len(buf.displayed_rows)

        message, kw = notes[0]
        assert kw.get("severity") != "error", message
        assert f"Wrote recipe to {target}" in message
        assert f"nless --replay {target}" in message
        recipe = R.load_recipe(target)
        assert recipe["spec"]["where"] == ["latency > 500"]
        assert recipe["output"]["rows"] == rows
        assert recipe["view"]

    @pytest.mark.asyncio
    async def test_recipe_command_says_why_not(self, workdir):
        source = _write(workdir, _requests(40))
        target = os.path.join(workdir, "no.recipe.json")
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            await _ex(pilot, app, "s/h/host-/")
            buf = app._get_current_buffer()
            notes: list[tuple[str, dict]] = []
            buf.notify = lambda message, **kw: notes.append((message, kw))
            await _ex(pilot, app, f"recipe {target}")
            for _ in range(300):
                if notes:
                    break
                await pilot.pause(delay=0.01)

        message, kw = notes[0]
        assert kw["severity"] == "error"
        assert "substitution" in message
        assert not os.path.exists(target)

    def test_default_file_name(self):
        assert R.default_recipe_path("/data/requests.csv") == "requests.recipe.json"
        assert R.default_recipe_path(None) == "view.recipe.json"

    def test_command_is_suggested(self):
        assert "recipe" in ExModeSuggestionProvider.COMMANDS
        assert "recipe" in ExModeSuggestionProvider.DESCRIPTIONS

    @pytest.mark.asyncio
    async def test_agent_export_over_the_socket(self, workdir, monkeypatch):
        source = _write(workdir, _requests())
        monkeypatch.setattr(mcp_bridge, "socket_dir", lambda: workdir)
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await _settle(pilot, app)
            server = ControlServer(
                app, path=os.path.join(workdir, f"{os.getpid()}.sock")
            )
            server.start()
            try:

                async def tool(name: str, arguments: dict) -> dict:
                    resp = await asyncio.to_thread(
                        mcp_bridge.handle_message,
                        {
                            "jsonrpc": "2.0",
                            "id": 1,
                            "method": "tools/call",
                            "params": {"name": name, "arguments": arguments},
                        },
                    )
                    await _settle(pilot, app)
                    return resp["result"]

                made = await tool(
                    "nless_create_view",
                    {"where": "status == 503", "unique": ["host"]},
                )
                assert not made.get("isError"), made
                result = await tool("nless_export_recipe", {})
                assert not result.get("isError"), result
                recipe = json.loads(result["content"][0]["text"])
                columns, rows = R._visible_table(app._get_current_buffer())

                # The cursor is on the count column: a substitution there
                # changes what the view shows just as one on a data column does
                await _ex(pilot, app, "s/h/host-/")
                refused = await tool("nless_export_recipe", {})
            finally:
                server.stop()

        assert refused["isError"]
        assert "column 'count' has a substitution" in refused["content"][0]["text"]

        assert recipe["spec"]["where"] == ["status == 503"]
        assert recipe["spec"]["unique"] == ["host"]
        path = os.path.join(workdir, "agent.recipe.json")
        R.save_recipe(recipe, path)
        code, out, err = await asyncio.to_thread(_replay, path)
        assert code == R.OK, err
        assert out == _csv(columns, rows)

    def test_tool_is_listed(self):
        names = [t["name"] for t in mcp_bridge.TOOLS]
        assert "nless_export_recipe" in names


class TestDifferences:
    LEFT_OUT = "sum(a): 1 cell is not a number and is left out (in 1 group, e.g. 'x')"

    def _lines(self, recorded, now, steps=("where a > 1",)):
        recipe = {"spec": {"where": ["a > 1"]}, "steps": steps, "accounting": recorded}
        if isinstance(steps, tuple):
            recipe["steps"] = list(steps)
        return R.differences(recipe, R.Replay(accounting=now))

    def test_cells_left_out_in_one_run_only(self):
        assert self._lines({"notes": [self.LEFT_OUT]}, {"notes": []}) == [
            f"in the recording but not now: {self.LEFT_OUT}"
        ]
        assert self._lines({"notes": []}, {"notes": [self.LEFT_OUT]}) == [
            f"now but not in the recording: {self.LEFT_OUT}"
        ]

    def test_only_the_first_step_that_differs(self):
        def steps(left, groups):
            return {
                "steps": [
                    {"step": "header", "detail": "column names", "rows_out": 9},
                    {"step": "filter", "detail": "where a > 1", "rows_out": left},
                    {"step": "group", "detail": "by b", "groups": groups},
                ]
            }

        assert self._lines(steps(4, 3), steps(5, 4)) == [
            "filter where a > 1: 5 rows left, 4 in the recording"
        ]
        assert self._lines(steps(4, 3), steps(4, 2)) == [
            "group by b: 2 groups, 3 in the recording"
        ]

    @pytest.mark.parametrize("damaged", [None, [], "x", {"steps": 3, "notes": [1]}])
    def test_a_damaged_recording_still_gets_an_answer(self, damaged):
        (line,) = self._lines(damaged, {"steps": [], "notes": []}, steps=damaged)
        assert "the difference is in the text of a cell" in line
