"""The recipe panel: how a view was built, read off the view itself."""

from __future__ import annotations

import os
import re
import shutil
import tempfile
import threading
from concurrent.futures import Future

import pyperclip
import pytest

from nless import accounting
from nless import recipepanel as P
from nless.app import NlessApp
from nless.control import describe_spec, parse_view_spec
from nless.help import HelpScreen
from nless.input import StdinLineStream
from nless.recipepanel import RecipeScreen, ViewRecipe, as_text, describe_view, sections
from nless.types import CliArgs, Column

SIZE = (140, 45)


def _requests(n: int = 240) -> list[str]:
    rows = []
    for i in range(n):
        latency = "n/a" if i % 60 == 9 else str((i * 37) % 1200)
        domain = ("corp.com", "example.org", "mail.net")[i % 3]
        rows.append(
            f"h{i % 4},{latency},{200 if i % 5 else 503},"
            f"user{i}@{domain},{'timeout' if i % 7 == 0 else 'ok'}"
        )
    return ["host,latency,status,email,msg", *rows]


@pytest.fixture
def source():
    d = tempfile.mkdtemp(prefix="nlpanel")
    path = os.path.join(d, "requests.csv")
    with open(path, "w") as f:
        f.write("\n".join(_requests()) + "\n")
    yield path
    shutil.rmtree(d, ignore_errors=True)


def _app(path: str) -> tuple[NlessApp, StdinLineStream]:
    cli = CliArgs(
        delimiter=None, filters=[], unique_keys=set(), sort_by=None, filename=path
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


async def _start(pilot, app, stream):
    threading.Thread(target=stream.run, daemon=True).start()
    await _settle(pilot, app)


async def _view(pilot, app, spec: dict):
    done: Future = Future()
    app._create_view_from_spec(
        app._get_current_buffer(), parse_view_spec(spec), "built", done
    )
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


def _cursor_on(buf, name: str) -> None:
    visible = [
        c.name
        for c in sorted(buf.current_columns, key=lambda c: c.render_position)
        if not c.hidden
    ]
    buf.query_one(".nless-view").move_cursor(row=0, column=visible.index(name))


async def _panel(pilot, app) -> RecipeScreen:
    """Open the panel with its key and wait for the rows to be counted."""
    await pilot.press("V")
    for _ in range(300):
        await pilot.pause(delay=0.01)
        if isinstance(app.screen, RecipeScreen) and app.screen.rows is not None:
            break
    assert isinstance(app.screen, RecipeScreen)
    await pilot.pause()
    return app.screen


# ── the steps, read off the view ─────────────────────────────────────


class TestSteps:
    async def test_a_view_nothing_was_done_to(self, source):
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            recipe = describe_view(app._get_current_buffer(), "requests.csv")
            assert recipe.steps == []
            assert recipe.derived == []
            assert recipe.not_exportable == []
            assert recipe.source == f"{source}, 241 lines, comma-separated"
            blocks = dict(sections(recipe))
            assert blocks["Steps"] == ["none: every row of the source, as it was read"]

    async def test_a_view_built_from_the_keyboard(self, source):
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, "let slow = latency > 600")
            await _ex(pilot, app, "exclude host h0")
            await _ex(pilot, app, "where status == 200")
            buf = app._get_current_buffer()
            _cursor_on(buf, "msg")
            await pilot.press("U")
            await _settle(pilot, app)
            await _ex(pilot, app, "agg sum(latency), distinct(host)")
            await _ex(pilot, app, "sort sum(latency) asc")

            buf = app._get_current_buffer()
            assert not buf.agent_created
            recipe = describe_view(buf)
            assert recipe.steps == [
                "compute slow = latency > 600",
                "exclude host ~ /h0/",
                "where status == 200",
                "group by msg",
                "aggregate sum(latency), distinct(host)",
                "sort by sum(latency) ▲",
            ]
            assert recipe.derived == [
                ("sum(latency)", "sum of latency, per group"),
                ("distinct(host)", "distinct values of host, per group"),
                ("slow", "= latency > 600"),
            ]
            assert recipe.not_exportable == []

    @pytest.mark.parametrize(
        "spec",
        [
            {"filters": [{"column": "status", "pattern": "503"}]},
            {"where": ["latency > 300"], "sort": "latency", "sort_desc": True},
            {
                "extract": [
                    {"column": "email", "pattern": r"(?P<user>.+)@(?P<domain>.+)"}
                ],
                "unique": ["domain"],
            },
            {
                "compute": [{"name": "slow", "expr": "latency > 600"}],
                "filters": [
                    {"column": "host", "pattern": "h0", "exclude": True},
                    {"pattern": "ok"},
                ],
                "where": ["status == 200"],
                "unique": ["host", "slow"],
                "aggregates": ["avg(latency)", "max(latency)"],
                "sort": "avg(latency)",
            },
            {"unique": ["status"], "search": "20"},
        ],
    )
    async def test_says_what_an_agent_was_told_it_built(self, source, spec):
        """One wording, whether the steps come from a spec or from the view."""
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            buf = await _view(pilot, app, spec)
            assert buf.agent_created
            assert describe_view(buf).steps == describe_spec(parse_view_spec(spec))
            assert describe_view(buf).steps == buf.agent_recipe

    async def test_filters_keep_the_order_they_were_applied_in(self, source):
        """Row accounting counts them in this order, so the steps follow it."""
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, "where latency > 100")
            await _ex(pilot, app, "filter msg ok")
            await _ex(pilot, app, "where status == 200")
            buf = app._get_current_buffer()
            assert describe_view(buf).steps == [
                "where latency > 100",
                "filter msg ~ /ok/",
                "where status == 200",
            ]
            result = accounting.reconcile(accounting.snapshot(buf))
            details = [s["detail"] for s in result["steps"] if s["step"] == "filter"]
            assert details == [
                "where latency > 100",
                "msg =~ /ok/",
                "where status == 200",
            ]

    async def test_hidden_columns_are_a_step_but_not_the_ones_grouping_hides(
        self, source
    ):
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            buf = app._get_current_buffer()
            _cursor_on(buf, "email")
            await pilot.press("X")
            await _settle(pilot, app)
            assert describe_view(app._get_current_buffer()).steps == ["hide email"]

            buf = await _view(pilot, app, {"unique": ["host"]})
            hidden = {c.name for c in buf.current_columns if c.hidden}
            assert {"latency", "status", "msg"} <= hidden
            assert describe_view(buf).steps == [
                "group by host",
                "sort by count ▼",
                "hide email",
            ]

    async def test_what_changes_cells_without_removing_rows(self, source):
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            buf = app._get_current_buffer()
            by_name = {c.name: c for c in buf.current_columns}
            by_name["msg"].substitution = (re.compile("time"), "TIME")
            buf.time_window = 300.0
            buf.rolling_time_window = True
            buf.query.search_term = re.compile("h1")
            recipe = describe_view(buf)
            assert recipe.steps == [
                "substitute in msg: s/time/TIME/",
                "keep the last 5m (rolling), by arrival time",
                "search /h1/",
            ]
            # neither can be replayed, and the panel says so
            assert recipe.not_exportable == [
                "a time window is set",
                "column 'msg' has a substitution (s/…/…/)",
            ]
            headings = [h for h, _ in sections(recipe)]
            assert "Cannot be exported with :recipe" in headings
            assert "Export" not in headings


def _column(name: str, position: int, **how) -> Column:
    return Column(
        name=name,
        labels=set(),
        render_position=position,
        data_position=position,
        hidden=False,
        computed=bool(how),
        **how,
    )


class TestDerivedColumns:
    """Every way nless makes a column from another has its own wording."""

    COLUMNS = [
        _column("line", 0),
        _column("user", 1, col_ref="line", col_ref_index=0, delimiter=re.compile("x")),
        _column("a", 2, col_ref="line", col_ref_index=0, delimiter=","),
        _column("b", 3, col_ref="line", col_ref_index=1, delimiter=","),
        _column("id", 4, json_ref="payload.id"),
        _column("level", 5, col_ref="line", kv_key="level"),
    ]

    def test_steps(self):
        assert P._column_steps(self.COLUMNS) == [
            "extract user from line via /x/",
            "split line on ',' into a, b",
            "take id from the JSON in payload",
            "take the key=value pairs level from line",
        ]

    def test_where_each_column_comes_from(self):
        described = {c.name: P._how(c) for c in self.COLUMNS}
        assert described == {
            "line": None,
            "user": "from line, by /x/",
            "a": "from line, part 1 of a split on ','",
            "b": "from line, part 2 of a split on ','",
            "id": "from the JSON in payload, key payload.id",
            "level": "from line, key level",
        }


# ── the text ─────────────────────────────────────────────────────────


RECIPE = ViewRecipe(
    view="errors",
    source="/data/requests.csv, 241 lines, comma-separated",
    steps=["filter status ~ /503/", "group by host"],
    derived=[("sum(latency)", "sum of latency, per group"), ("slow", "= latency > 9")],
)


class TestText:
    def test_before_the_rows_are_counted(self):
        assert as_text(RECIPE) == (
            "How this view was built: errors\n"
            "\n"
            "Source\n"
            "  /data/requests.csv, 241 lines, comma-separated\n"
            "\n"
            "Steps\n"
            "  1. filter status ~ /503/\n"
            "  2. group by host\n"
            "\n"
            "Derived columns\n"
            "  sum(latency)  sum of latency, per group\n"
            "  slow          = latency > 9\n"
            "\n"
            "Rows\n"
            "  counting…\n"
            "\n"
            "Export\n"
            "  :recipe [path] writes this as a replayable file\n"
        )

    def test_with_the_rows_and_a_reason_it_cannot_be_exported(self):
        recipe = ViewRecipe(
            view="",
            source="standard input, 1 line, raw lines",
            not_exportable=["a time window is set"],
        )
        text = as_text(recipe, ["1 line read from the input", "✓ reconciles"])
        assert text.startswith("How this view was built\n\nSource\n")
        assert "Derived columns" not in text
        assert "Rows\n  1 line read from the input\n  ✓ reconciles\n" in text
        assert text.endswith(
            "Cannot be exported with :recipe\n  • a time window is set\n"
        )


# ── the screen ───────────────────────────────────────────────────────


class TestScreen:
    async def test_the_key_opens_it_with_the_rows_counted(self, source):
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            buf = await _view(
                pilot,
                app,
                {"where": ["status == 503"], "unique": ["host"], "sort": "host"},
            )
            screen = await _panel(pilot, app)
            assert screen.recipe.view == "built"
            assert screen.recipe.steps == [
                "where status == 503",
                "group by host",
                "sort by host ▲",
            ]
            expected = accounting.format_accounting(
                accounting.reconcile(accounting.snapshot(buf))
            )
            assert screen.rows == expected
            assert screen.rows[-1].startswith("✓ reconciles")
            shown = str(screen.query_one("#recipe-body").render())
            for line in (*screen.recipe.steps, *expected):
                assert line in shown

            await pilot.press("q")
            await pilot.pause()
            assert not isinstance(app.screen, RecipeScreen)

    async def test_cell_text_is_not_read_as_styling(self, source):
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, r"filter msg [bold]o\[k")
            screen = await _panel(pilot, app)
            (step,) = screen.recipe.steps
            assert step == r"filter msg ~ /[bold]o\[k/"
            assert step in str(screen.query_one("#recipe-body").render())

    async def test_copying(self, source, monkeypatch):
        copied = []
        monkeypatch.setattr(pyperclip, "copy", copied.append)
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _ex(pilot, app, "filter status 503")
            screen = await _panel(pilot, app)
            await pilot.press("y")
            await pilot.pause()
            assert copied == [as_text(screen.recipe, screen.rows)]
            assert "1. filter status ~ /503/" in copied[0]
            assert "✓ reconciles: view shows 48 rows" in copied[0]
            assert "Recipe copied to clipboard." in [
                str(n.message) for n in app._notifications
            ]

    async def test_no_clipboard_says_so(self, source, monkeypatch):
        def fail(_text):
            raise pyperclip.PyperclipException("none")

        monkeypatch.setattr(pyperclip, "copy", fail)
        monkeypatch.delenv("WAYLAND_DISPLAY", raising=False)
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            await _panel(pilot, app)
            await pilot.press("y")
            await pilot.pause()
            (note,) = [n for n in app._notifications if n.severity == "error"]
            assert "Clipboard not available" in str(note.message)

    async def test_in_the_menu_and_the_help(self, source):
        app, stream = _app(source)
        async with app.run_test(size=SIZE) as pilot:
            await _start(pilot, app, stream)
            assert ("How this view was built", "view_recipe") in app._MENU_DEFS[
                "menu_view"
            ]
            buf = app._get_current_buffer()
            ids = {b.id: b.key for b in buf.BINDINGS}
            assert ids["buffer.view_recipe"] == "V"
            await buf.run_action("view_recipe")
            await pilot.pause()
            assert isinstance(app.screen, RecipeScreen)
            await pilot.press("escape")
            await pilot.pause()

            await pilot.press("?")
            await pilot.pause()
            assert isinstance(app.screen, HelpScreen)
