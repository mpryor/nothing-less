"""Tests for the agent control API, control socket, and MCP bridge."""

import asyncio
import json
import os
import shutil
import tempfile
from concurrent.futures import Future

import pytest

from nless import control_server, mcp_bridge
from nless.app import NlessApp
from nless.control import (
    ControlError,
    ViewSpec,
    FilterSpec,
    apply_view_spec,
    buffer_rows,
    default_view_name,
    describe_buffer,
    describe_spec,
    parse_view_spec,
)
from nless.control_server import AGENT_TAB_PREFIX, ControlServer
from nless.mcp_bridge import ControlClient, ControlClientError
from nless.types import HIGHLIGHT_COLORS, CliArgs

EVENTS = [
    "namespace,pod,reason",
    "prod,api-1,BackOff",
    "prod,api-1,BackOff",
    "prod,api-2,Pulled",
    "dev,web-1,BackOff",
    "dev,web-1,Killing",
]


@pytest.fixture
def cli_args():
    return CliArgs(delimiter=None, filters=[], unique_keys=set(), sort_by=None)


@pytest.fixture
def short_tmpdir():
    # Unix socket paths are limited to ~104-108 bytes; pytest's tmp_path can exceed it
    d = tempfile.mkdtemp(prefix="nlctl")
    yield d
    shutil.rmtree(d, ignore_errors=True)


async def _wait(pilot, app):
    settled = 0
    for _ in range(300):
        await pilot.pause(delay=0.01)
        if all(not b.loading_state.reason for b in app.buffers):
            settled += 1
            if settled >= 5:
                return
        else:
            settled = 0


# ── spec parsing ─────────────────────────────────────────────────────


class TestParseViewSpec:
    def test_full_spec(self):
        spec = parse_view_spec(
            {
                "name": "backoffs",
                "filters": [{"column": "reason", "pattern": "backoff"}],
                "unique": ["namespace", "pod"],
                "sort": "count",
                "sort_desc": True,
                "columns": "pod",
                "search": "api",
            }
        )
        assert spec.filters == [FilterSpec(pattern="backoff", column="reason")]
        assert spec.unique == ["namespace", "pod"]
        assert spec.sort_desc is True
        assert spec.columns == ["pod"]

    def test_any_column_maps_to_none(self):
        spec = parse_view_spec({"filters": [{"column": "any", "pattern": "x"}]})
        assert spec.filters[0].column is None

    @pytest.mark.parametrize(
        "data, match",
        [
            ([], "must be an object"),
            ({"bogus": 1}, "unknown view spec field"),
            ({"filters": [{"column": "a"}]}, "string 'pattern'"),
            ({"filters": [{"pattern": "("}]}, "invalid regex"),
            ({"search": "["}, "invalid regex"),
            ({"unique": [1]}, "list of strings"),
            ({"sort": 3}, "column name"),
        ],
    )
    def test_rejects_bad_input(self, data, match):
        with pytest.raises(ControlError, match=match):
            parse_view_spec(data)

    def test_extract_validation(self):
        spec = parse_view_spec(
            {"extract": [{"column": "email", "pattern": ".*@(?P<domain>.+)"}]}
        )
        assert spec.extract[0].column == "email"
        for bad in (
            {"extract": [{"column": "email", "pattern": ".*@(.+)"}]},
            {"extract": [{"column": "email", "pattern": "(?P<a>x)(y)"}]},
            {"extract": [{"column": "email", "pattern": "(?P<a>"}]},
            {"extract": [{"pattern": "(?P<a>x)"}]},
            {"extract": "email"},
        ):
            with pytest.raises(ControlError):
                parse_view_spec(bad)

    def test_describe_spec(self):
        spec = parse_view_spec(
            {
                "filters": [
                    {"pattern": "err"},
                    {"column": "a", "pattern": "x", "exclude": True},
                ],
                "unique": ["a", "b"],
                "sort": "a",
                "sort_desc": False,
                "columns": ["a"],
                "search": "y",
            }
        )
        assert describe_spec(spec) == [
            "filter any column ~ /err/",
            "exclude a ~ /x/",
            "group by a, b",
            "sort by a ▲",
            "show only a",
            "search /y/",
        ]
        assert describe_spec(parse_view_spec({})) == []

    def test_default_view_name(self):
        spec = ViewSpec(
            filters=[FilterSpec("x", "a", exclude=True)],
            unique=["b"],
            sort="count",
            sort_desc=True,
        )
        assert default_view_name(spec) == "!f:a=x +u:b ▼count"
        assert default_view_name(ViewSpec()) == "view"


# ── applying specs to buffers ────────────────────────────────────────


class TestApplyViewSpec:
    async def test_filter_unique_and_default_count_sort(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            buf = app.buffers[0]
            buf.add_logs(EVENTS)
            await _wait(pilot, app)

            new = buf.copy(pane_id=app._get_new_pane_id())
            warnings = apply_view_spec(
                new,
                ViewSpec(
                    filters=[FilterSpec("backoff", "reason")],
                    unique=["namespace", "pod"],
                ),
            )
            assert warnings == []
            assert new.query.unique_column_names == {"namespace", "pod"}
            visible = {c.name for c in new.current_columns if not c.hidden}
            assert {"namespace", "pod", "count"} <= visible
            assert new.query.sort_column == "count"
            assert new.query.sort_reverse is True
            assert len(new.query.filters) == 1
            # source buffer untouched
            assert buf.query.filters == []
            assert not buf.query.unique_column_names

    async def test_unknown_columns_become_warnings(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            buf = app.buffers[0]
            buf.add_logs(EVENTS)
            await _wait(pilot, app)

            new = buf.copy(pane_id=app._get_new_pane_id())
            warnings = apply_view_spec(
                new,
                ViewSpec(
                    filters=[FilterSpec("x", "nope")],
                    unique=["count", "missing"],
                    sort="ghost",
                    columns=["pod", "phantom"],
                ),
            )
            assert "filter skipped: no column 'nope'" in warnings
            assert "unique skipped: 'count' cannot be a unique key" in warnings
            assert "unique skipped: no column 'missing'" in warnings
            assert "sort skipped: no column 'ghost'" in warnings
            assert "column 'phantom' not found" in warnings
            assert new.query.filters == []
            visible = [c.name for c in new.current_columns if not c.hidden]
            assert visible == ["pod"]

    async def test_each_key_of_a_composite_key_gets_its_own_place(self, cli_args):
        """Adding the first key inserts the count column; the second key must
        not be looked up through positions from before that."""
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            buf = app.buffers[0]
            buf.add_logs(["id,dept,region,qty", "1,ops,east,5", "2,ops,west,6"])
            await _wait(pilot, app)

            new = buf.copy(pane_id=app._get_new_pane_id())
            assert apply_view_spec(new, ViewSpec(unique=["dept", "region"])) == []
            in_order = sorted(new.current_columns, key=lambda c: c.render_position)
            assert [c.name for c in in_order][:3] == ["count", "dept", "region"]
            # no two columns at the same place on screen
            assert [c.render_position for c in in_order] == list(range(len(in_order)))
            marked = {c.name for c in new.current_columns if "U" in c.labels}
            assert marked == {"dept", "region"}
            assert {c.name for c in new.current_columns if c.pinned} == {
                "count",
                "dept",
                "region",
            }

    async def test_a_two_key_view_keeps_its_groups_while_rows_arrive(self, cli_args):
        """Rows arriving reveal the hidden columns; the key must still be read
        from the key columns."""
        rows = [
            f"{i},{('ops', 'sales', 'r&d')[i % 3]},{('east', 'west', '')[i % 4 % 3]},{i}"
            for i in range(120)
        ]
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            root = app.buffers[0]
            root.add_logs(["id,dept,region,qty", *rows[:20]])
            await _wait(pilot, app)
            done: Future = Future()
            spec = parse_view_spec({"unique": ["dept", "region"]})
            app._create_view_from_spec(root, spec, "t", done)
            await _wait(pilot, app)
            view, warnings = done.result(timeout=10)
            assert warnings == []
            for start in range(20, len(rows), 5):
                view.add_logs(rows[start : start + 5])
                await pilot.pause()
            await _wait(pilot, app)

            expected: dict[tuple[str, str], int] = {}
            for row in rows:
                _, dept, region, _ = row.split(",")
                expected[dept, region] = expected.get((dept, region), 0) + 1
            names = [
                c.name
                for c in sorted(view.current_columns, key=lambda c: c.render_position)
                if not c.hidden
            ]
            shown = {}
            for row in view.displayed_rows:
                cells = dict(zip(names, map(str, row)))
                shown[cells["dept"], cells["region"]] = int(cells["count"])
            assert len(view.displayed_rows) == len(expected)
            assert shown == expected

    async def test_describe_and_rows(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            buf = app.buffers[0]
            buf.add_logs(EVENTS)
            await _wait(pilot, app)

            view = describe_buffer(buf)
            visible = [c["name"] for c in view["columns"] if not c["hidden"]]
            assert visible == ["namespace", "pod", "reason"]
            assert view["row_count"] == 5
            assert view["filters"] == []

            rows = buffer_rows(buf, offset=1, limit=2, columns=["pod"])
            assert rows["columns"] == ["pod"]
            assert len(rows["rows"]) == 2
            assert rows["total"] == 5
            assert rows["truncated"] is True

            with pytest.raises(ControlError, match="not visible"):
                buffer_rows(buf, columns=["nope"])


# ── control socket end-to-end ────────────────────────────────────────


class TestControlServer:
    async def test_round_trip_creates_agent_tab(self, cli_args, short_tmpdir):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            buf = app.buffers[0]
            buf.add_logs(EVENTS)
            await _wait(pilot, app)

            server = ControlServer(app, path=os.path.join(short_tmpdir, "t.sock"))
            server.start()
            try:
                assert oct(os.stat(server.path).st_mode & 0o777) == "0o600"
                client = ControlClient(server.path, timeout=10)

                ping = await asyncio.to_thread(client.call, "ping")
                assert ping["pid"] == os.getpid()

                tabs = await asyncio.to_thread(client.call, "list_tabs")
                assert len(tabs["groups"][0]["tabs"]) == 1

                result = await asyncio.to_thread(
                    client.call,
                    "create_view",
                    {
                        "spec": {
                            "filters": [{"column": "reason", "pattern": "backoff"}],
                            "unique": ["pod"],
                        }
                    },
                )
                await _wait(pilot, app)

                assert result["tab"] == 1
                assert result["unique"] == ["pod"]
                assert result["warnings"] == []
                preview = result["preview"]
                assert preview["columns"][0] == "count"
                # api-1 has two BackOffs, web-1 one
                assert preview["rows"][0][:2] == ["2", "api-1"]
                assert len(app.buffers) == 2
                assert app.curr_buffer_idx == 1
                names = app._get_tab_names(app.groups[0])
                assert names[1].startswith(AGENT_TAB_PREFIX.strip())

                rows = await asyncio.to_thread(
                    client.call, "get_rows", {"tab": 1, "limit": 10}
                )
                assert rows["total"] == 2

                await asyncio.to_thread(client.call, "focus_tab", {"tab": 0})
                await pilot.pause()
                assert app.curr_buffer_idx == 0
            finally:
                server.stop()
            assert not os.path.exists(server.path)

    async def test_extract_then_group_by_derived_column(self, cli_args, short_tmpdir):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            app.buffers[0].add_logs(
                [
                    "user,email",
                    "a,a@x.com",
                    "b,b@y.org",
                    "c,c@x.com",
                    "d,d@X.com",
                ]
            )
            await _wait(pilot, app)
            server = ControlServer(app, path=os.path.join(short_tmpdir, "t.sock"))
            server.start()
            try:
                client = ControlClient(server.path, timeout=10)
                spec = {
                    "extract": [{"column": "email", "pattern": ".*@(?P<domain>.+)"}],
                    "filters": [{"column": "domain", "pattern": "^x"}],
                    "unique": ["domain"],
                }
                result = await asyncio.to_thread(
                    client.call, "create_view", {"spec": spec}
                )
                assert result["warnings"] == []
                assert result["preview"]["columns"] == ["count", "domain"]
                # Grouping is on the exact value; the filter is case-insensitive
                assert sorted(result["preview"]["rows"]) == [
                    ["1", "X.com"],
                    ["2", "x.com"],
                ]
                assert app.buffers[0].current_columns[-1].name != "domain"

                # The agent can see where 'domain' came from...
                view = result["view"] if "view" in result else result
                domain = next(c for c in view["columns"] if c["name"] == "domain")
                assert domain["derived_from"] == {
                    "source": "email",
                    "via": "regex",
                    "pattern": ".*@(?P<domain>.+)",
                }
                assert view["recipe"] == [
                    "extract domain from email via /.*@(?P<domain>.+)/",
                    "filter domain ~ /^x/",
                    "group by domain",
                    "sort by count ▼",
                ]
                # ...and so can the user, on the tab's tooltip
                new_buf = app.buffers[-1]
                tab = app._get_active_tabbed_content().get_tab(
                    f"buffer{new_buf.pane_id}"
                )
                assert "1. extract domain from email" in str(tab.tooltip)
                assert "4. sort by count ▼" in str(tab.tooltip)
            finally:
                server.stop()

    async def test_close_tab_only_closes_agent_tabs(self, cli_args, short_tmpdir):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            app.buffers[0].add_logs(EVENTS)
            await _wait(pilot, app)
            server = ControlServer(app, path=os.path.join(short_tmpdir, "t.sock"))
            server.start()
            try:
                client = ControlClient(server.path, timeout=10)
                for name in ("a", "b"):
                    await asyncio.to_thread(
                        client.call,
                        "create_view",
                        {"spec": {"name": name, "unique": ["pod"]}, "source_tab": 0},
                    )
                    await _wait(pilot, app)
                assert len(app.buffers) == 3 and app.curr_buffer_idx == 2

                tabs = await asyncio.to_thread(client.call, "list_tabs")
                flags = [t["agent_created"] for t in tabs["groups"][0]["tabs"]]
                assert flags == [False, True, True]

                with pytest.raises(ControlClientError, match="created by an agent"):
                    await asyncio.to_thread(client.call, "close_tab", {"tab": 0})
                with pytest.raises(ControlClientError, match="required"):
                    await asyncio.to_thread(client.call, "close_tab", {})

                # Closing a background tab keeps the user on the tab they're viewing
                viewing = app.buffers[2]
                result = await asyncio.to_thread(client.call, "close_tab", {"tab": 1})
                await _wait(pilot, app)
                assert result["closed"] == 1
                assert [t["name"].endswith("b") for t in result["tabs"]] == [
                    False,
                    True,
                ]
                assert len(app.buffers) == 2
                assert app._get_current_buffer() is viewing

                # Closing the active agent tab falls back to the user's tab
                await asyncio.to_thread(client.call, "close_tab", {"tab": 1})
                await _wait(pilot, app)
                assert len(app.buffers) == 1
                assert app.curr_buffer_idx == 0
                assert app.is_running
            finally:
                server.stop()

    async def test_rename_tab(self, cli_args, short_tmpdir):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            app.buffers[0].add_logs(EVENTS)
            await _wait(pilot, app)
            server = ControlServer(app, path=os.path.join(short_tmpdir, "t.sock"))
            server.start()
            try:
                call = ControlClient(server.path, timeout=10).call
                for name in ("a", "[error] by pod"):
                    spec = {"name": name, "unique": ["pod"]}
                    await asyncio.to_thread(
                        call, "create_view", {"spec": spec, "source_tab": 0}
                    )
                    await _wait(pilot, app)

                def names():
                    return app._get_tab_names(app.groups[0])

                # A name is text: brackets in it are not styling
                assert names()[2] == "✦ [error] by pod"

                result = await asyncio.to_thread(
                    call, "rename_tab", {"tab": 1, "name": "x [/b] \n a[0-9]"}
                )
                assert result == {
                    "tab": 1,
                    "name": "✦ x [/b] a[0-9]",
                    "previous_name": "✦ a",
                }
                # The user's own tab can be renamed, but not passed off as ✦
                await asyncio.to_thread(
                    call, "rename_tab", {"tab": 0, "name": "✦ events"}
                )
                assert names()[0] == "events"

                # Names survive the renumbering when a tab closes
                await asyncio.to_thread(call, "close_tab", {"tab": 1})
                await _wait(pilot, app)
                assert names() == ["events", "✦ [error] by pod"]

                for params, match in [
                    ({"name": "x"}, "'tab' is required"),
                    ({"tab": 0}, "'name' is required"),
                    ({"tab": 0, "name": " ✦ "}, "must not be empty"),
                    ({"tab": 9, "name": "x"}, "tab index"),
                ]:
                    with pytest.raises(ControlClientError, match=match):
                        await asyncio.to_thread(call, "rename_tab", params)
            finally:
                server.stop()

    async def test_highlight(self, cli_args, short_tmpdir):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            buf = app.buffers[0]
            buf.add_logs(EVENTS)
            await _wait(pilot, app)
            server = ControlServer(app, path=os.path.join(short_tmpdir, "t.sock"))
            server.start()

            def colored():
                red = HIGHLIGHT_COLORS["red"]
                return [
                    [str(c) for c in row]
                    for row in buf.displayed_rows
                    if all((0, len(c), red) in getattr(c, "spans", ()) for c in row)
                ]

            try:
                call = ControlClient(server.path, timeout=10).call
                params = {"tab": 0, "pattern": "backoff", "column": "Reason"}
                result = await asyncio.to_thread(call, "highlight", params)
                await _wait(pilot, app)
                expected = {
                    "pattern": "backoff",
                    "column": "reason",
                    "color": "red",
                    "scope": "row",
                }
                assert result["highlights"] == [expected]
                assert result["rows_highlighted"] == 3
                assert result["rows_shown"] == len(buf.displayed_rows) == 5
                assert [r[1] for r in colored()] == ["api-1", "api-1", "web-1"]
                # No search, no filter, no new tab
                assert buf.query.search_term is None and len(app.buffers) == 1
                view = await asyncio.to_thread(call, "get_view", {"tab": 0})
                assert view["highlights"] == [expected]

                # Rows that arrive later are colored too
                buf.add_logs(["prod,new-1,BackOff", "prod,new-2,Pulled"])
                await _wait(pilot, app)
                assert [r[1] for r in colored()][-1] == "new-1"
                assert len(colored()) == 4

                # The same pattern and column again changes it
                result = await asyncio.to_thread(
                    call, "highlight", params | {"color": "cyan", "scope": "match"}
                )
                await _wait(pilot, app)
                assert result["highlights"] == [
                    expected | {"color": "cyan", "scope": "match"}
                ]
                assert colored() == []

                for bad, match in [
                    ({}, "'pattern' is required"),
                    ({"pattern": "("}, "invalid regex"),
                    ({"pattern": "x", "column": "nope"}, "no column 'nope'"),
                    ({"pattern": "x", "color": "mauve"}, "'color' must be one of"),
                    ({"pattern": "x", "scope": "page"}, "'scope' must be"),
                    ({"pattern": "x", "remove": True}, "no such highlight"),
                ]:
                    with pytest.raises(ControlClientError, match=match):
                        await asyncio.to_thread(call, "highlight", bad)
                assert len(buf.regex_highlights) == 1

                result = await asyncio.to_thread(
                    call, "highlight", params | {"remove": True}
                )
                await _wait(pilot, app)
                assert result["highlights"] == [] == buf.regex_highlights
            finally:
                server.stop()

    async def test_errors_are_reported_not_raised(self, cli_args, short_tmpdir):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            app.buffers[0].add_logs(EVENTS)
            await _wait(pilot, app)
            server = ControlServer(app, path=os.path.join(short_tmpdir, "t.sock"))
            server.start()
            try:
                client = ControlClient(server.path, timeout=10)
                for method, params, match in [
                    ("nope", {}, "unknown method"),
                    ("get_view", {"tab": 7}, "tab index"),
                    (
                        "create_view",
                        {"spec": {"filters": [{"pattern": "("}]}},
                        "invalid regex",
                    ),
                    ("get_rows", {"limit": "many"}, "integers"),
                ]:
                    with pytest.raises(ControlClientError, match=match):
                        await asyncio.to_thread(client.call, method, params)
                assert len(app.buffers) == 1
            finally:
                server.stop()

    def test_handle_line_rejects_garbage(self, cli_args):
        server = ControlServer(app=None, path="/unused")  # type: ignore[arg-type]
        assert "invalid JSON" in server.handle_line(b"{nope")["error"]["message"]
        assert "JSON object" in server.handle_line(b"[1]")["error"]["message"]

    def test_refuses_world_readable_socket_dir(self, short_tmpdir):
        os.chmod(short_tmpdir, 0o755)
        server = ControlServer(app=None, path=os.path.join(short_tmpdir, "t.sock"))  # type: ignore[arg-type]
        with pytest.raises(RuntimeError, match="0700"):
            server.start()


# ── MCP bridge ───────────────────────────────────────────────────────


class TestMcpBridge:
    def test_initialize_negotiates_version(self):
        resp = mcp_bridge.handle_message(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {"protocolVersion": "2025-03-26"},
            }
        )
        assert resp["result"]["protocolVersion"] == "2025-03-26"
        assert resp["result"]["capabilities"] == {"tools": {}}
        resp = mcp_bridge.handle_message(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "initialize",
                "params": {"protocolVersion": "1999-01-01"},
            }
        )
        assert resp["result"]["protocolVersion"] == mcp_bridge.DEFAULT_PROTOCOL_VERSION

    def test_notifications_get_no_response(self):
        assert (
            mcp_bridge.handle_message(
                {"jsonrpc": "2.0", "method": "notifications/initialized"}
            )
            is None
        )

    def test_tools_list_schemas_are_valid_json(self):
        resp = mcp_bridge.handle_message(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
        )
        names = {t["name"] for t in resp["result"]["tools"]}
        assert {"nless_list_sessions", "nless_create_view", "nless_get_rows"} <= names
        assert {"nless_highlight", "nless_rename_tab"} <= names
        for tool in resp["result"]["tools"]:
            assert tool["inputSchema"]["type"] == "object"
        json.dumps(resp)

    def test_unknown_method(self):
        resp = mcp_bridge.handle_message(
            {"jsonrpc": "2.0", "id": 9, "method": "resources/list"}
        )
        assert resp["error"]["code"] == -32601

    def test_no_sessions_is_a_tool_error(self, monkeypatch, short_tmpdir):
        monkeypatch.setattr(mcp_bridge, "socket_dir", lambda: short_tmpdir)
        resp = mcp_bridge.handle_message(
            {
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {"name": "nless_get_view", "arguments": {}},
            }
        )
        assert resp["result"]["isError"] is True
        assert "nless --listen" in resp["result"]["content"][0]["text"]

    def test_stale_socket_is_ignored(self, monkeypatch, short_tmpdir):
        monkeypatch.setattr(mcp_bridge, "socket_dir", lambda: short_tmpdir)
        open(os.path.join(short_tmpdir, "123.sock"), "w").close()
        assert mcp_bridge.discover() == []

    async def test_bridge_drives_live_app(self, cli_args, short_tmpdir, monkeypatch):
        monkeypatch.setattr(mcp_bridge, "socket_dir", lambda: short_tmpdir)
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test(size=(120, 40)) as pilot:
            app.buffers[0].add_logs(EVENTS)
            await _wait(pilot, app)
            server = ControlServer(
                app, path=os.path.join(short_tmpdir, f"{os.getpid()}.sock")
            )
            server.start()
            try:
                resp = await asyncio.to_thread(
                    mcp_bridge.handle_message,
                    {
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "tools/call",
                        "params": {
                            "name": "nless_create_view",
                            "arguments": {
                                "name": "by ns",
                                "unique": ["namespace"],
                                "focus": False,
                            },
                        },
                    },
                )
                await _wait(pilot, app)
                assert resp["result"]["isError"] is False, resp
                body = json.loads(resp["result"]["content"][0]["text"])
                assert body["unique"] == ["namespace"]
                assert body["row_count"] == 2
                assert (
                    app.curr_buffer_idx == 0
                )  # focus=False kept the user where they were
                assert app._get_tab_names(app.groups[0])[1].endswith("by ns")
            finally:
                server.stop()


def test_sweep_removes_only_dead_pid_sockets(short_tmpdir):
    dead_pid = 2**22 + 7  # above default pid_max; never a live process
    for name in (f"{dead_pid}.sock", f"{os.getpid()}.sock", "notapid.sock"):
        open(os.path.join(short_tmpdir, name), "w").close()
    control_server.sweep_stale_sockets(short_tmpdir)
    assert sorted(os.listdir(short_tmpdir)) == sorted(
        [f"{os.getpid()}.sock", "notapid.sock"]
    )


def test_socket_dir_is_per_user_in_tmp(monkeypatch):
    monkeypatch.delenv("XDG_RUNTIME_DIR", raising=False)
    assert control_server.socket_dir().endswith(f"nless-{os.getuid()}")
