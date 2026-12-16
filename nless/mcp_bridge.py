"""nless-mcp: an MCP (stdio) server that bridges agents to running nless sessions.

Each ``nless --listen`` instance exposes a Unix control socket (see
``control_server``). This bridge discovers those sockets and exposes MCP tools
that forward to them, so an agent can inspect what the user is looking at and
open new derived views as tabs in the user's TUI.

Implements the small subset of MCP needed for tools (initialize, tools/list,
tools/call, ping) directly over JSON-RPC so it has no extra dependencies.

Register with Claude Code:  claude mcp add nless -- nless-mcp
"""

from __future__ import annotations

import glob
import json
import os
import socket
import sys
from typing import Any

from .control_server import send_line, socket_dir, sweep_stale_sockets
from .types import HIGHLIGHT_COLORS
from .version import get_version

SUPPORTED_PROTOCOL_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
DEFAULT_PROTOCOL_VERSION = "2025-06-18"
SOCKET_TIMEOUT_S = 40.0  # a bit above the server's create_view timeout

INSTRUCTIONS = """\
Drive nless, a terminal pager for tabular data, that the user has open in another \
terminal (started with `nless --listen`). The user sees every tab you create.
Typical flow: nless_list_sessions -> nless_get_view (columns, filters, cursor) -> \
nless_get_rows (small samples) -> nless_create_view to open a filtered / \
grouped / sorted tab for the user. Prefer creating views over pulling many rows: \
a `unique` view returns counts per key, and with `aggregates` sums, averages, \
minimums, maximums and distinct counts per key, which is usually what you need. \
To color rows without hiding any, use nless_highlight."""


class ControlClientError(RuntimeError):
    pass


class ControlClient:
    """Minimal newline-JSON client for one nless control socket."""

    def __init__(self, path: str, timeout: float = SOCKET_TIMEOUT_S) -> None:
        self.path = path
        self.timeout = timeout
        self._next_id = 0

    def call(self, method: str, params: dict | None = None) -> Any:
        self._next_id += 1
        req = {"id": self._next_id, "method": method, "params": params or {}}
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(self.timeout)
            try:
                sock.connect(self.path)
            except OSError as e:
                raise ControlClientError(f"cannot connect to {self.path}: {e}") from e
            send_line(sock, req)
            with sock.makefile("rb") as f:
                line = f.readline()
        if not line:
            raise ControlClientError("nless closed the connection")
        resp = json.loads(line)
        if "error" in resp:
            raise ControlClientError(resp["error"].get("message", "unknown error"))
        return resp["result"]


def discover() -> list[dict]:
    """Live nless instances: [{'pid', 'path', ...ping info}]. Drops stale sockets."""
    directory = socket_dir()
    sweep_stale_sockets(directory)
    found = []
    for path in sorted(glob.glob(os.path.join(directory, "*.sock"))):
        try:
            info = ControlClient(path, timeout=2.0).call("ping")
        except (ControlClientError, OSError, ValueError):
            continue
        found.append({"path": path, **info})
    return found


def _client_for(pid: int | None) -> ControlClient:
    instances = discover()
    if not instances:
        raise ControlClientError(
            "no running nless sessions found. Ask the user to start one with "
            "`nless --listen <file>` (or `cmd | nless --listen`)."
        )
    if pid is None:
        if len(instances) > 1:
            pids = ", ".join(str(i["pid"]) for i in instances)
            raise ControlClientError(
                f"multiple nless sessions running (pids: {pids}); pass 'pid'"
            )
        return ControlClient(instances[0]["path"])
    for inst in instances:
        if inst["pid"] == pid:
            return ControlClient(inst["path"])
    raise ControlClientError(f"no nless session with pid {pid}")


# ── tools ────────────────────────────────────────────────────────────

_PID = {
    "type": "integer",
    "description": "nless process id; optional if only one session is running",
}
_TAB = {
    "type": "integer",
    "description": "Tab index within the active group (from nless_list_sessions); defaults to the tab the user is viewing",
}

_EXPR_HELP = (
    "Expression syntax: column names (in `backticks` if they have spaces or "
    "punctuation), numbers, 'quoted text'; + - * /; == != < <= > >=; "
    "=~ and !~ with a quoted case-insensitive regex; && || ! (or and/or/not); "
    "contains(a, b), startswith(a, b), endswith(a, b), len(a), upper(a), lower(a), "
    "abs(x), round(x, digits), bucket(time, '5m'). bucket gives the start of "
    "the time bucket a timestamp falls in, as text such as "
    "'2026-03-09 14:05:00': compute it and list it under 'unique' to count "
    "rows per bucket (sizes: a number and s, m, h or d that divides a day "
    "evenly, such as 10s, 1m, 5m, 1h, 1d; the cell's own clock time and UTC "
    "offset are kept, Unix times are read as UTC). When no column holds an "
    "absolute time, bucket(_arrival, '1m') goes by when nless read each row, in "
    "UTC: use it for live streams, not for a file, whose rows were all read when "
    "it was opened; say that these are arrival times when you report them. "
    "Arithmetic is exact decimal. "
    "A row whose cells "
    "cannot be evaluated (text or an empty cell where a number is needed, "
    "division by zero) is left out by 'where' and gets an empty value from "
    "'compute'; the accounting reports how many rows that was as 'not_evaluated'. "
    "Quote a value to compare it as text: zip == '01234'."
)

_ACCOUNTING_HELP = (
    "'accounting' is an independent recount from the source lines: every line is either a "
    "header, not parsed, removed by a named filter, or in the view. 'steps' gives rows in / "
    "out / dropped for each; 'notes' names rows an extract pattern did not match. "
    "'reconciles' is true when the recount agrees with what the tab shows, false when it does "
    "not (see 'problems'), null when it could not be checked (see 'unverified'). Report "
    "counts to the user only from a view that reconciles, and say so when it does not."
)

TOOLS: list[dict] = [
    {
        "name": "nless_list_sessions",
        "description": "List running nless sessions (started with --listen), their groups and tabs with row counts.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "nless_get_view",
        "description": (
            "Describe a tab: columns (name, type, hidden), active filters, unique keys, sort, "
            "search, highlights, row count, and the user's cursor position. No row data. "
            + _ACCOUNTING_HELP
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "pid": _PID,
                "tab": _TAB,
                "accounting": {
                    "type": "boolean",
                    "default": True,
                    "description": (
                        "Recount the view from its source lines. Costs one pass over "
                        "the input the first time; set false to skip on very large inputs."
                    ),
                },
            },
        },
    },
    {
        "name": "nless_get_rows",
        "description": (
            "Read rows from a tab exactly as displayed (after filters/sort/grouping). "
            "Keep 'limit' small; create a grouped view instead of reading many rows."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "pid": _PID,
                "tab": _TAB,
                "offset": {"type": "integer", "minimum": 0, "default": 0},
                "limit": {
                    "type": "integer",
                    "minimum": 1,
                    "maximum": 1000,
                    "default": 50,
                },
                "columns": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Subset of visible columns to return",
                },
            },
        },
    },
    {
        "name": "nless_create_view",
        "description": (
            "Open a new tab in the user's nless, derived from a source tab. Filters are ADDED to the "
            "source tab's filters (views only narrow; derive from tab 0 to start broad). "
            "'unique' groups rows by those columns into a composite key and adds a 'count' column "
            "(sorted by count desc unless 'sort' is given). Patterns are case-insensitive regexes. "
            "Returns the new tab's state, warnings for anything skipped, and a preview of rows. "
            "The tab is marked ✦ so the user knows an agent made it. "
            + _ACCOUNTING_HELP
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "pid": _PID,
                "source_tab": {
                    **_TAB,
                    "description": "Tab to derive from; defaults to the tab the user is viewing",
                },
                "name": {"type": "string", "description": "Short tab label"},
                "extract": {
                    "type": "array",
                    "description": (
                        "Derive new columns from an existing one, applied before filters/unique/sort. "
                        "Each named group in the regex becomes a column, which you can then filter, "
                        "group or sort by. E.g. group by email domain: "
                        "extract [{column: 'email', pattern: '.*@(?P<domain>.+)'}], unique ['domain']. "
                        "The regex is matched from the start of the cell."
                    ),
                    "items": {
                        "type": "object",
                        "properties": {
                            "column": {
                                "type": "string",
                                "description": "Source column",
                            },
                            "pattern": {
                                "type": "string",
                                "description": "Regex with named groups (?P<name>...); no unnamed groups",
                            },
                        },
                        "required": ["column", "pattern"],
                    },
                },
                "compute": {
                    "type": "array",
                    "description": (
                        "Add columns computed from the row's other columns, applied after "
                        "extract and before filters. E.g. [{name: 'kb', expr: 'bytes / 1024'}]. "
                        + _EXPR_HELP
                    ),
                    "items": {
                        "type": "object",
                        "properties": {
                            "name": {"type": "string", "description": "New column"},
                            "expr": {"type": "string", "description": "Expression"},
                        },
                        "required": ["name", "expr"],
                    },
                },
                "where": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": (
                        "Conditions a row must meet, e.g. ['latency > 500 && status != 200']. "
                        "Use this for numeric comparisons and compound conditions; use "
                        "'filters' for a plain regex on one column. " + _EXPR_HELP
                    ),
                },
                "filters": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "column": {
                                "type": "string",
                                "description": "Column name, or omit / 'any' for all columns",
                            },
                            "pattern": {
                                "type": "string",
                                "description": "Case-insensitive regex",
                            },
                            "exclude": {"type": "boolean", "default": False},
                        },
                        "required": ["pattern"],
                    },
                },
                "unique": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Columns forming a composite key to group by",
                },
                "aggregates": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": (
                        "With 'unique': a column per group besides the count, e.g. "
                        "['sum(amount)', 'avg(amount)', 'distinct(region)']. Functions: "
                        "sum, avg, min, max, distinct. sum/avg/min/max use the cells "
                        "that are numbers, in exact decimal arithmetic; cells that are "
                        "not numbers are left out and reported in the accounting "
                        "('aggregates'), so check it before quoting a total. A group "
                        "with no number shows an empty cell. distinct counts different "
                        "cell texts, an empty cell being one. Sort by one with 'sort'. "
                        "Filter rows with 'filters'/'where' first: an aggregate "
                        "cannot be filtered on."
                    ),
                },
                "sort": {
                    "type": "string",
                    "description": "Column to sort by ('count' after grouping)",
                },
                "sort_desc": {"type": "boolean", "default": False},
                "columns": {
                    "type": "array",
                    "items": {"type": "string"},
                    "description": "Show only these columns",
                },
                "search": {
                    "type": "string",
                    "description": (
                        "Regex the user can step through with n/p. To color rows or "
                        "text, use nless_highlight on the new tab instead."
                    ),
                },
                "focus": {
                    "type": "boolean",
                    "default": True,
                    "description": "Switch the user to the new tab",
                },
            },
        },
    },
    {
        "name": "nless_close_tab",
        "description": (
            "Close a tab you created (marked ✦, agent_created=true in nless_list_sessions). "
            "Tabs the user made cannot be closed. Indexes of later tabs shift down by one; "
            "the result lists the remaining tabs."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "pid": _PID,
                "tab": {
                    "type": "integer",
                    "description": "Tab index within the active group",
                },
            },
            "required": ["tab"],
        },
    },
    {
        "name": "nless_highlight",
        "description": (
            "Color rows, or just the matching text, in a tab and keep every row visible. "
            "Use this when the user asks to highlight, mark or color something; it is not a "
            "filter or a search. Works on any tab, the user's own included, and changes "
            "colors only; new streamed rows are colored as they arrive. Several highlights "
            "can be active with different colors. Calling again with the same pattern and "
            "column changes its color or scope. Look at the columns and a few rows first to "
            "choose a pattern: 'highlight error rows' may be column 'status' with '^5', or "
            "column 'type' with 'Warning'. Returns how many of the rows now shown match; if "
            "that is 0, say so."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "pid": _PID,
                "tab": _TAB,
                "pattern": {"type": "string", "description": "Case-insensitive regex"},
                "column": {
                    "type": "string",
                    "description": "Visible column to match in; omit for any column",
                },
                "color": {
                    "type": "string",
                    "enum": list(HIGHLIGHT_COLORS),
                    "default": "red",
                },
                "scope": {
                    "type": "string",
                    "enum": ["row", "match"],
                    "default": "row",
                    "description": "Color the whole row, or only the matching text",
                },
                "remove": {
                    "type": "boolean",
                    "default": False,
                    "description": "Remove the highlight with this pattern and column",
                },
            },
            "required": ["pattern"],
        },
    },
    {
        "name": "nless_rename_tab",
        "description": (
            "Rename a tab in the active group, the user's own included. Rename a tab the "
            "user made only when they ask. Tabs you created keep their ✦ mark."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "pid": _PID,
                "tab": {
                    "type": "integer",
                    "description": "Tab index within the active group",
                },
                "name": {"type": "string", "description": "New name, without the ✦"},
            },
            "required": ["tab", "name"],
        },
    },
    {
        "name": "nless_export_recipe",
        "description": (
            "Export a tab's view as a recipe: a JSON document that rebuilds the view "
            "from its input without the TUI. Save the result to a file and run "
            "`nless --replay <file> [input]`; replay checks the input against the "
            "recorded line count and sha256, recounts the rows from the input, and "
            "compares the output with the recorded row count and sha256 before "
            "writing the table. The recipe holds the delimiter, the view spec, the "
            "accounting and those fingerprints, and no rows. Use it to hand a result "
            "to someone who needs to reproduce it. Fails, saying why, for a view the "
            "spec cannot express (JSON or split columns, substitutions, time windows, "
            "merged inputs)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {"pid": _PID, "tab": _TAB},
        },
    },
    {
        "name": "nless_focus_tab",
        "description": "Switch the user's nless to a tab in the active group.",
        "inputSchema": {
            "type": "object",
            "properties": {"pid": _PID, "tab": _TAB},
            "required": ["tab"],
        },
    },
]

_SPEC_KEYS = (
    "name",
    "extract",
    "compute",
    "filters",
    "where",
    "unique",
    "aggregates",
    "sort",
    "sort_desc",
    "columns",
    "search",
)


def call_tool(name: str, args: dict) -> Any:
    if name == "nless_list_sessions":
        return [
            {"pid": inst["pid"], **ControlClient(inst["path"]).call("list_tabs")}
            for inst in discover()
        ]
    client = _client_for(args.get("pid"))
    if name == "nless_get_view":
        params = {"tab": args.get("tab")}
        if "accounting" in args:
            params["accounting"] = bool(args["accounting"])
        return client.call("get_view", params)
    if name == "nless_get_rows":
        params = {
            k: args[k] for k in ("tab", "offset", "limit", "columns") if k in args
        }
        return client.call("get_rows", params)
    if name == "nless_create_view":
        spec = {k: args[k] for k in _SPEC_KEYS if k in args}
        params = {"spec": spec, "focus": args.get("focus", True)}
        if "source_tab" in args:
            params["source_tab"] = args["source_tab"]
        return client.call("create_view", params)
    if name == "nless_close_tab":
        return client.call("close_tab", {"tab": args.get("tab")})
    if name == "nless_rename_tab":
        return client.call("rename_tab", {k: args.get(k) for k in ("tab", "name")})
    if name == "nless_highlight":
        keys = ("tab", "pattern", "column", "color", "scope", "remove")
        return client.call("highlight", {k: args[k] for k in keys if k in args})
    if name == "nless_export_recipe":
        return client.call("export_recipe", {"tab": args.get("tab")})
    if name == "nless_focus_tab":
        return client.call("focus_tab", {"tab": args.get("tab")})
    raise ControlClientError(f"unknown tool: {name}")


# ── JSON-RPC / MCP plumbing ──────────────────────────────────────────


def handle_message(msg: dict) -> dict | None:
    """Handle one JSON-RPC message; returns a response, or None for notifications."""
    method = msg.get("method")
    msg_id = msg.get("id")
    if msg_id is None:
        return None  # notification (e.g. notifications/initialized)

    def ok(result: Any) -> dict:
        return {"jsonrpc": "2.0", "id": msg_id, "result": result}

    if method == "initialize":
        requested = (msg.get("params") or {}).get("protocolVersion")
        version = (
            requested
            if requested in SUPPORTED_PROTOCOL_VERSIONS
            else DEFAULT_PROTOCOL_VERSION
        )
        return ok(
            {
                "protocolVersion": version,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "nless", "version": get_version()},
                "instructions": INSTRUCTIONS,
            }
        )
    if method == "ping":
        return ok({})
    if method == "tools/list":
        return ok({"tools": TOOLS})
    if method == "tools/call":
        params = msg.get("params") or {}
        try:
            result = call_tool(params.get("name", ""), params.get("arguments") or {})
            text, is_error = json.dumps(result, indent=1, ensure_ascii=False), False
        except (ControlClientError, OSError, ValueError) as e:
            text, is_error = str(e), True
        return ok({"content": [{"type": "text", "text": text}], "isError": is_error})
    return {
        "jsonrpc": "2.0",
        "id": msg_id,
        "error": {"code": -32601, "message": f"method not found: {method}"},
    }


def main() -> None:
    for line in sys.stdin:
        if not line.strip():
            continue
        try:
            msg = json.loads(line)
        except json.JSONDecodeError as e:
            resp: dict | None = {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": f"parse error: {e}"},
            }
        else:
            resp = handle_message(msg) if isinstance(msg, dict) else None
        if resp is not None:
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()


if __name__ == "__main__":
    main()
