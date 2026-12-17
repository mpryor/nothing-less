"""Local control socket so external agents can drive a running nless session.

Protocol: newline-delimited JSON over a Unix domain socket.

    -> {"id": 1, "method": "list_tabs", "params": {}}
    <- {"id": 1, "result": {...}}            or
    <- {"id": 1, "error": {"message": "..."}}

The socket lives in a per-user directory (mode 0700) and is itself mode 0600,
so only the current user can connect. All state access is marshalled onto the
Textual UI thread via ``app.call_from_thread``; this module never touches
buffers from its own threads.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import tempfile
import threading
from collections.abc import Callable
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeout
from typing import TYPE_CHECKING, Any

from rich.markup import escape

from .accounting import account_buffer
from .control import (
    DEFAULT_ROW_LIMIT,
    ControlError,
    buffer_rows,
    default_view_name,
    describe_buffer,
    describe_highlight,
    parse_highlight,
    parse_view_spec,
)
from .dataprocessing import count_highlighted_rows
from .types import UpdateReason

if TYPE_CHECKING:
    from .app import NlessApp
    from .buffer import NlessBuffer

logger = logging.getLogger(__name__)

AGENT_TAB_PREFIX = "✦ "
CREATE_VIEW_TIMEOUT_S = 30.0
PREVIEW_ROWS = 20
MAX_REQUEST_BYTES = 1 << 20


def socket_dir() -> str:
    """Directory holding one socket per running nless instance."""
    base = os.environ.get("XDG_RUNTIME_DIR") or tempfile.gettempdir()
    if base == tempfile.gettempdir():
        # Shared /tmp: namespace by uid so users can't collide or snoop
        return os.path.join(base, f"nless-{os.getuid()}")
    return os.path.join(base, "nless")


def socket_path_for_pid(pid: int) -> str:
    return os.path.join(socket_dir(), f"{pid}.sock")


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # exists, owned by someone else
    return True


def sweep_stale_sockets(directory: str | None = None) -> None:
    """Remove sockets left behind by nless processes that died without cleanup."""
    directory = directory or socket_dir()
    try:
        entries = os.listdir(directory)
    except OSError:
        return
    for entry in entries:
        stem, ext = os.path.splitext(entry)
        if ext == ".sock" and stem.isdigit() and not _pid_alive(int(stem)):
            try:
                os.unlink(os.path.join(directory, entry))
            except OSError:
                pass


# Writing to a peer that hung up must raise, not deliver SIGPIPE: batch mode
# restores the default SIGPIPE action, which would kill the whole process.
_NOSIGNAL = getattr(socket, "MSG_NOSIGNAL", 0)


def send_line(sock: socket.socket, message: dict[str, Any]) -> None:
    """Send one newline-delimited JSON message."""
    sock.sendall(json.dumps(message).encode() + b"\n", _NOSIGNAL)


class ControlServer:
    def __init__(self, app: NlessApp, path: str | None = None) -> None:
        self.app = app
        self.path = path or socket_path_for_pid(os.getpid())
        self._sock: socket.socket | None = None
        self._stopped = threading.Event()
        self._client_seen = False

    # ── lifecycle ────────────────────────────────────────────────────

    def start(self) -> None:
        directory = os.path.dirname(self.path)
        os.makedirs(directory, mode=0o700, exist_ok=True)
        st = os.stat(directory)
        if st.st_uid != os.getuid() or st.st_mode & 0o077:
            raise RuntimeError(
                f"refusing to use control socket dir {directory}: "
                "must be owned by you with mode 0700"
            )
        sweep_stale_sockets(directory)
        if os.path.exists(self.path):
            os.unlink(self.path)  # stale socket from a crashed instance with our pid
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        old_umask = os.umask(0o177)
        try:
            sock.bind(self.path)
        finally:
            os.umask(old_umask)
        sock.listen(4)
        self._sock = sock
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def stop(self) -> None:
        self._stopped.set()
        if self._sock:
            try:
                self._sock.close()
            except OSError:
                pass
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass

    def _accept_loop(self) -> None:
        assert self._sock is not None
        while not self._stopped.is_set():
            try:
                conn, _ = self._sock.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(conn,), daemon=True).start()

    def _serve(self, conn: socket.socket) -> None:
        with conn, conn.makefile("rb") as f:
            for line in f:
                if len(line) > MAX_REQUEST_BYTES:
                    response = {"id": None, "error": {"message": "request too large"}}
                else:
                    response = self.handle_line(line)
                try:
                    send_line(conn, response)
                except OSError:
                    return

    # ── dispatch ─────────────────────────────────────────────────────

    def handle_line(self, line: bytes) -> dict[str, Any]:
        req_id = None
        try:
            req = json.loads(line)
            if not isinstance(req, dict):
                raise ControlError("request must be a JSON object")
            req_id = req.get("id")
            method = req.get("method")
            params = req.get("params") or {}
            handler = self._handlers().get(method) if isinstance(method, str) else None
            if handler is None:
                raise ControlError(f"unknown method: {method!r}")
            if not isinstance(params, dict):
                raise ControlError("params must be an object")
            self._note_client()
            return {"id": req_id, "result": handler(params)}
        except json.JSONDecodeError as e:
            return {"id": req_id, "error": {"message": f"invalid JSON: {e}"}}
        except ControlError as e:
            return {"id": req_id, "error": {"message": str(e)}}
        except Exception as e:  # noqa: BLE001 — never kill the connection thread
            logger.exception("control request failed")
            return {"id": req_id, "error": {"message": f"internal error: {e}"}}

    def _handlers(self) -> dict[str, Callable[[dict], Any]]:
        return {
            "ping": self._ping,
            "list_tabs": self._list_tabs,
            "get_view": self._get_view,
            "get_rows": self._get_rows,
            "create_view": self._create_view,
            "focus_tab": self._focus_tab,
            "close_tab": self._close_tab,
            "rename_tab": self._rename_tab,
            "highlight": self._highlight,
            "export_recipe": self._export_recipe,
        }

    def _on_ui(self, fn: Callable[[], Any]) -> Any:
        """Run fn on the UI thread and return its result (or raise its error)."""
        return self.app.call_from_thread(fn)

    def _note_client(self) -> None:
        if not self._client_seen:
            self._client_seen = True
            self.app.call_from_thread(
                lambda: self.app.notify(
                    "An agent connected to this session", title="Agent control"
                )
            )

    def _locate(self, buf: NlessBuffer) -> dict[str, int | None]:
        """Must run on the UI thread. Where a buffer lives, if it still exists."""
        for gi, group in enumerate(self.app.groups):
            if buf in group.buffers:
                return {"group": gi, "tab": group.buffers.index(buf)}
        return {"group": None, "tab": None}

    def _resolve_tab(self, params: dict, key: str = "tab") -> NlessBuffer:
        """Must run on the UI thread. Tabs are indexed within the active group."""
        tab = params.get(key)
        buffers = self.app.buffers
        if tab is None:
            return self.app._get_current_buffer()
        if not isinstance(tab, int) or not 0 <= tab < len(buffers):
            raise ControlError(
                f"'{key}' must be a tab index 0..{len(buffers) - 1} in the active group"
            )
        return buffers[tab]

    # ── methods ──────────────────────────────────────────────────────

    def _ping(self, params: dict) -> dict:
        from .version import get_version

        def _run():
            return {
                "pid": os.getpid(),
                "version": get_version(),
                "group": self.app._current_group.name,
            }

        return self._on_ui(_run)

    def _list_tabs(self, params: dict) -> dict:
        def _run():
            groups = []
            for gi, group in enumerate(self.app.groups):
                names = self.app._get_tab_names(group)
                tabs = []
                for bi, buf in enumerate(group.buffers):
                    tabs.append(
                        {
                            "index": bi,
                            "name": names[bi] if bi < len(names) else f"buffer {bi}",
                            "active": bi == group.curr_buffer_idx,
                            "row_count": len(buf.displayed_rows),
                            "agent_created": buf.agent_created,
                        }
                    )
                groups.append(
                    {
                        "index": gi,
                        "name": group.name,
                        "active": gi == self.app.curr_group_idx,
                        "tabs": tabs,
                    }
                )
            return {"groups": groups}

        return self._on_ui(_run)

    def _account(self, buf: NlessBuffer) -> dict:
        """Recount a view from its source on this (non-UI) thread."""
        return account_buffer(buf, self._on_ui)

    def _get_view(self, params: dict) -> dict:
        found: list[NlessBuffer] = []

        def _run():
            buf = self._resolve_tab(params)
            found.append(buf)
            view = describe_buffer(buf) | self._locate(buf)
            try:
                dt = buf.query_one(".nless-view")
                cursor = buf._get_column_at_position(dt.cursor_column)
                view["cursor"] = {
                    "row": dt.cursor_row,
                    "column": cursor.name if cursor else None,
                }
            except Exception:  # noqa: BLE001 — cursor is best-effort context
                view["cursor"] = None
            return view

        view = self._on_ui(_run)
        if params.get("accounting", True):
            view["accounting"] = self._account(found[0])
        return view

    def _get_rows(self, params: dict) -> dict:
        offset = params.get("offset", 0)
        limit = params.get("limit", DEFAULT_ROW_LIMIT)
        columns = params.get("columns")
        if not isinstance(offset, int) or not isinstance(limit, int):
            raise ControlError("offset and limit must be integers")
        if columns is not None and not (
            isinstance(columns, list) and all(isinstance(c, str) for c in columns)
        ):
            raise ControlError("columns must be a list of column names")

        def _run():
            return buffer_rows(self._resolve_tab(params), offset, limit, columns)

        return self._on_ui(_run)

    def _focus_tab(self, params: dict) -> dict:
        def _run():
            buf = self._resolve_tab(params)
            idx = self.app.buffers.index(buf)
            self.app._switch_to_buffer(idx)
            return {"tab": idx}

        return self._on_ui(_run)

    def _rename_tab(self, params: dict) -> dict:
        if not isinstance(params.get("tab"), int):
            raise ControlError("'tab' is required")
        name = params.get("name")
        if not isinstance(name, str):
            raise ControlError("'name' is required")
        # One line, and never a mark the tab has not earned
        name = " ".join(name.split()).removeprefix(AGENT_TAB_PREFIX.strip()).strip()
        if not name:
            raise ControlError("'name' must not be empty")

        def _run():
            buf = self._resolve_tab(params)
            idx = self.app.buffers.index(buf)
            old = self.app._get_tab_names(self.app._current_group)[idx]
            self.app._rename_buffer_at(
                idx, AGENT_TAB_PREFIX + name if buf.agent_created else name
            )
            new = self.app._get_tab_names(self.app._current_group)[idx]
            self.app.notify(
                escape(f"Renamed tab {idx + 1}: {old} → {new}"), title="Agent control"
            )
            return {"tab": idx, "name": new, "previous_name": old}

        return self._on_ui(_run)

    def _highlight(self, params: dict) -> dict:
        """Pin, recolor or remove a colored highlight on any tab.

        Only colors change, so the user's own tabs are allowed too; the user
        is told, and can change or remove the highlight with ``-``.
        """
        remove = bool(params.get("remove"))

        def _run():
            buf = self._resolve_tab(params)
            names = buf._visible_column_names()
            new = parse_highlight(params, names)
            existing = next(
                (i for i, h in enumerate(buf.regex_highlights) if h.same_target(new)),
                None,
            )
            if remove:
                if existing is None:
                    raise ControlError("no such highlight on this tab")
                new = buf.regex_highlights.pop(existing)
            elif existing is None:
                buf.regex_highlights.append(new)
            else:
                buf.regex_highlights[existing] = new
            buf._deferred_update_table(reason=UpdateReason.HIGHLIGHT)
            return buf, new, names, list(buf.displayed_rows)

        buf, new, names, rows = self._on_ui(_run)
        count = count_highlighted_rows(rows, new, names)

        def _report():
            text = f"[{new.color}]{escape(new.label)}[/{new.color}]"
            self.app.notify(
                f"Removed highlight: {text}"
                if remove
                else f"Highlighted {text}: {count:,} of {len(rows):,} rows "
                "(press - to change it)",
                title="Agent control",
            )
            return self._locate(buf) | {
                "highlights": [describe_highlight(h) for h in buf.regex_highlights]
            }

        result = self._on_ui(_report)
        if not remove:
            result |= {"rows_highlighted": count, "rows_shown": len(rows)}
        return result

    def _export_recipe(self, params: dict) -> dict:
        """The recipe for a tab's view.  Nothing is written to disk here."""
        from .recipe import RecipeError, export_buffer

        def _run():
            buf = self._resolve_tab(params)
            idx = self.app.buffers.index(buf)
            names = self.app._get_tab_names(self.app._current_group)
            return buf, names[idx] if idx < len(names) else ""

        buf, view = self._on_ui(_run)
        try:
            return export_buffer(buf, self._on_ui, view)
        except RecipeError as e:
            raise ControlError(str(e)) from e

    def _close_tab(self, params: dict) -> dict:
        if not isinstance(params.get("tab"), int):
            raise ControlError("'tab' is required")

        def _run():
            buf = self._resolve_tab(params)
            if not buf.agent_created:
                raise ControlError(
                    "can only close tabs created by an agent (marked ✦); "
                    "ask the user to close other tabs"
                )
            idx = self.app.buffers.index(buf)
            # Read labels before closing: pane removal completes asynchronously
            names = self.app._get_tab_names(self.app._current_group)
            del names[idx : idx + 1]
            self.app._close_buffer_at(idx)
            return {
                "closed": idx,
                "tabs": [
                    {
                        "index": i,
                        "name": names[i] if i < len(names) else f"buffer {i}",
                        "agent_created": b.agent_created,
                    }
                    for i, b in enumerate(self.app.buffers)
                ],
            }

        return self._on_ui(_run)

    def _create_view(self, params: dict) -> dict:
        spec = parse_view_spec(params.get("spec") or {})
        focus = params.get("focus", True)
        done: Future = Future()

        def _start():
            source = self._resolve_tab(params, key="source_tab")
            name = AGENT_TAB_PREFIX + (spec.name or default_view_name(spec))
            self.app._create_view_from_spec(
                source, spec, name, done, activate=bool(focus)
            )

        self._on_ui(_start)
        try:
            new_buf, warnings = done.result(timeout=CREATE_VIEW_TIMEOUT_S)
        except FutureTimeout:
            raise ControlError("timed out waiting for the view to build") from None

        accounting = self._account(new_buf)

        def _summarise():
            self.app._show_accounting(new_buf, accounting)
            view = describe_buffer(new_buf) | self._locate(new_buf)
            view["warnings"] = warnings
            view["accounting"] = accounting
            view["preview"] = buffer_rows(new_buf, 0, PREVIEW_ROWS)
            return view

        return self._on_ui(_summarise)
