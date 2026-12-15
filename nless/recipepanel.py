"""How the current view was built, in words.

``describe_view`` reads the steps off a buffer's state, so it says the same
for a view built from the keyboard as for one an agent built: where the rows
come from, each step in the order nless applies it, every column that is
worked out from another, and whatever stops the view being exported as a
recipe.  ``RecipeScreen`` shows that, with the row accounting underneath.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass, field
from threading import Thread
from typing import TYPE_CHECKING, Any

import pyperclip
from rich.text import Text
from textual.binding import Binding
from textual.containers import VerticalScroll
from textual.screen import ModalScreen
from textual.widgets import Static

from .accounting import (
    LOCK_TIMEOUT_S,
    SOURCE_INPUT,
    SOURCE_PARENT,
    account_buffer,
    format_accounting,
    source_shape,
)
from .control import _derivation, filter_step, where_step
from .recipe import definition
from .types import MetadataColumn

if TYPE_CHECKING:
    from .buffer import NlessBuffer
    from .types import Column

logger = logging.getLogger(__name__)

_METADATA = {mc.value for mc in MetadataColumn}

_DELIMITERS = {
    ",": "comma-separated",
    "\t": "tab-separated",
    " ": "space-separated",
    "  ": "space-aligned columns",
    "|": "pipe-separated",
    ";": "semicolon-separated",
    "json": "JSON",
    "raw": "raw lines",
}


@dataclass
class ViewRecipe:
    """A view's definition in words."""

    view: str
    source: str
    steps: list[str] = field(default_factory=list)
    # (column, how it is worked out)
    derived: list[tuple[str, str]] = field(default_factory=list)
    # why the view cannot be exported as a recipe; empty if it can
    not_exportable: list[str] = field(default_factory=list)


def _source(buf: NlessBuffer, kind: str, inputs: int, lines: int) -> str:
    stream = buf.line_stream
    opened = getattr(stream, "_opened_file", None)
    command = getattr(stream, "_command", None)
    unit = "line" if kind == SOURCE_INPUT else "row"
    if kind == SOURCE_PARENT:
        where = "the rows of the tab this one was opened from"
    elif kind != SOURCE_INPUT:
        where = "rows this tab holds itself"
    elif inputs > 1:
        where = f"{inputs} inputs merged"
    elif opened is not None:
        where = os.path.abspath(opened.name)
    elif command:
        where = f"the output of `{command}`"
    else:
        where = "standard input"

    value = buf.delim.value
    if buf.raw_mode:
        how = _DELIMITERS["raw"]
    elif isinstance(value, re.Pattern):
        how = f"parsed by /{value.pattern}/"
    elif value is None:
        how = "not parsed yet"
    else:
        how = _DELIMITERS.get(value, f"split on {value!r}")
    return f"{where}, {lines:,} {unit}{'' if lines == 1 else 's'}, {how}"


def _column_steps(columns: list[Column]) -> list[str]:
    """One step per pattern, split or expression that makes columns."""
    order: list[tuple] = []
    names: dict[tuple, list[str]] = {}
    for col in columns:
        if col.name in _METADATA or col.aggregate is not None:
            continue
        how = _derivation(col)
        if how is None:
            continue
        via = how["via"]
        if via == "expr":
            key = ("expr", col.name, how["expr"])
        elif via == "regex":
            key = ("regex", how["source"], how["pattern"])
        elif via == "split":
            key = ("split", how["source"], how["delimiter"])
        else:  # json, kv
            key = (via, how["source"], None)
        if key not in names:
            order.append(key)
            names[key] = []
        names[key].append(col.name)

    steps = []
    for key in order:
        via, source, detail = key
        made = ", ".join(names[key])
        if via == "expr":
            steps.append(f"compute {source} = {detail}")
        elif via == "regex":
            steps.append(f"extract {made} from {source} via /{detail}/")
        elif via == "split":
            label = f"/{detail.pattern}/" if isinstance(detail, re.Pattern) else detail
            steps.append(f"split {source} on {label!r} into {made}")
        elif via == "json":
            steps.append(f"take {made} from the JSON in {source}")
        else:
            steps.append(f"take the key=value pairs {made} from {source}")
    return steps


def _how(col: Column) -> str | None:
    """Where one derived column's cells come from."""
    how = _derivation(col)
    if how is None:
        return None
    via = how["via"]
    if via == "aggregate":
        what = "distinct values" if how["function"] == "distinct" else how["function"]
        return f"{what} of {how['source']}, per group"
    if via == "expr":
        return f"= {how['expr']}"
    if via == "regex":
        return f"from {how['source']}, by /{how['pattern']}/"
    if via == "json":
        return f"from the JSON in {how['source']}, key {how['key']}"
    if via == "kv":
        return f"from {how['source']}, key {how['key']}"
    delimiter = how["delimiter"]
    if isinstance(delimiter, re.Pattern):
        delimiter = f"/{delimiter.pattern}/"
    return f"from {how['source']}, part {how['part'] + 1} of a split on {delimiter!r}"


def _steps(buf: NlessBuffer) -> list[str]:
    from .app import NlessApp  # for the wording of a time window

    in_data_order = sorted(buf.current_columns, key=lambda c: c.data_position)
    on_screen = sorted(buf.current_columns, key=lambda c: c.render_position)
    steps = _column_steps(in_data_order)

    for col in in_data_order:
        if col.substitution is not None:
            pattern, replacement = col.substitution
            steps.append(
                f"substitute in {col.name}: s/{pattern.pattern}/{replacement}/"
            )
        if col.type_override is not None and col.aggregate is None:
            steps.append(f"read {col.name} as {col.type_override.value}")
        if col.datetime_display_fmt is not None:
            steps.append(f"show the times in {col.name} as {col.datetime_display_fmt}")

    for f in buf.query.filters:
        if f.expr is not None:
            steps.append(where_step(f.expr.source))
        else:
            steps.append(filter_step(f.column, f.text, f.exclude))

    if buf.time_window:
        window = NlessApp._format_window(buf.time_window, buf.rolling_time_window)
        by = buf._time_window_column or "arrival time"
        steps.append(f"keep the last {window}, by {by}")

    keys = [c.name for c in on_screen if c.name in buf.query.unique_column_names]
    if keys:
        steps.append(f"group by {', '.join(keys)}")
    aggregates = [c.name for c in on_screen if c.aggregate is not None]
    if aggregates:
        steps.append(f"aggregate {', '.join(aggregates)}")

    if buf.query.sort_column:
        arrow = "▼" if buf.query.sort_reverse else "▲"
        steps.append(f"sort by {buf.query.sort_column} {arrow}")

    # Grouping hides the other columns itself; that is not a step.
    hidden = [
        c.name
        for c in on_screen
        if c.hidden
        and c.name not in _METADATA
        and c.name not in buf._pivot_hidden_columns
    ]
    if hidden:
        steps.append(f"hide {', '.join(hidden)}")
    if buf.query.search_term is not None:
        steps.append(f"search /{buf.query.search_term.pattern}/")
    return steps


def describe_view(buf: NlessBuffer, view: str = "") -> ViewRecipe:
    """Read a view's recipe off its state.  Call on the UI thread."""
    locked = buf._lock.acquire(timeout=LOCK_TIMEOUT_S)
    try:
        kind, inputs, lines = source_shape(buf)
        not_exportable: list[str] = []
        definition(buf, kind, inputs, not_exportable)
        derived = []
        for col in sorted(buf.current_columns, key=lambda c: c.render_position):
            how = None if col.name in _METADATA else _how(col)
            if how is not None:
                derived.append((col.name, how))
        return ViewRecipe(
            view=view,
            source=_source(buf, kind, inputs, lines),
            steps=_steps(buf),
            derived=derived,
            not_exportable=not_exportable,
        )
    finally:
        if locked:
            buf._lock.release()


COUNTING = "counting…"


def sections(
    recipe: ViewRecipe, rows: list[str] | None = None
) -> list[tuple[str, list[str]]]:
    """The panel as headed blocks of lines.  *rows* is the row accounting."""
    steps = [f"{i}. {step}" for i, step in enumerate(recipe.steps, 1)]
    blocks = [
        ("Source", [recipe.source]),
        ("Steps", steps or ["none: every row of the source, as it was read"]),
    ]
    if recipe.derived:
        width = max(len(name) for name, _ in recipe.derived)
        blocks.append(
            (
                "Derived columns",
                [f"{name.ljust(width)}  {how}" for name, how in recipe.derived],
            )
        )
    blocks.append(("Rows", rows if rows is not None else [COUNTING]))
    if recipe.not_exportable:
        blocks.append(
            (
                "Cannot be exported with :recipe",
                [f"• {reason}" for reason in recipe.not_exportable],
            )
        )
    else:
        blocks.append(("Export", [":recipe [path] writes this as a replayable file"]))
    return blocks


def as_text(recipe: ViewRecipe, rows: list[str] | None = None) -> str:
    """The panel as plain text, for the clipboard."""
    title = "How this view was built"
    if recipe.view:
        title += f": {recipe.view}"
    out = [title]
    for heading, lines in sections(recipe, rows):
        out.append("")
        out.append(heading)
        out.extend(f"  {line}" for line in lines)
    return "\n".join(out) + "\n"


class RecipeScreen(ModalScreen):
    """The recipe of one view, with its row accounting."""

    DEFAULT_CSS = """
    RecipeScreen {
        align: center middle;
    }
    #recipe-panel {
        width: 90%;
        max-width: 110;
        height: auto;
        max-height: 85%;
        border: tall $accent;
        background: $surface;
        padding: 1 2;
    }
    """

    BINDINGS = [
        ("q", "app.pop_screen", "Close"),
        ("escape", "app.pop_screen", "Close"),
        ("y", "copy", "Copy"),
        Binding("down,j", "scroll_down", "Down", show=False),
        Binding("up,k", "scroll_up", "Up", show=False),
    ]

    def __init__(self, recipe: ViewRecipe, buffer: NlessBuffer) -> None:
        super().__init__()
        self.recipe = recipe
        self.buffer = buffer
        # The row accounting as lines, once it has been counted
        self.rows: list[str] | None = None

    def _render_body(self) -> Text:
        try:
            theme = self.app.nless_theme
            accent, muted = theme.accent, theme.muted
        except AttributeError:
            accent, muted = "green", "#888888"
        text = Text()
        title = "How this view was built"
        text.append(title, style=f"bold {accent}")
        if self.recipe.view:
            text.append(f"  {self.recipe.view}", style=muted)
        for heading, lines in sections(self.recipe, self.rows):
            text.append(f"\n\n{heading}", style=f"bold {accent}")
            for line in lines:
                text.append(f"\n  {line}")
        text.append("\n\ny copy · j/k scroll · q close", style=muted)
        return text

    def compose(self):
        with VerticalScroll(id="recipe-panel"):
            yield Static(self._render_body(), id="recipe-body")

    def on_mount(self) -> None:
        app = self.app
        buffer = self.buffer

        def count() -> None:
            try:
                result = account_buffer(buffer, app.call_from_thread)
                app.call_from_thread(self._show_rows, format_accounting(result))
            except Exception:  # noqa: BLE001 — the app may be shutting down
                logger.debug(
                    "Row accounting for the recipe panel failed", exc_info=True
                )

        Thread(target=count, daemon=True).start()

    def _show_rows(self, rows: list[str]) -> None:
        self.rows = rows
        if self.is_attached:
            self.query_one("#recipe-body", Static).update(self._render_body())

    def action_scroll_down(self) -> None:
        self.query_one("#recipe-panel", VerticalScroll).scroll_down()

    def action_scroll_up(self) -> None:
        self.query_one("#recipe-panel", VerticalScroll).scroll_up()

    def action_copy(self) -> None:
        try:
            pyperclip.copy(as_text(self.recipe, self.rows))
        except pyperclip.PyperclipException:
            if os.getenv("WAYLAND_DISPLAY"):
                msg = (
                    "Clipboard not available — install wl-clipboard (wl-copy/wl-paste)."
                )
            else:
                msg = "Clipboard not available — install xclip or xsel."
            self.app.notify(msg, severity="error")
            return
        self.app.notify("Recipe copied to clipboard.", severity="information")


def open_recipe(app: Any, buffer: NlessBuffer) -> None:
    """Show the recipe panel for *buffer*."""
    try:
        names = app._get_tab_names(app._current_group)
        idx = app.buffers.index(buffer)
        view = names[idx] if idx < len(names) else ""
    except (ValueError, AttributeError):
        view = ""
    app.push_screen(RecipeScreen(describe_view(buffer, view), buffer))
