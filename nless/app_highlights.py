"""Regex highlight management for NlessApp."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING

from rich.markup import escape

from .dataprocessing import count_highlighted_rows
from .nlessselect import NlessSelect
from .types import HIGHLIGHT_COLORS, Highlight, UpdateReason

if TYPE_CHECKING:
    from .app import NlessApp

    from textual.widgets import Select


class HighlightMixin:
    """Mixin providing regex highlight add/navigate/recolor/delete for NlessApp."""

    _pending_highlight_pattern: re.Pattern | None = None
    _pending_recolor_index: int | None = None
    _pending_delete_index: int | None = None

    def action_add_highlight(self: NlessApp) -> None:
        """Pin the current search term as a persistent colored highlight.

        If no search is active, clear all existing highlights.
        Shows a color picker to let the user choose the highlight color.
        """
        buf = self._get_current_buffer()
        if buf.query.search_term is None:
            # No active search — prompt to clear all highlights
            if buf.regex_highlights:
                n = len(buf.regex_highlights)
                select = NlessSelect(
                    options=[("Yes", "yes"), ("No", "no")],
                    prompt=f"Clear all {n} highlight{'s' if n != 1 else ''}?",
                    classes="dock-bottom",
                    id="highlight_clear_confirm",
                )
                buf.mount(select)
            else:
                buf.notify("Search first with /, then press + to pin as highlight")
            return

        self._pending_highlight_pattern = buf.query.search_term
        options = [
            (f"[{color}]{name} ███[/{color}]", color)
            for name, color in HIGHLIGHT_COLORS.items()
        ]
        select = NlessSelect(
            options=options,
            prompt="Pick a highlight color",
            classes="dock-bottom",
            id="highlight_color_select",
        )
        buf.mount(select)

    def action_navigate_highlight(self: NlessApp) -> None:
        """Select a pinned highlight to navigate between its matches."""
        buf = self._get_current_buffer()
        if not buf.regex_highlights:
            buf.notify("No highlights pinned. Search with / then pin with +")
            return

        options = []
        names = buf._visible_column_names()
        for i, h in enumerate(buf.regex_highlights):
            color, text = h.color, escape(h.label)
            if i > 0:
                options.append(("────", "separator"))
            count = count_highlighted_rows(buf.displayed_rows, h, names)
            label = f"[{color}]🔍 Navigate {text} ({count})[/{color}]"
            options.append((label, str(i)))
            options.append((f"[{color}]🎨 Recolor {text}[/{color}]", f"recolor:{i}"))
            options.append((f"[{color}]🗑  Delete {text}[/{color}]", f"delete:{i}"))
        select = NlessSelect(
            options=options,
            prompt="Select a highlight to navigate (n/p), recolor, or remove",
            classes="dock-bottom",
            id="highlight_navigate_select",
        )
        buf.mount(select)

    def _on_highlight_color_select(self: NlessApp, event: Select.Changed) -> None:
        color = str(event.value)
        pattern = self._pending_highlight_pattern
        self._pending_highlight_pattern = None
        if pattern is None:
            return
        buf = self._get_current_buffer()
        new = Highlight(pattern, color)
        pattern_str = escape(new.label)
        for existing in buf.regex_highlights:
            if existing.same_target(new):
                buf.notify(
                    f"[{existing.color}]{pattern_str}[/{existing.color}] is already highlighted — use - to recolor"
                )
                return
        buf.regex_highlights.append(new)
        buf._perform_search("")  # clear the search
        buf.notify(
            f"Pinned [{color}]{pattern_str}[/{color}] as highlight {len(buf.regex_highlights)}"
        )

    def _on_highlight_navigate_select(self: NlessApp, event: Select.Changed) -> None:
        value = str(event.value)
        buf = self._get_current_buffer()
        if value.startswith("delete:"):
            idx = int(value.removeprefix("delete:"))
            if idx < len(buf.regex_highlights):
                self._pending_delete_index = idx
                h = buf.regex_highlights[idx]
                select = NlessSelect(
                    options=[("Yes", "yes"), ("No", "no")],
                    prompt=f"Remove [{h.color}]{escape(h.label)}[/{h.color}] highlight?",
                    classes="dock-bottom",
                    id="highlight_delete_confirm",
                )
                buf.mount(select)
        elif value.startswith("recolor:"):
            idx = int(value.removeprefix("recolor:"))
            if idx < len(buf.regex_highlights):
                self._pending_recolor_index = idx
                options = [
                    (f"[{color}]{name} ███[/{color}]", color)
                    for name, color in HIGHLIGHT_COLORS.items()
                ]
                select = NlessSelect(
                    options=options,
                    prompt="Pick a new color",
                    classes="dock-bottom",
                    id="highlight_recolor_select",
                )
                buf.mount(select)
        else:
            idx = int(value)
            if idx < len(buf.regex_highlights):
                h = buf.regex_highlights[idx]
                buf._perform_search(h.pattern.pattern)
                buf.notify(
                    f"Navigating [{h.color}]{escape(h.pattern.pattern)}[/{h.color}] — n/p to jump"
                )

    def _on_highlight_recolor_select(self: NlessApp, event: Select.Changed) -> None:
        color = str(event.value)
        idx = self._pending_recolor_index
        self._pending_recolor_index = None
        buf = self._get_current_buffer()
        if idx is not None and idx < len(buf.regex_highlights):
            h = buf.regex_highlights[idx]._replace(color=color)
            buf.regex_highlights[idx] = h
            buf._deferred_update_table(reason=UpdateReason.HIGHLIGHT)
            buf.notify(f"Recolored [{color}]{escape(h.label)}[/{color}]")

    def _on_highlight_delete_confirm(self: NlessApp, event: Select.Changed) -> None:
        buf = self._get_current_buffer()
        idx = self._pending_delete_index
        self._pending_delete_index = None
        if (
            str(event.value) == "yes"
            and idx is not None
            and idx < len(buf.regex_highlights)
        ):
            h = buf.regex_highlights.pop(idx)
            buf._deferred_update_table(reason=UpdateReason.HIGHLIGHT)
            buf.notify(f"Removed [{h.color}]{escape(h.label)}[/{h.color}] highlight")

    def _on_highlight_clear_confirm(self: NlessApp, event: Select.Changed) -> None:
        if str(event.value) == "yes":
            buf = self._get_current_buffer()
            buf.regex_highlights.clear()
            buf._deferred_update_table(reason=UpdateReason.HIGHLIGHT)
            buf.notify("Cleared all highlights")
