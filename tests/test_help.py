"""The help screen's search on the Keybindings and Ex Mode tabs."""

from __future__ import annotations

import io
from typing import cast

from rich.columns import Columns
from rich.console import Console
from textual.app import App
from textual.widgets import Static, TabbedContent

from nless.help import (
    EXMODE_CATEGORIES,
    EXMODE_TAB,
    KEYS_TAB,
    HelpScreen,
    HelpScroll,
    HelpSearch,
    _filter_categories,
    _split_columns,
)

SIZE = (140, 45)


class _Host(App):
    def __init__(self, **kwargs) -> None:
        super().__init__()
        self._kwargs = kwargs

    def on_mount(self) -> None:
        self.push_screen(HelpScreen(**self._kwargs))


def _shown(app: App, tab: str) -> str:
    """The tab's body as plain text, rendered at the screen's width."""
    body_id = {KEYS_TAB: "#help-keys-body", EXMODE_TAB: "#help-exmode-body"}[tab]
    renderable = app.screen.query_one(body_id, Static).content
    console = Console(width=SIZE[0], file=io.StringIO(), record=True, color_system=None)
    console.print(renderable)
    return console.export_text()


async def _type(pilot, text: str) -> None:
    for ch in text:
        await pilot.press(ch if ch != " " else "space")
    await pilot.pause()


class TestFilter:
    def test_matches_key_alias_or_description_in_any_case(self):
        cats = [("A", [("w [path]", "write", "Save the buffer"), ("q", "", "Quit")])]
        assert _filter_categories(cats, "SAVE") == [("A", [cats[0][1][0]])]
        assert _filter_categories(cats, "writ") == [("A", [cats[0][1][0]])]
        assert _filter_categories(cats, "[path") == [("A", [cats[0][1][0]])]
        assert _filter_categories(cats, "zzz") == []

    def test_an_empty_query_keeps_everything(self):
        assert _filter_categories(EXMODE_CATEGORIES, "  ") is EXMODE_CATEGORIES

    def test_results_are_balanced_between_columns(self):
        cats = [(str(i), [("k", "", "d")] * n) for i, n in enumerate([1, 1, 1, 9])]
        left, right = _split_columns(cats, searching=True)
        assert left == cats[:3] and right == cats[3:]
        assert _split_columns(cats[:1], searching=True) == (cats[:1], [])


class TestScreen:
    async def test_slash_searches_the_keybindings(self):
        app = _Host(keymap_name="vim")
        async with app.run_test(size=SIZE) as pilot:
            await pilot.pause()
            before = _shown(app, KEYS_TAB)
            await pilot.press("slash")
            box = app.screen.query_one(f"#{KEYS_TAB}-search", HelpSearch)
            assert app.focused is box and box.display
            # h, l, q, j and k type rather than switch tabs or close.
            await _type(pilot, "help")
            assert box.value == "help"
            assert isinstance(app.screen, HelpScreen)
            assert app.screen.query_one(TabbedContent).active == KEYS_TAB
            after = _shown(app, KEYS_TAB)
            assert "help" in after.lower()
            assert len(after.splitlines()) < len(before.splitlines())

    async def test_matches_are_highlighted(self):
        app = _Host()
        async with app.run_test(size=SIZE) as pilot:
            await pilot.pause()
            await pilot.press("slash")
            await _type(pilot, "quit")
            body = cast(
                Columns, app.screen.query_one("#help-keys-body", Static).content
            )
            theme = cast(HelpScreen, app.screen).help_theme
            spans = [
                span
                for t in body.renderables
                for col in t.columns
                for cell in col._cells
                if hasattr(cell, "spans")
                for span in cell.spans
            ]
            assert any(theme.search_match_bg in str(s.style) for s in spans)

    async def test_nothing_matching_says_so(self):
        app = _Host()
        async with app.run_test(size=SIZE) as pilot:
            await pilot.pause()
            await pilot.press("slash")
            await _type(pilot, "zzzz")
            assert "No keybindings match 'zzzz'" in _shown(app, KEYS_TAB)

    async def test_enter_keeps_the_filter_and_escape_clears_it(self):
        app = _Host()
        async with app.run_test(size=SIZE) as pilot:
            await pilot.pause()
            full = _shown(app, KEYS_TAB)
            await pilot.press("slash")
            await _type(pilot, "sort")
            await pilot.press("enter")
            await pilot.pause()
            filtered = _shown(app, KEYS_TAB)
            assert filtered != full
            assert isinstance(app.focused, HelpScroll)
            # Back on the list, the screen's keys act again.
            await pilot.press("slash")
            await pilot.press("escape")
            await pilot.pause()
            assert _shown(app, KEYS_TAB) == full
            assert isinstance(app.focused, HelpScroll)
            box = app.screen.query_one(f"#{KEYS_TAB}-search", HelpSearch)
            assert not box.display

    async def test_each_tab_has_its_own_search(self):
        app = _Host()
        async with app.run_test(size=SIZE) as pilot:
            await pilot.pause()
            await pilot.press("slash")
            await _type(pilot, "sort")
            await pilot.press("enter")
            await pilot.press("l")
            await pilot.pause()
            assert app.screen.query_one(TabbedContent).active == EXMODE_TAB
            assert "Substitute" in _shown(app, EXMODE_TAB)
            await pilot.press("slash")
            await _type(pilot, "write")
            shown = _shown(app, EXMODE_TAB)
            assert "w [path]" in shown
            assert "Substitute" not in shown
            assert cast(HelpScreen, app.screen)._queries == {
                KEYS_TAB: "sort",
                EXMODE_TAB: "write",
            }

    async def test_commands_with_brackets_are_shown_as_written(self):
        app = _Host()
        async with app.run_test(size=SIZE) as pilot:
            await pilot.pause()
            await pilot.press("l")
            await pilot.pause()
            assert "w [path]" in _shown(app, EXMODE_TAB)

    async def test_tabs_without_search_ignore_slash(self):
        app = _Host(release_notes=("9.9.9", "notes"))
        async with app.run_test(size=SIZE) as pilot:
            await pilot.pause()
            await pilot.press("l", "l")
            await pilot.pause()
            focused = app.focused
            await pilot.press("slash")
            assert app.focused is focused
