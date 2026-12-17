"""The help screen's search on the Keybindings and Ex Mode tabs."""

from __future__ import annotations

import io
import json
import threading
from typing import cast

from rich.columns import Columns
from rich.console import Console
from textual.app import App
from textual.widgets import Button, Select, Static, TabbedContent

from nless.config import _DEFAULT_STATUS_FORMAT, NlessConfig
from nless.help import (
    CONFIG_TAB,
    EXMODE_CATEGORIES,
    EXMODE_TAB,
    KEYS_TAB,
    HelpScreen,
    HelpScroll,
    HelpSearch,
    SettingInput,
    _filter_categories,
    _split_columns,
)
from nless.settings import setting_error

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


class _Recorder:
    """Stands in for NlessApp.apply_setting: refuses what the app would."""

    def __init__(self, config: NlessConfig) -> None:
        self.config = config
        self.calls: list[tuple[str, object]] = []

    def __call__(self, name: str, value: object) -> str | None:
        self.calls.append((name, value))
        error = setting_error(name, value)
        if error is None:
            setattr(self.config, name, value)
        return error


def _config_host() -> tuple[_Host, _Recorder]:
    config = NlessConfig()
    recorder = _Recorder(config)
    return _Host(config=config, apply_setting=recorder), recorder


async def _open_config(pilot) -> None:
    await pilot.pause()
    await pilot.press("l", "l")
    await pilot.pause()


class TestConfigTab:
    async def test_j_and_k_move_between_settings(self):
        app, _ = _config_host()
        async with app.run_test(size=SIZE) as pilot:
            await _open_config(pilot)
            assert app.screen.query_one(TabbedContent).active == CONFIG_TAB
            assert app.focused.id == "setting-theme"
            await pilot.press("j", "j")
            assert app.focused.id == "setting-show_getting_started"
            await pilot.press("j")
            assert app.focused.id == "setting-status_format"
            # j types into the text box; down moves on.
            await pilot.press("j", "down")
            assert app.focused.id == "reset-status_format"
            await pilot.press("k", "up")
            assert app.focused.id == "setting-show_getting_started"

    async def test_a_toggle_applies_at_once(self):
        app, recorder = _config_host()
        async with app.run_test(size=SIZE) as pilot:
            await _open_config(pilot)
            await pilot.press("j", "j", "space")
            await pilot.pause()
            assert recorder.calls == [("show_getting_started", False)]
            assert recorder.config.show_getting_started is False

    async def test_a_choice_applies_and_the_screen_keeps_its_place(self):
        app, recorder = _config_host()
        async with app.run_test(size=SIZE) as pilot:
            await _open_config(pilot)
            select = app.screen.query_one("#setting-theme", Select)
            select.value = "monokai"
            await pilot.pause()
            await pilot.pause()
            assert recorder.calls == [("theme", "monokai")]
            screen = cast(HelpScreen, app.screen)
            assert screen.help_theme.name == "monokai"
            assert screen.query_one(TabbedContent).active == CONFIG_TAB
            assert app.focused is not None and app.focused.id == "setting-theme"

    async def test_text_applies_on_enter_and_bad_text_is_refused(self):
        app, recorder = _config_host()
        async with app.run_test(size=SIZE) as pilot:
            await _open_config(pilot)
            box = app.screen.query_one("#setting-status_format", SettingInput)
            box.focus()
            await pilot.pause()
            box.value = "{nope}"
            # h, l and q type here instead of leaving the screen.
            await pilot.press("end")
            await _type(pilot, "hlq")
            await pilot.press("enter")
            await pilot.pause()
            assert recorder.calls == [("status_format", "{nope}hlq")]
            assert recorder.config.status_format == _DEFAULT_STATUS_FORMAT
            assert isinstance(app.screen, HelpScreen)
            # Escape puts the saved value back.
            await pilot.press("escape")
            assert box.value == _DEFAULT_STATUS_FORMAT
            box.value = "{rows} rows"
            await pilot.press("enter")
            await pilot.pause()
            assert recorder.config.status_format == "{rows} rows"
            app.screen.query_one("#reset-status_format", Button).press()
            await pilot.pause()
            assert recorder.config.status_format == _DEFAULT_STATUS_FORMAT
            assert box.value == _DEFAULT_STATUS_FORMAT

    async def test_without_apply_setting_it_only_shows_the_config(self):
        app = _Host(config=NlessConfig())
        async with app.run_test(size=SIZE) as pilot:
            await _open_config(pilot)
            assert not app.screen.query(".setting-control")
            assert isinstance(app.focused, HelpScroll)


class TestApplySetting:
    async def test_changes_from_the_help_screen_are_applied_and_saved(
        self, tmp_path, monkeypatch
    ):
        from nless.app import NlessApp
        from nless.input import StdinLineStream
        from nless.types import CliArgs

        config_file = tmp_path / "config.json"
        monkeypatch.setattr("nless.config.CONFIG_FILE", str(config_file))
        data = tmp_path / "data.csv"
        data.write_text("a,b\n1,2\n3,4\n")
        cli = CliArgs(
            delimiter=None,
            filters=[],
            unique_keys=set(),
            sort_by=None,
            filename=str(data),
        )
        stream = StdinLineStream(cli, file_name=str(data), new_fd=None)
        app = NlessApp(cli_args=cli, starting_stream=stream)
        async with app.run_test(size=SIZE) as pilot:
            threading.Thread(target=stream.run, daemon=True).start()
            await pilot.pause(0.3)
            app.action_help()
            await _open_config(pilot)
            app.screen.query_one("#setting-theme", Select).value = "monokai"
            await pilot.pause()
            await pilot.pause()
            assert app.nless_theme.name == "monokai"
            assert app.apply_setting("status_format", "{oops") is not None
            assert app.apply_setting("status_format", "{rows} rows") is None
            assert app._get_current_buffer()._status_ctx.status_format == (
                "{rows} rows"
            )
        saved = json.loads(config_file.read_text())
        assert saved["theme"] == "monokai"
        assert saved["status_format"] == "{rows} rows"


def test_status_variables_match_what_the_status_bar_fills_in():
    from nless.statusbar import STATUS_VARIABLES, status_format_error

    assert (
        status_format_error(" ".join("{" + v + "}" for v in STATUS_VARIABLES)) is None
    )
    assert status_format_error("[{accent}]x[/{accent}]") is None
    assert status_format_error("{nope}") == "Unknown status variable: {nope}"
    assert status_format_error("[/bold]") is not None
    assert status_format_error("{rows") is not None
    assert status_format_error("") is not None
