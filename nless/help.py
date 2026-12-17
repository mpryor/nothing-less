from __future__ import annotations

import os
import re
from collections.abc import Callable
from typing import Any

from rich.columns import Columns
from rich.markup import escape
from rich.table import Table
from rich.text import Text
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.screen import ModalScreen
from rich.markdown import Markdown as RichMarkdown
from textual.widgets import (
    Button,
    Input,
    OptionList,
    Select,
    Static,
    Switch,
    TabbedContent,
    TabPane,
    Tabs,
)

from nless.config import CONFIG_FILE, NlessConfig
from nless.keymap import get_all_keymaps
from nless.settings import SETTINGS, Setting
from nless.theme import BUILTIN_THEMES, NlessTheme, get_all_themes


def _format_key(key_str: str) -> str:
    """Format a binding key string for display (e.g. 'h,b,B' → 'h / b / B')."""
    return " / ".join(key_str.split(","))


# Categorized keybindings matching the docs structure.
# Each entry is (binding_id | None, default_key_display, description).
# When binding_id is None, the key is static (not remappable).
KEYBINDING_CATEGORIES: list[tuple[str, list[tuple[str | None, str, str]]]] = [
    (
        "Buffers",
        [
            (None, "1-9", "Switch to buffer"),
            ("app.show_tab_next", "L", "Next buffer"),
            ("app.show_tab_previous", "H", "Previous buffer"),
            ("app.close_active_buffer", "q", "Close buffer or quit"),
            ("app.pipe_and_exit", "Q", "Quit (pipe output if piped)"),
            ("app.add_buffer", "N", "New buffer"),
            ("app.rename_buffer", "r", "Rename buffer"),
            ("app.merge_buffers", "M", "Merge with another buffer"),
        ],
    ),
    (
        "Groups",
        [
            ("app.show_group_next", "}", "Next group"),
            ("app.show_group_previous", "{", "Previous group"),
            ("app.rename_group", "R", "Rename group"),
            ("app.open_file", "O", "Open file"),
        ],
    ),
    (
        "Navigation",
        [
            ("table.cursor_left", "h / b / B", "Left"),
            ("table.cursor_right", "l / w", "Right"),
            ("table.cursor_down", "j", "Down"),
            ("table.cursor_up", "k", "Up"),
            ("table.scroll_to_beginning", "0", "First column"),
            ("table.scroll_to_end", "$", "Last column"),
            ("table.scroll_top", "g", "First row"),
            ("table.scroll_bottom", "G", "Last row"),
            ("table.page_up", "ctrl+u", "Page up"),
            ("table.page_down", "ctrl+d", "Page down"),
            ("buffer.jump_columns", "c", "Jump to column"),
        ],
    ),
    (
        "Marks",
        [
            (None, ":mark a-z", "Set mark at current row"),
            (None, "' + a-z", "Jump to mark"),
            (None, "''", "Jump to previous position"),
        ],
    ),
    (
        "Column Visibility",
        [
            ("app.filter_columns", "C", "Show/hide columns"),
            ("app.toggle_arrival", "A", "Toggle arrival timestamps"),
            ("buffer.pin_column", "m", "Pin/unpin column"),
            ("buffer.hide_column", "X", "Hide column"),
            ("buffer.move_column_right", ">", "Move column right"),
            ("buffer.move_column_left", "<", "Move column left"),
        ],
    ),
    (
        "Pivoting",
        [
            ("app.mark_unique", "U", "Mark column as key"),
            (None, "enter", "Drill into pivot"),
        ],
    ),
    (
        "Filtering",
        [
            ("app.filter", "f", "Filter column"),
            ("app.filter_cursor_word", "F", "Filter by cursor word"),
            ("app.exclude_filter", "e", "Exclude from column"),
            ("app.exclude_filter_cursor_word", "E", "Exclude by cursor word"),
            ("app.filter_any", "|", "Filter all columns"),
            ("app.search_to_filter", "&", "Search to filter"),
            ("app.time_window", "@", "Time window / timestamp conversion"),
        ],
    ),
    (
        "Searching & Highlighting",
        [
            ("app.search", "/", "Search"),
            ("buffer.search_cursor_word", "*", "Search cursor word"),
            ("buffer.next_search", "n", "Next match"),
            ("buffer.previous_search", "p", "Previous match"),
            (
                "app.add_highlight",
                "+",
                "Pin search as highlight (clears all if no search)",
            ),
            (
                "app.navigate_highlight",
                "-",
                "Navigate, recolor, or remove pinned highlights",
            ),
        ],
    ),
    (
        "Sorting & Analysis",
        [
            ("buffer.sort", "s", "Sort column"),
            (
                "buffer.aggregations",
                "a",
                "Column aggregations (count, sum, avg, min, max)",
            ),
            (
                "buffer.row_accounting",
                "=",
                "Row accounting (recount the view from its source)",
            ),
            (
                "buffer.view_recipe",
                "V",
                "Recipe (how this view was built, step by step)",
            ),
            ("app.exmode", ":", "Ex mode (s/, sort, filter, w, q, ...)"),
        ],
    ),
    (
        "Output",
        [
            ("app.write_to_file", "W", "Write to file"),
            ("buffer.copy", "y", "Copy cell"),
        ],
    ),
    (
        "Shell Commands",
        [
            ("app.run_command", "!", "Run shell command"),
        ],
    ),
    (
        "Delimiter / File Parsing",
        [
            ("app.delimiter", "D", "Change delimiter"),
            ("app.column_delimiter", "d", "Split column"),
            ("app.detect_log_format", "P", "Auto-detect log format"),
        ],
    ),
    (
        "JSON",
        [
            ("app.json_header", "J", "Extract JSON key"),
        ],
    ),
    (
        "Tail Mode",
        [
            ("buffer.toggle_tail", "t", "Toggle tail mode"),
            ("buffer.reset_highlights", "x", "Reset highlights"),
        ],
    ),
    (
        "Excluded Lines",
        [
            ("buffer.view_unparsed_logs", "~", "View excluded lines"),
        ],
    ),
    (
        "Appearance",
        [
            ("app.select_theme", "T", "Select theme"),
            ("app.select_keymap", "K", "Select keymap"),
        ],
    ),
    (
        "Sessions & Views",
        [
            ("app.session_menu", "S", "Save, load, or delete sessions"),
            ("app.view_menu", "v", "Save, load, or delete views"),
        ],
    ),
    (
        "Help",
        [
            ("app.help", "?", "Show help"),
            ("app.caption", "#", "Show caption overlay"),
        ],
    ),
]


# Ex-mode commands by section: (command, alias, description).
EXMODE_CATEGORIES: list[tuple[str, list[tuple[str, str, str]]]] = [
    (
        "Substitution",
        [
            ("s/pat/rep/", "", "Substitute in current column"),
            ("s/pat/rep/g", "", "Substitute in all columns"),
            ("s/pat/rep/i", "", "Case-insensitive substitute"),
            ("s/pat/rep/gi", "", "All columns, case-insensitive"),
        ],
    ),
    (
        "Filtering & Sorting",
        [
            ("sort <col> [asc|desc]", "", "Sort by column name"),
            ("filter <col> <pat>", "f", "Filter column by pattern"),
            ("exclude <col> <pat>", "e", "Exclude matches from column"),
            (
                "where <condition>",
                "",
                "Filter by expression: latency > 500 && code != 200",
            ),
            (
                "let <name> = <expr>",
                "add-column",
                "Add a computed column: secs = ms / 1000",
            ),
            (
                "agg <fn>(<col>), ...",
                "aggregate",
                "Per-group sum, avg, min, max, distinct",
            ),
            ("bucket <col> <size>", "", "Group into time buckets: bucket time 5m"),
            ("bucket _arrival <size>", "", "The same, by when each row was read"),
            ("clear", "reset", "Reset sort, search, and columns"),
        ],
    ),
    (
        "Columns",
        [
            ("cols <c1|c2|...>", "columns", "Show only named columns"),
            ("cols all", "", "Show all columns"),
        ],
    ),
    (
        "Navigation",
        [
            (":<number>", "", "Jump to line number"),
            (":<number>%", "", "Jump to percentage of file"),
        ],
    ),
    (
        "Files & Buffers",
        [
            ("w [path]", "write", "Write buffer to file (prompts if no path)"),
            ("recipe [path]", "", "Export this view for nless --replay"),
            ("o <path>", "open", "Open file in new group"),
            ("q", "quit", "Close buffer or quit"),
            ("q!", "quit!", "Pipe to stdout and exit"),
        ],
    ),
    (
        "Settings",
        [
            ("set theme <name>", "", "Switch theme"),
            ("set keymap <name>", "", "Switch keymap"),
            ("delim <d>", "delimiter", "Change delimiter"),
        ],
    ),
    (
        "Column Types",
        [
            ("type <col> <type>", "", "Set column type (numeric/date/string/auto)"),
        ],
    ),
    (
        "Other",
        [
            ("help", "", "Show this help screen"),
        ],
    ),
]


def _resolve_key(
    binding_id: str | None,
    default_key: str,
    keymap_bindings: dict[str, str],
) -> str:
    """Return the display key for a help entry, applying keymap overrides."""
    if binding_id is None:
        return default_key
    if binding_id in keymap_bindings:
        return _format_key(keymap_bindings[binding_id])
    return default_key


# Tabs the search box works on, keyed by their TabPane id.
KEYS_TAB = "help-keys"
EXMODE_TAB = "help-exmode"
CONFIG_TAB = "help-config"

# (key or command, alias, description), grouped under a section name.
HelpEntry = tuple[str, str, str]
HelpCategory = tuple[str, list[HelpEntry]]

# Without a search the keybindings keep this split between the two columns.
_LEFT_CATEGORY_COUNT = 5


def _filter_categories(
    categories: list[HelpCategory], query: str
) -> list[HelpCategory]:
    """Entries whose key, alias or description contains *query*, any case.

    Sections left with no entries are dropped.
    """
    q = query.strip().lower()
    if not q:
        return categories
    kept = []
    for name, entries in categories:
        matches = [e for e in entries if any(q in field.lower() for field in e)]
        if matches:
            kept.append((name, matches))
    return kept


def _split_columns(
    categories: list[HelpCategory], searching: bool
) -> tuple[list[HelpCategory], list[HelpCategory]]:
    """Split sections between the two keybinding columns.

    Unfiltered, the layout is fixed.  While searching, results are balanced by
    row count so they don't all land on one side.
    """
    if not searching:
        return categories[:_LEFT_CATEGORY_COUNT], categories[_LEFT_CATEGORY_COUNT:]
    total = sum(len(e) + 2 for _, e in categories)
    rows = 0
    for i, (_, entries) in enumerate(categories):
        if rows and rows + (len(entries) + 2) / 2 > total / 2:
            return categories[:i], categories[i:]
        rows += len(entries) + 2
    return categories, []


def _add_category_rows(
    table: Table, categories: list[HelpCategory], query: str, t: NlessTheme
) -> None:
    """Add a section header and one row per entry, with matches highlighted.

    Rows are plain Text, so a command such as ``w [path]`` is shown as written
    rather than read as markup.
    """
    q = query.strip()
    pattern = re.compile(re.escape(q), re.IGNORECASE) if q else None
    match_style = f"{t.search_match_fg} on {t.search_match_bg}"
    for i, (name, entries) in enumerate(categories):
        table.add_row("", Text(name, style=f"bold {t.accent}"))
        for key, alias, description in entries:
            key_text = Text(key)
            desc_text = Text(description)
            if alias:
                desc_text.append(f" (alias: {alias})", style=t.muted)
            if pattern:
                key_text.highlight_regex(pattern, match_style)
                desc_text.highlight_regex(pattern, match_style)
            table.add_row(key_text, desc_text)
        if i < len(categories) - 1:
            table.add_row("", "")


class HelpScroll(VerticalScroll):
    """VerticalScroll with cursor-movement bindings for the help screen."""

    BINDINGS = [
        Binding("down,j", "scroll_down", "Down", id="table.cursor_down"),
        Binding("up,k", "scroll_up", "Up", id="table.cursor_up"),
        Binding("ctrl+d", "page_down", "Page Down", id="table.page_down"),
        Binding("ctrl+u", "page_up", "Page Up", id="table.page_up"),
        Binding("G", "scroll_end", "Bottom", id="table.scroll_bottom"),
        Binding("g", "scroll_home", "Top", id="table.scroll_top"),
    ]


class HelpSearch(Input):
    """The search box of one help tab.

    Escape clears the search; Enter keeps it.  Either way focus goes back to
    the list, so j/k scroll the results.
    """

    BINDINGS = [Binding("escape", "clear_search", "Clear search", show=False)]

    def action_clear_search(self) -> None:
        self.value = ""
        self.post_message(self.Submitted(self, self.value))


class SettingInput(Input):
    """A text setting.  Enter applies it; Escape puts back the saved value.

    j and k type here, so up and down move to the next or previous setting.
    """

    BINDINGS = [
        Binding("escape", "revert", "Revert", show=False),
        Binding("down", "screen.next_setting", "Next setting", show=False),
        Binding("up", "screen.previous_setting", "Previous setting", show=False),
    ]

    def __init__(self, saved: str, **kwargs) -> None:
        super().__init__(value=saved, **kwargs)
        self.saved = saved

    def action_revert(self) -> None:
        self.value = self.saved


class HelpScreen(ModalScreen):
    """A screen displaying keybindings and config in separate tabs."""

    DEFAULT_CSS = """
    #help-footer {
        dock: bottom;
        height: 1;
        padding: 0 1;
    }
    #help-close {
        dock: right;
        width: 3;
        height: 100%;
        content-align: center top;
        padding-top: 1;
        background: $surface;
    }
    HelpSearch {
        display: none;
        margin: 0 2;
    }
    HelpSearch.-shown {
        display: block;
    }
    .setting {
        height: auto;
        margin: 0 2 1 2;
    }
    .setting-row {
        height: auto;
    }
    .setting-name {
        width: 24;
        padding-top: 1;
    }
    .setting-row Select {
        width: 40;
    }
    .setting-row Input {
        width: 1fr;
    }
    .setting-row Button {
        min-width: 9;
    }
    .setting-desc {
        padding-left: 24;
    }
    """

    BINDINGS = [
        ("q", "close", "Close Help"),
        Binding("l", "next_tab", "Next tab", show=False),
        Binding("h", "previous_tab", "Previous tab", show=False),
        Binding("slash", "search", "Search", show=False),
        Binding("j", "next_setting", "Next setting", show=False),
        Binding("k", "previous_setting", "Previous setting", show=False),
    ]

    def __init__(
        self,
        keymap_name: str = "vim",
        keymap_bindings: dict[str, str] | None = None,
        theme: NlessTheme | None = None,
        config: NlessConfig | None = None,
        release_notes: tuple[str, str] | None = None,
        apply_setting: Callable[[str, Any], str | None] | None = None,
    ) -> None:
        super().__init__()
        self.keymap_name = keymap_name
        self.keymap_bindings = keymap_bindings or {}
        self.help_theme = theme or BUILTIN_THEMES["default"]
        self.config = config
        self.release_notes = release_notes
        # Applies and saves a setting, returning why it was refused.  Without
        # it the Config tab only shows the settings.
        self.apply_setting = apply_setting
        # Each searchable tab keeps its own query.
        self._queries: dict[str, str] = {}

    def on_mount(self) -> None:
        if self.keymap_bindings:
            self.set_keymap(self.keymap_bindings)
        self._focus_active_scroll()

    def on_tabbed_content_tab_activated(self) -> None:
        self._focus_active_scroll()

    def _active_pane(self) -> TabPane:
        tc = self.query_one(TabbedContent)
        return tc.get_pane(tc.active)

    def _focus_active_scroll(self) -> None:
        """Focus the first setting on the Config tab, else the tab's scroll."""
        pane = self._active_pane()
        controls = self._setting_controls() if pane.id == CONFIG_TAB else []
        if controls:
            controls[0].focus()
        else:
            pane.query_one(HelpScroll).focus()

    def check_action(self, action: str, parameters: tuple[object, ...]) -> bool:
        try:
            pane_id = self._active_pane().id
        except Exception:
            return True
        if action in ("next_setting", "previous_setting"):
            return pane_id == CONFIG_TAB
        # Keys meant for an open dropdown or a text box don't leave the tab.
        if action in ("close", "next_tab", "previous_tab"):
            return not isinstance(self.focused, (Input, OptionList))
        return True

    def action_close(self) -> None:
        self.app.pop_screen()

    def action_next_tab(self) -> None:
        self.query_one(Tabs).action_next_tab()

    def action_previous_tab(self) -> None:
        self.query_one(Tabs).action_previous_tab()

    # ── Search ─────────────────────────────────────────────────────

    def action_search(self) -> None:
        """Open the search box of the active tab, if it has one."""
        boxes = self._active_pane().query(HelpSearch)
        if not boxes:
            return
        box = boxes.first()
        box.add_class("-shown")
        box.focus()

    def on_input_changed(self, event: Input.Changed) -> None:
        if not isinstance(event.input, HelpSearch):
            return
        event.stop()
        tab = event.input.id.removesuffix("-search")
        self._queries[tab] = event.value
        self._refresh_tab(tab)

    async def on_input_submitted(self, event: Input.Submitted) -> None:
        if isinstance(event.input, SettingInput):
            event.stop()
            name = (event.input.id or "").removeprefix("setting-")
            await self._change_setting(name, event.value)
            return
        if not isinstance(event.input, HelpSearch):
            return
        event.stop()
        if not event.value.strip():
            event.input.remove_class("-shown")
        self._focus_active_scroll()

    def _refresh_tab(self, tab: str) -> None:
        t = self.help_theme
        if tab == KEYS_TAB:
            self.query_one("#help-keys-body", Static).update(self._build_keys_body(t))
        elif tab == EXMODE_TAB:
            self.query_one("#help-exmode-body", Static).update(
                self._build_exmode_table(t)
            )
        self._active_pane().query_one(HelpScroll).scroll_home(animate=False)

    # ── Settings ───────────────────────────────────────────────────

    def _setting_controls(self) -> list:
        """The Config tab's controls, top to bottom."""
        return list(self.query(".setting-control"))

    def _move_setting(self, step: int) -> None:
        controls = self._setting_controls()
        if not controls:
            return
        if self.focused in controls:
            i = controls.index(self.focused) + step
        else:
            i = 0
        controls[max(0, min(i, len(controls) - 1))].focus()

    def action_next_setting(self) -> None:
        self._move_setting(1)

    def action_previous_setting(self) -> None:
        self._move_setting(-1)

    def _setting_row(self, setting: Setting, t: NlessTheme) -> Vertical:
        assert self.config is not None
        name = setting.name
        saved = getattr(self.config, name)
        control_id = f"setting-{name}"
        controls: list = []
        if setting.kind == "choice":
            choices = setting.choices() if setting.choices else []
            if saved not in choices:
                choices = [saved, *choices]
            controls.append(
                Select(
                    [(c, c) for c in choices],
                    value=saved,
                    allow_blank=False,
                    id=control_id,
                    classes="setting-control",
                )
            )
        elif setting.kind == "toggle":
            controls.append(
                Switch(value=bool(saved), id=control_id, classes="setting-control")
            )
        else:
            controls.append(
                SettingInput(str(saved), id=control_id, classes="setting-control")
            )
            if setting.default is not None:
                controls.append(
                    Button("Reset", id=f"reset-{name}", classes="setting-control")
                )
        return Vertical(
            Horizontal(
                Static(Text(name, style=t.highlight), classes="setting-name"),
                *controls,
                classes="setting-row",
            ),
            Static(Text(setting.description, style=t.muted), classes="setting-desc"),
            classes="setting",
        )

    async def _change_setting(self, name: str, value: Any) -> None:
        """Apply a setting from its control, or put the control back if refused."""
        if self.apply_setting is None or self.config is None:
            return
        saved = getattr(self.config, name)
        if value == saved:
            return
        control = self.query_one(f"#setting-{name}")
        if self.apply_setting(name, value) is not None:
            if isinstance(control, (Select, Switch)):
                control.value = saved
            return
        if isinstance(control, SettingInput):
            control.saved = str(value)
            control.value = str(value)
        if name == "theme":
            self.help_theme = get_all_themes()[value]
            await self._rebuild(f"setting-{name}")
        elif name == "keymap":
            keymap = get_all_keymaps()[value]
            self.keymap_name = keymap.name
            self.keymap_bindings = keymap.bindings
            self.set_keymap(keymap.bindings)
            await self._rebuild(f"setting-{name}")

    async def _rebuild(self, focus_id: str) -> None:
        """Draw the screen again in the new theme or keymap, staying put."""
        active = self.query_one(TabbedContent).active
        await self.recompose()
        self.query_one(TabbedContent).active = active
        self.call_after_refresh(lambda: self.query_one(f"#{focus_id}").focus())

    async def on_select_changed(self, event: Select.Changed) -> None:
        select_id = event.select.id or ""
        if select_id.startswith("setting-"):
            event.stop()
            await self._change_setting(select_id.removeprefix("setting-"), event.value)

    async def on_switch_changed(self, event: Switch.Changed) -> None:
        switch_id = event.switch.id or ""
        if switch_id.startswith("setting-"):
            event.stop()
            await self._change_setting(switch_id.removeprefix("setting-"), event.value)

    async def on_button_pressed(self, event: Button.Pressed) -> None:
        button_id = event.button.id or ""
        if not button_id.startswith("reset-"):
            return
        event.stop()
        name = button_id.removeprefix("reset-")
        default = next(s.default for s in SETTINGS if s.name == name)
        await self._change_setting(name, default)

    # ── Tables ─────────────────────────────────────────────────────

    def _keybinding_categories(self) -> list[HelpCategory]:
        """The keybinding sections, with keys as the active keymap has them."""
        return [
            (
                name,
                [
                    (_resolve_key(bid, key, self.keymap_bindings), "", desc)
                    for bid, key, desc in bindings
                ],
            )
            for name, bindings in KEYBINDING_CATEGORIES
        ]

    def _build_column_table(
        self, categories: list[HelpCategory], query: str, t: NlessTheme
    ) -> Table:
        """Build a Rich Table for one side of the two-column help layout."""
        table = Table(show_header=False, box=None, pad_edge=False, padding=(0, 1))
        table.add_column(justify="right", width=12, style=t.highlight, no_wrap=True)
        table.add_column()
        _add_category_rows(table, categories, query, t)
        return table

    def _build_keys_body(self, t: NlessTheme) -> Columns | Text:
        query = self._queries.get(KEYS_TAB, "")
        categories = _filter_categories(self._keybinding_categories(), query)
        if not categories:
            return Text(f"  No keybindings match {query.strip()!r}", style=t.muted)
        left, right = _split_columns(categories, bool(query.strip()))
        tables = [self._build_column_table(left, query, t)]
        if right:
            tables.append(self._build_column_table(right, query, t))
        return Columns(tables, padding=(0, 3), equal=True)

    def _build_exmode_table(self, t: NlessTheme) -> Table | Text:
        """Build a Rich Table showing ex-mode commands."""
        query = self._queries.get(EXMODE_TAB, "")
        categories = _filter_categories(EXMODE_CATEGORIES, query)
        if not categories:
            return Text(f"  No commands match {query.strip()!r}", style=t.muted)
        table = Table(show_header=False, box=None, pad_edge=False, padding=(0, 1))
        table.add_column(justify="right", width=22, style=t.highlight, no_wrap=True)
        table.add_column()
        _add_category_rows(table, categories, query, t)
        return table

    def _build_config_table(self, t: NlessTheme) -> Table:
        """Build a Rich Table showing current config values."""
        table = Table(show_header=True, box=None, pad_edge=False, padding=(0, 2))
        table.add_column("Setting", style=t.highlight, no_wrap=True)
        table.add_column("Value")
        if self.config:
            table.add_row("theme", self.config.theme)
            table.add_row("keymap", self.config.keymap)
            table.add_row("status_format", escape(self.config.status_format))
            table.add_row(
                "show_getting_started",
                str(self.config.show_getting_started).lower(),
            )
        return table

    def _search_box(self, tab: str, placeholder: str) -> HelpSearch:
        """A tab's search box, holding its query across a rebuild."""
        query = self._queries.get(tab, "")
        box = HelpSearch(value=query, placeholder=placeholder, id=f"{tab}-search")
        if query:
            box.add_class("-shown")
        return box

    def compose(self) -> ComposeResult:
        t = self.help_theme

        keybindings_title = Static(
            f"  [{t.muted}]keymap: {self.keymap_name}[/{t.muted}]"
        )

        with TabbedContent():
            with TabPane("Keybindings", id=KEYS_TAB):
                yield self._search_box(KEYS_TAB, "Search keys and descriptions")
                yield HelpScroll(
                    keybindings_title,
                    Static(self._build_keys_body(t), id="help-keys-body"),
                )
            with TabPane("Ex Mode", id=EXMODE_TAB):
                exmode_title = Static(
                    f"  [{t.muted}]Press : to open ex-mode prompt[/{t.muted}]"
                )
                yield self._search_box(EXMODE_TAB, "Search commands and descriptions")
                yield HelpScroll(
                    exmode_title,
                    Static(self._build_exmode_table(t), id="help-exmode-body"),
                )
            if self.config:
                config_path = os.path.expanduser(CONFIG_FILE)
                with TabPane("Config", id=CONFIG_TAB):
                    if self.apply_setting is None:
                        yield HelpScroll(
                            Static(Text(f"  {config_path}", style=t.muted)),
                            Static(self._build_config_table(t)),
                        )
                    else:
                        note = "changes apply and are saved right away"
                        yield HelpScroll(
                            Static(Text(f"  {config_path} · {note}\n", style=t.muted)),
                            *(self._setting_row(s, t) for s in SETTINGS),
                        )
            if self.release_notes:
                version, notes = self.release_notes
                with TabPane("What's New"):
                    yield HelpScroll(
                        Static(f"  [bold {t.accent}]v{version}[/bold {t.accent}]"),
                        Static(RichMarkdown(notes)),
                    )

        yield Static(
            f"[{t.muted}]q to close · h/l to switch tabs · / to search[/{t.muted}]",
            id="help-footer",
        )
        yield Static(f"[bold {t.accent}] x [/bold {t.accent}]", id="help-close")

    def on_click(self, event) -> None:
        widget, _ = self.app.get_widget_at(event.screen_x, event.screen_y)
        if hasattr(widget, "id") and widget.id == "help-close":
            self.app.pop_screen()
