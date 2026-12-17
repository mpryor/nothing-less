"""Status bar text building, extracted from NlessBuffer."""

from __future__ import annotations

import re
import string
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .theme import NlessTheme
    from .types import Filter

SPINNER_FRAMES = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"

DEFAULT_STATUS_FORMAT = (
    "[{cursor_fg}]{sort}[/{cursor_fg}] [{muted}]|[/{muted}] "
    "[{cursor_fg}]{filter}[/{cursor_fg}] [{muted}]|[/{muted}] "
    "[{cursor_fg}]{search}[/{cursor_fg}] [{muted}]|[/{muted}] "
    "[{cursor_fg}]{position}[/{cursor_fg}] [{muted}]|[/{muted}] "
    "[{cursor_fg}]{delimiter}[/{cursor_fg}] [{muted}]|[/{muted}] "
    "[{cursor_fg}]{unique}[/{cursor_fg}]"
    "[{cursor_fg}]{time_window}[/{cursor_fg}]"
    "[{cursor_fg}]{skipped}[/{cursor_fg}]"
    "[{cursor_fg}]{session}[/{cursor_fg}]"
    "[{cursor_fg}]{pipe}[/{cursor_fg}]"
    "{tailing}{loading} "
    "[{cursor_fg}]{behind}[/{cursor_fg}]"
)


def build_status_text(
    sort_column: str | None,
    sort_reverse: bool,
    filters: list[Filter],
    search_term: re.Pattern | None,
    search_matches_count: int,
    current_match_index: int,
    total_rows: int,
    total_cols: int,
    current_row: int,
    current_col: int,
    is_tailing: bool,
    unique_column_names: set[str],
    loading_reason: str | None,
    flash_message: str | None = None,
    theme: NlessTheme | None = None,
    spinner_frame: int = 0,
    format_str: str | None = None,
    keymap_name: str = "vim",
    theme_name: str = "default",
    time_window: str | None = None,
    time_window_column: str | None = None,
    delimiter: str | None = None,
    skipped_rows: int = 0,
    behind: bool = False,
    buffered_rows: int = 0,
    pipe_output: bool = False,
    pipe_row_count: int = 0,
    session_name: str | None = None,
) -> str:
    """Build the status bar text from buffer/table state."""
    if theme is None:
        from .theme import BUILTIN_THEMES

        theme = BUILTIN_THEMES["default"]

    if format_str is None:
        format_str = DEFAULT_STATUS_FORMAT

    sort_prefix = "[bold]Sort[/bold]"
    filter_prefix = "[bold]Filter[/bold]"
    search_prefix = "[bold]Search[/bold]"

    if sort_column is None:
        sort_text = ""
    else:
        sort_text = f"{sort_prefix}: {sort_column} {'desc' if sort_reverse else 'asc'}"

    if len(filters) == 0:
        filter_text = ""
    else:
        filter_descriptions = []
        for f in filters:
            prefix = "!" if f.exclude else ""
            if f.expr is not None:
                filter_descriptions.append(f"where {f.text}")
            elif f.column is None:
                filter_descriptions.append(f"{prefix}any='{f.text}'")
            else:
                filter_descriptions.append(f"{prefix}{f.column}='{f.text}'")
        filter_text = f"{filter_prefix}: " + ", ".join(filter_descriptions)

    if search_term is not None:
        if loading_reason == "Searching":
            search_text = f"{search_prefix}: '{search_term.pattern}'"
        else:
            search_text = f"{search_prefix}: '{search_term.pattern}' ({current_match_index + 1} / {search_matches_count} matches)"
    else:
        search_text = ""

    row_prefix = "[bold]Row[/bold]"
    col_prefix = "[bold]Col[/bold]"
    position_text = f"{row_prefix}: {current_row}/{total_rows} {col_prefix}: {current_col}/{total_cols}"

    if is_tailing:
        tailing_color = theme.markup("status_tailing", "Tailing (`t` to stop)")
        tailing_text = f"| [bold]{tailing_color}[/bold]"
    else:
        tailing_text = ""

    column_text = ""
    if len(unique_column_names):
        column_names = ",".join(unique_column_names)
        column_text = f"[bold]Unique[/bold]: {column_names} "

    time_window_text = ""
    if time_window:
        if time_window_column:
            time_window_text = (
                f"[bold]Window[/bold]: {time_window} ({time_window_column}) "
            )
        else:
            time_window_text = f"[bold]Window[/bold]: {time_window} "

    delimiter_text = ""
    if delimiter:
        delimiter_text = f"[bold]Delim[/bold]: {delimiter} "

    skipped_text = ""
    if skipped_rows > 0:
        skipped_text = f"[bold]Skipped[/bold]: {skipped_rows:,} "

    session_text = ""
    if session_name:
        session_text = f"[bold]Session[/bold]: {session_name} "

    behind_text = ""
    if behind:
        behind_text = "[yellow]⚠[/yellow] "

    pipe_text = ""
    if pipe_output:
        row_info = f" ({pipe_row_count:,} rows)" if pipe_row_count > 0 else ""
        pipe_text = f"[bold]⇥ Pipe{row_info}[/bold] · Q to send "

    if loading_reason:
        spinner = SPINNER_FRAMES[spinner_frame % len(SPINNER_FRAMES)]
        pending = buffered_rows - total_rows
        if pending > 0:
            loading_label = f"{spinner} {loading_reason} ({pending:,} buffered)"
        else:
            loading_label = f"{spinner} {loading_reason}"
        loading_color = theme.markup("status_loading", loading_label)
        loading_text = f"| [bold]{loading_color}[/bold] "
    elif flash_message:
        flash_color = theme.markup("status_loading", flash_message)
        loading_text = f"| [green]✔[/green] {flash_color} "
    else:
        loading_text = ""

    variables = {
        "sort": sort_text,
        "filter": filter_text,
        "search": search_text,
        "position": position_text,
        "row": str(current_row),
        "rows": str(total_rows),
        "col": str(current_col),
        "cols": str(total_cols),
        "unique": column_text,
        "time_window": time_window_text,
        "delimiter": delimiter_text,
        "skipped": skipped_text,
        "tailing": tailing_text,
        "loading": loading_text,
        "behind": behind_text,
        "pipe": pipe_text,
        "session": session_text,
        "keymap": keymap_name,
        "theme": theme_name,
    }

    # Expose all theme color slots as variables for Rich markup,
    # e.g. [{accent}]text[/{accent}] or [{cursor_bg}]text[/{cursor_bg}]
    for slot_name in theme.__dataclass_fields__:
        if slot_name != "name":
            variables[slot_name] = getattr(theme, slot_name)

    try:
        result = format_str.format(**variables)
    except KeyError:
        # Fall back to default format if user format has unknown variables
        result = DEFAULT_STATUS_FORMAT.format(**variables)

    # Strip empty Rich markup pairs left by empty variables, e.g.
    # "[#ffd866][/#ffd866]" when {sort} is "".
    result = re.sub(r"\[([^\]/]+)\]\s*\[/\1\]", "", result)
    # Normalize runs of whitespace so separator cleanup sees consistent input.
    result = re.sub(r"  +", " ", result)

    # Clean up artifacts from empty variables: collapse repeated separators
    # and strip leading/trailing separators with optional surrounding markup.
    # This handles both plain "|" and markup-wrapped separators like
    # "[#727072]|[/#727072]".
    _sep = r"(?:\[[\w#/]+\])?\|(?:\[[\w#/]+\])?"
    result = re.sub(
        rf"(\s*{_sep}\s*){{2,}}",
        lambda m: " " + re.search(_sep, m.group()).group() + " ",
        result,
    )
    result = re.sub(rf"^\s*{_sep}\s*", "", result)
    result = re.sub(rf"\s*{_sep}\s*$", "", result)
    return result.strip()


# The {variables} a status format may use besides the theme's color slots.
STATUS_VARIABLES = frozenset(
    {
        "sort",
        "filter",
        "search",
        "position",
        "row",
        "rows",
        "col",
        "cols",
        "unique",
        "time_window",
        "delimiter",
        "skipped",
        "tailing",
        "loading",
        "behind",
        "pipe",
        "session",
        "keymap",
        "theme",
    }
)


def status_format_error(format_str: str) -> str | None:
    """Why *format_str* can't be used as a status format, or None if it can.

    At render time a bad format falls back to the default without a word, so
    this is the place to tell the user.
    """
    from rich.errors import MarkupError
    from rich.text import Text

    from .theme import NlessTheme

    if not isinstance(format_str, str) or not format_str.strip():
        return "The status format can't be empty"
    try:
        fields = [
            f for _, f, _, _ in string.Formatter().parse(format_str) if f is not None
        ]
    except ValueError as e:
        return f"Invalid status format: {e}"
    allowed = STATUS_VARIABLES | (set(NlessTheme.__dataclass_fields__) - {"name"})
    unknown = sorted({f for f in fields if f not in allowed})
    if unknown:
        return "Unknown status variable: " + ", ".join("{" + f + "}" for f in unknown)
    text = build_status_text(
        sort_column=None,
        sort_reverse=False,
        filters=[],
        search_term=None,
        search_matches_count=0,
        current_match_index=0,
        total_rows=0,
        total_cols=0,
        current_row=0,
        current_col=0,
        is_tailing=False,
        unique_column_names=set(),
        loading_reason=None,
        format_str=format_str,
    )
    try:
        Text.from_markup(text)
    except MarkupError as e:
        return f"Invalid markup in status format: {e}"
    return None
