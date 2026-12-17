"""The settings the help screen's Config tab can change.

Each entry says how to edit a field of :class:`~nless.config.NlessConfig`;
``NlessApp.apply_setting`` checks a new value against it, applies it and
saves it.  To make another setting editable, add one entry here.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal

from nless.config import _DEFAULT_STATUS_FORMAT
from nless.keymap import get_all_keymaps
from nless.statusbar import status_format_error
from nless.theme import get_all_themes


@dataclass(frozen=True)
class Setting:
    name: str
    """The NlessConfig field."""
    description: str
    kind: Literal["choice", "toggle", "text"]
    choices: Callable[[], list[str]] | None = None
    """For a choice: the values allowed, read when needed."""
    validate: Callable[[Any], str | None] | None = None
    """Returns why a value is refused, or None to accept it."""
    default: Any = None
    """For text: what Reset puts back."""


SETTINGS: tuple[Setting, ...] = (
    Setting(
        "theme",
        "Colors for the table, status bar and help",
        "choice",
        choices=lambda: sorted(get_all_themes()),
    ),
    Setting(
        "keymap",
        "Keybinding preset",
        "choice",
        choices=lambda: sorted(get_all_keymaps()),
    ),
    Setting(
        "show_getting_started",
        "Show the getting-started screen at launch",
        "toggle",
    ),
    Setting(
        "status_format",
        "Status bar layout: Rich markup with {variables}. Enter applies.",
        "text",
        validate=status_format_error,
        default=_DEFAULT_STATUS_FORMAT,
    ),
)

SETTINGS_BY_NAME: dict[str, Setting] = {s.name: s for s in SETTINGS}


def setting_error(name: str, value: Any) -> str | None:
    """Why *value* can't be used for the setting *name*, or None if it can."""
    setting = SETTINGS_BY_NAME.get(name)
    if setting is None:
        return f"Unknown setting: {name}"
    if setting.kind == "toggle" and not isinstance(value, bool):
        return f"{name} must be true or false"
    if setting.choices is not None and value not in setting.choices():
        return f"Unknown {name}: {value}"
    if setting.validate is not None:
        return setting.validate(value)
    return None
