"""Time windows: the start of the window a timestamp falls in.

``bucket_start("2026-03-09T14:07:31+02:00", 300)`` is
``"2026-03-09 14:05:00+02:00"``.  Grouping by that text groups rows into
five-minute windows.

The result depends on the cell and the window alone.  It never looks at the
machine's time zone or at today's date, so the same file gives the same
windows wherever and whenever it is read:

- the clock time written in the cell is what is rounded down, and a UTC
  offset written in the cell is kept as it is;
- a Unix time has no clock time of its own and is read as UTC;
- a syslog time has no year, and its window has none either.

A window must divide a day evenly, so windows start at midnight and a
timestamp's window does not depend on the date.
"""

from __future__ import annotations

import re
from datetime import datetime, timezone

DAY = 86400
_UNITS = {"d": DAY, "h": 3600, "m": 60, "s": 1}
_WINDOW_RE = re.compile(r"(\d+)\s*([dhms])", re.IGNORECASE)
_WINDOW_FULL_RE = re.compile(r"(?:\s*\d+\s*[dhms])+\s*", re.IGNORECASE)

_MONTHS = {
    name: number
    for number, name in enumerate(
        (
            "jan",
            "feb",
            "mar",
            "apr",
            "may",
            "jun",
            "jul",
            "aug",
            "sep",
            "oct",
            "nov",
            "dec",
        ),
        1,
    )
}
_MONTH_NAMES = {number: name.capitalize() for name, number in _MONTHS.items()}
_UTC = timezone.utc
_DAYS_IN_MONTH = (0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)

_EPOCH_RE = re.compile(r"(\d{10})(?:\.\d+)?|(\d{10})\d{3}")
# 2026/03/09 14:07:31
_SLASHED_RE = re.compile(
    r"(\d{4})/(\d{2})/(\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:[.,]\d+)?"
)
# 09/Mar/2026:14:07:31 +0200
_CLF_RE = re.compile(
    r"(\d{2})/([A-Za-z]{3})/(\d{4}):(\d{2}):(\d{2}):(\d{2})(?: ([+-])(\d{2}):?(\d{2}))?"
)
# Mar  9 14:07:31
_SYSLOG_RE = re.compile(r"([A-Za-z]{3}) +(\d{1,2}) (\d{2}):(\d{2}):(\d{2})(?:[.,]\d+)?")


class WindowError(ValueError):
    """A window size that cannot be used."""


def parse_window(text: str) -> int:
    """A window such as ``30s``, ``5m``, ``1h`` or ``1h30m`` as seconds.

    Raises WindowError when it is not a size, or does not divide a day.
    """
    text = text.strip()
    if not _WINDOW_FULL_RE.fullmatch(text):
        raise WindowError(
            f"'{text}' is not a bucket size: write a number and a unit, "
            "such as 30s, 5m, 1h or 1d"
        )
    seconds = sum(
        int(amount) * _UNITS[unit.lower()] for amount, unit in _WINDOW_RE.findall(text)
    )
    if seconds < 1:
        raise WindowError("a bucket must be at least 1s long")
    if seconds > DAY or DAY % seconds:
        raise WindowError(
            f"a size of {format_window(seconds)} does not divide a day evenly, "
            "so buckets would not start at midnight: use a size such as "
            "1s, 10s, 1m, 5m, 15m, 1h, 6h or 1d"
        )
    return seconds


def format_window(seconds: int) -> str:
    """Seconds as a window size: 300 is ``5m``, 5400 is ``1h30m``."""
    parts = []
    for unit, size in _UNITS.items():
        amount, seconds = divmod(seconds, size)
        if amount:
            parts.append(f"{amount}{unit}")
    return "".join(parts) or "0s"


def _floor(hour: int, minute: int, second: int, window: int) -> str | None:
    if hour > 23 or minute > 59 or second > 59:
        return None
    start = (hour * 3600 + minute * 60 + second) // window * window
    return f"{start // 3600:02d}:{start % 3600 // 60:02d}:{start % 60:02d}"


def _offset(sign: str, hours: str, minutes: str) -> str | None:
    if int(hours) > 23 or int(minutes) > 59:
        return None
    if int(hours) == 0 and int(minutes) == 0:
        return "Z"
    return f"{sign}{hours}:{minutes}"


def _dated(dt: datetime, window: int) -> str:
    clock = _floor(dt.hour, dt.minute, dt.second, window)
    text = f"{dt.year:04d}-{dt.month:02d}-{dt.day:02d} {clock}"
    offset = dt.utcoffset()
    if offset is None:
        return text
    total = int(offset.total_seconds())
    if total == 0:
        return text + "Z"
    sign = "-" if total < 0 else "+"
    total = abs(total)
    text += f"{sign}{total // 3600:02d}:{total % 3600 // 60:02d}"
    if total % 60:
        text += f":{total % 60:02d}"
    return text


def bucket_start(cell: str, window: int) -> str | None:
    """The start of the *window*-second window the timestamp in *cell* is in.

    None when the cell does not hold a timestamp nless can place.
    """
    cell = cell.strip()
    if not cell:
        return None

    if cell[0].isdigit():
        m = _EPOCH_RE.fullmatch(cell)
        if m is not None:
            seconds = int(m.group(1) or m.group(2))
            start = seconds // window * window
            return _dated(datetime.fromtimestamp(start, _UTC), window)
        try:
            return _dated(datetime.fromisoformat(cell), window)
        except ValueError:
            pass
        m = _SLASHED_RE.fullmatch(cell)
        if m is not None:
            year, month, day, hour, minute, second = map(int, m.groups())
            try:
                return _dated(datetime(year, month, day, hour, minute, second), window)
            except ValueError:
                return None
        m = _CLF_RE.fullmatch(cell)
        if m is not None:
            month = _MONTHS.get(m.group(2).lower())
            if month is None:
                return None
            day, year = int(m.group(1)), int(m.group(3))
            try:
                datetime(year, month, day)
            except ValueError:
                return None
            clock = _floor(int(m.group(4)), int(m.group(5)), int(m.group(6)), window)
            if clock is None:
                return None
            text = f"{year:04d}-{month:02d}-{day:02d} {clock}"
            if m.group(7) is None:
                return text
            offset = _offset(m.group(7), m.group(8), m.group(9))
            return None if offset is None else text + offset
        return None

    m = _SYSLOG_RE.fullmatch(cell)
    if m is not None:
        month = _MONTHS.get(m.group(1).lower())
        day = int(m.group(2))
        if month is None or not 1 <= day <= _DAYS_IN_MONTH[month]:
            return None
        clock = _floor(int(m.group(3)), int(m.group(4)), int(m.group(5)), window)
        if clock is None:
            return None
        return f"{_MONTH_NAMES[month]} {day:02d} {clock}"
    return None
