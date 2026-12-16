"""Pure data-processing helpers extracted from NlessBuffer.

All functions here are stateless — they take explicit parameters
rather than reading from ``self``.
"""

from __future__ import annotations

import bisect
import re
from collections.abc import Iterable, Sequence
from datetime import datetime, timezone
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Callable

from .cellstyle import Span, with_spans

if TYPE_CHECKING:
    from .types import ColumnType, Filter, Highlight

# Type aliases for callbacks passed from NlessBuffer
ColLookupFn = Callable[[str, bool], int | None]
# Plain decimal notation, or digits in groups of three: 1200, 1e3, 1,200.50.
# A leading zero (0,123) is not how thousands are written, so that is text.
_NUMERIC_RE = re.compile(
    r"^[+-]?(?:(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?"
    r"|[1-9][0-9]{0,2}(?:,[0-9]{3})+(?:\.[0-9]+)?)$"
)
_NATURAL_SORT_RE = re.compile(r"(\d+)")


def _looks_numeric(value: str) -> bool:
    """Fast check whether a string looks like a number, avoiding exceptions."""
    if not value:
        return False
    # Fast path: check first char to reject obvious non-numbers
    c = value[0]
    if c not in "0123456789+-.":
        return False
    return _NUMERIC_RE.match(value) is not None


def to_decimal(value: str) -> Decimal:
    """The exact value of a cell that :func:`_looks_numeric` accepts."""
    return Decimal(value.replace(",", ""))


def match_column_name(name: str, names: list[str]) -> str | None:
    """The column of *names* that a name given on the command line means.

    The exact name if there is one, otherwise the only one that differs just
    in upper and lower case.  None if there is none, or more than one.
    """
    if name in names:
        return name
    matches = [n for n in names if n.lower() == name.lower()]
    return matches[0] if len(matches) == 1 else None


def natural_sort_key(value: str) -> tuple:
    """Split a string into (text, int, text, int, ...) for natural ordering."""
    parts = _NATURAL_SORT_RE.split(value.lower())
    return tuple(int(p) if i % 2 else p for i, p in enumerate(parts))


def coerce_to_numeric(value: Any) -> int | float | str:
    """Try to coerce *value* to a numeric type."""
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        if not value:
            return value
        c = value[0]
        if c not in "0123456789+-.":
            return value
    try:
        return float(value)
    except (ValueError, TypeError):
        pass
    return value


_DATETIME_FORMATS = [
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M:%S,%f",  # Python logging (comma millis)
    "%Y-%m-%d %H:%M:%S.%f",  # Python/Java (dot micros)
    "%d/%b/%Y:%H:%M:%S %z",  # Apache CLF
    "%b %d %H:%M:%S",  # Syslog BSD (no year)
    "%Y/%m/%d %H:%M:%S",  # Go/NGINX
    "%m/%d/%Y",
    "%d/%m/%Y",
    "%Y/%m/%d",
    "%b %d, %Y",
]

_EPOCH_RE = re.compile(r"^\d{10,13}(?:\.\d+)?$")


def _try_parse_datetime(value: str) -> datetime | None:
    """Try to parse a datetime string. Returns datetime or None."""
    stripped = value.strip()
    if not stripped:
        return None
    # Epoch seconds (10 digits) or milliseconds (13 digits)
    if _EPOCH_RE.match(stripped):
        try:
            f = float(stripped)
            if 1e9 <= f < 1e10:
                return datetime.fromtimestamp(f)
            if 1e12 <= f < 1e13:
                return datetime.fromtimestamp(f / 1000)
        except (ValueError, OSError):
            pass
    try:
        return datetime.fromisoformat(stripped)
    except (ValueError, TypeError):
        pass
    for fmt in _DATETIME_FORMATS:
        try:
            dt = datetime.strptime(stripped, fmt)
            # Syslog BSD format has no year — patch with current year
            if fmt == "%b %d %H:%M:%S" and dt.year == 1900:
                dt = dt.replace(year=datetime.now().year)
            return dt
        except (ValueError, TypeError):
            continue
    return None


def _detect_datetime_format(values: list[str], threshold: float = 0.7) -> str | None:
    """Detect the dominant datetime format in a sample of values.

    Returns:
        None if fromisoformat handles >threshold (fast path, no hint needed),
        "epoch" if epoch timestamps dominate,
        a strptime format string if one format dominates,
        None if nothing matches.
    """
    non_empty = [v.strip() for v in values if v.strip()][:100]
    if len(non_empty) < 3:
        return None

    n = len(non_empty)

    # Check fromisoformat first — it's fast enough to not need a hint
    iso_count = 0
    for v in non_empty:
        try:
            datetime.fromisoformat(v)
            iso_count += 1
        except (ValueError, TypeError):
            pass
    if iso_count / n >= threshold:
        return None  # no hint needed

    # Check epoch
    epoch_count = sum(1 for v in non_empty if _EPOCH_RE.match(v))
    if epoch_count / n >= threshold:
        return "epoch"

    # Try each strptime format
    for fmt in _DATETIME_FORMATS:
        match_count = 0
        for v in non_empty:
            try:
                datetime.strptime(v, fmt)
                match_count += 1
            except (ValueError, TypeError):
                pass
        if match_count / n >= threshold:
            return fmt

    return None


def _format_relative_time(dt: datetime) -> str:
    """Format a datetime as a relative time string like '2m ago'."""
    now = datetime.now(dt.tzinfo) if dt.tzinfo else datetime.now()
    delta = now - dt
    secs = delta.total_seconds()
    if secs < 0:
        return "in the future"
    if secs < 60:
        return f"{int(secs)}s ago"
    if secs < 3600:
        return f"{int(secs // 60)}m ago"
    if secs < 86400:
        h = int(secs // 3600)
        m = int((secs % 3600) // 60)
        return f"{h}h{m}m ago" if m else f"{h}h ago"
    if secs < 86400 * 365:
        d = int(secs // 86400)
        return f"{d}d ago"
    y = int(secs // (86400 * 365))
    return f"{y}y ago"


def _resolve_tz(name: str):
    """Resolve a timezone name to a ZoneInfo, or None if invalid."""
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

    if not name:
        return None
    # Support common abbreviations
    _ALIASES = {
        "EST": "America/New_York",
        "PST": "America/Los_Angeles",
        "CST": "America/Chicago",
        "MST": "America/Denver",
    }
    name = _ALIASES.get(name.upper(), name)
    try:
        return ZoneInfo(name)
    except (KeyError, ZoneInfoNotFoundError):
        return None


def parse_tz_and_format(target_fmt: str) -> tuple[str | None, str | None, str]:
    """Parse optional timezone spec from a format string.

    If the first token contains '>', it's treated as a timezone spec:
        'UTC>US/Eastern %H:%M:%S' → ('UTC', 'US/Eastern', '%H:%M:%S')
        '>UTC epoch'              → (None, 'UTC', 'epoch')
        'UTC> iso'                → ('UTC', None, 'iso')
        '%H:%M:%S'               → (None, None, '%H:%M:%S')
    """
    parts = target_fmt.strip().split(None, 1)
    if len(parts) >= 2 and ">" in parts[0]:
        src, dst = parts[0].split(">", 1)
        return (src or None, dst or None, parts[1])
    return (None, None, target_fmt)


def format_datetime_value(
    value: str,
    source_fmt_hint: str | None,
    target_fmt: str,
) -> str:
    """Convert a datetime string from its source format to a target format.

    Target format may include an optional timezone spec prefix:
        "UTC>US/Eastern %H:%M:%S" — source=UTC, target=Eastern
        ">UTC epoch"              — source=local, target=UTC
        "epoch"                   — no timezone conversion

    Built-in target formats:
        - "epoch": epoch seconds
        - "epoch_ms": epoch milliseconds
        - "iso": ISO 8601
        - "relative": relative time like "2m ago"
        - Any strftime pattern (e.g. "%Y-%m-%d %H:%M:%S")

    Returns the original value if parsing fails.
    """
    stripped = value.strip()
    if not stripped:
        return value

    # Parse timezone spec from target format
    src_tz_name, dst_tz_name, fmt = parse_tz_and_format(target_fmt)
    src_tz = _resolve_tz(src_tz_name) if src_tz_name else None
    dst_tz = _resolve_tz(dst_tz_name) if dst_tz_name else None

    # Parse source value to datetime
    dt = None
    if source_fmt_hint == "epoch":
        if _EPOCH_RE.match(stripped):
            try:
                f = float(stripped)
                if 1e9 <= f < 1e10:
                    dt = datetime.fromtimestamp(f)
                elif 1e12 <= f < 1e13:
                    dt = datetime.fromtimestamp(f / 1000)
            except (ValueError, OSError):
                pass
    elif source_fmt_hint is not None:
        try:
            dt = datetime.strptime(stripped, source_fmt_hint)
            if source_fmt_hint == "%b %d %H:%M:%S" and dt.year == 1900:
                dt = dt.replace(year=datetime.now().year)
        except (ValueError, TypeError):
            pass

    if dt is None:
        dt = _try_parse_datetime(stripped)
    if dt is None:
        return value

    # Apply timezone conversions
    if src_tz and dt.tzinfo is None:
        dt = dt.replace(tzinfo=src_tz)
    if dst_tz:
        dt = dt.astimezone(dst_tz)

    # Format to target
    try:
        if fmt == "epoch":
            return str(int(dt.timestamp()))
        if fmt == "epoch_ms":
            return str(int(dt.timestamp() * 1000))
        if fmt == "iso":
            return dt.isoformat()
        if fmt == "relative":
            return _format_relative_time(dt)
        return dt.strftime(fmt)
    except (ValueError, OSError):
        return value


def _looks_like_epoch(value: str) -> bool:
    """Check if a numeric string is in the epoch timestamp range."""
    if not _EPOCH_RE.match(value.strip()):
        return False
    try:
        f = float(value)
        return (1e9 <= f < 1e10) or (1e12 <= f < 1e13)
    except (ValueError, TypeError):
        return False


def infer_column_type(values: list[str], threshold: float = 0.8) -> ColumnType:
    """Infer the column type from a sample of values.

    Samples up to 100 non-empty values. Returns NUMERIC if >=threshold are
    numeric, DATETIME if >=threshold parse as dates, otherwise STRING.
    Epoch timestamps (10/13-digit numbers) are classified as DATETIME.
    """
    from .types import ColumnType

    non_empty = [v for v in values if v.strip()][:100]
    if len(non_empty) < 3:
        return ColumnType.STRING

    numeric_count = sum(1 for v in non_empty if _looks_numeric(v))
    if numeric_count / len(non_empty) >= threshold:
        # Check if these are actually epoch timestamps
        epoch_count = sum(1 for v in non_empty if _looks_like_epoch(v))
        if epoch_count / len(non_empty) >= threshold:
            return ColumnType.DATETIME
        return ColumnType.NUMERIC

    datetime_count = sum(1 for v in non_empty if _try_parse_datetime(v) is not None)
    if datetime_count / len(non_empty) >= threshold:
        return ColumnType.DATETIME

    return ColumnType.STRING


def coerce_datetime_sort_key(value: str, fmt_hint: str | None = None) -> float | str:
    """Coerce a datetime string to epoch float for sorting.

    If fmt_hint is provided, tries that strptime format first.
    Falls back to fromisoformat then other formats. Returns original
    string on failure.
    """
    if not value or not value.strip():
        return value
    stripped = value.strip()
    if fmt_hint == "epoch":
        if _EPOCH_RE.match(stripped):
            try:
                f = float(stripped)
                if 1e9 <= f < 1e10:
                    return f
                if 1e12 <= f < 1e13:
                    return f / 1000
            except (ValueError, OSError):
                pass
    elif fmt_hint is not None:
        try:
            dt = datetime.strptime(stripped, fmt_hint)
            if fmt_hint == "%b %d %H:%M:%S" and dt.year == 1900:
                dt = dt.replace(year=datetime.now().year)
            return dt.timestamp()
        except (ValueError, TypeError):
            pass
    # Epoch detection (when no hint or hint failed)
    if _EPOCH_RE.match(stripped):
        try:
            f = float(stripped)
            if 1e9 <= f < 1e10:
                return f
            if 1e12 <= f < 1e13:
                return f / 1000
        except (ValueError, OSError):
            pass
    try:
        return datetime.fromisoformat(stripped).timestamp()
    except (ValueError, TypeError):
        pass
    for fmt in _DATETIME_FORMATS:
        try:
            dt = datetime.strptime(stripped, fmt)
            if fmt == "%b %d %H:%M:%S" and dt.year == 1900:
                dt = dt.replace(year=datetime.now().year)
            return dt.timestamp()
        except (ValueError, TypeError):
            continue
    return value


class _TextKey(str):
    """Sort key for text in a numeric or date column: after every number."""

    __slots__ = ()

    def __lt__(self, other: object) -> bool:
        return type(other) is _TextKey and str.__lt__(self, other)

    def __gt__(self, other: object) -> bool:
        return type(other) is not _TextKey or str.__gt__(self, other)

    __hash__ = str.__hash__


class _BlankKey(str):
    """Sort key for an empty cell: before everything else."""

    __slots__ = ()

    def __lt__(self, other: object) -> bool:
        return type(other) is not _BlankKey

    def __gt__(self, other: object) -> bool:
        return False

    __hash__ = str.__hash__


_BLANK_KEY = _BlankKey("")


def coerce_sort_key(
    value: str,
    column_type: ColumnType | None = None,
    fmt_hint: str | None = None,
) -> int | float | str | tuple:
    """Coerce a string to a sort key based on column type.

    Keys for one column always compare with each other, whatever the column
    holds.  A text column sorts naturally (``file2`` before ``file10``,
    ignoring case).  A numeric or date column sorts empty cells first, then
    numbers or dates by value, then any other text, which is the order SQLite
    gives NULL, numbers and text.  Without this a single empty cell made the
    whole column impossible to compare, and it was sorted as plain text.
    """
    if column_type is not None:
        from .types import ColumnType as CT

        if column_type == CT.STRING:
            return natural_sort_key(value)
        if column_type == CT.DATETIME:
            if not value:
                return _BLANK_KEY
            result = coerce_datetime_sort_key(value, fmt_hint)
            if isinstance(result, float):
                return result
            return _TextKey(value)
    # Default/NUMERIC
    if not value:
        return _BLANK_KEY
    if value[0] in "0123456789+-.":
        if "," in value and _NUMERIC_RE.match(value):
            value = value.replace(",", "")
        try:
            number = int(value)
        except ValueError:
            # float() also reads "-inf", "+nan" and "1_0.5"; a NaN key would
            # leave the sort order undefined.
            if _NUMERIC_RE.match(value):
                try:
                    return float(value)
                except ValueError:
                    pass
        else:
            # int() also reads "1_000" and "5 ", which are not numbers to the
            # rest of nless (see _looks_numeric).
            if "_" not in value and not value[-1].isspace():
                return number
    return _TextKey(value)


def build_composite_key(
    cells: list[str],
    unique_column_names: set[str],
    col_lookup_fn: ColLookupFn,
    render_position: bool = False,
) -> tuple[str, ...]:
    """The group a row belongs to: its cells in the unique columns.

    A tuple, not the cells joined into one string: joined, the pairs
    ``("a,b", "c")`` and ``("a", "b,c")`` would be one group.
    """
    parts = []
    for col_name in unique_column_names:
        col_idx = col_lookup_fn(col_name, render_position)
        if col_idx is None:
            continue
        parts.append(cells[col_idx])
    return tuple(parts)


def sorted_tie_range(
    cells: list[str],
    sort_keys: list,
    sort_column: str | None,
    sort_reverse: bool,
    col_lookup_fn: ColLookupFn,
    num_displayed_rows: int = 0,
    column_type: ColumnType | None = None,
    fmt_hint: str | None = None,
) -> tuple[int, int]:
    """Display positions [start, end) of the rows this row's sort key ties with.

    With no sort every row ties, so the range is the whole table.
    """
    if sort_column is None:
        return 0, num_displayed_rows

    data_sort_col_idx = col_lookup_fn(sort_column, False)

    raw_key = str(cells[data_sort_col_idx])
    sort_key = coerce_sort_key(raw_key, column_type, fmt_hint)

    lo = bisect.bisect_left(sort_keys, sort_key)
    hi = bisect.bisect_right(sort_keys, sort_key)
    if sort_reverse:
        return len(sort_keys) - hi, len(sort_keys) - lo
    return lo, hi


def find_sorted_insert_index(
    cells: list[str],
    sort_keys: list,
    sort_column: str | None,
    sort_reverse: bool,
    col_lookup_fn: ColLookupFn,
    num_displayed_rows: int = 0,
    column_type: ColumnType | None = None,
    fmt_hint: str | None = None,
) -> int:
    """Find the insertion index for a row based on current sort state.

    A row goes after the rows it ties with, ascending or descending.  That is
    where a full sort leaves it (the sort is stable, so ties stay in arrival
    order), which keeps a table built row by row identical to one built in a
    single pass.
    """
    return sorted_tie_range(
        cells,
        sort_keys,
        sort_column,
        sort_reverse,
        col_lookup_fn,
        num_displayed_rows,
        column_type,
        fmt_hint,
    )[1]


def update_dedup_indices_after_removal(
    dedup_key_to_row_idx: dict[tuple[str, ...], int], old_index: int
) -> None:
    """Shift dedup index entries down after a row removal."""
    for k, idx in dedup_key_to_row_idx.items():
        if idx > old_index:
            dedup_key_to_row_idx[k] = idx - 1


def update_dedup_indices_after_insertion(
    dedup_key_to_row_idx: dict[tuple[str, ...], int],
    dedup_key: tuple[str, ...],
    new_index: int,
) -> None:
    """Shift dedup index entries up after a row insertion, then record the new key."""
    for k, idx in dedup_key_to_row_idx.items():
        if idx >= new_index:
            dedup_key_to_row_idx[k] = idx + 1
    dedup_key_to_row_idx[dedup_key] = new_index


def update_sort_keys_for_line(
    data_cells: list[str],
    old_row: list[str] | None,
    sort_column: str | None,
    sort_keys: list,
    col_lookup_fn: ColLookupFn,
    column_type: ColumnType | None = None,
    fmt_hint: str | None = None,
) -> None:
    """Update the incremental sort keys list after insertion/removal.

    Args:
        data_cells: The new row cells in data-position order.
        old_row: The old display row (render-position order) being replaced, or None.
        sort_column: Current sort column name, or None.
        sort_keys: The maintained list of sort keys (ascending).
        col_lookup_fn: Function(col_name, render_position) → index.
        column_type: The detected type of the sort column, if known.
        fmt_hint: Cached datetime format hint for the sort column.
    """
    if sort_column is None:
        return
    data_sort_col_idx = col_lookup_fn(sort_column, False)
    if data_sort_col_idx is None:
        return

    # Remove old sort key by value lookup
    if old_row is not None:
        render_sort_col_idx = col_lookup_fn(sort_column, True)
        if render_sort_col_idx is not None and render_sort_col_idx < len(old_row):
            old_raw = str(old_row[render_sort_col_idx])
            old_key = coerce_sort_key(old_raw, column_type, fmt_hint)
            ki = bisect.bisect_left(sort_keys, old_key)
            if ki < len(sort_keys) and sort_keys[ki] == old_key:
                sort_keys.pop(ki)

    # Insert new sort key from data-position cells
    new_raw = str(data_cells[data_sort_col_idx])
    bisect.insort_left(sort_keys, coerce_sort_key(new_raw, column_type, fmt_hint))


def highlight_search_matches(
    rows: list[list[str]],
    search_term: re.Pattern | None,
    fixed_columns: int,
    row_offset: int = 0,
    search_match_style: str = "reverse",
) -> tuple[list[list[str]], list[tuple[int, int]]]:
    """Apply search highlighting to rows.

    Returns (highlighted_rows, new_matches) where each match is a
    ``(row, col)`` tuple.  A highlighted cell keeps its text and carries the
    matched ranges beside it (see :mod:`nless.cellstyle`).
    """
    if not search_term:
        return rows, []
    result = []
    new_matches: list[tuple[int, int]] = []
    for i, cells in enumerate(rows):
        highlighted_cells = []
        for col_idx, cell in enumerate(cells):
            if col_idx >= fixed_columns and search_term.search(cell):
                cell = with_spans(
                    cell, _match_spans(search_term, cell, search_match_style)
                )
                new_matches.append((row_offset + i, col_idx))
            highlighted_cells.append(cell)
        result.append(highlighted_cells)
    return result, new_matches


def _highlighted_cells(
    row: list[str], highlight: Highlight, column_names: Sequence[str], first: int = 0
) -> list[int]:
    """Indexes of the cells of *row* that *highlight* matches.

    A highlight on one column looks only there, and matches nothing while
    that column is not shown.  Otherwise cells from *first* on are tried.
    """
    if highlight.column is not None:
        if highlight.column not in column_names:
            return []
        candidates = [column_names.index(highlight.column)]
    else:
        candidates = range(first, len(row))
    return [i for i in candidates if i < len(row) and highlight.pattern.search(row[i])]


def count_highlighted_rows(
    rows: Iterable[list[str]], highlight: Highlight, column_names: Sequence[str]
) -> int:
    """How many of *rows* a highlight matches."""
    return sum(1 for row in rows if _highlighted_cells(row, highlight, column_names))


def highlight_regex_patterns(
    rows: list[list[str]],
    highlights: list[Highlight],
    fixed_columns: int,
    column_names: Sequence[str] = (),
) -> list[list[str]]:
    """Apply multiple regex highlights with distinct colors.

    Every pattern is matched against the cell's own text, so one highlight
    never changes what another matches.  Whole-row colors go underneath, so a
    match inside a colored row keeps its own color.  *column_names* are the
    columns of *rows*, for highlights that look in one of them.
    """
    if not highlights:
        return rows
    ordered = sorted(highlights, key=lambda h: not h.whole_row)
    result = []
    for cells in rows:
        highlighted_cells = list(cells)
        for h in ordered:
            if h.whole_row:
                if _highlighted_cells(cells, h, column_names):
                    highlighted_cells = [
                        with_spans(cell, [(0, len(cell), h.color)] if cell else ())
                        for cell in highlighted_cells
                    ]
                continue
            for i in _highlighted_cells(cells, h, column_names, fixed_columns):
                highlighted_cells[i] = with_spans(
                    highlighted_cells[i], _match_spans(h.pattern, cells[i], h.color)
                )
        result.append(highlighted_cells)
    return result


def _match_spans(pattern: re.Pattern, text: str, style: str) -> list[Span]:
    """The non-empty matches of *pattern* in *text*, as styled ranges."""
    return [
        (m.start(), m.end(), style)
        for m in pattern.finditer(text)
        if m.end() > m.start()
    ]


_arrival_format_cache: dict[int, str] = {}


def format_arrival(ts: float) -> str:
    """The ``_arrival`` cell for an epoch time: ISO 8601, in UTC."""
    sec = int(ts)
    base = _arrival_format_cache.get(sec)
    if base is None:
        base = datetime.fromtimestamp(sec, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S"
        )
        _arrival_format_cache[sec] = base
    return f"{base}.{int(ts % 1 * 1000):03d}"


def cell_getter(
    cells: list[str], col_lookup_fn: ColLookupFn, offset: int = 0
) -> Callable[[str], str | None]:
    """Return ``name -> cell`` for one row, for evaluating an expression.

    *offset* is 1 when *cells* has no count cell but the column positions
    include one.  An unknown column or a short row gives None.
    """

    def get(name: str) -> str | None:
        idx = col_lookup_fn(name, False)
        if idx is None:
            return None
        idx -= offset
        return cells[idx] if 0 <= idx < len(cells) else None

    return get


def matches_all_filters(
    cells: list[str],
    filters: list[Filter],
    col_lookup_fn: ColLookupFn,
    adjust_for_count: bool = False,
    has_unique_columns: bool = False,
    any_column_skip: frozenset[int] = frozenset(),
) -> bool:
    """Check if a row matches all filters.

    Returns ``True`` if every filter matches (or there are no filters).

    *any_column_skip* holds the data positions an any-column filter must not
    search: the count cell and metadata cells that are not on screen.  Without
    it a pattern like ``2026`` matches every row through the hidden arrival
    timestamp.
    """
    if not filters:
        return True
    for f in filters:
        if f.expr is not None:
            offset = 1 if adjust_for_count and has_unique_columns else 0
            if not f.expr.matches(cell_getter(cells, col_lookup_fn, offset)):
                return False
            continue
        if f.column is None:
            if any_column_skip:
                offset = 1 if adjust_for_count and has_unique_columns else 0
                matched = any(
                    f.pattern.search(cell)
                    for i, cell in enumerate(cells)
                    if i + offset not in any_column_skip
                )
            else:
                matched = any(f.pattern.search(cell) for cell in cells)
        else:
            col_idx = col_lookup_fn(f.column, False)
            if col_idx is None:
                return False
            if adjust_for_count and has_unique_columns:
                col_idx -= 1
            matched = bool(f.pattern.search(cells[col_idx]))
        if matched == f.exclude:
            return False
    return True


def first_rejecting_filter(
    cells: list[str],
    filters: list[Filter],
    col_lookup_fn: ColLookupFn,
    adjust_for_count: bool = False,
    has_unique_columns: bool = False,
    any_column_skip: frozenset[int] = frozenset(),
) -> int | None:
    """Return the index of the first filter that rejects a row, or ``None``.

    Same decision as :func:`matches_all_filters`, which stays separate because
    it runs once per row on every rebuild; this one is for row accounting,
    which needs to say *which* filter removed a row.  The two must agree
    (``tests/test_accounting.py`` checks that they do).
    """
    offset = 1 if adjust_for_count and has_unique_columns else 0
    for i, f in enumerate(filters):
        if f.expr is not None:
            if not f.expr.matches(cell_getter(cells, col_lookup_fn, offset)):
                return i
            continue
        if f.column is None:
            matched = any(
                f.pattern.search(cell)
                for pos, cell in enumerate(cells)
                if pos + offset not in any_column_skip
            )
        else:
            col_idx = col_lookup_fn(f.column, False)
            if col_idx is None:
                return i
            if adjust_for_count and has_unique_columns:
                col_idx -= 1
            matched = bool(f.pattern.search(cells[col_idx]))
        if matched == f.exclude:
            return i
    return None


def choose_parse_strategy(delimiter, has_nested, columns, column_positions=None):
    """Return (parse_fn, needs_cleanup) for a given delimiter.

    ``parse_fn`` takes the line and the row's arrival cell, which only
    computed columns can use.

    Selecting the strategy once outside a hot loop avoids repeated
    isinstance / equality checks per row. This is a pure function —
    it depends only on the delimiter type, not on buffer state.
    """
    import csv

    from .delimiter import split_line

    if not has_nested and delimiter == ",":

        def parse_csv(line, _arrival=None):
            s = line.strip()
            return next(csv.reader([s])) if '"' in s else s.split(",")

        return parse_csv, True

    if not has_nested and delimiter == "\t":
        return lambda line, _arrival=None: line.split("\t"), True

    if (
        not has_nested
        and isinstance(delimiter, str)
        and delimiter not in ("raw", "json", " ", "  ")
    ):
        return lambda line, _arrival=None: line.split(delimiter), True

    if delimiter == "raw":

        def parse_raw(line, _arrival=None):
            return [line.rstrip("\n\r").expandtabs()]

        return parse_raw, False

    # split_line already cleans cells
    return (
        lambda line, arrival=None: split_line(
            line,
            delimiter,
            columns,
            column_positions=column_positions,
            arrival=arrival,
        ),
        False,
    )
