"""Control API: a small, declarative surface for driving nless programmatically.

This module is transport-agnostic. It knows how to:

- parse a *view spec* (plain JSON-able dict) into a validated ``ViewSpec``
- apply a ``ViewSpec`` to a freshly copied buffer
- describe a buffer's state and read its rows as plain data

The control socket (``control_server``) and the MCP bridge (``mcp_bridge``)
are thin transports over these functions.

View specs are *additive*: a new view is derived from a source tab and its
filters narrow that tab's rows. To widen, derive from a less-filtered tab.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .dataprocessing import strip_markup
from .operations import handle_mark_unique
from .types import Column, Filter, MetadataColumn

if TYPE_CHECKING:
    from .buffer import NlessBuffer

DEFAULT_ROW_LIMIT = 50
MAX_ROW_LIMIT = 1000


class ControlError(ValueError):
    """Raised for invalid control requests; message is safe to show a client."""


@dataclass
class FilterSpec:
    pattern: str
    column: str | None = None  # None = match any column
    exclude: bool = False


@dataclass
class ExtractSpec:
    column: str
    pattern: str  # regex with named groups; each group becomes a column


@dataclass
class ViewSpec:
    name: str | None = None
    extract: list[ExtractSpec] = field(default_factory=list)
    filters: list[FilterSpec] = field(default_factory=list)
    unique: list[str] = field(default_factory=list)
    sort: str | None = None
    sort_desc: bool = False
    columns: list[str] | None = None  # visible columns; None = leave as-is
    search: str | None = None


def _compile(pattern: str, what: str) -> re.Pattern[str]:
    try:
        return re.compile(pattern, re.IGNORECASE)
    except re.error as e:
        raise ControlError(f"invalid regex for {what}: {pattern!r} ({e})") from e


def _str_list(value: Any, key: str) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
        raise ControlError(f"'{key}' must be a string or list of strings")
    return list(value)


def parse_view_spec(data: Any) -> ViewSpec:
    """Validate a JSON-decoded view spec. Raises ControlError on bad input."""
    if not isinstance(data, dict):
        raise ControlError("view spec must be an object")
    known = {
        "name",
        "extract",
        "filters",
        "unique",
        "sort",
        "sort_desc",
        "columns",
        "search",
    }
    unknown = set(data) - known
    if unknown:
        raise ControlError(
            f"unknown view spec field(s): {', '.join(sorted(unknown))}; "
            f"expected: {', '.join(sorted(known))}"
        )

    extract = []
    raw_extract = data.get("extract") or []
    if not isinstance(raw_extract, list):
        raise ControlError("'extract' must be a list")
    for e in raw_extract:
        if not (
            isinstance(e, dict)
            and isinstance(e.get("column"), str)
            and isinstance(e.get("pattern"), str)
        ):
            raise ControlError("each extract needs string 'column' and 'pattern'")
        try:
            compiled = re.compile(e["pattern"])
        except re.error as err:
            raise ControlError(
                f"invalid regex for extract: {e['pattern']!r} ({err})"
            ) from err
        if not compiled.groupindex:
            raise ControlError(
                f"extract pattern {e['pattern']!r} needs named groups, "
                "e.g. '.*@(?P<domain>.+)'"
            )
        if compiled.groups != len(compiled.groupindex):
            raise ControlError(
                f"extract pattern {e['pattern']!r} has unnamed groups; "
                "name them or make them non-capturing with (?:...)"
            )
        extract.append(ExtractSpec(column=e["column"], pattern=e["pattern"]))

    filters = []
    raw_filters = data.get("filters") or []
    if not isinstance(raw_filters, list):
        raise ControlError("'filters' must be a list")
    for f in raw_filters:
        if not isinstance(f, dict) or not isinstance(f.get("pattern"), str):
            raise ControlError("each filter needs a string 'pattern'")
        column = f.get("column")
        if column is not None and not isinstance(column, str):
            raise ControlError("filter 'column' must be a string")
        if column == "any":
            column = None
        _compile(f["pattern"], f"filter on {column or 'any column'}")
        filters.append(
            FilterSpec(
                pattern=f["pattern"], column=column, exclude=bool(f.get("exclude"))
            )
        )

    sort = data.get("sort")
    if sort is not None and not isinstance(sort, str):
        raise ControlError("'sort' must be a column name")
    search = data.get("search")
    if search is not None:
        if not isinstance(search, str):
            raise ControlError("'search' must be a string")
        _compile(search, "search")
    name = data.get("name")
    if name is not None and not isinstance(name, str):
        raise ControlError("'name' must be a string")

    columns = data.get("columns")
    return ViewSpec(
        name=name,
        extract=extract,
        filters=filters,
        unique=_str_list(data.get("unique"), "unique"),
        sort=sort,
        sort_desc=bool(data.get("sort_desc")),
        columns=None if columns is None else _str_list(columns, "columns"),
        search=search,
    )


def _column_names(buf: NlessBuffer) -> set[str]:
    return {strip_markup(c.name) for c in buf.current_columns}


def default_view_name(spec: ViewSpec) -> str:
    """Short tab label summarising a spec, mirroring the UI's +f/+u naming."""
    parts = []
    for e in spec.extract:
        parts.append(f"+x:{','.join(re.compile(e.pattern).groupindex)}")
    for f in spec.filters:
        prefix = "!f" if f.exclude else "+f"
        parts.append(f"{prefix}:{f.column or 'any'}={f.pattern}")
    if spec.unique:
        parts.append(f"+u:{','.join(spec.unique)}")
    if spec.sort:
        parts.append(f"{'▼' if spec.sort_desc else '▲'}{spec.sort}")
    return " ".join(parts) or "view"


def _apply_extract(buf: NlessBuffer, extract: ExtractSpec) -> list[str]:
    """Add one computed column per named group, derived from ``extract.column``.

    Same mechanism as splitting a column on a named-group regex in the UI.
    """
    from .app_columns import ColumnOpsMixin  # avoid import cycle at module load

    source = next(
        (c for c in buf.current_columns if strip_markup(c.name) == extract.column),
        None,
    )
    if source is None:
        return [f"extract skipped: no column '{extract.column}'"]
    pattern = re.compile(extract.pattern)
    group_names = list(pattern.groupindex)
    existing = _column_names(buf)
    warnings = [
        f"extract: column '{name}' already exists, kept the existing one"
        for name in group_names
        if name in existing
    ]
    ColumnOpsMixin._add_computed_columns(
        buf,
        group_names,
        lambda i, name, pos: Column(
            name=name,
            labels=set(),
            render_position=pos,
            data_position=pos,
            hidden=False,
            computed=True,
            col_ref=source.name,
            col_ref_index=i,
            delimiter=pattern,
        ),
    )
    if buf.raw_mode:
        buf.raw_mode = False
    # Rows parsed before these columns existed would otherwise be served from cache
    buf.cache.parsed_rows = None
    buf._rebuild_column_caches()
    return warnings


def apply_view_spec(buf: NlessBuffer, spec: ViewSpec) -> list[str]:
    """Apply a spec on top of a buffer's current state.

    Intended to run on a fresh ``buf.copy()`` before it is mounted. Mirrors the
    semantics of the equivalent keyboard actions. Returns human-readable
    warnings for parts of the spec that could not be applied.
    """
    warnings: list[str] = []
    for e in spec.extract:
        warnings.extend(_apply_extract(buf, e))
    names = _column_names(buf)

    for f in spec.filters:
        if f.column is not None and f.column not in names:
            warnings.append(f"filter skipped: no column '{f.column}'")
            continue
        # Filtering on a unique key collapses the pivot on that key (as the UI does)
        if f.column and f.column in buf.query.unique_column_names:
            handle_mark_unique(buf, f.column)
            warnings.append(f"removed unique key '{f.column}' to allow filtering")
        buf.query.filters.append(
            Filter(
                column=f.column,
                pattern=_compile(f.pattern, "filter"),
                exclude=f.exclude,
            )
        )

    added_unique = False
    for name in spec.unique:
        if name == MetadataColumn.COUNT.value:
            warnings.append("unique skipped: 'count' cannot be a unique key")
        elif name not in names:
            warnings.append(f"unique skipped: no column '{name}'")
        elif name not in buf.query.unique_column_names:
            handle_mark_unique(buf, name)
            added_unique = True

    # handle_mark_unique hides non-key columns as each key is added, so earlier
    # keys hide later ones; every key column of a composite key must be visible.
    for col in buf.current_columns:
        col_name = strip_markup(col.name)
        if col_name in buf.query.unique_column_names:
            col.hidden = False
            buf._pivot_hidden_columns.discard(col_name)

    sort_col, sort_desc = spec.sort, spec.sort_desc
    if sort_col is None and added_unique:
        # Same default as the pivot keybinding: most frequent first
        sort_col, sort_desc = MetadataColumn.COUNT.value, True
    if sort_col is not None:
        if sort_col in _column_names(buf):
            buf.query.sort_column = sort_col
            buf.query.sort_reverse = sort_desc
            for col in buf.current_columns:
                col.labels.discard("▲")
                col.labels.discard("▼")
                if strip_markup(col.name) == sort_col:
                    col.labels.add("▼" if sort_desc else "▲")
        else:
            warnings.append(f"sort skipped: no column '{sort_col}'")

    if spec.columns is not None:
        wanted = set(spec.columns)
        for missing in sorted(wanted - _column_names(buf)):
            warnings.append(f"column '{missing}' not found")
        keep = {MetadataColumn.COUNT.value} | wanted
        if not wanted & _column_names(buf):
            warnings.append("columns skipped: none of the requested columns exist")
        else:
            for col in buf.current_columns:
                col.hidden = strip_markup(col.name) not in keep

    if spec.search:
        buf.query.search_term = _compile(spec.search, "search")

    buf._rebuild_column_caches()
    return warnings


def describe_spec(spec: ViewSpec) -> list[str]:
    """Human-readable steps that build a view, in the order they're applied."""
    steps = []
    for e in spec.extract:
        names = ", ".join(re.compile(e.pattern).groupindex)
        steps.append(f"extract {names} from {e.column} via /{e.pattern}/")
    for f in spec.filters:
        verb = "exclude" if f.exclude else "filter"
        steps.append(f"{verb} {f.column or 'any column'} ~ /{f.pattern}/")
    if spec.unique:
        steps.append(f"group by {', '.join(spec.unique)}")
    sort = spec.sort or ("count" if spec.unique else None)
    if sort:
        desc = spec.sort_desc if spec.sort else True
        steps.append(f"sort by {sort} {'▼' if desc else '▲'}")
    if spec.columns:
        steps.append(f"show only {', '.join(spec.columns)}")
    if spec.search:
        steps.append(f"search /{spec.search}/")
    return steps


def _derivation(col: Column) -> dict[str, Any] | None:
    """How a computed column is produced from another column, or None."""
    if col.json_ref:
        return {
            "source": col.json_ref.rsplit(".", 1)[0],
            "via": "json",
            "key": col.json_ref,
        }
    if not col.col_ref:
        return None
    source = strip_markup(col.col_ref)
    if col.kv_key:
        return {"source": source, "via": "kv", "key": col.kv_key}
    if isinstance(col.delimiter, re.Pattern):
        return {"source": source, "via": "regex", "pattern": col.delimiter.pattern}
    return {
        "source": source,
        "via": "split",
        "delimiter": col.delimiter,
        "part": col.col_ref_index,
    }


def describe_buffer(buf: NlessBuffer) -> dict[str, Any]:
    """Plain-data snapshot of a buffer's view state (no row data)."""
    sort_col = buf.query.sort_column
    columns = []
    for col in sorted(buf.current_columns, key=lambda c: c.render_position):
        entry = {
            "name": strip_markup(col.name),
            "type": col.effective_type.value,
            "hidden": col.hidden,
            "pinned": col.pinned,
        }
        derived = _derivation(col)
        if derived:
            entry["derived_from"] = derived
        columns.append(entry)
    result = {
        "columns": columns,
        "filters": [
            {
                "column": f.column or "any",
                "pattern": f.pattern.pattern,
                "exclude": f.exclude,
            }
            for f in buf.query.filters
        ],
        "unique": sorted(buf.query.unique_column_names),
        "sort": sort_col,
        "sort_desc": bool(sort_col and buf.query.sort_reverse),
        "search": buf.query.search_term.pattern if buf.query.search_term else None,
        "delimiter": buf.delim.name
        or (
            buf.delim.value.pattern
            if isinstance(buf.delim.value, re.Pattern)
            else buf.delim.value
        ),
        "row_count": len(buf.displayed_rows),
        "tailing": buf.is_tailing,
    }
    if buf.agent_recipe:
        result["recipe"] = buf.agent_recipe
    return result


def buffer_rows(
    buf: NlessBuffer,
    offset: int = 0,
    limit: int = DEFAULT_ROW_LIMIT,
    columns: list[str] | None = None,
) -> dict[str, Any]:
    """Read displayed rows (post filter/sort/pivot) as plain strings."""
    if offset < 0:
        raise ControlError("offset must be >= 0")
    limit = max(0, min(limit, MAX_ROW_LIMIT))
    visible = [
        strip_markup(c.name)
        for c in sorted(buf.current_columns, key=lambda c: c.render_position)
        if not c.hidden
    ]
    if columns:
        missing = [c for c in columns if c not in visible]
        if missing:
            raise ControlError(
                f"column(s) not visible: {', '.join(missing)}; visible: {', '.join(visible)}"
            )
        idxs = [visible.index(c) for c in columns]
    else:
        idxs = list(range(len(visible)))

    total = len(buf.displayed_rows)
    window = buf.displayed_rows[offset : offset + limit]
    rows = []
    for row in window:
        cells = [strip_markup(str(cell)) for cell in row]
        rows.append([cells[i] if i < len(cells) else "" for i in idxs])
    return {
        "columns": [visible[i] for i in idxs],
        "rows": rows,
        "offset": offset,
        "total": total,
        "truncated": offset + len(rows) < total,
    }
