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

from .aggregates import (
    AggregateError,
    GroupAggregate,
    add_group_aggregate,
    aggregate_columns,
    parse_aggregate,
)
from .dataprocessing import match_column_name
from .expr import Expr, ExprError, Resolver, compile_condition, compile_expr
from .operations import handle_mark_unique
from .types import HIGHLIGHT_COLORS, Column, Filter, Highlight, MetadataColumn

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
class ComputeSpec:
    name: str
    expr: str  # expression over the row's columns, e.g. "bytes / 1024"


@dataclass
class ViewSpec:
    name: str | None = None
    extract: list[ExtractSpec] = field(default_factory=list)
    compute: list[ComputeSpec] = field(default_factory=list)
    filters: list[FilterSpec] = field(default_factory=list)
    where: list[str] = field(default_factory=list)  # expression filters
    unique: list[str] = field(default_factory=list)
    # Per-group aggregates of a grouped view, e.g. "sum(amount)"
    aggregates: list[GroupAggregate] = field(default_factory=list)
    sort: str | None = None
    sort_desc: bool = False
    columns: list[str] | None = None  # visible columns; None = leave as-is
    search: str | None = None
    # Sort a new grouping by count when no sort is given, as the pivot key
    # does.  A recipe turns this off: it records exactly how a view is sorted.
    default_sort: bool = True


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
        "compute",
        "filters",
        "where",
        "unique",
        "aggregates",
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

    compute = []
    raw_compute = data.get("compute") or []
    if not isinstance(raw_compute, list):
        raise ControlError("'compute' must be a list")
    for c in raw_compute:
        if not (
            isinstance(c, dict)
            and isinstance(c.get("name"), str)
            and c["name"].strip()
            and isinstance(c.get("expr"), str)
        ):
            raise ControlError("each compute needs string 'name' and 'expr'")
        try:
            compile_expr(c["expr"])
        except ExprError as err:
            raise ControlError(f"compute '{c['name']}': {err}") from err
        compute.append(ComputeSpec(name=c["name"].strip(), expr=c["expr"]))

    where = _str_list(data.get("where"), "where")
    for w in where:
        try:
            compile_condition(w)
        except ExprError as err:
            raise ControlError(f"where {w!r}: {err}") from err

    aggregates = []
    for text in _str_list(data.get("aggregates"), "aggregates"):
        try:
            aggregates.append(parse_aggregate(text))
        except AggregateError as err:
            raise ControlError(f"aggregates: {err}") from err
    if len({a.name for a in aggregates}) != len(aggregates):
        raise ControlError("aggregates: the same aggregate is listed twice")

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
        compute=compute,
        filters=filters,
        where=where,
        unique=_str_list(data.get("unique"), "unique"),
        aggregates=aggregates,
        sort=sort,
        sort_desc=bool(data.get("sort_desc")),
        columns=None if columns is None else _str_list(columns, "columns"),
        search=search,
    )


def parse_highlight(params: dict[str, Any], visible: list[str]) -> Highlight:
    """Validate a highlight request for a view showing the *visible* columns."""
    pattern = params.get("pattern")
    if not isinstance(pattern, str) or not pattern:
        raise ControlError("'pattern' is required")
    column = params.get("column")
    if column == "any":
        column = None
    if column is not None:
        if not isinstance(column, str):
            raise ControlError("'column' must be a column name")
        match = match_column_name(column, visible)
        if match is None:
            raise ControlError(
                f"no column '{column}' on screen; visible: {', '.join(visible)}"
            )
        column = match
    color = params.get("color", "red")
    if color not in HIGHLIGHT_COLORS:
        raise ControlError(f"'color' must be one of: {', '.join(HIGHLIGHT_COLORS)}")
    scope = params.get("scope", "row")
    if scope not in ("row", "match"):
        raise ControlError("'scope' must be 'row' or 'match'")
    return Highlight(
        _compile(pattern, "highlight"),
        HIGHLIGHT_COLORS[color],
        column,
        scope == "row",
    )


def describe_highlight(h: Highlight) -> dict[str, Any]:
    names = {code: name for name, code in HIGHLIGHT_COLORS.items()}
    return {
        "pattern": h.pattern.pattern,
        "column": h.column or "any",
        "color": names.get(h.color, h.color),
        "scope": "row" if h.whole_row else "match",
    }


def _column_names(buf: NlessBuffer) -> set[str]:
    return {c.name for c in buf.current_columns}


def default_view_name(spec: ViewSpec) -> str:
    """Short tab label summarising a spec, mirroring the UI's +f/+u naming."""
    parts = []
    for e in spec.extract:
        parts.append(f"+x:{','.join(re.compile(e.pattern).groupindex)}")
    for c in spec.compute:
        parts.append(f"+c:{c.name}")
    for f in spec.filters:
        prefix = "!f" if f.exclude else "+f"
        parts.append(f"{prefix}:{f.column or 'any'}={f.pattern}")
    for w in spec.where:
        parts.append(f"+w:{w}")
    if spec.unique:
        parts.append(f"+u:{','.join(spec.unique)}")
    if spec.aggregates:
        parts.append(f"+a:{','.join(a.name for a in spec.aggregates)}")
    if spec.sort:
        parts.append(f"{'▼' if spec.sort_desc else '▲'}{spec.sort}")
    return " ".join(parts) or "view"


def _apply_extract(buf: NlessBuffer, extract: ExtractSpec) -> list[str]:
    """Add one computed column per named group, derived from ``extract.column``.

    Same mechanism as splitting a column on a named-group regex in the UI.
    """
    from .app_columns import ColumnOpsMixin  # avoid import cycle at module load

    source = next(
        (c for c in buf.current_columns if c.name == extract.column),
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


def expr_resolver(buf: NlessBuffer) -> Resolver:
    """Map a column name as written in an expression to the view's name for it.

    Exact names win; otherwise the match ignores case.  The count, the
    per-group aggregates and the source label, which nless adds itself, are
    refused: their values are not part of the row when filters and computed
    columns are evaluated.  The arrival time is added by nless too, but is
    known for every row.
    """
    refused = {MetadataColumn.COUNT.value, MetadataColumn.SOURCE.value}
    per_group = {c.name for c in buf.current_columns if c.aggregate is not None}
    exact = _column_names(buf)
    folded: dict[str, str] = {}
    for name in sorted(exact):
        folded.setdefault(name.lower(), name)

    def resolve(name: str) -> str | None:
        found = name if name in exact else folded.get(name.lower())
        if found in per_group:
            raise ExprError(
                f"'{found}' is worked out per group, after the rows have been "
                "filtered, and cannot be used in an expression"
            )
        if found in refused:
            raise ExprError(
                f"'{found}' is added by nless and cannot be used in an expression"
            )
        return found

    return resolve


def check_expr_column(buf: NlessBuffer, name: str, source: str) -> Expr:
    """Compile the expression for a new column, or raise ExprError."""
    name = name.strip()
    if not name:
        raise ExprError("the new column needs a name")
    if name.lower() in {n.lower() for n in _column_names(buf)}:
        raise ExprError(f"column '{name}' already exists")
    return compile_expr(source, expr_resolver(buf))


def add_expr_column(buf: NlessBuffer, name: str, source: str) -> Expr:
    """Add a column computed from the row's other columns by an expression.

    Raises ExprError when the expression is invalid, names a column the view
    does not have, or *name* is already taken.
    """
    from .app_columns import ColumnOpsMixin  # avoid import cycle at module load

    name = name.strip()
    expr = check_expr_column(buf, name, source)
    ColumnOpsMixin._add_computed_columns(
        buf,
        [name],
        lambda i, col_name, pos: Column(
            name=col_name,
            labels=set(),
            render_position=pos,
            data_position=pos,
            hidden=False,
            computed=True,
            expr=expr,
        ),
    )
    if buf.raw_mode:
        buf.raw_mode = False
    # Rows parsed before this column existed would otherwise be served from cache
    buf.cache.parsed_rows = None
    buf._rebuild_column_caches()
    return expr


def add_where_filter(buf: NlessBuffer, source: str) -> Expr:
    """Add an expression filter.  Raises ExprError when it cannot be compiled."""
    expr = compile_condition(source, expr_resolver(buf))
    buf.query.filters.append(Filter.where(expr))
    return expr


def apply_view_spec(buf: NlessBuffer, spec: ViewSpec) -> list[str]:
    """Apply a spec on top of a buffer's current state.

    Intended to run on a fresh ``buf.copy()`` before it is mounted. Mirrors the
    semantics of the equivalent keyboard actions. Returns human-readable
    warnings for parts of the spec that could not be applied.
    """
    warnings: list[str] = []
    for e in spec.extract:
        warnings.extend(_apply_extract(buf, e))
    # An expression that cannot be applied fails the whole view: leaving it
    # out would show more rows than were asked for.
    for c in spec.compute:
        try:
            add_expr_column(buf, c.name, c.expr)
        except ExprError as err:
            raise ControlError(f"compute '{c.name}': {err}") from err
    names = _column_names(buf)

    # The count and the aggregates this spec asks for are added further
    # down, so they are not among the columns yet.
    per_group = {c.name for c in buf.current_columns if c.aggregate is not None}
    per_group.update(a.name for a in spec.aggregates)
    if spec.unique or buf.query.unique_column_names:
        per_group.add(MetadataColumn.COUNT.value)
    for f in spec.filters:
        if f.column in per_group:
            # Filters pick the rows that are grouped; these cells do not
            # exist until they have been.
            raise ControlError(
                f"cannot filter on '{f.column}': it is worked out per group, "
                "after the rows have been filtered"
            )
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

    for w in spec.where:
        try:
            add_where_filter(buf, w)
        except ExprError as err:
            raise ControlError(f"where {w!r}: {err}") from err

    added_unique = False
    for name in spec.unique:
        if name == MetadataColumn.COUNT.value:
            warnings.append("unique skipped: 'count' cannot be a unique key")
        elif name in per_group:
            warnings.append(f"unique skipped: '{name}' is worked out per group")
        elif name not in names:
            warnings.append(f"unique skipped: no column '{name}'")
        elif name not in buf.query.unique_column_names:
            handle_mark_unique(buf, name)
            added_unique = True

    # handle_mark_unique hides non-key columns as each key is added, so earlier
    # keys hide later ones; every key column of a composite key must be visible.
    for col in buf.current_columns:
        col_name = col.name
        if col_name in buf.query.unique_column_names:
            col.hidden = False
            buf._pivot_hidden_columns.discard(col_name)

    # An aggregate that cannot be added fails the whole view: a view without
    # the column asked for answers a different question.
    for agg in spec.aggregates:
        try:
            buf._rebuild_column_caches()
            add_group_aggregate(buf, agg)
        except AggregateError as err:
            raise ControlError(f"aggregates: {err}") from err

    sort_col, sort_desc = spec.sort, spec.sort_desc
    if sort_col is None and added_unique and spec.default_sort:
        # Same default as the pivot keybinding: most frequent first
        sort_col, sort_desc = MetadataColumn.COUNT.value, True
    if sort_col is not None:
        if sort_col in _column_names(buf):
            buf.query.sort_column = sort_col
            buf.query.sort_reverse = sort_desc
            for col in buf.current_columns:
                col.labels.discard("▲")
                col.labels.discard("▼")
                if col.name == sort_col:
                    col.labels.add("▼" if sort_desc else "▲")
        else:
            warnings.append(f"sort skipped: no column '{sort_col}'")

    if spec.columns is not None:
        wanted = set(spec.columns)
        for missing in sorted(wanted - _column_names(buf)):
            warnings.append(f"column '{missing}' not found")
        keep = {MetadataColumn.COUNT.value} | wanted
        keep |= {c.name for c in buf.current_columns if c.aggregate is not None}
        if not wanted & _column_names(buf):
            warnings.append("columns skipped: none of the requested columns exist")
        else:
            for col in buf.current_columns:
                col.hidden = col.name not in keep

    if spec.search:
        buf.query.search_term = _compile(spec.search, "search")

    buf._rebuild_column_caches()
    return warnings


def filter_step(column: str | None, pattern: str, exclude: bool = False) -> str:
    """A regex filter as one step of a recipe."""
    verb = "exclude" if exclude else "filter"
    return f"{verb} {column or 'any column'} ~ /{pattern}/"


def where_step(condition: str) -> str:
    """An expression filter as one step of a recipe."""
    return f"where {condition}"


def describe_spec(spec: ViewSpec) -> list[str]:
    """Human-readable steps that build a view, in the order they're applied."""
    steps = []
    for e in spec.extract:
        names = ", ".join(re.compile(e.pattern).groupindex)
        steps.append(f"extract {names} from {e.column} via /{e.pattern}/")
    for c in spec.compute:
        steps.append(f"compute {c.name} = {c.expr}")
    for f in spec.filters:
        steps.append(filter_step(f.column, f.pattern, f.exclude))
    for w in spec.where:
        steps.append(where_step(w))
    if spec.unique:
        steps.append(f"group by {', '.join(spec.unique)}")
    if spec.aggregates:
        steps.append(f"aggregate {', '.join(a.name for a in spec.aggregates)}")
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
    if col.aggregate is not None:
        return {
            "source": col.aggregate.column,
            "via": "aggregate",
            "function": col.aggregate.function,
        }
    if col.expr is not None:
        return {
            "via": "expr",
            "expr": col.expr.source,
            "columns": list(col.expr.columns),
        }
    if col.json_ref:
        return {
            "source": col.json_ref.rsplit(".", 1)[0],
            "via": "json",
            "key": col.json_ref,
        }
    if not col.col_ref:
        return None
    source = col.col_ref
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
            "name": col.name,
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
            {"where": f.expr.source}
            if f.expr is not None
            else {
                "column": f.column or "any",
                "pattern": f.text,
                "exclude": f.exclude,
            }
            for f in buf.query.filters
        ],
        "unique": sorted(buf.query.unique_column_names),
        "aggregates": [c.name for c in aggregate_columns(buf.current_columns)],
        "sort": sort_col,
        "sort_desc": bool(sort_col and buf.query.sort_reverse),
        "search": buf.query.search_term.pattern if buf.query.search_term else None,
        "highlights": [describe_highlight(h) for h in buf.regex_highlights],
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
        c.name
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
        cells = [str(cell) for cell in row]
        rows.append([cells[i] if i < len(cells) else "" for i in idxs])
    return {
        "columns": [visible[i] for i in idxs],
        "rows": rows,
        "offset": offset,
        "total": total,
        "truncated": offset + len(rows) < total,
    }
