"""Highlighting for cells that leaves their text alone.

A cell is a ``str`` holding exactly what was read from the input.  A
highlighted cell is a :class:`StyledCell`: the same text, with the styles to
draw it in kept beside it instead of written into it.  Because the value of
the string never changes, filters, sorting, grouping and output read the same
text whether or not a cell is highlighted, and no input text (``[ERROR]``,
``arr[0]``, ``[/b]``) can be mistaken for styling.  Only the table and the
raw pager look at the styles.
"""

from __future__ import annotations

from collections.abc import Iterable

from rich.text import Text

# (start, end, style): character offsets into the cell and a Rich style.
Span = tuple[int, int, str]


class StyledCell(str):
    """A cell's text plus how to draw it.

    ``base`` styles the whole cell (a row that has just arrived or changed);
    ``spans`` style parts of it (search and highlight matches) and are drawn
    over the base.
    """

    __slots__ = ("base", "spans")

    base: str | None
    spans: tuple[Span, ...]

    def __new__(
        cls, text: str, base: str | None = None, spans: tuple[Span, ...] = ()
    ) -> StyledCell:
        cell = super().__new__(cls, text)
        cell.base = base
        cell.spans = spans
        return cell


def with_spans(cell: str, spans: Iterable[Span]) -> str:
    """Return *cell* with *spans* drawn over any styling it already has."""
    spans = tuple(spans)
    if not spans:
        return cell
    if type(cell) is StyledCell:
        return StyledCell(cell, cell.base, cell.spans + spans)
    return StyledCell(cell, None, spans)


def with_base(cell: str, style: str) -> StyledCell:
    """Return *cell* drawn in *style* throughout, keeping its spans."""
    spans = cell.spans if type(cell) is StyledCell else ()
    return StyledCell(cell, style, spans)


def without_base(cell: str) -> str:
    """Return *cell* without its whole-cell style, keeping its spans."""
    if type(cell) is not StyledCell or cell.base is None:
        return cell
    return StyledCell(cell, None, cell.spans) if cell.spans else str(cell)


def cell_text(cell: object) -> Text:
    """Build the Rich text that draws *cell*.

    The cell's characters are used as they are: nothing in them is read as
    markup or as an emoji code.
    """
    if type(cell) is not StyledCell:
        return Text(str(cell))
    text = Text(str(cell))
    # The base goes in as a span, not as ``Text(style=...)``: the table and
    # the raw pager draw with ``Text.render()``, which leaves the text's own
    # style for its caller to apply, so a base without spans was never drawn.
    if cell.base:
        text.stylize(cell.base)
    for start, end, style in cell.spans:
        text.stylize(style, start, end)
    return text
