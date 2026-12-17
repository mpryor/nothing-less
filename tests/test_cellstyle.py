"""Cell text is data.

Nothing read from the input is ever taken for styling, and highlighting a
cell never changes the text that filters, grouping, sorting and output see.
"""

import contextlib
import csv
import io
import json
import re
import tempfile
import threading
from collections import Counter

import pytest
from rich.style import Style

from nless.batch import _run_batch_inner
from nless.cellstyle import StyledCell, cell_text, with_base, with_spans, without_base
from nless.operations import write_buffer
from nless.types import CliArgs, Highlight

from .test_recipe import SIZE, _app, _settle, _spec, _write

# Text that used to be read as styling, as an emoji code or as an escape.
AWKWARD = [
    "[ERROR] disk",
    "arr[0]",
    "arr[1]",
    "arr[0]",
    "[bold]x[/bold]",
    "a [/b] c",
    "[a]x",
    "[b]x",
    "x",
    "end\\",
    "x\\[0]",
    "status:ok:done [1]",
    "[red]",
]


# ── the cell type ────────────────────────────────────────────────────


class TestStyledCell:
    def test_a_styled_cell_is_its_text(self):
        cell = with_spans("arr[0]", [(0, 3, "red")])
        assert cell == "arr[0]"
        assert hash(cell) == hash("arr[0]")
        assert {cell: 1}["arr[0]"] == 1
        assert type(str(cell)) is str
        assert cell.spans == ((0, 3, "red"),)
        assert cell.base is None

    def test_nothing_to_style_leaves_the_cell_as_it_is(self):
        cell = "plain"
        assert with_spans(cell, []) is cell
        assert without_base(cell) is cell

    def test_spans_add_up_and_the_base_is_kept(self):
        cell = with_base(with_spans("abc", [(0, 1, "red")]), "green")
        cell = with_spans(cell, [(1, 2, "blue")])
        assert cell == "abc"
        assert cell.base == "green"
        assert cell.spans == ((0, 1, "red"), (1, 2, "blue"))

    def test_removing_the_base_keeps_the_spans(self):
        cell = without_base(with_base(with_spans("abc", [(0, 1, "red")]), "green"))
        assert cell.base is None
        assert cell.spans == ((0, 1, "red"),)

    def test_a_cell_with_no_styling_left_is_a_plain_string(self):
        assert type(without_base(with_base("abc", "green"))) is str

    @pytest.mark.parametrize("text", AWKWARD + [":100:", "[/]", "[[", "\\"])
    def test_text_is_drawn_exactly_as_it_is(self, text):
        assert cell_text(text).plain == text
        styled = with_base(with_spans(text, [(0, 1, "reverse")]), "green")
        assert cell_text(styled).plain == text

    @staticmethod
    def _rendered(cell) -> list[tuple[str, str]]:
        # What the table and raw pager draw: they call Text.render directly.
        from rich.console import Console

        return [(s.text, str(s.style)) for s in cell_text(cell).render(Console())]

    def test_styles_are_drawn(self):
        cell = with_base(with_spans("abc", [(1, 2, "bold")]), "green")
        assert self._rendered(cell) == [
            ("a", "green"),
            ("b", "bold green"),
            ("c", "green"),
        ]

    def test_a_base_without_spans_is_drawn(self):
        # A new row with no search or highlight match: only the base style.
        assert self._rendered(with_base("abc", "green")) == [("abc", "green")]

    def test_writers_see_only_the_text(self):
        cell = with_base("a [b], c", "green")
        out = io.StringIO()
        csv.writer(out).writerow([cell])
        assert out.getvalue() == '"a [b], c"\r\n'
        assert json.dumps([cell]) == '["a [b], c"]'


# ── through the app ──────────────────────────────────────────────────


def _input(kind: str) -> tuple[list[str], str | None]:
    """The awkward cells as one column of a file in the given format."""
    numbered = list(enumerate(AWKWARD))
    if kind == "csv":
        return ["id,note"] + [f"{i},{c}" for i, c in numbered], None
    if kind == "tsv":
        return ["id\tnote"] + [f"{i}\t{c}" for i, c in numbered], None
    if kind == "json":
        return [json.dumps({"id": i, "note": c}) for i, c in numbered], None
    if kind == "regex":
        return [f"{i} {c}" for i, c in numbered], r"(?P<id>\d+) (?P<note>.*)"
    return list(AWKWARD), "raw"


def _drawn(buf) -> str:
    """The text the view draws for its rows."""
    view = buf.query_one(".nless-view")
    return "\n".join(view.render_line(y).text for y in range(len(view.rows) + 2))


def _notes(buf) -> list[str]:
    return [row[-1] for row in _data(buf)]


def _notes_cells(buf) -> list[str]:
    """The note cells as stored, styling included."""
    return [row[1] for row in buf.displayed_rows]


def _data(buf) -> list[list[str]]:
    """Displayed rows without the trailing arrival-time cell, if shown."""
    names = [
        c.name
        for c in sorted(buf.current_columns, key=lambda c: c.render_position)
        if not c.hidden
    ]
    return [list(row[: len(names)]) for row in buf.displayed_rows]


class _Session:
    """An app over a file of awkward cells."""

    def __init__(self, kind: str = "csv", lines: list[str] | None = None):
        self.kind = kind
        self.lines = lines

    async def __aenter__(self):
        self._dir = tempfile.TemporaryDirectory()
        lines, delimiter = _input(self.kind)
        self.path = _write(self._dir.name, self.lines or lines, f"data.{self.kind}")
        self.app, stream = _app(self.path, delimiter)
        self._ctx = self.app.run_test(size=SIZE)
        self.pilot = await self._ctx.__aenter__()
        threading.Thread(target=stream.run, daemon=True).start()
        await _settle(self.pilot, self.app)
        return self

    async def __aexit__(self, *exc):
        await self._ctx.__aexit__(*exc)
        self._dir.cleanup()

    @property
    def buf(self):
        return self.app._get_current_buffer()

    async def view(self, spec: dict):
        return await _spec(self.pilot, self.app, spec)


class TestCellsAreKeptAsRead:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["csv", "tsv", "json", "regex", "raw"])
    async def test_every_input_format(self, kind):
        async with _Session(kind) as s:
            assert _notes(s.buf) == AWKWARD
            drawn = _drawn(s.buf)
            for text in AWKWARD:
                assert text in drawn

    @pytest.mark.asyncio
    async def test_grouping_keeps_keys_that_differ_only_in_brackets_apart(self):
        async with _Session() as s:
            grouped = await s.view({"unique": ["note"]})
            counts = {row[1]: int(row[0]) for row in grouped.displayed_rows}
            assert counts == Counter(AWKWARD)

    @pytest.mark.asyncio
    async def test_sorting_uses_the_whole_cell(self):
        async with _Session() as s:
            ordered = await s.view({"sort": "note"})
            notes = [row[1] for row in ordered.displayed_rows]
            assert sorted(notes) == sorted(AWKWARD)
            # arr[0] twice, then arr[1]: the index is part of the key
            at = notes.index("arr[0]")
            assert notes[at : at + 3] == ["arr[0]", "arr[0]", "arr[1]"]

    @pytest.mark.asyncio
    async def test_filters_and_expressions_see_the_brackets(self):
        async with _Session() as s:
            root = s.buf
            anchored = await s.view(
                {"filters": [{"column": "note", "pattern": r"^\[a\]"}]}
            )
            assert [row[1] for row in anchored.displayed_rows] == ["[a]x"]
            s.app.curr_buffer_idx = s.app.buffers.index(root)
            exact = await s.view({"where": 'note == "arr[0]"'})
            assert [row[1] for row in exact.displayed_rows] == ["arr[0]", "arr[0]"]

    @pytest.mark.asyncio
    async def test_written_output_is_the_input(self):
        async with _Session() as s:
            out = s.path + ".out.csv"
            write_buffer(s.buf, out)
            with open(out, newline="") as f:
                rows = list(csv.reader(f))
            assert [row[1] for row in rows[1:]] == AWKWARD

    def test_batch_output_is_the_input(self, tmp_path):
        lines, _ = _input("csv")
        path = _write(str(tmp_path), lines, "data.csv")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            _run_batch_inner(
                CliArgs(
                    delimiter=None,
                    filters=[],
                    unique_keys=set(),
                    sort_by=None,
                    filename=path,
                )
            )
        rows = list(csv.reader(io.StringIO(out.getvalue())))
        assert [row[1] for row in rows[1:]] == AWKWARD

    @pytest.mark.asyncio
    async def test_a_json_list_stays_valid_json(self):
        lines = [json.dumps({"id": 1, "tags": ["a", "b"], "at": {"k": [1]}})]
        async with _Session("json", lines) as s:
            row = _data(s.buf)[0]
            assert json.loads(row[1]) == ["a", "b"]
            assert json.loads(row[2]) == {"k": [1]}

    @pytest.mark.asyncio
    async def test_column_names_keep_their_brackets(self):
        lines = ["name,size [MB],tag[0]", "a,10,[x]", "b,9,[y]", "c,100,[x]"]
        async with _Session("csv", lines) as s:
            root = s.buf
            assert [c.name for c in root.current_columns][:3] == [
                "name",
                "size [MB]",
                "tag[0]",
            ]
            ordered = await s.view({"sort": "size [MB]", "sort_desc": True})
            assert [row[0] for row in ordered.displayed_rows] == ["c", "a", "b"]
            s.app.curr_buffer_idx = s.app.buffers.index(root)
            grouped = await s.view({"unique": ["tag[0]"]})
            assert [row[:2] for row in grouped.displayed_rows] == [
                ["2", "[x]"],
                ["1", "[y]"],
            ]


class TestHighlightsLeaveTheTextAlone:
    @pytest.mark.asyncio
    async def test_search(self):
        async with _Session() as s:
            buf = s.buf
            buf._perform_search(r"\[|b")
            await _settle(s.pilot, s.app)
            assert _notes(buf) == AWKWARD
            styled = [c for c in _notes_cells(buf) if type(c) is StyledCell]
            assert len(styled) == sum(1 for t in AWKWARD if re.search(r"\[|b", t))
            drawn = _drawn(buf)
            for text in AWKWARD:
                assert text in drawn
            assert s.app._exception is None

    @pytest.mark.asyncio
    async def test_pinned_highlights(self):
        async with _Session() as s:
            buf = s.buf
            buf.regex_highlights.append(Highlight(re.compile(r"\]"), "#ff5555"))
            buf.regex_highlights.append(Highlight(re.compile("e"), "reverse"))
            buf._deferred_update_table(reason="Highlighting")
            await _settle(s.pilot, s.app)
            assert _notes(buf) == AWKWARD
            cell = _notes_cells(buf)[AWKWARD.index("[red]")]
            assert cell.spans == ((4, 5, "#ff5555"), (2, 3, "reverse"))
            assert "[red]" in _drawn(buf)

    @pytest.mark.asyncio
    async def test_the_cell_under_the_cursor_is_plain_text(self):
        async with _Session() as s:
            buf = s.buf
            buf._perform_search("ERROR")
            await _settle(s.pilot, s.app)
            view = buf.query_one(".nless-view")
            view.move_cursor(row=0, column=1)
            cell = view.get_cell_at(view.cursor_coordinate)
            assert cell == "[ERROR] disk"
            assert type(cell) is str

    @pytest.mark.asyncio
    async def test_new_rows_are_marked_until_the_marks_are_cleared(self):
        async with _Session() as s:
            buf = s.buf
            buf._initial_load_done = True
            buf.add_logs([f"{len(AWKWARD)},[new] row"])
            await _settle(s.pilot, s.app)
            last = buf.displayed_rows[-1]
            assert last[1] == "[new] row"
            assert last[1].base == buf._get_theme().highlight
            assert "[new] row" in _drawn(buf)
            view = buf.query_one(".nless-view")
            green = Style.parse(buf._get_theme().highlight).color
            drawn_new = [
                seg
                for y in range(len(view.rows) + 2)
                for seg in view.render_line(y)
                if "[new] row" in seg.text
            ]
            assert drawn_new and all(seg.style.color == green for seg in drawn_new)

            buf.action_reset_highlights()
            await s.pilot.pause()
            assert buf.displayed_rows[-1][1] == "[new] row"
            assert type(buf.displayed_rows[-1][1]) is str
            view = buf.query_one(".nless-view")
            assert type(view.rows[-1][1]) is str

    @pytest.mark.asyncio
    async def test_an_updated_group_keeps_its_key(self):
        async with _Session() as s:
            grouped = await s.view({"unique": ["note"]})
            grouped._initial_load_done = True
            grouped.add_logs([f"{len(AWKWARD)},arr[1]"])
            await _settle(s.pilot, s.app)
            counts = {row[1]: int(row[0]) for row in grouped.displayed_rows}
            assert counts == Counter(AWKWARD + ["arr[1]"])
            assert "arr[1]" in _drawn(grouped)
