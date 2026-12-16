"""Unit tests for pure data-processing helpers in nless.dataprocessing."""

import re

from nless.dataprocessing import (
    count_highlighted_rows,
    build_composite_key,
    coerce_sort_key,
    coerce_to_numeric,
    find_sorted_insert_index,
    sorted_tie_range,
    highlight_regex_patterns,
    highlight_search_matches,
    infer_column_type,
    matches_all_filters,
    update_dedup_indices_after_insertion,
    update_dedup_indices_after_removal,
    update_sort_keys_for_line,
)
from nless.types import ColumnType, Filter, Highlight


class TestCoerceToNumeric:
    def test_integer_passthrough(self):
        assert coerce_to_numeric(42) == 42

    def test_float_string(self):
        assert coerce_to_numeric("3.14") == 3.14

    def test_integer_string(self):
        assert coerce_to_numeric("100") == 100.0

    def test_non_numeric_string(self):
        assert coerce_to_numeric("hello") == "hello"

    def test_scientific_notation(self):
        assert coerce_to_numeric("1e10") == 1e10

    def test_negative_number(self):
        assert coerce_to_numeric("-42") == -42.0

    def test_empty_string(self):
        assert coerce_to_numeric("") == ""

    def test_whitespace_string(self):
        assert coerce_to_numeric(" 42 ") == " 42 "

    def test_infinity_treated_as_string(self):
        assert coerce_to_numeric("inf") == "inf"

    def test_none_passthrough(self):
        assert coerce_to_numeric(None) is None


class TestCoerceSortKey:
    def test_integer_string(self):
        assert coerce_sort_key("42") == 42

    def test_float_string(self):
        assert coerce_sort_key("3.14") == 3.14

    def test_plain_string(self):
        assert coerce_sort_key("abc") == "abc"

    def test_empty_string(self):
        assert coerce_sort_key("") == ""


class TestBuildCompositeKey:
    def _lookup(self, col_name, render_position):
        return {"name": 0, "city": 1}.get(col_name)

    def test_single_column(self):
        key = build_composite_key(["Alice", "NYC"], {"name"}, self._lookup)
        assert key == ("Alice",)

    def test_multiple_columns(self):
        key = build_composite_key(["Alice", "NYC"], {"name", "city"}, self._lookup)
        # Order depends on set iteration, but both values present
        assert set(key) == {"Alice", "NYC"}
        assert len(key) == 2

    def test_missing_column(self):
        key = build_composite_key(["Alice", "NYC"], {"missing"}, self._lookup)
        assert key == ()

    def test_a_delimiter_inside_a_cell_does_not_merge_groups(self):
        names = {"name", "city"}
        one = build_composite_key(["a,b", "c"], names, self._lookup)
        other = build_composite_key(["a", "b,c"], names, self._lookup)
        assert one != other


class TestFindSortedInsertIndex:
    def _lookup(self, col_name, render_position):
        return 0

    def test_no_sort_column(self):
        idx = find_sorted_insert_index(["x"], [], None, False, self._lookup, 5)
        assert idx == 5

    def test_ascending_insert(self):
        idx = find_sorted_insert_index(
            ["3"], [1, 2, 4, 5], "col", False, self._lookup, 4
        )
        assert idx == 2

    def test_reverse_insert(self):
        idx = find_sorted_insert_index(
            ["3"], [1, 2, 4, 5], "col", True, self._lookup, 4
        )
        assert idx == 2  # len(sort_keys) - bisect_left = 4 - 2 = 2

    def test_ascending_tie_goes_after_the_rows_it_ties_with(self):
        # A full (stable) sort leaves equal rows in arrival order, so a row
        # inserted later must land after its ties, not before them.
        idx = find_sorted_insert_index(
            ["2"], [1, 2, 2, 5], "col", False, self._lookup, 4
        )
        assert idx == 3

    def test_descending_tie_goes_after_the_rows_it_ties_with(self):
        # Displayed 5, 2, 2, 1: the new 2 goes below the two already shown.
        idx = find_sorted_insert_index(
            ["2"], [1, 2, 2, 5], "col", True, self._lookup, 4
        )
        assert idx == 3

    def test_tie_range(self):
        args = (["2"], [1, 2, 2, 5], "col")
        assert sorted_tie_range(*args, False, self._lookup, 4) == (1, 3)
        assert sorted_tie_range(*args, True, self._lookup, 4) == (1, 3)
        assert sorted_tie_range(["3"], [1, 2, 2, 5], "col", True, self._lookup, 4) == (
            1,
            1,
        )
        # With no sort every row ties.
        assert sorted_tie_range(["x"], [], None, False, self._lookup, 7) == (0, 7)

    def test_numeric_coercion(self):
        idx = find_sorted_insert_index(
            ["10"], [2, 5, 20], "col", False, self._lookup, 3
        )
        assert idx == 2


class TestUpdateDedupIndices:
    def test_removal_shifts_down(self):
        mapping = {"a": 0, "b": 2, "c": 4}
        update_dedup_indices_after_removal(mapping, 1)
        assert mapping == {"a": 0, "b": 1, "c": 3}

    def test_removal_no_shift_below(self):
        mapping = {"a": 0, "b": 1}
        update_dedup_indices_after_removal(mapping, 5)
        assert mapping == {"a": 0, "b": 1}

    def test_insertion_shifts_up(self):
        mapping = {"a": 0, "b": 1, "c": 3}
        update_dedup_indices_after_insertion(mapping, "new", 1)
        assert mapping["a"] == 0
        assert mapping["b"] == 2
        assert mapping["c"] == 4
        assert mapping["new"] == 1


class TestUpdateSortKeysForLine:
    def _lookup(self, col_name, render_position):
        return 0

    def test_no_sort_column_is_noop(self):
        keys = [1, 2, 3]
        update_sort_keys_for_line(["x"], None, None, keys, self._lookup)
        assert keys == [1, 2, 3]

    def test_insert_new_key(self):
        keys = [1, 3, 5]
        update_sort_keys_for_line(["4"], None, "col", keys, self._lookup)
        assert keys == [1, 3, 4, 5]

    def test_replace_old_key(self):
        keys = [1, 3, 5]
        update_sort_keys_for_line(["4"], ["3"], "col", keys, self._lookup)
        assert keys == [1, 4, 5]


class TestHighlightSearchMatches:
    def test_no_search_term(self):
        rows = [["a", "b"], ["c", "d"]]
        result, matches = highlight_search_matches(rows, None, 0)
        assert result == rows
        assert matches == []

    def test_highlights_matching_cells(self):
        rows = [["hello", "world"]]
        pattern = re.compile("hello", re.IGNORECASE)
        result, matches = highlight_search_matches(rows, pattern, 0)
        assert result[0][0] == "hello"  # the text itself is untouched
        assert result[0][0].spans == ((0, 5, "reverse"),)
        assert matches == [(0, 0)]

    def test_skips_fixed_columns(self):
        rows = [["hello", "world"]]
        pattern = re.compile("hello", re.IGNORECASE)
        result, matches = highlight_search_matches(rows, pattern, 1)
        assert result[0][0] == "hello"  # Not highlighted (fixed column)
        assert matches == []

    def test_row_offset(self):
        rows = [["foo", "bar"]]
        pattern = re.compile("foo")
        result, matches = highlight_search_matches(rows, pattern, 0, row_offset=5)
        assert matches == [(5, 0)]

    def test_multiple_matches(self):
        rows = [["a", "b"], ["a", "c"]]
        pattern = re.compile("a")
        result, matches = highlight_search_matches(rows, pattern, 0)
        assert len(matches) == 2
        assert matches[0] == (0, 0)
        assert matches[1] == (1, 0)

    def test_custom_search_match_style(self):
        rows = [["hello", "world"]]
        pattern = re.compile("hello", re.IGNORECASE)
        result, matches = highlight_search_matches(
            rows, pattern, 0, search_match_style="#fff on #ff9e64"
        )
        assert result[0][0].spans == ((0, 5, "#fff on #ff9e64"),)
        assert matches == [(0, 0)]


class TestHighlightRegexPatterns:
    NAMES = ["status", "note"]

    def test_a_whole_row_is_colored_under_its_matches(self):
        rows = [["503", "a 503 b"], ["200", "fine"]]
        highlights = [
            Highlight(re.compile("b"), "cyan"),
            Highlight(re.compile("^5"), "red", column="status", whole_row=True),
        ]
        result = highlight_regex_patterns(rows, highlights, 1, self.NAMES)
        # The pinned first column is part of the row
        assert result[0][0].spans == ((0, 3, "red"),)
        assert result[0][1].spans == ((0, 7, "red"), (6, 7, "cyan"))
        assert result[1] == ["200", "fine"]
        assert all(type(c) is str for c in result[1])

    def test_a_column_highlight_looks_nowhere_else(self):
        rows = [["200", "503 earlier"], ["503", "down"]]
        h = Highlight(re.compile("503"), "red", column="status")
        result = highlight_regex_patterns(rows, [h], 0, self.NAMES)
        assert type(result[0][1]) is str
        assert result[1][0].spans == ((0, 3, "red"),)
        assert count_highlighted_rows(rows, h, self.NAMES) == 1
        # While the column is hidden there is nothing to match
        assert count_highlighted_rows(rows, h, ["other", "note"]) == 0

    def test_empty_patterns_returns_original(self):
        rows = [["a", "b"], ["c", "d"]]
        result = highlight_regex_patterns(rows, [], 0)
        assert result is rows  # No copy when empty

    def test_single_pattern(self):
        rows = [["hello", "world"]]
        pattern = re.compile("hello")
        result = highlight_regex_patterns(rows, [Highlight(pattern, "#ff5555")], 0)
        assert result[0] == ["hello", "world"]
        assert result[0][0].spans == ((0, 5, "#ff5555"),)
        assert type(result[0][1]) is str

    def test_multiple_patterns(self):
        rows = [["hello world", "foo"]]
        patterns = [
            Highlight(re.compile("hello"), "#ff5555"),
            Highlight(re.compile("world"), "#ffb86c"),
        ]
        result = highlight_regex_patterns(rows, patterns, 0)
        assert result[0][0] == "hello world"
        assert result[0][0].spans == ((0, 5, "#ff5555"), (6, 11, "#ffb86c"))

    def test_skips_fixed_columns(self):
        rows = [["hello", "world"]]
        pattern = re.compile("hello")
        result = highlight_regex_patterns(rows, [Highlight(pattern, "#ff5555")], 1)
        assert result[0][0] == "hello"  # Fixed column not highlighted

    def test_multiple_rows(self):
        rows = [["ERROR foo", "bar"], ["baz", "ERROR qux"]]
        pattern = re.compile("ERROR")
        result = highlight_regex_patterns(rows, [Highlight(pattern, "#ff5555")], 0)
        assert result[0][0].spans == ((0, 5, "#ff5555"),)
        assert result[1][1].spans == ((0, 5, "#ff5555"),)

    def test_no_match_unchanged(self):
        rows = [["abc", "def"]]
        pattern = re.compile("xyz")
        result = highlight_regex_patterns(rows, [Highlight(pattern, "#ff5555")], 0)
        assert result[0] == ["abc", "def"]

    def test_partial_match(self):
        rows = [["foobar", "baz"]]
        pattern = re.compile("bar")
        result = highlight_regex_patterns(rows, [Highlight(pattern, "#ff5555")], 0)
        assert result[0][0] == "foobar"
        assert result[0][0].spans == ((3, 6, "#ff5555"),)

    def test_one_highlight_does_not_change_what_another_matches(self):
        # "e" must match the cell's own letters, not the name of a style
        # that an earlier highlight added.
        rows = [["red"]]
        patterns = [
            Highlight(re.compile("r"), "reverse"),
            Highlight(re.compile("e"), "#ff5555"),
        ]
        result = highlight_regex_patterns(rows, patterns, 0)
        assert result[0][0] == "red"
        assert result[0][0].spans == ((0, 1, "reverse"), (1, 2, "#ff5555"))

    def test_brackets_in_the_data_are_matched_as_text(self):
        rows = [["[ERROR] arr[0] [/b]"]]
        result = highlight_regex_patterns(
            rows, [Highlight(re.compile(r"\[\w+\]"), "red")], 0
        )
        assert result[0][0] == "[ERROR] arr[0] [/b]"
        assert result[0][0].spans == ((0, 7, "red"), (11, 14, "red"))


class TestMatchesAllFilters:
    def _lookup(self, col_name, render_position):
        return {"name": 0, "city": 1}.get(col_name)

    def test_no_filters(self):
        assert matches_all_filters(["a", "b"], [], self._lookup) is True

    def test_any_column_match(self):
        f = Filter(column=None, pattern=re.compile("alice", re.IGNORECASE))
        assert matches_all_filters(["Alice", "NYC"], [f], self._lookup) is True

    def test_any_column_no_match(self):
        f = Filter(column=None, pattern=re.compile("bob", re.IGNORECASE))
        assert matches_all_filters(["Alice", "NYC"], [f], self._lookup) is False

    def test_specific_column_match(self):
        f = Filter(column="name", pattern=re.compile("alice", re.IGNORECASE))
        assert matches_all_filters(["Alice", "NYC"], [f], self._lookup) is True

    def test_specific_column_no_match(self):
        f = Filter(column="name", pattern=re.compile("bob", re.IGNORECASE))
        assert matches_all_filters(["Alice", "NYC"], [f], self._lookup) is False

    def test_exclude_filter(self):
        f = Filter(
            column="name", pattern=re.compile("alice", re.IGNORECASE), exclude=True
        )
        assert matches_all_filters(["Alice", "NYC"], [f], self._lookup) is False

    def test_unknown_column(self):
        f = Filter(column="unknown", pattern=re.compile("x"))
        assert matches_all_filters(["a", "b"], [f], self._lookup) is False

    def test_brackets_are_part_of_the_text(self):
        f = Filter(column="name", pattern=re.compile(r"^\[bold\]"))
        assert (
            matches_all_filters(["[bold]Alice[/bold]", "NYC"], [f], self._lookup)
            is True
        )

    def test_adjust_for_count(self):
        def lookup(col_name, render_position):
            return {"name": 1}.get(col_name)

        f = Filter(column="name", pattern=re.compile("Alice"))
        # With adjust_for_count and has_unique_columns, col_idx is decremented
        assert (
            matches_all_filters(
                ["Alice", "NYC"],
                [f],
                lookup,
                adjust_for_count=True,
                has_unique_columns=True,
            )
            is True
        )


class TestThousandsSeparators:
    def test_sort_by_value_among_other_numbers(self):
        cells = ["1,200", "900", "", "12,34", "-1,000", "1,000,000", "1100.5", "n/a"]
        ordered = sorted(cells, key=lambda c: coerce_sort_key(c, ColumnType.NUMERIC))
        assert ordered == [
            "", "-1,000", "900", "1100.5", "1,200", "1,000,000", "12,34", "n/a",
        ]  # fmt: skip

    def test_large_integers_keep_every_digit(self):
        low, high = "9,007,199,254,740,992", "9,007,199,254,740,993"
        assert coerce_sort_key(low) < coerce_sort_key(high)

    def test_make_a_column_numeric(self):
        assert infer_column_type(["1,200", "3,400", "15"]) is ColumnType.NUMERIC
        assert infer_column_type(["1,2", "3,4", "12,34"]) is ColumnType.STRING
