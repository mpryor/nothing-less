"""Ex-mode command dispatcher for NlessApp."""

from __future__ import annotations

import difflib
import logging
import re
import threading
from typing import TYPE_CHECKING

from .accounting import account_buffer
from .aggregates import (
    AggregateError,
    add_group_aggregate,
    check_group_aggregate,
    left_out_messages,
    parse_aggregate,
    split_aggregates,
)
from .app_substitute import _parse_substitution, apply_substitution
from .control import (
    add_expr_column,
    add_where_filter,
    check_expr_column,
    expr_resolver,
)
from .expr import ExprError, compile_condition
from .operations import handle_mark_unique
from .timebucket import WindowError, format_window, parse_window
from .types import UpdateReason

logger = logging.getLogger(__name__)

# ``name = expression``; the name may be quoted to hold spaces.
_LET_RE = re.compile(
    r"""\s*(?:`([^`]+)`|"([^"]+)"|([^\s=`"]+))\s*=(?![=~])\s*(\S.*)""", re.DOTALL
)

if TYPE_CHECKING:
    from .app import NlessApp
    from .autocomplete import AutocompleteInput


# Command alias map: alias → canonical name
_COMMAND_ALIASES: dict[str, str] = {
    "sort": "sort",
    "mark": "mark",
    "marks": "marks",
    "delmark": "delmark",
    "delmarks": "delmark",
    "delmarks!": "delmarks!",
    "filter": "filter",
    "f": "filter",
    "exclude": "exclude",
    "e": "exclude",
    "where": "where",
    "recipe": "recipe",
    "let": "let",
    "agg": "agg",
    "aggregate": "agg",
    "bucket": "bucket",
    "add-column": "let",
    "addcol": "let",
    "w": "write",
    "write": "write",
    "o": "open",
    "open": "open",
    "q": "quit",
    "q!": "quit!",
    "quit": "quit",
    "quit!": "quit!",
    "delim": "delim",
    "delimiter": "delim",
    "set": "set",
    "help": "help",
    "clear": "clear",
    "reset": "clear",
    "cols": "cols",
    "columns": "cols",
    "type": "type",
}


def _is_substitution(text: str) -> bool:
    """Check if text looks like a substitution command (s + non-alnum separator)."""
    if len(text) < 4 or text[0] != "s":
        return False
    sep = text[1]
    return not sep.isalnum() and sep != " "


class ExModeMixin:
    """Mixin providing ex-mode command dispatching for NlessApp."""

    def action_exmode(self: NlessApp) -> None:
        """Open the ex-mode command prompt."""
        from .suggestions import ExModeSuggestionProvider

        self._create_prompt(
            "Ex command (s/, sort, filter, where, let, w, q, help, ...)",
            "exmode_input",
            provider=ExModeSuggestionProvider(self),
            prefix=":",
        )

    def _keep_exmode_open(
        self: NlessApp, event: AutocompleteInput.Submitted, input_value: str
    ) -> None:
        """Keep ex mode open with the current value after an error."""
        ac = event.input
        ac.value = ":" + input_value
        ac._input.cursor_position = len(ac._input.value)
        ac._input.focus()

    def handle_exmode_submitted(
        self: NlessApp, event: AutocompleteInput.Submitted
    ) -> None:
        input_value = event.value.strip()

        if not input_value:
            event.input.remove()
            return

        # Jump to line number or percentage
        if input_value.endswith("%") and input_value[:-1].isdigit():
            event.input.remove()
            pct = int(input_value[:-1])
            curr_buffer = self._get_current_buffer()
            data_table = curr_buffer.query_one(".nless-view")
            total = data_table.row_count
            row = max(0, min(total - 1, round(total * pct / 100)))
            data_table.move_cursor(row=row)
            return
        if input_value.isdigit():
            event.input.remove()
            row = int(input_value) - 1
            curr_buffer = self._get_current_buffer()
            data_table = curr_buffer.query_one(".nless-view")
            data_table.move_cursor(row=max(0, row))
            return

        # Check for substitution syntax first
        if _is_substitution(input_value):
            parsed = _parse_substitution(input_value)
            if parsed is None:
                self.notify(
                    "Invalid substitution. Use s/pattern/replacement/[gi]",
                    severity="error",
                )
                self._keep_exmode_open(event, input_value)
                return
            event.input.remove()
            pat, repl, all_columns = parsed
            apply_substitution(self, pat, repl, all_columns)
            return

        # Split into command and args
        parts = input_value.split(None, 1)
        cmd_str = parts[0]
        args_str = parts[1] if len(parts) > 1 else ""

        canonical = _COMMAND_ALIASES.get(cmd_str)
        if canonical is None:
            matches = difflib.get_close_matches(
                cmd_str, _COMMAND_ALIASES.keys(), n=2, cutoff=0.6
            )
            if matches:
                hint = ", ".join(matches)
                self.notify(
                    f"Unknown command: {cmd_str}. Did you mean: {hint}?",
                    severity="error",
                )
            else:
                self.notify(f"Unknown command: {cmd_str}", severity="error")
            self._keep_exmode_open(event, input_value)
            return

        handler = _COMMAND_HANDLERS.get(canonical)
        if handler:
            result = handler(self, args_str)
            if result is False:
                self._keep_exmode_open(event, input_value)
                return

        event.input.remove()

    @staticmethod
    def _split_col_args(args: str) -> tuple[str, str]:
        """Split args into (column_name, rest) supporting quoted column names.

        Handles: `"multi word" pattern` and `col pattern`.
        """
        stripped = args.strip()
        if stripped.startswith('"'):
            close = stripped.find('"', 1)
            if close > 0:
                col = stripped[1:close]
                rest = stripped[close + 1 :].strip()
                return col, rest
        parts = stripped.split(None, 1)
        return parts[0] if parts else "", parts[1] if len(parts) > 1 else ""

    def _find_column(self: NlessApp, col_name: str) -> object | None:
        """Find a column by name, returning the Column object or None."""
        curr_buffer = self._get_current_buffer()
        col_name_lower = col_name.lower()
        for col in curr_buffer.current_columns:
            if col.name.lower() == col_name_lower:
                return col
        return None

    def _column_names_list(self: NlessApp) -> list[str]:
        """Return visible column names for fuzzy matching."""
        curr_buffer = self._get_current_buffer()
        return [c.name for c in curr_buffer.current_columns if not c.hidden]

    def _notify_column_not_found(self: NlessApp, col_name: str) -> None:
        """Notify column not found with fuzzy suggestions."""
        names = self._column_names_list()
        matches = difflib.get_close_matches(col_name, names, n=2, cutoff=0.6)
        if matches:
            hint = ", ".join(matches)
            self.notify(
                f"Column not found: {col_name}. Did you mean: {hint}?",
                severity="error",
            )
        else:
            self.notify(f"Column not found: {col_name}", severity="error")

    def _cmd_sort(self: NlessApp, args: str) -> bool | None:
        """Sort by column name, optionally with asc/desc direction."""
        stripped = args.strip()
        if not stripped:
            self.notify("Usage: sort <column> [asc|desc]", severity="error")
            return False

        # Handle quoted column names
        if stripped.startswith('"'):
            col_name, rest = self._split_col_args(stripped)
            direction = rest.lower() if rest.lower() in ("asc", "desc") else None
        else:
            parts = stripped.split()
            direction = None
            if len(parts) >= 2 and parts[-1].lower() in ("asc", "desc"):
                direction = parts[-1].lower()
                col_name = " ".join(parts[:-1])
            else:
                col_name = " ".join(parts)

        curr_buffer = self._get_current_buffer()
        target_col = self._find_column(col_name)

        if target_col is None:
            self._notify_column_not_found(col_name)
            return False

        sort_name = target_col.name

        with curr_buffer._try_lock("sort") as acquired:
            if not acquired:
                return None

            if direction is not None:
                # Explicit direction
                curr_buffer.query.sort_column = sort_name
                curr_buffer.query.sort_reverse = direction == "desc"
                target_col.labels.discard("▲")
                target_col.labels.discard("▼")
                target_col.labels.add("▼" if direction == "desc" else "▲")
            else:
                # Cycle: none → asc → desc → none
                if (
                    curr_buffer.query.sort_column == sort_name
                    and curr_buffer.query.sort_reverse
                ):
                    curr_buffer.query.sort_column = None
                    target_col.labels.discard("▲")
                    target_col.labels.discard("▼")
                elif (
                    curr_buffer.query.sort_column == sort_name
                    and not curr_buffer.query.sort_reverse
                ):
                    curr_buffer.query.sort_reverse = True
                    target_col.labels.discard("▲")
                    target_col.labels.add("▼")
                else:
                    curr_buffer.query.sort_column = sort_name
                    curr_buffer.query.sort_reverse = False
                    target_col.labels.discard("▼")
                    target_col.labels.add("▲")

            # Remove sort indicators from other columns
            for col in curr_buffer.current_columns:
                if col.name != target_col.name:
                    col.labels.discard("▲")
                    col.labels.discard("▼")

        curr_buffer._deferred_update_table(reason=UpdateReason.SORT)
        return None

    def _cmd_filter(self: NlessApp, args: str) -> bool | None:
        """Filter by column and pattern."""
        col_name, pattern = self._split_col_args(args)
        if not col_name or not pattern:
            self.notify("Usage: filter <column> <pattern>", severity="error")
            return False
        col = self._find_column(col_name)
        if col is None:
            self._notify_column_not_found(col_name)
            return False
        self._perform_filter(pattern, col.name)
        return None

    def _cmd_exclude(self: NlessApp, args: str) -> bool | None:
        """Exclude by column and pattern."""
        col_name, pattern = self._split_col_args(args)
        if not col_name or not pattern:
            self.notify("Usage: exclude <column> <pattern>", severity="error")
            return False
        col = self._find_column(col_name)
        if col is None:
            self._notify_column_not_found(col_name)
            return False
        self._perform_filter(pattern, col.name, exclude=True)
        return None

    def _cmd_where(self: NlessApp, args: str) -> bool | None:
        """Filter rows by an expression over their columns."""
        source = args.strip()
        if not source:
            self.notify(
                "Usage: where <condition>, e.g. where latency > 500 && status != 200",
                severity="error",
            )
            return False
        try:
            compile_condition(source, expr_resolver(self._get_current_buffer()))
        except ExprError as e:
            self.notify(f"where: {e}", severity="error")
            return False

        self._copy_buffer_async(
            lambda new_buffer: add_where_filter(new_buffer, source),
            f"+w:{source}",
            after_add_fn=self._warn_not_evaluated,
            reason=UpdateReason.FILTER,
            done_reason="Filtered",
        )
        return None

    def _cmd_let(self: NlessApp, args: str) -> bool | None:
        """Add a column computed from other columns by an expression."""
        m = _LET_RE.fullmatch(args)
        if m is None:
            self.notify(
                "Usage: let <name> = <expression>, e.g. let seconds = latency / 1000",
                severity="error",
            )
            return False
        name = m.group(1) or m.group(2) or m.group(3)
        source = m.group(4).strip()
        try:
            check_expr_column(self._get_current_buffer(), name, source)
        except ExprError as e:
            self.notify(f"let: {e}", severity="error")
            return False

        self._copy_buffer_async(
            lambda new_buffer: add_expr_column(new_buffer, name, source),
            f"+c:{name}",
            after_add_fn=self._warn_not_evaluated,
            reason=UpdateReason.LOADING,
            done_reason="Column added",
        )
        return None

    def _cmd_agg(self: NlessApp, args: str) -> bool | None:
        """Add per-group aggregate columns to a grouped view."""
        usage = (
            "Usage: agg <function>(<column>), ... with sum, avg, min, max or "
            "distinct, e.g. agg sum(amount), avg(amount)"
        )
        texts = split_aggregates(args)
        if not texts:
            self.notify(usage, severity="error")
            return False
        try:
            aggregates = [parse_aggregate(t) for t in texts]
            if len({a.name for a in aggregates}) != len(aggregates):
                raise AggregateError("the same aggregate is listed twice")
            for agg in aggregates:
                check_group_aggregate(self._get_current_buffer(), agg)
        except AggregateError as e:
            self.notify(f"agg: {e}", severity="error")
            return False

        def setup(new_buffer) -> None:
            for agg in aggregates:
                add_group_aggregate(new_buffer, agg)

        self._copy_buffer_async(
            setup,
            f"+a:{','.join(a.name for a in aggregates)}",
            after_add_fn=self._warn_left_out,
            reason=UpdateReason.LOADING,
            done_reason="Aggregated",
        )
        return None

    def _cmd_bucket(self: NlessApp, args: str) -> bool | None:
        """Group the rows into time windows by a column of timestamps.

        ``bucket time 5m`` adds the column ``time_5m``, the start of the
        five-minute window each row's time falls in, and groups by it in
        time order.  It is ``let`` and a group key in one step, so counts,
        aggregates, opening a group, row accounting and recipes all work as
        they do for any other grouped view.  ``bucket _arrival 1m`` goes by
        when each row was read, for input without a timestamp of its own.
        """
        stripped = args.strip()
        if stripped.startswith('"'):
            col_name, size = self._split_col_args(stripped)
        else:
            col_name, _, size = stripped.rpartition(" ")
        col_name = col_name.strip()
        if not col_name or not size:
            self.notify(
                "Usage: bucket <column> <size>, e.g. bucket time 5m",
                severity="error",
            )
            return False
        col = self._find_column(col_name)
        if col is None:
            self._notify_column_not_found(col_name)
            return False
        try:
            window = format_window(parse_window(size))
            if col.aggregate is not None:
                raise ExprError(f"'{col.name}' is worked out per group")
            name = f"{col.name}_{window}"
            ref = col.name
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.]*", ref):
                ref = f"`{ref}`"
            source = f"bucket({ref}, '{window}')"
            check_expr_column(self._get_current_buffer(), name, source)
        except (WindowError, ExprError) as e:
            self.notify(f"bucket: {e}", severity="error")
            return False

        def setup(new_buffer) -> None:
            add_expr_column(new_buffer, name, source)
            handle_mark_unique(new_buffer, name)
            new_buffer.query.sort_column = name
            new_buffer.query.sort_reverse = False
            for column in new_buffer.current_columns:
                column.labels.discard("▲")
                column.labels.discard("▼")
                if column.name == name:
                    column.labels.add("▲")

        self._copy_buffer_async(
            setup,
            f"+b:{name}",
            after_add_fn=self._warn_not_evaluated,
            reason=UpdateReason.LOADING,
            done_reason="Grouped into time buckets",
        )
        return None

    def _warn_left_out(self: NlessApp, buffer) -> None:
        """Say so when a sum, average, minimum or maximum left cells out.

        A total that skipped ``1,200`` or ``N/A`` is not the total of the
        column, and the table alone cannot show that.  Empty cells are only
        listed in the row accounting.  Uses its recount, off the UI thread.
        """

        def run() -> None:
            try:
                result = account_buffer(buffer, self.call_from_thread)
            except Exception:
                logger.debug("aggregate check failed", exc_info=True)
                return
            messages = [
                message
                for entry in result.get("aggregates", [])
                for message in left_out_messages(entry | {"empty": 0})
            ]
            if not messages:
                return
            try:
                self.call_from_thread(
                    self.notify,
                    "\n".join(messages) + "\nPress = for the full row accounting.",
                    title="Aggregates",
                    severity="warning",
                    timeout=15,
                )
            except RuntimeError:  # the app is shutting down
                pass

        threading.Thread(target=run, daemon=True).start()

    def _warn_not_evaluated(self: NlessApp, buffer) -> None:
        """Say so when an expression could not be evaluated for some rows.

        Those rows are left out by ``:where`` and get an empty cell from
        ``:let``; neither should happen without the user hearing about it.
        Uses the row accounting recount, off the UI thread.
        """

        def run() -> None:
            try:
                result = account_buffer(buffer, self.call_from_thread)
            except Exception:
                logger.debug("expression check failed", exc_info=True)
                return
            messages = [
                f"{step['detail']}: {step['not_evaluated']:,} "
                f"row{'s' if step['not_evaluated'] != 1 else ''} could not be "
                "evaluated and were left out"
                for step in result["steps"]
                if step.get("not_evaluated")
            ]
            messages += [n for n in result["notes"] if "could not be evaluated" in n]
            if not messages:
                return
            try:
                self.call_from_thread(
                    self.notify,
                    "\n".join(messages) + "\nPress = for the full row accounting.",
                    title="Expression",
                    severity="warning",
                    timeout=15,
                )
            except RuntimeError:  # the app is shutting down
                pass

        threading.Thread(target=run, daemon=True).start()

    def _cmd_clear(self: NlessApp, args: str) -> None:
        """Reset sort, search, and column visibility."""
        from .types import MetadataColumn

        curr_buffer = self._get_current_buffer()
        with curr_buffer._try_lock("clear") as acquired:
            if not acquired:
                return
            curr_buffer.query.sort_column = None
            curr_buffer.query.sort_reverse = False
            curr_buffer.query.search_term = None
            curr_buffer.query.search_matches = []
            curr_buffer.query.current_match_index = -1
            # Remove sort indicators, restore column visibility and positions
            metadata_names = {mc.value for mc in MetadataColumn}
            for col in curr_buffer.current_columns:
                col.labels.discard("▲")
                col.labels.discard("▼")
                if col.name not in metadata_names or col.pinned:
                    col.hidden = False
                col.render_position = col.data_position
        curr_buffer._deferred_update_table(reason=UpdateReason.SORT)
        self.notify("Cleared sort, search, and column visibility")

    def _cmd_cols(self: NlessApp, args: str) -> None:
        """Show/hide columns. Uses pipe-separated names or 'all' to reset."""
        input_value = args.strip()
        if not input_value:
            self.action_filter_columns()
            return
        self._apply_column_filter(input_value)

    def _cmd_write(self: NlessApp, args: str) -> None:
        """Write buffer to file, or open prompt if no path given."""
        path = args.strip()
        if not path:
            self.action_write_to_file()
            return

        from threading import Thread

        from .operations import write_buffer

        current_buffer = self._get_current_buffer()

        def _write_and_notify():
            try:
                write_buffer(current_buffer, path)
                if path != "-":
                    self.call_from_thread(
                        lambda: current_buffer.notify(f"Wrote current view to {path}")
                    )
            except Exception as e:
                msg = str(e)
                self.call_from_thread(
                    lambda: current_buffer.notify(msg, severity="error")
                )

        Thread(target=_write_and_notify, daemon=True).start()

    def _cmd_recipe(self: NlessApp, args: str) -> None:
        """Export the current view as a recipe that `nless --replay` rebuilds."""
        from threading import Thread

        from .recipe import (
            RecipeError,
            default_recipe_path,
            export_buffer,
            save_recipe,
        )

        buf = self._get_current_buffer()
        names = self._get_tab_names(self._current_group)
        idx = self.buffers.index(buf)
        view = names[idx] if idx < len(names) else ""
        opened = getattr(buf.line_stream, "_opened_file", None)
        path = args.strip() or default_recipe_path(opened.name if opened else None)

        def _export():
            try:
                recipe = export_buffer(buf, self.call_from_thread, view)
                save_recipe(recipe, path)
            except (RecipeError, OSError) as e:
                msg = str(e)
                self.call_from_thread(
                    lambda: buf.notify(
                        msg, title="Recipe", severity="error", timeout=12
                    )
                )
                return
            out = recipe["output"]
            msg = (
                f"Wrote recipe to {path}: {out['rows']:,} rows from "
                f"{recipe['source']['lines']:,} lines, checked against the input.\n"
                f"Rebuild it with: nless --replay {path}"
            )
            self.call_from_thread(lambda: buf.notify(msg, title="Recipe", timeout=8))

        Thread(target=_export, daemon=True).start()

    def _cmd_open(self: NlessApp, args: str) -> None:
        """Open a file in a new group."""
        path = args.strip()
        if not path:
            self.action_open_file()
            return

        import os
        from threading import Thread

        from .buffer import NlessBuffer
        from .input import StdinLineStream
        from .types import CliArgs

        try:
            cli_args = CliArgs(
                delimiter=None,
                filters=[],
                unique_keys=set(),
                sort_by=None,
                filename=path,
            )
            line_stream = StdinLineStream(cli_args, file_name=path, new_fd=None)
            new_buffer = NlessBuffer(
                pane_id=self._get_new_pane_id(),
                cli_args=cli_args,
                line_stream=line_stream,
            )
            t = Thread(target=line_stream.run, daemon=True)
            t.start()
            file_icon = "\uf0f6" if self.demo_mode else "📄"
            self.run_worker(
                self.add_group(
                    f"{file_icon} {os.path.basename(path)}",
                    new_buffer,
                    stream=line_stream,
                )
            )
        except Exception as exc:
            self.notify(str(exc), severity="error")

    def _cmd_quit(self: NlessApp, args: str) -> None:
        """Close current buffer or quit."""
        self.action_close_active_buffer()

    def _cmd_quit_force(self: NlessApp, args: str) -> None:
        """Pipe and exit."""
        self.action_pipe_and_exit()

    def _cmd_delim(self: NlessApp, args: str) -> None:
        """Change delimiter."""
        delim = args.strip()
        if not delim:
            self.action_delimiter()
            return
        curr_buffer = self._get_current_buffer()
        curr_buffer.switch_delimiter(delim)

    def _cmd_set(self: NlessApp, args: str) -> None:
        """Handle 'set' subcommands: theme, keymap."""
        parts = args.split(None, 1)
        if len(parts) < 2:
            self.notify("Usage: set theme <name> | set keymap <name>", severity="error")
            return
        subcmd, value = parts[0].lower(), parts[1].strip()
        if subcmd == "theme":
            self.apply_theme(value)
        elif subcmd == "keymap":
            self.apply_keymap(value)
        else:
            self.notify(f"Unknown setting: {subcmd}", severity="error")

    def _cmd_type(self: NlessApp, args: str) -> bool | None:
        """Set column type: type <column> <numeric|date|string|auto>."""
        from .types import ColumnType

        col_name, type_str = self._split_col_args(args)
        if not col_name:
            self.notify(
                "Usage: type <column> <numeric|date|string|auto>", severity="error"
            )
            return False

        col = self._find_column(col_name)
        if col is None:
            self._notify_column_not_found(col_name)
            return False

        type_map = {
            "numeric": ColumnType.NUMERIC,
            "date": ColumnType.DATETIME,
            "datetime": ColumnType.DATETIME,
            "string": ColumnType.STRING,
            "auto": None,
        }

        type_str_lower = type_str.lower() if type_str else ""
        if type_str_lower not in type_map:
            self.notify(
                "Type must be: numeric, date, string, or auto",
                severity="error",
            )
            return False

        new_type = type_map[type_str_lower]
        col.type_override = new_type
        if new_type is None:
            col.detected_type = ColumnType.AUTO

        from .buffer import NlessBuffer

        NlessBuffer._update_type_label(col)

        curr_buffer = self._get_current_buffer()
        type_name = new_type.value if new_type else "auto"
        self.notify(f"Column '{col.name}' type set to {type_name}")

        if curr_buffer.query.sort_column == col.name:
            curr_buffer.cache.reset_sort_keys()
            curr_buffer._deferred_update_table(reason=UpdateReason.SORT)

        return None

    def _cmd_help(self: NlessApp, args: str) -> None:
        """Show help screen."""
        self.action_help()

    def _cmd_mark(self: NlessApp, args: str) -> None:
        """Set a mark at the current row: :mark a"""
        letter = args.strip().lower()
        if len(letter) != 1 or not letter.isalpha():
            self.notify("Usage: :mark <a-z>", severity="error")
            return False
        buf = self._get_current_buffer()
        try:
            dt = buf.query_one(".nless-view")
            buf.marks[letter] = dt.cursor_row
            dt.marked_rows = {
                row: ltr for ltr, row in buf.marks.items() if row < dt.row_count
            }
            dt.refresh()
            self.notify(f"mark '{letter}' set")
        except Exception:
            self.notify("Could not set mark", severity="error")

    def _cmd_delmark(self: NlessApp, args: str) -> None:
        """Delete one or more marks: :delmark a or :delmark abc"""
        letters = args.strip().lower()
        if not letters or not all(c.isalpha() for c in letters):
            self.notify(
                "Usage: :delmark <a-z> (e.g. :delmark a or :delmark abc)",
                severity="error",
            )
            return False
        buf = self._get_current_buffer()
        removed = []
        for letter in letters:
            if letter in buf.marks:
                del buf.marks[letter]
                removed.append(letter)
        if removed:
            try:
                dt = buf.query_one(".nless-view")
                dt.marked_rows = {
                    row: ltr for ltr, row in buf.marks.items() if row < dt.row_count
                }
                dt.refresh()
            except Exception:
                pass
            self.notify(f"deleted mark(s): {', '.join(removed)}")
        else:
            self.notify("no matching marks found", severity="warning")

    def _cmd_delmarks_all(self: NlessApp, args: str) -> None:
        """Delete all marks: :delmarks!"""
        buf = self._get_current_buffer()
        if not buf.marks:
            self.notify("No marks set")
            return
        count = len(buf.marks)
        buf.marks.clear()
        try:
            dt = buf.query_one(".nless-view")
            dt.marked_rows = {}
            dt.refresh()
        except Exception:
            pass
        self.notify(f"deleted all {count} mark(s)")

    def _cmd_marks(self: NlessApp, args: str) -> None:
        """List all marks in the current buffer."""
        buf = self._get_current_buffer()
        if not buf.marks:
            self.notify("No marks set")
            return
        lines = [
            f"  '{letter}' → row {row + 1}" for letter, row in sorted(buf.marks.items())
        ]
        self.notify("Marks:\n" + "\n".join(lines))


# Map canonical command names to handler methods
_COMMAND_HANDLERS: dict[str, callable] = {
    "sort": ExModeMixin._cmd_sort,
    "filter": ExModeMixin._cmd_filter,
    "exclude": ExModeMixin._cmd_exclude,
    "where": ExModeMixin._cmd_where,
    "let": ExModeMixin._cmd_let,
    "agg": ExModeMixin._cmd_agg,
    "bucket": ExModeMixin._cmd_bucket,
    "write": ExModeMixin._cmd_write,
    "recipe": ExModeMixin._cmd_recipe,
    "open": ExModeMixin._cmd_open,
    "quit": ExModeMixin._cmd_quit,
    "quit!": ExModeMixin._cmd_quit_force,
    "delim": ExModeMixin._cmd_delim,
    "set": ExModeMixin._cmd_set,
    "help": ExModeMixin._cmd_help,
    "mark": ExModeMixin._cmd_mark,
    "marks": ExModeMixin._cmd_marks,
    "delmark": ExModeMixin._cmd_delmark,
    "delmarks!": ExModeMixin._cmd_delmarks_all,
    "clear": ExModeMixin._cmd_clear,
    "cols": ExModeMixin._cmd_cols,
    "type": ExModeMixin._cmd_type,
}
