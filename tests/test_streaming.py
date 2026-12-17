"""Tests for streaming data into the app via add_logs and _add_rows_incremental."""

import os
import re
import threading
import time

import pytest

from nless.app import NlessApp
from nless.input import LineStream, StdinLineStream
from nless.types import CliArgs, Filter


async def _wait(pilot, app):
    """Pump the event loop until all buffers finish loading."""
    settled = 0
    for _ in range(300):  # 3s max
        await pilot.pause(delay=0.01)
        if all(not b.loading_state.reason for b in app.buffers):
            settled += 1
            if settled >= 5:
                return
        else:
            settled = 0


@pytest.fixture
def cli_args():
    return CliArgs(delimiter=None, filters=[], unique_keys=set(), sort_by=None)


@pytest.fixture
def csv_cli_args():
    return CliArgs(delimiter=",", filters=[], unique_keys=set(), sort_by=None)


class TestAddLogsCsv:
    """Test add_logs with CSV data."""

    @pytest.mark.asyncio
    async def test_basic_csv(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["name,age,city", "Alice,30,NYC", "Bob,25,SF"])
            assert buf.delim.value == ","
            assert buf.first_row_parsed
            assert len(buf.displayed_rows) == 2
            assert buf.displayed_rows[0] == ["Alice", "30", "NYC"]
            assert buf.displayed_rows[1] == ["Bob", "25", "SF"]

    @pytest.mark.asyncio
    async def test_csv_with_quotes(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(
                [
                    "name,age,city",
                    'Alice,30,"New York"',
                    'Bob,25,"San Francisco"',
                ]
            )
            assert len(buf.displayed_rows) == 2
            assert buf.displayed_rows[0][2] == "New York"
            assert buf.displayed_rows[1][2] == "San Francisco"


class TestAddLogsMultipleChunks:
    """Test multiple add_logs calls simulating streaming input."""

    @pytest.mark.asyncio
    async def test_two_chunks(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["name,age,city", "Alice,30,NYC"])
            assert len(buf.displayed_rows) == 1

            buf.add_logs(["Bob,25,SF", "Charlie,35,LA"])
            assert len(buf.displayed_rows) == 3

    @pytest.mark.asyncio
    async def test_many_small_chunks(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["name,age,city", "Alice,30,NYC"])
            for i in range(10):
                buf.add_logs([f"Person{i},{20 + i},City{i}"])
            assert len(buf.displayed_rows) == 11

    @pytest.mark.asyncio
    async def test_columns_consistent_across_chunks(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["name,age,city", "Alice,30,NYC"])
            cols_after_first = [c.name for c in buf.current_columns]

            buf.add_logs(["Bob,25,SF"])
            cols_after_second = [c.name for c in buf.current_columns]

            assert cols_after_first == cols_after_second


class TestAddLogsDelimiters:
    """Test add_logs with various delimiter types."""

    @pytest.mark.asyncio
    async def test_tsv(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["name\tage\tcity", "Alice\t30\tNYC"])
            assert buf.delim.value == "\t"
            assert len(buf.displayed_rows) == 1
            assert buf.displayed_rows[0] == ["Alice", "30", "NYC"]

    @pytest.mark.asyncio
    async def test_pipe_delimiter(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["name|age|city", "Alice|30|NYC"])
            assert buf.delim.value == "|"
            assert len(buf.displayed_rows) == 1

    @pytest.mark.asyncio
    async def test_explicit_csv_delimiter(self, csv_cli_args):
        app = NlessApp(cli_args=csv_cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["name,age,city", "Alice,30,NYC"])
            assert buf.delim.value == ","
            assert len(buf.displayed_rows) == 1

    @pytest.mark.asyncio
    async def test_json_delimiter(self):
        args = CliArgs(delimiter="json", filters=[], unique_keys=set(), sort_by=None)
        app = NlessApp(cli_args=args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(
                [
                    '{"name": "Alice", "age": 30}',
                    '{"name": "Bob", "age": 25}',
                ]
            )
            assert len(buf.displayed_rows) == 2


class TestLargeBatchChunking:
    """Test the chunked processing path for large batches."""

    @pytest.mark.asyncio
    async def test_large_batch_processed(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            header = "a,b,c"
            data = [f"{i},{i + 1},{i + 2}" for i in range(60000)]
            buf.add_logs([header] + data)
            assert len(buf.displayed_rows) == 60000

    @pytest.mark.asyncio
    async def test_loading_flag_cleared_after_large_batch(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            header = "a,b,c"
            data = [f"{i},{i + 1},{i + 2}" for i in range(60000)]
            buf.add_logs([header] + data)
            assert not buf.loading_state.reason

    @pytest.mark.asyncio
    async def test_loading_flag_not_set_for_small_batch(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["a,b,c", "1,2,3"])
            assert not buf.loading_state.reason


class TestIncrementalRowAddition:
    """Test _add_rows_incremental specifically."""

    @pytest.mark.asyncio
    async def test_column_widths_tracked(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["name,age", "Alice,30", "Bartholomew,25"])
            from nless.datatable import Datatable

            dt = buf.query_one(Datatable)
            # Column widths should reflect the longest cell
            assert dt.column_widths[0] >= len("Bartholomew")

    @pytest.mark.asyncio
    async def test_mismatched_rows_skipped(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["name,age,city", "Alice,30,NYC", "BadRow", "Bob,25,SF"])
            # Mismatched row should be skipped
            assert len(buf.displayed_rows) == 2

    @pytest.mark.asyncio
    async def test_raw_rows_accumulate(self, cli_args):
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(["name,age", "Alice,30"])
            assert len(buf.raw_rows) == 1
            buf.add_logs(["Bob,25"])
            assert len(buf.raw_rows) == 2


class TestLineStreamIntegration:
    """Test data arriving through a LineStream."""

    @pytest.mark.asyncio
    async def test_notify_delivers_to_buffer(self, cli_args):
        stream = LineStream()
        app = NlessApp(cli_args=cli_args, starting_stream=stream)
        async with app.run_test(size=(120, 40)) as pilot:
            buf = app.buffers[0]
            # Wait for buffer to be mounted and ready
            await _wait(pilot, app)

            stream.notify(["name,age,city", "Alice,30,NYC", "Bob,25,SF"])
            await _wait(pilot, app)

            assert buf.first_row_parsed
            assert len(buf.displayed_rows) == 2

    @pytest.mark.asyncio
    async def test_multiple_notifies(self, cli_args):
        stream = LineStream()
        app = NlessApp(cli_args=cli_args, starting_stream=stream)
        async with app.run_test(size=(120, 40)) as pilot:
            await _wait(pilot, app)

            stream.notify(["name,age,city", "Alice,30,NYC"])
            await _wait(pilot, app)

            stream.notify(["Bob,25,SF"])
            await _wait(pilot, app)

            buf = app.buffers[0]
            assert len(buf.displayed_rows) == 2

    @pytest.mark.asyncio
    async def test_delimiter_inference_with_header_and_data(self, cli_args):
        """Delimiter inference works correctly when header + data arrive together.

        The input-level first-batch accumulation in StdinLineStream.run()
        guarantees that subscribers always see header + data lines in the
        same batch, so infer_delimiter can use cross-line consistency
        checks to pick the right delimiter.
        """
        stream = LineStream()
        app = NlessApp(cli_args=cli_args, starting_stream=stream)
        async with app.run_test(size=(120, 40)) as pilot:
            await _wait(pilot, app)
            buf = app.buffers[0]

            # Header + data arrive together (as guaranteed by input-level batching)
            stream.notify(["name,age,city", "Alice,30,NYC"])
            await _wait(pilot, app)

            assert buf.delim.value == ","
            assert buf.first_row_parsed
            assert len(buf.displayed_rows) == 1

            # Subsequent lines work normally
            stream.notify(["Bob,25,SF"])
            await _wait(pilot, app)

            assert len(buf.displayed_rows) == 2


class TestPipeDelimiterInference:
    """Test delimiter inference via real pipes (reproduces slow-streaming bug)."""

    CSV_LINES = [
        "id,name,city,description,status\n",
        '1,"Smith, John","New York City","Works in finance dept",active\n',
        '2,"Doe, Jane","San Francisco","Leads the engineering team here",active\n',
        '3,"Brown, Bob","Los Angeles","Senior VP of operations dept",inactive\n',
        '4,"Wilson, Carol","Chicago","Managing director for sales",active\n',
        '5,"Davis, Eve","Seattle","Principal engineer in platform",active\n',
    ]

    def _run_pipe_test(self, write_delay: float) -> str:
        """Feed CSV lines through a real pipe and return the inferred delimiter."""
        r_fd, w_fd = os.pipe()
        cli_args = CliArgs(delimiter=None, filters=[], unique_keys=set(), sort_by=None)
        stream = StdinLineStream(cli_args, file_name=None, new_fd=r_fd)

        # Track the delimiter from the first subscriber callback
        results = []
        ready = threading.Event()

        def on_lines(lines):
            from nless.delimiter import infer_delimiter

            results.append(infer_delimiter(lines))

        stream.subscribe("test", on_lines, lambda: ready.is_set())

        def writer():
            for line in self.CSV_LINES:
                os.write(w_fd, line.encode())
                if write_delay:
                    time.sleep(write_delay)
            os.close(w_fd)

        w_thread = threading.Thread(target=writer, daemon=True)
        w_thread.start()
        io_thread = threading.Thread(target=stream.run, daemon=True)
        io_thread.start()

        # Simulate app startup delay (subscriber becomes ready after I/O starts)
        time.sleep(0.3)
        ready.set()

        w_thread.join(timeout=5)
        io_thread.join(timeout=5)
        time.sleep(0.1)

        assert results, "No subscriber callbacks received"
        return results[0]

    def test_pipe_no_delay(self):
        """Lines piped all at once should infer comma, not space."""
        assert self._run_pipe_test(0.0) == ","

    def test_pipe_slow_streaming(self):
        """Lines arriving one at a time (like while-read-sleep) should infer comma."""
        assert self._run_pipe_test(0.05) == ","

    def test_csv_with_spaces_in_data_infers_comma(self):
        """CSV where data has more spaces than commas must still infer comma.

        This is the root cause of the slow-streaming bug: data lines with
        quoted fields containing spaces (e.g. city names, descriptions)
        have more spaces than commas, causing infer_delimiter to pick space
        when the header (which has zero spaces) isn't weighted properly.
        """
        from nless.delimiter import infer_delimiter

        lines = [line.rstrip("\n") for line in self.CSV_LINES]
        # All lines together — must infer comma even though data has more spaces
        assert infer_delimiter(lines) == ","
        # Just header — must infer comma
        assert infer_delimiter(lines[:1]) == ","
        # Header + 1 data line — must infer comma
        assert infer_delimiter(lines[:2]) == ","


K8S = [
    "NAMESPACE      LAST SEEN   TYPE      REASON",
    "payments       40s         Warning   BackOff",
    "auth           12s         Normal    Pulled",
    "payments       39s         Normal    Started",
    "argocd         45s         Normal    Pulled",
    "auth           11s         Warning   BackOff",
    "payments       38s         Normal    Pulled",
]


def _plain(cell: str) -> str:
    """A cell without the colour that marks it as new."""
    return re.sub(r"\[/?[^\]]*\]", "", cell)


def _cli_app(**flags) -> NlessApp:
    args = {"delimiter": None, "filters": [], "unique_keys": set(), "sort_by": None}
    return NlessApp(cli_args=CliArgs(**(args | flags)), starting_stream=None)


async def _settled(pilot, buf) -> None:
    for _ in range(200):
        await pilot.pause(0.01)
        if buf.loading_state.reason is None and buf.chain.timer is None:
            return


class TestGroupedFromTheStart:
    """`producer | nless -u COL`: batches arrive while the view is being built."""

    @pytest.mark.asyncio
    async def test_a_second_batch_before_the_first_rebuild(self):
        app = _cli_app(unique_keys={"NAMESPACE"})
        async with app.run_test(size=(120, 30)) as pilot:
            buf = app.buffers[0]

            # One after the other without giving the screen a turn in between
            def feed():
                buf.add_logs(K8S[:3])
                buf.add_logs(K8S[3:])

            feed()
            await _settled(pilot, buf)

            assert buf.delim.value == "  "
            assert buf.first_log_line == K8S[0]
            assert buf.delim.total_skipped == 0
            counts = {_plain(r[1]): _plain(r[0]) for r in buf.displayed_rows}
            assert counts == {"payments": "3", "auth": "2", "argocd": "1"}

    @pytest.mark.asyncio
    async def test_a_few_odd_lines_among_few_groups_keep_the_layout(self):
        """The share of odd lines is of the lines, not of the groups."""
        app = _cli_app(unique_keys={"NAMESPACE"})
        async with app.run_test(size=(120, 30)) as pilot:
            buf = app.buffers[0]
            buf.add_logs(K8S + K8S[1:] * 5)
            await _settled(pilot, buf)
            buf.add_logs(["payments 1s Normal Pulled"] * 3)
            await _settled(pilot, buf)

            assert buf.delim.value == "  "
            assert buf.first_log_line == K8S[0]


class TestColumnNamesFromTheCommandLine:
    @staticmethod
    async def _open(pilot, app, lines=K8S):
        seen = []
        app.notify = lambda message, **k: seen.append(message)
        buf = app.buffers[0]
        buf.notify = app.notify
        buf.add_logs(list(lines))
        await _settled(pilot, buf)
        return buf, seen

    @pytest.mark.asyncio
    async def test_upper_and_lower_case_do_not_matter(self):
        app = _cli_app(
            unique_keys={"namespace"},
            filters=[Filter(column="type", pattern=re.compile("Normal"))],
            sort_by="Namespace=asc",
        )
        async with app.run_test(size=(120, 30)) as pilot:
            buf, seen = await self._open(pilot, app)
            assert buf.query.unique_column_names == {"NAMESPACE"}
            assert buf.query.sort_column == "NAMESPACE"
            rows = [[_plain(c) for c in r[:2]] for r in buf.displayed_rows]
            assert rows == [["1", "argocd"], ["1", "auth"], ["2", "payments"]]
            assert not seen

    @pytest.mark.asyncio
    async def test_an_exact_name_wins_and_a_tie_is_refused(self):
        lines = ["id,ID,Team,TEAM", "1,x,a,p", "2,x,a,q"]
        app = _cli_app(unique_keys={"ID", "team"})
        async with app.run_test(size=(120, 30)) as pilot:
            buf, seen = await self._open(pilot, app, lines)
            assert buf.query.unique_column_names == {"ID"}
            assert len(buf.displayed_rows) == 1
            assert len(seen) == 1 and "'team'" in seen[0]

    @pytest.mark.asyncio
    async def test_an_unknown_name_is_reported(self):
        app = _cli_app(unique_keys={"nope"}, sort_by="nada=asc")
        async with app.run_test(size=(120, 30)) as pilot:
            buf, seen = await self._open(pilot, app)
            # The rows are there, and nothing claims to be grouped or sorted
            assert len(buf.displayed_rows) == len(K8S) - 1
            assert not buf.query.unique_column_names
            assert buf.query.sort_column is None
            assert buf.delim.total_skipped == 0
            text = " ".join(seen)
            assert "'nope'" in text and "'nada'" in text and "NAMESPACE" in text

    @pytest.mark.asyncio
    async def test_an_unknown_filter_column_shows_no_rows_and_says_why(self):
        app = _cli_app(filters=[Filter(column="nope", pattern=re.compile("x"))])
        async with app.run_test(size=(120, 30)) as pilot:
            buf, seen = await self._open(pilot, app)
            assert buf.displayed_rows == []
            assert any("'nope'" in message for message in seen)


class TestStackTraceAfterLogFormat:
    """A stack trace early on must not replace a detected log format."""

    @staticmethod
    def _log(second: int, level: str, cls: str, msg: str) -> str:
        return f"2026-12-17 09:57:{second:02d}.338 {level:>5} 1 --- [7891-399] {cls:<45} : {msg}"

    @pytest.mark.asyncio
    async def test_detected_format_survives_an_early_stack_trace(self, cli_args):
        messages = [
            ("c.a.p.OrderService", "Order #848752 status updated to CONFIRMED"),
            ("o.s.w.s.DispatcherServlet", "GET /metrics 200 56ms"),
            ("c.a.p.CacheManager", "Cache MISS for key=inventory:26011 - fetching"),
            ("c.a.p.AuthFilter", "JWT token validated for session 81f2"),
            ("c.a.p.RateLimiter", "Request allowed for 10.30.210.49 [72/100]"),
            ("o.a.c.h.Http11Processor", "Connection accepted from 10.0.0.7:4431"),
        ]
        logs = [self._log(i, "INFO", cls, msg) for i, (cls, msg) in enumerate(messages)]
        trace = [
            self._log(7, "ERROR", "c.a.p.DatabaseConnectionPool", "Failed to connect"),
            "org.springframework.dao.DataAccessResourceFailureException: "
            "Failed to acquire connection from pool",
            "    at org.springframework.jdbc.datasource.DataSourceUtils"
            ".getConnection(DataSourceUtils.java:82)",
            "    at com.acme.payments.OrderService.processOrder(OrderService.java:89)",
            "    at com.acme.payments.PaymentController.submitPayment(PaymentController.java:54)",
            "Caused by: java.sql.SQLTransientConnectionException: "
            "HikariPool-1 - Connection is not available",
            "    at com.zaxxer.hikari.pool.HikariPool.createTimeoutException(HikariPool.java:696)",
            "    at com.zaxxer.hikari.pool.HikariPool.getConnection(HikariPool.java:197)",
        ]
        app = NlessApp(cli_args=cli_args, starting_stream=None)
        async with app.run_test():
            buf = app.buffers[0]
            buf.add_logs(logs)
            assert isinstance(buf.delim.value, re.Pattern)
            assert "Spring" in (buf.delim.name or "")
            assert not buf._initial_load_done
            buf.add_logs(trace)
            assert isinstance(buf.delim.value, re.Pattern)
            assert "Spring" in (buf.delim.name or "")
            assert len(buf.displayed_rows) == 7
