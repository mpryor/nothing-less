"""Time nless 1.18.0 (Python) on the steps of the Rust speed test
(`src/perf_tests.rs`), through the app itself with Textual's test pilot.

    mkdir /tmp/nless-1.x && git archive python-1.x | tar -x -C /tmp/nless-1.x
    PYTHONPATH=/tmp/nless-1.x python py_app.py big.csv
    PYTHONPATH=/tmp/nless-1.x python py_app.py big.csv 1000000 sample

The actions are called directly rather than typed.  1.x does its work after
the action returns, so each step waits for its result to show and then for
the app to be idle.  With `sample`, a thread looks at the other threads'
stacks every 5 ms during a step and counts the innermost nless function of
each; the counts are printed under the step, the busiest first.
"""
import collections
import threading
import asyncio, sys, time
from threading import Thread

from nless import config as _config_mod
_Orig = _config_mod.NlessConfig
_config_mod.load_config = lambda: _Orig(show_getting_started=False)

from nless.app import NlessApp
from nless.input import StdinLineStream
from nless.types import CliArgs

PATH = sys.argv[1]
ROWS = int(sys.argv[2]) if len(sys.argv) > 2 else 1_000_000
SAMPLE = len(sys.argv) > 3 and sys.argv[3] == "sample"
WAITING = ("wait", "run", "_worker", "select", "_run_once", "settle", "run_forever")


class Sampler:
    def __init__(self):
        self.counts, self.stop = collections.Counter(), threading.Event()
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        me, main = threading.get_ident(), threading.main_thread().ident
        while not self.stop.is_set():
            for tid, frame in sys._current_frames().items():
                if tid == me:
                    continue
                f = frame
                while f and "/nless/" not in f.f_code.co_filename:
                    f = f.f_back
                where = (f.f_code.co_filename.split("/")[-1], f.f_code.co_name) if f else ("-", frame.f_code.co_name)
                self.counts[(*where, "ui" if tid == main else "worker")] += 1
            time.sleep(0.005)

    def report(self):
        self.stop.set()
        self.thread.join()
        busy = [(k, n) for k, n in self.counts.most_common(40) if k[1] not in WAITING][:10]
        total = sum(n for _, n in busy)
        for (file, func, thread), n in busy:
            print(f"      {100 * n / total:4.0f}%  {thread:<6} {file}:{func}")

def idle(app):
    return all(not getattr(b, "_loading_reason", None) and not b.locked for b in app.buffers)

async def settle(pilot, app, cond=lambda: True, timeout=300.0):
    """Until the app has been idle, with `cond` true, for three polls in a row;
    the time of the first of them is returned."""
    deadline = time.monotonic() + timeout
    first, n = None, 0
    while time.monotonic() < deadline:
        await pilot.pause(delay=0.01)
        if idle(app) and cond():
            if n == 0:
                first = time.monotonic()
            n += 1
            if n >= 3:
                return first
        else:
            n = 0
    raise TimeoutError

async def main():
    args = CliArgs(delimiter=None, filters=[], unique_keys=set(), sort_by=None, filename=PATH)
    t0 = time.monotonic()
    stream = StdinLineStream(args, PATH, None)
    app = NlessApp(cli_args=args, starting_stream=stream)
    async with app.run_test(size=(120, 40)) as pilot:
        Thread(target=stream.run, daemon=True).start()
        buf = lambda: app._get_current_buffer()
        while not len(buf().displayed_rows):
            await pilot.pause(delay=0.001)
        print(f"first rows on screen  {(time.monotonic()-t0)*1e3:9.1f} ms")
        t = await settle(pilot, app, lambda: len(buf().displayed_rows) >= ROWS)
        print(f"every row loaded      {(t-t0)*1e3:9.1f} ms")

        async def step(what, do, cond=lambda: True):
            sampler = Sampler() if SAMPLE else None
            s = time.monotonic()
            do()
            t = await settle(pilot, app, cond)
            print(f"{what:<21} {(t-s)*1e3:9.1f} ms   ({len(buf().displayed_rows)} rows)")
            if sampler:
                sampler.report()

        table = lambda: buf().query_one(".nless-view")
        def at(col):
            names = [c.name for c in sorted(buf().current_columns, key=lambda c: c.render_position) if not c.hidden]
            table().move_cursor(column=names.index(col))
        await step("jump to the end", lambda: table().action_scroll_bottom())
        first = lambda: [str(c) for c in buf().displayed_rows[0]]
        was = first()
        await step("sort by name", lambda: (at("name"), buf().action_sort()), lambda: first() != was)
        print("   first row:", first()[:5])
        was2 = first()
        await step("sort by amount", lambda: (at("amount"), buf().action_sort()), lambda: first() != was2)
        print("   first row:", first()[:5])
        await step("search", lambda: buf()._perform_search("name0012"), lambda: len(buf().query.search_matches) > 0)
        print("   matches:", len(buf().query.search_matches))
        n = len(app.buffers)
        await step("filter by status", lambda: app._perform_filter("^err", "status"), lambda: len(app.buffers) > n and len(buf().displayed_rows) > 0 and len(table().columns) > 0)
        await step("group by status", lambda: (at("status"), app.action_mark_unique()), lambda: 0 < len(buf().displayed_rows) < 10)
        print("   rows:", [[str(c) for c in r][:3] for r in buf().displayed_rows[:3]])

asyncio.run(main())
