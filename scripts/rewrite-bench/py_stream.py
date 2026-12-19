"""Time nless 1.18.0 (Python) keeping a view up to date while lines arrive:
300,000 rows first, then 40 batches of 5,000, ten batches a second.

    PYTHONPATH=/tmp/nless-1.x python py_stream.py big.csv plain
    PYTHONPATH=/tmp/nless-1.x python py_stream.py big.csv sort
"""
import asyncio, sys, time
from threading import Thread

from nless import config as _config_mod
_Orig = _config_mod.NlessConfig
_config_mod.load_config = lambda: _Orig(show_getting_started=False)

from nless.app import NlessApp
from nless.types import CliArgs

PATH, SORT = sys.argv[1], sys.argv[2] == "sort"
BEFORE, BATCH, BATCHES = 300_000, 5_000, 40

async def main():
    with open(PATH) as f:
        lines = [l.rstrip("\n") for _, l in zip(range(BEFORE + BATCH * BATCHES + 1), f)]
    args = CliArgs(delimiter=None, filters=[], unique_keys=set(), sort_by="amount=desc" if SORT else None, tail=True)
    app = NlessApp(cli_args=args, starting_stream=None)
    async with app.run_test(size=(120, 40)) as pilot:
        buf = app.buffers[0]
        idle = lambda: not getattr(buf, "_loading_reason", None) and not buf.locked
        async def until(n):
            k = 0
            while k < 3:
                await pilot.pause(delay=0.005)
                k = k + 1 if (len(buf.displayed_rows) >= n and idle()) else 0
        buf.add_logs(lines[: BEFORE + 1])
        await until(BEFORE)
        rest = lines[BEFORE + 1 :]
        t0 = time.monotonic()
        def feed():
            for i in range(0, len(rest), BATCH):
                buf.add_logs(rest[i : i + BATCH])
                time.sleep(0.1)          # 50,000 lines a second
        th = Thread(target=feed, daemon=True); th.start()
        await until(BEFORE + len(rest))
        took = time.monotonic() - t0
        print(f"{'sorted' if SORT else 'unsorted'}: 200,000 lines sent over 4.0 s, shown after {took:.2f} s")

asyncio.run(main())
