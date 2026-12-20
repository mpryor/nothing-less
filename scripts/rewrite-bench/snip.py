"""The Python snippets of docs/rust-rewrite.md, with a harness that runs each
a few times and prints the best.

    python gen.py 1000000 > big.csv
    python snip.py big.csv            (or one part: objects, threads, bytes,
                                       lines, sort, merge, search, widths,
                                       group)
"""
import bisect
import gc
import re
import sys
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor


def rss_mb():
    for line in open("/proc/self/status"):
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) / 1024


def best(name, runs, f):
    t_best, out = float("inf"), None
    for _ in range(runs):
        out = None
        t = time.perf_counter()
        out = f()
        t_best = min(t_best, (time.perf_counter() - t) * 1000)
    print(f"{name:<46} {t_best:>9.1f} ms", flush=True)
    return out


def split_rows(lines):
    return [line.split(",") for line in lines]


def split_rows_strip(lines):
    # what nless 1.x did to each cell on top of the split
    return [[c.replace("\t", "  ").strip() for c in line.strip().split(",")] for line in lines]


def chunks(lines, size=16_384):
    return [lines[i : i + size] for i in range(0, len(lines), size)]


def widest(rows):
    widths = [0] * 8
    for row in rows:
        for i, cell in enumerate(row):
            n = len(cell)
            if n > widths[i]:
                widths[i] = n
    return widths


def merge_in(order, keys, new):
    new = sorted(new, key=keys.__getitem__)
    out, i = [], 0
    for row in new:
        k = keys[row]
        while i < len(order) and keys[order[i]] <= k:
            out.append(order[i])
            i += 1
        out.append(row)
    out.extend(order[i:])
    return out


def main():
    path, what = sys.argv[1], (sys.argv[2] if len(sys.argv) > 2 else "all")
    on = lambda w: what in ("all", w)
    text = open(path).read()
    lines = text.split("\n")[1:]
    if not lines[-1]:
        lines.pop()
    print(f"-- python {sys.version.split()[0]}, {len(lines)} rows")

    if on("objects"):
        gc.collect()
        before = rss_mb()
        rows = best("cells as objects (list of lists of str)", 3, lambda: split_rows(lines))
        print(f"{'  memory held':<46} {rss_mb() - before:>9.0f} MB")
        t = time.perf_counter()
        del rows
        print(f"{'  freeing them':<46} {(time.perf_counter() - t) * 1000:>9.1f} ms")
        gc.disable()
        best("  the same with the collector off", 3, lambda: split_rows(lines))
        gc.enable()
        best("  with strip and tab replace per cell", 3, lambda: split_rows_strip(lines))

    if on("threads"):
        parts = chunks(lines)
        best("split, 1 thread", 3, lambda: [split_rows(p) for p in parts])
        with ThreadPoolExecutor(8) as pool:
            best("split, 8 threads", 3, lambda: list(pool.map(split_rows, parts)))
        with ProcessPoolExecutor(8) as pool:
            list(pool.map(len, parts[:8]))  # start the workers
            best("split, 8 processes", 3, lambda: list(pool.map(split_rows, parts)))

    if on("bytes"):
        data = text.encode()
        best("count newlines, bytes.count", 5, lambda: data.count(b"\n"))
        best("count commas, bytes.count", 5, lambda: data.count(b","))
        best("find name0012, bytes.count", 5, lambda: data.count(b"name0012"))

        def loop(needle):
            n, i = 0, data.find(needle)
            while i >= 0:
                n += 1
                i = data.find(needle, i + 1)
            return n

        best("newlines one at a time, bytes.find", 3, lambda: loop(b"\n"))
        best("commas one at a time, bytes.find", 3, lambda: loop(b","))

    rows = split_rows(lines)

    if on("lines"):
        data = open(path, "rb").read()
        before = rss_mb()
        made = best("lines as objects (decode, split)", 3, lambda: data.decode().split("\n"))
        print(f"{'  memory held':<46} {rss_mb() - before:>9.0f} MB")
        del made

    if on("sort"):
        keys = best("sort keys (float of amount)", 3, lambda: [float(r[4]) for r in rows])
        order = best("sort row numbers by key", 3, lambda: sorted(range(len(rows)), key=keys.__getitem__))
        assert all(keys[a] <= keys[b] for a, b in zip(order, order[1:]))
        best("sort the rows themselves by float(r[4])", 3, lambda: sorted(rows, key=lambda r: float(r[4])))

    if on("merge"):
        keys = [float(r[4]) for r in rows]
        first = len(rows) - 5_000
        order = sorted(range(first), key=keys.__getitem__)
        best("5,000 new rows: sort everything again", 3, lambda: sorted(range(len(rows)), key=keys.__getitem__))

        def insert_each():
            o = list(order)
            for row in range(first, len(rows)):
                bisect.insort_right(o, row, key=keys.__getitem__)
            return o

        best("5,000 new rows: bisect and insert each", 3, insert_each)

        def timsort_runs():
            o = order + sorted(range(first, len(rows)), key=keys.__getitem__)
            o.sort(key=keys.__getitem__)
            return o

        best("5,000 new rows: append sorted, sort (two runs)", 3, timsort_runs)

        merged = best("5,000 new rows: sort them, merge in a loop", 3, lambda: merge_in(order, keys, range(first, len(rows))))
        assert [keys[i] for i in merged] == [keys[i] for i in timsort_runs()]

    if on("search"):
        search = re.compile("name0012").search
        best("search every cell for name0012", 3, lambda: [i for i, r in enumerate(rows) if any(search(c) for c in r)])
        best("  with a plain loop instead of any()", 3, lambda: [i for i, r in enumerate(rows) for c in r if search(c)])
        best("  on the whole line, str in str", 3, lambda: [i for i, l in enumerate(lines) if "name0012" in l])
        search = re.compile("^err").search
        best("filter status by ^err", 3, lambda: [i for i, r in enumerate(rows) if search(r[6])])

    if on("widths"):
        print(best("widest cell of each column", 3, lambda: widest(rows)))
        # the loop moved into C: needs the cells turned on their side first
        print(best("  with max(map(len, column))", 3, lambda: [max(map(len, col)) for col in zip(*rows)]))
        cols = list(zip(*rows))
        best("  the same, columns already made", 3, lambda: [max(map(len, col)) for col in cols])

    if on("group"):
        best("group by city, Counter", 3, lambda: len(Counter(r[3] for r in rows)))
        best("group by name (1M distinct), Counter", 3, lambda: len(Counter(r[1] for r in rows)))


if __name__ == "__main__":
    main()
