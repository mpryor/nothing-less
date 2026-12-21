#!/usr/bin/env python3
"""Where each step of a speed test spends its time.

    RUSTFLAGS="-C force-frame-pointers=yes" CARGO_TARGET_DIR=target/fp \\
        cargo test --release --bin nless --no-run
    perf record -g -k mono -F 1999 -o perf.data \\
        env NLESS_PERF_MARKS=1 target/fp/release/deps/nless-<hash> \\
        perf_tests::a_million_rows --ignored --nocapture --test-threads=1 > marks.txt
    perf script -i perf.data -F time,ip,sym | scripts/perf-steps.py marks.txt [top] [step]

The test prints the monotonic clock at the end of each step, and each
sample is put in the step it falls in.  A line is the function the sample
was in, then the nless functions that called it, nearest first.
"""
import re
import sys
from collections import Counter, defaultdict

marks = []
for line in open(sys.argv[1]):
    m = re.search(r"MARK (.*)\|Instant \{ tv_sec: (\d+), tv_nsec: (\d+) \}", line)
    if m:
        marks.append((int(m[2]) + int(m[3]) / 1e9, m[1].strip()))
top = int(sys.argv[2]) if len(sys.argv) > 2 else 12
only = sys.argv[3] if len(sys.argv) > 3 else None
steps = defaultdict(Counter)


def short(sym):
    sym = re.sub(r"::h[0-9a-f]{16}$", "", sym)
    sym = re.sub(r"::_\$u7b\$\$u7b\$closure\$u7d\$\$u7d\$", "{}", sym)
    return sym[:70]


def put(t, frames):
    if t is None or not frames:
        return
    step = next((name for at, name in marks if t <= at), "after")
    callers = []
    for f in frames[1:]:
        if f.startswith("nless::") and "perf_tests" not in f and short(f) not in callers:
            callers.append(short(f))
        if len(callers) == 3:
            break
    steps[step][short(frames[0]) + "".join("  <  " + c for c in callers)] += 1


t, frames = None, []
for line in sys.stdin:
    m = re.match(r"\s*(\d+\.\d+):\s*(?:([0-9a-f]+)\s+(.*))?$", line)
    if m:
        put(t, frames)
        t, frames = float(m[1]), ([m[3].strip()] if m[3] else [])
        continue
    m = re.match(r"\s+[0-9a-f]+\s+(.*)$", line)
    if m:
        frames.append(m[1].strip())
put(t, frames)
for _, name in marks:
    c = steps.get(name)
    if not c or (only and only not in name):
        continue
    total = sum(c.values())
    print(f"\n== {name}: {total} samples")
    for sym, n in c.most_common(top):
        print(f"  {100 * n / total:5.1f}%  {sym}")
