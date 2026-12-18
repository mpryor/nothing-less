"""Write the golden files the Rust tests compare against (src/golden.rs and tests/golden_batch.rs),
from the Python original, the python-1.x branch:

    git worktree add ../nless-python python-1.x
    (cd ../nless-python && poetry install)
    PYTHONPATH=../nless-python <its venv>/bin/python scripts/gen_golden.py [--only NAME,...]

It reads tests/golden/batch.cases and tests/golden/tui.cases and writes
tests/golden/expected/{batch,tui}/NAME.txt.  A case listed in
tests/golden/divergences.txt is skipped: Python is wrong there and its file
holds the reviewed Rust output instead (write those with
`NLESS_GOLDEN_BLESS=NAME cargo test --release golden`).

Case formats (one per line, `#` comments):

    batch:  NAME: STDIN_FILE ARGS...        runs `nless --no-tui ARGS < STDIN_FILE`
                                            (STDIN_FILE `-` for none)
    tui:    NAME: ARGS... -- KEYS...        starts `nless ARGS` at 140x24, presses
                                            KEYS, and keeps the screen's text

Args and keys are split like a shell does.  A key that starts with `=` is
text, typed one character at a time; others are key names (`j`, `U`,
`enter`, `ctrl+d`, `shift+tab`, `space`, ...).  Files are relative to
tests/golden/inputs.
"""

import asyncio
import atexit
import multiprocessing
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
G = os.path.join(ROOT, "tests", "golden")
INPUTS = os.path.join(G, "inputs")
SIZE = (140, 24)

# a config home, fresh for every case: no getting-started screen, no release
# notes, no update check, no history
HOME = tempfile.mkdtemp(prefix="nless-golden-")
os.environ["HOME"] = HOME
atexit.register(shutil.rmtree, HOME, ignore_errors=True)


def fresh_home():
    shutil.rmtree(os.path.join(HOME, ".config"), ignore_errors=True)
    os.makedirs(os.path.join(HOME, ".config", "nless"))
    shutil.copy(os.path.join(G, "config.json"), os.path.join(HOME, ".config", "nless", "config.json"))

os.environ["TZ"] = "UTC"
if os.environ.get("PYTHONHASHSEED") != "0":
    # read at startup only: start over with it set
    shutil.rmtree(HOME, ignore_errors=True)
    os.environ["PYTHONHASHSEED"] = "0"
    os.execv(sys.executable, [sys.executable, *sys.argv])


def read_cases(name):
    out = []
    with open(os.path.join(G, name)) as f:
        for line in f:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            n, _, rest = line.partition(":")
            out.append((n.strip(), shlex.split(rest)))
    return out


def divergences():
    p = os.path.join(G, "divergences.txt")
    if not os.path.exists(p):
        return set()
    with open(p) as f:
        return {ln.split(":")[0].strip() for ln in f if ln.strip() and not ln.startswith("#")}


def last_error_line(err):
    lines = [ln for ln in err.splitlines() if ln and not ln.startswith(" ") and not ln.startswith("Traceback")]
    return lines[-1] if lines else ""


def batch_result(stdout, stderr, code):
    return f"{stdout}--- stderr: {last_error_line(stderr)}\n--- exit: {code}\n"


def run_batch(cases, skip, only):
    nless = [sys.executable, "-c", "from nless.cli import main; main()"]
    for name, args in cases:
        if name in skip or (only and name not in only):
            continue
        src, args = args[0], args[1:]
        fresh_home()
        stdin = open(os.path.join(INPUTS, src), "rb") if src != "-" else subprocess.DEVNULL
        p = subprocess.run(
            [*nless, "--no-tui", *args], stdin=stdin, capture_output=True, cwd=INPUTS, env=os.environ, timeout=60
        )
        out = batch_result(p.stdout.decode("utf-8", "replace"), p.stderr.decode("utf-8", "replace"), p.returncode)
        with open(os.path.join(G, "expected", "batch", f"{name}.txt"), "w") as f:
            f.write(out)
        print("batch", name)


async def settle(pilot, app, at_least=0.05):
    await pilot.pause(at_least)
    quiet = 0
    for _ in range(400):
        await pilot.pause(0.01)
        busy = any(getattr(b, "loading_state", None) and b.loading_state.reason for b in app.buffers)
        quiet = 0 if busy else quiet + 1
        if quiet >= 8:
            return


def normalize(line):
    """Take out what depends on the machine or on timing, as src/golden.rs
    does: the config dir, the repo's path (with the padding after it), and
    the "Loaded N rows" flash, which depends on how the threads raced."""
    line = line.replace(os.path.join(HOME, ".config", "nless"), "<config>")
    if INPUTS in line:
        line = " ".join(line.replace(INPUTS, "<inputs>").split())
    # header marks come from a set, in no fixed order: type before sort
    line = re.sub(r"([▲▼]) ([#@])(?= |$)", r"\2 \1", line)
    i = line.find("✔ Loaded ")
    if i >= 0 and line.endswith(" rows"):
        line = line[:i].rstrip().rstrip("|").rstrip()
    return line


def screen_text(app):
    from rich.text import Text

    strips = app.screen._compositor.render_strips()
    out = "\n".join(normalize(s.text.rstrip()) for s in strips).rstrip("\n") + "\n"
    # toasts are not part of the composited screen under run_test
    out += "--- toasts\n"
    for n in app._notifications:
        msg = Text.from_markup(n.message).plain if n.markup else n.message
        out += msg.replace("\n", " ") + "\n"
    return out


async def run_tui_case(args, keys):
    from threading import Thread

    from nless.app import NlessApp
    from nless.cli import parse_args
    from nless.input import StdinLineStream

    cli_args = parse_args(args)
    stream = None
    if cli_args.filename:
        stream = StdinLineStream(cli_args, cli_args.filename, None)
    app = NlessApp(cli_args=cli_args, starting_stream=stream)
    if stream is not None:
        Thread(target=stream.run, daemon=True).start()
    async with app.run_test(size=SIZE) as pilot:
        await settle(pilot, app, 0.3)
        for k in keys:
            if k.startswith("=") and len(k) > 1:
                for ch in k[1:]:
                    await pilot.press("space" if ch == " " else ch)
            else:
                await pilot.press(k)
            await settle(pilot, app)
        await settle(pilot, app, 0.2)
        return screen_text(app)


def capture(case):
    """One TUI case's screen, once two runs agree on it: Python updates its
    screen from threads, and a busy machine can catch it halfway."""
    name, toks = case
    os.chdir(INPUTS)
    i = toks.index("--") if "--" in toks else len(toks)
    args, keys = toks[:i], toks[i + 1 :]
    seen = []
    for _ in range(7):
        fresh_home()
        try:
            text = asyncio.run(run_tui_case(args, keys))
        except Exception as e:  # Python's own races: try again
            print("tui", name, "failed, retrying:", repr(e)[:200])
            continue
        if text in seen:
            if len(seen) > 1:
                print("tui", name, "took", len(seen) + 1, "runs to agree")
            return name, text
        seen.append(text)
    return name, None


def run_tui(cases, skip, only):
    todo = [(n, t) for n, t in cases if n not in skip and (not only or n in only)]
    # each worker is a fresh interpreter with a config home of its own
    ctx = multiprocessing.get_context("spawn")
    unsettled = []
    with ctx.Pool(min(4, os.cpu_count() or 1), maxtasksperchild=1) as pool:
        for name, text in pool.imap(capture, todo):
            if text is None:
                unsettled.append(name)
                continue
            with open(os.path.join(G, "expected", "tui", f"{name}.txt"), "w") as f:
                f.write(text)
            print("tui", name)
    if unsettled:
        raise SystemExit(f"no two runs agreed, files left as they were: {', '.join(unsettled)}")


def main():
    only = set()
    if "--only" in sys.argv:
        only = set(sys.argv[sys.argv.index("--only") + 1].split(","))
    if "--from" in sys.argv:
        # resume: this case and every TUI case after it
        start = sys.argv[sys.argv.index("--from") + 1]
        names = [n for n, _ in read_cases("tui.cases")]
        only = set(names[names.index(start) :])
    skip = divergences()
    run_batch(read_cases("batch.cases"), skip, only)
    run_tui(read_cases("tui.cases"), skip, only)


if __name__ == "__main__":
    main()
