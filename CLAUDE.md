# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

**nless** is a TUI pager for exploring and analyzing tabular data with vi-like keybindings, written in Rust with ratatui and crossterm. It reads from stdin, files, or shell command output. Until 1.18.0 it was a Python app; that version is on the `python-1.x` branch.

## Working Style

- When fixing bugs, try the SIMPLEST approach first. If the first fix doesn't work after 2 attempts, stop and ask for guidance.
- Run `cargo test --release` after making changes to verify nothing is broken.

## Development Commands

```bash
# Run the app
cargo run --release -- file.csv
cat file.txt | cargo run --release

# Run tests
cargo test --release

# Run the speed tests (1M-row file, 50k lines/s stream), on an idle machine
cargo test --release --bin nless perf_tests -- --ignored --nocapture --test-threads=1

# Run the large reconciliation run against SQLite (the small one is in the normal suite)
cargo test --release reconcile -- --ignored

# Build the PyPI wheel
maturin build --release
```

There is no `cargo fmt` check: the code is not formatted with rustfmt, so do not run it over whole files.

## Tests

- **Goldens** (`tests/golden/`): screens (`tui.cases`, run by `src/golden.rs`) and batch output (`batch.cases`, run by `tests/golden_batch.rs`), generated from the Python version by `scripts/gen_golden.py`. `divergences.txt` lists the cases where the Python output was wrong or the behaviour has changed on purpose; their files hold reviewed Rust output, written with `NLESS_GOLDEN_BLESS=name cargo test --release golden`. Blessing a case accepts the new output, so read the diff first.
- **Reconciliation** (`src/reconcile.rs`): views checked against the same query in SQLite.
- **Unit tests** are in the modules; `src/live_tests.rs` feeds an app streaming batches.

## Architecture

See `docs/internals.md`. In short:

```
input.rs (one thread per input) → channel → app.rs (UI thread)
    → store.rs (lines + parsed cells, parsed in parallel) → buffer.rs (one tab's query)
    → ui.rs (draw)
```

- **app.rs** / **actions.rs** — groups, tabs, the event loop, and what the keys do
- **buffer.rs** — a tab's columns, filters, groups and sort, and bringing its rows up to date
- **store.rs** — the lines of each input, kept once, and the cells split from them
- **delimiter.rs** / **logformats.rs** / **ingest.rs** — inference, splitting, headers, skipped lines
- **batch.rs** — `--no-tui`
- `spec/` describes the behaviour in detail, taken from the Python version

## Conventions

- Conventional Commits for commit messages
- The version is in `Cargo.toml`. Each version needs a section in `CHANGELOG.md`, which the app shows as "What's New"
- Releases are started by hand (see CONTRIBUTING.md); a push to `main` does not release

## Recording Demos

Demos are recorded with [VHS](https://github.com/charmbracelet/vhs) from `.tape` files in `docs/assets/`, then converted to WebP via `gif2webp`.

### Setup

VHS needs chromium, ffmpeg, and webp tools. On this WSL machine, the recording infra lives in `/tmp/` (not persistent across reboots):

1. **Chromium**: `npx @puppeteer/browsers install chromium@latest --path /tmp/chromium/chromium`
2. **Symlinks in `/tmp/vhs-bin/`**: chromium, ffmpeg, ttyd, plus `kubectl` → `scripts/fake-kubectl` and `nless` → `scripts/fake-nless`
3. **webp**: `brew install webp` (provides `gif2webp`)

### Recording

```bash
# Record all tapes and convert to WebP
./scripts/record-demos.sh

# Record a single tape
./scripts/record-demos.sh docs/assets/demo.tape
```

The script handles: VHS recording (GIF) → `gif2webp` conversion → cleanup of intermediate GIF.

### How it works

- `scripts/fake-kubectl` dispatches to `scripts/fake-k8s-events.py` (simulates streaming K8s events)
- `scripts/fake-nless` runs `target/release/nless --demo -t monokai`, so build first with `cargo build --release` (shows caption overlays for each action)
- VHS symlinks in `/tmp/vhs-bin/` let the tape reference `kubectl` and `nless` by name
- VHS doesn't support WebP natively, so tapes output GIF and `scripts/record-demos.sh` converts to WebP

### Tape files

- `docs/assets/demo.tape` — hero demo (K8s events: search, filter, sort, pivot)
- `docs/assets/demo-csv.tape` — CSV demo
- `docs/assets/demo-deep-dive.tape` — deep-dive demo (drill into pod logs)
- `docs/assets/demo-json.tape` — JSON demo
- `docs/assets/demo-regex.tape` — regex parsing demo
- `docs/assets/demo-pipe.tape` — pipe mode demo

## Roadmap & Project Management

The GitHub repo tracks all planned work:

- **Project board**: [nless Roadmap](https://github.com/users/mpryor/projects/2) (linked to this repo)
- **Issues**: All feature requests and bugs are tracked as GitHub issues with labels (`priority: critical/high/medium/low`, `area: *`)
- **Milestones**: Issues are organized into release milestones (check via `gh api repos/mpryor/nothing-less/milestones`)

### "What's next?" workflow

When asked "what's next?", follow this process:

1. Run `gh project item-list 2 --owner mpryor --format json` to check the project board for items marked "In Progress"
2. If something is in progress, resume that work
3. If nothing is in progress, find the current milestone via `gh api repos/mpryor/nothing-less/milestones --jq '.[] | select(.open_issues > 0) | {title, open_issues}' | head -5`
4. List issues in that milestone sorted by priority: `gh issue list --milestone "<milestone>" --label "priority: critical" --state open` (then high, medium, low)
5. Pick the highest priority open issue that has no unresolved dependencies
6. Move it to "In Progress" on the project board and begin work
