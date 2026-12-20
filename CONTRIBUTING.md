# Contributing to This Project

nless is written in Rust. Install a stable toolchain with [rustup](https://rustup.rs/), then:

```bash
cargo run --release -- tests/golden/inputs/people-1000.csv
cargo test --release
```

[How nless works inside](https://mpryor.github.io/nothing-less/internals/) is a short tour of the code.

## Semantic Commit Messages
Make sure to follow the [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/) specification when making commits.

## Tests

Some tests compare whole screens and batch output with saved files in `tests/golden/`. If you change what is shown on purpose, add the case's name and the reason to `tests/golden/divergences.txt`, rewrite its file, and check the diff:

```bash
NLESS_GOLDEN_BLESS=case_name cargo test --release golden
git diff tests/golden/expected
```

### Performance tests
These load a million rows and stream 50,000 lines a second, with a time limit on each step. They are skipped by default; run them on an idle machine:

```bash
cargo test --release --bin nless perf_tests -- --ignored --nocapture --test-threads=1
```

## Releasing
Pushing to `main` never releases.

1. Set the version in `Cargo.toml`, run `cargo build` to update `Cargo.lock`, and give the version a section in `CHANGELOG.md`.
2. Run the **Release** workflow. It tests, builds and tries out the packages for every platform. Tick "publish" to also upload them to PyPI, tag the commit, create the GitHub release and update the Homebrew formula in `mpryor/homebrew-tap`. A pre-release does not go to Homebrew.

If publishing stops part-way, re-run the failed jobs of that run; files PyPI already has are passed over. PyPI never accepts a file name twice, even after the file is deleted, so a version it refuses has to be released under a new number. The formula is built from the source package attached to the GitHub release; **Update Homebrew Formula** can be run by hand to repeat that step for a version.

A pre-release is written `2.0.0-rc.1` in `Cargo.toml`, and is `2.0.0rc1` on PyPI and as a tag.

## The Python version
nless was a Python app up to 1.18.0. That code is on the `python-1.x` branch.
