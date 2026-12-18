"""Print Cargo.toml's version as PyPI and the git tags write it
(2.0.0-rc.1 is 2.0.0rc1), for the release workflow's outputs, and write that
version's CHANGELOG.md section to the file named on the command line."""

import re
import sys
import tomllib

version = tomllib.load(open("Cargo.toml", "rb"))["package"]["version"]
changelog = open("CHANGELOG.md", encoding="utf-8").read()
section = re.search(
    rf"^## {re.escape(version)}(?: [^\n]*)?\n(.*?)(?=^## |\Z)", changelog, re.M | re.S
)
if not section or not section[1].strip():
    sys.exit(f"CHANGELOG.md has no notes for {version}")
open(sys.argv[1], "w", encoding="utf-8").write(section[1].strip() + "\n")

release, _, pre = version.partition("-")
print(f"version={release}{pre.replace('.', '')}")
print(f"prerelease={'true' if pre else 'false'}")
