"""Print the Homebrew formula for a version of nothing-less that is on PyPI:
packaging/nless.rb.in with the source package's URL and hash filled in."""

import json
import pathlib
import sys
import urllib.request

version = sys.argv[1]
with urllib.request.urlopen(f"https://pypi.org/pypi/nothing-less/{version}/json") as r:
    files = json.load(r)["urls"]
sdist = next(f for f in files if f["packagetype"] == "sdist")
template = pathlib.Path(__file__).parent.parent / "packaging" / "nless.rb.in"
print(
    template.read_text()
    .replace("@URL@", sdist["url"])
    .replace("@SHA256@", sdist["digests"]["sha256"]),
    end="",
)
