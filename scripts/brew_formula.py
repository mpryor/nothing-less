"""Print the Homebrew formula for a released version of nless:
packaging/nless.rb.in with the address and hash of the source package that is
attached to the version's GitHub release."""

import hashlib
import pathlib
import sys
import urllib.error
import urllib.request

version = sys.argv[1]
url = (
    "https://github.com/mpryor/nothing-less/releases/download/"
    f"{version}/nothing_less-{version}.tar.gz"
)
try:
    with urllib.request.urlopen(url) as r:
        sha256 = hashlib.sha256(r.read()).hexdigest()
except urllib.error.HTTPError as e:
    sys.exit(f"{url}: {e}; is there a GitHub release for {version}?")
template = pathlib.Path(__file__).parent.parent / "packaging" / "nless.rb.in"
print(template.read_text().replace("@URL@", url).replace("@SHA256@", sha256), end="")
