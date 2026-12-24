"""Print the changelog entry for a release tag, after checking the tag matches the version.

Usage: python scripts/release_notes.py vX.Y.Z

Fails unless the tag is ``v`` followed by the version in ``pyproject.toml`` and
``CHANGELOG.md`` has a ``## [X.Y.Z] - date`` entry.
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def notes(tag: str) -> str:
    with (ROOT / "pyproject.toml").open("rb") as f:
        version = tomllib.load(f)["project"]["version"]
    if tag != f"v{version}":
        raise SystemExit(f"tag {tag} doesn't match the package version {version}")
    changelog = (ROOT / "CHANGELOG.md").read_text()
    match = re.search(
        rf"^## \[{re.escape(version)}\] - .*?\n(.*?)(?=^## |\Z)",
        changelog,
        re.MULTILINE | re.DOTALL,
    )
    if match is None:
        raise SystemExit(f"CHANGELOG.md has no entry for {version}")
    return match.group(1).strip() + "\n"


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    sys.stdout.write(notes(sys.argv[1]))
