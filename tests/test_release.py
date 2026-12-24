"""The version agrees everywhere it appears, and the changelog is ready for the next release."""

from __future__ import annotations

import importlib.metadata
import re
import tomllib
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def _version() -> str:
    with (ROOT / "pyproject.toml").open("rb") as f:
        version = tomllib.load(f)["project"]["version"]
    assert isinstance(version, str)
    return version


def test_installed_version_matches_pyproject() -> None:
    assert importlib.metadata.version("recordhub") == _version()


def test_changelog_has_unreleased_then_the_current_release() -> None:
    headings = re.findall(r"^## (.+)$", (ROOT / "CHANGELOG.md").read_text(), re.MULTILINE)
    assert headings[0] == "Unreleased", headings[:2]
    match = re.fullmatch(r"\[(\d+\.\d+\.\d+)\] - (\d{4}-\d{2}-\d{2})", headings[1])
    assert match, f"expected '## [x.y.z] - YYYY-MM-DD', got {headings[1]!r}"
    assert match.group(1) == _version()
    date.fromisoformat(match.group(2))


def test_readme_status_names_the_version() -> None:
    readme = (ROOT / "README.md").read_text()
    status = readme.split("\n## Status\n", 1)[1].split("\n## ", 1)[0]
    assert f"Version {_version()}" in status
