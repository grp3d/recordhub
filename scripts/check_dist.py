"""Check the built wheel and source archive contain only what the package should ship.

Usage: python scripts/check_dist.py DIST_DIR

The wheel may hold only the ``recordhub`` package and its ``dist-info``; the source archive only
the library source, ``pyproject.toml``, ``README.md``, ``CHANGELOG.md``, ``LICENSE``, ``PKG-INFO``
and ``.gitignore`` (which the build backend always adds). Both file names must carry the version
in ``pyproject.toml``. Exits with status 1 and lists every problem otherwise.
"""

from __future__ import annotations

import sys
import tarfile
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SDIST_FILES = {"PKG-INFO", "pyproject.toml", "README.md", "CHANGELOG.md", "LICENSE", ".gitignore"}


def project_version() -> str:
    with (ROOT / "pyproject.toml").open("rb") as f:
        version = tomllib.load(f)["project"]["version"]
    assert isinstance(version, str)
    return version


def check_wheel(path: Path, version: str) -> list[str]:
    problems: list[str] = []
    dist_info = f"recordhub-{version}.dist-info/"
    with zipfile.ZipFile(path) as wheel:
        names = wheel.namelist()
    for name in names:
        if not (name.startswith("recordhub/") or name.startswith(dist_info)):
            problems.append(f"wheel: unexpected file {name}")
    if "recordhub/py.typed" not in names:
        problems.append("wheel: recordhub/py.typed is missing")
    if not any(n.startswith(dist_info) and n.endswith("/LICENSE") for n in names):
        problems.append("wheel: the licence file is missing from dist-info")
    return problems


def check_sdist(path: Path, version: str) -> list[str]:
    problems: list[str] = []
    top = f"recordhub-{version}/"
    with tarfile.open(path) as archive:
        members = [m for m in archive.getmembers() if not m.isdir()]
    for member in members:
        name = member.name
        if not name.startswith(top):
            problems.append(f"sdist: file outside {top}: {name}")
            continue
        rel = name[len(top) :]
        if rel not in SDIST_FILES and not rel.startswith("src/recordhub/"):
            problems.append(f"sdist: unexpected file {rel}")
    present = {m.name[len(top) :] for m in members}
    for required in sorted(SDIST_FILES):
        if required not in present:
            problems.append(f"sdist: {required} is missing")
    return problems


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    dist = Path(argv[1])
    version = project_version()
    wheels = sorted(dist.glob("*.whl"))
    sdists = sorted(dist.glob("*.tar.gz"))
    problems: list[str] = []
    if len(wheels) != 1 or len(sdists) != 1:
        problems.append(f"expected one wheel and one source archive in {dist}")
    else:
        wheel, sdist = wheels[0], sdists[0]
        if wheel.name != f"recordhub-{version}-py3-none-any.whl":
            problems.append(f"wheel name {wheel.name} doesn't carry version {version}")
        if sdist.name != f"recordhub-{version}.tar.gz":
            problems.append(f"source archive name {sdist.name} doesn't carry version {version}")
        problems += check_wheel(wheel, version)
        problems += check_sdist(sdist, version)
    for problem in problems:
        print(problem)
    if problems:
        return 1
    print(f"ok: {dist} holds a clean recordhub {version} wheel and source archive")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
