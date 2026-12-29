"""The source distribution ships a declared set of files, not whatever the build tree holds."""

import subprocess
import tomllib
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]


def _sdist_include() -> list[str]:
    config = tomllib.loads((_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    return config["tool"]["hatch"]["build"]["targets"]["sdist"]["include"]


def test_sdist_include_entries_are_root_anchored():
    # An unanchored pattern such as "docs" would also match nested paths with that name.
    entries = _sdist_include()
    assert entries
    assert all(entry.startswith("/") for entry in entries)
    assert len(entries) == len(set(entries))


def test_sdist_include_matches_tracked_top_level_entries():
    if not (_ROOT / ".git").exists():
        pytest.skip("needs a Git checkout (e.g. not an unpacked sdist)")
    listing = subprocess.run(
        ["git", "ls-files", "-z"], cwd=_ROOT, capture_output=True, check=True
    ).stdout.decode()
    tracked = {name.split("/")[0] for name in listing.split("\0") if name}
    included = {entry.lstrip("/") for entry in _sdist_include()}
    assert included == tracked, (
        "pyproject.toml [tool.hatch.build.targets.sdist] include is out of step with the "
        f"repository: missing {sorted(tracked - included)}, stale {sorted(included - tracked)}"
    )
