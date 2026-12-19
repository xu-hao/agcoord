"""The documentation check runs the strict build Read the Docs runs, with this repository's configuration."""

from __future__ import annotations

from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from conftest import ROOT


CHECKER = ROOT / "scripts" / "check-docs"


def _documentation(tmp_path: Path, heading_level: int) -> Path:
    """A two-page site on the repository's Sphinx configuration.

    The index links to an anchor on a heading of `heading_level` in the other page, the way a
    changelog entry links to a section of a guide.
    """
    source = tmp_path / "docs"
    (source / "assets").mkdir(parents=True)
    shutil.copy2(ROOT / "docs" / "conf.py", source / "conf.py")
    shutil.copy2(
        ROOT / "docs" / "assets" / "agcoord-gourd-mascot.png",
        source / "assets" / "agcoord-gourd-mascot.png",
    )
    (source / "index.md").write_text(
        "# Index\n\n```{toctree}\nguide\n```\n\n"
        "See [the deep section](guide.md#deep-section).\n"
    )
    headings = [f"{'#' * level} Level {level}\n\nText.\n" for level in range(1, heading_level)]
    headings.append(f"{'#' * heading_level} Deep section\n\nText.\n")
    (source / "guide.md").write_text("\n".join(headings))
    return source


def _check(source: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(CHECKER), "--source", str(source)],
        capture_output=True,
        text=True,
        timeout=120,
    )


@pytest.mark.parametrize("heading_level", [3, 4])
def test_a_link_to_an_anchored_heading_passes(tmp_path: Path, heading_level: int) -> None:
    source = _documentation(tmp_path, heading_level)

    completed = _check(source)

    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert sorted(path.name for path in source.iterdir()) == [
        "assets",
        "conf.py",
        "guide.md",
        "index.md",
    ]


def test_a_link_to_a_level_five_heading_fails_the_check(tmp_path: Path) -> None:
    source = _documentation(tmp_path, 5)

    completed = _check(source)

    assert completed.returncode == 1
    assert "local id not found in doc 'guide': 'deep-section'" in completed.stderr
    assert "documentation build refused" in completed.stderr
