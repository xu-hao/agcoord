from __future__ import annotations

import importlib.util
from pathlib import Path
import re

import pytest

pytest.importorskip("textual", reason="the TUI dependency is not installed")

ASSETS = Path(__file__).resolve().parent.parent / "docs" / "assets"


def _exporter():
    spec = importlib.util.spec_from_file_location(
        "export_tui_screenshots", ASSETS / "export_tui_screenshots.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_export_command_renders_both_views_from_the_kept_snapshot(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
):
    exporter = _exporter()

    assert exporter.main(["--output-dir", str(tmp_path)]) == 0

    jobs = tmp_path / "agcoord-tui.svg"
    utilization = tmp_path / "agcoord-tui-utilization.svg"
    assert sorted(path.name for path in tmp_path.iterdir()) == [
        utilization.name,
        jobs.name,
    ]
    assert capsys.readouterr().out.splitlines() == [str(jobs), str(utilization)]
    for image in (jobs, utilization):
        assert image.read_text(encoding="utf-8").startswith("<svg")
    # Textual writes each glyph of a line as separate markup, so compare the joined text.
    jobs_text = _text(jobs)
    assert "github.com/acme/web" in jobs_text
    assert "check-5d2e77b1c3a9" in jobs_text
    utilization_text = _text(utilization)
    assert "utilization" in utilization_text
    assert "gcp-batch" in utilization_text
    assert "cpu-h" in utilization_text
    assert "Allocation history" in utilization_text
    assert "local / cpu" in utilization_text
    assert "100% ┼" in utilization_text
    assert "50% ┼" in utilization_text
    assert "0% ┼" in utilization_text
    assert "└┴" in utilization_text
    assert "09:36:12Z" in utilization_text
    assert "09:41:12Z" in utilization_text
    assert "⣀" in utilization_text and "⠉" in utilization_text
    assert "? no data" not in utilization_text


def _text(path: Path) -> str:
    body = path.read_text(encoding="utf-8")
    pieces = re.findall(r"<text[^>]*>([^<]*)</text>", body)
    return "".join(pieces).replace("&#160;", " ")
