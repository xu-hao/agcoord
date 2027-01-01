"""Pure rendering of persisted observations and strict history wire validation."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest

from agcoord.allocation_history import validate_history
from agcoord.tui_history import history_columns, render_history


def recorded(points, *, end=300):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return {
        "captured_at": (start + timedelta(seconds=end)).isoformat(),
        "window_seconds": 300, "interval_seconds": 1, "retention_seconds": 900,
        "state": "recorded", "incident": None,
        "samples": [{"captured_at": (start + timedelta(seconds=at)).isoformat(),
                     "runtimes": {} if used is None else {
                         "local": {"capacities": {"cpu": cap}, "allocations": {"cpu": used}}
                     }} for at, used, cap in points],
    }


def test_capacity_shares_peak_bins_zero_missing_and_overflow():
    document = recorded([(0, 0, 8), (60, 2, 8), (61, 4, 8), (120, None, 8),
                         (180, 8, 8), (240, 10, 8), (300, 10, 8)])
    assert validate_history(document)
    assert history_columns(document, "local/resource:cpu", 5) == [0, 50, None, 100, 125]
    graph = render_history(document, "local/resource:cpu", "local / cpu", 12).plain.splitlines()
    assert graph[1][7:] == "   █↑"
    assert graph[2][7:] == " ▄ ██"
    assert graph[3][7:] == "·█?██"


def test_capacity_changes_missing_runtime_zero_capacity_and_empty_history():
    document = recorded([(0, 4, 8), (60, None, 8), (121, 4, 16)], end=121)
    assert history_columns(document, "local/resource:cpu", 5) == [None, None, 50, None, 25]
    assert history_columns(recorded([(300, 0, 0)]), "local/resource:cpu", 1) == [None]
    assert history_columns(recorded([]), "local/resource:cpu", 5) == [None] * 5
    assert history_columns(recorded([(300, 0, 8)]), "local/resource:cpu", 5) == [None] * 4 + [0]


def test_a_sub_bin_gap_is_an_observed_peak_and_wholly_missing_bins_are_unknown():
    document = recorded([(0, 0, 8), (59, 4, 8), (300, 8, 8)])
    assert history_columns(document, "local/resource:cpu", 5) == [50, None, None, None, 100]
    assert "Observed peak/bin" in render_history(document, "local/resource:cpu", "local / cpu", 78).plain
    document["samples"].insert(1, recorded([(30, None, 8)])["samples"][0])
    assert history_columns(document, "local/resource:cpu", 5)[0] is None


@pytest.mark.parametrize("width", [20, 78, 158])
def test_narrow_graph_clips_labels_and_keeps_six_rows(width):
    graph = render_history(recorded([(300, 0, 8)]), "local/resource:cpu", "local / " + "resource" * 30, width)
    assert len(graph.plain.splitlines()) == 6
    assert max(len(line) for line in graph.plain.splitlines()) <= width


@pytest.mark.parametrize("change", [
    {"samples": {}}, {"captured_at": "not-a-time"}, {"state": []},
    {"window_seconds": True}, {"retention_seconds": 0}, {"incident": {}},
    {"samples": [{"captured_at": "2026-01-01T00:00:00Z", "runtimes": {"local": {
        "capacities": {"cpu": 8}, "allocations": {"cpu": False},
    }}}]},
])
def test_invalid_internal_history_is_refused(change):
    document = recorded([])
    document.update(change)
    assert not validate_history(document)


def test_reader_and_renderer_never_mutate_history():
    document = recorded([(0, 0, 8), (300, 8, 8)])
    before = deepcopy(document)
    for width in (78, 158, 78):
        assert validate_history(document)
        render_history(document, "local/resource:cpu", "local / cpu", width)
    assert document == before


def test_graph_labels_read_time_in_utc_for_iso_offset_timestamps():
    document = recorded([(300, 0, 8)])
    document["captured_at"] = "2026-01-01T01:05:00+01:00"
    line = render_history(document, "local/resource:cpu", "local / cpu", 78).plain.splitlines()[4]
    assert line.startswith("       5m ago")
    assert line.endswith("00:05:00Z")
    assert len(line) == 78
