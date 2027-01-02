"""Pure rendering of persisted observations and strict history wire validation."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
import re

import pytest

from agcoord.allocation_history import validate_history
from agcoord.tui_history import history_columns, render_history


def recorded(points, *, end=300):
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    return {
        "captured_at": (start + timedelta(seconds=end)).isoformat(),
        "window_seconds": 300,
        "interval_seconds": 1,
        "retention_seconds": 900,
        "state": "recorded",
        "incident": None,
        "samples": [
            {
                "captured_at": (start + timedelta(seconds=at)).isoformat(),
                "runtimes": {}
                if used is None
                else {
                    "local": {
                        "capacities": {"cpu": cap},
                        "allocations": {"cpu": used},
                    }
                },
            }
            for at, used, cap in points
        ],
    }


def _is_braille_nonempty(ch: str) -> bool:
    return 0x2800 < ord(ch) <= 0x28FF


def test_capacity_shares_peak_bins_zero_missing_and_overflow():
    document = recorded(
        [
            (0, 0, 8),
            (60, 2, 8),
            (61, 4, 8),
            (120, None, 8),
            (180, 8, 8),
            (240, 10, 8),
            (300, 10, 8),
        ]
    )
    assert validate_history(document)
    assert history_columns(document, "local/resource:cpu", 5) == [
        0,
        50,
        None,
        100,
        125,
    ]
    graph = render_history(
        document, "local/resource:cpu", "local / cpu", 11
    ).plain.splitlines()
    assert len(graph) == 7
    assert [line[:6] for line in graph[1:5]] == [
        "100% ┼",
        "     │",
        " 50% ┼",
        "  0% ┼",
    ]
    assert graph[1][6:] == "   ⠁↑"
    assert graph[2][6:] == "     "
    assert graph[3][6:] == " ⠁   "
    assert graph[4][6:] == "⡀    "
    assert graph[5].startswith("     └")


def test_braille_curve_connects_observations_and_breaks_cleanly_across_missing_gaps():
    points = []
    for sec in range(0, 301):
        if 140 <= sec < 190:
            continue  # Unobserved broker downtime gap: must remain blank.
        if sec == 245:
            points.append((sec, None, 100))  # Explicit missing runtime sample.
            continue
        if sec < 40:
            used = 0
        elif sec < 55:
            used = 1  # Small positive value (>0%) must sit strictly above 0%.
        elif sec < 110:
            used = round(100 * (sec - 55) / 55)
        elif sec < 140:
            used = 100
        elif sec < 245:
            used = 50
        elif sec < 275:
            used = 80
        else:
            used = 120
        points.append((sec, used, 100))
    document = recorded(points)

    for width in (78, 158):
        rendered = render_history(
            document, "local/resource:cpu", "local / cpu", width
        )
        lines = rendered.plain.splitlines()
        assert len(lines) == 7
        assert "?" not in rendered.plain
        plot_width = width - 6
        plot_rows = [line[6:] for line in lines[1:5]]
        assert all(len(row) == plot_width for row in plot_rows)

        # Known 0% draws bottom Braille dots on the 0% row, while positive 1% draws above 0x28C0.
        zero_col = int(10 / 300 * (2 * plot_width)) // 2
        assert plot_rows[3][zero_col] == "⣀"
        assert all(plot_rows[r][zero_col] == " " for r in range(3))

        tiny_pos_col = int(47 / 300 * (2 * plot_width)) // 2
        assert plot_rows[3][tiny_pos_col] == "⠤"

        # Continuous 1-second series has no subpixel aliasing gaps, even at 158 columns.
        ramp_start = int(60 / 300 * (2 * plot_width)) // 2 + 1
        ramp_end = int(135 / 300 * (2 * plot_width)) // 2
        for col in range(ramp_start, ramp_end):
            assert any(_is_braille_nonempty(plot_rows[r][col]) for r in range(4))

        # Interior of the 140..190s unobserved gap is completely empty across all four plot rows.
        gap_start = int(148 / 300 * (2 * plot_width)) // 2
        gap_end = int(182 / 300 * (2 * plot_width)) // 2
        assert gap_end > gap_start
        for col in range(gap_start, gap_end):
            assert all(plot_rows[r][col] == " " for r in range(4))

        # >100% overflow paints ↑ on the top row.
        overflow_col = plot_width - 2
        assert plot_rows[0][overflow_col] == "↑"

        # Curve spans retain crisp non-dimmed colors against the light background.
        curve_styles = {
            str(span.style)
            for span in rendered.spans
            if span.style and "dim" not in str(span.style)
        }
        assert {"#12437a", "yellow", "red", "bold red"} <= curve_styles


def test_capacity_changes_missing_runtime_zero_capacity_and_empty_history():
    document = recorded([(0, 4, 8), (60, None, 8), (121, 4, 16)], end=121)
    assert history_columns(document, "local/resource:cpu", 5) == [
        None,
        None,
        50,
        None,
        25,
    ]
    assert history_columns(recorded([(300, 0, 0)]), "local/resource:cpu", 1) == [
        None
    ]
    assert history_columns(recorded([]), "local/resource:cpu", 5) == [None] * 5
    assert history_columns(
        recorded([(300, 0, 8)]), "local/resource:cpu", 5
    ) == [None] * 4 + [0]
    empty_lines = render_history(
        recorded([]), "local/resource:cpu", "local / cpu", 78
    ).plain.splitlines()
    assert all(line[6:].strip() == "" for line in empty_lines[1:5])


def test_a_sub_bin_gap_is_an_observed_peak_and_wholly_missing_bins_are_unknown():
    document = recorded([(0, 0, 8), (59, 4, 8), (300, 8, 8)])
    assert history_columns(document, "local/resource:cpu", 5) == [
        50,
        None,
        None,
        None,
        100,
    ]
    assert (
        "Observed peak/bin"
        in render_history(document, "local/resource:cpu", "local / cpu", 78).plain
    )
    document["samples"].insert(1, recorded([(30, None, 8)])["samples"][0])
    assert history_columns(document, "local/resource:cpu", 5)[0] is None


@pytest.mark.parametrize("width", [8, 12, 20, 40, 78, 98, 158])
def test_responsive_widths_clip_labels_keep_seven_rows_and_prevent_tick_collisions(
    width,
):
    document = recorded([(300, 0, 8)])
    document["captured_at"] = "2026-01-01T01:05:00+01:00"
    graph = render_history(
        document, "local/resource:cpu", "local / " + "resource" * 30, width
    )
    lines = graph.plain.splitlines()
    assert len(lines) == 7
    assert max(len(line) for line in lines) <= width
    rule = lines[5]
    ticks = lines[6]
    assert rule.startswith("     └")
    assert set(rule[6:]) <= {"─", "┴"}
    labels = list(re.finditer(r"\S+", ticks))
    for prev_match, next_match in zip(labels, labels[1:]):
        assert next_match.start() - prev_match.end() >= 2
    tick_cols = [idx for idx, ch in enumerate(rule) if ch == "┴"]
    assert len(tick_cols) == len(labels)
    if width >= 26:
        assert ticks.startswith("      00:00:00Z")
        assert ticks.endswith("00:05:00Z")
        assert len(ticks) == width
    if width >= 78:
        assert len(labels) >= 4
    if width == 158:
        assert "00:02:30Z" in ticks


def test_recorder_incident_remains_visible_without_hiding_braille_rows_or_ticks():
    document = recorded([(0, 0, 8), (300, 4, 8)])
    document["incident"] = {
        "state": "parked",
        "message": "database or disk is full",
        "failed_at": 100,
        "retry_at": 160,
    }
    active = render_history(
        document,
        "local/resource:cpu",
        "local / " + "very_long_resource_name_" * 4,
        78,
    )
    active_lines = active.plain.splitlines()
    assert len(active_lines) == 7
    assert "Recording parked · database or disk is full" in active_lines[0]
    assert active_lines[1].startswith("100% ┼")
    assert active_lines[5].startswith("     └")
    assert active_lines[6].endswith("00:05:00Z")
    assert any("bold red" in str(span.style) for span in active.spans)

    budget = render_history(document, None, "gcp-batch / cpu-h", 78)
    assert (
        "Recording parked · database or disk is full"
        in budget.plain.splitlines()[-1]
    )


@pytest.mark.parametrize(
    "change",
    [
        {"samples": {}},
        {"captured_at": "not-a-time"},
        {"state": []},
        {"window_seconds": True},
        {"retention_seconds": 0},
        {"incident": {}},
        {
            "samples": [
                {
                    "captured_at": "2026-01-01T00:00:00Z",
                    "runtimes": {
                        "local": {
                            "capacities": {"cpu": 8},
                            "allocations": {"cpu": False},
                        }
                    },
                }
            ]
        },
    ],
)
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
