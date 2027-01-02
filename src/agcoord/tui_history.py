"""Pure rendering of broker-recorded allocation history; no sampling or persistence."""

from datetime import datetime, timedelta, timezone
from rich.text import Text

_BRAILLE_BITS = (
    (0x01, 0x08),
    (0x02, 0x10),
    (0x04, 0x20),
    (0x40, 0x80),
)
_PLOT_ROWS = 4
_AXIS_WIDTH = 6
_Y_AXES = ("100% ┼", "     │", " 50% ┼", "  0% ┼")
_TICK_STEPS = (1, 2, 5, 10, 15, 30, 60, 120, 180, 300)


def _set_subpixel(canvas: list[list[int]], px: int, py: int) -> None:
    rows = len(canvas)
    cols = len(canvas[0]) if rows else 0
    if 0 <= py < rows * 4 and 0 <= px < cols * 2:
        canvas[py // 4][px // 2] |= _BRAILLE_BITS[py % 4][px % 2]


def _braille_line(canvas: list[list[int]], x0: int, y0: int, x1: int, y1: int) -> None:
    """Draw a 2x4 Braille subpixel segment using integer Bresenham."""
    dx = abs(x1 - x0)
    dy = abs(y1 - y0)
    sx = 1 if x0 < x1 else -1
    sy = 1 if y0 < y1 else -1
    err = dx - dy
    x, y = x0, y0
    while True:
        _set_subpixel(canvas, x, y)
        if x == x1 and y == y1:
            break
        e2 = 2 * err
        if e2 > -dy:
            err -= dy
            x += sx
        if e2 < dx:
            err += dx
            y += sy


def _binned_samples(
    history: dict, key: str, width: int
) -> list[tuple[float | None, bool, float | None, float | None]]:
    """Aggregate each time bin to (peak_share, explicit_unknown, min_ts, max_ts)."""
    values_by_bin: list[list[float | None]] = [[] for _ in range(width)]
    times_by_bin: list[list[float]] = [[] for _ in range(width)]
    end = datetime.fromisoformat(history["captured_at"]).timestamp()
    window = history["window_seconds"]
    begin = end - window
    runtime, _, resource = key.rpartition("/resource:")
    for sample in history["samples"]:
        at = datetime.fromisoformat(sample["captured_at"]).timestamp()
        if at < begin or at > end:
            continue
        index = min(width - 1, int((at - begin) / window * width))
        value = None
        values = sample["runtimes"].get(runtime)
        if values is not None and resource in values["capacities"]:
            capacity = values["capacities"][resource]
            used = values["allocations"][resource]
            value = 100.0 * used / capacity if capacity > 0 else None
        values_by_bin[index].append(value)
        times_by_bin[index].append(at)
    result: list[tuple[float | None, bool, float | None, float | None]] = []
    for values, times in zip(values_by_bin, times_by_bin):
        if not values:
            result.append((None, False, None, None))
        elif any(value is None for value in values):
            result.append((None, True, None, None))
        else:
            known = [value for value in values if value is not None]
            result.append((max(known), False, min(times), max(times)))
    return result


def history_columns(history: dict, key: str, width: int) -> list[float | None]:
    """Peak share per time bin, never interpolating across missing observations."""
    return [value for value, _, _, _ in _binned_samples(history, key, width)]


def _subpixel_y(value: float) -> int:
    max_py = 4 * _PLOT_ROWS - 1
    if value <= 0:
        return max_py
    if value >= 100:
        return 0
    return min(max_py - 1, max(0, round((1.0 - value / 100.0) * max_py)))


def _curve_style(peak: float | None, *, overflow: bool = False) -> str:
    if overflow:
        return "bold red"
    if peak is not None and peak >= 90:
        return "red"
    if peak is not None and peak >= 70:
        return "yellow"
    return "#12437a"


def _x_axis(end_utc: datetime, window: int, plot_width: int) -> tuple[Text, Text]:
    """Render the X-axis rule and non-colliding UTC time tick labels."""
    begin_utc = end_utc - timedelta(seconds=window)
    axis_chars = ["─"] * plot_width
    label_chars = [" "] * plot_width
    sub_width = 2 * plot_width

    def col_for(moment: datetime) -> int:
        elapsed = (moment - begin_utc).total_seconds()
        px = min(sub_width - 1, max(0, int(elapsed / window * sub_width)))
        return px // 2

    def can_place(start: int, size: int, pad: int = 2) -> bool:
        lo = max(0, start - pad)
        hi = min(plot_width, start + size + pad)
        return all(ch == " " for ch in label_chars[lo:hi])

    def write_label(
        col: int, lbl: str, *, pad: int = 2, anchor: str = "center"
    ) -> bool:
        if len(lbl) > plot_width:
            return False
        if anchor == "left":
            start = 0
        elif anchor == "right":
            start = plot_width - len(lbl)
        else:
            start = max(0, min(plot_width - len(lbl), col - len(lbl) // 2))
        if not can_place(start, len(lbl), pad=pad):
            return False
        label_chars[start : start + len(lbl)] = lbl
        if 0 <= col < plot_width:
            axis_chars[col] = "┴"
        return True

    fmt = "%H:%M:%SZ" if plot_width >= 9 else "%H:%MZ"
    write_label(plot_width - 1, end_utc.strftime(fmt), anchor="right")
    write_label(
        0,
        begin_utc.strftime(fmt if plot_width >= 20 else "%H:%MZ"),
        anchor="left",
    )

    if plot_width >= 31 and window >= 2:
        max_intervals = max(1, plot_width // 14)
        step = next(
            (s for s in _TICK_STEPS if window / s <= max_intervals),
            _TICK_STEPS[-1],
        )
        begin_ts = begin_utc.timestamp()
        end_ts = end_utc.timestamp()
        tick_ts = (int(begin_ts) // step + 1) * step
        while tick_ts < end_ts:
            moment = datetime.fromtimestamp(tick_ts, tz=timezone.utc)
            write_label(col_for(moment), moment.strftime("%H:%M:%SZ"))
            tick_ts += step

    return (
        Text("     └" + "".join(axis_chars), style="dim"),
        Text("      " + "".join(label_chars), style="dim"),
    )


def _window_text(seconds: int) -> str:
    minutes, rem = divmod(seconds, 60)
    return f"{minutes}m" if minutes and rem == 0 else f"{seconds}s"


def _header_line(
    label: str, width: int, *, active_graph: bool, incident: dict | None
) -> Text:
    title = f"Allocation history · {label} · % capacity"
    if active_graph and incident is not None:
        notice = f"Recording {incident['state']} · {incident['message']}"
        prefix = f"Allocation history · {label}"
        budget = width - len(notice) - 3
        if budget >= 12:
            if len(prefix) > budget:
                prefix = prefix[: max(1, budget - 1)] + "…"
            line = Text()
            line.append(prefix + " · ", style="bold")
            line.append(notice, style="bold red")
            return line
        return Text(notice, style="bold red")
    line = Text()
    line.append(title, style="bold")
    if active_graph:
        for suffix in (" · Observed peak/bin · ↑ >100%", " · peak/bin · ↑ >100%"):
            if len(title) + len(suffix) <= width:
                line.append(suffix, style="dim")
                break
    return line


def render_history(
    history: dict | None,
    key: str | None,
    label: str,
    width: int,
    error: str | None = None,
) -> Text:
    """Seven lines: header, four 2x4 Braille plot rows, X-axis rule, and UTC time ticks."""
    width = max(8, width)
    incident = history["incident"] if history is not None else None
    active_graph = (
        error is None
        and history is not None
        and history["state"] != "not-recorded"
        and key is not None
    )
    lines = [
        _header_line(label, width, active_graph=active_graph, incident=incident)
    ]
    if error is not None or history is None:
        lines.extend(
            (
                Text("History unavailable; current allocations remain in the table."),
                Text(error or "No history response yet."),
                Text(""),
                Text(""),
                Text(""),
                Text("Enter: full runtime details", style="dim"),
            )
        )
    elif history["state"] == "not-recorded":
        lines.extend(
            (
                Text("No broker history recorded yet."),
                Text("Start an upgraded broker to begin recording."),
                Text(""),
                Text(""),
                Text(""),
                Text("Enter: full runtime details", style="dim"),
            )
        )
    elif key is None:
        span = _window_text(history["window_seconds"])
        lines.extend(
            (
                Text("Select a resource row to see its allocation history."),
                Text("Budget rows are daily counters, not resource allocations."),
                Text(""),
                Text(""),
                Text(""),
                Text(
                    f"Broker history · last {span} · Enter: full runtime details",
                    style="dim",
                ),
            )
        )
    else:
        plot_width = max(1, width - _AXIS_WIDTH)
        sub_width = 2 * plot_width
        window = history["window_seconds"]
        interval = history["interval_seconds"]
        fine_subpixels = sub_width > window / interval
        sub_bins = _binned_samples(history, key, sub_width)
        canvas = [[0] * plot_width for _ in range(_PLOT_ROWS)]
        col_peaks: list[float | None] = [None] * plot_width
        overflow_cols = [False] * plot_width

        prev: tuple[int, int, float, float] | None = None
        for px, (value, explicit_unknown, min_at, max_at) in enumerate(sub_bins):
            if value is None:
                if explicit_unknown or not fine_subpixels:
                    prev = None
                continue
            col = px // 2
            col_peaks[col] = (
                value if col_peaks[col] is None else max(col_peaks[col], value)
            )
            if value > 100:
                overflow_cols[col] = True
            py = _subpixel_y(value)
            assert min_at is not None and max_at is not None
            if prev is not None and (
                px == prev[0] + 1 or min_at - prev[2] <= interval + 1e-6
            ):
                _braille_line(canvas, prev[0], prev[1], px, py)
                seg_peak = max(prev[3], value)
                for touched in range(prev[0] // 2, col + 1):
                    if col_peaks[touched] is None:
                        col_peaks[touched] = seg_peak
            else:
                _set_subpixel(canvas, px, py)
            prev = (px, py, max_at, value)

        for row_idx, axis in enumerate(_Y_AXES):
            line = Text()
            line.append(axis, style="dim")
            for col in range(plot_width):
                if row_idx == 0 and overflow_cols[col]:
                    line.append("↑", style=_curve_style(col_peaks[col], overflow=True))
                elif canvas[row_idx][col]:
                    line.append(
                        chr(0x2800 | canvas[row_idx][col]),
                        style=_curve_style(col_peaks[col]),
                    )
                else:
                    line.append(" ")
            lines.append(line)

        end_utc = datetime.fromisoformat(history["captured_at"]).astimezone(timezone.utc)
        lines.extend(_x_axis(end_utc, window, plot_width))

    if not active_graph and incident is not None:
        lines[-1] = Text(
            f"Recording {incident['state']} · {incident['message']}",
            style="bold red",
        )
    for line in lines:
        line.truncate(width, overflow="ellipsis")
    return Text("\n").join(lines)
