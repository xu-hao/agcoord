"""Pure rendering of broker-recorded allocation history; no sampling or persistence."""

from datetime import datetime, timezone
from rich.text import Text


def history_columns(history: dict, key: str, width: int) -> list[float | None]:
    """Peak share per time bin, never interpolating across missing observations."""
    bins: list[list[float | None]] = [[] for _ in range(width)]
    end = datetime.fromisoformat(history["captured_at"]).timestamp()
    window = history["window_seconds"]
    runtime, _, resource = key.rpartition("/resource:")
    for sample in history["samples"]:
        at = datetime.fromisoformat(sample["captured_at"]).timestamp()
        index = min(width - 1, int((at - end + window) / window * width))
        if at < end - window or at > end:
            continue
        value = None
        values = sample["runtimes"].get(runtime)
        if values is not None and resource in values["capacities"]:
            capacity = values["capacities"][resource]
            used = values["allocations"][resource]
            value = 100.0 * used / capacity if capacity > 0 else None
        bins[index].append(value)
    return [
        max(values) if values and all(value is not None for value in values) else None
        for values in bins
    ]


def render_history(history: dict | None, key: str | None, label: str, width: int, error: str | None = None) -> Text:
    """Six lines, with a fixed capacity scale and explicit time and missing-data keys."""
    width = max(8, width)
    lines = [Text(f"Allocation history · {label} · % capacity", style="bold")]
    if error is not None or history is None:
        lines.extend(Text(line) for line in (
            "History unavailable; current allocations remain in the table.",
            error or "No history response yet.", "", "", "Enter: full runtime details",
        ))
    elif history["state"] == "not-recorded":
        lines.extend(Text(line) for line in (
            "No broker history recorded yet.", "Start an upgraded broker to begin recording.",
            "", "", "Enter: full runtime details",
        ))
    elif key is None:
        lines.extend(Text(line) for line in (
            "Select a resource row to see its allocation history.",
            "Budget rows are daily counters, not resource allocations.",
            "",
            "",
            "Broker history · last 5m · Enter: full runtime details",
        ))
    else:
        values = history_columns(history, key, width - 7)
        for level, axis in ((100, "100% ┤ "), (50, " 50% ┤ "), (0, "  0% ┤ ")):
            line = Text(axis, style="dim")
            for value in values:
                if value is None:
                    glyph, style = ("?", "dim") if level == 0 else (" ", "")
                elif value == 0:
                    glyph, style = ("·", "#12437a") if level == 0 else (" ", "")
                else:
                    # Three cells, each with eight vertical levels. A positive value
                    # always paints at least one eighth; overflow has its own shape.
                    eighths = max(1, min(24, round(value / 100 * 24)))
                    offset = {100: 16, 50: 8, 0: 0}[level]
                    fill = max(0, min(8, eighths - offset))
                    glyph = " ▁▂▃▄▅▆▇█"[fill]
                    if level == 100 and value > 100:
                        glyph = "↑"
                    style = "red" if value >= 90 else "yellow" if value >= 70 else "#12437a"
                line.append(glyph, style=style)
            lines.append(line)
        end_label = datetime.fromisoformat(history["captured_at"]).astimezone(timezone.utc).strftime("%H:%M:%SZ")
        lines.append(Text("       5m ago" + " " * max(0, width - 22) + end_label, style="dim"))
        lines.append(Text("Observed peak/bin · · zero · ? no data · ↑ >100%", style="dim"))
    if history is not None and history["incident"] is not None:
        incident = history["incident"]
        lines[-1] = Text(f"Recording {incident['state']} · {incident['message']}", style="bold red")
    for line in lines:
        line.truncate(width, overflow="ellipsis")
    return Text("\n").join(lines)
