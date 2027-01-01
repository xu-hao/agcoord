"""Regenerate the terminal UI screenshots from the kept synthetic snapshot.

Run from a checkout with the package and its Textual dependency installed:

    python docs/assets/export_tui_screenshots.py

The command starts the current `agc tui` application against the fixed in-memory snapshot in
`tui-snapshot.json` (neutral repositories, agents, labels, and timestamps; no broker,
credentials, or network), drives it through Textual's test pilot, and writes two SVG exports
next to the snapshot: `agcoord-tui.svg` (the jobs view with the second row selected) and
`agcoord-tui-utilization.svg` (the utilization view). `--output-dir` writes them elsewhere.
"""

from __future__ import annotations

import argparse
import asyncio
from copy import deepcopy
from datetime import datetime, timedelta
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
SNAPSHOT = HERE / "tui-snapshot.json"
SIZE = (100, 24)
JOBS_IMAGE = "agcoord-tui.svg"
UTILIZATION_IMAGE = "agcoord-tui-utilization.svg"


class SnapshotClient:
    """The read-only client surface the application uses, answered from one snapshot."""

    def __init__(self, snapshot: dict) -> None:
        self._snapshot = snapshot

    def allocation_history(self) -> dict:
        end = datetime.fromisoformat(self._snapshot["captured_at"])
        samples = []
        # A synthetic persisted broker history, independent of the application's reads.
        for elapsed in range(0, 301, 2):
            phase = min(5, elapsed // 50)
            local_share = (0, .25, .5, 1, .75, .5)[phase]
            pool_share = (.25, .5, 1, .5, 0, .25)[phase]
            runtimes = {}
            for name, capacities, share in [
                ("local", self._snapshot["capacities"], local_share),
                *((pool["name"], pool["capacities"], pool_share)
                  for pool in self._snapshot.get("overflow_pools", [])),
            ]:
                runtimes[name] = {"capacities": capacities, "allocations": {
                    resource: int(capacity * share) for resource, capacity in capacities.items()
                }}
            if elapsed == 300:
                runtimes["local"]["allocations"] = deepcopy(self._snapshot["allocations"])
                for pool in self._snapshot.get("overflow_pools", []):
                    runtimes[pool["name"]]["allocations"] = deepcopy(pool["allocations"])
            samples.append({"captured_at": (end - timedelta(seconds=300 - elapsed)).isoformat(), "runtimes": runtimes})
        return {"captured_at": end.isoformat(), "window_seconds": 300,
                "interval_seconds": 1, "retention_seconds": 900, "state": "recorded", "incident": None, "samples": samples}

    def snapshot(self, **_filters: object) -> dict:
        return deepcopy(self._snapshot)


async def _settled(pilot) -> None:
    for _ in range(10):
        await pilot.pause()
        if not list(pilot.app.workers):
            break
        await pilot.app.workers.wait_for_complete()
    await pilot.pause()


async def export(snapshot_path: Path, output_dir: Path, *, size: tuple[int, int] = SIZE) -> list[Path]:
    from agcoord.tui import build_app

    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    output_dir.mkdir(parents=True, exist_ok=True)
    client = SnapshotClient(snapshot)
    app = build_app(lambda: client, refresh_interval=3600)
    written = []
    async with app.run_test(size=size) as pilot:
        await _settled(pilot)
        await pilot.press("down")
        await _settled(pilot)
        written.append(Path(app.save_screenshot(JOBS_IMAGE, str(output_dir))))
        await pilot.press("u", "down")
        await _settled(pilot)
        written.append(Path(app.save_screenshot(UTILIZATION_IMAGE, str(output_dir))))
    return written


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--snapshot", type=Path, default=SNAPSHOT)
    parser.add_argument("--output-dir", type=Path, default=HERE)
    parser.add_argument("--width", type=int, default=SIZE[0])
    parser.add_argument("--height", type=int, default=SIZE[1])
    arguments = parser.parse_args(argv)
    for path in asyncio.run(export(arguments.snapshot, arguments.output_dir, size=(arguments.width, arguments.height))):
        print(path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
