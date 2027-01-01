"""A credential-free terminal view of all AGCoord machine work."""

from __future__ import annotations

import asyncio
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
import re
import shlex
import threading
from typing import Callable

from rich.text import Text

from .queue import (
    CoordinatorError,
    CoordinatorClient,
    TERMINAL_STATUSES,
    display_status,
    quiet_notice,
    format_batch_history,
    preparation_stage,
    subscribe_to_log,
)
from .claims import format_claims
from .resources import (
    placement_summary,
    reservation_summary,
    resource_enforcement_summary,
    waiting_summary,
)
from . import frame
from .tui_history import render_history

try:
    from textual.app import App, ComposeResult
    from textual.binding import Binding
    from textual.containers import Horizontal, Vertical, VerticalScroll
    from textual.events import Resize
    from textual.screen import ModalScreen
    from textual.widgets import Button, DataTable, Footer, Input, Label, OptionList, Static
    from textual.widgets.option_list import Option
except ImportError:  # pragma: no cover - the package declares Textual; CLI guard is tested
    App = None


_MISSING = (
    "the gate TUI needs Textual — install agcoord\n"
    "(the scriptable view is: agc list)"
)

_COMPACT_TABLE_WIDTH = 80
_COMPACT_POOL_WIDTH = 5
_COMPACT_BRANCH_WIDTH = 9
_COMPACT_LABEL_WIDTH = 12
_WIDE_POOL_WIDTH = 9
_WIDE_BRANCH_WIDTH = 27
#: The most output of one log that the log view holds.
_LOG_VIEW_BYTES = 1024 * 1024
# A live log is laid out again whenever output arrives. That takes about a tenth of a second
# for this much text, and more than a second for 1 MiB.
_LIVE_LOG_BYTES = 128 * 1024
_EARLIER_OUTPUT = "[earlier output not shown]\n"


def _live_log_tail(text: str) -> str:
    """Return the end of a live log that its view holds, from the start of a line."""
    kept = text.encode()[-_LIVE_LOG_BYTES:].decode(errors="ignore")
    # A line that fills the whole view has no earlier line end, so its end is shown.
    return _EARLIER_OUTPUT + (kept.partition("\n")[2] or kept)
_LEGACY_PID_AGENT = re.compile(r"pid:[1-9][0-9]*\Z")
_JOBS_VIEW_ACTIONS = frozenset(
    {"log", "cancel", "history", "kind", "repository", "pool", "agent"}
)


def _flexible_widths(viewport_width: int) -> tuple[int, int, int]:
    """Grow POOL and BRANCH to useful caps, then give LABEL the remaining width."""
    extra = max(0, viewport_width - _COMPACT_TABLE_WIDTH)
    pool_extra = min(extra, _WIDE_POOL_WIDTH - _COMPACT_POOL_WIDTH)
    remaining = extra - pool_extra
    branch_extra = min(remaining, _WIDE_BRANCH_WIDTH - _COMPACT_BRANCH_WIDTH)
    return (
        _COMPACT_POOL_WIDTH + pool_extra,
        _COMPACT_BRANCH_WIDTH + branch_extra,
        _COMPACT_LABEL_WIDTH + remaining - branch_extra,
    )


def _fitted_label_width(table: DataTable, row_count: int) -> int:
    """Fit LABEL around a required vertical scrollbar at supported widths."""
    _, _, preferred = _flexible_widths(table.size.width)
    header_height = table.header_height if table.show_header else 0
    needs_vertical_scrollbar = row_count + header_height > table.size.height
    if table.size.width < _COMPACT_TABLE_WIDTH or not needs_vertical_scrollbar:
        return preferred

    columns = table.ordered_columns
    label_index = 6
    fixed_render_width = sum(
        column.width
        for index, column in enumerate(columns)
        if index != label_index
    ) + 2 * table.cell_padding * len(columns)
    available_width = table.size.width - table.scrollbar_size_vertical
    return max(1, min(preferred, available_width - fixed_render_width))


async def _off_loop(operation: Callable[[], object]) -> object:
    """Run bounded coordinator I/O without owning the event loop's default executor."""
    loop = asyncio.get_running_loop()
    future: asyncio.Future[object] = loop.create_future()

    def deliver(value: object = None, error: BaseException | None = None) -> None:
        if future.done():
            return
        if error is None:
            future.set_result(value)
        else:
            future.set_exception(error)

    def invoke() -> None:
        try:
            value = operation()
        except BaseException as exc:
            try:
                loop.call_soon_threadsafe(deliver, None, exc)
            except RuntimeError:
                pass
        else:
            try:
                loop.call_soon_threadsafe(deliver, value, None)
            except RuntimeError:
                pass

    threading.Thread(target=invoke, name="agcoord-tui-io", daemon=True).start()
    return await future


def _moment(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def _elapsed(start: datetime | None, end: datetime | None) -> str:
    if start is None:
        return "—"
    if end is None:
        return "—"
    seconds = max(0, round((end - start).total_seconds()))
    if seconds < 60:
        return f"{seconds}s"
    minutes, seconds = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m {seconds:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes:02d}m"


def _age(row: dict, now: datetime | None = None) -> str:
    now = now or datetime.now(timezone.utc)
    return _elapsed(_moment(row["created_at"]), now)


def _duration(row: dict, now: datetime | None = None) -> str:
    started = _moment(row["started_at"])
    if started is None:
        return "—"
    now = now or datetime.now(timezone.utc)
    return _elapsed(started, _moment(row["finished_at"]) or now)


_STATUS_STYLES = {
    "running": "bold cyan",
    "preparing": "cyan",
    "queued": "bold yellow",
    "passed": "bold green",
    "failed": "bold red",
    "cancelled": "magenta",
    "interrupted": "bold magenta",
}
_QUIET_STYLE = "bold red"


def _state_cell(row: dict) -> Text:
    """STATE: the job's status, or ``preparing`` while a placed job's command has not started.

    An arrow marks a job that waits ahead of ordinary queued jobs because it was promoted. An
    exclamation mark marks a running job that has written no output for a long time; the
    details say for how long.
    """
    if quiet_notice(row):
        return _compact_cell("running !", style=_QUIET_STYLE)
    state = "preparing" if preparation_stage(row) is not None else str(row["status"])
    promoted = state == "queued" and row.get("promoted_at") is not None
    return _compact_cell(f"{state} ↑" if promoted else state, style=_STATUS_STYLES.get(state))


def _compact_cell(value: object, style: str | None = None) -> Text:
    """Render one fixed-width table value with an explicit overflow marker."""
    return Text(str(value), style=style, no_wrap=True, overflow="ellipsis")


def _number_cell(value: object, style: str | None = None) -> Text:
    """Render one amount, or the label over a column of them, against the right edge."""
    return Text(str(value), style=style, justify="right", no_wrap=True, overflow="ellipsis")


def _cell_equal(a: object, b: object) -> bool:
    """Compare table cells by both content and formatting."""
    if isinstance(a, Text) and isinstance(b, Text):
        return a.plain == b.plain and a.style == b.style and a._spans == b._spans
    return a == b


def _repository_label(repository: object) -> str:
    """Keep the compact REPO column readable across remote and local identities."""
    identity = str(repository).strip().rstrip("/")
    if identity.endswith("/.git"):
        identity = identity[:-5].rstrip("/")
    elif identity.endswith(".git"):
        identity = identity[:-4]
    return identity.rsplit("/", 1)[-1] or str(repository)


def _pool_label(row: dict) -> str:
    """Name the overflow pool a job was placed in, local once started, or — while unplaced."""
    pool = row.get("pool")
    if isinstance(pool, str) and pool:
        return pool
    if row.get("started_at") is not None or row.get("status") == "running":
        return "local"
    return "—"


def _memory_learning_text(pool: dict) -> str:
    state = pool.get("memory_learning") or {}
    if state.get("state") in {"cooldown", "incident"}:
        return (f"learning unavailable on this pool, because {state.get('reason')}"
                f" · {state['state']} · retry at {state.get('retry_at')}")
    return ""


def _overflow_pools_summary(snapshot: dict) -> str:
    """Summarize configured overflow pools, live allocations, and daily CPU-hour budgets."""
    pools = snapshot.get("overflow_pools")
    if not isinstance(pools, list) or not pools:
        return ""
    parts: list[str] = []
    for pool in pools:
        if not isinstance(pool, dict) or not pool.get("name"):
            continue
        capacities = pool.get("capacities") or {}
        allocations = pool.get("allocations") or {}
        preferred = [key for key in ("jobs", "cpu") if key in capacities]
        shown_keys = preferred or list(capacities.keys())
        items = [
            f"{key} {allocations.get(key, 0)}/{capacities[key]}"
            for key in shown_keys
        ]
        if pool.get("available") is False:
            since = pool.get("unavailable_since")
            items.insert(0, f"unavailable since {since}" if since else "unavailable")
        backoff = pool.get("capacity_backoff")
        if isinstance(backoff, dict) and backoff.get("until"):
            items.insert(0, f"backing off until {backoff['until']}")
        if _memory_learning_text(pool):
            items.append(_memory_learning_text(pool))
        budget = pool.get("budget")
        if (
            isinstance(budget, dict)
            and "remaining_cpu_hours" in budget
            and "cpu_hours_per_day" in budget
        ):
            remaining = float(budget["remaining_cpu_hours"])
            limit = float(budget["cpu_hours_per_day"])
            used = float(budget.get("used_cpu_hours", max(0.0, limit - remaining)))
            budget_text = f"budget {used:.1f}/{limit:g} cpu-h used"
            price = pool.get("cpu_hour_price")
            if isinstance(price, (int, float)) and not isinstance(price, bool):
                budget_text += f" (~${used * price:.2f}/${limit * price:.2f})"
            items.append(budget_text)
        detail = f" ({', '.join(items)})" if items else ""
        parts.append(f"overflow {pool['name']}{detail}")
    return " · ".join(parts)


# The most cells any amount takes. The formatters below never return more, and the number
# columns are never narrower, so no amount is ever cut.
_NUMBER_CELLS = 5
# A number column with room to spare keeps this much clear space beside its widest amount.
_WIDE_NUMBER_WIDTH = _NUMBER_CELLS + 2
_WAITING_WIDTH = max(_NUMBER_CELLS, len("WAITING"))
# %USED holds a bar and, after it, a percentage of this many cells: the bar takes the rest of
# the column, so its length follows the column's width and the two always fit together.
_PERCENT_CELLS = len(" 100%")
# The bar's length at 80 columns and its longest: a longer one would outweigh the table.
_COMPACT_METER_CELLS = 4
_WIDE_METER_CELLS = 20
# Label, width at 80 columns, width it grows to on a wider terminal, and whether it holds
# amounts, which are right-aligned.
_UTILIZATION_COLUMNS = (
    ("RUNTIME", 10, 16, False),
    ("STATUS", 13, 25, False),
    ("RESOURCE", 8, 14, False),
    ("USED", _NUMBER_CELLS, _WIDE_NUMBER_WIDTH, True),
    ("CAP", _NUMBER_CELLS, _WIDE_NUMBER_WIDTH, True),
    ("%USED", _PERCENT_CELLS + _COMPACT_METER_CELLS, _PERCENT_CELLS + _WIDE_METER_CELLS, False),
    ("FREE", _NUMBER_CELLS, _WIDE_NUMBER_WIDTH, True),
    ("WAITING", _WAITING_WIDTH, max(_WAITING_WIDTH, _WIDE_NUMBER_WIDTH), True),
)
_STATUS_COLUMN = 1
_METER_COLUMN = 5
# Spare width goes to whole names first, then spreads the amounts evenly, then to STATUS,
# whose text is otherwise shortened, and last lengthens the bar.
_UTILIZATION_GROWTH = (
    (0,),
    (2,),
    tuple(
        index for index, column in enumerate(_UTILIZATION_COLUMNS) if column[3]
    ),
    (_STATUS_COLUMN,),
    (_METER_COLUMN,),
)
# Resources counted in bytes when the machine binds no unit to their name.
_BYTE_RESOURCES = frozenset({"memory", "memory-high", "swap", "tmpfs", "storage"})
_RUNTIME_STATUS_STYLES = {
    "OK": "bold green",
    "UNAVAILABLE": "bold red",
    "NO BUDGET": "bold red",
    "BACKOFF": "bold yellow",
}
_MAINTENANCE_STYLE = "bold magenta"


def _utilization_widths(viewport_width: int) -> tuple[int, ...]:
    """Every column's width: above 80 columns each growth group reaches its cap in turn."""
    widths = [compact for _label, compact, _wide, _numeric in _UTILIZATION_COLUMNS]
    extra = max(0, viewport_width - _COMPACT_TABLE_WIDTH)
    for group in _UTILIZATION_GROWTH:
        growing = True
        while extra and growing:
            growing = False
            for index in group:
                if extra and widths[index] < _UTILIZATION_COLUMNS[index][2]:
                    widths[index] += 1
                    extra -= 1
                    growing = True
    return tuple(widths)


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _counts_bytes(snapshot: dict, resource: str) -> bool:
    binding = (snapshot.get("resource_bindings") or {}).get(resource)
    if isinstance(binding, dict) and binding.get("unit"):
        return binding["unit"] == "bytes"
    return resource in _BYTE_RESOURCES


_BINARY_SCALES = tuple(
    (2.0 ** (30 + 10 * power), suffix) for power, suffix in enumerate("GTPEZY")
)
_DECIMAL_SCALES = ((1.0, ""), (1e3, "k"), (1e6, "M"))
_THOUSANDS_SCALES = _DECIMAL_SCALES[1:]


def _fitted(value: float, scales: tuple[tuple[float, str], ...], decimals: int) -> str:
    """The first scale, then the most decimals, that show value in _NUMBER_CELLS cells."""
    for divisor, suffix in scales:
        for places in range(decimals, -1, -1):
            text = f"{value / divisor:.{places}f}{suffix}"
            if len(text) <= _NUMBER_CELLS:
                return text
    # Beyond the largest suffix only the magnitude is left: 1e12 rather than a cut number.
    return f"{value:.0e}".replace("e+", "e").replace("e0", "e")


def _units(value: float, *, in_bytes: bool) -> str:
    """Render a resource amount: GiB and up for bytes, else a count, shortened from 100k."""
    if in_bytes and value:
        return _fitted(value, _BINARY_SCALES, 1)
    if value < 100_000:
        exact = f"{value:g}"
        if len(exact) <= _NUMBER_CELLS:
            return exact
        return _fitted(value, _DECIMAL_SCALES, 1)
    return _fitted(value, _THOUSANDS_SCALES, 1)


def _hours(value: float) -> str:
    return _fitted(value, _DECIMAL_SCALES, 1)


def _money(value: float) -> str:
    return _fitted(value, _DECIMAL_SCALES, 2)


def _percent(used: float, capacity: float) -> float | None:
    return 100.0 * used / capacity if capacity > 0 else None


def _meter(percent: float | None, width: int) -> Text:
    """A bar and the percentage that fill width cells, coloured by how full the resource is."""
    if percent is None:
        return _compact_cell("—")
    number = f"{round(percent):>{_PERCENT_CELLS - 1}d}%"
    # The percentage is whole first; the bar has the cells it leaves.
    cells = max(0, width - len(number))
    filled = max(0, min(cells, round(percent / 100 * cells)))
    if percent > 0 and filled == 0 and cells:
        filled = 1
    style = "red" if percent >= 90 else ("yellow" if percent >= 70 else "green")
    cell = Text(no_wrap=True, overflow="ellipsis")
    cell.append("█" * filled, style=style)
    cell.append("░" * (cells - filled), style="dim")
    cell.append(number, style=f"bold {style}" if percent >= 70 else "")
    return cell


def _countdown(seconds: float) -> str:
    seconds = max(0, round(seconds))
    hours, rest = divmod(seconds, 3600)
    minutes, seconds = divmod(rest, 60)
    if hours:
        return f"{hours}h{minutes:02d}m"
    return f"{minutes}m{seconds:02d}s"


def _span(seconds: object) -> str:
    value = _number(seconds)
    if value is None:
        return "—"
    return _countdown(value)


def _budget_resets_in(budget: dict, now: datetime) -> float | None:
    """Seconds from `now` to the next `rollover_utc`, when the budget day ends."""
    rollover = budget.get("rollover_utc")
    if not isinstance(rollover, str) or not re.fullmatch(r"[0-2][0-9]:[0-5][0-9]", rollover):
        return None
    now = now.astimezone(timezone.utc)
    reset = now.replace(
        hour=int(rollover[:2]), minute=int(rollover[3:]), second=0, microsecond=0
    )
    if reset <= now:
        reset += timedelta(days=1)
    return (reset - now).total_seconds()


def _budget_exhausted(pool: dict) -> bool:
    """Whether what is left of the budget day cannot cover even a one-CPU reservation."""
    budget = pool.get("budget")
    if not isinstance(budget, dict):
        return False
    remaining = _number(budget.get("remaining_cpu_hours"))
    if remaining is None:
        return False
    start_wait = _number(pool.get("max_start_wait")) or 0.0
    runtime = _number(pool.get("max_runtime")) or 0.0
    return remaining <= 0 or remaining < (start_wait + runtime) / 3600.0


def _runtimes(snapshot: dict) -> list[dict]:
    """This machine and each overflow pool in placement order, with a display status."""
    maintenance = snapshot.get("maintenance")
    draining = (
        str(maintenance.get("state") or "draining").upper()
        if isinstance(maintenance, dict)
        else None
    )
    local = snapshot.get("local_runtime")
    now = _moment(snapshot.get("captured_at")) or datetime.now(timezone.utc)
    selected = [
        {
            "now": now,
            "name": "local",
            "status": draining or "OK",
            "capacities": snapshot.get("capacities") or {},
            "allocations": snapshot.get("allocations") or {},
            "waiting": snapshot.get("waiting"),
            "pool": None,
            "local": local if isinstance(local, dict) else {},
        }
    ]
    for pool in snapshot.get("overflow_pools") or ():
        if not isinstance(pool, dict) or not pool.get("name"):
            continue
        backoff = pool.get("capacity_backoff")
        if draining:
            status = draining
        elif pool.get("available") is False:
            status = "UNAVAILABLE"
        elif isinstance(backoff, dict) and backoff.get("until"):
            status = "BACKOFF"
        elif _budget_exhausted(pool):
            status = "NO BUDGET"
        else:
            status = "OK"
        selected.append(
            {
                "now": now,
                "name": str(pool["name"]),
                "status": status,
                "capacities": pool.get("capacities") or {},
                "allocations": pool.get("allocations") or {},
                "waiting": pool.get("waiting"),
                "pool": pool,
                "local": {},
            }
        )
    return selected


def _clock_time(value: object) -> str | None:
    """The UTC time of day of a snapshot timestamp, for a narrow status cell."""
    if not isinstance(value, str) or not value:
        return None
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).strftime("%H:%M:%SZ")


def _probe_due(pool: dict, now: datetime) -> bool:
    """Whether the breaker's cooldown has passed and it waits for a job it can probe with."""
    value = pool.get("probe_at")
    if not isinstance(value, str) or not value:
        return False
    try:
        probe = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    if probe.tzinfo is None:
        probe = probe.replace(tzinfo=timezone.utc)
    return probe <= now


def _status_until(runtime: dict) -> str | None:
    """When an unavailable or backing-off pool may next take work, if the snapshot says."""
    pool = runtime["pool"]
    if pool is None:
        return None
    if runtime["status"] == "UNAVAILABLE":
        if pool.get("probe_run_id"):
            return "probing"
        if _probe_due(pool, runtime["now"]):
            return "probe due"
        probe = _clock_time(pool.get("probe_at"))
        return f"til {probe}" if probe else None
    if runtime["status"] == "BACKOFF":
        until = _clock_time((pool.get("capacity_backoff") or {}).get("until"))
        return f"til {until}" if until else None
    return None


def _status_cell(runtime: dict, width: int) -> Text:
    status = runtime["status"]
    style = _RUNTIME_STATUS_STYLES.get(status, _MAINTENANCE_STYLE)
    until = _status_until(runtime)
    if until and len(status) + 1 + len(until) <= width:
        return _compact_cell(f"{status} {until}", style=style)
    return _compact_cell(status, style=style)


def _waiting_cell(runtime: dict, resource: str, *, in_bytes: bool) -> Text:
    waiting = runtime["waiting"]
    units = _number(waiting.get(resource)) if isinstance(waiting, dict) else None
    if units is None:
        return _number_cell("—")
    return _number_cell(
        _units(units, in_bytes=in_bytes), style="bold yellow" if units > 0 else "dim"
    )


def _utilization_rows(
    snapshot: dict, *, widths: tuple[int, ...] | None = None
) -> list[tuple[str, str, tuple[Text, ...]]]:
    """One keyed row per runtime and resource, then a pool's budget rows, fitted to widths."""
    if widths is None:
        widths = _utilization_widths(_COMPACT_TABLE_WIDTH)
    status_width = widths[_STATUS_COLUMN]
    meter_width = widths[_METER_COLUMN]
    now = _moment(snapshot.get("captured_at")) or datetime.now(timezone.utc)
    rows: list[tuple[str, str, tuple[Text, ...]]] = []
    for runtime in _runtimes(snapshot):
        name = runtime["name"]
        for resource, raw_capacity in runtime["capacities"].items():
            capacity = _number(raw_capacity) or 0.0
            used = _number(runtime["allocations"].get(resource)) or 0.0
            in_bytes = _counts_bytes(snapshot, resource)
            rows.append(
                (
                    f"{name}/resource:{resource}",
                    name,
                    (
                        _compact_cell(name),
                        _status_cell(runtime, status_width),
                        _compact_cell(resource),
                        _number_cell(_units(used, in_bytes=in_bytes)),
                        _number_cell(_units(capacity, in_bytes=in_bytes)),
                        _meter(_percent(used, capacity), meter_width),
                        _number_cell(_units(max(0.0, capacity - used), in_bytes=in_bytes)),
                        _waiting_cell(runtime, resource, in_bytes=in_bytes),
                    ),
                )
            )
        pool = runtime["pool"]
        budget = pool.get("budget") if pool is not None else None
        if not isinstance(budget, dict):
            continue
        limit = _number(budget.get("cpu_hours_per_day"))
        remaining = _number(budget.get("remaining_cpu_hours"))
        if limit is None or remaining is None:
            continue
        used = _number(budget.get("used_cpu_hours"))
        if used is None:
            used = max(0.0, limit - remaining)
        resets_in = _budget_resets_in(budget, now)
        resets = (
            _compact_cell(f"RESETS {_countdown(resets_in)}")
            if resets_in is not None
            else _compact_cell("")
        )
        blank = _number_cell("—")
        rows.append(
            (
                f"{name}/budget:cpu-hours",
                name,
                (
                    _compact_cell(name),
                    resets,
                    _compact_cell("cpu-h"),
                    _number_cell(_hours(used)),
                    _number_cell(_hours(limit)),
                    _meter(_percent(used, limit), meter_width),
                    _number_cell(_hours(remaining)),
                    blank,
                ),
            )
        )
        reserved = _number(budget.get("reserved_cpu_hours"))
        if reserved is not None:
            rows.append(
                (
                    f"{name}/budget:reserved",
                    name,
                    (
                        _compact_cell(name),
                        _compact_cell(""),
                        _compact_cell("reserved"),
                        _number_cell(_hours(reserved)),
                        _number_cell(_hours(limit)),
                        _meter(_percent(reserved, limit), meter_width),
                        blank,
                        blank,
                    ),
                )
            )
        price = _number(pool.get("cpu_hour_price"))
        if price is not None:
            rows.append(
                (
                    f"{name}/budget:cost",
                    name,
                    (
                        _compact_cell(name),
                        _compact_cell(""),
                        _compact_cell("cost $"),
                        _number_cell(_money(used * price)),
                        _number_cell(_money(limit * price)),
                        _meter(_percent(used, limit), meter_width),
                        _number_cell(_money(remaining * price)),
                        blank,
                    ),
                )
            )
    return rows


def _runtime_jobs(snapshot: dict, name: str) -> list[dict]:
    return [row for row in snapshot.get("active") or () if _pool_label(row) == name]


def _amounts(snapshot: dict, values: object) -> str:
    if not isinstance(values, dict) or not values:
        return "—"
    return ", ".join(
        f"{resource}={_units(_number(units) or 0.0, in_bytes=_counts_bytes(snapshot, resource))}"
        for resource, units in values.items()
    )


def _breaker_text(runtime: dict) -> str:
    pool = runtime["pool"]
    if pool is None:
        return "not applicable (this machine)"
    failures = pool.get("consecutive_prestart_failures", 0)
    threshold = pool.get("failure_threshold", "—")
    if pool.get("available") is False:
        if pool.get("probe_run_id"):
            probe = f"probe {pool['probe_run_id']} is out"
        elif "probe_at" not in pool:
            probe = "next probe time not reported"
        elif not pool["probe_at"]:
            probe = "next probe after the jobs running here end"
        elif _probe_due(pool, runtime["now"]):
            probe = (
                f"probe due since {pool['probe_at']}, with the next job this pool can take"
            )
        else:
            probe = f"next probe at {pool['probe_at']}"
        text = (
            f"open since {pool.get('unavailable_since') or 'unknown'} · {probe} · "
            f"{failures} pre-start failures in a row (threshold {threshold})"
        )
        if pool.get("last_error"):
            text += f" · last error: {pool['last_error']}"
        if _memory_learning_text(pool):
            text += " · " + _memory_learning_text(pool)
        return text
    text = f"closed · {failures} pre-start failures in a row (threshold {threshold})"
    if _memory_learning_text(pool):
        text += " · " + _memory_learning_text(pool)
    backoff = pool.get("capacity_backoff")
    if isinstance(backoff, dict) and backoff.get("until"):
        text += (
            f" · capacity backoff until {backoff['until']} after "
            f"{pool.get('consecutive_start_wait_timeouts', 0)} start-wait timeouts"
        )
    return text


def _budget_text(runtime: dict, now: datetime) -> str:
    pool = runtime["pool"]
    budget = pool.get("budget") if pool is not None else None
    if not isinstance(budget, dict):
        return "none"
    limit = _number(budget.get("cpu_hours_per_day"))
    remaining = _number(budget.get("remaining_cpu_hours"))
    if limit is None or remaining is None:
        return "none"
    used = _number(budget.get("used_cpu_hours"))
    if used is None:
        used = max(0.0, limit - remaining)

    def share(value: float) -> str:
        percent = _percent(value, limit)
        return f"{round(percent)}%" if percent is not None else "—"

    text = f"{_hours(used)} of {_hours(limit)} CPU-hours used ({share(used)})"
    reserved = _number(budget.get("reserved_cpu_hours"))
    if reserved is not None:
        text += f", {_hours(reserved)} of them reserved by live jobs ({share(reserved)})"
    text += f", {_hours(remaining)} left ({share(remaining)})"
    price = _number(pool.get("cpu_hour_price"))
    if price is not None:
        text += f" · est. cost ${_money(used * price)} of ${_money(limit * price)}"
    resets_in = _budget_resets_in(budget, now)
    if resets_in is not None:
        text += f" · resets in {_countdown(resets_in)} at {budget['rollover_utc']} UTC"
    return text


def _runtime_detail(snapshot: dict, name: str | None) -> str:
    """The persistent pane for the runtime of the selected utilization row."""
    runtime = next((r for r in _runtimes(snapshot) if r["name"] == name), None)
    if runtime is None:
        return "no runtime selected"
    now = _moment(snapshot.get("captured_at")) or datetime.now(timezone.utc)
    pool = runtime["pool"]
    kind = "this machine" if pool is None else "overflow pool"
    until = _status_until(runtime)
    status = runtime["status"] + (f" {until}" if until else "")
    jobs = _runtime_jobs(snapshot, runtime["name"])
    running = ", ".join(str(row["run_id"]) for row in jobs) or "—"
    capabilities = (pool if pool is not None else runtime["local"]).get("capabilities")
    bounds = (
        "no single-claim, start-wait, or runtime bound"
        if pool is None
        else (
            f"max claim: {_amounts(snapshot, pool.get('max_claim'))} · "
            f"start wait: {_span(pool.get('max_start_wait'))} · "
            f"runtime: {_span(pool.get('max_runtime'))}"
        )
    )
    return (
        f"{runtime['name']} · {kind} · {status}\n"
        f"capacities: {_amounts(snapshot, runtime['capacities'])}\n"
        f"in use: {_amounts(snapshot, runtime['allocations'])}\n"
        f"waiting: {_amounts(snapshot, runtime['waiting'])}\n"
        f"{bounds}\n"
        f"capabilities: {', '.join(capabilities) if capabilities else '—'}\n"
        f"breaker: {_breaker_text(runtime)}\n"
        f"budget: {_budget_text(runtime, now)}\n"
        f"running: {running}"
    )


def _runtime_modal_detail(snapshot: dict, name: str) -> str:
    """Every field the snapshot holds for one runtime, and the jobs running on it."""
    runtime = next((r for r in _runtimes(snapshot) if r["name"] == name), None)
    if runtime is None:
        return f"{name} is no longer a configured runtime"
    now = _moment(snapshot.get("captured_at")) or datetime.now(timezone.utc)
    pool = runtime["pool"]
    until = _status_until(runtime)
    source = pool if pool is not None else runtime["local"]
    capabilities = source.get("capabilities")
    privileged = source.get("privileged")
    lines = [
        f"Runtime: {runtime['name']} ({'this machine' if pool is None else 'overflow pool'})",
        f"Status: {runtime['status']}" + (f" {until}" if until else ""),
        f"Capacities: {json.dumps(runtime['capacities'], sort_keys=True)}",
        f"In use: {json.dumps(runtime['allocations'], sort_keys=True)}",
        "Waiting: "
        + (
            json.dumps(runtime["waiting"], sort_keys=True)
            if isinstance(runtime["waiting"], dict)
            else "—"
        ),
    ]
    if pool is not None:
        lines += [
            f"Max claim: {json.dumps(pool.get('max_claim') or {}, sort_keys=True)}",
            f"Wait threshold: {_span(pool.get('wait_threshold'))}",
            f"Max start wait: {_span(pool.get('max_start_wait'))}",
            f"Max runtime: {_span(pool.get('max_runtime'))}",
        ]
    else:
        lines += ["Max claim: {}", "Max start wait: —", "Max runtime: —"]
    lines += [
        f"Capabilities: {', '.join(capabilities) if capabilities else '—'}",
        "Privileged: "
        + ("—" if privileged is None else ("yes" if privileged else "no")),
        f"Circuit breaker: {_breaker_text(runtime)}",
        f"Budget: {_budget_text(runtime, now)}",
    ]
    jobs = _runtime_jobs(snapshot, runtime["name"])
    lines.append("")
    lines.append(f"Running here ({len(jobs)}):")
    for row in jobs:
        resources = ", ".join(f"{key}={units}" for key, units in row["resources"].items())
        lines.append(
            f"  {row['run_id']} · {row['kind']} · {row['label']} · {resources} · "
            f"{_duration(row, now)}"
        )
    if not jobs:
        lines.append("  —")
    return "\n".join(lines)


def _compact_batch_detail(row: dict) -> tuple[str, str]:
    batch = row.get("batch")
    if not isinstance(batch, dict):
        return "", ""
    members = [m for m in (batch.get("members") or ()) if isinstance(m, dict)]
    steps = [s for s in (batch.get("steps") or ()) if isinstance(s, dict)]
    size = len(members)
    pos = next(
        (
            int(m.get("position", 0)) + 1
            for m in members
            if m.get("run_id") == row.get("run_id")
        ),
        1,
    )
    n_steps = len(steps)
    slice_word = "slice" if n_steps == 1 else "slices"
    bisected = any(
        s.get("outcome")
        in {"bisected", "deduced-bisected", "attributed-gate-failed"}
        for s in steps
    )
    bisect_part = ", bisected" if bisected else ""
    phase_suffix = f" · batch {pos}/{size} ({n_steps} {slice_word}{bisect_part})"
    leader_id = str(batch.get("leader_run_id") or "—")
    role = batch.get("role") or (
        "leader" if leader_id == row.get("run_id") else "follower"
    )
    max_b = batch.get("max_batch_size")
    b_part = (
        f" (B={max_b})"
        if isinstance(max_b, int) and not isinstance(max_b, bool)
        else ""
    )
    branch_suffix = (
        f" · batch: leader{b_part}"
        if role == "leader"
        else f" · batch: follower of {leader_id}{b_part}"
    )
    return phase_suffix, branch_suffix


def _execution_label(row: dict, *, compact: bool = False) -> str:
    pool_val = row.get("pool")
    if isinstance(pool_val, str) and pool_val:
        return "overflow" if compact else f"overflow ({pool_val})"
    if row.get("local_image"):
        image_id = row.get("local_image_id")
        if isinstance(image_id, str) and image_id:
            return f"local image ({image_id[:12] if compact else image_id})"
        return "local image"
    return "native"


def _runtime_limit(row: dict) -> str | None:
    """The job's time limit on this machine; a job placed in a pool follows the pool's."""
    if row.get("pool") or row.get("max_runtime") is None:
        return None
    return _span(row["max_runtime"])


def _detail(row: dict | None) -> str:
    if row is None:
        return "no coordinated runs"
    quiet = quiet_notice(row)
    process = f"caller {row['caller_pid']}"
    if row["worker_pid"] is not None:
        process += f" · worker {row['worker_pid']}"
    result = ""
    if row["exit_status"] is not None:
        result = f" · exit {row['exit_status']}"
    cancel = " · cancellation requested" if row["cancel_requested"] else ""
    reason = row.get("cancellation_reason")
    if reason is not None:
        cancel += f" · cancellation reason {reason!r}"
    failure = f" · {row['failure_reason']}" if row["failure_reason"] else ""
    attempts = row.get("attempts") or 1
    preempted_by = row.get("preempted_by")
    preemption = (
        f" · attempt {attempts}" + (f" (preempted by {preempted_by})" if preempted_by else "")
        if attempts > 1 or preempted_by
        else ""
    )
    publication_cancel = (
        " · cancellable only while queued"
        if row["status"] == "running"
        and (
            row["kind"] == "merge"
            or (row["kind"] == "land" and row["phase"] == "publishing")
        )
        else ""
    )
    resources = ", ".join(f"{name}={units}" for name, units in row["resources"].items())
    enforcement = resource_enforcement_summary(row["resource_receipt"])
    blockers = ", ".join(row["blocked_by"]) or "—"
    if options := waiting_summary(row):
        blockers += f" · options: {options}"
    if reserved := reservation_summary(row):
        blockers += f" · reserved: {reserved}"
    pool = _pool_label(row)
    stage = preparation_stage(row)
    pool += f" · stage: {stage}" if stage is not None else ""
    execution = _execution_label(row, compact=True)
    publication = row["publication"]
    promoted = f" · promoted: {row['promoted_at']}" if row.get("promoted_at") else ""
    target = (
        f" · publish {publication['adapter']} {publication['request']}"
        if publication
        else ""
    )
    limit = _runtime_limit(row)
    limit = f" · max runtime: {limit}" if limit else ""
    batch_phase_suffix, batch_branch_suffix = _compact_batch_detail(row)
    # A queued land has no finish time. Keep the compact pane at ten lines.
    last_line = (
        f"not batched: {row['not_batched']}"
        if row.get("not_batched")
        else f"finished: {row['finished_at'] or '—'}"
    )
    return (
        f"{row['run_id']} · {row['kind']} · {row['repository']}{target}\n"
        f"phase: {row['phase']} · pool: {pool} · gate exit: "
        f"{row['gate_exit_status'] if row['gate_exit_status'] is not None else '—'}"
        f"{batch_phase_suffix}\n"
        f"agent: {row['agent']} · resources: {resources} · enforcement: "
        f"{enforcement} · blocked: {blockers}\n"
        f"may run on: {placement_summary(row)}\n"
        f"branch: {row['branch']}{batch_branch_suffix}\n"
        f"checkout: {row['checkout']}\n"
        f"{process}{result}{failure}{cancel}{publication_cancel}{preemption} · log {row['log_bytes']} bytes"
        f"{f' · {quiet}' if quiet else ''}\n"
        f"created: {row['created_at']}{promoted}\n"
        f"started: {row['started_at'] or '—'} · execution: {execution}{limit}\n"
        f"{last_line}"
    )


def _modal_detail(row: dict, *, now: datetime | None = None) -> str:
    command = shlex.join(row["command"])
    reason = row.get("cancellation_reason")
    cancellation = f"Cancellation reason: {reason!r}\n" if reason is not None else ""
    not_batched = f"Not batched: {row['not_batched']}\n" if row.get("not_batched") else ""
    promoted = f"Promoted: {row['promoted_at']}\n" if row.get("promoted_at") else ""
    shape_val = row.get("placement_shape")
    shape_line = (
        f"Shape: {shape_val}\n"
        if row.get("pool") and isinstance(shape_val, str) and shape_val
        else ""
    )
    image_line = (
        f"Image: {row.get('local_image_id') or '—'}\n"
        if row.get("local_image")
        else ""
    )
    options = waiting_summary(row)
    options_line = f"Options: {options}\n" if options else ""
    reserved = reservation_summary(row)
    reserved_line = f"Reserved: {reserved}\n" if reserved else ""
    quiet = quiet_notice(row)
    limit = _runtime_limit(row)
    limit = f"Max runtime: {limit}\n" if limit else ""
    base = (
        f"Status: {display_status(row)}{f' · {quiet}' if quiet else ''}\n"
        f"Kind: {row['kind']}\n"
        f"Phase: {row['phase']}\n"
        f"Pool: {_pool_label(row)}\n"
        f"Execution: {_execution_label(row, compact=False)}\n"
        f"{shape_line}"
        f"{image_line}"
        f"Gate exit: {row['gate_exit_status'] if row['gate_exit_status'] is not None else '—'}\n"
        f"Repository: {row['repository']} ({row['repository_id']})\n"
        f"Worktree: {row['worktree_id']}\n"
        f"Agent: {row['agent']}\n"
        f"Barrier: {'yes' if row['barrier'] else 'no'}\n"
        f"Resources: {json.dumps(row['resources'], sort_keys=True)}\n"
        f"{format_claims(row)}\n"
        f"Resource contract: {json.dumps(row['resource_contract'], sort_keys=True)}\n"
        f"Resource receipt: {json.dumps(row['resource_receipt'], sort_keys=True)}\n"
        f"Blocked by: {', '.join(row['blocked_by']) or '—'}\n"
        f"{options_line}"
        f"{reserved_line}"
        f"{not_batched}"
        f"May run on: {placement_summary(row)}\n"
        f"Label: {row['label']}\n"
        f"Run: {row['run_id']}\n"
        f"Branch: {row['branch']}\n"
        f"Head: {row['head_sha'] or '—'}\n"
        f"Gate receipt: {row['gate_run_id'] or '—'}\n"
        f"Publication: {json.dumps(row['publication'], sort_keys=True) if row['publication'] else '—'}\n"
        f"Failure reason: {row['failure_reason'] or '—'}\n"
        f"{cancellation}"
        f"Attempts: {row.get('attempts') or 1}\n"
        f"Preempted by: {row.get('preempted_by') or '—'}\n"
        f"Checkout: {row['checkout']}\n"
        f"Caller PID: {row['caller_pid']}\n"
        f"Worker PID: {row['worker_pid'] if row['worker_pid'] is not None else '—'}\n"
        f"Created: {row['created_at']}\n"
        f"{promoted}"
        f"Started: {row['started_at'] or '—'}\n"
        f"Finished: {row['finished_at'] or '—'}\n"
        f"{limit}"
        f"Exit: {row['exit_status'] if row['exit_status'] is not None else '—'}\n"
        f"Command: {command}"
    )
    batch = row.get("batch")
    if isinstance(batch, dict):
        return f"{base}\n\n{format_batch_history(batch, now=now)}"
    return base


def build_app(
    client_factory: Callable[[], CoordinatorClient],
    *,
    refresh_interval: float = 1.0,
):
    """Build the standalone app without opening control-plane stores or credentials."""
    if App is None:  # pragma: no cover
        raise RuntimeError(_MISSING)
    if refresh_interval <= 0:
        raise ValueError("refresh_interval must be positive")

    class Show(ModalScreen[None]):
        BINDINGS = [Binding("escape,enter,q", "close", "close")]

        def __init__(
            self,
            title: str,
            body: str,
            *,
            wide: bool = False,
            detail_run_id: str | None = None,
            detail_runtime: str | None = None,
        ) -> None:
            super().__init__()
            self.title_text = title
            self.body_text = body
            self.wide = wide
            self.detail_run_id = detail_run_id
            self.detail_runtime = detail_runtime

        def compose(self) -> ComposeResult:
            with Vertical(id="show", classes="wide" if self.wide else ""):
                yield Label(self.title_text, markup=False, id="show-title")
                with VerticalScroll(id="show-scroll"):
                    yield Static(self.body_text, markup=False, id="show-body")
                yield Static("Enter close", markup=False, id="show-keys", classes="status")

        def on_mount(self) -> None:
            if self.wide:
                self.query_one("#show", Vertical).styles.height = "94%"
                self.query_one("#show-scroll", VerticalScroll).styles.height = "1fr"

        def update_body(self, body: str) -> None:
            if body == self.body_text:
                return
            self.body_text = body
            if self.is_mounted:
                self.query_one("#show-body", Static).update(body)

        def action_close(self) -> None:
            self.dismiss(None)

    class LogView(Show):
        """The end of a running job's log, which follows the job until it has finished."""

        def __init__(self, client: CoordinatorClient, row: dict, result: dict) -> None:
            text = result["text"]
            if result["offset"] or len(text.encode()) > _LIVE_LOG_BYTES:
                text = _live_log_tail(text)
            super().__init__(
                f"{row['label']} · {row['run_id']}", text or "(no output yet)", wide=True,
            )
            self.run_id = row["run_id"]
            self.next_offset = result["next_offset"]
            # How much of the log has been read. The view may still wait for the rest of a
            # character that begins at ``next_offset``.
            self.read_bytes = max(row.get("log_bytes", 0), result["next_offset"])
            self.output = text
            # The job's last row, once it has ended.
            self.ended: dict | None = None
            self.finished = False
            self.client = client
            self.subscription = ExitStack()

        def on_mount(self) -> None:
            self.subscription.enter_context(subscribe_to_log(self.client, self.run_id))
            # Stays at the end as output arrives, until the reader scrolls up. A log shorter than
            # the view fills it, or its anchor would push the text down to the last row.
            self.query_one("#show-body", Static).styles.min_height = "100%"
            self.query_one("#show-scroll", VerticalScroll).anchor()
            self.query_one("#show-keys", Static).update("Enter close · End follow new output")

        def on_unmount(self) -> None:
            self.subscription.close()

        def at_end(self) -> bool:
            return self.query_one("#show-scroll", VerticalScroll).is_vertical_scroll_end

        def append_output(self, result: dict) -> None:
            if result["offset"] > self.next_offset:
                self.output = _live_log_tail(result["text"])
            elif result["text"]:
                self.output += result["text"]
                if len(self.output.encode()) > _LIVE_LOG_BYTES + len(_EARLIER_OUTPUT):
                    self.output = _live_log_tail(self.output)
            self.next_offset = result["next_offset"]
            if self.output:
                self.update_body(self.output)

    class Confirm(ModalScreen[bool]):
        BINDINGS = [
            Binding("escape,n", "cancel", "no"),
            Binding("y", "confirm", "yes"),
        ]

        def __init__(self, row: dict) -> None:
            super().__init__()
            self.row = row

        def compose(self) -> ComposeResult:
            with Vertical(id="confirm"):
                yield Label(
                    f"Cancel {self.row['label']}?",
                    markup=False,
                    id="confirm-title",
                )
                yield Static(
                    f"{self.row['run_id']} is {self.row['status']} on "
                    f"{self.row['branch']}.\n"
                    f"Checkout: {self.row['checkout']}\n"
                    + (
                        "Its whole process group will stop."
                        if self.row["status"] == "running"
                        else "Only this queued request will be removed."
                    ),
                    markup=False,
                    id="confirm-effects",
                )
                with Horizontal(id="confirm-buttons"):
                    yield Button("Cancel job", variant="primary", id="confirm-ok")
                    yield Button("Keep job", id="confirm-cancel")

        def on_mount(self) -> None:
            self.query_one("#confirm-cancel", Button).focus()

        def on_button_pressed(self, event: Button.Pressed) -> None:
            self.dismiss(event.button.id == "confirm-ok")

        def action_confirm(self) -> None:
            self.dismiss(True)

        def action_cancel(self) -> None:
            self.dismiss(False)

    class FilterPicker(ModalScreen[tuple[bool, str | None]]):
        BINDINGS = [Binding("escape", "cancel", "keep current filter")]

        def __init__(
            self,
            title: str,
            all_label: str,
            choices: list[tuple[str, str]],
            current: str | None,
        ) -> None:
            super().__init__()
            self.title_text = title
            self.all_label = all_label
            self.choices = choices
            self.current = current
            self._visible_choices: list[tuple[str | None, str]] = []

        def compose(self) -> ComposeResult:
            with Vertical(id="filter-picker"):
                yield Label(self.title_text, markup=False, id="filter-title")
                yield Input(
                    placeholder="Type to narrow choices",
                    id="filter-query",
                )
                yield OptionList(id="filter-options")
                yield Static(
                    "Type to narrow · Tab choices · Enter apply · Esc keep current",
                    markup=False,
                    id="filter-keys",
                    classes="status",
                )

        def on_mount(self) -> None:
            self._render_options("")
            self.query_one("#filter-query", Input).focus()

        def _render_options(self, query: str) -> None:
            needle = query.strip().casefold()
            matches = [
                (value, label)
                for value, label in self.choices
                if not needle or needle in label.casefold()
            ]
            self._visible_choices = [(None, self.all_label), *matches]
            options = self.query_one("#filter-options", OptionList)
            options.clear_options()
            options.add_options(
                Option(
                    Text(label, no_wrap=True, overflow="ellipsis"),
                    id=f"filter-choice-{index}",
                )
                for index, (_value, label) in enumerate(self._visible_choices)
            )
            if needle:
                options.highlighted = 1 if matches else None
                return
            options.highlighted = next(
                (
                    index
                    for index, (value, _label) in enumerate(self._visible_choices)
                    if value == self.current
                ),
                0,
            )

        def _accept(self, index: int | None) -> None:
            if index is None or not 0 <= index < len(self._visible_choices):
                return
            self.dismiss((True, self._visible_choices[index][0]))

        def on_input_changed(self, event: Input.Changed) -> None:
            self._render_options(event.value)

        def on_input_submitted(self, _event: Input.Submitted) -> None:
            options = self.query_one("#filter-options", OptionList)
            self._accept(options.highlighted)

        def on_option_list_option_selected(
            self, event: OptionList.OptionSelected
        ) -> None:
            self._accept(event.option_index)

        def action_cancel(self) -> None:
            self.dismiss((False, None))

    class RunTable(DataTable):
        # Keep Enter owned by DataTable.RowSelected while making its actual meaning visible
        # in the one-line Footer. An App-level Enter binding would double-fire selection.
        # Tab is bound here, on the focused table, so it switches views without taking the
        # key from a modal picker, where it moves between the search field and the choices.
        BINDINGS = [
            Binding("enter", "select_cursor", "details"),
            Binding("tab", "app.view", "switch view", show=False),
            *DataTable.BINDINGS[1:],
        ]
        resize_callback: Callable[[], None] | None = None

        def on_resize(self, _event: Resize) -> None:
            if self.resize_callback is not None:
                self.call_after_refresh(self.resize_callback)

    class CoordinatorApp(App):
        TITLE = "AGCoord"
        CSS = frame.CSS + """
        #gates { height: 1fr; }
        #utilization { height: 1fr; display: none; }
        #allocation-history { height: 6; display: none; background: #ffffff;
                              color: #111111; padding: 0 1; }
        #gate-detail.with-history { height: 4; min-height: 4; max-height: 4; }
        #gate-detail { height: 10; min-height: 10; max-height: 10; }
        #gate-status { height: auto; max-height: 2; }
        #filter-picker { width: 76%; max-width: 96; height: 80%; max-height: 32;
                         padding: 0 1; background: #ffffff; color: #111111;
                         border: double #111111; }
        #filter-title { height: auto; padding: 0 1; background: #ddddda;
                        color: #111111; text-style: bold; }
        #filter-query { margin: 1 1 0 1; }
        #filter-options { height: 1fr; margin: 0 1; background: #ffffff;
                          color: #111111; }
        #filter-keys { height: 1; }
        """
        ENABLE_COMMAND_PALETTE = False
        BINDINGS = [
            Binding("l", "log", "log"),
            Binding("c", "cancel", "cancel"),
            Binding("h", "history", "hide/show history"),
            Binding("k", "kind", "kind filter"),
            Binding("p", "repository", "repository filter"),
            Binding("o", "pool", "pool filter"),
            Binding("a", "agent", "agent filter"),
            Binding("u", "view", "utilization/jobs"),
            Binding("r", "refresh", "refresh"),
            Binding("q", "quit", "quit"),
            Binding("question_mark", "keys", "keys"),
        ]

        def __init__(self) -> None:
            super().__init__()
            self.theme = "textual-light"
            self._client_factory = client_factory
            self._client: CoordinatorClient | None = None
            self._client_lock = threading.Lock()
            self._rows: dict[str, dict] = {}
            self._reading = False
            self._message = "loading …"
            self._snapshot: dict | None = None
            self._show_history = True
            self._kind_filter: str | None = None
            self._repository_filter: str | None = None
            self._agent_filter: str | None = None
            self._pool_filter: str | None = None
            self._known_repositories: dict[str, str] = {}
            self._known_agents: set[str] = set()
            self._known_kinds: set[str] = set()
            self._known_pools: set[str] = {"local"}
            self._refresh_pending = False
            self._refresh_timer = None
            self._log_reads_in_flight = 0
            self._view = "jobs"
            self._allocation_history: dict | None = None
            self._history_error: str | None = None
            self._history_reading = False
            self._jobs_subject = "MACHINE │ AGCOORD │ loading"
            self._utilization_subject = "MACHINE │ AGCOORD │ utilization · loading"
            self._utilization_runtimes: dict[str, str] = {}

        def compose(self) -> ComposeResult:
            with Vertical():
                yield Static(
                    "MACHINE │ AGCOORD │ loading",
                    markup=False,
                    classes="subject",
                    id="gate-subject",
                )
                yield RunTable(id="gates", cursor_type="row")
                yield RunTable(id="utilization", cursor_type="row")
                yield Static("", markup=False, classes="detail-rule", id="gate-rule")
                yield Static("", markup=False, id="allocation-history")
                yield Static(
                    "loading AGCoord …",
                    markup=False,
                    classes="detail",
                    id="gate-detail",
                )
                yield Static(
                    "connecting …",
                    markup=False,
                    classes="status",
                    id="gate-status",
                )
            yield Footer()

        def on_mount(self) -> None:
            table = self.query_one("#gates", RunTable)
            table.resize_callback = self._render_resized_table
            table.cell_padding = 1
            pool_width, branch_width, label_width = _flexible_widths(table.size.width)
            for label, width in (
                ("STATE", 9),
                ("KIND", 5),
                ("REPO", 7),
                ("RUN", 7),
                ("POOL", pool_width),
                ("BRANCH", branch_width),
                ("LABEL", label_width),
                ("AGE", 4),
                ("DUR", 4),
            ):
                table.add_column(label, width=width)
            utilization = self.query_one("#utilization", RunTable)
            utilization.resize_callback = self._render_resized_table
            utilization.cell_padding = 1
            for label, width, _wide, numeric in _UTILIZATION_COLUMNS:
                utilization.add_column(
                    _number_cell(label) if numeric else label, width=width
                )
            self.action_refresh()

        def _render_resized_table(self) -> None:
            if self._snapshot is not None:
                self._render_snapshot(self._snapshot)

        def _client_for_worker(self) -> CoordinatorClient:
            with self._client_lock:
                if self._client is None:
                    self._client = self._client_factory()
                return self._client

        def _cancel_refresh_timer(self) -> None:
            if self._refresh_timer is not None:
                self._refresh_timer.stop()
                self._refresh_timer = None

        def _schedule_refresh(self) -> None:
            self._cancel_refresh_timer()
            if self.is_running:
                self._refresh_timer = self.set_timer(
                    refresh_interval,
                    self._periodic_refresh,
                )

        def _periodic_refresh(self) -> None:
            self._refresh_timer = None
            if self._reading or self._log_reads_in_flight > 0:
                self._schedule_refresh()
                return
            self._start_refresh()

        def action_refresh(self) -> None:
            self._cancel_refresh_timer()
            if self._reading:
                self._refresh_pending = True
                return
            self._start_refresh()

        def _start_refresh(self) -> None:
            self._cancel_refresh_timer()
            if not self.is_running:
                return
            self._reading = True
            repo_filter = self._repository_filter
            agent_filter = self._agent_filter
            kind_filter = self._kind_filter
            pool_filter = self._pool_filter

            async def work() -> None:
                try:
                    result = await _off_loop(
                        lambda: self._client_for_worker().snapshot(
                            repository=repo_filter,
                            agent=agent_filter,
                            kind=kind_filter,
                            pool=pool_filter,
                        )
                    )
                except CoordinatorError as exc:
                    self._read_failed(exc)
                    return
                self._apply_snapshot(result)

            # `_reading` is the overlap guard. The Textual worker tracks the async delivery;
            # the bounded coordinator call itself stays off the paint/keyboard loop.
            self.run_worker(
                work,
                group="gate-snapshot",
            )

        def _read_failed(self, exc: CoordinatorError) -> None:
            if not self.is_running:
                return
            self._reading = False
            self._message = f"unavailable · {exc}"
            self.query_one("#gate-subject", Static).update("MACHINE │ AGCOORD │ unavailable")
            self.query_one("#gate-status", Static).update(self._message)
            if not self._rows:
                self.query_one("#gate-detail", Static).update(
                    "AGCoord unavailable\n" + str(exc)
                )
            if self._refresh_pending:
                self._refresh_pending = False
                self._start_refresh()
            else:
                self._schedule_refresh()

        def _cursor_key(self, table: DataTable) -> str | None:
            if table.row_count == 0 or table.cursor_row is None:
                return None
            key = table.coordinate_to_cell_key(table.cursor_coordinate).row_key
            return str(key.value)

        def _selected_id(self) -> str | None:
            return self._cursor_key(self.query_one("#gates", DataTable))

        def _selected_runtime(self) -> str | None:
            selected = self._cursor_key(self.query_one("#utilization", DataTable))
            return self._utilization_runtimes.get(selected) if selected else None

        def check_action(self, action: str, parameters: tuple[object, ...]) -> bool | None:
            # The job actions and filters act on the jobs table only.
            if action in _JOBS_VIEW_ACTIONS:
                return self._view == "jobs"
            return True

        def action_view(self) -> None:
            self._view = "utilization" if self._view == "jobs" else "jobs"
            jobs = self.query_one("#gates", RunTable)
            utilization = self.query_one("#utilization", RunTable)
            jobs.display = self._view == "jobs"
            utilization.display = self._view == "utilization"
            self.query_one("#allocation-history").display = self._view == "utilization"
            self.query_one("#gate-detail").set_class(self._view == "utilization", "with-history")
            (jobs if self._view == "jobs" else utilization).focus()
            self.refresh_bindings()
            self._update_subject()
            self._update_detail()
            self._start_history_refresh()

        def _update_subject(self) -> None:
            self.query_one("#gate-subject", Static).update(
                self._jobs_subject if self._view == "jobs" else self._utilization_subject
            )

        def _render_utilization(self, snapshot: dict) -> None:
            table = self.query_one("#utilization", DataTable)
            selected = self._cursor_key(table)
            viewport = (table.scroll_x, table.scroll_y)
            widths = _utilization_widths(table.size.width)
            columns = table.ordered_columns
            for column, width in zip(columns, widths):
                column.width = width
            table.virtual_size = table.virtual_size.with_width(
                sum(column.get_render_width(table) for column in columns)
            )
            rows = _utilization_rows(snapshot, widths=widths)
            desired = [key for key, _runtime, _cells in rows]
            self._utilization_runtimes = {key: runtime for key, runtime, _cells in rows}
            existing = [str(row.key.value) for row in table.ordered_rows]
            if existing == desired:
                # The usual refresh: the same runtimes and resources with new numbers.
                for key, _runtime, cells in rows:
                    for column, old, new in zip(columns, table.get_row(key), cells):
                        if not _cell_equal(old, new):
                            table.update_cell(key, column.key, new)
            else:
                # Rows change only with the broker's configuration or a budget, so a
                # rebuild is rare; it still returns the cursor and viewport below.
                table.clear()
                for key, _runtime, cells in rows:
                    table.add_row(*cells, key=key)
                if selected in desired:
                    table.move_cursor(row=desired.index(selected), scroll=False)
                table.call_after_refresh(
                    table.scroll_to,
                    x=viewport[0],
                    y=viewport[1],
                    animate=False,
                    force=True,
                    immediate=True,
                )
            statuses = [runtime["status"] for runtime in _runtimes(snapshot)]
            troubled = [
                f"{count} {status.lower()}"
                for status, count in sorted(
                    {
                        status: statuses.count(status)
                        for status in statuses
                        if status != "OK"
                    }.items()
                )
            ]
            self._utilization_subject = (
                f"MACHINE │ AGCOORD │ utilization · {len(statuses)} "
                f"{'runtime' if len(statuses) == 1 else 'runtimes'}"
                + "".join(f" · {item}" for item in troubled)
                + " · u jobs"
            )

        def _selected(self) -> dict | None:
            selected = self._selected_id()
            return self._rows.get(selected) if selected else None

        def _apply_snapshot(self, snapshot: dict) -> None:
            if not self.is_running:
                return
            self._reading = False
            available = snapshot.get("available_filters")
            if available is not None and isinstance(available, dict):
                repos = available.get("repositories", ())
                if isinstance(repos, dict):
                    for repo_id, repo_name in repos.items():
                        if isinstance(repo_id, str) and isinstance(repo_name, str):
                            self._known_repositories[repo_id] = repo_name
                else:
                    for repo in repos:
                        if isinstance(repo, dict) and "id" in repo and "name" in repo:
                            self._known_repositories[str(repo["id"])] = str(repo["name"])
                for agent in available.get("agents", ()):
                    if isinstance(agent, str) and not _LEGACY_PID_AGENT.fullmatch(agent):
                        self._known_agents.add(agent)
                for kind in available.get("kinds", ()):
                    if isinstance(kind, str) and kind:
                        self._known_kinds.add(kind)
            else:
                for row in (
                    *snapshot.get("active", ()),
                    *snapshot.get("queued", ()),
                    *snapshot.get("recent", ()),
                ):
                    if "repository_id" in row and "repository" in row:
                        self._known_repositories.setdefault(
                            str(row["repository_id"]), str(row["repository"])
                        )
                    if row.get("agent") and not _LEGACY_PID_AGENT.fullmatch(str(row["agent"])):
                        self._known_agents.add(str(row["agent"]))
                    if row.get("kind"):
                        self._known_kinds.add(str(row["kind"]))
            if isinstance(available, dict) and isinstance(available.get("pools"), list):
                self._known_pools.update(
                    pool for pool in available["pools"] if isinstance(pool, str) and pool
                )
            else:
                for row in (
                    *snapshot.get("active", ()),
                    *snapshot.get("queued", ()),
                    *snapshot.get("recent", ()),
                ):
                    self._known_pools.add(str(row.get("pool") or "local"))
            self._snapshot = snapshot
            self._render_snapshot(snapshot)
            self._refresh_open_log(snapshot)
            self._start_history_refresh()
            if self._refresh_pending:
                self._refresh_pending = False
                self._start_refresh()
            else:
                self._schedule_refresh()

        def _render_snapshot(self, snapshot: dict) -> None:
            self._render_utilization(snapshot)
            selected = self._selected_id()
            table = self.query_one("#gates", DataTable)
            viewport = (table.scroll_x, table.scroll_y)
            all_rows = [
                *snapshot["active"],
                *snapshot["queued"],
                *snapshot["recent"],
            ]
            ordered = [*snapshot["active"], *snapshot["queued"]]
            if self._show_history:
                ordered.extend(snapshot["recent"])
            if self._kind_filter is not None:
                ordered = [row for row in ordered if row.get("kind") == self._kind_filter]
            if self._repository_filter is not None:
                ordered = [
                    row for row in ordered
                    if row["repository_id"] == self._repository_filter
                ]
            if self._agent_filter is not None:
                ordered = [row for row in ordered if row["agent"] == self._agent_filter]
            if self._pool_filter is not None:
                ordered = [
                    row for row in ordered
                    if (row.get("pool") or "local") == self._pool_filter
                ]
            self._rows = {row["run_id"]: row for row in ordered}
            pool_width, branch_width, _ = _flexible_widths(table.size.width)
            table.ordered_columns[4].width = pool_width
            table.ordered_columns[5].width = branch_width
            table.ordered_columns[6].width = _fitted_label_width(table, len(ordered))
            # Fixed-width mutation is immediate, while DataTable normally updates its
            # virtual width on a later dimension pass. Clearing previously forced that
            # pass as a side effect; keep the scroll range accurate explicitly now.
            table.virtual_size = table.virtual_size.with_width(
                sum(column.get_render_width(table) for column in table.ordered_columns)
            )
            now = _moment(snapshot["captured_at"]) or datetime.now(timezone.utc)
            rendered = {
                row["run_id"]: (
                    _state_cell(row),
                    _compact_cell(row["kind"]),
                    _compact_cell(_repository_label(row["repository"])),
                    _compact_cell(row["run_id"]),
                    _compact_cell(_pool_label(row)),
                    _compact_cell(row["branch"]),
                    _compact_cell(row["label"]),
                    _compact_cell(_age(row, now)),
                    _compact_cell(_duration(row, now)),
                )
                for row in ordered
            }

            existing = [str(row.key.value) for row in table.ordered_rows]
            existing_set = set(existing)
            desired = [row["run_id"] for row in ordered]
            desired_set = set(desired)

            # Reconcile keyed rows instead of clearing the table. DataTable.clear()
            # immediately publishes scroll_y=0 and only permits restoration after a
            # later layout, which makes every periodic refresh visibly snap to the top.
            # Add first so replacing rows does not temporarily shrink the scroll range.
            for run_id in desired:
                if run_id not in existing_set:
                    table.add_row(*rendered[run_id], key=run_id)
            for run_id in existing:
                if run_id not in desired_set:
                    table.remove_row(run_id)

            columns = table.ordered_columns
            for run_id in desired:
                current = table.get_row(run_id)
                for column, old, new in zip(columns, current, rendered[run_id]):
                    if not _cell_equal(old, new):
                        table.update_cell(run_id, column.key, new)

            current_order = [str(row.key.value) for row in table.ordered_rows]
            if current_order != desired:
                positions = {run_id: index for index, run_id in enumerate(desired)}
                table.sort(
                    columns[3].key,
                    key=lambda value: positions[str(value)],
                )
            if selected in self._rows:
                table.move_cursor(
                    row=desired.index(selected),
                    scroll=False,
                )
            elif ordered:
                table.move_cursor(row=0, scroll=False)

            # A structural change can make DataTable's cursor watcher scroll the
            # retained selection into view after dimensions settle. Reassert the
            # user's viewport after that watcher; unlike the former clear/rebuild
            # path, reconciliation never exposes a reset-to-zero frame first.
            table.call_after_refresh(
                table.scroll_to,
                x=viewport[0],
                y=viewport[1],
                animate=False,
                force=True,
                immediate=True,
            )
            active = len(snapshot["active"])
            overflow_active = sum(
                1
                for row in snapshot["active"]
                if isinstance(row.get("pool"), str) and row.get("pool")
            )
            active_summary = (
                f"{active} active ({overflow_active} overflow)"
                if overflow_active
                else f"{active} active"
            )
            queued = len(snapshot["queued"])
            history = "shown · h hide" if self._show_history else "hidden · h show"
            kind = self._kind_filter or "all kinds"
            repository = "all repos"
            if self._repository_filter is not None:
                repository = self._known_repositories.get(
                    self._repository_filter,
                    next(
                        (
                            str(row["repository"])
                            for row in all_rows
                            if row["repository_id"] == self._repository_filter
                        ),
                        "selected repo",
                    ),
                )
            agent = self._agent_filter or "all agents"
            pool = self._pool_filter or "all pools"
            self._jobs_subject = (
                f"MACHINE │ AGCOORD │ {active_summary} · {queued} queued · "
                f"{kind} · {repository} · {agent} · {pool} · history {history}"
            )
            self._update_subject()
            allocation = ", ".join(
                f"{name} {snapshot['allocations'].get(name, 0)}/{capacity}"
                for name, capacity in snapshot["capacities"].items()
            )
            overflow_summary = _overflow_pools_summary(snapshot)
            overflow_status = f"{overflow_summary} · " if overflow_summary else ""
            maintenance = snapshot.get("maintenance")
            maintenance_status = ""
            if maintenance is not None:
                maintenance_status = (
                    f"{maintenance['state']} {maintenance['drain_id']} · "
                    f"{maintenance['reason']} · "
                )
            broker = snapshot["broker_pid"]
            self._message = (
                f"{maintenance_status}broker {broker if broker is not None else 'none'} · "
                f"{overflow_status}"
                f"{allocation} · "
                f"read {snapshot['captured_at']}"
            )
            self.query_one("#gate-status", Static).update(self._message)
            self._update_detail()

        def action_history(self) -> None:
            self._show_history = not self._show_history
            if self._snapshot is not None:
                self._render_snapshot(self._snapshot)

        def action_kind(self) -> None:
            kinds = sorted(self._known_kinds, key=str.casefold)
            choices = [(kind, kind) for kind in kinds]
            self.push_screen(
                FilterPicker(
                    "Kind filter",
                    "All kinds",
                    choices,
                    self._kind_filter,
                ),
                self._kind_picked,
            )

        def _kind_picked(self, result: tuple[bool, str | None]) -> None:
            accepted, kind = result
            if not accepted or self._kind_filter == kind:
                return
            self._kind_filter = kind
            if self._snapshot is not None:
                self._render_snapshot(self._snapshot)
            self.action_refresh()

        def action_repository(self) -> None:
            choices = sorted(
                self._known_repositories.items(),
                key=lambda choice: (choice[1].casefold(), choice[0]),
            )
            self.push_screen(
                FilterPicker(
                    "Repository filter",
                    "All repositories",
                    choices,
                    self._repository_filter,
                ),
                self._repository_picked,
            )

        def _repository_picked(self, result: tuple[bool, str | None]) -> None:
            accepted, repository = result
            if not accepted or self._repository_filter == repository:
                return
            self._repository_filter = repository
            if self._snapshot is not None:
                self._render_snapshot(self._snapshot)
            self.action_refresh()

        def action_pool(self) -> None:
            pools = sorted(self._known_pools, key=str.casefold)
            self.push_screen(
                FilterPicker(
                    "Pool filter",
                    "All pools",
                    [(pool, pool) for pool in pools],
                    self._pool_filter,
                ),
                self._pool_picked,
            )

        def _pool_picked(self, result: tuple[bool, str | None]) -> None:
            accepted, pool = result
            if not accepted or self._pool_filter == pool:
                return
            self._pool_filter = pool
            if self._snapshot is not None:
                self._render_snapshot(self._snapshot)
            self.action_refresh()

        def action_agent(self) -> None:
            agents = sorted(self._known_agents, key=str.casefold)
            choices = [(agent, agent) for agent in agents]
            self.push_screen(
                FilterPicker(
                    "Agent filter",
                    "All agents",
                    choices,
                    self._agent_filter,
                ),
                self._agent_picked,
            )

        def _agent_picked(self, result: tuple[bool, str | None]) -> None:
            accepted, agent = result
            if not accepted or self._agent_filter == agent:
                return
            self._agent_filter = agent
            if self._snapshot is not None:
                self._render_snapshot(self._snapshot)
            self.action_refresh()

        def _start_history_refresh(self) -> None:
            if self._view != "utilization" or self._history_reading or not self.is_running:
                return
            self._history_reading = True

            async def work() -> None:
                try:
                    result = await _off_loop(lambda: self._client_for_worker().allocation_history())
                except CoordinatorError as exc:
                    self._allocation_history = None
                    self._history_error = str(exc)
                else:
                    self._allocation_history = result
                    self._history_error = None
                finally:
                    self._history_reading = False
                if self.is_running and self._view == "utilization":
                    self._render_allocation_history()

            self.run_worker(work, group="allocation-history")

        def _render_allocation_history(self) -> None:
            table = self.query_one("#utilization", DataTable)
            selected = self._cursor_key(table)
            key = None
            label = "select a resource"
            if selected is not None:
                cells = table.get_row(selected)
                label = f"{cells[0]} / {cells[2]}"
                if selected.startswith(f"{cells[0]}/resource:"):
                    key = selected
            graph = self.query_one("#allocation-history", Static)
            graph.update(render_history(self._allocation_history, key, label, self.size.width - 2, self._history_error))

        def _update_detail(self) -> None:
            if self._view == "utilization":
                self._render_allocation_history()
            row = self._selected()
            if self._view == "utilization":
                runtime = self._selected_runtime()
                self.query_one("#gate-rule", Static).update(
                    f"── runtime {runtime}" if runtime else "── no runtime selected"
                )
                self.query_one("#gate-detail", Static).update(
                    _runtime_detail(self._snapshot, runtime)
                    if self._snapshot is not None
                    else "loading AGCoord …"
                )
            else:
                rule = "── no gate selected"
                if row is not None:
                    rule = f"── {row['label']} · {row['run_id']}"
                self.query_one("#gate-rule", Static).update(rule)
                self.query_one("#gate-detail", Static).update(_detail(row))
            if (
                isinstance(self.screen, Show)
                and self.screen.detail_runtime is not None
                and self._snapshot is not None
            ):
                self.screen.update_body(
                    _runtime_modal_detail(self._snapshot, self.screen.detail_runtime)
                )
            if isinstance(self.screen, Show) and self.screen.detail_run_id is not None:
                target_id = self.screen.detail_run_id
                modal_row = self._rows.get(target_id)
                if modal_row is None and self._snapshot is not None:
                    modal_row = next(
                        (
                            candidate
                            for group in ("active", "queued", "recent")
                            for candidate in self._snapshot.get(group, ())
                            if candidate.get("run_id") == target_id
                        ),
                        None,
                    )
                if modal_row is not None:
                    now = (
                        _moment(self._snapshot["captured_at"])
                        if self._snapshot is not None
                        else None
                    )
                    self.screen.update_body(_modal_detail(modal_row, now=now))

        def on_data_table_row_highlighted(self, _event: DataTable.RowHighlighted) -> None:
            if self.is_running:
                self._update_detail()

        def on_data_table_row_selected(self, event: DataTable.RowSelected) -> None:
            # Enter belongs to the focused table. A competing App binding fires alongside
            # DataTable's selection action on some Textual releases and can double-push the
            # fixed-id modal; this event is the app's single activation boundary.
            if event.data_table.id == "gates":
                self.action_detail()
            elif event.data_table.id == "utilization":
                runtime = self._selected_runtime()
                if runtime is not None and self._snapshot is not None:
                    self.push_screen(
                        Show(
                            f"Runtime {runtime}",
                            _runtime_modal_detail(self._snapshot, runtime),
                            wide=True,
                            detail_runtime=runtime,
                        )
                    )

        def action_detail(self) -> None:
            row = self._selected()
            if row is not None:
                now = (
                    _moment(self._snapshot["captured_at"])
                    if self._snapshot is not None
                    else None
                )
                self.push_screen(
                    Show(
                        row["label"],
                        _modal_detail(row, now=now),
                        wide=True,
                        detail_run_id=str(row["run_id"]),
                    )
                )

        def action_keys(self) -> None:
            lines = []
            for binding in self.BINDINGS:
                description = binding.description
                if binding.action == "history":
                    description = (
                        "hide completed history"
                        if self._show_history
                        else "show completed history"
                    )
                lines.append(f"{binding.key}  {description}")
            self.push_screen(Show(
                "Keys",
                "\n".join(lines)
                + "\ntab  utilization/jobs"
                + "\n\nmerge  cancellable only while queued"
                + "\nland   cancellable until publishing",
            ))

        def action_log(self) -> None:
            row = self._selected()
            if row is None:
                return
            run_id = row["run_id"]
            self.query_one("#gate-status", Static).update(f"reading log for {run_id} …")

            running = row["status"] not in TERMINAL_STATUSES
            size = _LIVE_LOG_BYTES if running else _LOG_VIEW_BYTES
            # A running log opens at its end, where new output arrives.
            offset = max(0, row.get("log_bytes", 0) - size) if running else 0

            async def work() -> None:
                self._log_reads_in_flight += 1
                try:
                    result = await _off_loop(
                        lambda: self._client_for_worker().read_log(
                            run_id, offset=offset, max_bytes=size, growing=running,
                        )
                    )
                except CoordinatorError as exc:
                    self._operation_failed(exc)
                    return
                finally:
                    self._log_reads_in_flight -= 1
                if self.is_running:
                    self.query_one("#gate-status", Static).update(self._message)
                    if not running:
                        body = result["text"] or "(no output yet)"
                        if result["truncated"]:
                            body += "\n\n[log view truncated at 1 MiB]"
                        self.push_screen(Show(f"{row['label']} · {run_id}", body, wide=True))
                    else:
                        self.push_screen(LogView(self._client_for_worker(), row, result))

            if self.is_running:
                self.run_worker(work, group="gate-log", exclusive=True)

        def _refresh_open_log(self, snapshot: dict) -> None:
            view = self.screen
            if not isinstance(view, LogView) or view.finished or self._log_reads_in_flight:
                return
            listed = next(
                (
                    row for group in ("active", "queued", "recent")
                    for row in snapshot.get(group, ()) if row["run_id"] == view.run_id
                ),
                None,
            )
            if (
                listed is not None
                and listed["status"] not in TERMINAL_STATUSES
                and listed.get("log_bytes", 0) <= view.read_bytes
            ):
                return

            async def work() -> None:
                try:
                    # Newer jobs can push a finished one off the list while its log is open.
                    row = view.ended or listed or await _off_loop(
                        lambda: view.client.status(view.run_id)
                    )
                    ended = row["status"] in TERMINAL_STATUSES
                    if ended:
                        view.ended = row
                        view.subscription.close()
                    # New output would move a reader who has scrolled up, and grow the view
                    # without a limit, so it is read once they are back at the end.
                    if not self.is_running or self.screen is not view or not view.at_end():
                        return
                    size = row.get("log_bytes", 0)
                    if size > (view.next_offset if ended else view.read_bytes):
                        offset = max(view.next_offset, size - _LIVE_LOG_BYTES)
                        result = await _off_loop(lambda: view.client.read_log(
                            view.run_id, offset=offset, max_bytes=_LIVE_LOG_BYTES,
                            growing=not ended,
                        ))
                        if not self.is_running or self.screen is not view or not view.at_end():
                            return
                        view.append_output(result)
                        view.read_bytes = max(size, view.next_offset)
                    view.finished = ended and view.next_offset >= size
                except CoordinatorError:
                    pass  # Try again at the next refresh while the log stays open.
                finally:
                    self._log_reads_in_flight -= 1

            self._log_reads_in_flight += 1
            self.run_worker(work, group="gate-log-update")

        def action_cancel(self) -> None:
            row = self._selected()
            if row is None:
                return
            if row["status"] in TERMINAL_STATUSES:
                self.query_one("#gate-status", Static).update(
                    f"{row['run_id']} is already {row['status']}"
                )
                return
            if row["status"] == "running" and (
                row["kind"] == "merge"
                or (row["kind"] == "land" and row["phase"] == "publishing")
            ):
                self.query_one("#gate-status", Static).update(
                    f"{row['run_id']} is publishing and cannot be cancelled"
                )
                return
            run_id = row["run_id"]
            self.push_screen(
                Confirm(row),
                lambda confirmed: self._cancel_confirmed(run_id, confirmed),
            )

        def _cancel_confirmed(self, run_id: str, confirmed: bool) -> None:
            if not confirmed:
                return
            self.query_one("#gate-status", Static).update(
                f"cancelling {run_id} …"
            )

            async def work() -> None:
                try:
                    await _off_loop(lambda: self._client_for_worker().cancel(run_id))
                except CoordinatorError as exc:
                    self._operation_failed(exc)
                    return
                self._cancelled(run_id)

            self.run_worker(work(), group="gate-cancel", exclusive=True)

        def _cancelled(self, run_id: str) -> None:
            if not self.is_running:
                return
            self.query_one("#gate-status", Static).update(
                f"cancellation requested for {run_id}"
            )
            self.action_refresh()

        def _operation_failed(self, exc: CoordinatorError) -> None:
            if self.is_running:
                self.query_one("#gate-status", Static).update(f"operation failed · {exc}")

    return CoordinatorApp()


def run(
    client_factory: Callable[[], CoordinatorClient],
    *,
    refresh_interval: float = 1.0,
) -> int:
    if App is None:  # pragma: no cover
        print(_MISSING)
        return 2
    build_app(
        client_factory,
        refresh_interval=refresh_interval,
    ).run()
    return 0
