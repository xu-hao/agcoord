"""A credential-free terminal view of all AGCoord machine work."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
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
    format_batch_history,
)
from .resources import resource_enforcement_summary
from . import frame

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
_LEGACY_PID_AGENT = re.compile(r"pid:[1-9][0-9]*\Z")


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
    "queued": "bold yellow",
    "passed": "bold green",
    "failed": "bold red",
    "cancelled": "magenta",
    "interrupted": "bold magenta",
}


def _compact_cell(value: object, style: str | None = None) -> Text:
    """Render one fixed-width table value with an explicit overflow marker."""
    return Text(str(value), style=style, no_wrap=True, overflow="ellipsis")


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


def _detail(row: dict | None) -> str:
    if row is None:
        return "no coordinated runs"
    process = f"caller {row['caller_pid']}"
    if row["worker_pid"] is not None:
        process += f" · worker {row['worker_pid']}"
    result = ""
    if row["exit_status"] is not None:
        result = f" · exit {row['exit_status']}"
    cancel = " · cancellation requested" if row["cancel_requested"] else ""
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
    pool = _pool_label(row)
    publication = row["publication"]
    target = (
        f" · publish {publication['adapter']} {publication['request']}"
        if publication
        else ""
    )
    batch_phase_suffix, batch_branch_suffix = _compact_batch_detail(row)
    return (
        f"{row['run_id']} · {row['kind']} · {row['repository']}{target}\n"
        f"phase: {row['phase']} · pool: {pool} · gate exit: "
        f"{row['gate_exit_status'] if row['gate_exit_status'] is not None else '—'}"
        f"{batch_phase_suffix}\n"
        f"agent: {row['agent']} · resources: {resources} · enforcement: "
        f"{enforcement} · blocked: {blockers}\n"
        f"branch: {row['branch']}{batch_branch_suffix}\n"
        f"checkout: {row['checkout']}\n"
        f"{process}{result}{failure}{cancel}{publication_cancel}{preemption} · log {row['log_bytes']} bytes\n"
        f"created: {row['created_at']}\n"
        f"started: {row['started_at'] or '—'}\n"
        f"finished: {row['finished_at'] or '—'}"
    )


def _modal_detail(row: dict, *, now: datetime | None = None) -> str:
    command = shlex.join(row["command"])
    base = (
        f"Status: {row['status']}\n"
        f"Kind: {row['kind']}\n"
        f"Phase: {row['phase']}\n"
        f"Pool: {_pool_label(row)}\n"
        f"Gate exit: {row['gate_exit_status'] if row['gate_exit_status'] is not None else '—'}\n"
        f"Repository: {row['repository']} ({row['repository_id']})\n"
        f"Worktree: {row['worktree_id']}\n"
        f"Agent: {row['agent']}\n"
        f"Barrier: {'yes' if row['barrier'] else 'no'}\n"
        f"Resources: {json.dumps(row['resources'], sort_keys=True)}\n"
        f"Resource contract: {json.dumps(row['resource_contract'], sort_keys=True)}\n"
        f"Resource receipt: {json.dumps(row['resource_receipt'], sort_keys=True)}\n"
        f"Blocked by: {', '.join(row['blocked_by']) or '—'}\n"
        f"Label: {row['label']}\n"
        f"Run: {row['run_id']}\n"
        f"Branch: {row['branch']}\n"
        f"Head: {row['head_sha'] or '—'}\n"
        f"Gate receipt: {row['gate_run_id'] or '—'}\n"
        f"Publication: {json.dumps(row['publication'], sort_keys=True) if row['publication'] else '—'}\n"
        f"Failure reason: {row['failure_reason'] or '—'}\n"
        f"Attempts: {row.get('attempts') or 1}\n"
        f"Preempted by: {row.get('preempted_by') or '—'}\n"
        f"Checkout: {row['checkout']}\n"
        f"Caller PID: {row['caller_pid']}\n"
        f"Worker PID: {row['worker_pid'] if row['worker_pid'] is not None else '—'}\n"
        f"Created: {row['created_at']}\n"
        f"Started: {row['started_at'] or '—'}\n"
        f"Finished: {row['finished_at'] or '—'}\n"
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
        ) -> None:
            super().__init__()
            self.title_text = title
            self.body_text = body
            self.wide = wide
            self.detail_run_id = detail_run_id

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
        BINDINGS = [
            Binding("enter", "select_cursor", "details"),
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
        #gate-detail { height: 9; min-height: 9; max-height: 9; }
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

        def compose(self) -> ComposeResult:
            with Vertical():
                yield Static(
                    "MACHINE │ AGCOORD │ loading",
                    markup=False,
                    classes="subject",
                    id="gate-subject",
                )
                yield RunTable(id="gates", cursor_type="row")
                yield Static("", markup=False, classes="detail-rule", id="gate-rule")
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
                ("STATE", 7),
                ("KIND", 5),
                ("REPO", 8),
                ("RUN", 8),
                ("POOL", pool_width),
                ("BRANCH", branch_width),
                ("LABEL", label_width),
                ("AGE", 4),
                ("DUR", 4),
            ):
                table.add_column(label, width=width)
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

        def _selected_id(self) -> str | None:
            table = self.query_one("#gates", DataTable)
            if table.row_count == 0 or table.cursor_row is None:
                return None
            key = table.coordinate_to_cell_key(table.cursor_coordinate).row_key
            return str(key.value)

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
            if self._refresh_pending:
                self._refresh_pending = False
                self._start_refresh()
            else:
                self._schedule_refresh()

        def _render_snapshot(self, snapshot: dict) -> None:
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
                    _compact_cell(row["status"], style=_STATUS_STYLES.get(row["status"])),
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
            self.query_one("#gate-subject", Static).update(
                f"MACHINE │ AGCOORD │ {active_summary} · {queued} queued · "
                f"{kind} · {repository} · {agent} · {pool} · history {history}"
            )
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

        def _update_detail(self) -> None:
            row = self._selected()
            rule = "── no gate selected"
            if row is not None:
                rule = f"── {row['label']} · {row['run_id']}"
            self.query_one("#gate-rule", Static).update(rule)
            self.query_one("#gate-detail", Static).update(_detail(row))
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
                + "\n\nmerge  cancellable only while queued"
                + "\nland   cancellable until publishing",
            ))

        def action_log(self) -> None:
            row = self._selected()
            if row is None:
                return
            run_id = row["run_id"]
            label = row["label"]
            self.query_one("#gate-status", Static).update(f"reading log for {run_id} …")

            def read_log() -> str:
                client = self._client_for_worker()
                if hasattr(client, "read_log"):
                    result = client.read_log(run_id, max_bytes=1024 * 1024)
                    body = result["text"] or "(no output yet)"
                    if result.get("truncated"):
                        body += "\n\n[log view truncated at 1 MiB]"
                    return body
                offset = 0
                pages: list[str] = []
                total = 0
                truncated = False
                while total < 1024 * 1024:
                    page = client.log(run_id, offset=offset)
                    pages.append(page["text"])
                    total += len(page["text"].encode("utf-8"))
                    if page["eof"]:
                        break
                    if page["next_offset"] <= offset:
                        raise CoordinatorError("gate log cursor did not advance")
                    offset = page["next_offset"]
                else:
                    truncated = True
                body = "".join(pages) or "(no output yet)"
                if truncated:
                    body += "\n\n[log view truncated at 1 MiB]"
                return body

            async def work() -> None:
                self._log_reads_in_flight += 1
                try:
                    try:
                        body = await _off_loop(read_log)
                    except CoordinatorError as exc:
                        self._operation_failed(exc)
                        return
                finally:
                    self._log_reads_in_flight -= 1
                self._show_log(label, run_id, str(body))

            if self.is_running:
                self.run_worker(work, group="gate-log", exclusive=True)

        def _show_log(self, label: str, run_id: str, body: str) -> None:
            if not self.is_running:
                return
            self.query_one("#gate-status", Static).update(self._message)
            self.push_screen(Show(f"{label} · {run_id}", body, wide=True))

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
