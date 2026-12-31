"""What the Google Cloud overflow executors share: ``gcloud`` and the image registry.

Everything goes through the operator's own ``gcloud`` command and its existing login, so
the executors hold no credentials of their own and add no Python dependencies.  An executor
acts as ``gcloud``'s active account unless its pool names one with ``--account``, so pools in
projects that belong to different Google accounts run side by side.
"""

from __future__ import annotations

import atexit
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import sys
import tempfile
import time
from typing import Callable, Collection, Iterator, Sequence

from agcoord.log_subscription import (
    IDLE_COPY_SECONDS,
    forget_cloud_copy,
    has_log_subscriber,
    record_cloud_copy,
)
from agcoord.overflow_image import (
    BROKER_STOP_GRACE_SECONDS,
    ExecutorError,
    RepositoryOverflow,
    build_job_image,
    check_for_stop,
    hand_off,
    run_interruptibly,
)
from agcoord.overflow_local_images import LocalImages


_STDLIB_SUBPROCESS_RUN = subprocess.run


#: The package names under which images are pushed.  The cleanup policies of the
#: ``packaging/terraform/gcp-overflow`` module match these names.
TOOLCHAIN_PACKAGE = "toolchain"
JOB_PACKAGE = "run"
_RFC3339 = re.compile(
    r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.\d+)?(Z|[+-]\d{2}:\d{2})$"
)
_RFC3339_NS = re.compile(
    r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d+))?(Z|[+-]\d{2}:\d{2})$"
)


def _parse_rfc3339(raw: str) -> datetime | None:
    """Parse an RFC 3339 timestamp to UTC whole seconds."""
    match = _RFC3339.fullmatch(raw.strip())
    if match is None:
        return None
    whole, zone = match.groups()
    try:
        return datetime.fromisoformat(f"{whole}{zone}").astimezone(timezone.utc)
    except ValueError:
        return None


def _parse_rfc3339_key(raw: str) -> tuple[int, int] | None:
    """Parse an RFC 3339 timestamp to UTC ``(epoch_seconds, nanoseconds)``."""
    match = _RFC3339_NS.fullmatch(raw.strip())
    if match is None:
        return None
    whole, fraction, zone = match.groups()
    try:
        moment = datetime.fromisoformat(f"{whole}{zone}").astimezone(timezone.utc)
    except ValueError:
        return None
    nanos = int((fraction or "").ljust(9, "0")[:9])
    return (int(moment.timestamp()), nanos)


def _format_rfc3339(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


#: The option that names the ``gcloud`` account an executor acts as, and its help text.
ACCOUNT_OPTION = "--account"
ACCOUNT_HELP = (
    "gcloud account to act as (default: gcloud's active account); a pool in a project of "
    "another Google account names that account's login"
)


#: What an executor keeps back from the broker's grace for ending after its last remote call.
STOP_EXIT_MARGIN_SECONDS = 0.25
#: What a stop may spend asking the provider whether the job has started: the broker's grace
#: less the exit margin, so an answer that arrives in time still gives its verdict before the
#: kill.  The bound is not what keeps the cleanup safe, because that is already handed off; a
#: kill before the verdict loses only the verdict.
STOP_STATE_CHECK_TIMEOUT_SECONDS = BROKER_STOP_GRACE_SECONDS - STOP_EXIT_MARGIN_SECONDS


def stop_remote_job(
    cleanup: Sequence[Sequence[str]],
    *,
    started: bool,
    unstarted_at_provider: Callable[[float], bool] | None,
) -> bool:
    """Hand off a stop's cleanup, and say whether it is certain that nothing started.

    The cleanup goes to a detached process before anything that waits on the provider, and
    waits there until the check is done, so the check still reads the job before its
    deletion.  Whatever ends the executor first, its end releases the cleanup.

    ``started`` is what the executor saw.  When it saw nothing start,
    ``unstarted_at_provider`` (``None`` when there is nothing to ask) is called with at most
    :data:`STOP_STATE_CHECK_TIMEOUT_SECONDS` to read the provider's state, because the job may
    have started since the last poll.  A check that fails or does not answer in time does not
    confirm, so the run is not requeued as one that never started.
    """
    handoff = hand_off(cleanup)
    try:
        confirmed = not started
        if confirmed and unstarted_at_provider is not None:
            try:
                confirmed = unstarted_at_provider(STOP_STATE_CHECK_TIMEOUT_SECONDS)
            except ExecutorError:
                confirmed = False
        return confirmed
    finally:
        handoff.release()


class Gcloud:
    """Run ``gcloud`` commands against one project, as one account when it is named."""

    def __init__(self, project: str, account: str | None = None) -> None:
        self.project = project
        self.account = account

    def command(self, *arguments: str) -> list[str]:
        account = [] if self.account is None else [f"{ACCOUNT_OPTION}={self.account}"]
        return ["gcloud", *arguments, f"--project={self.project}", *account, "--quiet"]

    def run(
        self,
        *arguments: str,
        stdin: str | None = None,
        umask: int | None = None,
        timeout: float | None = None,
    ) -> str:
        """Run one command and return its output, or fail without a verdict.

        ``gcloud`` reports progress on standard error even with ``--quiet``: "Creating
        job... Done.", advice on what to run next, and console links that name the
        project.  The executor's standard error is the job's log, so what ``gcloud`` says
        there is kept out of it unless the command fails, when it explains the failure.
        ``umask``, when given, is the file-creation mask ``gcloud`` runs with.
        """
        check_for_stop()
        try:
            if subprocess.run is _STDLIB_SUBPROCESS_RUN:
                completed = run_interruptibly(
                    self.command(*arguments),
                    stdin=stdin,
                    umask=umask,
                    timeout=timeout,
                )
            else:
                completed = subprocess.run(
                    self.command(*arguments),
                    input=stdin,
                    stdin=None if stdin is not None else subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    umask=-1 if umask is None else umask,
                    timeout=timeout,
                )
                check_for_stop()
        except FileNotFoundError as exc:
            check_for_stop()
            raise ExecutorError("gcloud is not installed on this machine") from exc
        except subprocess.TimeoutExpired as exc:
            check_for_stop()
            raise ExecutorError(
                f"gcloud {' '.join(arguments[:3])} timed out after {timeout}s"
            ) from exc
        if completed.returncode != 0:
            detail = " ".join(completed.stderr.split())
            raise ExecutorError(
                f"gcloud {' '.join(arguments[:3])} failed" + (f": {detail}" if detail else "")
            )
        return completed.stdout

    def json(
        self,
        *arguments: str,
        stdin: str | None = None,
        timeout: float | None = None,
    ) -> object:
        output = self.run(*arguments, "--format=json", stdin=stdin, timeout=timeout)
        try:
            return json.loads(output or "null")
        except json.JSONDecodeError as exc:
            raise ExecutorError(
                f"gcloud {' '.join(arguments[:3])} returned output that is not JSON"
            ) from exc


#: Lookback applied to ``receiveTimestamp`` so shards indexed moments apart are not missed.
RECEIVE_LOOKBACK_SECONDS = 30
#: Entries fetched per ``gcloud logging read`` page so lagging reads catch up page by page.
LOG_PAGE_SIZE = 500
#: Maximum catch-up pages read in one live poll so state checks stay responsive.
LIVE_LOG_MAX_PAGES = 4
#: Per-request timeout for live Cloud Logging reads while a job is running.
LIVE_LOG_READ_SECONDS = 15.0
#: Total post-finish budget for draining a completed job's output from Cloud Logging.
LOG_DRAIN_SECONDS = 180.0
#: Per-request timeout for each Cloud Logging page read after a job finishes.
LOG_DRAIN_REQUEST_SECONDS = 30.0
#: Consecutive failed Cloud Logging reads during post-finish drain before giving up.
LOG_DRAIN_MAX_FAILURES = 4
#: Longest pause between post-finish reads while no line of the command has arrived yet.  All
#: jobs of a project share Google's quota of 60 log reads a minute, so the pauses grow to it.
LOG_DRAIN_MAX_PAUSE = 10.0
#: The JSON records that AGCoord itself writes to a job's output log.
OWN_RECORDS = frozenset({"agcoord_preparation", "agcoord_memory"})


def new_log_token() -> str:
    """Return a per-job correlation token for sequence-tagging remote output."""
    return secrets.token_hex(6)


@dataclass
class _LogPassState:
    """In-progress multi-page cursor for one Cloud Logging catch-up pass."""

    cursor_op: str
    cursor_ts: str
    receive_since: str | None
    max_received: datetime | None


class LogRelay:
    """Print the Cloud Logging entries of one job in emission order.

    Cloud Logging is read by polling in bounded pages (``--limit``).  ``timestamp>=``
    stays anchored at the job's start across passes so buffered lines or entries indexed
    out of emission-timestamp order are never skipped, while ``receiveTimestamp>=`` moves
    forward with a lookback window once a pass completes and ``insertId`` deduplication
    processes each entry once.  When a pass spans multiple pages, the timestamp cursor
    advances page by page while keeping the pass's ``receiveTimestamp`` floor fixed, so
    a mid-catch-up timeout keeps already-relayed pages and resumes cleanly on the next
    read.  When ``log_token`` is provided, sequence-tagged lines are reassembled by
    contiguous sequence number so out-of-order upload chunks wait for earlier chunks
    rather than being written prematurely to standard output.
    """

    def __init__(
        self,
        gcloud: Gcloud,
        log_filter: str,
        since: str,
        is_output: Callable[[dict[str, object]], bool] = lambda entry: True,
        *,
        log_token: str | None = None,
        request_timeout: float | None = None,
        page_size: int = LOG_PAGE_SIZE,
        on_entry: Callable[[dict[str, object]], None] | None = None,
    ) -> None:
        self.gcloud = gcloud
        self.request_timeout = request_timeout
        self.log_filter = log_filter
        self.is_output = is_output
        self.page_size = page_size
        self._on_entry = on_entry
        self._since = since or "1970-01-01T00:00:00Z"
        self._latest_received: datetime | None = None
        self._seen: set[str] = set()
        self._catchup: _LogPassState | None = None
        self._tag_pattern = (
            re.compile(rf"^{re.escape(log_token)}:(\d+):([cp]):(.*)$")
            if log_token is not None
            else None
        )
        self._next_seq = 0
        self._pending: dict[int, str] = {}
        self._command_output = False

    @property
    def since(self) -> str:
        """Return the anchored RFC 3339 lower bound for this job's log entries."""
        return self._since

    def has_more(self) -> bool:
        """Return whether a multi-page catch-up pass still has pages remaining."""
        return self._catchup is not None

    def read_command(self) -> list[str]:
        """Return the manual ``gcloud logging read`` command that fetches this job's output."""
        query = f'{self.log_filter} AND timestamp>="{self._since}"'
        return self.gcloud.command("logging", "read", query, "--order=asc")

    def _emit_ready(self) -> None:
        wrote = False
        while self._next_seq in self._pending:
            sys.stdout.write(self._pending.pop(self._next_seq))
            self._next_seq += 1
            wrote = True
        if wrote:
            sys.stdout.flush()

    def has_pending(self) -> bool:
        """Return whether out-of-order chunks are still waiting for an earlier sequence."""
        return bool(self._pending)

    def has_command_output(self) -> bool:
        """Return whether any line of the command itself has arrived.

        The records AGCoord writes beside the command's lines (preparation evidence, a memory
        reading) do not count, and neither does what the platform reports about the job.
        """
        return self._command_output

    def flush(self) -> bool:
        """Emit any remaining buffered chunks in sequence order; report if a gap existed."""
        if not self._pending:
            return False
        had_gap = min(self._pending) > self._next_seq
        for seq in sorted(self._pending):
            sys.stdout.write(self._pending.pop(seq))
            self._next_seq = max(self._next_seq, seq + 1)
        sys.stdout.flush()
        return had_gap

    def _process_entries(
        self,
        entries: Sequence[dict[str, object]],
        state: _LogPassState,
    ) -> tuple[int, tuple[int, int] | None, str | None]:
        received = 0
        wrote_stdout = False
        wrote_stderr = False
        max_ts_key: tuple[int, int] | None = None
        max_ts_raw: str | None = None
        for entry in entries:
            raw_ts = str(entry.get("timestamp") or "").strip()
            ts_key = _parse_rfc3339_key(raw_ts) if raw_ts else None
            if ts_key is not None and (max_ts_key is None or ts_key > max_ts_key):
                max_ts_key = ts_key
                max_ts_raw = raw_ts
            received_at = _parse_rfc3339(str(entry.get("receiveTimestamp") or ""))
            if received_at is not None and (
                state.max_received is None or received_at > state.max_received
            ):
                state.max_received = received_at
            identity = str(entry.get("insertId") or "")
            if identity:
                if identity in self._seen:
                    continue
                self._seen.add(identity)
            if self._on_entry is not None:
                self._on_entry(entry)
            if isinstance(entry.get("textPayload"), str):
                text = entry["textPayload"]
            elif entry.get("jsonPayload") is not None:
                # A line the command printed as JSON is stored parsed; print it as JSON.
                text = json.dumps(entry["jsonPayload"], separators=(",", ":"))
            else:
                continue
            if not self.is_output(entry):
                sys.stderr.write(text if text.endswith("\n") else text + "\n")
                wrote_stderr = True
                received += 1
                continue
            record = entry.get("jsonPayload")
            if not (isinstance(record, dict) and OWN_RECORDS & record.keys()):
                self._command_output = True
            lines = text[:-1].split("\n") if text.endswith("\n") else text.split("\n")
            for line in lines:
                match = self._tag_pattern.fullmatch(line) if self._tag_pattern is not None else None
                if match is None:
                    sys.stdout.write(line + "\n")
                    wrote_stdout = True
                    received += 1
                    continue
                seq = int(match.group(1))
                kind = match.group(2)
                payload = match.group(3)
                if seq >= self._next_seq and seq not in self._pending:
                    self._pending[seq] = payload + ("\n" if kind == "c" else "")
                received += 1
        if wrote_stdout:
            sys.stdout.flush()
        if wrote_stderr:
            sys.stderr.flush()
        self._emit_ready()
        return received, max_ts_key, max_ts_raw

    def relay(
        self,
        *,
        timeout: float | None = None,
        deadline: float | None = None,
        max_pages: int | None = None,
    ) -> int:
        """Read newly arrived entries page by page, print ready output, and return item count.

        The job's own output goes to standard output unchanged.  Anything else the
        platform logged about the job goes to standard error, so it reaches the job's log
        without being mistaken for the command's output.
        """
        pages = 0
        total_received = 0
        while max_pages is None or pages < max_pages:
            effective_timeout = timeout if timeout is not None else self.request_timeout
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                effective_timeout = (
                    remaining if effective_timeout is None else min(effective_timeout, remaining)
                )

            state = self._catchup
            if state is None:
                receive_since = (
                    _format_rfc3339(self._latest_received - timedelta(seconds=RECEIVE_LOOKBACK_SECONDS))
                    if self._latest_received is not None
                    else None
                )
                state = _LogPassState(
                    cursor_op=">=",
                    cursor_ts=self._since,
                    receive_since=receive_since,
                    max_received=self._latest_received,
                )

            query = f'{self.log_filter} AND timestamp{state.cursor_op}"{state.cursor_ts}"'
            if state.receive_since is not None:
                query += f' AND receiveTimestamp>="{state.receive_since}"'
            arguments = ["logging", "read", query, "--order=asc"]
            if state.cursor_op != "=" and self.page_size > 0:
                arguments.append(f"--limit={self.page_size}")
            entries = self.gcloud.json(
                *arguments,
                **({"timeout": effective_timeout} if effective_timeout is not None else {}),
            )
            pages += 1
            raw_entries = [
                entry
                for entry in (entries if isinstance(entries, list) else [])
                if isinstance(entry, dict)
            ]
            received, max_ts_key, max_ts_raw = self._process_entries(raw_entries, state)
            total_received += received

            if state.cursor_op == "=":
                # Every entry at cursor_ts was fetched; advance strictly past that timestamp.
                self._catchup = _LogPassState(
                    cursor_op=">",
                    cursor_ts=state.cursor_ts,
                    receive_since=state.receive_since,
                    max_received=state.max_received,
                )
                continue

            if self.page_size > 0 and len(raw_entries) >= self.page_size:
                cursor_key = _parse_rfc3339_key(state.cursor_ts)
                if max_ts_key is None or max_ts_raw is None:
                    self._latest_received = state.max_received
                    self._catchup = None
                    break
                if cursor_key is None or max_ts_key > cursor_key:
                    self._catchup = _LogPassState(
                        cursor_op=">=",
                        cursor_ts=max_ts_raw,
                        receive_since=state.receive_since,
                        max_received=state.max_received,
                    )
                    continue
                if state.cursor_op == ">=":
                    # A full page shared one timestamp; drain that exact timestamp without a limit.
                    self._catchup = _LogPassState(
                        cursor_op="=",
                        cursor_ts=state.cursor_ts,
                        receive_since=state.receive_since,
                        max_received=state.max_received,
                    )
                    continue

            self._latest_received = state.max_received
            self._catchup = None
            break
        return total_received


class CloudJobOutput:
    """Shared log-token and relay lifecycle for Google Cloud overflow jobs."""

    def __init__(self) -> None:
        self.log_token = new_log_token()
        self.output: LogRelay | None = None
        state_dir = os.environ.get("AGCOORD_STATE_DIR")
        self._log_state_dir = Path(state_dir) if state_dir else None
        self._log_run_id = os.environ.get("AGCOORD_RUN_ID", "")
        self._log_pool = os.environ.get("AGCOORD_OVERFLOW_POOL", "")
        self._log_poll_interval: float | None = None
        self._last_log_copy = 0.0
        self._log_poll_started = 0.0

    def start_log_polls(self, poll_interval: float) -> None:
        if self._log_poll_interval is None:
            # The record says how old a running job's copy is. No later run reads it.
            atexit.register(forget_cloud_copy, self._log_state_dir, self._log_run_id)
        self._log_poll_interval = poll_interval
        self._last_log_copy = time.monotonic()
        self._log_poll_started = time.time()
        self._record_copy(None)

    def log_poll_due(self) -> bool:
        return (
            # A copy reads a limited number of pages, so a busy log takes several polls.
            self.has_more_output()
            or time.monotonic() - self._last_log_copy >= IDLE_COPY_SECONDS
            or has_log_subscriber(self._log_state_dir, self._log_run_id)
        )

    def _record_copy(self, copied: float | None) -> None:
        if self._log_poll_interval is not None:
            record_cloud_copy(
                self._log_state_dir, self._log_run_id, self._log_pool,
                self._log_poll_interval, self._log_poll_started, copied,
            )

    def relay_output(
        self,
        *,
        timeout: float | None = None,
        deadline: float | None = None,
        max_pages: int | None = None,
    ) -> int:
        """Relay newly arrived Cloud Logging entries; return how many arrived."""
        if self.output is None:
            return 0
        count = self.output.relay(timeout=timeout, deadline=deadline, max_pages=max_pages)
        self._last_log_copy = time.monotonic()
        self._record_copy(time.time())
        return count

    def has_pending_output(self) -> bool:
        """Say whether any sequence-tagged chunks are waiting for an earlier sequence."""
        return self.output.has_pending() if self.output is not None else False

    def has_command_output(self) -> bool:
        """Say whether any line of the command itself has arrived."""
        return self.output.has_command_output() if self.output is not None else False

    def has_more_output(self) -> bool:
        """Say whether a multi-page catch-up pass still has pages remaining."""
        return self.output.has_more() if self.output is not None else False

    def flush_output(self) -> bool:
        """Flush any remaining buffered chunks in sequence order."""
        return self.output.flush() if self.output is not None else False

    def output_read_command(self) -> list[str] | None:
        """Return the manual ``gcloud logging read`` command for this job's output."""
        return self.output.read_command() if self.output is not None else None


#: Consecutive failed checks of a job's state after which contact counts as lost.
LOST_CONTACT_CHECKS = 12
#: Minimum post-finish reads so entries indexed seconds after exit are not missed.
LOG_DRAIN_READS = 3
#: Upper bound on post-finish reads when output continues arriving across polls.
MAX_LOG_DRAIN_READS = 6


class ExecutorLostContact(ExecutorError):
    """A post-submission failure where the remote command may already have run."""


#: Seconds by which a provider's own run limit exceeds the latest end the broker can give a
#: job: room for the broker's scheduling pass, stopping the executor, and the difference
#: between the provider's clock and the broker's.
PROVIDER_LIMIT_SLACK = 60


def provider_run_limit(max_start_wait: int, max_runtime: int) -> int:
    """Return the whole seconds a provider may run the task, counted from its start.

    The broker counts the runtime from its record of ``running``, which comes after the
    task starts by however long the executor took to see and report it.  However long that
    is, the broker refuses a ``running`` report once the start wait has passed since
    placement, and the task cannot start before its placement, so the broker's runtime
    bound ends less than ``max_start_wait + max_runtime`` after the task's start.
    """
    return max_start_wait + max_runtime + PROVIDER_LIMIT_SLACK


class StageReports:
    """Report a cloud job's stages to the broker as the executor observes them.

    ``image-pushed`` and ``scheduled`` are sent once, whatever the answer: only their
    display depends on them.  ``submitted`` says the provider accepted the job, which the
    broker uses to treat a start-wait timeout as a capacity shortage rather than a pre-start
    failure, so it is sent only once the provider has accepted the job, and a refused or
    failed report is sent again at each later observation, up to ``attempts`` reports.
    When an executor falls back to a different machine shape before the command runs,
    passing ``shape`` on ``submitted``, ``scheduled``, and ``running`` reconciles the
    broker's recorded placement shape, bucket deductions, and budget reservation (retrying
    ``submitted`` whenever the active fallback shape changes).
    ``running`` starts the broker's runtime bound, so it is retried the same way, and after
    ``attempts`` failures the job ends without a verdict rather than run on until the start
    wait stops it.  A job that finishes before any ``running`` report is accepted ends
    without a verdict too, since the broker takes none for it.
    """

    def __init__(
        self,
        report: Callable[..., bool],
        say: Callable[[str], None],
        attempts: int,
    ) -> None:
        self._report = report
        self._say = say
        self._attempts = attempts
        self._sent: set[str] = set()
        self._running_failures = 0
        self._submitted_reports = 0
        self._submitted_accepted = False
        self._accepted_shape: str | None = None
        self.running_accepted = False

    def _call_report(self, stage: str, *, shape: str | None = None) -> bool:
        if shape is not None:
            return self._report(stage, self._say, shape=shape)
        return self._report(stage, self._say)

    def once(self, stage: str, *, shape: str | None = None) -> None:
        if stage not in self._sent:
            self._sent.add(stage)
            if self._call_report(stage, shape=shape) and shape is not None:
                self._accepted_shape = shape

    def submitted(self, *, shape: str | None = None) -> None:
        """Report ``submitted`` until it is accepted (and re-send if ``shape`` changed)."""
        if shape is not None and shape != self._accepted_shape and self._submitted_accepted:
            self._submitted_accepted = False
            self._submitted_reports = 0
        if self._submitted_accepted or self._submitted_reports >= self._attempts:
            return
        self._submitted_reports += 1
        if self._call_report("submitted", shape=shape):
            self._submitted_accepted = True
            if shape is not None:
                self._accepted_shape = shape

    def running(self, *, shape: str | None = None) -> None:
        if self.running_accepted:
            return
        effective_shape = shape if (shape is not None and shape != self._accepted_shape) else None
        if self._call_report("running", shape=effective_shape):
            self.running_accepted = True
            if effective_shape is not None:
                self._accepted_shape = effective_shape
            return
        self._running_failures += 1
        if self._running_failures >= self._attempts:
            raise ExecutorLostContact(
                f"the broker did not accept that the job is running after "
                f"{self._running_failures} reports"
            )


def drain_job_output(
    *,
    relay: Callable[[float, float], int],
    poll_interval: float,
    sleep: Callable[[float], None],
    say: Callable[[str], None],
    has_pending: Callable[[], bool] = lambda: False,
    has_more: Callable[[], bool] = lambda: False,
    flush: Callable[[], bool] = lambda: False,
    read_command: Callable[[], Sequence[str] | None] = lambda: None,
    output_missing: Callable[[], bool] = lambda: False,
    budget: float = LOG_DRAIN_SECONDS,
    request_timeout: float = LOG_DRAIN_REQUEST_SECONDS,
    max_failures: int = LOG_DRAIN_MAX_FAILURES,
) -> bool:
    """Drain a finished job's remaining Cloud Logging output within its own budget.

    Cloud Logging can hold a finished job's lines and still answer a search without them for a
    while, so a read that returns nothing says that the output is complete only once some of
    it has arrived.  While ``output_missing`` says that the command ran and none of its lines
    has arrived, such reads do not end the drain, and the pauses between them double up to
    ``LOG_DRAIN_MAX_PAUSE``.

    Retries transient read errors up to ``max_failures`` consecutive attempts inside
    ``budget`` seconds.  Always flushes buffered sequence-tagged lines before returning.
    When output still cannot be read to completion, logs the reason and the exact
    ``gcloud logging read`` command so the caller can fetch it later.
    """
    deadline = time.monotonic() + budget
    pause = shortest_pause = min(poll_interval, 1.0)
    quiet_reads = 0
    consecutive_failures = 0
    reported_retry = False
    last_error: str | None = None
    completed = False
    try:
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if last_error is None:
                    last_error = f"drain time limit of {budget:g}s reached"
                break
            per_request = min(request_timeout, remaining)
            try:
                printed = relay(per_request, deadline)
            except ExecutorError as error:
                consecutive_failures += 1
                last_error = str(error)
                if consecutive_failures >= max_failures:
                    break
                if not reported_retry:
                    say(
                        f"failed to read finished job output from Cloud Logging ({error}); retrying"
                    )
                    reported_retry = True
                backoff = min(
                    min(max(poll_interval, 0.01), 1.0) * (2 ** (consecutive_failures - 1)),
                    5.0,
                )
                if deadline - time.monotonic() <= backoff:
                    break
                sleep(backoff)
                continue

            consecutive_failures = 0
            last_error = None
            if has_more():
                quiet_reads = 0
                if deadline - time.monotonic() <= 0:
                    last_error = f"drain time limit of {budget:g}s reached"
                    break
                continue
            if printed > 0:
                quiet_reads = 0
            else:
                quiet_reads += 1
            missing = output_missing()
            if not missing and (
                (quiet_reads >= LOG_DRAIN_READS and not has_pending())
                or quiet_reads >= MAX_LOG_DRAIN_READS
            ):
                completed = True
                break
            if not missing:
                pause = shortest_pause
            if deadline - time.monotonic() <= pause:
                last_error = (
                    f"none of the command's output arrived within {budget:g}s"
                    if missing
                    else f"drain time limit of {budget:g}s reached"
                )
                break
            sleep(pause)
            pause = min(pause * 2, LOG_DRAIN_MAX_PAUSE)
    finally:
        if flush():
            say(
                "remote output had missing sequence numbers; remaining lines were written in sequence order"
            )
    if not completed:
        command = read_command()
        detail = f" ({last_error})" if last_error else ""
        if command:
            say(
                f"some of the job's output could not be read from Cloud Logging{detail}; "
                f"read it later with: {shlex.join(command)}"
            )
        else:
            say(f"some of the job's output could not be read from Cloud Logging{detail}")
    return completed


def follow_job(
    *,
    state: Callable[[], str],
    relay: Callable[[], int],
    finished: Collection[str],
    poll_interval: float,
    sleep: Callable[[float], None],
    say: Callable[[str], None],
    relay_due: Callable[[], bool] = lambda: True,
    has_pending: Callable[[], bool] = lambda: False,
    has_more: Callable[[], bool] = lambda: False,
    flush: Callable[[], bool] = lambda: False,
    on_state: Callable[[str], None] = lambda _state: None,
    drain_finished: bool = True,
    drain_relay: Callable[[float, float], int] | None = None,
    read_command: Callable[[], Sequence[str] | None] = lambda: None,
    drain_budget: float = LOG_DRAIN_SECONDS,
    drain_request_timeout: float = LOG_DRAIN_REQUEST_SECONDS,
    drain_max_failures: int = LOG_DRAIN_MAX_FAILURES,
) -> str:
    """Relay a running job's output until the job ends, and return its final state.

    A job can run for an hour, and one failed ``gcloud`` call in that time is not a reason
    to give up on it.  A check that fails is repeated at the next poll; only a run of
    failures as long as ``LOST_CONTACT_CHECKS`` ends the job without a verdict.  Output
    that cannot be read is read again later, and its loss is reported, never fatal.

    ``sleep`` waits between polls.  The executors pass :meth:`StopSignals.sleep`, which a
    stop ends at once even when its signal arrived just before the wait began.
    """
    current = ""
    failures = 0
    relay_failing = False
    try:
        while current not in finished:
            sleep(poll_interval)
            try:
                observed = state()
            except ExecutorError as error:
                failures += 1
                if failures >= LOST_CONTACT_CHECKS:
                    raise ExecutorLostContact(f"lost contact with the job: {error}") from error
                continue
            failures = 0
            if observed != current:
                current = observed
                say(f"job is {current}")
            # Called at every observation, so a report the broker did not accept is sent
            # again at the next one.
            on_state(current)
            if current in finished and not drain_finished:
                break
            if current not in finished and not relay_due():
                continue
            try:
                relay()
            except ExecutorError as error:
                if not relay_failing:
                    say(
                        f"temporarily unable to read job output from Cloud Logging ({error}); "
                        "will retry and catch up"
                    )
                    relay_failing = True
            else:
                if relay_failing:
                    say("resumed reading job output from Cloud Logging")
                    relay_failing = False
        if drain_finished:
            drain_job_output(
                relay=(
                    drain_relay
                    if drain_relay is not None
                    else (lambda _timeout, _deadline: relay())
                ),
                poll_interval=poll_interval,
                sleep=sleep,
                say=say,
                has_pending=has_pending,
                has_more=has_more,
                flush=flush,
                read_command=read_command,
                budget=drain_budget,
                request_timeout=drain_request_timeout,
                max_failures=drain_max_failures,
            )
    finally:
        if drain_finished and flush():
            say(
                "remote output had missing sequence numbers; remaining lines were written in sequence order"
            )
    return current


def resource_name(prefix: str, name: str, limit: int = 63) -> str:
    """Return a name Google Cloud accepts for a job: lowercase, digits, and hyphens.

    A ``name`` too long for ``limit`` loses its start, never its end, which holds what
    tells it apart: the random part of a run ID and the token of an attempt.
    """
    tail = re.sub(r"[^a-z0-9-]+", "-", name.lower())[-(limit - len(prefix) - 1) :]
    return f"{prefix}-{tail.lstrip('-')}".rstrip("-")


class Registry:
    """An Artifact Registry Docker repository, named by its image path prefix."""

    def __init__(self, prefix: str, tool: str, gcloud: Gcloud) -> None:
        prefix = prefix.rstrip("/")
        if not re.fullmatch(r"[a-z0-9-]+-docker\.pkg\.dev/[^/\s]+/[^/\s]+", prefix):
            raise ExecutorError(
                "--registry must be LOCATION-docker.pkg.dev/PROJECT/REPOSITORY"
            )
        self.prefix = prefix
        self.host = prefix.split("/", 1)[0]
        self.tool = tool
        self.gcloud = gcloud

    def local_repositories(self) -> list[str]:
        """Return the names under which images for this registry are tagged on this machine."""
        return [f"{self.prefix}/{TOOLCHAIN_PACKAGE}", f"{self.prefix}/{JOB_PACKAGE}"]

    def toolchain_image(self, local_reference: str) -> str:
        tag = local_reference.rsplit(":", 1)[-1]
        return f"{self.prefix}/{TOOLCHAIN_PACKAGE}:{tag}"

    def job_image(self, attempt: str) -> str:
        """Return the reference of one attempt's job image, tagged with the attempt's name."""
        tag = re.sub(r"[^A-Za-z0-9_.-]+", "-", attempt)[-128:].lstrip(".-")
        return f"{self.prefix}/{JOB_PACKAGE}:{tag}"

    @contextmanager
    def login(self) -> Iterator[dict[str, str]]:
        """Yield an environment in which the container tool may push to the registry.

        The short-lived access token is written to a private temporary directory that is
        removed afterwards, so the operator's own container configuration is neither read
        nor changed and the token never appears on a command line.
        """
        token = self.gcloud.run("auth", "print-access-token").strip()
        if not token:
            raise ExecutorError("gcloud returned no access token; run gcloud auth login")
        with tempfile.TemporaryDirectory(prefix="agcoord-registry-") as directory:
            environment = dict(os.environ)
            environment["DOCKER_CONFIG"] = directory
            environment["REGISTRY_AUTH_FILE"] = os.path.join(directory, "auth.json")
            login = subprocess.run(
                [self.tool, "login", "--username=oauth2accesstoken", "--password-stdin", self.host],
                input=token,
                text=True,
                env=environment,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
            check_for_stop()
            if login.returncode != 0:
                detail = " ".join(login.stderr.split())
                raise ExecutorError(
                    f"cannot log in to {self.host}" + (f": {detail}" if detail else "")
                )
            # A successful login is silent.  Docker warns that the token is stored
            # unencrypted, which is advice about an operator's lasting configuration; here
            # the token is short-lived and its directory is removed after the push.
            yield environment
        check_for_stop()

    def tag(self, source: str, target: str) -> None:
        check_for_stop()
        returncode = subprocess.run([self.tool, "tag", source, target]).returncode
        check_for_stop()
        if returncode != 0:
            raise ExecutorError(f"cannot tag {target}")

    def push(self, image: str, environment: dict[str, str]) -> str:
        """Push one image and return the reference a machine should pull.

        The reference names the pushed content by digest when the tool reports one, so
        the job runs exactly the image built for it.
        """
        check_for_stop()
        pushed = subprocess.run(
            [self.tool, "push", "--quiet", image],
            env=environment,
            stdout=subprocess.DEVNULL,
        )
        check_for_stop()
        if pushed.returncode != 0:
            raise ExecutorError(f"cannot push {image}")
        inspected = subprocess.run(
            [self.tool, "image", "inspect", "--format", "{{json .RepoDigests}}", image],
            stdout=subprocess.PIPE,
            text=True,
        )
        check_for_stop()
        repository = image.rsplit(":", 1)[0]
        try:
            digests = json.loads(inspected.stdout or "[]") or []
        except json.JSONDecodeError:
            digests = []
        for digest in digests:
            if isinstance(digest, str) and digest.startswith(f"{repository}@sha256:"):
                return digest
        return image

    def remote_delete_command(self, image: str) -> list[str]:
        """Return the command that takes one attempt's tagged job image out of the registry.

        Identical sources build identical images, so another attempt or another run of the
        same source can hold the very same image under a tag of its own.  The image is
        deleted with this tag only when no other tag holds it, which Artifact Registry
        checks itself; otherwise only this tag is removed and the image stays for the job
        that holds it.
        """
        delete_image = self.gcloud.command("artifacts", "docker", "images", "delete", image)
        delete_tag = self.gcloud.command("artifacts", "docker", "tags", "delete", image)
        return ["sh", "-c", f"{shlex.join(delete_image)} || {shlex.join(delete_tag)}"]


def publish_job_image(
    registry: Registry,
    root: Path,
    config: RepositoryOverflow,
    toolchain: str,
    attempt: str,
    cleanup: list[list[str]],
    images: LocalImages,
    *,
    exact_head: str | bool = False,
) -> tuple[str, int]:
    """Build an attempt's job image, push it, and return its reference and source file count.

    ``cleanup`` receives the command that removes the job's image from the registry, as
    soon as it can be there, so that a failure or a stop part-way leaves nothing behind.  It is
    the attempt's own tag, so its removal never reaches another attempt.  The local copies go
    at ``images``' next tidy, which keeps the toolchain pushed here as the pool's current one.
    """
    image = registry.job_image(attempt)
    count = build_job_image(
        registry.tool, root, toolchain, image, caches=config.caches, exact_head=exact_head
    )
    with registry.login() as environment:
        if config.dockerfile is None:
            images.keep(root, [])
        else:
            # Keeping the toolchain in the registry under its own name means later jobs
            # upload only their source layer.
            published = registry.toolchain_image(toolchain)
            registry.tag(toolchain, published)
            registry.push(published, environment)
            images.keep(root, [toolchain, published])
        cleanup.append(registry.remote_delete_command(image))
        reference = registry.push(image, environment)
    return reference, count
