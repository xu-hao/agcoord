"""One owner-only machine scheduler for development agents and repositories.

Clients append strict requests to SQLite; one detached, flock-owned broker admits them
against machine resource capacities and per-repository FIFO barriers.  Checks run in
their submitted checkouts; exact-head gates use reusable coordinator-owned worktrees.
Workers have private scratch roots and process-group supervision.  The
module opens no network listener and has no dependency on a product repository.
"""

from __future__ import annotations

import argparse
import base64
import binascii
import codecs
from contextlib import AbstractContextManager, ExitStack
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import time
from typing import Any, Callable, Iterable, Mapping, Sequence
from uuid import uuid4

from .config import (
    LONGEST_RUNTIME,
    BrokerConfig,
    BrokerConfigError,
    load_broker_config,
    valid_max_runtime,
)
from .log_subscription import subscribe
from .overflow_image import (
    REPOSITORY_CONFIG,
    ExecutorError,
    load_repository_config,
    repository_root,
)
from .native_client import (
    NATIVE_IMPLEMENTATION,
    NATIVE_PROTOCOL,
    NativeBrokerCommand,
    NativeClientError,
)
from .resources import (
    ResourceBackendError,
    ResourceContractError,
    validate_resource_bindings,
    validate_resource_capabilities,
)


LAST_MIGRATING_RELEASE = "0.5.2"
TERMINAL_STATUSES = frozenset({
    "passed", "failed", "cancelled", "interrupted",
})
LIVE_STATUSES = frozenset({"queued", "running"})
STATUSES = LIVE_STATUSES | TERMINAL_STATUSES
DEFAULT_RECENT_LIMIT = 50
DEFAULT_JOB_CAPACITY = 2
FOLLOW_RETRY_SECONDS = 5.0
FOLLOW_POLL_SECONDS = 0.1
WAIT_POLL_MAX_SECONDS = 1.0
WAIT_READ_SECONDS = 0.25
EXIT_COORDINATOR_UNREACHABLE = 75
EXIT_INTERRUPTED = 130
MAX_LOG_BYTES = 64 * 1024
CANCEL_GRACE_SECONDS = 5.0
RUN_ID_ENV = "AGCOORD_RUN_ID"
RUN_KIND_ENV = "AGCOORD_RUN_KIND"
STATE_DIR_ENV = "AGCOORD_STATE_DIR"
AGENT_ENV = "AGCOORD_AGENT"
DEFAULT_AGENT = "unnamed"
CHILD_CPU_RESOURCE = "cpu"
CHILD_LEASE_POLL_SECONDS = 0.05
CHILD_LEASE_MAX_BYPASSES = 1
LAND_TARGET_SYNC_ENV = "_AGCOORD_LAND_TARGET_SYNC"
OVERFLOW_ENV = "_AGCOORD_OVERFLOW"
NO_PREEMPT_ENV = "_AGCOORD_NO_PREEMPT"
NO_LEARNED_CLAIMS_ENV = "_AGCOORD_NO_LEARNED_CLAIMS"
CAPABILITIES_ENV = "_AGCOORD_CAPABILITIES"
RUNTIMES_ENV = "_AGCOORD_RUNTIMES"
#: Variables, as a JSON object, that only a run admitted on this machine receives.
LOCAL_ENVIRONMENT_ENV = "_AGCOORD_LOCAL_ENVIRONMENT"
LOCAL_RUNTIME = "local"
USERNS_CAPABILITY = "userns"
BWRAP_CAPABILITY = "bwrap"
LAND_AVOID_ENV = "_AGCOORD_LAND_AVOID"
LAND_REUSE_ENV = "_AGCOORD_LAND_REUSE_FULL"
LAND_DEDUCTIVE_BISECT_ENV = "_AGCOORD_LAND_DEDUCTIVE_BISECT"
LAND_HOST_PREFLIGHT_COMMAND_ENV = "_AGCOORD_LAND_HOST_PREFLIGHT_COMMAND"
BATCH_ATTRIBUTION_FILE_ENV = "AGCOORD_BATCH_ATTRIBUTION_FILE"
#: The names a repository declares as its gate environment, sent with the submission.
GATE_ENVIRONMENT_ENV = "_AGCOORD_GATE_ENVIRONMENT"
#: The names a repository declares as a local-image check's environment.
LOCAL_IMAGE_ENVIRONMENT_ENV = "_AGCOORD_LOCAL_IMAGE_ENVIRONMENT"
#: The complete environment the broker hands a land worker for a declared gate.
LAND_GATE_ENVIRONMENT_ENV = "AGCOORD_LAND_GATE_ENVIRONMENT"
#: The chosen execution shape name the broker passes to a placed overflow executor.
PLACEMENT_SHAPE_ENV = "AGCOORD_PLACEMENT_SHAPE"
_GATE_ENVIRONMENT_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
#: Variables AGCoord sets for every job, which a submitter's value can never reach.
_COORDINATOR_SET_NAMES = frozenset(
    {
        RUN_ID_ENV,
        RUN_KIND_ENV,
        STATE_DIR_ENV,
        BATCH_ATTRIBUTION_FILE_ENV,
        LAND_GATE_ENVIRONMENT_ENV,
        PLACEMENT_SHAPE_ENV,
        "TMPDIR",
        "TMP",
        "TEMP",
    }
)
_COORDINATOR_SET_PREFIXES = ("_AGCOORD_", "AGCOORD_OVERFLOW_")
RUN_KINDS = frozenset({"check", "full", "merge", "land"})
RUN_PHASES = frozenset({
    "queued", "running", "preflight", "gating", "publishing", "complete",
})
_RESOURCE_NAME = re.compile(r"^[a-z][a-z0-9_.:-]{0,63}$")
_SETUP_CODE = re.compile(r"^[a-z][a-z0-9-]{0,63}$")
_DRAIN_ID = re.compile(r"^drain-[0-9a-f]{12}$")
_MAINTENANCE_TIME = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|\+00:00)$"
)
MAINTENANCE_REFUSAL = "agcoord-maintenance-draining"
MAINTENANCE_STATES = frozenset({"draining", "drained", "recovering"})
MAX_MAINTENANCE_REASON = 256


class CoordinatorError(RuntimeError):
    """A named local-coordinator refusal suitable for a terminal, not a traceback."""

    def __init__(self, message: str, *, code: str | None = None):
        super().__init__(message)
        self.code = code


class CoordinatorUnreachable(CoordinatorError):
    """The client lost contact with the coordinator after a job was accepted.

    The job itself continues on the broker; only this client's stream ended. The message
    names the run and how to keep following it, and the CLI maps it to exit status 75 so a
    wrapper cannot mistake it for a refusal or a red verdict.
    """

    def __init__(self, run_id: str, cause: BaseException):
        super().__init__(
            f"lost contact with the coordinator while following {run_id}: {cause}; the job "
            f"was not cancelled and is still queued or running; wait for its result with "
            f"`agc wait {run_id}` and read its output with `agc log {run_id}`",
            code="coordinator-unreachable",
        )
        self.run_id = run_id


class BrokerLost(CoordinatorError):
    """No broker owns the spool while a client waits; ``waited`` is how long the wait held."""

    def __init__(self, state_dir: Path, *, waited: float = 0.0):
        super().__init__(f"no gate broker owns {state_dir}", code="broker-not-running")
        self.waited = waited


def _agent_identity(agent: object) -> str:
    selected = agent or os.environ.get(AGENT_ENV) or DEFAULT_AGENT
    if not isinstance(selected, str) or not selected.strip():
        raise CoordinatorError("agent must be a non-empty string")
    return selected.strip()


def _resource_failure_code(exc: Exception, fallback: str) -> str:
    """Use only validated backend codes and never arbitrary exception text."""

    return exc.code if isinstance(exc, ResourceBackendError) else fallback


@dataclass(frozen=True)
class CoordinatorPaths:
    state_dir: Path
    database: Path
    owner_lock: Path
    daemon_log: Path
    logs: Path
    worker_tmp: Path
    legacy_worker_tmp: Path


@dataclass(frozen=True)
class RepositoryIdentity:
    """Stable logical repository plus the exact submitted worktree."""

    repository_id: str
    repository: str
    worktree_id: str
    checkout: Path


def _absolute(path: str | os.PathLike[str]) -> Path:
    return Path(path).expanduser().resolve()


def state_dir_for(checkout: str | os.PathLike[str] | None = None) -> Path:
    """Return the one user-scoped queue directory shared by every repository."""
    if "AGCOORD_STATE_DIR" in os.environ:
        configured = os.environ["AGCOORD_STATE_DIR"]
        if not configured:
            raise CoordinatorError("AGCOORD_STATE_DIR is empty")
        return _absolute(configured)

    configured_home = os.environ.get("XDG_STATE_HOME")
    root = _absolute(configured_home) if configured_home else Path.home() / ".local/state"
    return root / "agcoord"


def queue_paths(
    *,
    state_dir: str | os.PathLike[str] | None = None,
    checkout: str | os.PathLike[str] | None = None,
) -> CoordinatorPaths:
    root = _absolute(state_dir) if state_dir is not None else state_dir_for(checkout)
    namespace = hashlib.sha256(os.fsencode(str(root))).hexdigest()[:16]
    worker_tmp = Path("/tmp").resolve() / f"agcoord-{os.getuid()}" / namespace
    return CoordinatorPaths(
        state_dir=root,
        database=root / "queue.sqlite3",
        owner_lock=root / "broker.lock",
        daemon_log=root / "broker.log",
        logs=root / "logs",
        worker_tmp=worker_tmp,
        legacy_worker_tmp=root / "tmp",
    )


def _git_value(checkout: Path, *arguments: str, required: bool = True) -> str | None:
    try:
        result = subprocess.run(
            ["git", "-C", str(checkout), *arguments],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
    except OSError as exc:
        raise CoordinatorError(f"cannot run Git for {checkout}: {exc}") from exc
    value = result.stdout.strip()
    if result.returncode == 0 and value:
        return value
    if not required:
        return None
    detail = result.stderr.strip() or "Git returned no value"
    raise CoordinatorError(f"cannot inspect Git checkout {checkout}: {detail}")


_NOT_A_REPOSITORY = "not a git repository"


def _worktree_root(selected: Path) -> Path:
    """Resolve the Git worktree root, naming the repository rule when there is none."""
    try:
        result = subprocess.run(
            ["git", "-C", str(selected), "rev-parse", "--show-toplevel"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
    except OSError as exc:
        raise CoordinatorError(f"cannot run Git for {selected}: {exc}") from exc
    value = result.stdout.strip()
    if result.returncode == 0 and value:
        return _absolute(value)
    detail = result.stderr.strip() or "Git returned no value"
    if _NOT_A_REPOSITORY in detail.lower():
        reason = detail.splitlines()[0]
        raise CoordinatorError(
            f"{selected} is not inside a Git repository; agc schedules work per repository "
            f"and worktree, so run it from a checkout or pass --checkout PATH (git: {reason})"
        )
    raise CoordinatorError(f"cannot inspect Git checkout {selected}: {detail}")


def _remote_identity(value: str) -> str:
    """Normalize a remote without retaining URL credentials."""
    selected = value.strip().rstrip("/")
    scp = re.fullmatch(r"(?:[^@/]+@)?([^:/]+):(.+)", selected)
    if scp and "://" not in selected:
        host, path = scp.groups()
        normalized = f"{host.lower()}/{path}"
    elif "://" in selected:
        from urllib.parse import urlsplit

        parsed = urlsplit(selected)
        host = (parsed.hostname or "").lower()
        normalized = f"{host}/{parsed.path.lstrip('/')}" if host else parsed.path
    else:
        normalized = str(_absolute(selected))
    return normalized[:-4] if normalized.endswith(".git") else normalized


def discover_repository(
    checkout: str | os.PathLike[str],
    *,
    repository: str | None = None,
) -> RepositoryIdentity:
    """Discover a logical repository and distinct worktree without leaking credentials."""
    selected = _absolute(checkout)
    if not selected.is_dir():
        raise CoordinatorError(f"checkout does not exist: {selected}")
    root = _worktree_root(selected)
    if repository is not None:
        if not isinstance(repository, str) or not repository.strip():
            raise CoordinatorError("repository must be a non-empty string")
        name = repository.strip()
    else:
        remote = _git_value(root, "config", "--get", "remote.origin.url", required=False)
        if remote:
            name = _remote_identity(remote)
        else:
            common = _git_value(
                root,
                "rev-parse",
                "--path-format=absolute",
                "--git-common-dir",
            )
            name = str(_absolute(common or root))
    repository_id = "repo-" + hashlib.sha256(name.encode()).hexdigest()[:16]
    worktree_id = "worktree-" + hashlib.sha256(os.fsencode(str(root))).hexdigest()[:16]
    return RepositoryIdentity(repository_id, name, worktree_id, root)


def _git_branch(checkout: Path) -> str:
    return (
        _git_value(checkout, "symbolic-ref", "--quiet", "--short", "HEAD", required=False)
        or _git_value(checkout, "rev-parse", "--short", "HEAD")
        or ""
    )


def _git_head(checkout: Path) -> str:
    return _validate_head_sha(_git_value(checkout, "rev-parse", "HEAD"), required=True) or ""


def _assert_clean_head(checkout: Path, expected_head: str) -> None:
    actual = _git_head(checkout)
    if actual != expected_head:
        raise CoordinatorError(
            f"checkout head changed from queued {expected_head} to {actual}"
        )
    status = _git_value(
        checkout,
        "status",
        "--porcelain",
        "--untracked-files=normal",
        required=False,
    )
    if status:
        raise CoordinatorError("checkout is dirty; commit or remove changes before a full run")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _parse_time(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


def _format_elapsed(start: datetime | None, end: datetime | None) -> str:
    if start is None or end is None:
        return "—"
    seconds = max(0, round((end - start).total_seconds()))
    if seconds < 60:
        return f"{seconds}s"
    minutes, seconds = divmod(seconds, 60)
    if minutes < 60:
        return f"{minutes}m {seconds:02d}s"
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h {minutes:02d}m"


def _format_publication_target(publication: object) -> str:
    if not isinstance(publication, Mapping) or not publication.get("adapter"):
        return "—"
    adapter = str(publication["adapter"])
    request = publication.get("request")
    if isinstance(request, int) and not isinstance(request, bool):
        return f"{adapter} #{request}"
    if request is None:
        return adapter
    return f"{adapter} {request}"


#: The stages a placed job can reach before its command runs, in the order it reaches them,
#: each with its key in ``overflow_stages``.
PREPARATION_STAGES = (
    ("placed", "placed"),
    ("image-pushed", "image_pushed"),
    ("submitted", "submitted"),
    ("scheduled", "scheduled"),
)


def preparation_stage(row: Mapping[str, Any]) -> str | None:
    """Name the furthest stage a running placed job has reached before its command runs.

    Returns None for a job whose executor reported ``running``, a job that is not running,
    and one that never used a pool.  Status and list snapshot rows both carry
    ``overflow_stages``.
    """
    stages = row["overflow_stages"]
    if row["status"] != "running":
        return None
    if stages is None or stages["running"] is not None:
        return None
    return [name for name, key in PREPARATION_STAGES if stages[key] is not None][-1]


def local_image_prepare_blocker(row: Mapping[str, Any]) -> str | None:
    """Return the preparing run ID when a queued row waits on local-image preparation."""
    if row.get("status") != "queued":
        return None
    for blocker in row.get("blocked_by") or ():
        if isinstance(blocker, str) and blocker.startswith("local-image-prepare:"):
            return blocker.split(":", 1)[1]
    return None


def display_status(row: Mapping[str, Any]) -> str:
    """The status a person reads: ``preparing (<stage>)`` for a placed job not yet running,
    or ``queued (image prepare)`` for a queued job waiting on local-image preparation.
    """
    stage = preparation_stage(row)
    if stage is not None:
        return f"preparing ({stage})"
    if local_image_prepare_blocker(row) is not None:
        return "queued (image prepare)"
    return str(row["status"])


#: How long a running job writes no output before the list and the TUI point it out.
QUIET_AFTER_SECONDS = 600


def quiet_notice(row: Mapping[str, Any]) -> str | None:
    """``no output for <time>`` for a running job that has been silent for a long time.

    A placed job whose command has not started yet is not silent, it is being prepared.
    """
    age = row.get("output_age_seconds")
    if (
        not isinstance(age, int)
        or age < QUIET_AFTER_SECONDS
        or display_status(row) != "running"
    ):
        return None
    hours, minutes = divmod(age // 60, 60)
    return "no output for " + (f"{hours}h {minutes:02d}m" if hours else f"{minutes}m")


def format_batch_history(
    batch: Mapping[str, Any],
    *,
    now: datetime | None = None,
) -> str:
    """Format durable land-batch membership and chronological slice/bisect steps."""
    leader_run_id = str(batch.get("leader_run_id") or "—")
    role = str(batch.get("role") or "member")
    target_branch = batch.get("target_branch") or "—"
    max_batch_size = batch.get("max_batch_size")
    members = list(batch.get("members") or ())
    steps = list(batch.get("steps") or ())
    bisected = any(
        isinstance(step, Mapping)
        and step.get("outcome")
        in {"bisected", "deduced-bisected", "attributed-gate-failed"}
        for step in steps
    )
    max_b_suffix = (
        f" · Max batch (B): {max_batch_size}"
        if isinstance(max_batch_size, int) and not isinstance(max_batch_size, bool)
        else ""
    )
    lines = [
        "Batch & Bisect History:",
        f"  Leader: {leader_run_id} · Role: {role} · Target: {target_branch} · "
        f"Bisected: {'yes' if bisected else 'no'}{max_b_suffix}",
        f"  Members ({len(members)}):",
    ]
    member_labels: dict[str, str] = {}
    for member in members:
        if not isinstance(member, Mapping):
            continue
        run_id = str(member.get("run_id") or "—")
        position = member.get("position", 0)
        branch = str(member.get("branch") or "—")
        publication = member.get("publication")
        pub_text = _format_publication_target(publication)
        if (
            isinstance(publication, Mapping)
            and isinstance(publication.get("request"), int)
            and not isinstance(publication.get("request"), bool)
        ):
            member_labels[run_id] = f"#{publication['request']} ({run_id})"
        else:
            member_labels[run_id] = run_id
        member_role = "leader" if run_id == leader_run_id else "follower"
        status_text = str(member.get("status") or "unknown")
        failure_reason = member.get("failure_reason")
        if failure_reason:
            status_text += f" ({failure_reason})"
        lines.append(
            f"    [{position}] {run_id} ({member_role}) · {branch} · {pub_text} · {status_text}"
        )
    lines.append(f"  Steps ({len(steps)}):")
    if not steps:
        lines.append("    (no slices recorded yet)")
        return "\n".join(lines)

    ref_now = now or datetime.now(timezone.utc)
    for step in steps:
        if not isinstance(step, Mapping):
            continue
        step_index = step.get("step", "?")
        attempted_ids = [str(rid) for rid in (step.get("member_run_ids") or ())]
        attempted = ", ".join(member_labels.get(rid, rid) for rid in attempted_ids)
        dropped_entries = step.get("dropped") or ()
        dropped_parts = [
            f"{member_labels.get(str(item['run_id']), str(item['run_id']))}: {item['reason']}"
            for item in dropped_entries
            if isinstance(item, Mapping) and "run_id" in item and "reason" in item
        ]
        dropped_text = f" · dropped {', '.join(dropped_parts)}" if dropped_parts else ""
        gating_head = step.get("gating_head_sha")
        head_text = f"head {gating_head}" if gating_head else "head —"
        started = _parse_time(step.get("started_at"))
        finished = _parse_time(step.get("finished_at"))
        outcome = str(step.get("outcome") or "unknown")
        if finished is not None:
            dur_text = _format_elapsed(started, finished)
        elif outcome == "running" and started is not None:
            dur_text = f"{_format_elapsed(started, ref_now)} (live)"
        else:
            dur_text = "—"
        reused = step.get("gate_reused_from")
        exit_code = step.get("gate_exit_status")
        if reused:
            gate_text = f"reused {reused}"
        elif outcome == "host-preflight-failed" and exit_code is not None:
            gate_text = f"host preflight exit {exit_code}"
        elif exit_code is not None:
            gate_text = f"gate exit {exit_code}"
        elif outcome in {"deduced-gate-failed", "deduced-bisected"}:
            gate_text = "gate skipped (deduced)"
        elif outcome == "running":
            gate_text = "gate running"
        else:
            gate_text = "gate not run"
        split = step.get("split")
        if (
            outcome in {"bisected", "deduced-bisected"}
            and isinstance(split, Sequence)
            and not isinstance(split, (str, bytes))
            and len(split) == 2
        ):
            left_count, right_count = int(split[0]), int(split[1])
            if outcome == "deduced-bisected":
                prefix = "deduced failing slice -> "
            else:
                prefix = f"gate failed (exit {exit_code}) -> " if exit_code is not None else ""
            outcome_text = (
                f"{prefix}bisected {left_count + right_count} into "
                f"{left_count} + {right_count}"
            )
        elif outcome == "published":
            published_sha = step.get("published_sha")
            outcome_text = (
                f"published -> {published_sha}" if published_sha else "published"
            )
        elif outcome == "gate-failed" and exit_code is not None:
            outcome_text = f"gate failed (exit {exit_code})"
        elif outcome == "host-preflight-failed" and exit_code is not None:
            outcome_text = f"host preflight failed (exit {exit_code})"
        elif outcome == "deduced-gate-failed":
            outcome_text = "deduced gate-failed"
        elif outcome == "attributed-gate-failed":
            attributed_items = step.get("attributed") or ()
            evicted_parts = [
                f"{member_labels.get(str(item['run_id']), str(item['run_id']))} "
                f"[{', '.join(str(u) for u in (item.get('units') or ()))}]"
                for item in attributed_items
                if isinstance(item, Mapping) and "run_id" in item
            ]
            if evicted_parts:
                outcome_text = f"attributed-gate-failed -> evicted {'; '.join(evicted_parts)}"
            else:
                outcome_text = "attributed-gate-failed"
        else:
            outcome_text = outcome
        lines.append(
            f"    Step {step_index}: [{attempted}]{dropped_text} · {head_text} · "
            f"{dur_text} · {gate_text} · {outcome_text}"
        )
    return "\n".join(lines)


def _shell_status(returncode: int) -> int:
    return 128 + abs(returncode) if returncode < 0 else returncode


def _process_identity(pid: int) -> tuple[int, str] | None:
    """Linux process identity beyond a reusable PID.

    The gate already relies on Linux ``flock``.  Field 22 of ``/proc/<pid>/stat`` is the
    process start tick and field 4 is its parent PID. Together they let a restarted broker
    distinguish its worker tree from later processes that reused one of its PIDs.
    """
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        fields_after_name = stat[stat.rfind(")") + 2:].split()
        return int(fields_after_name[1]), fields_after_name[19]
    except (OSError, IndexError, ValueError):
        return None


def _process_start_token(pid: int) -> str | None:
    identity = _process_identity(pid)
    return identity[1] if identity is not None else None


def _same_process(pid: int | None, token: str | None) -> bool:
    if pid is None or token is None:
        return False
    try:
        os.kill(pid, 0)
    except (OSError, ProcessLookupError):
        return False
    return _process_start_token(pid) == token


def _is_descendant_process(
    pid: int,
    token: str,
    *,
    ancestor_pid: int,
    ancestor_token: str,
) -> bool:
    """Prove one live process belongs to an admitted worker tree without trusting env."""
    current_pid = pid
    expected_token = token
    visited: set[int] = set()
    while current_pid > 0 and current_pid not in visited:
        visited.add(current_pid)
        identity = _process_identity(current_pid)
        if identity is None or identity[1] != expected_token:
            return False
        if current_pid == ancestor_pid:
            return expected_token == ancestor_token
        parent_pid = identity[0]
        parent_identity = _process_identity(parent_pid)
        if parent_identity is None:
            return False
        current_pid = parent_pid
        expected_token = parent_identity[1]
    return False


def _process_group_exists(process_group: int | None) -> bool:
    if process_group is None:
        return False
    try:
        os.killpg(process_group, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _validate_head_sha(value: Any, *, required: bool) -> str | None:
    if value is None and not required:
        return None
    if not isinstance(value, str) or len(value) != 40:
        raise CoordinatorError("gate head_sha must be exactly 40 hexadecimal characters")
    lowered = value.lower()
    if any(character not in "0123456789abcdef" for character in lowered):
        raise CoordinatorError("gate head_sha must contain only hexadecimal characters")
    return lowered


def _parent_pid(pid: int) -> int | None:
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="ascii", errors="replace")
    except OSError:
        return None
    closing = stat.rfind(")")
    if closing < 0:
        return None
    fields = stat[closing + 2 :].split()
    try:
        return int(fields[1])
    except (IndexError, ValueError):
        return None


def _scratch_policy_declared(contract_json: object) -> bool:
    """Whether a run's resource contract carries a tmpfs or project-quota scratch provider."""
    try:
        contract = json.loads(contract_json) if isinstance(contract_json, str) else contract_json
    except ValueError:
        return False
    if not isinstance(contract, dict):
        return False
    return any(
        isinstance(entry, dict)
        and (entry.get("kind") == "tmpfs" or entry.get("backend") == "project-quota")
        for entry in contract.values()
    )


def _admitted_worker_mismatch(row: Mapping[str, Any], worker_pid: int) -> str | None:
    """Explain why ``worker_pid`` is not this row's admitted worker, or return None.

    Without a scratch policy the recorded worker is the command itself. Under a tmpfs or
    project-quota policy the recorded worker is the coordinator's launcher, which keeps the
    command as its direct child, so the command presents its own PID and is accepted when
    it is the live direct child of the live recorded launcher.
    """
    recorded = row["worker_pid"]
    token = row["worker_start_token"]
    if recorded == worker_pid:
        if not _same_process(worker_pid, token):
            return "worker process identity is no longer live"
        return None
    if not _scratch_policy_declared(row["resource_contract_json"]):
        return "worker PID does not match"
    if _parent_pid(worker_pid) != recorded or not _same_process(recorded, token):
        return "worker PID is neither the admitted launcher nor its live direct child"
    if _process_start_token(worker_pid) is None:
        return "worker process identity is no longer live"
    return None


def _validate_avoid_commits(value: object) -> tuple[str, ...]:
    """Normalize the commits one landing must refuse to publish."""
    if isinstance(value, (str, bytes)) or not isinstance(value, Sequence):
        raise CoordinatorError("avoid_commits must be a sequence of 40-hex commit SHAs")
    selected: list[str] = []
    for item in value:
        sha = _validate_head_sha(item, required=True)
        if sha not in selected:
            selected.append(sha)
    return tuple(selected)


def validate_gate_environment(names: object) -> tuple[str, ...] | None:
    """Return a declared gate environment as sorted variable names, or ``None`` for none.

    A declaration is a list of distinct names. A name AGCoord sets for the job itself is
    refused, because the gate would never see the submitter's value for it.
    """
    if names is None:
        return None
    if not isinstance(names, (list, tuple)):
        raise CoordinatorError("gate environment must be a list of variable names")
    selected: list[str] = []
    for name in names:
        if not isinstance(name, str) or _GATE_ENVIRONMENT_NAME.fullmatch(name) is None:
            raise CoordinatorError(
                f"gate environment: {name!r} is not a valid variable name "
                "(letters, digits, and underscores, not starting with a digit)"
            )
        if name in _COORDINATOR_SET_NAMES or name.startswith(_COORDINATOR_SET_PREFIXES):
            raise CoordinatorError(
                f"gate environment: {name!r} is set by AGCoord for every job and cannot "
                "come from the submitter"
            )
        if name in selected:
            raise CoordinatorError(f"gate environment: names {name!r} twice")
        selected.append(name)
    return tuple(sorted(selected))


def _declare_gate_environment(
    environment: dict[str, str], names: tuple[str, ...] | None,
) -> None:
    if GATE_ENVIRONMENT_ENV in environment:
        raise CoordinatorError(f"gate environment uses the reserved {GATE_ENVIRONMENT_ENV} name")
    if names is not None:
        environment[GATE_ENVIRONMENT_ENV] = json.dumps(list(names), separators=(",", ":"))


def _declare_local_image_environment(
    environment: dict[str, str], names: tuple[str, ...] | None,
) -> None:
    if LOCAL_IMAGE_ENVIRONMENT_ENV in environment:
        raise CoordinatorError(
            f"gate environment uses the reserved {LOCAL_IMAGE_ENVIRONMENT_ENV} name"
        )
    if names is not None:
        environment[LOCAL_IMAGE_ENVIRONMENT_ENV] = json.dumps(list(names), separators=(",", ":"))


def _validate_environment(environment: Mapping[str, str] | None) -> dict[str, str]:
    selected = dict(os.environ if environment is None else environment)
    if not all(
        isinstance(key, str) and key and "=" not in key and "\0" not in key
        and isinstance(value, str) and "\0" not in value
        for key, value in selected.items()
    ):
        raise CoordinatorError(
            "gate environment must map non-empty string names to string values"
        )
    if RUN_ID_ENV in selected:
        raise CoordinatorError(
            "a coordinated job cannot submit another coordinated job; invoke it "
            "directly from the checkout"
        )
    return selected


def _positive_mapping(
    value: Mapping[str, int] | None,
    *,
    subject: str,
    include_job: bool,
) -> dict[str, int]:
    selected: dict[str, int] = {"jobs": 1} if include_job else {}
    if value is None:
        return selected
    if not isinstance(value, Mapping):
        raise CoordinatorError(f"{subject} must be a name-to-positive-integer mapping")
    for name, units in value.items():
        if not isinstance(name, str) or not _RESOURCE_NAME.fullmatch(name):
            raise CoordinatorError(f"invalid {subject} name {name!r}")
        if not isinstance(units, int) or isinstance(units, bool) or units <= 0:
            raise CoordinatorError(f"{subject} {name!r} must be a positive integer")
        selected[name] = units
    return dict(sorted(selected.items()))


def parse_resource_claims(values: Iterable[str]) -> dict[str, int]:
    """Parse repeatable CLI ``NAME=UNITS`` claims into the strict resource contract."""
    raw: dict[str, int] = {}
    for value in values:
        if not isinstance(value, str):
            raise CoordinatorError("resource claims must be strings")
        name, separator, raw_units = value.partition("=")
        if not separator:
            raise CoordinatorError(f"resource {value!r} must use NAME=UNITS")
        if name in raw:
            raise CoordinatorError(f"resource {name!r} was declared more than once")
        try:
            raw[name] = int(raw_units)
        except ValueError as exc:
            raise CoordinatorError(f"resource {name!r} must use integer units") from exc
    return _positive_mapping(raw, subject="resource", include_job=False)


def parse_name_selectors(
    values: Iterable[str] | None,
    *,
    subject: str,
    allow_empty: bool = True,
) -> tuple[str, ...]:
    """Validate repeatable capability or runtime identifiers, preserving order."""
    if values is None:
        return ()
    if isinstance(values, (str, bytes)) or not isinstance(values, Iterable):
        raise CoordinatorError(f"{subject} selectors must be a sequence of strings")
    selected: list[str] = []
    seen: set[str] = set()
    for item in values:
        if not isinstance(item, str) or _RESOURCE_NAME.fullmatch(item) is None:
            raise CoordinatorError(
                f"{subject} {item!r} must match {_RESOURCE_NAME.pattern}"
            )
        if item not in seen:
            seen.add(item)
            selected.append(item)
    if not allow_empty and not selected:
        raise CoordinatorError(f"{subject} selector cannot be empty")
    return tuple(selected)


def configured_capacities(section: Mapping[str, Any] | None) -> dict[str, int]:
    """Return validated machine capacities from one configuration file section."""
    if section is None:
        return {"jobs": DEFAULT_JOB_CAPACITY}
    capacities = _positive_mapping(section, subject="capacity", include_job=False)
    capacities.setdefault("jobs", DEFAULT_JOB_CAPACITY)
    return dict(sorted(capacities.items()))


def broker_config(state_dir: str | os.PathLike[str]) -> BrokerConfig:
    """Read one state directory's configuration as a coordinator-level failure."""
    try:
        return load_broker_config(state_dir)
    except BrokerConfigError as exc:
        raise CoordinatorError(str(exc)) from exc


def _spool_starting(error: CoordinatorError) -> bool:
    """Whether a refusal names one of the bounded windows a starting broker opens.

    A broker publishes its starting identity before opening or migrating the spool.
    Partial schema and metadata reads during publication are also transient.
    """
    return error.code in {
        "broker-schema-invalid",
        "broker-owner-metadata-invalid",
        "broker-starting",
    }


def _pre_native_spool_refusal(refused: CoordinatorError) -> CoordinatorError:
    """Add the migration route to the broker's own pre-native generation refusal.

    The broker owns the generation check and names the protocol it found. Only the client
    knows which AGCoord release still ships the in-process migration that raises such a
    spool to the native protocol, so the route is added here. The broker's stable code is
    kept so callers and adapters branch on it exactly as they do for every other refusal.
    """
    return CoordinatorError(
        f"{refused}; AGCoord no longer migrates spools below protocol {NATIVE_PROTOCOL} — "
        f"install AGCoord {LAST_MIGRATING_RELEASE} to migrate this spool to the native "
        "broker, then upgrade",
        code=refused.code,
    )


def _local_fits_resources(
    selected: Mapping[str, int],
    capacities: Mapping[str, int],
) -> bool:
    return all(units <= capacities.get(name, 0) for name, units in selected.items())


def _shape_effective_capabilities(
    pool: Mapping[str, Any],
    shape: Mapping[str, Any],
) -> set[str]:
    caps = set(pool.get("capabilities", ())) | set(shape.get("capabilities", ()))
    if USERNS_CAPABILITY in caps:
        caps.add(BWRAP_CAPABILITY)
    return caps


def _shape_fits_resources(
    selected: Mapping[str, int],
    pool: Mapping[str, Any],
    shape: Mapping[str, Any],
) -> bool:
    supply = shape.get("supply") or {}
    consume = shape.get("consume")
    is_fixed = isinstance(consume, Mapping)
    for name, units in selected.items():
        limit = supply.get(name)
        if limit is None and name == "jobs" and is_fixed:
            limit = 1
        if limit is None or units > limit:
            return False
    capacities = pool["capacities"]
    if consume == "pass-through":
        consumed = dict(selected)
        if "jobs" in capacities:
            consumed.setdefault("jobs", 1)
    elif isinstance(consume, Mapping):
        consumed = consume
    else:
        return False
    return all(
        amount <= capacities.get(bucket, 0)
        for bucket, amount in consumed.items()
    )


def _pool_fits_resources(
    selected: Mapping[str, int],
    pool: Mapping[str, Any],
) -> bool:
    shapes = pool.get("shapes")
    if shapes:
        return any(_shape_fits_resources(selected, pool, shape) for shape in shapes)
    return all(
        units <= pool["capacities"].get(name, 0)
        and units <= (pool.get("max_claim") or {}).get(name, units)
        for name, units in selected.items()
    )


def _pool_satisfies(
    selected: Mapping[str, int],
    pool: Mapping[str, Any],
    required_caps: Sequence[str],
) -> bool:
    shapes = pool.get("shapes")
    if shapes:
        return any(
            _shape_fits_resources(selected, pool, shape)
            and all(cap in _shape_effective_capabilities(pool, shape) for cap in required_caps)
            for shape in shapes
        )
    pool_caps = set(pool.get("capabilities", ()))
    return _pool_fits_resources(selected, pool) and all(
        cap in pool_caps for cap in required_caps
    )


def _pool_offers_capability(pool: Mapping[str, Any], cap: str) -> bool:
    shapes = pool.get("shapes")
    if shapes:
        return any(
            cap in _shape_effective_capabilities(pool, shape)
            for shape in shapes
        )
    return cap in set(pool.get("capabilities", ()))


class TmpfsClaimError(CoordinatorError):
    """A static tmpfs refusal with the contributing claim names for CLI diagnostics."""

    def __init__(self, code: str, problem: str, claims: Mapping[str, int | None]):
        self.problem = problem
        self.claims = claims
        super().__init__(self.describe(), code=code)

    def describe(self, origins: Mapping[str, str] | None = None) -> str:
        values = []
        for name, units in self.claims.items():
            if units is not None:
                value = f"{name}={units}"
                if origins and name in origins:
                    value += f" (repository default from {origins[name]})"
                values.append(value)
        return f"{self.problem} ({', '.join(values)})" if values else self.problem


def validate_tmpfs_claims(
    claims: Mapping[str, int | None],
    bindings: Mapping[str, Mapping[str, object]] | None,
) -> None:
    """Check typed claims, using managed host names when linting a repository offline."""
    if bindings is None:
        roles = {
            kind: name
            for kind, name in (("tmpfs", "tmpfs"), ("inodes", "tmpfs_inodes"), ("memory", "memory"))
            if name in claims
        }
    else:
        roles = {
            binding["kind"]: name
            for name in claims
            if (binding := bindings.get(name))
            and binding["backend"] == "cgroup-v2"
            and binding["kind"] in {"tmpfs", "inodes", "memory"}
        }
    size = roles.get("tmpfs")
    inodes = roles.get("inodes")
    if size is None and inodes is None:
        return

    def refuse(code: str, problem: str, *names: str | None) -> TmpfsClaimError:
        involved = {name: claims[name] for name in names if name is not None}
        return TmpfsClaimError(code, problem, involved)

    if size is None or inodes is None:
        raise refuse(
            "tmpfs-policy-incomplete", "tmpfs requires both byte and inode claims", size, inodes
        )
    memory = roles.get("memory")
    if memory is None or (bindings is not None and bindings[memory]["mode"] != "required"):
        raise refuse(
            "tmpfs-memory-required", "tmpfs needs a hard memory claim with mode required", size, memory
        )
    requested = claims[size]
    if requested is None:
        return
    page = os.sysconf("SC_PAGESIZE")
    if page <= 0:
        raise refuse("tmpfs-size-impossible", "cannot determine the tmpfs page size", size)
    rounded = requested - requested % page
    if rounded == 0:
        raise refuse("tmpfs-size-impossible", f"tmpfs is below one {page}-byte page", size)
    limit = claims[memory]
    if limit is not None and rounded > limit:
        raise refuse(
            "tmpfs-memory-impossible", f"page-rounded tmpfs size {rounded} exceeds hard memory",
            size, memory,
        )


def _declare_claim_learning(environment: dict[str, str], enabled: bool) -> None:
    if not isinstance(enabled, bool):
        raise CoordinatorError("learned_claims must be boolean")
    if NO_LEARNED_CLAIMS_ENV in environment:
        raise CoordinatorError(f"gate environment uses the reserved {NO_LEARNED_CLAIMS_ENV} name")
    if not enabled:
        environment[NO_LEARNED_CLAIMS_ENV] = "1"


def _validate_resources(
    resources: Mapping[str, int] | None,
    capacities: Mapping[str, int],
    overflow_pools: Sequence[Mapping[str, Any]] = (),
    *,
    bindings: Mapping[str, Mapping[str, object]],
    local_capabilities: Sequence[str] = (),
    require_capabilities: Sequence[str] = (),
    runtimes: Sequence[str] = (),
    defer_memory: bool = False,
    local_image: bool = False,
) -> dict[str, int]:
    """Validate claims, required capabilities, and runtime selectors jointly.

    ``overflow_pools`` is passed only for a submission that allowed overflow.  At least
    one permitted runtime (``local`` or an eligible pool) must satisfy every requested
    resource claim and every required capability together; the broker enforces the same
    invariant authoritatively.
    """
    selected = _positive_mapping(resources, subject="resource", include_job=True)
    validate_tmpfs_claims(selected, bindings)
    # The broker computes recommendations atomically with insertion. Validate the
    # submitted shape here and leave memory/tmpfs capacity checks to that decision.
    placement = {
        name: (1 if defer_memory and bindings.get(name, {}).get("kind") in {"memory", "tmpfs"} else units)
        for name, units in selected.items()
    }
    local_allowed = not runtimes or LOCAL_RUNTIME in runtimes
    allowed_pools = [
        pool
        for pool in overflow_pools
        if not runtimes or pool["name"] in runtimes
    ]
    local_cap_set = set(local_capabilities)
    required_caps = tuple(require_capabilities)

    if (
        local_allowed
        and _local_fits_resources(placement, capacities)
        and all(cap in local_cap_set for cap in required_caps)
    ):
        return selected
    if any(
        _pool_satisfies(placement, pool, required_caps)
        for pool in allowed_pools
    ):
        return selected

    for cap in required_caps:
        available = (local_allowed and cap in local_cap_set) or any(
            _pool_offers_capability(pool, cap) for pool in allowed_pools
        )
        if not available:
            if local_image and cap == BWRAP_CAPABILITY:
                raise CoordinatorError(
                    "capability 'bwrap' is unavailable for --local-image on any allowed "
                    "runtime (enable host opt-in with 'agc host install "
                    "--enable-local-image-bwrap' or 'agc host upgrade "
                    "--enable-local-image-bwrap')"
                )
            if local_image and cap == USERNS_CAPABILITY:
                raise CoordinatorError(
                    "capability 'userns' is unavailable for --local-image on any allowed "
                    "runtime (--local-image never exposes raw userns)"
                )
            raise CoordinatorError(
                f"capability {cap!r} is not available on any allowed runtime"
            )

    any_fits_resources = (
        local_allowed and _local_fits_resources(placement, capacities)
    ) or any(_pool_fits_resources(placement, pool) for pool in allowed_pools)
    if required_caps and any_fits_resources:
        raise CoordinatorError(
            "no single allowed runtime satisfies both the requested resources and "
            f"capabilities ({', '.join(required_caps)})"
        )

    if local_allowed and not allowed_pools:
        for name, units in placement.items():
            if name not in capacities:
                raise CoordinatorError(
                    f"resource {name!r} has no configured machine capacity"
                )
            if units > capacities[name]:
                raise CoordinatorError(
                    f"resource {name!r} requests {selected[name]}, above capacity {capacities[name]}"
                )
    for name, units in placement.items():
        fits_local = local_allowed and _local_fits_resources({name: units}, capacities)
        if not fits_local and not any(
            _pool_fits_resources({name: units}, pool)
            for pool in allowed_pools
        ):
            raise CoordinatorError(
                f"resource {name!r} requests {selected[name]}, above capacity of every selected runtime"
            )
    raise CoordinatorError(
        "no single allowed runtime or execution shape has capacity for the requested resources "
        f"({', '.join(f'{k}={v}' for k, v in sorted(selected.items()))})"
    )


def _owner_capability_names(
    value: Any,
    *,
    implied_userns: bool = False,
) -> list[str]:
    if value is None:
        names: set[str] = set()
    elif isinstance(value, list) and all(
        isinstance(item, str) and _RESOURCE_NAME.fullmatch(item) is not None
        for item in value
    ):
        names = set(value)
    else:
        raise ValueError("runtime capabilities must be valid names")
    if implied_userns:
        names.add(USERNS_CAPABILITY)
    if USERNS_CAPABILITY in names:
        names.add(BWRAP_CAPABILITY)
    return sorted(names)


def _owner_local_runtime(raw: str | None) -> dict[str, Any]:
    """Read the host runtime capabilities a live owner published."""
    if raw is None:
        return {"privileged": False, "capabilities": []}
    parsed = json.loads(raw)
    if not isinstance(parsed, dict) or parsed.get("privileged", False) is not False:
        raise ValueError("local runtime metadata is invalid")
    return {
        "privileged": False,
        "capabilities": _owner_capability_names(parsed.get("capabilities")),
    }


def _owner_overflow_pools(raw: str | None) -> list[dict[str, Any]]:
    """Read the overflow pools a live owner published; an older owner publishes none."""
    if raw is None:
        return []
    pools = json.loads(raw)
    if not isinstance(pools, list):
        raise ValueError("overflow pools must be a list")
    selected = []
    for pool in pools:
        if (
            not isinstance(pool, dict)
            or not isinstance(pool.get("name"), str)
            or pool["name"] == LOCAL_RUNTIME
        ):
            raise ValueError("overflow pool is invalid")
        privileged = pool.get("privileged", False)
        if not isinstance(privileged, bool):
            raise ValueError("overflow pool privileged flag must be boolean")
        raw_shapes = pool.get("shapes")
        parsed_shapes: list[dict[str, Any]] | None = None
        if raw_shapes is not None:
            if not isinstance(raw_shapes, list) or not raw_shapes:
                raise ValueError("overflow pool shapes must be a non-empty list")
            parsed_shapes = []
            for shape in raw_shapes:
                if (
                    not isinstance(shape, dict)
                    or not isinstance(shape.get("name"), str)
                    or _RESOURCE_NAME.fullmatch(shape["name"]) is None
                ):
                    raise ValueError("overflow pool shape is invalid")
                raw_consume = shape.get("consume")
                consume: str | dict[str, int]
                if raw_consume == "pass-through":
                    consume = "pass-through"
                else:
                    consume = _positive_mapping(
                        raw_consume,
                        subject="overflow pool shape consume",
                        include_job=False,
                    )
                parsed_shapes.append(
                    {
                        "name": shape["name"],
                        "supply": _positive_mapping(
                            shape.get("supply"),
                            subject="overflow pool shape supply",
                            include_job=False,
                        ),
                        "consume": consume,
                        "cost": float(shape["cost"]),
                        "capabilities": _owner_capability_names(
                            shape.get("capabilities")
                        ),
                    }
                )
        entry: dict[str, Any] = {
            **pool,
            "capacities": _positive_mapping(
                pool.get("capacities"),
                subject="overflow pool capacity",
                include_job=False,
            ),
            "privileged": privileged,
            "capabilities": _owner_capability_names(
                pool.get("capabilities"),
                implied_userns=privileged,
            ),
        }
        if parsed_shapes is not None:
            entry["shapes"] = parsed_shapes
        selected.append(entry)
    return selected


def _placement_environment(
    environment: Mapping[str, str],
    *,
    overflow: bool | None,
    checkout: Path,
    owner: Mapping[str, Any],
    require_capabilities: Sequence[str],
    runtimes: Sequence[str],
) -> tuple[dict[str, str], bool]:
    """Validate runtime selectors and encode overflow + placement constraints.

    The encoded constraints include the variables only a run admitted on this machine
    receives, which the broker leaves out of a placed run's environment.
    """
    for reserved in (CAPABILITIES_ENV, RUNTIMES_ENV, LOCAL_ENVIRONMENT_ENV):
        if reserved in environment:
            raise CoordinatorError(f"gate environment uses the reserved {reserved} name")
    known_runtimes = {
        LOCAL_RUNTIME,
        *(pool["name"] for pool in owner.get("overflow_pools", ())),
    }
    for name in runtimes:
        if name not in known_runtimes:
            raise CoordinatorError(f"unknown runtime {name!r}")
    overflow_only = bool(runtimes) and LOCAL_RUNTIME not in runtimes
    if overflow is False and overflow_only:
        raise CoordinatorError(
            "selecting only overflow runtimes conflicts with --no-overflow"
        )
    requested_overflow = True if (overflow is None and overflow_only) else overflow
    selected, effective_overflow = _overflow_environment(
        environment,
        requested_overflow,
        checkout,
    )
    if require_capabilities:
        selected[CAPABILITIES_ENV] = json.dumps(
            list(require_capabilities),
            separators=(",", ":"),
        )
    if runtimes:
        selected[RUNTIMES_ENV] = json.dumps(
            list(runtimes),
            separators=(",", ":"),
        )
    local = _local_environment(owner, environment)
    if local:
        selected[LOCAL_ENVIRONMENT_ENV] = json.dumps(
            local,
            separators=(",", ":"),
            sort_keys=True,
        )
    return selected, effective_overflow


def _local_environment(
    owner: Mapping[str, Any],
    environment: Mapping[str, str],
) -> dict[str, str]:
    """Return the variables only a run admitted on this machine may receive.

    A configured pool's adapter may name such variables, such as a workstation credential
    that must never travel with a job to another machine.  The broker adds them to a local
    worker's environment wherever the submitter left the name unset, and never gives them
    to a placed run's executor.  Without overflow pools there are none.
    """
    executors = [pool.get("executor") or () for pool in owner.get("overflow_pools", ())]
    if not executors:
        return {}
    from .overflow_gcp_key import local_job_environment

    return local_job_environment(executors, environment)


def _overflow_environment(
    environment: Mapping[str, str],
    overflow: bool | None,
    checkout: Path,
) -> tuple[dict[str, str], bool]:
    """Select overflow eligibility and validate the repository opt-in when needed."""
    if overflow is not None and not isinstance(overflow, bool):
        raise CoordinatorError("overflow must be boolean or None")
    selected = dict(environment)
    if OVERFLOW_ENV in selected:
        raise CoordinatorError(f"gate environment uses the reserved {OVERFLOW_ENV} name")
    if overflow is False:
        return selected, False
    try:
        root = repository_root(checkout)
        if overflow is None and not os.path.lexists(root / REPOSITORY_CONFIG):
            return selected, False
        load_repository_config(root)
    except ExecutorError as exc:
        raise CoordinatorError(
            f"overflow needs a valid {REPOSITORY_CONFIG} in the checkout: {exc}"
        ) from exc
    selected[OVERFLOW_ENV] = "1"
    return selected, True
_CANCELLED_QUEUE_FIELDS = {"cancelled_queued_ids", "cancelled_queued_count"}


def _validated_maintenance_receipt(
    value: Any, *, cancel_queued: bool = False
) -> dict[str, Any]:
    expected = {
        "state",
        "drain_id",
        "reason",
        "started_at",
        "protocol",
        "live",
        "broker_pid",
    }
    if not isinstance(value, dict) or set(value) not in (expected, expected | _CANCELLED_QUEUE_FIELDS):
        raise CoordinatorError("coordinator returned an invalid maintenance receipt")
    if _CANCELLED_QUEUE_FIELDS <= value.keys():
        ids = value["cancelled_queued_ids"]
        count = value["cancelled_queued_count"]
        if (
            not isinstance(ids, list)
            or any(
                not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,256}", run_id)
                for run_id in ids
            )
            or type(count) is not int
            or count != len(ids)
            or count != len(set(ids))
        ):
            raise CoordinatorError("coordinator returned an invalid queued cancellation receipt")
    elif cancel_queued:
        raise CoordinatorError(
            "the selected broker did not confirm --cancel-queued; verify the drain status "
            "before retrying",
            code="broker-cancel-queued-unsupported",
        )
    if value["state"] not in MAINTENANCE_STATES:
        raise CoordinatorError("coordinator returned an invalid maintenance state")
    id_pattern = r"recovery-[0-9a-f]{12}" if value["state"] == "recovering" else _DRAIN_ID
    if not isinstance(value["drain_id"], str) or not re.fullmatch(id_pattern, value["drain_id"]):
        raise CoordinatorError("coordinator returned an invalid maintenance drain ID")
    reason = value["reason"]
    if (
        not isinstance(reason, str)
        or not reason
        or len(reason) > MAX_MAINTENANCE_REASON
        or "\0" in reason
    ):
        raise CoordinatorError("coordinator returned an invalid maintenance reason")
    started_at = value["started_at"]
    try:
        if (
            not isinstance(started_at, str)
            or not _MAINTENANCE_TIME.fullmatch(started_at)
        ):
            raise ValueError
        parsed_start = datetime.fromisoformat(started_at)
        if parsed_start.utcoffset() != timezone.utc.utcoffset(None):
            raise ValueError
    except ValueError as exc:
        raise CoordinatorError(
            "coordinator returned an invalid maintenance start time"
        ) from exc
    if value["protocol"] != NATIVE_PROTOCOL:
        raise CoordinatorError("coordinator returned an invalid maintenance protocol")
    if (
        not isinstance(value["live"], int)
        or isinstance(value["live"], bool)
        or value["live"] < 0
    ):
        raise CoordinatorError("coordinator returned an invalid maintenance live count")
    broker_pid = value["broker_pid"]
    if broker_pid is not None and (
        not isinstance(broker_pid, int)
        or isinstance(broker_pid, bool)
        or broker_pid <= 0
    ):
        raise CoordinatorError("coordinator returned an invalid maintenance broker PID")
    return value


def _validate_local_image_scratch(
    selected: Mapping[str, int],
    bindings: Mapping[str, Mapping[str, Any]],
) -> None:
    """Refuse a local-image submission that claims no bounded scratch for /tmp."""
    for name in selected:
        entry = bindings.get(name)
        if not isinstance(entry, Mapping):
            continue
        if entry.get("mode", "admission-only") == "admission-only":
            continue
        if entry.get("kind") == "tmpfs" or entry.get("backend") == "project-quota":
            return
    tmpfs_names = sorted(
        name
        for name, entry in bindings.items()
        if isinstance(entry, Mapping)
        and entry.get("mode", "admission-only") != "admission-only"
        and entry.get("kind") == "tmpfs"
    )
    inode_names = sorted(
        name
        for name, entry in bindings.items()
        if isinstance(entry, Mapping)
        and entry.get("mode", "admission-only") != "admission-only"
        and entry.get("kind") == "inodes"
    )
    memory_names = sorted(
        name
        for name, entry in bindings.items()
        if isinstance(entry, Mapping)
        and entry.get("mode", "admission-only") == "required"
        and entry.get("kind") == "memory"
    )
    quota_names = sorted(
        name
        for name, entry in bindings.items()
        if isinstance(entry, Mapping)
        and entry.get("mode", "admission-only") != "admission-only"
        and entry.get("backend") == "project-quota"
    )
    suggestions: list[str] = []
    if tmpfs_names:
        parts = [f"--resource {tmpfs_names[0]}=<bytes>"]
        if inode_names:
            parts.append(f"--resource {inode_names[0]}=<count>")
        if memory_names:
            parts.append(f"--resource {memory_names[0]}=<bytes>")
        suggestions.append(" ".join(parts))
    for name in quota_names:
        suggestions.append(f"--resource {name}=<bytes>")
    if suggestions:
        hint = " or ".join(suggestions)
        raise CoordinatorError(
            f"--local-image requires a bounded scratch claim for /tmp; pass {hint}",
            code="local-image-scratch-required",
        )
    raise CoordinatorError(
        "--local-image requires a bounded scratch claim for /tmp "
        "(a tmpfs or project-quota binding), which this broker does not configure",
        code="local-image-scratch-required",
    )


def _validate_max_runtime(value: object) -> None:
    if value is not None and not valid_max_runtime(value):
        raise CoordinatorError(
            f"max_runtime must be whole seconds from 1 to {LONGEST_RUNTIME}, not {value!r}"
        )


def _validate_command(command: Any) -> list[str]:
    if not isinstance(command, (list, tuple)) or not command:
        raise CoordinatorError("gate command must be a non-empty list")
    if not isinstance(command[0], str) or not command[0] or "\0" in command[0]:
        raise CoordinatorError("gate command executable must be a non-empty NUL-free string")
    if not all(isinstance(value, str) and "\0" not in value for value in command[1:]):
        raise CoordinatorError(
            "every gate command argument must be a NUL-free string"
        )
    return list(command)


@dataclass
class ChildCpuLease:
    """One granted share of an admitted run's finite CPU worker-token budget."""

    lease_id: str
    run_id: str
    requested: int
    minimum: int
    granted: int
    _client: "CoordinatorClient" = field(repr=False)
    _released: bool = field(default=False, init=False, repr=False)

    @property
    def full(self) -> bool:
        return self.granted == self.requested

    def release(self) -> None:
        if self._released:
            return
        self._client.release_child_cpu_lease(self.lease_id)
        self._released = True

    def __enter__(self) -> "ChildCpuLease":
        return self

    def __exit__(self, _exc_type, _exc, _traceback) -> None:
        self.release()


@dataclass(frozen=True)
class _PreparedSubmission:
    """Caller-side facts a submission settles before any broker may be started."""

    identity: RepositoryIdentity
    branch: str
    head_sha: str | None
    caller_pid: int
    environment: dict[str, str]

    def exact_head(self) -> str:
        if self.head_sha is None:
            raise CoordinatorError("this submission requires an exact clean head")
        return self.head_sha


class CoordinatorClient:
    """Strict synchronous client over the user-only durable spool.

    SQLite is the inbox rather than a network protocol: restricted Codex sessions refuse
    even local Unix-socket ``bind(2)``.  The ownership flock proves one live broker is
    supervising the rows, while SQLite gives simultaneous terminals atomic submissions and
    coherent snapshots.
    """

    def __init__(
        self,
        *,
        state_dir: str | os.PathLike[str] | None = None,
        checkout: str | os.PathLike[str] | None = None,
        autostart: bool = True,
        connect_timeout: float = 5.0,
        host_maintenance: bool = False,
    ):
        if connect_timeout <= 0:
            raise ValueError("connect_timeout must be positive")
        self.paths = queue_paths(state_dir=state_dir, checkout=checkout)
        self.autostart = autostart
        self.host_maintenance = host_maintenance
        self.connect_timeout = connect_timeout
        self._native_command_instance: NativeBrokerCommand | None = None
        self._native_callback_command_instance: NativeBrokerCommand | None = None
        # Whether the selected broker offers the blocking ``wait``; one released before it
        # refuses the command once, and the client then polls ``status`` instead.
        self._broker_waits = True
        self._poll_intervals: dict[str, float] = {}


    def _native_command(self, *, timeout: float | None = None) -> NativeBrokerCommand:
        if self._native_command_instance is None:
            config = broker_config(self.paths.state_dir)
            select = (
                NativeBrokerCommand.select_for_host_maintenance
                if self.host_maintenance
                else NativeBrokerCommand.select
            )
            try:
                self._native_command_instance = select(
                    config.native_broker, **({"timeout": timeout} if timeout is not None else {}),
                )
            except NativeClientError as exc:
                raise CoordinatorError(str(exc), code=exc.code) from exc
        return self._native_command_instance

    def _native_callback_command(self) -> NativeBrokerCommand:
        if self._native_callback_command_instance is None:
            config = broker_config(self.paths.state_dir)
            try:
                self._native_callback_command_instance = (
                    NativeBrokerCommand.select(config.native_broker)
                    if config.native_broker.allow_development
                    else NativeBrokerCommand.select_for_admitted_callback(
                        config.native_broker
                    )
                )
            except NativeClientError as exc:
                raise CoordinatorError(str(exc), code=exc.code) from exc
        return self._native_callback_command_instance

    def _validate_native_owner(
        self,
        owner: Mapping[str, Any],
        *,
        admitted_callback: bool = False,
    ) -> None:
        selected = (
            self._native_callback_command() if admitted_callback else self._native_command()
        ).identity
        if owner.get("implementation") != NATIVE_IMPLEMENTATION:
            raise CoordinatorError(
                "live protocol-5 owner is not the native Rust broker"
            )
        legacy_maintenance = self.host_maintenance and "phase" not in owner
        if owner.get("phase") not in {"starting", "serving"} and not legacy_maintenance:
            raise CoordinatorError(
                "native broker lacks current startup ownership metadata; drain it with "
                "its matching client before upgrading",
                code="broker-owner-record-unsupported",
            )
        mismatches = [
            name
            for name, expected in (
                ("version", selected.version),
                ("build", selected.build),
            )
            if owner.get(name) != expected
        ]
        if mismatches:
            raise CoordinatorError(
                "live native broker does not match the selected executable: "
                + ", ".join(mismatches)
                + "; wait for the current owner to stop or restore its exact binary",
                code="broker-owner-mismatch",
            )
        if owner.get("phase") == "starting":
            raise CoordinatorError(
                f"native broker {selected.version} ({selected.build}) is starting; "
                "phase=starting; retry shortly",
                code="broker-starting",
            )

    def _inspect_ready(self, *, admitted_callback: bool = False) -> dict[str, Any]:
        spool = self._inspect(admitted_callback=admitted_callback)
        owner = spool.get("owner")
        if owner is not None:
            self._validate_native_owner(owner, admitted_callback=admitted_callback)
        return spool

    @staticmethod
    def _public_owner(owner: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "protocol": owner["protocol"],
            "broker_pid": owner["pid"],
            "capacities": owner["capacities"],
            "local_runtime": owner.get(
                "local_runtime",
                {"privileged": False, "capabilities": []},
            ),
            "local_image": bool(owner.get("local_image", False)),
            "local_image_enter": bool(
                owner.get(
                    "local_image_enter",
                    USERNS_CAPABILITY
                    in owner.get("local_runtime", {}).get("capabilities", ()),
                )
            ),
            "local_image_capabilities": list(owner.get("local_image_capabilities", ())),
            "host_preflight": bool(owner.get("host_preflight", False)),
            "overflow_pools": owner.get("overflow_pools", []),
            "resource_bindings": owner["resource_bindings"],
            "resource_capabilities": owner["resource_capabilities"],
        }

    def _native_invoke(self, command: str, arguments: Sequence[str] = (), *, timeout: float | None = None) -> Any:
        try:
            deadline = None if timeout is None else time.monotonic() + timeout
            selected = self._native_command(**({"timeout": timeout} if timeout is not None else {}))
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                raise CoordinatorError("native broker probe deadline expired", code="broker-probe-timeout")
            return selected.invoke(
                command,
                state_dir=self.paths.state_dir,
                arguments=arguments,
                **({"timeout": remaining} if remaining is not None else {}),
            )
        except NativeClientError as exc:
            raise CoordinatorError(str(exc), code=exc.code) from exc

    def _native_callback_invoke(
        self,
        command: str,
        arguments: Sequence[str] = (),
    ) -> Any:
        try:
            return self._native_callback_command().invoke(
                command,
                state_dir=self.paths.state_dir,
                arguments=arguments,
            )
        except NativeClientError as exc:
            raise CoordinatorError(str(exc), code=exc.code) from exc

    def _admitted_callback_run_id(self) -> str:
        run_id = os.environ.get(RUN_ID_ENV)
        if not run_id:
            raise CoordinatorError(
                "callbacks are available only inside an admitted AGCoord run"
            )
        state_marker = os.environ.get(STATE_DIR_ENV)
        if not state_marker or _absolute(state_marker) != self.paths.state_dir:
            raise CoordinatorError(
                "callback state does not match the admitted AGCoord context"
            )
        return run_id

    def _assert_admitted_callback(self, run_id: str) -> None:
        if self._admitted_callback_run_id() != run_id:
            raise CoordinatorError(
                "callback run does not match the admitted AGCoord context"
            )

    def _inspect(self, *, admitted_callback: bool = False, timeout: float | None = None) -> dict[str, Any]:
        """Ask the broker what it owns: the generation, the live owner, and any drain.

        The spool belongs to the broker. A client that read it directly would need a second
        implementation of what its bytes mean, and could only invent refusals of its own for
        contention or a generation this release does not own.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        def inspect_with(arguments: tuple[str, ...]) -> Any:
            if admitted_callback:
                return self._native_callback_invoke("inspect", arguments)
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                raise CoordinatorError("native broker probe deadline expired", code="broker-probe-timeout")
            return self._native_invoke(
                "inspect", arguments, **({"timeout": remaining} if remaining is not None else {}),
            )
        try:
            try:
                result = inspect_with(("--include-starting",))
            except CoordinatorError as exc:
                if exc.code != "broker-command-invalid" or not self.host_maintenance:
                    raise
                # Only the outgoing host-maintenance boundary may inspect a legacy owner.
                result = inspect_with(())
        except CoordinatorError as exc:
            if exc.code == "broker-protocol-unsupported":
                raise _pre_native_spool_refusal(exc) from exc
            if exc.code == "broker-command-invalid" and not self.host_maintenance:
                raise CoordinatorError(
                    "native broker lacks current startup ownership inspection; drain it "
                    "with its matching client before upgrading",
                    code="broker-owner-record-unsupported",
                ) from exc
            raise
        if (
            not isinstance(result, dict)
            or result.get("protocol") != NATIVE_PROTOCOL
            or not isinstance(result.get("owner", None), (dict, type(None)))
            or not isinstance(result.get("maintenance", None), (dict, type(None)))
        ):
            raise CoordinatorError("native broker returned an invalid spool inspection")
        return result

    def _maintenance_invoke(self, command: str, arguments: Sequence[str] = ()) -> Any:
        """Run one maintenance command, tolerating pre-0.10 outgoing brokers without ``inspect``."""
        try:
            self._inspect()
        except CoordinatorError as exc:
            if not (self.host_maintenance and exc.code == "broker-command-invalid"):
                raise
        try:
            return self._native_invoke(command, arguments)
        except CoordinatorError as exc:
            if exc.code == "broker-protocol-unsupported":
                raise _pre_native_spool_refusal(exc) from exc
            raise

    def _maintenance_if_active(self) -> dict[str, Any] | None:
        try:
            spool = self._inspect()
        except CoordinatorError as exc:
            if exc.code == "broker-state-missing":
                return None
            if self.host_maintenance and exc.code == "broker-command-invalid":
                try:
                    return self.drain_status()
                except CoordinatorError as status_exc:
                    if status_exc.code in {"broker-not-draining", "broker-state-missing"}:
                        return None
                    raise
            raise
        maintenance = spool.get("maintenance")
        if maintenance is None:
            return None
        return _validated_maintenance_receipt(maintenance)

    def _recover_native_drain(
        self,
        maintenance: dict[str, Any],
    ) -> dict[str, Any]:
        """Start only the owner needed to finish already accepted native work."""
        if (
            self.autostart
            and maintenance["protocol"] == NATIVE_PROTOCOL
            and maintenance["state"] == "draining"
            and maintenance["live"] > 0
            and maintenance["broker_pid"] is None
        ):
            self._start_broker()
            refreshed = self._maintenance_if_active()
            if refreshed is None:
                raise CoordinatorError(
                    "coordinator drain disappeared during native recovery"
                )
            return refreshed
        return maintenance

    def _ensure_readable_spool(self, *, deadline: float | None = None) -> bool:
        """Verify a live owner or readable maintenance spool in a single inspect call.

        Returns whether a broker owns the spool afterwards.
        """
        if deadline is None:
            deadline = time.monotonic() + self.connect_timeout
        last_metadata_error: CoordinatorError | None = None
        owner: dict[str, Any] | None = None
        maintenance: dict[str, Any] | None = None
        while True:
            try:
                spool = self._inspect_ready()
            except CoordinatorError as exc:
                if exc.code == "broker-state-missing":
                    spool = {"owner": None, "maintenance": None}
                elif not _spool_starting(exc):
                    raise
                else:
                    last_metadata_error = exc
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.01)
                    continue
            owner = spool.get("owner")
            raw_maintenance = spool.get("maintenance")
            maintenance = (
                None
                if raw_maintenance is None
                else _validated_maintenance_receipt(raw_maintenance)
            )
            break
        if owner is not None:
            return True
        if maintenance is not None:
            return self._recover_native_drain(maintenance)["broker_pid"] is not None
        if not self.autostart:
            if last_metadata_error is not None:
                raise CoordinatorError(str(last_metadata_error))
            raise CoordinatorError(
                f"no gate broker owns {self.paths.state_dir}"
            )
        self._start_broker()
        self.ping()
        return True

    def _read_from_readable_spool(
        self,
        operation: Callable[[], dict[str, Any]],
    ) -> dict[str, Any]:
        """Run one read-only broker command, riding out an owner replacement mid-read."""
        deadline = time.monotonic() + self.connect_timeout
        while True:
            self._ensure_readable_spool(deadline=deadline)
            try:
                return operation()
            except CoordinatorError as exc:
                retryable = _spool_starting(exc) or (
                    self.autostart and exc.code == "broker-not-running"
                )
                if not retryable or time.monotonic() >= deadline:
                    raise
                time.sleep(0.01)

    def _ensure_broker(
        self,
        *,
        for_submission: bool = False,
        admitted_callback: bool = False,
        allow_autostart: bool = True,
    ) -> dict[str, Any]:
        deadline = time.monotonic() + self.connect_timeout
        last_metadata_error: CoordinatorError | None = None
        owner: dict[str, Any] | None = None
        maintenance: dict[str, Any] | None = None
        while True:
            try:
                spool = self._inspect_ready(admitted_callback=admitted_callback)
            except CoordinatorError as exc:
                # A state directory holds no spool until its first broker creates one, so
                # an absent spool is the ordinary state autostart exists to resolve rather
                # than a refusal; it simply owns nothing and drains nothing.
                if exc.code == "broker-state-missing":
                    spool = {"owner": None, "maintenance": None}
                # Ownership becomes visible a few instructions before the owner finishes
                # publishing itself, and a starting broker creates its spool before its
                # schema transaction commits. Concurrent first clients wait through only
                # those bounded intervals; anything else still fails closed.
                elif not _spool_starting(exc):
                    raise
                else:
                    last_metadata_error = exc
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.01)
                    continue
            owner = spool.get("owner")
            raw_maintenance = spool.get("maintenance")
            maintenance = (
                None
                if raw_maintenance is None
                else _validated_maintenance_receipt(raw_maintenance)
            )
            if owner is not None:
                break
            if admitted_callback:
                if time.monotonic() < deadline:
                    time.sleep(0.01)
                    continue
                break
            break
        if owner is not None:
            if for_submission and maintenance is not None:
                raise CoordinatorError(
                    f"coordinator is {maintenance['state']} as "
                    f"{maintenance['drain_id']}; new submissions are refused "
                    "until resume",
                    code="broker-draining",
                )
            return self._public_owner(owner)
        if maintenance is not None:
            if (
                maintenance["protocol"] == NATIVE_PROTOCOL
                and maintenance["state"] == "draining"
                and maintenance["live"] > 0
                and self.autostart
                and allow_autostart
            ):
                self._start_broker()
                return self.ping()
            raise CoordinatorError(
                f"coordinator is {maintenance['state']} as "
                f"{maintenance['drain_id']}; new submissions are refused until resume",
                code="broker-draining",
            )
        if admitted_callback:
            raise CoordinatorError(
                f"no gate broker owns {self.paths.state_dir} for the admitted callback"
            )
        if not self.autostart or not allow_autostart:
            if last_metadata_error is not None:
                raise CoordinatorError(str(last_metadata_error))
            raise CoordinatorError(
                f"no gate broker owns {self.paths.state_dir}"
            )
        self._start_broker()
        return self.ping()

    def submit(
        self,
        command: Sequence[str],
        *,
        checkout: str,
        label: str,
        kind: str = "check",
        resources: Mapping[str, int] | None = None,
        agent: str | None = None,
        repository: str | None = None,
        branch: str | None = None,
        head_sha: str | None = None,
        caller_pid: int | None = None,
        environment: Mapping[str, str] | None = None,
        overflow: bool | None = None,
        require_capabilities: Sequence[str] | None = None,
        runtimes: Sequence[str] | None = None,
        learned_claims: bool = True,
        preempt: bool = True,
        gate_environment: Sequence[str] | None = None,
        local_image: bool = False,
        local_image_environment: Sequence[str] | None = None,
        max_runtime: int | None = None,
    ) -> str:
        """Submit a check or a full gate and return its run ID.

        ``learned_claims=False`` uses the submitted memory and tmpfs claims exactly.

        ``preempt=False`` opts a check out of preemption: the broker then never stops it
        to let an older starving row start. A full gate is never preempted either way.

        ``gate_environment`` names the only variables of ``environment`` that a full gate
        run on this machine receives; ``None`` gives it the whole environment (for a
        local-image full gate, ``PATH`` and ``HOME`` always come from the image, and
        ``None`` passes no submitter variables).

        ``local_image=True`` runs the job inside the repository's unpacked toolchain image
        declared in ``.agcoord/overflow.json`` when placed on this machine.

        ``local_image_environment`` names the only submitter variables a local-image check
        receives (``PATH``, ``HOME``, and ``AGCOORD_*`` still come from the image/sandbox).

        ``max_runtime`` is how many whole seconds the job may run on this machine before the
        broker stops it as ``runtime-exceeded``; ``None`` takes the host's default. A job
        placed in an overflow pool follows the pool's own limit instead.
        """
        selected_command = _validate_command(command)
        _validate_max_runtime(max_runtime)
        selected_gate_environment = validate_gate_environment(gate_environment)
        if selected_gate_environment is not None and kind != "full":
            raise CoordinatorError("only a full or land gate takes a gate environment")
        selected_local_image_environment = validate_gate_environment(local_image_environment)
        if not isinstance(preempt, bool):
            raise CoordinatorError("preempt must be boolean")
        if not isinstance(local_image, bool):
            raise CoordinatorError("local_image must be boolean")
        if selected_local_image_environment is not None and (kind != "check" or not local_image):
            raise CoordinatorError(
                "local_image_environment is only supported for local-image check submissions"
            )
        if kind not in RUN_KINDS:
            raise CoordinatorError(
                "kind must be exactly 'check', 'full', 'merge', or 'land'"
            )
        if kind in {"merge", "land"}:
            raise CoordinatorError(f"{kind} can only be submitted through submit_{kind}")
        if not isinstance(label, str) or not label.strip():
            raise CoordinatorError("label must be a non-empty string")
        selected_capabilities = parse_name_selectors(
            require_capabilities,
            subject="capability",
        )
        selected_runtimes = parse_name_selectors(
            runtimes,
            subject="runtime",
            allow_empty=False,
        )
        if overflow is False and selected_runtimes and LOCAL_RUNTIME not in selected_runtimes:
            raise CoordinatorError(
                "selecting only overflow runtimes conflicts with --no-overflow"
            )
        if local_image and selected_runtimes and LOCAL_RUNTIME not in selected_runtimes:
            raise CoordinatorError(
                "--local-image applies to local placement and conflicts with selecting only overflow runtimes",
                code="local-image-placement-conflict",
            )
        prepared = self._prepare_submission(
            checkout=checkout,
            repository=repository,
            branch=branch,
            head_sha=head_sha,
            caller_pid=caller_pid,
            environment=environment,
            exact_head=kind == "full",
        )
        if local_image:
            try:
                root = repository_root(prepared.identity.checkout)
                load_repository_config(root)
            except ExecutorError as exc:
                raise CoordinatorError(
                    f"--local-image needs a valid {REPOSITORY_CONFIG} in the checkout: {exc}",
                    code="image-declaration-invalid",
                ) from exc
        owner = self._ensure_broker(for_submission=True)
        return self._native_submit(
            selected_command,
            kind=kind,
            label=label.strip(),
            resources=resources,
            agent=agent,
            prepared=prepared,
            owner=owner,
            overflow=overflow,
            require_capabilities=selected_capabilities,
            runtimes=selected_runtimes,
            learned_claims=learned_claims,
            preempt=preempt,
            gate_environment=selected_gate_environment,
            local_image=local_image,
            local_image_environment=selected_local_image_environment,
            max_runtime=max_runtime,
        )

    def _prepare_submission(
        self,
        *,
        checkout: str,
        repository: str | None,
        branch: str | None,
        head_sha: str | None,
        caller_pid: int | None,
        environment: Mapping[str, str] | None,
        exact_head: bool,
    ) -> _PreparedSubmission:
        """Decide every shared caller-side refusal before selection or autostart.

        Repository discovery, the exact clean head, the caller PID, and the nesting
        rule are properties of the caller, not of the target spool, so they are settled
        here and only the owner's capacities remain to be checked once a broker exists.
        The relative order of these refusals is unchanged.
        """
        identity = discover_repository(checkout, repository=repository)
        selected_branch = (
            branch.strip()
            if isinstance(branch, str)
            else _git_branch(identity.checkout)
        )
        if not selected_branch:
            raise CoordinatorError("branch must be a non-empty string")
        selected_head = _validate_head_sha(head_sha, required=False)
        if exact_head:
            selected_head = selected_head or _git_head(identity.checkout)
            _assert_clean_head(identity.checkout, selected_head)
        selected_pid = os.getpid() if caller_pid is None else caller_pid
        if (
            not isinstance(selected_pid, int)
            or isinstance(selected_pid, bool)
            or selected_pid <= 0
        ):
            raise CoordinatorError("caller_pid must be a positive integer")
        return _PreparedSubmission(
            identity=identity,
            branch=selected_branch,
            head_sha=selected_head,
            caller_pid=selected_pid,
            environment=_validate_environment(environment),
        )

    def _native_submit(
        self,
        command: Sequence[str],
        *,
        kind: str,
        label: str,
        resources: Mapping[str, int] | None,
        agent: str | None,
        prepared: _PreparedSubmission,
        owner: Mapping[str, Any],
        overflow: bool | None = None,
        require_capabilities: Sequence[str] = (),
        runtimes: Sequence[str] = (),
        learned_claims: bool = True,
        preempt: bool = True,
        gate_environment: tuple[str, ...] | None = None,
        local_image: bool = False,
        local_image_environment: tuple[str, ...] | None = None,
        max_runtime: int | None = None,
    ) -> str:
        if local_image and not owner.get("local_image", False):
            raise CoordinatorError(
                "the running broker does not support --local-image; upgrade the broker first",
                code="broker-local-image-unsupported",
            )
        has_local_image_enter = bool(
            owner.get(
                "local_image_enter",
                USERNS_CAPABILITY
                in owner.get("local_runtime", {}).get("capabilities", ()),
            )
        )
        if local_image and not has_local_image_enter:
            raise CoordinatorError(
                "--local-image requires unprivileged user namespaces (capability 'userns'), "
                "which this broker does not advertise",
                code="local-image-userns-unavailable",
            )
        environment, effective_overflow = _placement_environment(
            prepared.environment,
            overflow=overflow,
            checkout=Path(prepared.identity.checkout),
            owner=owner,
            require_capabilities=require_capabilities,
            runtimes=runtimes,
        )
        _declare_gate_environment(environment, gate_environment)
        _declare_local_image_environment(environment, local_image_environment)
        _declare_claim_learning(environment, learned_claims)
        if NO_PREEMPT_ENV in environment:
            raise CoordinatorError(f"gate environment uses the reserved {NO_PREEMPT_ENV} name")
        if kind == "check" and not preempt:
            environment[NO_PREEMPT_ENV] = "1"
        selected_resources = _validate_resources(
            resources,
            owner["capacities"],
            owner.get("overflow_pools", ()) if effective_overflow else (),
            bindings=owner["resource_bindings"],
            local_capabilities=(
                owner.get("local_image_capabilities", ())
                if local_image
                else owner.get("local_runtime", {}).get("capabilities", ())
            ),
            require_capabilities=require_capabilities,
            runtimes=runtimes,
            defer_memory=learned_claims,
            local_image=local_image,
        )
        if local_image:
            _validate_local_image_scratch(selected_resources, owner["resource_bindings"])
            if "_AGCOORD_LOCAL_IMAGE_PYTHON" in environment:
                raise CoordinatorError(
                    "gate environment uses the reserved _AGCOORD_LOCAL_IMAGE_PYTHON name"
                )
            executable = str(Path(sys.executable).expanduser().absolute())
            if not Path(executable).is_file():
                raise CoordinatorError("local-image executor Python executable is unavailable")
            environment["_AGCOORD_LOCAL_IMAGE_PYTHON"] = executable
        run_id = f"{kind}-{uuid4().hex[:12]}"
        arguments = self._native_submission_arguments(
            run_id=run_id,
            kind=kind,
            label=label,
            identity=prepared.identity,
            branch=prepared.branch,
            head_sha=prepared.head_sha,
            resources=selected_resources,
            agent=_agent_identity(agent),
            caller_pid=prepared.caller_pid,
            environment=environment,
            command=command,
            local_image=local_image,
            max_runtime=max_runtime,
        )
        result = self._native_invoke("submit", arguments)
        if not isinstance(result, dict) or result != {"run_id": run_id}:
            raise CoordinatorError("native broker returned an invalid submission receipt")
        return run_id

    @staticmethod
    def _native_submission_arguments(
        *,
        run_id: str,
        kind: str,
        label: str,
        identity: RepositoryIdentity,
        branch: str,
        head_sha: str | None,
        resources: Mapping[str, int],
        agent: str,
        caller_pid: int,
        environment: Mapping[str, str],
        command: Sequence[str],
        publication: tuple[str, object] | None = None,
        gate_run_id: str | None = None,
        local_image: bool = False,
        max_runtime: int | None = None,
    ) -> list[str]:
        arguments = [
            "--run-id",
            run_id,
            "--kind",
            kind,
            "--label",
            label,
            "--agent",
            agent,
            "--repository-id",
            identity.repository_id,
            "--repository",
            identity.repository,
            "--worktree-id",
            identity.worktree_id,
            "--checkout",
            str(identity.checkout),
            "--branch",
            branch,
            "--caller-pid",
            str(caller_pid),
        ]
        if local_image:
            arguments.append("--local-image")
        if max_runtime is not None:
            arguments.extend(("--max-runtime", str(max_runtime)))
        if head_sha is not None:
            arguments.extend(("--head", head_sha))
        if gate_run_id is not None:
            arguments.extend(("--gate-run-id", gate_run_id))
        if publication is not None:
            adapter, request = publication
            arguments.extend(
                (
                    "--publication-adapter",
                    adapter,
                    "--publication-request-json",
                    json.dumps(request, separators=(",", ":")),
                )
            )
        for name, units in resources.items():
            arguments.extend(("--resource", f"{name}={units}"))
        for name, value in environment.items():
            arguments.extend(("--env", f"{name}={value}"))
        arguments.append("--")
        arguments.extend(command)
        return arguments

    def submit_merge(
        self,
        adapter: str,
        request: object,
        *,
        checkout: str,
        gate_run_id: str | None = None,
        resources: Mapping[str, int] | None = None,
        agent: str | None = None,
        repository: str | None = None,
        branch: str | None = None,
        head_sha: str | None = None,
        caller_pid: int | None = None,
        environment: Mapping[str, str] | None = None,
    ) -> str:
        if adapter != "github":
            raise CoordinatorError(f"unknown publication adapter {adapter!r}")
        if not isinstance(request, int) or isinstance(request, bool) or request <= 0:
            raise CoordinatorError(
                "the GitHub publication request must be a positive PR number"
            )
        if gate_run_id is not None and (
            not isinstance(gate_run_id, str) or not gate_run_id
        ):
            raise CoordinatorError("gate_run_id must be a non-empty string")
        prepared = self._prepare_submission(
            checkout=checkout,
            repository=repository,
            branch=branch,
            head_sha=head_sha,
            caller_pid=caller_pid,
            environment=environment,
            exact_head=True,
        )
        owner = self._ensure_broker(for_submission=True)
        return self._native_submit_merge(
            adapter,
            request,
            gate_run_id=gate_run_id,
            resources=resources,
            agent=agent,
            prepared=prepared,
            owner=owner,
        )

    def _native_submit_merge(
        self,
        adapter: str,
        request: int,
        *,
        gate_run_id: str | None,
        resources: Mapping[str, int] | None,
        agent: str | None,
        prepared: _PreparedSubmission,
        owner: Mapping[str, Any],
    ) -> str:
        executable = str(Path(sys.executable).expanduser().absolute())
        if not Path(executable).is_file():
            raise CoordinatorError(f"merge worker Python does not exist: {executable}")
        run_id = f"merge-{uuid4().hex[:12]}"
        worker = [
            executable,
            "-m",
            "agcoord.github",
            "--run-id",
            run_id,
            "--state-dir",
            str(self.paths.state_dir),
            "--checkout",
            str(prepared.identity.checkout),
            "--branch",
            prepared.branch,
            "--head-sha",
            prepared.exact_head(),
            str(request),
        ]
        arguments = self._native_submission_arguments(
            run_id=run_id,
            kind="merge",
            label=f"merge GitHub PR #{request}",
            identity=prepared.identity,
            branch=prepared.branch,
            head_sha=prepared.exact_head(),
            resources=_validate_resources(
                resources, owner["capacities"], bindings=owner["resource_bindings"]
            ),
            agent=_agent_identity(agent),
            caller_pid=prepared.caller_pid,
            environment=prepared.environment,
            publication=(adapter, request),
            gate_run_id=gate_run_id,
            command=worker,
        )
        result = self._native_invoke("submit", arguments)
        if not isinstance(result, dict) or result != {"run_id": run_id}:
            raise CoordinatorError("native broker returned an invalid merge receipt")
        return run_id

    def submit_land(
        self,
        adapter: str,
        request: object,
        command: Sequence[str],
        *,
        checkout: str,
        label: str,
        resources: Mapping[str, int] | None = None,
        agent: str | None = None,
        repository: str | None = None,
        branch: str | None = None,
        head_sha: str | None = None,
        caller_pid: int | None = None,
        environment: Mapping[str, str] | None = None,
        synchronize_target: bool = True,
        avoid_commits: Sequence[str] = (),
        reuse_full: bool = False,
        deductive_bisect: bool = True,
        overflow: bool | None = None,
        require_capabilities: Sequence[str] | None = None,
        runtimes: Sequence[str] | None = None,
        learned_claims: bool = True,
        gate_environment: Sequence[str] | None = None,
        host_preflight_command: Sequence[str] | None = None,
        local_image: bool = False,
        max_runtime: int | None = None,
    ) -> str:
        selected_command = _validate_command(command)
        selected_host_preflight = (
            _validate_command(host_preflight_command)
            if host_preflight_command is not None
            else None
        )
        _validate_max_runtime(max_runtime)
        selected_gate_environment = validate_gate_environment(gate_environment)
        if adapter != "github":
            raise CoordinatorError(f"unknown publication adapter {adapter!r}")
        if not isinstance(request, int) or isinstance(request, bool) or request <= 0:
            raise CoordinatorError(
                "the GitHub publication request must be a positive PR number"
            )
        if not isinstance(label, str) or not label.strip():
            raise CoordinatorError("label must be a non-empty string")
        if not isinstance(synchronize_target, bool):
            raise CoordinatorError("synchronize_target must be boolean")
        if not isinstance(reuse_full, bool):
            raise CoordinatorError("reuse_full must be boolean")
        if not isinstance(deductive_bisect, bool):
            raise CoordinatorError("deductive_bisect must be boolean")
        if not isinstance(local_image, bool):
            raise CoordinatorError("local_image must be boolean")
        selected_avoid = _validate_avoid_commits(avoid_commits)
        selected_capabilities = parse_name_selectors(
            require_capabilities,
            subject="capability",
        )
        selected_runtimes = parse_name_selectors(
            runtimes,
            subject="runtime",
            allow_empty=False,
        )
        if overflow is False and selected_runtimes and LOCAL_RUNTIME not in selected_runtimes:
            raise CoordinatorError(
                "selecting only overflow runtimes conflicts with --no-overflow"
            )
        if local_image and selected_runtimes and LOCAL_RUNTIME not in selected_runtimes:
            raise CoordinatorError(
                "--local-image applies to local placement and conflicts with selecting only overflow runtimes",
                code="local-image-placement-conflict",
            )
        prepared = self._prepare_submission(
            checkout=checkout,
            repository=repository,
            branch=branch,
            head_sha=head_sha,
            caller_pid=caller_pid,
            environment=environment,
            exact_head=True,
        )
        if local_image:
            try:
                root = repository_root(prepared.identity.checkout)
                load_repository_config(root)
            except ExecutorError as exc:
                raise CoordinatorError(
                    f"--local-image needs a valid {REPOSITORY_CONFIG} in the checkout: {exc}",
                    code="image-declaration-invalid",
                ) from exc
        owner = self._ensure_broker(for_submission=True)
        return self._native_submit_land(
            adapter,
            request,
            selected_command,
            label=label.strip(),
            resources=resources,
            agent=agent,
            prepared=prepared,
            synchronize_target=synchronize_target,
            avoid_commits=selected_avoid,
            reuse_full=reuse_full,
            deductive_bisect=deductive_bisect,
            owner=owner,
            overflow=overflow,
            require_capabilities=selected_capabilities,
            runtimes=selected_runtimes,
            learned_claims=learned_claims,
            gate_environment=selected_gate_environment,
            host_preflight_command=selected_host_preflight,
            local_image=local_image,
            max_runtime=max_runtime,
        )

    def _native_submit_land(
        self,
        adapter: str,
        request: int,
        command: Sequence[str],
        *,
        label: str,
        resources: Mapping[str, int] | None,
        agent: str | None,
        prepared: _PreparedSubmission,
        synchronize_target: bool,
        avoid_commits: Sequence[str],
        reuse_full: bool,
        deductive_bisect: bool = True,
        owner: Mapping[str, Any],
        overflow: bool | None = None,
        require_capabilities: Sequence[str] = (),
        runtimes: Sequence[str] = (),
        learned_claims: bool = True,
        gate_environment: tuple[str, ...] | None = None,
        host_preflight_command: Sequence[str] | None = None,
        local_image: bool = False,
        max_runtime: int | None = None,
    ) -> str:
        if host_preflight_command is not None and not owner.get("host_preflight", False):
            raise CoordinatorError(
                "the running broker does not support host_preflight_command; "
                "upgrade the broker first",
                code="broker-host-preflight-unsupported",
            )
        if local_image and not owner.get("local_image", False):
            raise CoordinatorError(
                "the running broker does not support --local-image; upgrade the broker first",
                code="broker-local-image-unsupported",
            )
        has_local_image_enter = bool(
            owner.get(
                "local_image_enter",
                USERNS_CAPABILITY
                in owner.get("local_runtime", {}).get("capabilities", ()),
            )
        )
        if local_image and not has_local_image_enter:
            raise CoordinatorError(
                "--local-image requires unprivileged user namespaces (capability 'userns'), "
                "which this broker does not advertise",
                code="local-image-userns-unavailable",
            )
        selected_environment, effective_overflow = _placement_environment(
            prepared.environment,
            overflow=overflow,
            checkout=Path(prepared.identity.checkout),
            owner=owner,
            require_capabilities=require_capabilities,
            runtimes=runtimes,
        )
        _declare_gate_environment(selected_environment, gate_environment)
        _declare_claim_learning(selected_environment, learned_claims)
        selected_avoid = _validate_avoid_commits(avoid_commits)
        if LAND_TARGET_SYNC_ENV in selected_environment:
            raise CoordinatorError(
                f"gate environment uses the reserved {LAND_TARGET_SYNC_ENV} name"
            )
        selected_environment[LAND_TARGET_SYNC_ENV] = (
            "1" if synchronize_target else "0"
        )
        if LAND_AVOID_ENV in selected_environment:
            raise CoordinatorError(
                f"gate environment uses the reserved {LAND_AVOID_ENV} name"
            )
        if selected_avoid:
            selected_environment[LAND_AVOID_ENV] = ",".join(selected_avoid)
        if LAND_REUSE_ENV in selected_environment:
            raise CoordinatorError(
                f"gate environment uses the reserved {LAND_REUSE_ENV} name"
            )
        if reuse_full:
            selected_environment[LAND_REUSE_ENV] = "1"
        if LAND_DEDUCTIVE_BISECT_ENV in selected_environment:
            raise CoordinatorError(
                f"gate environment uses the reserved {LAND_DEDUCTIVE_BISECT_ENV} name"
            )
        if not deductive_bisect:
            selected_environment[LAND_DEDUCTIVE_BISECT_ENV] = "0"
        if LAND_HOST_PREFLIGHT_COMMAND_ENV in selected_environment:
            raise CoordinatorError(
                f"gate environment uses the reserved {LAND_HOST_PREFLIGHT_COMMAND_ENV} name"
            )
        if host_preflight_command is not None:
            selected_environment[LAND_HOST_PREFLIGHT_COMMAND_ENV] = json.dumps(
                list(host_preflight_command)
            )
        if "_AGCOORD_LAND_PYTHON" in selected_environment:
            raise CoordinatorError(
                "gate environment uses the reserved _AGCOORD_LAND_PYTHON name"
            )
        executable = str(Path(sys.executable).expanduser().absolute())
        if not Path(executable).is_file():
            raise CoordinatorError(f"land worker Python does not exist: {executable}")
        selected_environment["_AGCOORD_LAND_PYTHON"] = executable
        selected_resources = _validate_resources(
            resources,
            owner["capacities"],
            owner.get("overflow_pools", ()) if effective_overflow else (),
            bindings=owner["resource_bindings"],
            local_capabilities=(
                owner.get("local_image_capabilities", ())
                if local_image
                else owner.get("local_runtime", {}).get("capabilities", ())
            ),
            require_capabilities=require_capabilities,
            runtimes=runtimes,
            defer_memory=learned_claims,
            local_image=local_image,
        )
        if local_image:
            _validate_local_image_scratch(selected_resources, owner["resource_bindings"])
            if "_AGCOORD_LOCAL_IMAGE_PYTHON" in selected_environment:
                raise CoordinatorError(
                    "gate environment uses the reserved _AGCOORD_LOCAL_IMAGE_PYTHON name"
                )
            selected_environment["_AGCOORD_LOCAL_IMAGE_PYTHON"] = executable
        run_id = f"land-{uuid4().hex[:12]}"
        arguments = self._native_submission_arguments(
            run_id=run_id,
            kind="land",
            label=label,
            identity=prepared.identity,
            branch=prepared.branch,
            head_sha=prepared.exact_head(),
            resources=selected_resources,
            agent=_agent_identity(agent),
            caller_pid=prepared.caller_pid,
            environment=selected_environment,
            publication=(adapter, request),
            command=command,
            local_image=local_image,
            max_runtime=max_runtime,
        )
        if adapter == "github":
            from .github import SubmissionRefusal, verify_submission_head

            try:
                verify_submission_head(
                    request,
                    checkout=prepared.identity.checkout,
                    branch=prepared.branch,
                    head_sha=prepared.exact_head(),
                    env=selected_environment,
                )
            except SubmissionRefusal as exc:
                raise CoordinatorError(str(exc), code=exc.code) from exc
        result = self._native_invoke("submit", arguments)
        if not isinstance(result, dict) or result != {"run_id": run_id}:
            raise CoordinatorError("native broker returned an invalid land receipt")
        return run_id

    def snapshot(
        self,
        *,
        repository: str | None = None,
        agent: str | None = None,
        kind: str | None = None,
        pool: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        arguments: list[str] = []
        if repository is not None:
            if not isinstance(repository, str) or not repository.strip():
                raise CoordinatorError("repository filter must be a non-empty string")
            arguments.extend(["--repository", repository.strip()])
        if agent is not None:
            if not isinstance(agent, str) or not agent.strip():
                raise CoordinatorError("agent filter must be a non-empty string")
            arguments.extend(["--agent", agent.strip()])
        if kind is not None:
            if not isinstance(kind, str) or not kind.strip():
                raise CoordinatorError("kind filter must be a non-empty string")
            arguments.extend(["--kind", kind.strip()])
        if pool is not None:
            if not isinstance(pool, str) or not pool.strip():
                raise CoordinatorError("pool filter must be a non-empty string")
            arguments.extend(["--pool", pool.strip()])
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
                raise CoordinatorError("limit must be a positive integer")
            arguments.extend(["--limit", str(limit)])
        def read_snapshot() -> dict[str, Any]:
            result = self._native_invoke("snapshot", arguments)
            if not isinstance(result, dict):
                raise CoordinatorError("native broker returned an invalid snapshot")
            return result

        return self._read_from_readable_spool(read_snapshot)

    def allocation_history(self, *, seconds: int = 300) -> dict[str, Any]:
        """Read broker-recorded allocations, including while no broker is running."""
        if isinstance(seconds, bool) or not isinstance(seconds, int) or not 1 <= seconds <= 900:
            raise CoordinatorError("history seconds must be between 1 and 900")
        result = self._native_invoke("allocation-history", ["--seconds", str(seconds)])
        from .allocation_history import validate_history

        if not validate_history(result):
            raise CoordinatorError("native broker returned invalid allocation history")
        return result

    def status(self, run_id: str) -> dict[str, Any]:
        return self._status(run_id, admitted_callback=False)

    def admitted_run_status(self, run_id: str) -> dict[str, Any]:
        """Read only the exact parent run through the admitted callback boundary."""
        self._assert_admitted_callback(run_id)
        return self._status(run_id, admitted_callback=True)

    def _status(
        self,
        run_id: str,
        *,
        admitted_callback: bool,
    ) -> dict[str, Any]:
        if admitted_callback:
            self._ensure_broker(admitted_callback=True)
            result = self._native_callback_invoke(
                "status",
                ("--run-id", run_id),
            )
            if not isinstance(result, dict) or result.get("run_id") != run_id:
                raise CoordinatorError("native broker returned an invalid run status")
            return result
        return self._read_from_readable_spool(lambda: self._read_status(run_id))

    def _read_status(self, run_id: str) -> dict[str, Any]:
        result = self._native_invoke("status", ("--run-id", run_id))
        if not isinstance(result, dict):
            raise CoordinatorError("native broker returned an invalid run status")
        return result

    def _changed_or_lost(
        self,
        run_id: str,
        seen: Mapping[str, Any],
        log_offset: int | None,
    ) -> dict[str, Any]:
        """With no broker owning the spool, return the run's row only if it moved on.

        A run that finished as its broker left still reports its verdict, and output it printed
        is still read; one that is unchanged has no broker to move it, so the caller's bounded
        retry applies.
        """
        row = self._read_status(run_id)
        if _run_moved_on(row, seen, log_offset):
            return row
        raise BrokerLost(self.paths.state_dir)

    def wait_for_change(
        self,
        run_id: str,
        seen: Mapping[str, Any],
        *,
        log_offset: int | None = None,
    ) -> dict[str, Any]:
        """Block until the run's status or attempt differs from ``seen``; return its row.

        Given ``log_offset``, the log size its caller has read up to, the wait also returns once
        the run's log is larger, so a client streaming a running job waits for new output instead
        of polling for it. The broker compares the log size from its second read on, so a wait
        that returns for output has lasted at least one read interval.

        One broker ``wait`` process holds the wait, reading only this run's row, so waiting
        starts no process per poll and sends the broker no request however long it lasts.
        Each call first reconnects as every command does, starting an unmanaged broker or
        asking systemd for a managed one. When no broker owns the spool, before or during the
        wait, it reads the row once and returns it if it changed or its log grew, so a run that
        finished as its broker left reports its verdict; otherwise it raises ``BrokerLost``, which
        a follower retries within its bounded window like any other unreachable coordinator.
        With a broker that has ``wait``, given ``log_offset`` it first pauses ``WAIT_READ_SECONDS``
        as that wait would, so following a job that prints on a spool no broker owns does not
        read it in a loop.
        Against a broker without ``wait`` this polls ``status`` once, after a delay that doubles
        up to ``WAIT_POLL_MAX_SECONDS`` while neither the run nor its log changes.
        """
        if log_offset is not None and (
            not isinstance(log_offset, int) or isinstance(log_offset, bool) or log_offset < 0
        ):
            raise CoordinatorError("gate log offset must be a non-negative integer")
        if self._broker_waits:
            if not self._ensure_readable_spool():
                # A durable drain or recovery is readable, but nothing will admit the run.
                if log_offset is not None:
                    # No broker holds the wait, and a job left running may still print: read
                    # it no more often than the broker's wait would, so a follower printing
                    # its output does not read the spool as fast as processes start.
                    time.sleep(WAIT_READ_SECONDS)
                return self._changed_or_lost(run_id, seen, log_offset)
            arguments = [
                "--run-id",
                run_id,
                "--status",
                str(seen["status"]),
                "--attempts",
                str(seen["attempts"]),
            ]
            if log_offset is not None:
                arguments.extend(("--log-offset", str(log_offset)))
            started = time.monotonic()
            try:
                result = self._native_command().invoke_blocking(
                    "wait",
                    state_dir=self.paths.state_dir,
                    arguments=arguments,
                )
            except NativeClientError as exc:
                # Only an older broker, which has no `wait` command, answers with the generic
                # command refusal; a broker that has it refuses bad arguments as
                # `broker-wait-invalid`.
                if exc.code != "broker-command-invalid":
                    raise CoordinatorError(str(exc), code=exc.code) from exc
                self._broker_waits = False
            else:
                if not isinstance(result, dict) or result.get("run_id") != run_id:
                    raise CoordinatorError("native broker returned an invalid run status")
                if not _run_moved_on(result, seen, log_offset):
                    # The wait returns a row that has not moved on only when no broker owns
                    # the spool.
                    raise BrokerLost(
                        self.paths.state_dir, waited=time.monotonic() - started
                    )
                return result
        interval = self._poll_intervals.get(run_id, FOLLOW_POLL_SECONDS)
        time.sleep(interval)
        if not self._ensure_readable_spool():
            self._poll_intervals.pop(run_id, None)
            return self._changed_or_lost(run_id, seen, log_offset)
        row = self._read_status(run_id)
        if _run_moved_on(row, seen, log_offset):
            self._poll_intervals.pop(run_id, None)
        else:
            self._poll_intervals[run_id] = min(interval * 2, WAIT_POLL_MAX_SECONDS)
        return row

    def cancel(self, run_id: str, *, reason: str | None = None) -> dict[str, Any]:
        arguments = ("--run-id", run_id)
        if reason is not None:
            if (
                not isinstance(reason, str)
                or not 1 <= len(reason.strip()) <= MAX_MAINTENANCE_REASON
                or "\0" in reason
            ):
                raise CoordinatorError(
                    f"cancellation reason must be 1 to {MAX_MAINTENANCE_REASON} characters",
                    code="broker-cancellation-reason-invalid",
                )
            reason = reason.strip()
            arguments += ("--reason", reason)
        self._ensure_readable_spool()
        result = self._native_invoke("cancel", arguments)
        if (
            not isinstance(result, dict)
            or not isinstance(result.get("run_id"), str)
            or result.get("run_id") != run_id
            or result.get("status") not in ("running", "cancelled", "interrupted")
            or result.get("cancel_requested") is not True
        ):
            raise CoordinatorError("native broker returned an invalid cancellation receipt")
        recorded = result.get("cancellation_reason")
        if (recorded is not None and not isinstance(recorded, str)) or (
            reason is not None and recorded != reason
        ):
            raise CoordinatorError("native broker returned an invalid cancellation receipt reason")
        return result

    def promote(self, run_id: str) -> dict[str, Any]:
        """Move one queued run ahead of every queued run not promoted before it.

        Lanes, active land barriers, and capacity still decide when it may start. Promoting
        a promoted run changes nothing. Returns the run's row, with its ``promoted_at``.
        """
        self._ensure_readable_spool()
        try:
            result = self._native_invoke("promote", ("--run-id", run_id))
        except CoordinatorError as exc:
            if exc.code != "broker-command-invalid":
                raise
            # A broker of an earlier release has no such command.
            raise CoordinatorError(
                "the running broker does not support queue promotion; upgrade it first",
                code="broker-promotion-unsupported",
            ) from exc
        if (
            not isinstance(result, dict)
            or result.get("run_id") != run_id
            or result.get("status") != "queued"
            or not isinstance(result.get("promoted_at"), str)
        ):
            raise CoordinatorError("native broker returned an invalid promotion receipt")
        return result

    def clear(self) -> dict[str, int]:
        maintenance = self._maintenance_if_active()
        if maintenance is not None:
            raise CoordinatorError(
                f"cannot clear history while the coordinator is {maintenance['state']}"
            )
        self._ensure_broker()
        result = self._native_invoke("clear")
        if (
            not isinstance(result, dict)
            or set(result) != {"cleared"}
            or not isinstance(result["cleared"], int)
        ):
            raise CoordinatorError("native broker returned an invalid clear receipt")
        return result

    def reset_pool(self, pool: str) -> dict[str, Any]:
        """Clear pre-start failure state for a configured overflow pool and mark it available."""
        if not isinstance(pool, str) or not pool.strip():
            raise CoordinatorError("overflow pool name must be a non-empty string")
        selected = pool.strip()
        self._ensure_readable_spool()
        result = self._native_invoke("pool-reset", ("--pool", selected))
        if (
            not isinstance(result, dict)
            or set(result) != {"pool", "available", "reset"}
            or result["pool"] != selected
            or not isinstance(result["available"], bool)
            or not isinstance(result["reset"], bool)
        ):
            raise CoordinatorError("native broker returned an invalid pool reset receipt")
        return result


    def drain(
        self,
        *,
        reason: str | None = None,
        cancel_queued: bool = False,
        wait: bool = True,
        poll_interval: float = 0.1,
    ) -> dict[str, Any]:
        """Atomically reject new submissions and optionally cancel queued work."""
        if not isinstance(cancel_queued, bool):
            raise CoordinatorError("maintenance cancel_queued must be boolean")
        if reason is None:
            reason = "maintenance drain" if cancel_queued else "maintenance"
        if (
            not isinstance(reason, str)
            or not reason.strip()
            or len(reason.strip()) > MAX_MAINTENANCE_REASON
            or "\0" in reason
        ):
            raise CoordinatorError(
                f"maintenance reason must be 1 to {MAX_MAINTENANCE_REASON} characters"
            )
        if not isinstance(wait, bool):
            raise CoordinatorError("maintenance wait must be boolean")
        if poll_interval <= 0:
            raise CoordinatorError("maintenance poll interval must be positive")
        drain_id = f"drain-{uuid4().hex[:12]}"
        arguments = ("--drain-id", drain_id, "--reason", reason.strip())
        if cancel_queued:
            arguments += ("--cancel-queued",)
        try:
            result = self._maintenance_invoke("drain", arguments)
        except CoordinatorError as exc:
            if cancel_queued and exc.code == "broker-command-invalid":
                raise CoordinatorError(
                    "the selected broker does not support drain --cancel-queued; rerun "
                    "without --cancel-queued to let queued work finish",
                    code="broker-cancel-queued-unsupported",
                ) from exc
            raise
        result = _validated_maintenance_receipt(result, cancel_queued=cancel_queued)
        if not wait:
            return result
        expected_id = result["drain_id"]
        cancellations = {key: result[key] for key in _CANCELLED_QUEUE_FIELDS if key in result}
        while result["state"] != "drained" or result["broker_pid"] is not None:
            result = self._recover_native_drain(result)
            if result["state"] != "drained" or result["broker_pid"] is not None:
                time.sleep(poll_interval)
                result = self.drain_status()
            if result["drain_id"] != expected_id:
                raise CoordinatorError(
                    f"maintenance drain {expected_id} was cancelled while waiting",
                    code="broker-not-draining",
                )
        return {**result, **cancellations}

    def drain_status(self) -> dict[str, Any]:
        """Return the validated durable drain status without starting a broker."""
        return _validated_maintenance_receipt(self._maintenance_invoke("drain-status"))

    def resume(self, drain_id: str) -> dict[str, Any]:
        """Remove one exact draining or drained guard."""
        if not isinstance(drain_id, str) or not _DRAIN_ID.fullmatch(drain_id):
            raise CoordinatorError("maintenance drain ID is invalid")
        result = self._maintenance_invoke(
            "resume",
            ("--drain-id", drain_id),
        )
        if result != {"state": "open", "drain_id": drain_id, "resumed": True}:
            raise CoordinatorError("coordinator returned an invalid resume receipt")
        return result

    def acquire_child_cpu_lease(
        self,
        requested: int,
        *,
        minimum: int | None = None,
        timeout: float | None = None,
        run_id: str | None = None,
        poll_interval: float = CHILD_LEASE_POLL_SECONDS,
    ) -> ChildCpuLease:
        """Wait for an exact or partial CPU-token grant inside the admitted worker tree."""
        if timeout is not None and (
            not isinstance(timeout, (int, float))
            or isinstance(timeout, bool)
            or timeout < 0
        ):
            raise CoordinatorError("child CPU lease timeout must be non-negative or null")
        if poll_interval <= 0:
            raise CoordinatorError("child CPU lease poll interval must be positive")
        marker = self._admitted_callback_run_id()
        selected_run = marker if run_id is None else run_id
        if marker != selected_run:
            raise CoordinatorError(
                "child CPU lease parent does not match the admitted run context"
            )
        selected_minimum = requested if minimum is None else minimum
        self._ensure_broker(admitted_callback=True)
        if (
            not isinstance(requested, int)
            or isinstance(requested, bool)
            or requested <= 0
        ):
            raise CoordinatorError("child CPU lease request must be a positive integer")
        if (
            not isinstance(selected_minimum, int)
            or isinstance(selected_minimum, bool)
            or selected_minimum <= 0
            or selected_minimum > requested
        ):
            raise CoordinatorError(
                "child CPU lease minimum must be positive and no greater than requested"
            )
        owner_pid = os.getpid()
        owner_token = _process_start_token(owner_pid)
        if owner_token is None:
            raise CoordinatorError("cannot identify child CPU lease owner process")
        lease_id = f"cpu-lease-{uuid4().hex[:12]}"
        row = self._native_callback_invoke(
            "lease-request",
            (
                "--lease-id",
                lease_id,
                "--run-id",
                selected_run,
                "--requested",
                str(requested),
                "--minimum",
                str(selected_minimum),
                "--owner-pid",
                str(owner_pid),
                "--owner-start-token",
                owner_token,
            ),
        )
        if not isinstance(row, dict) or row.get("lease_id") != lease_id:
            raise CoordinatorError("native broker returned an invalid child lease receipt")
        lease_id = row["lease_id"]
        deadline = None if timeout is None else time.monotonic() + timeout
        try:
            while row["status"] == "waiting":
                if deadline is not None and time.monotonic() >= deadline:
                    self.cancel_child_cpu_lease(lease_id)
                    raise CoordinatorError(
                        f"timed out waiting for child CPU lease {lease_id}"
                    )
                time.sleep(poll_interval)
                row = self._child_cpu_lease_status(lease_id)
        except BaseException:
            try:
                current = self._child_cpu_lease_status(lease_id)
                if current["status"] in {"waiting", "active"}:
                    self.cancel_child_cpu_lease(lease_id)
            except CoordinatorError:
                pass
            raise
        if row["status"] != "active":
            raise CoordinatorError(
                f"child CPU lease {lease_id} ended as {row['status']} before grant"
            )
        return ChildCpuLease(
            lease_id=lease_id,
            run_id=row["run_id"],
            requested=row["requested"],
            minimum=row["minimum"],
            granted=row["granted"],
            _client=self,
        )

    def _child_cpu_lease_status(self, lease_id: str) -> dict[str, Any]:
        run_id = self._admitted_callback_run_id()
        self._ensure_broker(admitted_callback=True)
        result = self._native_callback_invoke(
            "lease-status",
            ("--lease-id", lease_id),
        )
        if (
            not isinstance(result, dict)
            or result.get("lease_id") != lease_id
            or result.get("run_id") != run_id
        ):
            raise CoordinatorError("native broker returned an invalid child lease status")
        return result
        if result.get("run_id") != run_id:
            raise CoordinatorError("child CPU lease does not belong to the admitted run")
        return result

    def child_cpu_leases(
        self,
        run_id: str | None = None,
        *,
        include_terminal: bool = False,
    ) -> list[dict[str, Any]]:
        self._ensure_broker()
        arguments: list[str] = []
        if run_id is not None:
            if not isinstance(run_id, str) or not run_id:
                raise CoordinatorError("child CPU lease parent run ID must be non-empty")
            arguments.extend(("--run-id", run_id))
        if include_terminal:
            arguments.append("--include-terminal")
        result = self._native_invoke("lease-list", arguments)
        if not isinstance(result, list) or any(
            not isinstance(row, dict) for row in result
        ):
            raise CoordinatorError("native broker returned an invalid child lease list")
        return result

    def report_overflow_stage(
        self,
        stage: str,
        *,
        exit_status: int | None = None,
        shape: str | None = None,
    ) -> str | None:
        """Report that the placed job this overflow executor carries reached ``stage``.

        ``stage`` is ``image-pushed``, ``submitted``, ``scheduled``, ``running``, or
        ``command-finished``.  The broker counts the pool's runtime bound from ``running``.
        When ``shape`` is provided on a pre-finish stage, the broker reconciles the
        placement's recorded execution shape, bucket deductions, and budget reservation
        against the pool's declared ``shapes`` catalog.
        An executor whose provider finished the job may also report ``command-finished``
        with ``exit_status``, before it drains the job's remaining output and any optional
        telemetry: that work then has the broker's four-minute collection grace
        (``COLLECTION_GRACE_MS``, 240 seconds) instead of the runtime bound.  The broker
        refuses ``command-finished`` unless it accepted ``running``.  Only a process inside
        the admitted run's worker tree may report, while the run is placed and running.
        Returns the recorded time of the stage, which is the first report's when it was
        reported before.
        """
        run_id = self._admitted_callback_run_id()
        # Overflow executors run in the host namespace, not the restricted admitted
        # user namespace. The broker checks the reported process identity against
        # the placed worker's process tree.
        self._ensure_broker(allow_autostart=False)
        owner_pid = os.getpid()
        owner_token = _process_start_token(owner_pid)
        if owner_token is None:
            raise CoordinatorError("cannot identify overflow executor process")
        result = self._native_invoke(
            "overflow-stage",
            (
                "--run-id",
                run_id,
                "--stage",
                stage,
                *(("--shape", shape) if shape is not None else ()),
                "--owner-pid",
                str(owner_pid),
                "--owner-start-token",
                owner_token,
                *(("--exit-status", str(exit_status)) if exit_status is not None else ()),
            ),
        )
        if (
            not isinstance(result, dict)
            or result.get("run_id") != run_id
            or not isinstance(result.get("at"), (str, type(None)))
        ):
            raise CoordinatorError("native broker returned an invalid overflow stage receipt")
        return result["at"]

    def report_local_image_stage(
        self,
        stage: str,
        *,
        image_id: str | None = None,
        step: str | None = None,
        detail: str | None = None,
    ) -> str | None:
        """Report that a local-image executor reached ``prepared``, ``enter``, or ``unavailable``."""
        run_id = self._admitted_callback_run_id()
        self._ensure_broker(admitted_callback=True)
        owner_pid = os.getpid()
        owner_token = _process_start_token(owner_pid)
        if owner_token is None:
            raise CoordinatorError("cannot identify local-image executor process")
        arguments = [
            "--run-id",
            run_id,
            "--stage",
            stage,
            "--owner-pid",
            str(owner_pid),
            "--owner-start-token",
            owner_token,
        ]
        if image_id is not None:
            arguments.extend(("--image-id", image_id))
        if step is not None:
            arguments.extend(("--step", step))
        if detail is not None:
            arguments.extend(("--detail", detail))
        result = self._native_callback_invoke("local-image-stage", arguments)
        if (
            not isinstance(result, dict)
            or result.get("run_id") != run_id
            or not isinstance(result.get("at"), (str, type(None)))
        ):
            raise CoordinatorError("native broker returned an invalid local-image stage receipt")
        return result["at"]

    def release_child_cpu_lease(self, lease_id: str) -> dict[str, Any]:
        self._admitted_callback_run_id()
        self._ensure_broker(admitted_callback=True)
        return self._native_finish_child_lease(lease_id, "lease-release")

    def cancel_child_cpu_lease(self, lease_id: str) -> dict[str, Any]:
        self._admitted_callback_run_id()
        self._ensure_broker(admitted_callback=True)
        return self._native_finish_child_lease(lease_id, "lease-cancel")

    def _native_finish_child_lease(
        self,
        lease_id: str,
        command: str,
    ) -> dict[str, Any]:
        run_id = self._admitted_callback_run_id()
        if not isinstance(lease_id, str) or not lease_id:
            raise CoordinatorError("child CPU lease ID must be non-empty")
        owner_pid = os.getpid()
        owner_token = _process_start_token(owner_pid)
        if owner_token is None:
            raise CoordinatorError("cannot identify child CPU lease owner process")
        result = self._native_callback_invoke(
            command,
            (
                "--lease-id",
                lease_id,
                "--owner-pid",
                str(owner_pid),
                "--owner-start-token",
                owner_token,
            ),
        )
        if (
            not isinstance(result, dict)
            or result.get("lease_id") != lease_id
            or result.get("run_id") != run_id
        ):
            raise CoordinatorError("native broker returned an invalid child lease receipt")
        return result

    def verify_admission(
        self,
        run_id: str,
        *,
        kind: str,
        checkout: str,
        head_sha: str,
        worker_pid: int,
    ) -> None:
        self._assert_admitted_callback(run_id)
        self._ensure_broker(admitted_callback=True)
        if kind not in {"full", "merge", "land"}:
            raise CoordinatorError(
                "broker admission kind must be 'full', 'merge', or 'land'"
            )
        token = _process_start_token(worker_pid)
        if token is None:
            raise CoordinatorError("cannot identify admitted worker process")
        result = self._native_callback_invoke(
            "verify",
            (
                "--run-id",
                run_id,
                "--kind",
                kind,
                "--worker-pid",
                str(worker_pid),
                "--worker-start-token",
                token,
                "--checkout",
                str(_absolute(checkout)),
                "--head",
                _validate_head_sha(head_sha, required=True) or "",
            ),
        )
        if result != {"verified": True}:
            raise CoordinatorError("native broker returned an invalid admission receipt")
        return

    def update_land_phase(
        self,
        run_id: str,
        *,
        phase: str,
        gate_exit_status: int | None,
        worker_pid: int,
        new_head_sha: str | None = None,
    ) -> None:
        self._assert_admitted_callback(run_id)
        self._ensure_broker(admitted_callback=True)
        token = _process_start_token(worker_pid)
        if token is None:
            raise CoordinatorError("cannot identify admitted land worker process")
        row = self.admitted_run_status(run_id)
        arguments = [
            "--run-id",
            run_id,
            "--worker-pid",
            str(worker_pid),
            "--worker-start-token",
            token,
            "--checkout",
            str(row["checkout"]),
            "--head",
            str(row["head_sha"]),
            "--phase",
            phase,
        ]
        if gate_exit_status is not None:
            arguments.extend(("--gate-exit-status", str(gate_exit_status)))
        if new_head_sha is not None:
            arguments.extend(
                (
                    "--new-head",
                    _validate_head_sha(new_head_sha, required=True) or "",
                )
            )
        result = self._native_callback_invoke("phase", arguments)
        if not isinstance(result, dict) or result.get("run_id") != run_id:
            raise CoordinatorError("native broker returned an invalid land phase receipt")
        return

    def reuse_gate(
        self,
        run_id: str,
        *,
        worker_pid: int,
        image_id: str | None = None,
    ) -> str | None:
        """Ask the coordinator to authorize this land gate from a passed full receipt.

        The broker decides and records; a worker never skips its gate on its own claim.
        Returns the source run when one was recorded, and ``None`` when the gate must run.
        """
        self._assert_admitted_callback(run_id)
        self._ensure_broker(admitted_callback=True)
        token = _process_start_token(worker_pid)
        if token is None:
            raise CoordinatorError("cannot identify admitted land worker process")
        row = self.admitted_run_status(run_id)
        arguments = [
            "--run-id",
            run_id,
            "--worker-pid",
            str(worker_pid),
            "--worker-start-token",
            token,
            "--checkout",
            str(row["checkout"]),
            "--head",
            str(row["head_sha"]),
        ]
        if image_id is not None:
            arguments.extend(("--image-id", image_id))
        result = self._native_callback_invoke("reuse-gate", arguments)
        if not isinstance(result, dict) or not isinstance(result.get("reused"), bool):
            raise CoordinatorError("native broker returned an invalid gate reuse receipt")
        if not result["reused"]:
            return None
        source = result.get("run_id")
        if not isinstance(source, str) or not source:
            raise CoordinatorError("native broker returned an invalid gate reuse receipt")
        return source

    def _admitted_leader_arguments(
        self,
        run_id: str,
        *,
        worker_pid: int,
    ) -> list[str]:
        self._assert_admitted_callback(run_id)
        self._ensure_broker(admitted_callback=True)
        token = _process_start_token(worker_pid)
        if token is None:
            raise CoordinatorError("cannot identify admitted land worker process")
        row = self.admitted_run_status(run_id)
        return [
            "--run-id",
            run_id,
            "--worker-pid",
            str(worker_pid),
            "--worker-start-token",
            token,
            "--checkout",
            str(row["checkout"]),
            "--head",
            str(row["head_sha"]),
        ]

    def claim_batch(
        self,
        leader_run_id: str,
        *,
        member_run_ids: Sequence[str],
        worker_pid: int,
        target_branch: str | None = None,
        max_batch_size: int | None = None,
        screened: Mapping[str, str] | None = None,
    ) -> list[dict[str, object]]:
        arguments = self._admitted_leader_arguments(leader_run_id, worker_pid=worker_pid)
        arguments.extend(("--members-json", json.dumps(list(member_run_ids))))
        if target_branch is not None:
            arguments.extend(("--target-branch", target_branch))
        if max_batch_size is not None:
            arguments.extend(("--max-batch-size", str(int(max_batch_size))))
        if screened:
            arguments.extend(("--screened-json", json.dumps(dict(screened))))
        result = self._native_callback_invoke("claim-batch", arguments)
        if (
            not isinstance(result, dict)
            or result.get("leader_run_id") != leader_run_id
            or not isinstance(result.get("members"), list)
        ):
            raise CoordinatorError("native broker returned an invalid batch claim receipt")
        return list(result["members"])

    def record_batch_step(
        self,
        leader_run_id: str,
        *,
        worker_pid: int,
        outcome: str,
        step: int | None = None,
        member_run_ids: Sequence[str] | None = None,
        gated_member_run_ids: Sequence[str] | None = None,
        dropped: Sequence[Mapping[str, str]] | None = None,
        attributed: Sequence[Mapping[str, Any]] | None = None,
        base_sha: str | None = None,
        gating_head_sha: str | None = None,
        gate_reused_from: str | None = None,
        gate_exit_status: int | None = None,
        split: tuple[int, int] | None = None,
        published_sha: str | None = None,
    ) -> int:
        arguments = self._admitted_leader_arguments(leader_run_id, worker_pid=worker_pid)
        payload: dict[str, object] = {"outcome": outcome}
        if step is not None:
            payload["step"] = int(step)
        if member_run_ids is not None:
            payload["member_run_ids"] = list(member_run_ids)
        if gated_member_run_ids is not None:
            payload["gated_member_run_ids"] = list(gated_member_run_ids)
        if dropped is not None:
            payload["dropped"] = [
                {"run_id": str(item["run_id"]), "reason": str(item["reason"])}
                for item in dropped
            ]
        if attributed is not None:
            payload["attributed"] = [
                {
                    "run_id": str(item["run_id"]),
                    "units": [str(u) for u in (item.get("units") or ())],
                }
                for item in attributed
            ]
        if base_sha is not None:
            payload["base_sha"] = _validate_head_sha(base_sha, required=True)
        if gating_head_sha is not None:
            payload["gating_head_sha"] = _validate_head_sha(
                gating_head_sha, required=True
            )
        if gate_reused_from is not None:
            payload["gate_reused_from"] = gate_reused_from
        if gate_exit_status is not None:
            payload["gate_exit_status"] = int(gate_exit_status)
        if split is not None:
            payload["split"] = [int(split[0]), int(split[1])]
        if published_sha is not None:
            payload["published_sha"] = _validate_head_sha(published_sha, required=True)
        arguments.extend(("--step-json", json.dumps(payload)))
        result = self._native_callback_invoke("record-batch-step", arguments)
        if (
            not isinstance(result, dict)
            or result.get("leader_run_id") != leader_run_id
            or not isinstance(result.get("step"), int)
            or isinstance(result.get("step"), bool)
        ):
            raise CoordinatorError("native broker returned an invalid batch step receipt")
        return int(result["step"])

    def batch_status(
        self,
        leader_run_id: str,
        *,
        worker_pid: int,
    ) -> dict[str, object]:
        arguments = self._admitted_leader_arguments(leader_run_id, worker_pid=worker_pid)
        result = self._native_callback_invoke("batch-status", arguments)
        if (
            not isinstance(result, dict)
            or result.get("leader_run_id") != leader_run_id
            or not isinstance(result.get("members"), list)
            or not isinstance(result.get("excluded"), list)
            or any(
                not isinstance(entry, dict)
                or set(entry) != {"run_id", "publication_request"}
                or not isinstance(entry["run_id"], str)
                or not entry["run_id"]
                or type(entry["publication_request"]) is not int
                or entry["publication_request"] <= 0
                for entry in result["excluded"]
            )
        ):
            raise CoordinatorError("native broker returned an invalid batch status receipt")
        return result

    def set_batch_slice(
        self, leader_run_id: str, *, gating_head_sha: str,
        member_run_ids: Sequence[str], worker_pid: int,
    ) -> None:
        arguments = self._admitted_leader_arguments(leader_run_id, worker_pid=worker_pid)
        arguments.extend(("--slice-head", _validate_head_sha(gating_head_sha, required=True) or "",
                          "--members-json", json.dumps(list(member_run_ids))))
        result = self._native_callback_invoke("set-batch-slice", arguments)
        if not isinstance(result, dict) or result.get("leader_run_id") != leader_run_id:
            raise CoordinatorError("native broker returned an invalid batch slice receipt")

    def clear_batch_slice(self, leader_run_id: str, *, worker_pid: int) -> None:
        arguments = self._admitted_leader_arguments(leader_run_id, worker_pid=worker_pid)
        result = self._native_callback_invoke("clear-batch-slice", arguments)
        if not isinstance(result, dict) or result.get("leader_run_id") != leader_run_id:
            raise CoordinatorError("native broker returned an invalid batch slice receipt")

    def update_batch_member_phase(
        self,
        leader_run_id: str,
        *,
        member_run_id: str,
        phase: str,
        gate_exit_status: int | None,
        worker_pid: int,
        new_head_sha: str | None = None,
    ) -> None:
        arguments = self._admitted_leader_arguments(leader_run_id, worker_pid=worker_pid)
        arguments.extend(("--member-run-id", member_run_id, "--phase", phase))
        if gate_exit_status is not None:
            arguments.extend(("--gate-exit-status", str(gate_exit_status)))
        if new_head_sha is not None:
            arguments.extend(
                (
                    "--new-head",
                    _validate_head_sha(new_head_sha, required=True) or "",
                )
            )
        result = self._native_callback_invoke("batch-phase", arguments)
        if not isinstance(result, dict) or result.get("run_id") != member_run_id:
            raise CoordinatorError("native broker returned an invalid batch member phase receipt")

    def reuse_batch_member_gate(
        self,
        leader_run_id: str,
        *,
        member_run_id: str,
        worker_pid: int,
        image_id: str | None = None,
    ) -> str | None:
        arguments = self._admitted_leader_arguments(leader_run_id, worker_pid=worker_pid)
        arguments.extend(("--member-run-id", member_run_id))
        if image_id is not None:
            arguments.extend(("--image-id", image_id))
        result = self._native_callback_invoke("batch-reuse-gate", arguments)
        if not isinstance(result, dict) or not isinstance(result.get("reused"), bool):
            raise CoordinatorError("native broker returned an invalid batch gate reuse receipt")
        if not result["reused"]:
            return None
        source = result.get("run_id")
        if not isinstance(source, str) or not source:
            raise CoordinatorError("native broker returned an invalid batch gate reuse receipt")
        return source

    def finish_batch_member(
        self,
        leader_run_id: str,
        *,
        member_run_id: str,
        exit_status: int,
        worker_pid: int,
        failure_reason: str | None = None,
        gate_exit_status: int | None = None,
    ) -> None:
        arguments = self._admitted_leader_arguments(leader_run_id, worker_pid=worker_pid)
        arguments.extend(
            (
                "--member-run-id",
                member_run_id,
                "--exit-status",
                str(exit_status),
            )
        )
        if failure_reason is not None:
            arguments.extend(("--failure-reason", failure_reason))
        if gate_exit_status is not None:
            arguments.extend(("--gate-exit-status", str(gate_exit_status)))
        result = self._native_callback_invoke("batch-finish", arguments)
        if not isinstance(result, dict) or result.get("run_id") != member_run_id:
            raise CoordinatorError("native broker returned an invalid batch member finish receipt")

    def report_land_result(
        self,
        run_id: str,
        *,
        exit_status: int,
        worker_pid: int,
        failure_reason: str | None = None,
    ) -> None:
        self._assert_admitted_callback(run_id)
        self._ensure_broker(admitted_callback=True)
        token = _process_start_token(worker_pid)
        if token is None:
            raise CoordinatorError("cannot identify admitted land worker process")
        arguments: list[str] = [
            "--run-id",
            run_id,
            "--worker-pid",
            str(worker_pid),
            "--worker-start-token",
            token,
            "--exit-status",
            str(exit_status),
        ]
        if failure_reason is not None:
            arguments.extend(("--failure-reason", failure_reason))
        result = self._native_callback_invoke("report", arguments)
        if result != {"reported": True}:
            raise CoordinatorError("native broker returned an invalid land result receipt")
        return

    def _invoke_log_page(
        self,
        run_id: str,
        *,
        offset: int,
        limit: int,
    ) -> dict[str, Any]:
        result = self._native_invoke(
            "log",
            (
                "--run-id",
                run_id,
                "--offset",
                str(offset),
                "--limit",
                str(limit),
            ),
        )
        if not isinstance(result, dict):
            raise CoordinatorError("native broker returned an invalid log page")
        return result

    def log(
        self,
        run_id: str,
        *,
        offset: int = 0,
        limit: int = MAX_LOG_BYTES,
    ) -> dict[str, Any]:
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise CoordinatorError("gate log offset must be a non-negative integer")
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= MAX_LOG_BYTES:
            raise CoordinatorError(
                f"gate log limit must be between 1 and {MAX_LOG_BYTES}"
            )
        return self._read_from_readable_spool(
            lambda: self._invoke_log_page(run_id, offset=offset, limit=limit)
        )

    def iter_log_pages(
        self,
        run_id: str,
        *,
        offset: int = 0,
    ) -> Iterable[dict[str, Any]]:
        """Yield available log pages through EOF after a single spool preflight."""
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise CoordinatorError("gate log offset must be a non-negative integer")
        self._ensure_readable_spool()
        current_offset = offset
        while True:
            page = self._invoke_log_page(
                run_id,
                offset=current_offset,
                limit=MAX_LOG_BYTES,
            )
            yield page
            if page["eof"]:
                break
            next_offset = page["next_offset"]
            if next_offset <= current_offset:
                raise CoordinatorError("gate log cursor did not advance")
            current_offset = next_offset

    def read_log(
        self,
        run_id: str,
        *,
        offset: int = 0,
        max_bytes: int | None = None,
        growing: bool = False,
    ) -> dict[str, Any]:
        """Read up to ``max_bytes`` of a run's log with a single spool preflight.

        With ``growing``, the run may still add to the log, so a character whose bytes have
        arrived only in part is left for the read that resumes at ``next_offset``.
        """
        if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
            raise CoordinatorError("gate log offset must be a non-negative integer")
        if max_bytes is not None and (
            not isinstance(max_bytes, int)
            or isinstance(max_bytes, bool)
            or max_bytes <= 0
        ):
            raise CoordinatorError("gate log max_bytes must be a positive integer")
        self._ensure_readable_spool()
        current_offset = offset
        text = LogText()
        pages: list[str] = []
        eof = False
        truncated = False
        while max_bytes is None or (current_offset - offset) < max_bytes:
            page_limit = (
                MAX_LOG_BYTES
                if max_bytes is None
                else min(MAX_LOG_BYTES, max_bytes - (current_offset - offset))
            )
            page = self._invoke_log_page(
                run_id,
                offset=current_offset,
                limit=page_limit,
            )
            pages.append(text.decode(page))
            next_offset = page["next_offset"]
            eof = bool(page["eof"])
            if eof:
                current_offset = next_offset
                break
            if next_offset <= current_offset:
                raise CoordinatorError("gate log cursor did not advance")
            current_offset = next_offset
        else:
            truncated = True
        if eof and not growing:
            # Stopping at the log's end decodes all it holds.
            pages.append(text.finish())
        else:
            # A read cut short by ``max_bytes`` leaves out a character it ends inside, and
            # ``next_offset`` is that character's first byte, so a read resuming there prints it.
            current_offset -= text.pending()
        return {
            "run_id": run_id,
            "offset": offset,
            "next_offset": current_offset,
            "text": "".join(pages),
            "eof": eof,
            "truncated": truncated,
        }

    def ping(self, *, timeout: float | None = None) -> dict[str, Any]:
        owner = self._inspect(**({"timeout": timeout} if timeout is not None else {})).get("owner")
        if owner is None:
            raise CoordinatorError(
                f"no gate broker owns {self.paths.state_dir}"
            )
        self._validate_native_owner(owner)
        return self._public_owner(owner)

    def _start_broker(self) -> None:
        try:
            if self._inspect_ready().get("owner") is not None:
                return
        except CoordinatorError as exc:
            if exc.code == "broker-state-missing":
                pass
            elif _spool_starting(exc):
                deadline = time.monotonic() + self.connect_timeout
                last_error = exc
                while True:
                    try:
                        if self._inspect_ready().get("owner") is not None:
                            return
                    except CoordinatorError as retried:
                        if not _spool_starting(retried):
                            raise
                        last_error = retried
                    if time.monotonic() >= deadline:
                        raise last_error
                    time.sleep(0.01)
            else:
                raise
        selected = self._native_command()
        config = broker_config(self.paths.state_dir)
        capacities = configured_capacities(config.capacities)
        if config.native_broker.managed_service:
            if "AGCOORD_STATE_DIR" in os.environ or self.paths.state_dir != state_dir_for():
                raise CoordinatorError(
                    "the managed native service owns only the default XDG state directory; "
                    "use an unmanaged development configuration for an isolated spool"
                )
            try:
                completed = subprocess.run(
                    [
                        "/usr/bin/systemctl",
                        "--user",
                        "start",
                        "agcoord-broker.service",
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    check=False,
                    timeout=30,
                )
            except (OSError, subprocess.TimeoutExpired) as exc:
                raise CoordinatorError(
                    f"cannot start managed native broker service: {exc}"
                ) from exc
            if completed.returncode != 0:
                detail = completed.stderr.decode("utf-8", errors="replace").strip()
                raise CoordinatorError(
                    "cannot start managed native broker service"
                    + (f": {detail}" if detail else "")
                )
            self._wait_for_broker_start()
            return
        try:
            self.paths.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
            details = self.paths.state_dir.lstat()
        except OSError as exc:
            raise CoordinatorError(
                f"cannot prepare gate queue directory {self.paths.state_dir}: {exc}"
            ) from exc
        if stat.S_ISLNK(details.st_mode) or not stat.S_ISDIR(details.st_mode):
            raise CoordinatorError(
                f"gate queue path is not a real directory: {self.paths.state_dir}"
            )
        if details.st_uid != os.getuid():
            raise CoordinatorError(
                f"gate queue directory {self.paths.state_dir} belongs to another user"
            )
        if details.st_mode & 0o077:
            self.paths.state_dir.chmod(0o700)
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        try:
            descriptor = os.open(self.paths.daemon_log, flags, 0o600)
        except OSError as exc:
            raise CoordinatorError(
                f"cannot open gate broker log {self.paths.daemon_log}: {exc}"
            ) from exc
        try:
            log_details = os.fstat(descriptor)
            if not stat.S_ISREG(log_details.st_mode) or log_details.st_uid != os.getuid():
                raise CoordinatorError(
                    f"gate broker log is not a current-user regular file: "
                    f"{self.paths.daemon_log}"
                )
            os.fchmod(descriptor, 0o600)
            try:
                subprocess.Popen(
                    selected.serve_arguments(self.paths.state_dir, capacities),
                    stdin=subprocess.DEVNULL,
                    stdout=descriptor,
                    stderr=subprocess.STDOUT,
                    start_new_session=True,
                    close_fds=True,
                )
            except OSError as exc:
                raise CoordinatorError(f"cannot start gate coordinator: {exc}") from exc
        finally:
            os.close(descriptor)

        self._wait_for_broker_start()

    def _wait_for_broker_start(self) -> None:
        deadline = time.monotonic() + self.connect_timeout
        last_error: CoordinatorError | None = None
        while time.monotonic() < deadline:
            try:
                spool = self._inspect_ready()
            except CoordinatorError as exc:
                if exc.code != "broker-state-missing" and not _spool_starting(exc):
                    raise
                # The native process creates SQLite before its schema transaction
                # commits. Treat only that bounded missing/partial-spool window like the
                # equally brief owner-metadata window handled below.
                last_error = exc
                time.sleep(0.05)
                continue
            owner = spool.get("owner")
            if owner is not None:
                return
            raw_maintenance = spool.get("maintenance")
            if raw_maintenance is not None:
                maintenance = _validated_maintenance_receipt(raw_maintenance)
                if maintenance["state"] == "drained" and maintenance["live"] == 0:
                    return
            last_error = CoordinatorError(
                f"no gate broker owns {self.paths.state_dir}"
            )
            time.sleep(0.05)
        if last_error is not None and last_error.code == "broker-starting":
            raise last_error
        detail = f": {last_error}" if last_error else ""
        raise CoordinatorError(
            f"gate coordinator did not start; inspect {self.paths.daemon_log}{detail}"
        )


def _following_call(operation, run_id: str, state: dict[str, float | None]):
    """Run one client call while following a job, waiting through transient errors.

    A first failure opens a retry window of ``FOLLOW_RETRY_SECONDS``; a success closes it.
    When the window closes without a success the stream is declared lost, which says the
    job continues and how to keep following it instead of pretending to know its verdict.
    """
    while True:
        try:
            result = operation()
        except CoordinatorUnreachable:
            raise
        except CoordinatorError as exc:
            now = time.monotonic()
            deadline = state.get("deadline")
            if isinstance(exc, BrokerLost) and exc.waited >= FOLLOW_RETRY_SECONDS:
                # The broker was reachable for a whole retry window before it went away, so
                # this is a new loss, not the continuation of an earlier one.
                deadline = None
            if deadline is None:
                deadline = now + FOLLOW_RETRY_SECONDS
                state["deadline"] = deadline
            if now >= deadline:
                raise CoordinatorUnreachable(run_id, exc) from exc
            time.sleep(min(0.25, max(0.0, deadline - now)))
            continue
        state["deadline"] = None
        return result


class LogText:
    """Decode a run's log pages as one UTF-8 stream, however the pages split its characters.

    A page holds a fixed number of bytes, and a follower reads up to whatever the job has
    written, so a page can end inside a multi-byte character. Each page's exact bytes, its
    ``data``, are decoded together with the incomplete character the previous page ended in;
    the bytes of that character are printed with the page that completes it. A byte sequence
    that is not UTF-8 decodes as U+FFFD, so any log prints. ``finish`` decodes what is left
    when the reader stops at the log's end; a follower stops only once its run has ended.
    """

    def __init__(self) -> None:
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")

    def decode(self, page: Mapping[str, Any]) -> str:
        """Return the text that ``page`` completes, keeping an incomplete trailing character."""
        return self._decoder.decode(_log_page_bytes(page))

    def pending(self) -> int:
        """Return how many bytes of an incomplete character the last page ended with."""
        return len(self._decoder.getstate()[0])

    def finish(self) -> str:
        """Return what is left of an incomplete character at the end of the log, replaced."""
        return self._decoder.decode(b"", final=True)


def _log_page_bytes(page: Mapping[str, Any]) -> bytes:
    """Return the exact bytes one broker log page carries, refusing a malformed page."""
    data = page.get("data")
    offset = page.get("offset")
    next_offset = page.get("next_offset")
    if (
        not isinstance(data, str)
        or not isinstance(offset, int)
        or not isinstance(next_offset, int)
    ):
        raise CoordinatorError("native broker returned an invalid log page")
    try:
        content = base64.b64decode(data, validate=True)
    except binascii.Error:
        raise CoordinatorError("native broker returned an invalid log page") from None
    if len(content) != next_offset - offset:
        raise CoordinatorError("native broker returned an invalid log page")
    return content


def _run_changed(row: Mapping[str, Any], seen: Mapping[str, Any]) -> bool:
    return row["status"] != seen["status"] or row["attempts"] != seen["attempts"]


def _run_moved_on(
    row: Mapping[str, Any],
    seen: Mapping[str, Any],
    log_offset: int | None,
) -> bool:
    """Whether the run changed since ``seen`` or, given ``log_offset``, its log grew past it."""
    return _run_changed(row, seen) or (log_offset is not None and row["log_bytes"] > log_offset)


def _report_interruption(row: Mapping[str, Any], err) -> None:
    """Say that an interrupted job claims no verdict, so its exit status is not a result."""
    run_id = row["run_id"]
    reason = row.get("failure_reason") or "no reason recorded"
    if reason == "broker-stopped":
        advice = "the broker stopped before the job finished; submit it again"
    elif reason == "host-oom":
        advice = "the host ran out of memory and killed the job before it reached its own limit; submit it again"
    else:
        advice = f"read `agc log {run_id}` before submitting it again"
    print(
        f"\nGate queue: {run_id} was interrupted ({reason}) and claims no verdict; {advice}",
        file=err,
        flush=True,
    )


def _print_text(text: str, out) -> None:
    if text:
        print(text, end="", file=out, flush=True)


def _print_log(
    client: CoordinatorClient,
    run_id: str,
    offset: int,
    text: LogText,
    retry: dict[str, float | None],
    out,
) -> int:
    """Print the run's log from ``offset`` to its current end and return the end's offset.

    ``text`` decodes the run's whole log as one stream, so a character the end falls inside
    is printed by a later call, with the bytes that complete it.
    """
    while True:
        page = _following_call(lambda: client.log(run_id, offset=offset), run_id, retry)
        _print_text(text.decode(page), out)
        next_offset = page["next_offset"]
        if page["eof"] or next_offset <= offset:
            return next_offset
        offset = next_offset


def cancel_interrupted(client: CoordinatorClient, run_id: str) -> dict[str, Any]:
    """Cancel the job an interrupted submitting client submitted, and say what came of it.

    Returns the object a ``--json`` client prints: ``code`` is ``cancellation-requested`` or,
    when the request was refused or could not be sent, ``cancellation-failed`` with ``reason``,
    that error's own code (``None`` when it carries none). A further ``SIGINT`` is ignored while
    the request is in flight, so a second interrupt cannot end the client before it knows
    whether the broker committed the cancellation.
    """
    previous = signal.signal(signal.SIGINT, signal.SIG_IGN)
    try:
        client.cancel(run_id)
    except CoordinatorError as exc:
        message = f"could not cancel {run_id}: {exc}"
        if exc.code == "broker-publication-authoritative":
            message += (
                f"; its publication continues: wait for its result with `agc wait {run_id}`"
            )
        return {
            "code": "cancellation-failed",
            "message": message,
            "reason": exc.code,
            "run_id": run_id,
        }
    finally:
        signal.signal(signal.SIGINT, previous)
    return {
        "code": "cancellation-requested",
        "message": f"cancellation requested for {run_id}",
        "run_id": run_id,
    }


def subscribe_to_log(client: CoordinatorClient, run_id: str) -> AbstractContextManager[None]:
    paths = getattr(client, "paths", None)
    return subscribe(paths.state_dir if paths is not None else None, run_id)


def follow(
    client: CoordinatorClient,
    run_id: str,
    *,
    out=None,
    err=None,
) -> int:
    """Print a submitted gate's one log stream and return its exact verdict.

    Returns the job's exit status, 70 when a terminal row carries none, 130 when the
    caller interrupted the stream and cancellation was requested, and 75 when this client
    lost contact with the coordinator after acceptance; in that last case the job continues
    and no verdict is claimed. A check that is preempted and requeued keeps being followed,
    so the status returned is that of its final attempt.
    """
    out = sys.stdout if out is None else out
    err = sys.stderr if err is None else err
    offset = 0
    text = LogText()
    previous_status = ""
    retry: dict[str, float | None] = {"deadline": None}
    subscription = ExitStack()
    try:
        row = _following_call(lambda: client.status(run_id), run_id, retry)
        if out.isatty() and row["status"] not in TERMINAL_STATUSES:
            subscription.enter_context(subscribe_to_log(client, run_id))
        while True:
            status = row["status"]
            if status != previous_status:
                if status == "queued" and previous_status == "running":
                    # A preempted job returns to the queue. The rest of its stopped
                    # attempt's output and the preemption notice are printed before the
                    # caller is told that it waits again.
                    offset = _print_log(client, run_id, offset, text, retry, out)
                if status == "queued":
                    print(
                        f"Gate queue: {run_id} waiting at position {row['position']} "
                        f"for branch {row['branch']}",
                        file=out,
                        flush=True,
                    )
                elif status == "running":
                    print(
                        f"Gate queue: {run_id} running as pid {row['worker_pid']} "
                        f"in {row['checkout']}",
                        file=out,
                        flush=True,
                    )
                previous_status = status
            if status == "queued":
                # A queued job has no output yet: block until it changes, so a deep queue
                # costs the host nothing while it waits.
                seen = row
                row = _following_call(
                    lambda: client.wait_for_change(run_id, seen), run_id, retry
                )
                continue
            offset = _print_log(client, run_id, offset, text, retry, out)
            if status in TERMINAL_STATUSES:
                _print_text(text.finish(), out)
                if status == "interrupted":
                    _report_interruption(row, err)
                return int(row["exit_status"] if row["exit_status"] is not None else 70)
            # The job runs: block until it changes or prints more, so a job that prints
            # nothing costs the host nothing while it is followed.
            seen = row
            row = _following_call(
                lambda: client.wait_for_change(run_id, seen, log_offset=offset), run_id, retry
            )
    except CoordinatorUnreachable as lost:
        print(f"\nGate queue: {lost}", file=err, flush=True)
        return EXIT_COORDINATOR_UNREACHABLE
    except KeyboardInterrupt:
        outcome = cancel_interrupted(client, run_id)
        print(f"\nGate queue: {outcome['message']}", file=err)
        return EXIT_INTERRUPTED
    finally:
        subscription.close()


def follow_log(client: CoordinatorClient, run_id: str, *, out=None) -> None:
    """Print any run's log, and what the run adds to it, until the run has finished.

    Between reads the client holds one blocking ``wait_for_change`` that returns when the run
    changes or its log grows, so a run that prints nothing costs the host nothing while it is
    followed. The first read is not retried, so an unknown run is refused at once. Raises
    ``CoordinatorUnreachable`` when the coordinator stays unreachable; the run continues.
    """
    out = sys.stdout if out is None else out
    retry: dict[str, float | None] = {"deadline": None}
    offset = 0
    text = LogText()
    row = client.status(run_id)
    with ExitStack() as subscription:
        if out.isatty() and row["status"] not in TERMINAL_STATUSES:
            subscription.enter_context(subscribe_to_log(client, run_id))
        while True:
            offset = _print_log(client, run_id, offset, text, retry, out)
            if row["status"] in TERMINAL_STATUSES:
                _print_text(text.finish(), out)
                return
            seen = row
            row = _following_call(
                lambda: client.wait_for_change(run_id, seen, log_offset=offset), run_id, retry
            )


def wait(client: CoordinatorClient, run_id: str) -> dict[str, Any]:
    """Wait without consuming the log, for a script that wants one strict final row.

    Nothing is streamed, so the client blocks in ``wait_for_change`` for the job's whole
    life. Raises ``CoordinatorUnreachable`` when the coordinator stays unreachable.
    """
    retry: dict[str, float | None] = {"deadline": None}
    row = _following_call(lambda: client.status(run_id), run_id, retry)
    while row["status"] not in TERMINAL_STATUSES:
        seen = row
        row = _following_call(lambda: client.wait_for_change(run_id, seen), run_id, retry)
    return row


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="agc queue")
    commands = parser.add_subparsers(dest="command_name", required=True)
    submit = commands.add_parser("submit", help=argparse.SUPPRESS)
    submit.add_argument("--state-dir")
    submit.add_argument("--checkout", required=True)
    submit.add_argument("--branch")
    submit.add_argument("--caller-pid", type=int)
    submit.add_argument("--agent")
    submit.add_argument("--repository")
    submit.add_argument("--resources-json", default="{}")
    submit.add_argument("--kind", choices=("check", "full"), default="check")
    submit.add_argument("--head-sha")
    submit.add_argument("--label", required=True)
    submit.add_argument("worker_command", nargs=argparse.REMAINDER)
    verify = commands.add_parser("verify-admission", help=argparse.SUPPRESS)
    verify.add_argument("--state-dir")
    verify.add_argument("--checkout", required=True)
    verify.add_argument("--run-id", required=True)
    verify.add_argument("--kind", choices=("full", "merge", "land"), required=True)
    verify.add_argument("--head-sha", required=True)
    verify.add_argument("--worker-pid", type=int, required=True)
    return parser


def main(argv: Iterable[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.command_name == "verify-admission":
        try:
            client = CoordinatorClient(
                state_dir=args.state_dir,
                checkout=args.checkout,
                autostart=False,
            )
            client.verify_admission(
                args.run_id,
                kind=args.kind,
                checkout=args.checkout,
                head_sha=args.head_sha,
                worker_pid=args.worker_pid,
            )
        except CoordinatorError as exc:
            print(f"AGCoord: FAILED — {exc}", file=sys.stderr)
            return 2
        return 0

    command = list(args.worker_command)
    if command and command[0] == "--":
        command.pop(0)
    try:
        resources = json.loads(args.resources_json)
        client = CoordinatorClient(
            state_dir=args.state_dir,
            checkout=args.checkout,
            autostart=True,
        )
        run_id = client.submit(
            command,
            checkout=args.checkout,
            branch=args.branch,
            caller_pid=args.caller_pid,
            label=args.label,
            kind=args.kind,
            head_sha=args.head_sha,
            agent=args.agent,
            repository=args.repository,
            resources=resources,
        )
        print(f"AGCoord: accepted {run_id}", flush=True)
        return follow(client, run_id)
    except (CoordinatorError, json.JSONDecodeError) as exc:
        print(f"AGCoord: FAILED — {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
