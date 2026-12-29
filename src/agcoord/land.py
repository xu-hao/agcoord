"""Prepare one exact head, gate it, and publish it as an indivisible job."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
import errno
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import tempfile
from typing import Callable, Mapping, Sequence, TextIO

from .batch_screen import Request, ScreeningRound
from .merge import (
    EXIT_AVOIDED,
    EXIT_HEAD_CHANGED,
    EXIT_MERGE_ERROR,
    EXIT_PR_NOT_READY,
    EXIT_PUBLISH_FAILED,
    EXIT_STALE_MAIN,
    MergePublisher,
    PullRequestMetadataClient,
    Wait,
    execute as publish,
    prepare,
)
from .overflow_image import (
    EXIT_BUILD_CONTEXT_FAILED,
    EXIT_NO_VERDICT,
    EXIT_NOT_STARTED,
    OVERFLOW_HEAD_ENV,
)

_EXECUTOR_NON_VERDICT_EXITS = {
    EXIT_BUILD_CONTEXT_FAILED,
    EXIT_NOT_STARTED,
    EXIT_NO_VERDICT,
}


PhaseChanged = Callable[[str, int | None], None]
HeadChanged = Callable[[str, str], None]
ReuseGate = Callable[[], str | None]
HostPreflightFailed = Callable[[int], None]
HOST_PREFLIGHT_FAILED = "host-preflight-failed"


def _command(value: Sequence[str]) -> list[str]:
    selected = list(value)
    if (
        not selected
        or not isinstance(selected[0], str)
        or not selected[0]
        or "\0" in selected[0]
        or not all(
            isinstance(argument, str) and "\0" not in argument
            for argument in selected[1:]
        )
    ):
        raise ValueError(
            "gate command needs a non-empty executable and NUL-free string arguments"
        )
    return selected


def _environment(value: Mapping[str, str]) -> dict[str, str]:
    selected = dict(value)
    if not all(
        isinstance(name, str)
        and name
        and "=" not in name
        and "\0" not in name
        and isinstance(content, str)
        and "\0" not in content
        for name, content in selected.items()
    ):
        raise ValueError("gate environment must map valid string names to string values")
    return selected


def _shell_status(returncode: int) -> int:
    return 128 + abs(returncode) if returncode < 0 else returncode


def _run_gate(
    command: list[str],
    *,
    checkout: Path,
    environment: dict[str, str],
    out: TextIO,
) -> int:
    previous_term = signal.getsignal(signal.SIGTERM)
    previous_int = signal.getsignal(signal.SIGINT)
    try:
        # Every gate invocation needs its own reading, including a failed exec/import.
        for key in ("AGCOORD_OVERFLOW_READING", "AGCOORD_OVERFLOW_PREPARATION"):
            if reading_path := environment.get(key):
                Path(reading_path).unlink(missing_ok=True)
        out.flush()
        try:
            out.fileno()
            use_pipe = False
        except (AttributeError, OSError):
            use_pipe = True
        signal.signal(signal.SIGTERM, lambda _sig, _frame: None)
        signal.signal(signal.SIGINT, lambda _sig, _frame: None)
        if use_pipe:
            completed = subprocess.run(
                command,
                cwd=checkout,
                env=environment,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                check=False,
            )
            out.write(completed.stdout)
            out.flush()
        else:
            completed = subprocess.run(
                command,
                cwd=checkout,
                env=environment,
                stdout=out,
                stderr=subprocess.STDOUT,
                text=True,
                check=False,
            )
    except OSError as exc:
        print(f"Land coordinator: could not execute gate: {exc}", file=out, flush=True)
        return 127
    finally:
        signal.signal(signal.SIGTERM, previous_term)
        signal.signal(signal.SIGINT, previous_int)
    return _shell_status(completed.returncode)


def _run_host_preflight(
    command: list[str],
    *,
    checkout: Path,
    environment: dict[str, str],
    out: TextIO,
) -> int:
    previous_term = signal.getsignal(signal.SIGTERM)
    previous_int = signal.getsignal(signal.SIGINT)
    try:
        out.flush()
        try:
            out.fileno()
            use_pipe = False
        except (AttributeError, OSError):
            use_pipe = True
        signal.signal(signal.SIGTERM, lambda _sig, _frame: None)
        signal.signal(signal.SIGINT, lambda _sig, _frame: None)
        if use_pipe:
            completed = subprocess.run(
                command,
                cwd=checkout,
                env=environment,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                check=False,
            )
            out.write(completed.stdout)
            out.flush()
        else:
            completed = subprocess.run(
                command,
                cwd=checkout,
                env=environment,
                stdout=out,
                stderr=subprocess.STDOUT,
                text=True,
                check=False,
            )
    except OSError as exc:
        print(
            f"Land coordinator: could not execute host preflight: {exc}",
            file=out,
            flush=True,
        )
        return 127
    finally:
        signal.signal(signal.SIGTERM, previous_term)
        signal.signal(signal.SIGINT, previous_int)
    return _shell_status(completed.returncode)


def execute(
    request: int,
    gate_command: Sequence[str],
    *,
    checkout: str,
    branch: str,
    head_sha: str,
    environment: Mapping[str, str],
    metadata_client: PullRequestMetadataClient,
    publisher: MergePublisher,
    out: TextIO,
    err: TextIO,
    phase_changed: PhaseChanged | None = None,
    head_changed: HeadChanged | None = None,
    synchronize_target: bool = True,
    wait: Wait | None = None,
    avoid_commits: Mapping[str, str] | None = None,
    reuse_gate: ReuseGate | None = None,
    host_preflight_command: Sequence[str] | None = None,
    host_preflight_environment: Mapping[str, str] | None = None,
    host_preflight_failed: HostPreflightFailed | None = None,
) -> int:
    """Preflight, gate, and publish without releasing the caller's reservation."""
    selected = Path(checkout).expanduser().resolve()
    command = _command(gate_command)
    selected_environment = _environment(environment)
    preflight_command = (
        _command(host_preflight_command)
        if host_preflight_command is not None
        else None
    )
    selected_preflight_environment = (
        _environment(host_preflight_environment)
        if host_preflight_environment is not None
        else dict(selected_environment)
    )
    changed = phase_changed or (lambda _phase, _gate_status: None)
    retargeted = head_changed or (lambda _old_head, _new_head: None)

    changed("preflight", None)
    avoided = dict(avoid_commits or {})
    if avoided:
        print(
            "Land coordinator: avoiding "
            f"{len(avoided)} commit(s): "
            + ", ".join(f"{sha} ({reason})" for sha, reason in avoided.items()),
            file=out,
            flush=True,
        )
        refusal = _avoided_refusal(
            selected,
            request=request,
            metadata_client=metadata_client,
            heads={"request head": head_sha},
            avoided=avoided,
            out=out,
            err=err,
        )
        if refusal is not None:
            return refusal
    status, effective_head = prepare(
        request,
        checkout=str(selected),
        branch=branch,
        head_sha=head_sha,
        metadata_client=metadata_client,
        publisher=publisher,
        out=out,
        err=err,
        synchronize_target=synchronize_target,
        allow_detached=True,
        head_changed=retargeted,
        wait=wait,
        avoid_commits=avoided or None,
    )
    if status != 0:
        return status

    if preflight_command is not None:
        print(
            f"Land coordinator: host preflight started for {effective_head}",
            file=out,
            flush=True,
        )
        preflight_status = _run_host_preflight(
            preflight_command,
            checkout=selected,
            environment=selected_preflight_environment,
            out=out,
        )
        if preflight_status != 0:
            print(
                f"Land coordinator: host preflight failed with exit status "
                f"{preflight_status}; publication was not attempted",
                file=err,
                flush=True,
            )
            if host_preflight_failed is not None:
                host_preflight_failed(preflight_status)
            return preflight_status
        print(
            f"Land coordinator: host preflight passed for {effective_head}",
            file=out,
            flush=True,
        )

    # The coordinator, not this worker, decides whether an existing receipt covers the
    # exact head preflight reached. A moved target already changed that head, so a
    # synchronized source can never match one.
    reused = reuse_gate() if reuse_gate is not None else None
    if reused is not None:
        print(
            f"Land coordinator: gate reused from {reused}; that receipt already gated "
            f"the exact head {effective_head}",
            file=out,
            flush=True,
        )
    else:
        changed("gating", None)
        print(f"Land coordinator: gate started for {effective_head}", file=out, flush=True)
        gate_env = dict(selected_environment)
        if OVERFLOW_HEAD_ENV in gate_env:
            gate_env[OVERFLOW_HEAD_ENV] = effective_head
        gate_status = _run_gate(
            command,
            checkout=selected,
            environment=gate_env,
            out=out,
        )
        if gate_status != 0:
            try:
                changed("gating", gate_status)
            except Exception:
                if gate_status not in _EXECUTOR_NON_VERDICT_EXITS:
                    raise
            if gate_status not in _EXECUTOR_NON_VERDICT_EXITS:
                print(
                    f"Land coordinator: gate failed with exit status {gate_status}; "
                    "publication was not attempted",
                    file=err,
                    flush=True,
                )
            return gate_status

    if avoided:
        refusal = _avoided_refusal(
            selected,
            request=request,
            metadata_client=metadata_client,
            heads={"gated head": effective_head},
            avoided=avoided,
            out=out,
            err=err,
        )
        if refusal is not None:
            return refusal

    # The durable transition is also the cancellation boundary. Once it succeeds, the
    # coordinator must observe the authenticated publication through an exact result.
    changed("publishing", 0)
    print("Land coordinator: gate passed; publishing exact head", file=out, flush=True)
    return publish(
        request,
        checkout=str(selected),
        branch=branch,
        head_sha=effective_head,
        allow_detached=True,
        metadata_client=metadata_client,
        publisher=publisher,
        out=out,
        err=err,
    )


def _avoided_refusal(
    checkout: Path,
    *,
    request: int,
    metadata_client: PullRequestMetadataClient,
    heads: Mapping[str, str],
    avoided: Mapping[str, str],
    out: TextIO,
    err: TextIO,
) -> int | None:
    """Refuse when a named head or the current target reaches an avoided commit.

    The target is re-read from the remote every time, so a commit re-imported after an
    earlier check is still caught before publication.
    """
    from .avoid import reachable_avoided
    from .queue import CoordinatorError

    try:
        base = str(metadata_client.pull_request(request)["base_ref"])
        fetched = subprocess.run(
            ["git", "-C", str(checkout), "fetch", "--quiet", "origin", f"refs/heads/{base}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
        )
        if fetched.returncode != 0:
            detail = fetched.stderr.strip() or f"exit {fetched.returncode}"
            print(
                f"Land coordinator: REFUSED (merge-error) — cannot read target {base} "
                f"for the avoided-commit check: {detail}",
                file=err,
                flush=True,
            )
            return EXIT_MERGE_ERROR
        subjects = {**heads, f"current {base}": "FETCH_HEAD"}
        reported_unknown = False
        for description, revision in subjects.items():
            reachable, unknown = reachable_avoided(checkout, revision, avoided)
            if unknown and not reported_unknown:
                reported_unknown = True
                print(
                    "Land coordinator: avoided commit(s) unknown to this repository, "
                    "treated as unreachable: " + ", ".join(unknown),
                    file=out,
                    flush=True,
                )
            if reachable:
                sha = reachable[0]
                print(
                    f"Land coordinator: REFUSED (avoided-commit) — {description} reaches "
                    f"avoided commit {sha} ({avoided[sha]}); rebuild the request as a "
                    f"fresh branch from the current {base} and rerun the full gate",
                    file=err,
                    flush=True,
                )
                return EXIT_AVOIDED
    except (CoordinatorError, KeyError, TypeError) as exc:
        print(
            f"Land coordinator: REFUSED (merge-error) — avoided-commit check failed: {exc}",
            file=err,
            flush=True,
        )
        return EXIT_MERGE_ERROR
    return None


def _git_batch(checkout: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(checkout), *arguments],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )


def _is_git_ancestor(checkout: Path, ancestor: str, descendant: str) -> bool:
    result = _git_batch(checkout, "merge-base", "--is-ancestor", ancestor, descendant)
    return result.returncode == 0


def _avoid_refusal_for_heads(
    checkout: Path,
    *,
    heads: Mapping[str, str],
    avoided: Mapping[str, str],
) -> tuple[str, str, str] | None:
    if not avoided:
        return None
    from .avoid import reachable_avoided

    for label, revision in heads.items():
        reachable, _unknown = reachable_avoided(checkout, revision, avoided)
        if reachable:
            sha = reachable[0]
            return label, sha, avoided[sha]
    return None


def _largest_power_of_two_le(value: int) -> int:
    if value <= 1:
        return 1
    return 1 << (value.bit_length() - 1)


def _largest_power_of_two_lt(value: int) -> int:
    if value <= 2:
        return 1
    return _largest_power_of_two_le(value - 1)


def _can_enlarge_claim(total: int, waiting: int, limit: int) -> bool:
    """Whether ``waiting`` more requests could lift the power-of-two claim above ``total``."""
    return _largest_power_of_two_le(min(total + waiting, limit)) > total


BATCH_ATTRIBUTION_FILE_ENV = "AGCOORD_BATCH_ATTRIBUTION_FILE"
ATTRIBUTION_FORMAT = "agcoord-failure-attribution-v1"
MAX_ATTRIBUTION_BYTES = 4 * 1024 * 1024
MAX_ATTRIBUTION_FAILURES = 10_000


def _validate_canonical_repo_path(value: object, *, checkout: Path) -> str | None:
    if (
        not isinstance(value, str)
        or not value
        or "\0" in value
        or "\\" in value
        or value.startswith("/")
        or value.endswith("/")
    ):
        return None
    segments = value.split("/")
    if any(not seg or seg in {".", ".."} for seg in segments):
        return None
    current = checkout
    for seg in segments:
        current = current / seg
        try:
            st = os.lstat(current)
        except OSError:
            break
        if stat.S_ISLNK(st.st_mode):
            return None
    return value


def _load_failure_attribution(
    path: Path,
    *,
    checkout: Path,
    err: TextIO,
) -> list[tuple[str, tuple[str, ...]]] | None:
    if os.path.islink(path.parent):
        print(
            "Land coordinator: ignoring failure attribution receipt inside symlinked parent",
            file=err,
            flush=True,
        )
        return None
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return None
    except OSError as exc:
        print(
            f"Land coordinator: ignoring unreadable failure attribution receipt: {exc}",
            file=err,
            flush=True,
        )
        return None
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        print(
            "Land coordinator: ignoring non-regular or symlinked failure attribution receipt",
            file=err,
            flush=True,
        )
        return None
    if st.st_size == 0:
        return None
    if st.st_size > MAX_ATTRIBUTION_BYTES:
        print(
            f"Land coordinator: ignoring oversized failure attribution receipt ({st.st_size} bytes)",
            file=err,
            flush=True,
        )
        return None

    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_CLOEXEC", 0)
    try:
        fd = os.open(path, flags)
    except OSError as exc:
        if exc.errno != errno.ENOENT:
            print(
                f"Land coordinator: ignoring failure attribution receipt ({exc})",
                file=err,
                flush=True,
            )
        return None
    try:
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, 65536)
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_ATTRIBUTION_BYTES:
                print(
                    "Land coordinator: ignoring oversized failure attribution receipt",
                    file=err,
                    flush=True,
                )
                return None
            chunks.append(chunk)
        raw_bytes = b"".join(chunks)
    finally:
        os.close(fd)

    if not raw_bytes:
        return None
    try:
        document = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        print(
            f"Land coordinator: ignoring malformed failure attribution receipt: {exc}",
            file=err,
            flush=True,
        )
        return None
    if (
        not isinstance(document, dict)
        or set(document) != {"format", "failures"}
        or document.get("format") != ATTRIBUTION_FORMAT
    ):
        print(
            "Land coordinator: ignoring failure attribution receipt with invalid envelope",
            file=err,
            flush=True,
        )
        return None
    raw_failures = document.get("failures")
    if (
        not isinstance(raw_failures, list)
        or not raw_failures
        or len(raw_failures) > MAX_ATTRIBUTION_FAILURES
    ):
        return None

    parsed: list[tuple[str, tuple[str, ...]]] = []
    for entry in raw_failures:
        if not isinstance(entry, dict) or set(entry) != {"unit", "causal_paths"}:
            print(
                "Land coordinator: ignoring failure attribution receipt with invalid failure entry",
                file=err,
                flush=True,
            )
            return None
        unit = entry.get("unit")
        causal_raw = entry.get("causal_paths")
        if (
            not isinstance(unit, str)
            or not unit.strip()
            or "\0" in unit
            or "\n" in unit
            or "\r" in unit
            or not isinstance(causal_raw, list)
        ):
            print(
                "Land coordinator: ignoring failure attribution receipt with invalid unit or causal_paths",
                file=err,
                flush=True,
            )
            return None
        validated_paths: list[str] = []
        for raw_p in causal_raw:
            canonical = _validate_canonical_repo_path(raw_p, checkout=checkout)
            if canonical is None:
                print(
                    f"Land coordinator: ignoring failure attribution receipt with non-canonical path {raw_p!r}",
                    file=err,
                    flush=True,
                )
                return None
            if canonical not in validated_paths:
                validated_paths.append(canonical)
        parsed.append((unit.strip(), tuple(validated_paths)))
    return parsed


def _local_image_gate(
    command: list[str], environment: dict[str, str], attribution: Path | None
) -> tuple[list[str], dict[str, str]]:
    """Give a batch's local-image executor its own scratch, and the attribution file if any.

    The image mounts the gate's whole scratch directory at ``/tmp``.  The attribution file is in
    this worker's, so the gate gets a directory beside it, through which the file cannot be
    replaced.
    """
    environment = dict(environment)
    if scratch := environment.get("TMPDIR"):
        gate_scratch = Path(scratch) / "local-image-gate"
        gate_scratch.mkdir(mode=0o700, exist_ok=True)
        environment.update(dict.fromkeys(("TMPDIR", "TMP", "TEMP"), str(gate_scratch)))
    if attribution is not None:
        # The broker starts the executor as `<python> -m agcoord.local_image OPTIONS -- GATE`.
        command = [*command[:3], "--batch-attribution-file", str(attribution), *command[3:]]
    return command, environment


def _member_changed_paths(checkout: Path, base_sha: str, head_sha: str) -> tuple[str, ...]:
    res = _git_batch(checkout, "diff", "--name-only", "-z", f"{base_sha}...{head_sha}")
    if res.returncode != 0:
        return ()
    return tuple(item for item in res.stdout.split("\0") if item)


def _attribute_batch_failures(
    checkout: Path,
    t0_sha: str,
    merged: list[tuple[_BatchMember, str]],
    failures: list[tuple[str, tuple[str, ...]]],
) -> list[tuple[_BatchMember, list[str]]]:
    changed_by_run = {
        member.run_id: _member_changed_paths(checkout, t0_sha, member.expected_head_sha)
        for member, _tree in merged
    }
    blamed_units: dict[str, list[str]] = {}
    for unit, causal_paths in failures:
        if not causal_paths:
            continue
        matching = [
            member
            for member, _tree in merged
            if any(
                ch == cp or ch.startswith(f"{cp}/")
                for ch in changed_by_run[member.run_id]
                for cp in causal_paths
            )
        ]
        if len(matching) == 1:
            culprit = matching[0]
            units_for_culprit = blamed_units.setdefault(culprit.run_id, [])
            if unit not in units_for_culprit:
                units_for_culprit.append(unit)
    culprits = [
        (member, blamed_units[member.run_id])
        for member, _tree in merged
        if member.run_id in blamed_units
    ]
    if not culprits:
        return []
    if len(culprits) >= len(merged):
        culprits = culprits[:-1]
    return culprits


@dataclass
class _BatchMember:
    run_id: str
    pull_request: int
    branch: str
    expected_head_sha: str
    is_leader: bool
    target_sync: bool
    reuse_full: bool
    avoid_commits: dict[str, str]
    deductive_bisect: bool = True
    phase: str = "preflight"
    gate_exit_status: int | None = None
    title: str = ""


def _resolve_local_image_id(
    checkout: Path, *, state_dir: Path, err: TextIO | None = None
) -> str | None:
    """Resolve the 64-hex content ID for ``checkout``'s declared image, or None on error."""
    from .image_store import StepFailed, resolve_image_id
    from .overflow_image import ExecutorError

    def say(message: str) -> None:
        if err is not None:
            print(f"Land coordinator: {message}", file=err, flush=True)

    try:
        return resolve_image_id(checkout, state_dir=state_dir, say=say)
    except (ExecutorError, StepFailed, OSError, subprocess.TimeoutExpired) as exc:
        if err is not None:
            print(
                f"Land coordinator: cannot resolve local image ID for --reuse-full ({exc}); "
                "running gate instead",
                file=err,
                flush=True,
            )
        return None


class _BatchRunner:
    """Coordinate batch formation, combined gating, atomic publication, and binary bisect."""

    def __init__(
        self,
        *,
        client: object,
        leader_run_id: str,
        worker_pid: int,
        checkout: Path,
        gate_command: list[str],
        environment: dict[str, str],
        metadata_client: PullRequestMetadataClient,
        publisher: MergePublisher,
        out: TextIO,
        err: TextIO,
        local_image: bool = False,
        host_preflight_command: list[str] | None = None,
        host_preflight_environment: dict[str, str] | None = None,
    ) -> None:
        self.client = client
        self.leader_run_id = leader_run_id
        self.worker_pid = worker_pid
        self.checkout = checkout
        self.gate_command = gate_command
        self.environment = environment
        self.metadata_client = metadata_client
        self.publisher = publisher
        self.out = out
        self.err = err
        self.local_image = local_image
        self.host_preflight_command = host_preflight_command
        self.host_preflight_environment = (
            dict(host_preflight_environment)
            if host_preflight_environment is not None
            else dict(environment)
        )
        self.leader_cancelled = False
        self.batch_aborted = False
        self.leader_outcome: tuple[int, int | None, str | None] | None = None

    def _slice_local_image_entered(self, members: list[_BatchMember]) -> bool:
        """Whether the broker recorded ``stage == "enter"`` for every member of this slice."""
        if not self.local_image or not members:
            return False
        try:
            payload = self.client.batch_status(
                self.leader_run_id,
                worker_pid=self.worker_pid,
            )
        except Exception:
            return False
        stages = {
            str(entry["run_id"]): entry.get("local_image_stage")
            for entry in payload.get("members", ())
            if isinstance(entry, dict) and "run_id" in entry
        }
        return all(stages.get(member.run_id) == "enter" for member in members)

    def _poll_cancellations(
        self, members: list[_BatchMember]
    ) -> list[_BatchMember]:
        status_payload = self.client.batch_status(
            self.leader_run_id,
            worker_pid=self.worker_pid,
        )
        if status_payload.get("cancel_requested"):
            self.leader_cancelled = True
            return []
        cancelled_ids = {
            str(entry["run_id"])
            for entry in status_payload["members"]
            if entry.get("cancel_requested")
        }
        remaining: list[_BatchMember] = []
        for member in members:
            if member.run_id in cancelled_ids:
                self._finalize_member(member, 130, "cancelled", None)
            else:
                remaining.append(member)
        return remaining

    def _advance_phase(
        self,
        member: _BatchMember,
        phase: str,
        gate_exit_status: int | None,
    ) -> None:
        if (
            member.phase == phase
            and (
                gate_exit_status is None
                or member.gate_exit_status == gate_exit_status
            )
        ):
            return
        if member.is_leader:
            self.client.update_land_phase(
                self.leader_run_id,
                phase=phase,
                gate_exit_status=gate_exit_status,
                worker_pid=self.worker_pid,
            )
        else:
            self.client.update_batch_member_phase(
                self.leader_run_id,
                member_run_id=member.run_id,
                phase=phase,
                gate_exit_status=gate_exit_status,
                worker_pid=self.worker_pid,
            )
        member.phase = phase
        if gate_exit_status is not None:
            member.gate_exit_status = gate_exit_status

    def _finalize_member(
        self,
        member: _BatchMember,
        exit_status: int,
        failure_reason: str | None,
        gate_exit_status: int | None,
    ) -> None:
        if member.is_leader:
            if failure_reason == HOST_PREFLIGHT_FAILED:
                self.leader_outcome = (exit_status, None, HOST_PREFLIGHT_FAILED)
                return
            if (
                member.phase == "gating"
                and member.gate_exit_status is None
                and exit_status != 0
            ):
                resolved_gate = gate_exit_status if gate_exit_status is not None else 0
                self._advance_phase(member, "gating", resolved_gate)
                self.leader_outcome = (exit_status, resolved_gate, failure_reason)
                return
            self.leader_outcome = (exit_status, gate_exit_status, failure_reason)
            return
        from .queue import CoordinatorError

        try:
            self.client.finish_batch_member(
                self.leader_run_id,
                member_run_id=member.run_id,
                exit_status=exit_status,
                worker_pid=self.worker_pid,
                failure_reason=failure_reason,
                gate_exit_status=gate_exit_status,
            )
        except CoordinatorError as exc:
            if exc.code != "broker-batch-log-unavailable":
                raise
            print(
                f"Land coordinator: deferred batch member {member.run_id} ({exc.code}) — {exc}",
                file=self.err,
                flush=True,
            )

    def _fetch_remote_refs(
        self,
        target_branch: str,
        members: list[_BatchMember],
    ) -> tuple[str, dict[str, str]]:
        refs = [f"refs/heads/{target_branch}", *(f"refs/heads/{m.branch}" for m in members)]
        fetched = _git_batch(self.checkout, "fetch", "--quiet", "--no-tags", "origin", *refs)
        if fetched.returncode != 0:
            raise RuntimeError(
                fetched.stderr.strip() or f"git fetch failed with {fetched.returncode}"
            )
        ls = _git_batch(self.checkout, "ls-remote", "origin", *refs)
        if ls.returncode != 0:
            raise RuntimeError(
                ls.stderr.strip() or f"git ls-remote failed with {ls.returncode}"
            )
        remote_heads: dict[str, str] = {}
        for line in ls.stdout.splitlines():
            parts = line.split()
            if len(parts) == 2:
                remote_heads[parts[1]] = parts[0].lower()
        target_key = f"refs/heads/{target_branch}"
        t0_sha = remote_heads.get(target_key)
        if not t0_sha:
            raise RuntimeError(f"missing remote target branch {target_branch}")
        return t0_sha, remote_heads

    def _validate_member(
        self,
        member: _BatchMember,
        *,
        target_branch: str,
        t0_sha: str,
        remote_heads: Mapping[str, str],
        check_target_sync: bool,
    ) -> tuple[int, str] | None:
        try:
            pr = self.metadata_client.pull_request(member.pull_request)
        except Exception as exc:
            print(
                f"Land coordinator: REFUSED (merge-error) for PR #{member.pull_request} — {exc}",
                file=self.err,
                flush=True,
            )
            return EXIT_MERGE_ERROR, "merge-error"
        if (
            pr.get("state") != "OPEN"
            or pr.get("is_draft")
            or not pr.get("same_repository")
            or pr.get("base_ref") != target_branch
            or pr.get("head_ref") != member.branch
        ):
            print(
                f"Land coordinator: REFUSED (pr-not-ready) — PR #{member.pull_request} "
                "is no longer an open same-repository request on its target branch",
                file=self.err,
                flush=True,
            )
            return EXIT_PR_NOT_READY, "pr-not-ready"
        member.title = str(pr.get("title") or f"Pull request #{member.pull_request}")
        pr_head = str(pr.get("head_sha") or "").lower()
        remote_branch_sha = remote_heads.get(f"refs/heads/{member.branch}", "")
        if (
            pr_head != member.expected_head_sha.lower()
            or (remote_branch_sha and remote_branch_sha != member.expected_head_sha.lower())
        ):
            print(
                f"Land coordinator: REFUSED (head-changed) — PR #{member.pull_request} moved "
                f"from {member.expected_head_sha} to {pr_head or remote_branch_sha}",
                file=self.err,
                flush=True,
            )
            return EXIT_HEAD_CHANGED, "head-changed"
        if check_target_sync and not member.target_sync and not _is_git_ancestor(
            self.checkout, t0_sha, member.expected_head_sha
        ):
            print(
                f"Land coordinator: REFUSED (stale-main) — target {target_branch} at {t0_sha} "
                f"is not an ancestor of PR #{member.pull_request} and target sync is disabled",
                file=self.err,
                flush=True,
            )
            return EXIT_STALE_MAIN, "stale-main"
        avoided_hit = _avoid_refusal_for_heads(
            self.checkout,
            heads={
                f"request #{member.pull_request}": member.expected_head_sha,
                f"target {target_branch}": t0_sha,
            },
            avoided=member.avoid_commits,
        )
        if avoided_hit is not None:
            desc, sha, reason = avoided_hit
            print(
                f"Land coordinator: REFUSED (avoided-commit) — {desc} reaches avoided "
                f"commit {sha} ({reason})",
                file=self.err,
                flush=True,
            )
            return EXIT_AVOIDED, "avoided-commit"
        return None

    def _sequential_merge_slice(
        self,
        t0_sha: str,
        members: list[_BatchMember],
    ) -> tuple[list[tuple[_BatchMember, str]], str, list[dict[str, str]]]:
        for cmd in (
            ("update-ref", "--no-deref", "HEAD", t0_sha),
            ("reset", "--hard", t0_sha),
            ("clean", "-ffd"),
        ):
            res = _git_batch(self.checkout, *cmd)
            if res.returncode != 0:
                raise RuntimeError(res.stderr.strip() or f"git {' '.join(cmd)} failed")
        prev_tip = t0_sha
        merged: list[tuple[_BatchMember, str]] = []
        dropped: list[dict[str, str]] = []
        for member in members:
            merge_res = _git_batch(
                self.checkout,
                "-c",
                "user.name=AGCoord",
                "-c",
                "user.email=agcoord@localhost",
                "merge",
                "--no-ff",
                "--no-gpg-sign",
                "-m",
                f"Batch merge PR #{member.pull_request}",
                member.expected_head_sha,
            )
            if merge_res.returncode != 0:
                _git_batch(self.checkout, "merge", "--abort")
                _git_batch(self.checkout, "reset", "--hard", prev_tip)
                _git_batch(self.checkout, "clean", "-ffd")
                print(
                    f"Land coordinator: REFUSED (merge-error) — PR #{member.pull_request} "
                    f"({member.branch}) conflicted with batch base {prev_tip}",
                    file=self.err,
                    flush=True,
                )
                dropped.append({"run_id": member.run_id, "reason": "merge-conflict"})
                self._finalize_member(member, EXIT_MERGE_ERROR, "merge-error", None)
                continue
            tip_res = _git_batch(self.checkout, "rev-parse", "HEAD")
            tree_res = _git_batch(self.checkout, "rev-parse", "HEAD^{tree}")
            if tip_res.returncode != 0 or tree_res.returncode != 0:
                raise RuntimeError("cannot resolve batch merge tip or tree")
            prev_tip = tip_res.stdout.strip()
            merged.append((member, tree_res.stdout.strip()))
        return merged, prev_tip, dropped

    def _publish_slice(
        self,
        target_branch: str,
        t0_sha: str,
        merged: list[tuple[_BatchMember, str]],
        *,
        step: int,
        dropped: list[dict[str, str]],
        gate_reused_from: str | None = None,
    ) -> bool:
        slice_members = [member for member, _tree in merged]
        remaining_after_cancel = self._poll_cancellations(slice_members)
        if self.leader_cancelled:
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                step=step,
                gate_reused_from=gate_reused_from,
                gate_exit_status=0,
                outcome="cancelled",
            )
            return False
        if len(remaining_after_cancel) != len(slice_members):
            remaining_ids = {member.run_id for member in remaining_after_cancel}
            updated_dropped = [
                *dropped,
                *(
                    {"run_id": member.run_id, "reason": "cancelled"}
                    for member in slice_members
                    if member.run_id not in remaining_ids
                ),
            ]
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                step=step,
                gate_reused_from=gate_reused_from,
                gate_exit_status=0,
                dropped=updated_dropped,
                outcome="cancelled",
            )
            self.bisect_and_land(target_branch, remaining_after_cancel)
            return False

        try:
            current_t0, remote_heads = self._fetch_remote_refs(
                target_branch, slice_members
            )
        except Exception as exc:
            print(
                f"Land coordinator: REFUSED (merge-error) — {exc}",
                file=self.err,
                flush=True,
            )
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                step=step,
                gate_reused_from=gate_reused_from,
                gate_exit_status=0,
                outcome="merge-error",
            )
            for member in slice_members:
                self._finalize_member(member, EXIT_MERGE_ERROR, "merge-error", None)
            return False

        if current_t0 != t0_sha:
            print(
                f"Land coordinator: REFUSED (stale-main) — target {target_branch} advanced from "
                f"{t0_sha} to {current_t0} during batch gate",
                file=self.err,
                flush=True,
            )
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                step=step,
                gate_reused_from=gate_reused_from,
                gate_exit_status=0,
                outcome="stale-main",
            )
            for member in slice_members:
                self._finalize_member(member, EXIT_STALE_MAIN, "stale-main", None)
            return False

        clean_members: list[_BatchMember] = []
        post_gate_dropped: list[dict[str, str]] = []
        bad_failures: list[tuple[_BatchMember, int, str]] = []
        for member in slice_members:
            failure = self._validate_member(
                member,
                target_branch=target_branch,
                t0_sha=t0_sha,
                remote_heads=remote_heads,
                check_target_sync=False,
            )
            if failure is not None:
                exit_code, reason = failure
                post_gate_dropped.append({"run_id": member.run_id, "reason": reason})
                bad_failures.append((member, exit_code, reason))
            else:
                clean_members.append(member)
        if bad_failures:
            reasons = {item["reason"] for item in post_gate_dropped}
            step_outcome = (
                next(iter(reasons)) if len(reasons) == 1 else "preflight-failed"
            )
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                step=step,
                gate_reused_from=gate_reused_from,
                gate_exit_status=0,
                dropped=[*dropped, *post_gate_dropped],
                outcome=step_outcome,
            )
            for member, exit_code, reason in bad_failures:
                self._finalize_member(member, exit_code, reason, None)
            if clean_members:
                self.bisect_and_land(target_branch, clean_members)
            return False

        for member in slice_members:
            self._advance_phase(member, "publishing", 0)

        try:
            parent_sha = t0_sha
            ref_updates: list[dict[str, object]] = []
            for member, tree_sha in merged:
                title = member.title or f"Pull request #{member.pull_request}"
                message = f"Merge pull request #{member.pull_request} from {member.branch}\n\n{title}\n"
                created = self.publisher.create_merge_commit(
                    message=message,
                    tree_sha=tree_sha,
                    parent_shas=(parent_sha, member.expected_head_sha),
                )
                parent_sha = str(created["sha"])
                ref_updates.append(
                    {
                        "name": f"refs/heads/{member.branch}",
                        "before_oid": member.expected_head_sha,
                        "after_oid": member.expected_head_sha,
                        "force": False,
                    }
                )
            all_updates = (
                {
                    "name": f"refs/heads/{target_branch}",
                    "before_oid": t0_sha,
                    "after_oid": parent_sha,
                    "force": False,
                },
                *ref_updates,
            )
            self.publisher.update_refs(all_updates)
        except Exception as exc:
            print(
                f"Land coordinator: REFUSED (publish-failed) — atomic batch update rejected: {exc}",
                file=self.err,
                flush=True,
            )
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                step=step,
                gate_reused_from=gate_reused_from,
                gate_exit_status=0,
                outcome="publish-failed",
            )
            for member in slice_members:
                self._finalize_member(member, EXIT_PUBLISH_FAILED, "publish-failed", 0)
            return False

        self.client.record_batch_step(
            self.leader_run_id,
            worker_pid=self.worker_pid,
            step=step,
            gate_reused_from=gate_reused_from,
            gate_exit_status=0,
            outcome="published",
            published_sha=parent_sha,
        )
        prs = ", ".join(f"#{member.pull_request}" for member in slice_members)
        print(
            f"Land coordinator: batch published {prs} onto {target_branch} at {parent_sha}",
            file=self.out,
            flush=True,
        )
        for member in slice_members:
            self._finalize_member(member, 0, None, 0)
        return not dropped

    def _handle_mid_slice_cancellation(
        self,
        *,
        step: int,
        slice_members: list[_BatchMember],
        dropped: list[dict[str, str]],
    ) -> list[_BatchMember] | None:
        """Poll cancellations mid-slice; return remaining members to re-slice, or None."""
        remaining = self._poll_cancellations(slice_members)
        if self.leader_cancelled:
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                step=step,
                outcome="cancelled",
            )
            return []
        if len(remaining) == len(slice_members):
            return None
        remaining_ids = {member.run_id for member in remaining}
        updated_dropped = [
            *dropped,
            *(
                {"run_id": member.run_id, "reason": "cancelled"}
                for member in slice_members
                if member.run_id not in remaining_ids
            ),
        ]
        self.client.record_batch_step(
            self.leader_run_id,
            worker_pid=self.worker_pid,
            step=step,
            dropped=updated_dropped,
            outcome="cancelled",
        )
        return remaining

    def _try_reuse_singleton(
        self, t0_sha: str, merged: list[tuple[_BatchMember, str]]
    ) -> str | None:
        if not (
            len(merged) == 1
            and merged[0][0].reuse_full
            and _is_git_ancestor(self.checkout, t0_sha, merged[0][0].expected_head_sha)
        ):
            return None
        singleton = merged[0][0]
        reuse_image_id: str | None = None
        if self.local_image:
            reuse_image_id = _resolve_local_image_id(
                self.checkout, state_dir=self.client.paths.state_dir, err=self.err
            )
            if reuse_image_id is None:
                return None
        if singleton.is_leader:
            return self.client.reuse_gate(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                image_id=reuse_image_id,
            )
        return self.client.reuse_batch_member_gate(
            self.leader_run_id,
            member_run_id=singleton.run_id,
            worker_pid=self.worker_pid,
            image_id=reuse_image_id,
        )

    def _run_slice_host_preflight(
        self,
        merged: list[tuple[_BatchMember, str]],
        combined_tip: str,
    ) -> tuple[int, list[tuple[str, tuple[str, ...]]] | None]:
        assert self.host_preflight_command is not None
        pr_list = ", ".join(f"#{member.pull_request}" for member, _tree in merged)
        print(
            f"Land coordinator: host preflight started for {len(merged)} PR(s) ({pr_list}) "
            f"at {combined_tip}",
            file=self.out,
            flush=True,
        )
        base_env = {
            k: v
            for k, v in self.host_preflight_environment.items()
            if k not in {BATCH_ATTRIBUTION_FILE_ENV, "AGCOORD_PLACEMENT_SHAPE"}
            and not k.startswith("AGCOORD_OVERFLOW_")
        }
        attr_tmpdir = (
            tempfile.TemporaryDirectory(prefix="agcoord-host-preflight-attr-")
            if len(merged) >= 2
            else None
        )
        parsed_attribution: list[tuple[str, tuple[str, ...]]] | None = None
        try:
            preflight_env = dict(base_env)
            attr_path: Path | None = None
            if attr_tmpdir is not None:
                attr_path = Path(attr_tmpdir.name) / "attribution.json"
                fd = os.open(
                    attr_path,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                    0o600,
                )
                os.close(fd)
                preflight_env[BATCH_ATTRIBUTION_FILE_ENV] = str(attr_path)
            preflight_status = _run_host_preflight(
                self.host_preflight_command,
                checkout=self.checkout,
                environment=preflight_env,
                out=self.out,
            )
            if preflight_status != 0 and attr_path is not None:
                parsed_attribution = _load_failure_attribution(
                    attr_path,
                    checkout=self.checkout,
                    err=self.err,
                )
            elif preflight_status == 0:
                print(
                    f"Land coordinator: host preflight passed for {len(merged)} PR(s) "
                    f"({pr_list}) at {combined_tip}",
                    file=self.out,
                    flush=True,
                )
            return preflight_status, parsed_attribution
        finally:
            if attr_tmpdir is not None:
                attr_tmpdir.cleanup()

    def _run_slice_gate(
        self, merged: list[tuple[_BatchMember, str]], combined_tip: str
    ) -> tuple[int, list[tuple[str, tuple[str, ...]]] | None]:
        parsed_attribution: list[tuple[str, tuple[str, ...]]] | None = None
        base_gate_env = {
            k: v
            for k, v in self.environment.items()
            if k != BATCH_ATTRIBUTION_FILE_ENV
        }
        attr_tmpdir = (
            tempfile.TemporaryDirectory(prefix="agcoord-batch-attr-")
            if len(merged) >= 2
            else None
        )
        try:
            gate_env = dict(base_gate_env)
            if OVERFLOW_HEAD_ENV in gate_env:
                gate_env[OVERFLOW_HEAD_ENV] = combined_tip
            attr_path: Path | None = None
            if attr_tmpdir is not None:
                attr_path = Path(attr_tmpdir.name) / "attribution.json"
                fd = os.open(
                    attr_path,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                    0o600,
                )
                os.close(fd)
            gate_command = self.gate_command
            if self.local_image:
                gate_command, gate_env = _local_image_gate(
                    gate_command, gate_env, attr_path
                )
            elif attr_path is not None:
                gate_env[BATCH_ATTRIBUTION_FILE_ENV] = str(attr_path)
            gate_status = _run_gate(
                gate_command,
                checkout=self.checkout,
                environment=gate_env,
                out=self.out,
            )
            if gate_status != 0 and attr_path is not None:
                parsed_attribution = _load_failure_attribution(
                    attr_path,
                    checkout=self.checkout,
                    err=self.err,
                )
            return gate_status, parsed_attribution
        finally:
            if attr_tmpdir is not None:
                attr_tmpdir.cleanup()

    def bisect_and_land(
        self,
        target_branch: str,
        members: list[_BatchMember],
        *,
        known_bad_tree_sha: str | None = None,
        known_bad_exit_status: int | None = None,
    ) -> bool:
        if not members:
            return True
        attempted_ids = [member.run_id for member in members]
        members = self._poll_cancellations(members)
        if self.leader_cancelled:
            return False
        remaining_ids = {member.run_id for member in members}
        dropped: list[dict[str, str]] = [
            {"run_id": rid, "reason": "cancelled"}
            for rid in attempted_ids
            if rid not in remaining_ids
        ]
        if not members:
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                member_run_ids=attempted_ids,
                gated_member_run_ids=[],
                dropped=dropped,
                outcome="cancelled",
            )
            return False

        try:
            t0_sha, remote_heads = self._fetch_remote_refs(target_branch, members)
        except Exception as exc:
            print(
                f"Land coordinator: REFUSED (merge-error) — {exc}",
                file=self.err,
                flush=True,
            )
            dropped.extend(
                {"run_id": member.run_id, "reason": "merge-error"}
                for member in members
            )
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                member_run_ids=attempted_ids,
                gated_member_run_ids=[],
                dropped=dropped,
                outcome="merge-error",
            )
            for member in members:
                self._finalize_member(member, EXIT_MERGE_ERROR, "merge-error", None)
            return False

        valid_members: list[_BatchMember] = []
        preflight_failures: list[tuple[_BatchMember, int, str]] = []
        for member in members:
            failure = self._validate_member(
                member,
                target_branch=target_branch,
                t0_sha=t0_sha,
                remote_heads=remote_heads,
                check_target_sync=True,
            )
            if failure is not None:
                exit_code, reason = failure
                dropped.append({"run_id": member.run_id, "reason": reason})
                preflight_failures.append((member, exit_code, reason))
            else:
                valid_members.append(member)
        if not valid_members:
            reasons = {item["reason"] for item in dropped}
            step_outcome = (
                next(iter(reasons)) if len(reasons) == 1 else "preflight-failed"
            )
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                member_run_ids=attempted_ids,
                gated_member_run_ids=[],
                dropped=dropped,
                base_sha=t0_sha,
                outcome=step_outcome,
            )
            for member, exit_code, reason in preflight_failures:
                self._finalize_member(member, exit_code, reason, None)
            return False
        for member, exit_code, reason in preflight_failures:
            self._finalize_member(member, exit_code, reason, None)

        merged, combined_tip, merge_dropped = self._sequential_merge_slice(
            t0_sha, valid_members
        )
        dropped.extend(merge_dropped)
        if not merged:
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                member_run_ids=attempted_ids,
                gated_member_run_ids=[],
                dropped=dropped,
                base_sha=t0_sha,
                outcome="merge-conflict",
            )
            return False

        combined_tree = merged[-1][1]
        deductive_allowed = all(member.deductive_bisect for member, _tree in merged)
        if (
            known_bad_tree_sha is not None
            and not dropped
            and deductive_allowed
            and combined_tree == known_bad_tree_sha
        ):
            clean_slice = [member for member, _tree in merged]
            if len(clean_slice) == 1:
                singleton = clean_slice[0]
                deduced_exit = (
                    known_bad_exit_status
                    if known_bad_exit_status is not None and known_bad_exit_status != 0
                    else 1
                )
                self._advance_phase(singleton, "gating", deduced_exit)
                print(
                    f"Land coordinator: deduced gate failure for PR #{singleton.pull_request} "
                    "without re-running gate",
                    file=self.err,
                    flush=True,
                )
                self.client.record_batch_step(
                    self.leader_run_id,
                    worker_pid=self.worker_pid,
                    member_run_ids=attempted_ids,
                    gated_member_run_ids=[],
                    dropped=dropped,
                    base_sha=t0_sha,
                    gating_head_sha=combined_tip,
                    outcome="deduced-gate-failed",
                )
                self._finalize_member(
                    singleton, deduced_exit, "gate-failed", deduced_exit
                )
                return False

            mid = _largest_power_of_two_lt(len(clean_slice))
            left = clean_slice[:mid]
            right = clean_slice[mid:]
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                member_run_ids=attempted_ids,
                gated_member_run_ids=[],
                dropped=dropped,
                base_sha=t0_sha,
                gating_head_sha=combined_tip,
                outcome="deduced-bisected",
                split=(len(left), len(right)),
            )
            print(
                f"Land coordinator: deduced failing slice of {len(clean_slice)} PR(s); "
                f"bisecting into {len(left)} + {len(right)} without re-running gate",
                file=self.out,
                flush=True,
            )
            left_clean = self.bisect_and_land(target_branch, left)
            if self.leader_cancelled or self.batch_aborted:
                return False
            self.bisect_and_land(
                target_branch,
                right,
                known_bad_tree_sha=known_bad_tree_sha if left_clean else None,
                known_bad_exit_status=known_bad_exit_status if left_clean else None,
            )
            return False

        gated_ids = [member.run_id for member, _tree in merged]
        reused_source: str | None = None
        parsed_attribution: list[tuple[str, tuple[str, ...]]] | None = None
        failed_in_host_preflight = False

        if self.host_preflight_command is not None:
            from .queue import CoordinatorError

            slice_members = [member for member, _tree in merged]
            pr_list = ", ".join(f"#{member.pull_request}" for member, _tree in merged)
            step = self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                member_run_ids=attempted_ids,
                gated_member_run_ids=gated_ids,
                dropped=dropped,
                base_sha=t0_sha,
                gating_head_sha=combined_tip,
                outcome="running",
            )
            self.client.set_batch_slice(
                self.leader_run_id,
                gating_head_sha=combined_tip,
                member_run_ids=gated_ids,
                worker_pid=self.worker_pid,
            )
            reslice_members: list[_BatchMember] | None = None
            gate_status = 0
            try:
                preflight_status, parsed_attribution = self._run_slice_host_preflight(
                    merged, combined_tip
                )
                if preflight_status != 0:
                    gate_status = preflight_status
                    failed_in_host_preflight = True
                else:
                    reslice_members = self._handle_mid_slice_cancellation(
                        step=step,
                        slice_members=slice_members,
                        dropped=dropped,
                    )
                    if reslice_members is None:
                        try:
                            reused_source = self._try_reuse_singleton(t0_sha, merged)
                            if reused_source is not None:
                                singleton = merged[0][0]
                                singleton.phase = "gating"
                                singleton.gate_exit_status = 0
                                print(
                                    f"Land coordinator: gate reused from {reused_source} for PR #{singleton.pull_request}",
                                    file=self.out,
                                    flush=True,
                                )
                                gate_status = 0
                            else:
                                for member, _tree in merged:
                                    self._advance_phase(member, "gating", None)
                        except CoordinatorError as exc:
                            if exc.code != "broker-land-cancelled":
                                raise
                            reslice_members = self._handle_mid_slice_cancellation(
                                step=step,
                                slice_members=slice_members,
                                dropped=dropped,
                            )
                            if reslice_members is None:
                                raise
                        if reslice_members is None and reused_source is None:
                            print(
                                f"Land coordinator: batch gate started for {len(merged)} PR(s) ({pr_list}) "
                                f"at {combined_tip}",
                                file=self.out,
                                flush=True,
                            )
                            gate_status, parsed_attribution = self._run_slice_gate(
                                merged, combined_tip
                            )
            finally:
                self.client.clear_batch_slice(
                    self.leader_run_id, worker_pid=self.worker_pid
                )
            if reslice_members is not None:
                if not self.leader_cancelled and reslice_members:
                    self.bisect_and_land(target_branch, reslice_members)
                return False
        else:
            reused_source = self._try_reuse_singleton(t0_sha, merged)
            if reused_source is not None:
                singleton = merged[0][0]
                singleton.phase = "gating"
                singleton.gate_exit_status = 0
                print(
                    f"Land coordinator: gate reused from {reused_source} for PR #{singleton.pull_request}",
                    file=self.out,
                    flush=True,
                )
                step = self.client.record_batch_step(
                    self.leader_run_id,
                    worker_pid=self.worker_pid,
                    member_run_ids=attempted_ids,
                    gated_member_run_ids=gated_ids,
                    dropped=dropped,
                    base_sha=t0_sha,
                    gating_head_sha=combined_tip,
                    gate_reused_from=reused_source,
                    gate_exit_status=0,
                    outcome="running",
                )
                gate_status = 0
            else:
                for member, _tree in merged:
                    self._advance_phase(member, "gating", None)
                pr_list = ", ".join(f"#{member.pull_request}" for member, _tree in merged)
                print(
                    f"Land coordinator: batch gate started for {len(merged)} PR(s) ({pr_list}) "
                    f"at {combined_tip}",
                    file=self.out,
                    flush=True,
                )
                step = self.client.record_batch_step(
                    self.leader_run_id,
                    worker_pid=self.worker_pid,
                    member_run_ids=attempted_ids,
                    gated_member_run_ids=gated_ids,
                    dropped=dropped,
                    base_sha=t0_sha,
                    gating_head_sha=combined_tip,
                    outcome="running",
                )
                self.client.set_batch_slice(
                    self.leader_run_id,
                    gating_head_sha=combined_tip,
                    member_run_ids=gated_ids,
                    worker_pid=self.worker_pid,
                )
                try:
                    gate_status, parsed_attribution = self._run_slice_gate(
                        merged, combined_tip
                    )
                finally:
                    self.client.clear_batch_slice(
                        self.leader_run_id, worker_pid=self.worker_pid
                    )

        if gate_status == 0:
            return self._publish_slice(
                target_branch,
                t0_sha,
                merged,
                step=step,
                dropped=dropped,
                gate_reused_from=reused_source,
            )

        if (
            not failed_in_host_preflight
            and gate_status in _EXECUTOR_NON_VERDICT_EXITS
            and not (
                self.local_image
                and gate_status == EXIT_NO_VERDICT
                and self._slice_local_image_entered([member for member, _tree in merged])
            )
        ):
            if (
                self.local_image
                and gate_status == EXIT_NO_VERDICT
                and self.leader_outcome is not None
                and all(not member.is_leader for member, _tree in merged)
            ):
                try:
                    self.client.record_batch_step(
                        self.leader_run_id,
                        worker_pid=self.worker_pid,
                        step=step,
                        gate_exit_status=gate_status,
                        outcome="interrupted",
                    )
                except Exception:
                    pass
                for member, _tree in merged:
                    self._finalize_member(
                        member,
                        gate_status,
                        "local-image-unavailable",
                        gate_status,
                    )
                return False
            for member, _tree in merged:
                if member.is_leader:
                    try:
                        self._advance_phase(member, "gating", gate_status)
                    except Exception:
                        pass
            try:
                self.client.record_batch_step(
                    self.leader_run_id,
                    worker_pid=self.worker_pid,
                    step=step,
                    gate_exit_status=gate_status,
                    outcome="interrupted",
                )
            except Exception:
                pass
            # A leader the host preflight already rejected keeps that verdict when a
            # follower-only slice ends without one. The broker queues the followers again.
            if not (
                self.leader_outcome is not None
                and self.leader_outcome[2] == HOST_PREFLIGHT_FAILED
                and all(not member.is_leader for member, _tree in merged)
            ):
                self.leader_outcome = (gate_status, gate_status, None)
            self.batch_aborted = True
            return False

        status_payload = self.client.batch_status(
            self.leader_run_id,
            worker_pid=self.worker_pid,
        )
        if status_payload.get("cancel_requested"):
            self.leader_cancelled = True
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                step=step,
                gate_exit_status=gate_status,
                outcome="cancelled",
            )
            return False

        clean_slice = [member for member, _tree in merged]
        if len(clean_slice) == 1:
            singleton = clean_slice[0]
            singleton_cancelled = any(
                str(entry["run_id"]) == singleton.run_id
                and bool(entry.get("cancel_requested"))
                for entry in status_payload["members"]
            )
            if singleton_cancelled:
                self.client.record_batch_step(
                    self.leader_run_id,
                    worker_pid=self.worker_pid,
                    step=step,
                    gate_exit_status=gate_status,
                    outcome="cancelled",
                )
                self._finalize_member(singleton, 130, "cancelled", None)
                return False
            if failed_in_host_preflight:
                print(
                    f"Land coordinator: host preflight failed for PR #{singleton.pull_request} "
                    f"with exit status {gate_status}; publication was not attempted",
                    file=self.err,
                    flush=True,
                )
                self.client.record_batch_step(
                    self.leader_run_id,
                    worker_pid=self.worker_pid,
                    step=step,
                    gate_exit_status=gate_status,
                    outcome=HOST_PREFLIGHT_FAILED,
                )
                self._finalize_member(
                    singleton, gate_status, HOST_PREFLIGHT_FAILED, None
                )
                return False
            self._advance_phase(singleton, "gating", gate_status)
            print(
                f"Land coordinator: gate failed for PR #{singleton.pull_request} "
                f"with exit status {gate_status}; publication was not attempted",
                file=self.err,
                flush=True,
            )
            self.client.record_batch_step(
                self.leader_run_id,
                worker_pid=self.worker_pid,
                step=step,
                gate_exit_status=gate_status,
                outcome="gate-failed",
            )
            self._finalize_member(singleton, gate_status, "gate-failed", gate_status)
            return False

        cancelled_member_ids = {
            str(entry["run_id"])
            for entry in status_payload["members"]
            if entry.get("cancel_requested")
        }
        if parsed_attribution is not None and len(clean_slice) >= 2:
            evicted = _attribute_batch_failures(
                self.checkout,
                t0_sha,
                merged,
                parsed_attribution,
            )
            evicted = [
                (member, units)
                for member, units in evicted
                if member.run_id not in cancelled_member_ids
            ]
            if evicted:
                evicted_ids = {member.run_id for member, _units in evicted}
                remaining_slice = [
                    member
                    for member in clean_slice
                    if member.run_id not in evicted_ids
                ]
                self.client.record_batch_step(
                    self.leader_run_id,
                    worker_pid=self.worker_pid,
                    step=step,
                    gate_exit_status=gate_status,
                    outcome="attributed-gate-failed",
                    attributed=[
                        {"run_id": member.run_id, "units": units}
                        for member, units in evicted
                    ],
                )
                for culprit, units in evicted:
                    if failed_in_host_preflight:
                        print(
                            f"Land coordinator: attributed host preflight failure "
                            f"(exit {gate_status}) to PR #{culprit.pull_request} via "
                            f"{', '.join(units)}; evicting without solo gate",
                            file=self.err,
                            flush=True,
                        )
                        self._finalize_member(
                            culprit, gate_status, HOST_PREFLIGHT_FAILED, None
                        )
                    else:
                        self._advance_phase(culprit, "gating", gate_status)
                        print(
                            f"Land coordinator: attributed gate failure (exit {gate_status}) to "
                            f"PR #{culprit.pull_request} via {', '.join(units)}; evicting without solo gate",
                            file=self.err,
                            flush=True,
                        )
                        self._finalize_member(
                            culprit, gate_status, "gate-failed", gate_status
                        )
                if remaining_slice:
                    self.bisect_and_land(target_branch, remaining_slice)
                return False

        mid = _largest_power_of_two_lt(len(clean_slice))
        left = clean_slice[:mid]
        right = clean_slice[mid:]
        self.client.record_batch_step(
            self.leader_run_id,
            worker_pid=self.worker_pid,
            step=step,
            gate_exit_status=gate_status,
            outcome="bisected",
            split=(len(left), len(right)),
        )
        failure_kind = (
            "batch host preflight" if failed_in_host_preflight else "batch gate"
        )
        print(
            f"Land coordinator: {failure_kind} failed (exit {gate_status}); bisecting "
            f"{len(clean_slice)} PR(s) into {len(left)} + {len(right)}",
            file=self.out,
            flush=True,
        )
        left_clean = self.bisect_and_land(target_branch, left)
        if self.leader_cancelled or self.batch_aborted:
            return False
        next_bad_tree = (
            combined_tree
            if (left_clean and deductive_allowed and not failed_in_host_preflight)
            else None
        )
        self.bisect_and_land(
            target_branch,
            right,
            known_bad_tree_sha=next_bad_tree,
            known_bad_exit_status=gate_status if next_bad_tree is not None else None,
        )
        return False


def _merge_in_object_store(checkout: Path, base_sha: str, head_sha: str) -> str | None:
    """Return a synthetic merge tip without touching HEAD, index, or worktree."""
    if _is_git_ancestor(checkout, head_sha, base_sha):
        return base_sha
    merged = _git_batch(checkout, "merge-tree", "--write-tree", base_sha, head_sha)
    if merged.returncode != 0:
        return None
    tree_sha = merged.stdout.splitlines()[0].strip()
    committed = _git_batch(
        checkout,
        "-c",
        "user.name=AGCoord",
        "-c",
        "user.email=agcoord@localhost",
        "commit-tree",
        tree_sha,
        "-p",
        base_sha,
        "-p",
        head_sha,
        "-m",
        "Pre-claim batch merge",
    )
    return committed.stdout.strip() if committed.returncode == 0 else None


def _fetch_preclaim_heads(checkout: Path, refs: list[str]) -> dict[str, str]:
    """Fetch advertised refs independently so one disappearing peer cannot block others."""
    listed = _git_batch(checkout, "ls-remote", "origin", *refs)
    if listed.returncode != 0:
        return {}
    advertised: dict[str, str] = {}
    for line in listed.stdout.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[1] in refs:
            advertised[parts[1]] = parts[0].lower()
    fetched: dict[str, str] = {}
    for ref, sha in advertised.items():
        result = _git_batch(
            checkout,
            "fetch",
            "--quiet",
            "--no-tags",
            "--no-write-fetch-head",
            "origin",
            ref,
        )
        if result.returncode == 0:
            fetched[ref] = sha
    return fetched


def _execute_batch_if_applicable(
    *,
    args: argparse.Namespace,
    request: int,
    command: list[str],
    client: object,
    metadata_client: PullRequestMetadataClient,
    publisher: MergePublisher,
    target_sync: bool,
    avoid_commits: dict[str, str],
    gate_environment: dict[str, str],
    host_preflight_command: list[str] | None,
    host_preflight_environment: dict[str, str],
) -> tuple[int, str | None] | None:
    if not args.batch_candidates_json:
        return None
    raw_candidates = json.loads(args.batch_candidates_json)
    if not isinstance(raw_candidates, list):
        raise ValueError("batch candidates must be a list")

    from .avoid import resolve_avoid_commits

    try:
        leader_pr = metadata_client.pull_request(request)
    except Exception:
        return None
    target_branch = leader_pr.get("base_ref")
    if (
        not isinstance(target_branch, str)
        or not target_branch
        or leader_pr.get("state") != "OPEN"
        or leader_pr.get("is_draft")
        or not leader_pr.get("same_repository")
        or leader_pr.get("head_ref") != args.branch
        or str(leader_pr.get("head_sha") or "").lower() != args.head_sha.lower()
    ):
        return None
    max_batch_size = (
        _largest_power_of_two_le(int(args.batch_max_size))
        if getattr(args, "batch_max_size", None) is not None
        else 4
    )
    # Only the forge knows the target. Incompatible requests need a target lookup
    # too, but must never enter the fetch, merge or claim lists.
    status = client.batch_status(args.run_id, worker_pid=os.getpid())
    screened: dict[str, str] = {}
    for entry in status["excluded"]:
        try:
            peer = metadata_client.pull_request(entry["publication_request"])
        except Exception:
            # The target of an otherwise incompatible request is unknown.
            continue
        if peer.get("base_ref") == target_branch:
            screened[entry["run_id"]] = "excluded"

    def claim(selected: list[str]) -> list[dict[str, object]]:
        if not selected and not screened:
            return []
        return client.claim_batch(
            args.run_id,
            member_run_ids=selected,
            worker_pid=os.getpid(),
            target_branch=target_branch,
            max_batch_size=max_batch_size,
            screened=screened,
        )

    if not raw_candidates:
        claim([])
        return None

    checkout_path = Path(args.checkout).expanduser().resolve()
    refs = [
        f"refs/heads/{target_branch}",
        f"refs/heads/{args.branch}",
        *(
            f"refs/heads/{entry['branch']}"
            for entry in raw_candidates
            if isinstance(entry, dict) and isinstance(entry.get("branch"), str)
        ),
    ]
    remote_heads = _fetch_preclaim_heads(checkout_path, refs)
    t0_sha = remote_heads.get(f"refs/heads/{target_branch}")
    if (
        not t0_sha
        or remote_heads.get(f"refs/heads/{args.branch}") != args.head_sha.lower()
        or (
            not (target_sync and not args.no_target_sync)
            and not _is_git_ancestor(checkout_path, t0_sha, args.head_sha)
        )
        or _avoid_refusal_for_heads(
            checkout_path,
            heads={"leader head": args.head_sha, "target": t0_sha},
            avoided=avoid_commits,
        )
    ):
        claim([])
        return None
    acc_tip = _merge_in_object_store(checkout_path, t0_sha, args.head_sha)
    if acc_tip is None:
        claim([])
        return None

    # The target branch, never a queued request, says whether and how merges are screened.
    screening: ScreeningRound | None = ScreeningRound(
        checkout=checkout_path,
        target_branch=target_branch,
        target_sha=t0_sha,
        leader=Request(args.run_id, request, args.branch, args.head_sha.lower()),
        environment=host_preflight_environment,
        out=sys.stdout,
    )
    if not screening.open():
        screening = None
    selected: list[Request] = []
    for index, entry in enumerate(raw_candidates):
        cand_run_id = entry["run_id"]
        try:
            cand_pr_num = int(entry["publication_request"])
            cand_pr = metadata_client.pull_request(cand_pr_num)
        except Exception:
            continue
        if cand_pr.get("base_ref") != target_branch:
            continue
        screened[cand_run_id] = "readiness"
        try:
            cand_branch = str(entry["branch"])
            cand_head = str(entry["head_sha"])
            cand_opts = dict(entry.get("environment_options") or {})
            cand_avoid = resolve_avoid_commits(
                args.state_dir,
                {},
                requested=[str(s) for s in cand_opts.get("avoid", [])],
            )
        except Exception:
            continue
        if (
            cand_pr.get("state") != "OPEN"
            or cand_pr.get("is_draft")
            or not cand_pr.get("same_repository")
            or cand_pr.get("head_ref") != cand_branch
            or str(cand_pr.get("head_sha") or "").lower() != cand_head.lower()
        ):
            continue
        if (
            remote_heads.get(f"refs/heads/{cand_branch}") != cand_head.lower()
            or (
                not bool(cand_opts.get("target_sync", True))
                and not _is_git_ancestor(checkout_path, t0_sha, cand_head)
            )
            or _avoid_refusal_for_heads(
                checkout_path,
                heads={f"candidate #{cand_pr_num}": cand_head, "target": t0_sha},
                avoided=cand_avoid,
            )
        ):
            continue
        merged_tip = _merge_in_object_store(checkout_path, acc_tip, cand_head)
        if merged_tip is None:
            continue
        if len(selected) >= max_batch_size - 1 or (
            screening is not None
            and screening.closed is None
            and not _can_enlarge_claim(
                1 + len(selected), len(raw_candidates) - index, max_batch_size
            )
        ):
            screened[cand_run_id] = "size"
            continue
        addition = Request(cand_run_id, cand_pr_num, cand_branch, cand_head.lower())
        if screening is not None:
            outcome = screening.admit(addition, base_sha=acc_tip, tip=merged_tip)
            if outcome is not None:
                # An older broker can record only its general readiness reason.
                if outcome in status.get("screened_outcomes", ()):
                    screened[cand_run_id] = outcome
                continue
        acc_tip = merged_tip
        del screened[cand_run_id]
        selected.append(addition)

    if screening is not None:
        unmoved = screening.unmoved_followers()
        for item in selected[len(unmoved):]:
            screened[item.run_id] = "readiness"
        selected = unmoved

    target_total = _largest_power_of_two_le(min(1 + len(selected), max_batch_size))
    for item in selected[target_total - 1:]:
        screened[item.run_id] = "size"
    claimed = claim([item.run_id for item in selected[: target_total - 1]])
    if len(claimed) <= 1:
        return None

    batch_members: list[_BatchMember] = []
    for entry in claimed:
        opts = dict(entry.get("environment_options") or {})
        is_leader = bool(entry.get("is_leader"))
        member_avoid = (
            dict(avoid_commits)
            if is_leader
            else resolve_avoid_commits(
                args.state_dir,
                {},
                requested=[str(s) for s in opts.get("avoid", [])],
            )
        )
        member_sync = (
            (target_sync and not args.no_target_sync)
            if is_leader
            else bool(opts.get("target_sync", True))
        )
        member_reuse = (
            bool(args.reuse_full)
            if is_leader
            else bool(opts.get("reuse_full", False))
        )
        member_deductive = (
            (not bool(getattr(args, "no_deductive_bisect", False)))
            if is_leader
            else bool(opts.get("deductive_bisect", True))
        )
        batch_members.append(
            _BatchMember(
                run_id=str(entry["run_id"]),
                pull_request=int(entry["publication_request"]),
                branch=str(entry["branch"]),
                expected_head_sha=str(entry["head_sha"]),
                is_leader=is_leader,
                target_sync=member_sync,
                reuse_full=member_reuse,
                avoid_commits=member_avoid,
                deductive_bisect=member_deductive,
            )
        )

    runner = _BatchRunner(
        client=client,
        leader_run_id=args.run_id,
        worker_pid=os.getpid(),
        checkout=checkout_path,
        gate_command=_command(command),
        environment=gate_environment,
        metadata_client=metadata_client,
        publisher=publisher,
        out=sys.stdout,
        err=sys.stderr,
        local_image=bool(getattr(args, "local_image", False)),
        host_preflight_command=host_preflight_command,
        host_preflight_environment=host_preflight_environment,
    )
    runner.bisect_and_land(target_branch, batch_members)
    if runner.leader_cancelled:
        return 130, None
    if runner.leader_outcome is None:
        return EXIT_MERGE_ERROR, None
    leader_exit, _gate_exit, leader_failure_reason = runner.leader_outcome
    return leader_exit, (
        leader_failure_reason if leader_failure_reason == HOST_PREFLIGHT_FAILED else None
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="agc land worker")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--checkout", required=True)
    parser.add_argument("--branch", required=True)
    parser.add_argument("--head-sha", required=True)
    parser.add_argument("--adapter", required=True)
    parser.add_argument("--request-json", required=True)
    parser.add_argument("--no-target-sync", action="store_true")
    parser.add_argument("--reuse-full", action="store_true")
    parser.add_argument("--no-deductive-bisect", action="store_true")
    parser.add_argument("--local-image", action="store_true")
    parser.add_argument("--avoid", action="append", default=[])
    parser.add_argument("--host-preflight-command-json", default=None)
    parser.add_argument("--batch-max-size", type=int, default=None)
    parser.add_argument("--batch-candidates-json", default=None)
    parser.add_argument("gate_command", nargs=argparse.REMAINDER)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    command = list(args.gate_command)
    if command and command[0] == "--":
        command.pop(0)
    marker = os.environ.get("AGCOORD_RUN_ID")
    kind_marker = os.environ.get("AGCOORD_RUN_KIND")
    state_marker = os.environ.get("AGCOORD_STATE_DIR")
    same_state = bool(state_marker) and (
        Path(state_marker).expanduser().resolve()
        == Path(args.state_dir).expanduser().resolve()
    )
    if (
        not args.run_id.startswith("land-")
        or marker != args.run_id
        or kind_marker != "land"
        or not same_state
    ):
        print(
            "Land coordinator: REFUSED (merge-error) — the land worker requires "
            "its exact broker admission context",
            file=sys.stderr,
        )
        return EXIT_MERGE_ERROR
    if args.adapter != "github":
        print(
            f"Land coordinator: REFUSED (merge-error) — unknown adapter {args.adapter!r}",
            file=sys.stderr,
        )
        return EXIT_MERGE_ERROR
    try:
        request = json.loads(args.request_json)
    except json.JSONDecodeError as exc:
        print(
            f"Land coordinator: REFUSED (merge-error) — invalid request: {exc}",
            file=sys.stderr,
        )
        return EXIT_MERGE_ERROR

    from .avoid import resolve_avoid_commits
    from .github import GitHubMergePublisher, GitHubMetadataClient
    from .queue import (
        CoordinatorClient,
        CoordinatorError,
        LAND_GATE_ENVIRONMENT_ENV,
        LAND_TARGET_SYNC_ENV,
    )

    host_preflight_command: list[str] | None = None
    if args.host_preflight_command_json is not None:
        try:
            decoded_preflight = json.loads(args.host_preflight_command_json)
            if not isinstance(decoded_preflight, list):
                raise ValueError("host preflight command must be a JSON list")
            host_preflight_command = _command(decoded_preflight)
        except (json.JSONDecodeError, ValueError) as exc:
            print(
                f"Land coordinator: REFUSED (merge-error) — invalid host preflight command: {exc}",
                file=sys.stderr,
            )
            return EXIT_MERGE_ERROR

    # For a declared gate the broker hands over the gate's complete environment. This
    # worker and the Git and forge commands it runs keep the submitter's own.
    declared_gate = os.environ.pop(LAND_GATE_ENVIRONMENT_ENV, None)
    try:
        host_environment = _environment(
            {
                key: value
                for key, value in os.environ.items()
                if key not in {BATCH_ATTRIBUTION_FILE_ENV, "AGCOORD_PLACEMENT_SHAPE"}
                and not key.startswith("AGCOORD_OVERFLOW_")
            }
        )
        gate_environment = _environment(
            os.environ if declared_gate is None else json.loads(declared_gate)
        )
        if declared_gate is not None:
            # This worker's own scratch variables follow what was really mounted.
            for name in ("TMPDIR", "TMP", "TEMP"):
                gate_environment.pop(name, None)
                if name in os.environ:
                    gate_environment[name] = os.environ[name]
    except (AttributeError, TypeError, ValueError) as exc:
        print(
            f"Land coordinator: REFUSED (merge-error) — invalid gate environment: {exc}",
            file=sys.stderr,
        )
        return EXIT_MERGE_ERROR

    client = CoordinatorClient(
        state_dir=args.state_dir,
        checkout=args.checkout,
        autostart=False,
    )
    try:
        client.verify_admission(
            args.run_id,
            kind="land",
            checkout=args.checkout,
            head_sha=args.head_sha,
            worker_pid=os.getpid(),
        )
        target_sync = os.environ.get(LAND_TARGET_SYNC_ENV, "1")
        if target_sync not in {"0", "1"}:
            raise CoordinatorError(
                f"land admission has invalid {LAND_TARGET_SYNC_ENV} state"
            )
        avoid_commits = resolve_avoid_commits(
            args.state_dir,
            os.environ,
            requested=args.avoid,
        )

        def phase_changed(phase: str, gate_exit_status: int | None) -> None:
            client.update_land_phase(
                args.run_id,
                phase=phase,
                gate_exit_status=gate_exit_status,
                worker_pid=os.getpid(),
            )

        def head_changed(old_head: str, new_head: str) -> None:
            client.update_land_phase(
                args.run_id,
                phase="preflight",
                gate_exit_status=None,
                worker_pid=os.getpid(),
                new_head_sha=new_head,
            )

        def reuse_gate() -> str | None:
            image_id: str | None = None
            if args.local_image:
                image_id = _resolve_local_image_id(
                    Path(args.checkout).expanduser().resolve(),
                    state_dir=client.paths.state_dir,
                    err=sys.stderr,
                )
                if image_id is None:
                    return None
            return client.reuse_gate(
                args.run_id,
                worker_pid=os.getpid(),
                image_id=image_id,
            )

        metadata_client = GitHubMetadataClient(args.checkout)
        publisher = GitHubMergePublisher(args.checkout)

        batch_result = _execute_batch_if_applicable(
            args=args,
            request=request,
            command=command,
            client=client,
            metadata_client=metadata_client,
            publisher=publisher,
            target_sync=(target_sync == "1"),
            avoid_commits=avoid_commits,
            gate_environment=gate_environment,
            host_preflight_command=host_preflight_command,
            host_preflight_environment=host_environment,
        )
        if batch_result is not None:
            batch_exit, batch_failure_reason = batch_result
            if batch_exit != 130:
                try:
                    client.report_land_result(
                        args.run_id,
                        exit_status=batch_exit,
                        worker_pid=os.getpid(),
                        failure_reason=batch_failure_reason,
                    )
                except CoordinatorError:
                    if (
                        batch_failure_reason is not None
                        or batch_exit not in _EXECUTOR_NON_VERDICT_EXITS
                    ):
                        raise
            return batch_exit

        single_failure_reason: str | None = None

        def on_host_preflight_failed(_status: int) -> None:
            nonlocal single_failure_reason
            single_failure_reason = HOST_PREFLIGHT_FAILED

        result = execute(
            request,
            command,
            checkout=args.checkout,
            branch=args.branch,
            head_sha=args.head_sha,
            environment=gate_environment,
            metadata_client=metadata_client,
            publisher=publisher,
            out=sys.stdout,
            err=sys.stderr,
            phase_changed=phase_changed,
            head_changed=head_changed,
            synchronize_target=(target_sync == "1" and not args.no_target_sync),
            avoid_commits=avoid_commits,
            reuse_gate=reuse_gate if args.reuse_full else None,
            host_preflight_command=host_preflight_command,
            host_preflight_environment=host_environment,
            host_preflight_failed=on_host_preflight_failed,
        )
        try:
            client.report_land_result(
                args.run_id,
                exit_status=result,
                worker_pid=os.getpid(),
                failure_reason=single_failure_reason,
            )
        except CoordinatorError:
            if (
                single_failure_reason is not None
                or result not in _EXECUTOR_NON_VERDICT_EXITS
            ):
                raise
        return result
    except CoordinatorError as exc:
        cancelled = exc.code == "broker-land-cancelled"
        reason = "cancelled" if cancelled else "merge-error"
        print(f"Land coordinator: REFUSED ({reason}) — {exc}", file=sys.stderr)
        return 130 if cancelled else EXIT_MERGE_ERROR
    except (TypeError, ValueError) as exc:
        print(f"Land coordinator: REFUSED (merge-error) — {exc}", file=sys.stderr)
        return EXIT_MERGE_ERROR


if __name__ == "__main__":
    raise SystemExit(main())
