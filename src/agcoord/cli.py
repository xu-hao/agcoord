"""AGCoord: machine-local coordination for development agents and repositories."""

from __future__ import annotations

import argparse
import importlib
import json
import os
import re
import shlex
import shutil
import sys
from collections.abc import Callable, Iterable
from dataclasses import asdict
from pathlib import Path
from typing import TextIO

from . import __version__
from .batch_screen import DECLARATION_PATH, DeclarationError, working_tree_declaration
from .claims import format_claims
from .config import config_path
from .log_subscription import read_cloud_copy
from .native_host import (
    compare_versions,
    host_config,
    install_native_host,
    install_user_broker,
    recover_native_host,
    upgrade_native_host,
)
from .queue import (
    EXIT_COORDINATOR_UNREACHABLE,
    EXIT_INTERRUPTED,
    LOCAL_RUNTIME,
    RUN_ID_ENV,
    CoordinatorClient,
    CoordinatorError,
    CoordinatorUnreachable,
    LogText,
    TmpfsClaimError,
    _report_interruption,
    broker_config,
    cancel_interrupted,
    display_status,
    quiet_notice,
    follow,
    follow_log,
    format_batch_history,
    parse_name_selectors,
    parse_resource_claims,
    queue_paths,
    wait,
)
from .repo_config import INVALID_CODE, REFUSED_CODE, RepoConfig, load_repo_config
from .resources import (
    ResourceContractError,
    placement_summary,
    reservation_summary,
    resource_enforcement_summary,
    validate_resource_bindings,
    waiting_summary,
)

#: Overflow executors: subcommand -> (module with ``main``, help text).  The broker starts
#: one as a placed job's worker; each is an optional adapter loaded only when used.
OVERFLOW_EXECUTORS = {
    "overflow-ssh": (
        "agcoord.overflow_ssh",
        "overflow executor: run a placed job on another machine over SSH",
    ),
    "overflow-gcp-batch": (
        "agcoord.overflow_gcp_batch",
        "overflow executor: run a placed job on a Google Cloud Batch machine",
    ),
    "overflow-gcp-run": (
        "agcoord.overflow_gcp_run",
        "overflow executor: run a placed job as a Google Cloud Run job",
    ),
}


def _resources(values: list[str]) -> dict[str, int]:
    return parse_resource_claims(values)


_SIZE = re.compile(r"(\d+)\s*(|k|kb|kib|m|mb|mib|g|gb|gib|t|tb|tib)", re.IGNORECASE)
_SIZE_SCALE = {"": 1, "k": 1024, "m": 1024**2, "g": 1024**3, "t": 1024**4}


def _bytes(value: str | None, option: str) -> int | None:
    """Read one byte count, with an optional 1024-based K, M, G, or T suffix."""
    if value is None:
        return None
    match = _SIZE.fullmatch(value.strip())
    if match is None:
        raise CoordinatorError(
            f"{option} must be a byte count with an optional K, M, G, or T suffix, "
            f"not {value!r}",
            code="native-host-state-invalid",
        )
    return int(match.group(1)) * _SIZE_SCALE[match.group(2)[:1].lower()]


def _count(value: str | None, option: str) -> int | None:
    """Read one positive whole count."""
    if value is None:
        return None
    text = value.strip()
    if not text.isdigit() or int(text) < 1:
        raise CoordinatorError(
            f"{option} must be a positive whole number, not {value!r}",
            code="native-host-state-invalid",
        )
    return int(text)


_CLI_STATUS_COLORS = {
    "queued": "\033[1;33m",
    "running": "\033[1;36m",
    "preparing": "\033[36m",
    "passed": "\033[32m",
    "failed": "\033[1;31m",
    "cancelled": "\033[35m",
    "interrupted": "\033[1;35m",
}
#: A running job that has been silent for a long time stands out from the other running ones.
_QUIET_COLOR = "\033[1;31m"
_RESET = "\033[0m"


def _table(rows: list[dict], *, color: bool = False) -> str:
    if not rows:
        return "(nothing)"
    display = [
        {
            "status": display_status(row)
            + (" (promoted)" if _waits_promoted(row) else "")
            + (f" ({quiet})" if (quiet := quiet_notice(row)) else ""),
            "kind": row["kind"],
            "run": row["run_id"],
            "repository": row["repository"],
            "agent": row["agent"],
            "label": row["label"],
            "resources": ",".join(
                f"{name}={units}" for name, units in row["resources"].items()
            ),
            "enforcement": resource_enforcement_summary(row["resource_receipt"]),
        }
        for row in rows
    ]
    columns = [
        "status",
        "kind",
        "run",
        "repository",
        "agent",
        "label",
        "resources",
        "enforcement",
    ]
    widths = [max(len(name), *(len(str(row[name])) for row in display)) for name in columns]
    lines = [
        "  ".join(name.ljust(width) for name, width in zip(columns, widths)),
        "  ".join("-" * width for width in widths),
    ]
    for row in display:
        row_cells = []
        for name, width in zip(columns, widths):
            text = str(row[name]).ljust(width)
            state = row["status"].split(" ", 1)[0]
            if color and name == "status" and state in _CLI_STATUS_COLORS:
                style = _QUIET_COLOR if " (no output " in text else _CLI_STATUS_COLORS[state]
                text = f"{style}{text}{_RESET}"
            row_cells.append(text)
        lines.append("  ".join(row_cells))
    return "\n".join(lines)


def _waits_promoted(row: dict) -> bool:
    return row["status"] == "queued" and row.get("promoted_at") is not None


def _cancellation_reason_suffix(row: dict) -> str:
    reason = row.get("cancellation_reason")
    return f" · cancellation reason {reason!r}" if reason is not None else ""


def _format_run_show(row: dict) -> str:
    pool_val = row.get("pool")
    if isinstance(pool_val, str) and pool_val:
        pool = pool_val
    elif row.get("started_at") is not None or row.get("status") == "running":
        pool = "local"
    else:
        pool = "—"
    status_line = display_status(row)
    if quiet := quiet_notice(row):
        status_line += f" · {quiet}"
    preempted_by = row.get("preempted_by")
    if row.get("cancel_requested"):
        # A running check that a preemption is stopping is requeued, not cancelled.
        status_line += (
            f" · preemption requested by {preempted_by or '—'}"
            if row["status"] == "running" and row.get("failure_reason") == "preempted"
            else " · cancellation requested"
        )
    resources = ", ".join(
        f"{name}={units}" for name, units in row["resources"].items()
    )
    enforcement = resource_enforcement_summary(row["resource_receipt"])
    blockers = ", ".join(row["blocked_by"]) or "—"
    publication = row.get("publication")
    if isinstance(publication, dict) and publication.get("adapter"):
        req = publication.get("request")
        pub_text = (
            f"{publication['adapter']} #{req}"
            if isinstance(req, int) and not isinstance(req, bool)
            else f"{publication['adapter']} {req}"
        )
    else:
        pub_text = "—"
    if isinstance(pool_val, str) and pool_val:
        shape_val = row.get("placement_shape")
        execution_line = (
            f"Execution: overflow ({pool_val}) · Shape: {shape_val}"
            if isinstance(shape_val, str) and shape_val
            else f"Execution: overflow ({pool_val})"
        )
    elif row.get("local_image"):
        image_id = row.get("local_image_id") or "—"
        execution_line = f"Execution: local image · Image: {image_id}"
    else:
        execution_line = "Execution: native"
    lines = [
        f"Run: {row['run_id']}",
        f"Status: {status_line}{_cancellation_reason_suffix(row)}",
        f"Kind: {row['kind']} · Phase: {row['phase']} · Pool: {pool}",
        execution_line,
        f"Label: {row['label']}",
        f"Agent: {row['agent']}",
        f"Repository: {row['repository']} ({row['repository_id']})",
        f"Worktree: {row['worktree_id']}",
        f"Branch: {row['branch']}",
        f"Head: {row.get('head_sha') or '—'}",
        f"Gate receipt: {row.get('gate_run_id') or '—'}",
        f"Publication: {pub_text}",
        f"Resources: {resources} · Enforcement: {enforcement}",
        format_claims(row),
        f"Blocked by: {blockers}",
        f"May run on: {placement_summary(row)}",
    ]
    after_blockers = lines.index(f"Blocked by: {blockers}") + 1
    if reserved := reservation_summary(row):
        lines.insert(after_blockers, f"Reserved: {reserved}")
    if options := waiting_summary(row):
        lines.insert(after_blockers, f"Options: {options}")
    learning = row.get("memory_learning") or {}
    if learning.get("state") in {"cooldown", "incident"}:
        lines.append(f"Memory learning: unavailable, because {learning['reason']} · {learning['state']} · retry at {learning['retry_at']}")
    if row.get("not_batched"):
        lines.append(f"Not batched: {row['not_batched']}")
    if row.get("position") is not None:
        lines.append(f"Position: {row['position']}")
    if row.get("max_runtime") is not None and not pool_val:
        lines.append(f"Max runtime: {row['max_runtime']} s")
    if row.get("promoted_at") is not None:
        lines.append(f"Promoted: {row['promoted_at']}")
    lines.append(
        f"Attempts: {row.get('attempts', 1)} · Preempted by: {preempted_by or '—'}"
    )
    gate_exit = (
        row["gate_exit_status"] if row.get("gate_exit_status") is not None else "—"
    )
    exit_code = row["exit_status"] if row.get("exit_status") is not None else "—"
    lines.extend(
        [
            (
                f"Gate exit: {gate_exit} · Exit: {exit_code} · "
                f"Failure reason: {row.get('failure_reason') or '—'}"
            ),
            f"Checkout: {row['checkout']}",
            (
                f"Caller PID: {row['caller_pid']} · "
                f"Worker PID: {row['worker_pid'] if row.get('worker_pid') is not None else '—'} · "
                f"Log: {row['log_bytes']} bytes"
            ),
            (
                f"Created: {row['created_at']} · "
                f"Started: {row.get('started_at') or '—'} · "
                f"Finished: {row.get('finished_at') or '—'}"
            ),
            f"Command: {shlex.join(row['command'])}",
        ]
    )
    active_slice = row.get("batch_slice")
    if isinstance(active_slice, dict):
        slice_members = ", ".join(
            str(m["run_id"])
            for m in (active_slice.get("members") or ())
            if isinstance(m, dict) and "run_id" in m
        )
        lines.append(
            f"Active slice: {active_slice.get('gating_head_sha') or '—'} [{slice_members}]"
        )
    rendered = "\n".join(lines)
    batch = row.get("batch")
    if isinstance(batch, dict):
        rendered += f"\n\n{format_batch_history(batch)}"
    return rendered


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="agc", description=__doc__)
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.add_argument("--json", action="store_true", help="emit strict JSON")
    parser.add_argument("--state-dir", help="override the user-scoped machine spool")
    commands = parser.add_subparsers(dest="command", required=True)

    def state(command: argparse.ArgumentParser) -> argparse.ArgumentParser:
        command.add_argument(
            "--state-dir",
            default=argparse.SUPPRESS,
            help="override the user-scoped machine spool",
        )
        command.add_argument(
            "--json",
            action="store_true",
            default=argparse.SUPPRESS,
            help="emit strict JSON",
        )
        return command

    list_cmd = state(commands.add_parser("list", help="show active, queued, and recent runs"))
    list_cmd.add_argument("--repository", help="filter runs by repository name or path")
    list_cmd.add_argument("--agent", help="filter runs by submitting agent")
    list_cmd.add_argument("--kind", help="filter runs by run kind")
    list_cmd.add_argument("--pool", help="filter runs by pool (or local)")
    list_cmd.add_argument("--limit", type=int, help="maximum number of recent runs to return")
    history = state(commands.add_parser("allocation-history", help="read broker-recorded resource allocations"))
    history.add_argument("--seconds", type=int, default=300, help="recent window in seconds (1–900, default 300)")
    show = state(commands.add_parser("show", help="show one run"))
    show.add_argument("run_id")
    wait_cmd = state(
        commands.add_parser(
            "wait",
            help="wait for one run without streaming and exit with its result",
        )
    )
    wait_cmd.add_argument("run_id")
    log = state(commands.add_parser("log", help="print one run's log"))
    log.add_argument("run_id")
    log.add_argument("--follow", action="store_true", help="wait through terminal status")
    cancel = state(commands.add_parser("cancel", help="cancel one live run"))
    cancel.add_argument("run_id")
    cancel.add_argument("--reason", help="record an operator reason in the run and its log")
    promote = state(
        commands.add_parser(
            "promote",
            help="move one queued run ahead of ordinary queued runs",
            description="Move one queued run ahead of every queued run that was not promoted "
            "before it. An operator action: it stops nothing, and the run still waits for its "
            "repository lane, active land barriers, and capacity.",
        )
    )
    promote.add_argument("run_id")
    state(commands.add_parser("clear", help="clear terminal history and logs while idle"))
    state(commands.add_parser("tui", help="open the machine queue terminal view"))
    drain = state(
        commands.add_parser(
            "drain",
            help="reject new submissions and let accepted work finish",
        )
    )
    drain.add_argument(
        "--reason",
        help="operator reason for the drain and any queued cancellations",
    )
    drain.add_argument(
        "--cancel-queued",
        action="store_true",
        help="cancel queued runs while running work finishes",
    )
    drain.add_argument(
        "--no-wait",
        dest="wait",
        action="store_false",
        help="return after installing the guard instead of waiting for ownership yield",
    )
    resume = state(
        commands.add_parser(
            "resume",
            help="remove one exact drained maintenance guard",
        )
    )
    resume.add_argument("drain_id", help="exact drain identifier returned by agc drain")

    def _bundle_source(command: argparse.ArgumentParser) -> None:
        command.add_argument(
            "package",
            nargs="?",
            type=Path,
            help="agcoord-native-host-x86_64-linux.tar.gz release package",
        )
        command.add_argument(
            "--download",
            action="store_true",
            help="fetch this client's matching release bundle instead of using a path",
        )
        command.add_argument(
            "--adapter",
            default="github",
            help="release-download adapter used by --download",
        )
        command.add_argument(
            "--broker-sha256",
            help="broker digest this bundle must carry; required to download with a "
            "client that ships no pin, and never overrides one that does",
        )

    host = commands.add_parser("host", help="manage the installed native host")
    host_commands = host.add_subparsers(dest="host_command", required=True)
    host_install = state(
        host_commands.add_parser(
            "install",
            help="install and prove a native host matching this agc client",
        )
    )
    _bundle_source(host_install)
    host_install.add_argument(
        "--user",
        action="store_true",
        help="fetch this client's release broker into ~/.local/libexec/agcoord and configure "
        "an unmanaged user-owned spool; needs no privileges",
    )
    host_install.add_argument(
        "--enable-local-image-bwrap",
        action="store_true",
        help="opt this managed host into nested static /usr/bin/bwrap inside --local-image "
        "jobs requiring capability 'bwrap' (requires sudo / managed service)",
    )
    host_upgrade = state(
        host_commands.add_parser(
            "upgrade",
            help="verify, activate, and prove one native-host release package",
        )
    )
    _bundle_source(host_upgrade)
    host_upgrade_bwrap = host_upgrade.add_mutually_exclusive_group()
    host_upgrade_bwrap.add_argument(
        "--enable-local-image-bwrap",
        dest="local_image_bwrap",
        action="store_const",
        const=True,
        default=None,
        help="opt this managed host into nested static /usr/bin/bwrap inside --local-image "
        "jobs requiring capability 'bwrap'",
    )
    host_upgrade_bwrap.add_argument(
        "--disable-local-image-bwrap",
        dest="local_image_bwrap",
        action="store_const",
        const=False,
        help="remove nested static bwrap opt-in for --local-image jobs",
    )
    host_upgrade.add_argument(
        "--allow-downgrade",
        action="store_true",
        help="allow replacing a newer active broker with this older client's release",
    )
    host_upgrade.add_argument(
        "--cancel-queued",
        action="store_true",
        help="cancel queued runs during the upgrade drain, within one release line; across "
        "lines, cancel them with agc drain --cancel-queued before changing the client",
    )
    host_recover = state(host_commands.add_parser("recover", help="recover a dead managed owner while preserving queued work behind verification"))
    _bundle_source(host_recover)
    host_configuration = state(
        host_commands.add_parser(
            "config",
            help="print the broker configuration derived for this host",
        )
    )
    host_configuration.add_argument(
        "--user",
        action="store_true",
        help="derive for an unmanaged user-owned broker instead of the managed service",
    )
    host_configuration.add_argument(
        "--managed",
        action="store_true",
        help="derive for the managed service (the default)",
    )
    host_configuration.add_argument("--cpu", help="cpu capacity (default: this host's CPUs)")
    host_configuration.add_argument("--jobs", help="job-slot ceiling (default: the cpu capacity)")
    host_configuration.add_argument(
        "--memory",
        metavar="SIZE",
        help="memory capacity (default: MemTotal minus --reserve)",
    )
    host_configuration.add_argument(
        "--reserve",
        metavar="SIZE",
        help="memory held back from capacity (default: 4GiB or an eighth of RAM)",
    )
    host_configuration.add_argument(
        "--tmpfs",
        metavar="SIZE",
        help="add an enforced tmpfs scratch capacity, bounded by the memory capacity",
    )
    host_configuration.add_argument(
        "--tmpfs-inodes",
        help="inode capacity for that scratch (default: one per 8KiB)",
    )
    host_configuration.add_argument(
        "--cgroup-root",
        help="slice whose delegated controllers decide the bindings",
    )
    host_configuration.add_argument(
        "--write",
        action="store_true",
        help="write the configuration into the state directory",
    )
    host_configuration.add_argument(
        "--force",
        action="store_true",
        help="replace an existing configuration when writing",
    )

    pool = commands.add_parser("pool", help="manage configured overflow pools")
    pool_commands = pool.add_subparsers(dest="pool_command", required=True)
    pool_reset = state(
        pool_commands.add_parser(
            "reset",
            help="clear pre-start failure state and mark an overflow pool available",
        )
    )
    pool_reset.add_argument("pool", help="configured overflow pool name")

    def overflow_options(command: argparse.ArgumentParser) -> None:
        group = command.add_mutually_exclusive_group()
        group.add_argument(
            "--overflow", dest="overflow", action="store_true", default=None,
            help="require repository overflow eligibility for this job",
        )
        group.add_argument(
            "--no-overflow", dest="overflow", action="store_false",
            help="keep this job on the local machine",
        )
        command.add_argument(
            "--require-capability",
            dest="require_capabilities",
            action="append",
            default=[],
            metavar="NAME",
            help="require a runtime capability such as userns (repeatable)",
        )
        command.add_argument(
            "--runtime",
            dest="runtimes",
            action="append",
            default=None,
            metavar="NAME",
            help="restrict execution to named runtimes: local or pool names (repeatable)",
        )
        local_image_group = command.add_mutually_exclusive_group()
        local_image_group.add_argument(
            "--local-image",
            dest="local_image",
            action="store_true",
            default=None,
            help=(
                "run this job inside the unpacked toolchain image declared in "
                ".agcoord/overflow.json using Bubblewrap when placed on this machine"
            ),
        )
        local_image_group.add_argument(
            "--no-local-image",
            dest="local_image",
            action="store_false",
            help="run this job natively on this machine, overriding agcoord.toml",
        )

    def max_runtime_option(command: argparse.ArgumentParser) -> None:
        command.add_argument(
            "--max-runtime",
            type=int,
            default=None,
            metavar="SECONDS",
            help=(
                "stop this job as failed (runtime-exceeded) once it has run this long on this "
                "machine; replaces the max_runtime of agcoord.toml and of the host"
            ),
        )

    _label_help = (
        "short plain-English summary for humans in agc list and agc tui "
        "(lead with what is checked or landed; omit commit SHAs, branch names, and paths)"
    )

    _detach_help = "print the accepted run ID and exit 0 instead of following the run"

    _resource_help = (
        "repeatable machine resource claim; replaces the repository's agcoord.toml default"
    )

    def submission(name: str, help_text: str) -> argparse.ArgumentParser:
        command = state(commands.add_parser(name, help=help_text))
        command.add_argument("--label", required=True, help=_label_help)
        command.add_argument("--checkout", default=".", help="command working tree")
        command.add_argument("--repository", help="explicit stable repository identity")
        command.add_argument(
            "--agent",
            help="agent identity (default: AGCOORD_AGENT or unnamed)",
        )
        command.add_argument(
            "--resource",
            action="append",
            default=[],
            metavar="NAME=UNITS",
            help=_resource_help,
        )
        overflow_options(command)
        max_runtime_option(command)
        command.add_argument("--detach", action="store_true", help=_detach_help)
        command.add_argument(
            "--no-learned-claims", dest="learned_claims", action="store_false",
            help="use the submitted memory and tmpfs claims exactly",
        )
        if name == "run":
            command.add_argument(
                "--no-preempt",
                dest="preempt",
                action="store_false",
                help=(
                    "never stop this check to let an older starving job start "
                    "(by default it may be stopped and requeued, at most twice)"
                ),
            )
        command.add_argument(
            "--script",
            metavar="FILE",
            help="read a UTF-8 inline worker script from FILE, or from stdin when FILE is -",
        )
        command.add_argument("worker_command", nargs=argparse.REMAINDER)
        return command

    for name, (_module, help_text) in OVERFLOW_EXECUTORS.items():
        commands.add_parser(name, help=help_text, add_help=False)
    submission("run", "submit a compatible check")
    submission("full", "submit a clean exact-head receipt without a lane barrier")

    land = state(commands.add_parser(
        "land",
        help="prepare, gate, and publish one exact head without releasing its barrier",
    ))
    land.add_argument("request", type=int, help="adapter request (GitHub PR number)")
    land.add_argument("--adapter", default="github", help="publication adapter")
    land.add_argument("--label", required=True, help=_label_help)
    land.add_argument("--checkout", default=".", help="ticket worktree")
    land.add_argument("--repository", help="explicit stable repository identity")
    land.add_argument(
        "--agent",
        help="agent identity (default: AGCOORD_AGENT or unnamed)",
    )
    land.add_argument(
        "--resource",
        action="append",
        default=[],
        metavar="NAME=UNITS",
        help=_resource_help,
    )
    overflow_options(land)
    max_runtime_option(land)
    land.add_argument("--detach", action="store_true", help=_detach_help)
    land.add_argument(
        "--no-learned-claims", dest="learned_claims", action="store_false",
        help="use the submitted memory and tmpfs claims exactly",
    )
    land.add_argument(
        "--no-target-sync",
        dest="synchronize_target",
        action="store_false",
        help="refuse an advanced target instead of merging it into the request branch",
    )
    land.add_argument(
        "--reuse-full",
        action="store_true",
        help=(
            "let a passed full receipt for the very same exact head and gate command "
            "stand in for this gate instead of running it again"
        ),
    )
    land.add_argument(
        "--no-deductive-bisect",
        dest="deductive_bisect",
        action="store_false",
        help=(
            "always run explicit singleton/sub-slice gates during batch bisection "
            "instead of deductively skipping slices proved broken by an earlier tree"
        ),
    )
    land.add_argument(
        "--avoid",
        action="append",
        default=[],
        metavar="SHA",
        help="also refuse to publish anything that reaches this commit (repeatable)",
    )
    # nargs="+" keeps argparse from binding an empty command before the options that follow
    # the request number; the command is still optional when the repository declares one.
    land_command = land.add_argument(
        "worker_command",
        nargs="+",
        default=[],
        help="gate command after -- (default: the repository's [gate] command)",
    )
    land_command.required = False

    image = commands.add_parser(
        "image", help="manage this machine's unpacked copies of repository images"
    )
    image_commands = image.add_subparsers(dest="image_command", required=True)
    image_prepare = state(
        image_commands.add_parser(
            "prepare",
            help="build or fetch the repository's overflow image and unpack it once",
        )
    )
    image_prepare.add_argument(
        "--checkout",
        default=".",
        help="working tree whose .agcoord/overflow.json declares the image",
    )
    state(
        image_commands.add_parser(
            "list", help="show each unpacked image, its size, last use, and whether it is in use"
        )
    )
    image_remove = state(
        image_commands.add_parser("remove", help="delete one unpacked image that nothing uses")
    )
    image_remove.add_argument("image", help="content ID from agc image list, or its start")

    cache = commands.add_parser(
        "cache", help="manage this machine's repository-scoped named caches"
    )
    cache_commands = cache.add_subparsers(dest="cache_command", required=True)
    state(
        cache_commands.add_parser(
            "list",
            help="show each named cache, its repository, size, last use, and whether it is in use",
        )
    )
    cache_remove = state(
        cache_commands.add_parser("remove", help="delete one named cache that nothing uses")
    )
    cache_remove.add_argument(
        "name",
        help="cache name from .agcoord/overflow.json or agc cache list",
    )
    cache_target = cache_remove.add_mutually_exclusive_group()
    cache_target.add_argument(
        "--checkout",
        default=None,
        help="working tree whose repository owns the cache (default: current directory)",
    )
    cache_target.add_argument(
        "--repo",
        default=None,
        help="repository key prefix or repository ID from agc cache list",
    )

    repo_config = state(
        commands.add_parser(
            "repo-config",
            help="validate and print this repository's agcoord.toml, offline",
        )
    )
    repo_config.add_argument(
        "--checkout",
        default=".",
        help="working tree whose repository configuration is read",
    )

    avoid = state(
        commands.add_parser(
            "avoid",
            help="store commits that no landing on this machine may publish again",
        )
    )
    avoid.add_argument("sha", nargs="?", help="full 40-hex commit to store")
    avoid.add_argument(
        "--reason",
        default="",
        help="operator-visible reason retained with the stored commit",
    )
    avoid.add_argument("--list", dest="list_entries", action="store_true", help="show the set")
    avoid.add_argument("--remove", metavar="SHA", help="remove one stored commit")

    verify = state(
        commands.add_parser(
            "verify-admission",
            help="prove, from inside an admitted worker, that this process is its exact admission",
        )
    )
    verify.add_argument("--checkout", required=True, help="the worker's resolved checkout root")
    verify.add_argument("--run-id", required=True, help="the admitted run (AGCOORD_RUN_ID)")
    verify.add_argument(
        "--kind",
        choices=("full", "merge", "land"),
        required=True,
        help="the exact durable kind (AGCOORD_RUN_KIND)",
    )
    verify.add_argument("--head-sha", required=True, help="the fresh exact 40-hex checkout head")
    verify.add_argument(
        "--worker-pid",
        type=int,
        required=True,
        help="the admitted worker PID: the full wrapper itself, or a land gate's parent",
    )
    return parser


def _client(args: argparse.Namespace, checkout: Path) -> CoordinatorClient:
    return CoordinatorClient(
        state_dir=getattr(args, "state_dir", None),
        checkout=checkout,
        autostart=True,
    )


def _avoid(
    args: argparse.Namespace,
    *,
    emit: Callable[[object], None] | None,
    out: TextIO,
) -> int:
    from .avoid import add_avoided, load_avoided, remove_avoided

    state_dir = queue_paths(
        state_dir=getattr(args, "state_dir", None),
        checkout=Path(getattr(args, "checkout", ".")).expanduser().resolve(),
    ).state_dir
    actions = sum(1 for chosen in (args.sha, args.list_entries, args.remove) if chosen)
    if actions > 1:
        raise CoordinatorError("agc avoid takes one of: a SHA to store, --list, or --remove SHA")
    if args.remove:
        result = remove_avoided(state_dir, args.remove)
        if emit:
            emit(result)
        else:
            verb = "removed" if result["removed"] else "was not storing"
            print(f"AGCoord: {verb} avoided commit {result['sha']}", file=out)
        return 0
    if args.sha:
        result = add_avoided(state_dir, args.sha, reason=args.reason)
        if emit:
            emit(result)
        else:
            verb = "stored" if result["added"] else "already stores"
            print(
                f"AGCoord: {verb} avoided commit {result['sha']}; every land on this "
                "machine now refuses to publish anything that reaches it",
                file=out,
            )
        return 0
    entries = load_avoided(state_dir)
    if emit:
        emit({"commits": entries})
    elif not entries:
        print("AGCoord: no avoided commits are stored", file=out)
    else:
        for entry in entries:
            reason = f"  {entry['reason']}" if entry["reason"] else ""
            print(f"{entry['sha']}  {entry['added_at']}{reason}", file=out)
    return 0


def _image(
    args: argparse.Namespace,
    *,
    checkout: Path,
    emit: Callable[[object], None] | None,
    out: TextIO,
) -> int:
    from .image_store import (
        ImageStore,
        ImageUnavailable,
        load_image_store_limit,
        size_text,
    )
    from .overflow_image import (
        EXIT_NO_VERDICT,
        PlacementRefused,
        load_repository_config,
        repository_root,
    )

    state_dir = queue_paths(state_dir=args.state_dir).state_dir
    store = ImageStore(
        state_dir,
        limit=load_image_store_limit(state_dir),
        say=lambda line: print(f"AGCoord: {line}", file=sys.stderr, flush=True),
    )
    if args.image_command == "prepare":
        try:
            root = repository_root(checkout)
            declaration = load_repository_config(root)
        except PlacementRefused as exc:
            raise CoordinatorError(str(exc), code="image-declaration-invalid") from exc
        try:
            prepared = store.prepare(root, declaration)
        except ImageUnavailable as exc:
            print(f"AGCoord: incident: {exc}", file=sys.stderr, flush=True)
            return EXIT_NO_VERDICT
        except KeyboardInterrupt:
            return EXIT_INTERRUPTED
        if emit:
            emit(prepared)
        else:
            done = "unpacked" if prepared["unpacked"] else "was already unpacked"
            print(f"AGCoord: image {prepared['image']} {done} at {prepared['path']}", file=out)
        return 0
    if args.image_command == "remove":
        removed = store.remove(args.image)
        if emit:
            emit({"image": removed, "removed": True})
        else:
            print(f"AGCoord: removed image {removed}", file=out)
        return 0
    copies = store.listed()
    if emit:
        emit({"images": [copy.as_dict() for copy in copies]})
    elif not copies:
        print("AGCoord: no unpacked images", file=out)
    else:
        print(f"{'IMAGE':<12}  {'SIZE':>10}  {'LAST USED':<25}  IN USE", file=out)
        for copy in copies:
            pids = ", ".join(str(pid) for pid in copy.processes)
            size = size_text(copy.bytes) if copy.bytes is not None else "unknown"
            if copy.size_source == "recorded":
                size += " (recorded)"
            if copy.processes:
                in_use = f"yes ({pids})" if copy.published else f"yes, removing ({pids})"
            else:
                in_use = "no"
            print(
                f"{copy.image_id[:12]}  {size:>10}  "
                f"{copy.as_dict()['last_used']}  {in_use}",
                file=out,
            )
    return 0


def _cache(
    args: argparse.Namespace,
    *,
    checkout: Path,
    emit: Callable[[object], None] | None,
    out: TextIO,
) -> int:
    from .cache_store import CacheStore, load_cache_store_limit
    from .image_store import size_text
    from .queue import discover_repository

    state_dir = queue_paths(state_dir=args.state_dir).state_dir
    store = CacheStore(
        state_dir,
        limit=load_cache_store_limit(state_dir),
        say=lambda line: print(f"AGCoord: {line}", file=sys.stderr, flush=True),
    )
    if args.cache_command == "remove":
        if args.repo is not None:
            removed = store.remove(args.name, repo_prefix=args.repo)
        else:
            target_checkout = (
                Path(args.checkout).expanduser().resolve()
                if args.checkout is not None
                else checkout
            )
            identity = discover_repository(target_checkout)
            removed = store.remove(args.name, repository_id=identity.repository_id)
        if emit:
            emit(
                {
                    "repo_key": removed.repo_key,
                    "repository_id": removed.repository_id,
                    "name": removed.name,
                    "removed": True,
                }
            )
        else:
            print(
                f"AGCoord: removed cache {removed.name} ({removed.repo_key[:12]})",
                file=out,
            )
        return 0
    entries = store.listed()
    if emit:
        emit({"caches": [entry.as_dict() for entry in entries]})
    elif not entries:
        print("AGCoord: no named caches", file=out)
    else:
        print(
            f"{'REPO':<12}  {'CACHE':<16}  {'SIZE':>10}  {'LAST USED':<25}  IN USE",
            file=out,
        )
        for entry in entries:
            pids = ", ".join(str(pid) for pid in entry.processes)
            size = size_text(entry.bytes) if entry.bytes is not None else "unknown"
            if entry.size_source == "recorded":
                size += " (recorded)"
            if entry.processes:
                in_use = f"yes ({pids})" if entry.published else f"yes, removing ({pids})"
            else:
                in_use = "no"
            print(
                f"{entry.repo_key[:12]}  {entry.name:<16}  {size:>10}  "
                f"{entry.as_dict()['last_used']}  {in_use}",
                file=out,
            )
    return 0


def _repo_config_text(config: RepoConfig) -> str:
    if config.source is None:
        return (
            f"AGCoord: {config.root} declares no repository configuration "
            "(no agcoord.toml and no [tool.agcoord] in pyproject.toml)"
        )
    return "\n".join(
        [
            f"AGCoord: {config.source} is valid",
            json.dumps(config.as_dict(), indent=2, sort_keys=True),
        ]
    )


def _client_path(argv0: str | None = None) -> Path:
    """Resolve the path of the running agc client executable."""
    raw = sys.argv[0] if argv0 is None else argv0
    if raw and raw not in {"-", "-c", "-m"}:
        if os.sep in raw or (os.altsep and os.altsep in raw):
            return Path(raw).expanduser().resolve()
        found = shutil.which(raw)
        if found:
            return Path(found).resolve()
    return Path(__file__).resolve()


def _emit_client_banner(*, out: TextIO) -> None:
    print(f"AGCoord: using agc {__version__} ({_client_path()})", file=out, flush=True)


def _validate_bundle_source(args: argparse.Namespace) -> None:
    if args.download and args.package is not None:
        raise CoordinatorError(
            "agc host accepts either a bundle path or --download, not both",
            code="native-host-bundle-source-conflict",
        )
    if not args.download and args.package is None:
        raise CoordinatorError(
            "agc host needs a bundle path or --download to fetch this client's "
            "matching release bundle",
            code="native-host-bundle-source-missing",
        )
    if args.download and args.adapter != "github":
        raise CoordinatorError(
            f"unknown native-host download adapter {args.adapter!r}",
            code="native-host-download-unknown-adapter",
        )


def _bundle_path(args: argparse.Namespace) -> Path:
    """Resolve one native-host bundle from an explicit path or a release download."""
    _validate_bundle_source(args)
    if not args.download:
        return args.package.expanduser().resolve()
    from .github_release import fetch_native_host_bundle

    return fetch_native_host_bundle(expected_broker=args.broker_sha256)


def run(args: argparse.Namespace, *, out: TextIO = sys.stdout) -> int:
    checkout = Path(getattr(args, "checkout", None) or ".").expanduser().resolve()
    emit = (
        (lambda value: print(json.dumps(value, indent=2, sort_keys=True), file=out))
        if args.json
        else None
    )

    if args.command == "host" and args.host_command == "install" and args.user:
        if args.enable_local_image_bwrap:
            raise CoordinatorError(
                "--enable-local-image-bwrap requires the managed host installer and cannot "
                "be combined with --user",
                code="native-host-bundle-source-conflict",
            )
        if args.download or args.package is not None:
            raise CoordinatorError(
                "agc host install --user fetches this client's release broker itself and "
                "takes neither a bundle path nor --download",
                code="native-host-bundle-source-conflict",
            )
        if args.adapter != "github":
            raise CoordinatorError(
                f"unknown native-host download adapter {args.adapter!r}",
                code="native-host-download-unknown-adapter",
            )
        if emit is None:
            _emit_client_banner(out=out)
        from .github_release import fetch_native_broker

        broker = fetch_native_broker(expected_broker=args.broker_sha256)
        result = install_user_broker(
            broker,
            state_dir=args.state_dir,
            broker_sha256=args.broker_sha256,
        )
        if emit:
            emit(result)
        else:
            configured = "configured" if result["configured"] else "already configured"
            print(
                f"AGCoord: installed user broker {result['version']} at {result['broker']}; "
                f"spool {result['state_dir']} {configured}",
                file=out,
            )
        return 0

    if args.command == "host" and args.host_command == "config":
        if args.user and args.managed:
            raise CoordinatorError(
                "choose either --managed or --user, not both",
                code="native-host-state-invalid",
            )
        selected_state_dir = getattr(args, "state_dir", None)
        if selected_state_dir is None:
            selected_state_dir = queue_paths(state_dir=None).state_dir
        result = host_config(
            state_dir=selected_state_dir,
            managed=not args.user,
            write=args.write,
            force=args.force,
            cpu=_count(args.cpu, "--cpu"),
            jobs=_count(args.jobs, "--jobs"),
            memory=_bytes(args.memory, "--memory"),
            reserve=_bytes(args.reserve, "--reserve"),
            tmpfs=_bytes(args.tmpfs, "--tmpfs"),
            tmpfs_inodes=_count(args.tmpfs_inodes, "--tmpfs-inodes"),
            cgroup_root=args.cgroup_root,
        )
        print(json.dumps(result["configuration"], indent=2, sort_keys=True), file=out)
        if result["written"]:
            print(f"AGCoord: wrote {result['path']}", file=sys.stderr)
        return 0

    if args.command == "host" and args.host_command in {"install", "upgrade", "recover"}:
        _validate_bundle_source(args)
        if args.host_command in {"install", "upgrade"} and emit is None:
            _emit_client_banner(out=out)
        package = _bundle_path(args)
        if args.host_command == "upgrade":
            upgrade_kwargs: dict[str, Any] = {
                "state_dir": args.state_dir,
                "checkout": checkout,
                "require_pin": args.download,
                "broker_sha256": args.broker_sha256,
                "allow_downgrade": args.allow_downgrade,
                "cancel_queued": args.cancel_queued,
                "progress": (
                    None
                    if emit is not None
                    else (lambda line: print(line, file=out, flush=True))
                ),
            }
            if args.local_image_bwrap is not None:
                upgrade_kwargs["enable_local_image_bwrap"] = args.local_image_bwrap
            result = upgrade_native_host(package, **upgrade_kwargs)
        elif args.host_command == "install":
            install_kwargs: dict[str, Any] = {
                "state_dir": args.state_dir,
                "checkout": checkout,
                "require_pin": args.download,
                "broker_sha256": args.broker_sha256,
            }
            if args.enable_local_image_bwrap:
                install_kwargs["enable_local_image_bwrap"] = True
            result = install_native_host(package, **install_kwargs)
        else:
            result = recover_native_host(
                package,
                state_dir=args.state_dir,
                checkout=checkout,
                require_pin=args.download,
                broker_sha256=args.broker_sha256,
            )
        if emit:
            emit(result)
        elif args.host_command == "upgrade" and result.get("state") == "unchanged":
            print(
                f"AGCoord: active broker is already at {result['active_version']}; "
                "nothing to upgrade",
                file=out,
            )
        else:
            if args.host_command == "recover":
                summary = (
                    f"recovered native host to {result['version']}; "
                    f"verified {result['recovery_id']}"
                )
            elif args.host_command == "upgrade":
                previous = result.get("previous_version")
                action = "upgraded"
                if isinstance(previous, str):
                    try:
                        if compare_versions(result["version"], previous) < 0:
                            action = "downgraded"
                    except ValueError:
                        pass
                if result.get("finished_interrupted_activation"):
                    summary = (
                        "finished the interrupted activation of native host "
                        f"{result['version']}"
                    )
                else:
                    summary = f"{action} native host to {result['version']}"
                if "drain_id" in result:
                    summary += f"; resumed {result['drain_id']}"
            else:
                summary = f"installed native host {result['version']}"
            print(
                f"AGCoord: {summary}; service {result['service']}; "
                f"proof {result['proof_run_id']} passed",
                file=out,
            )
        return 0

    if args.command == "avoid":
        return _avoid(args, emit=emit, out=out)

    if args.command == "image":
        return _image(args, checkout=checkout, emit=emit, out=out)

    if args.command == "cache":
        return _cache(args, checkout=checkout, emit=emit, out=out)

    if args.command == "repo-config":
        config = load_repo_config(checkout)
        bindings = None
        if args.state_dir is not None:
            state_dir = Path(args.state_dir).expanduser()
            if config_path(state_dir).exists():
                try:
                    bindings = validate_resource_bindings(broker_config(state_dir).bindings)
                except ResourceContractError as exc:
                    raise CoordinatorError(str(exc)) from exc
        config.validate_tmpfs_defaults(bindings)
        try:
            screen = working_tree_declaration(config.root)
        except DeclarationError as exc:
            raise CoordinatorError(
                f"repository configuration {config.root / DECLARATION_PATH} {exc}",
                code=INVALID_CODE,
            ) from exc
        if emit:
            emit({**config.as_dict(), "batch_screen": None if screen is None else asdict(screen)})
        else:
            print(_repo_config_text(config), file=out)
            if screen is not None:
                print(
                    f"AGCoord: {config.root / DECLARATION_PATH} is valid; lands are screened "
                    "by the copy on their target branch",
                    file=out,
                )
        return 0

    if args.command == "verify-admission":
        CoordinatorClient(
            state_dir=getattr(args, "state_dir", None),
            checkout=args.checkout,
            autostart=False,
        ).verify_admission(
            args.run_id,
            kind=args.kind,
            checkout=args.checkout,
            head_sha=args.head_sha,
            worker_pid=args.worker_pid,
        )
        if emit:
            emit({"run_id": args.run_id, "kind": args.kind, "verified": True})
        else:
            print(f"AGCoord: verified admission {args.run_id} ({args.kind})", file=out)
        return 0

    if args.command in {"drain", "resume"}:
        client = CoordinatorClient(
            state_dir=args.state_dir,
            checkout=checkout,
            autostart=False,
        )
        result = (
            client.drain(reason=args.reason, cancel_queued=args.cancel_queued, wait=args.wait)
            if args.command == "drain"
            else client.resume(args.drain_id)
        )
        if emit:
            emit(result)
        elif args.command == "drain":
            cancelled = (
                f" · cancelled {result['cancelled_queued_count']} queued"
                if args.cancel_queued else ""
            )
            print(
                f"AGCoord: {result['drain_id']} is {result['state']} "
                f"({result['live']} live); new submissions are refused{cancelled}",
                file=out,
            )
        else:
            print(
                f"AGCoord: resumed {result['drain_id']}; submissions are open",
                file=out,
            )
        return 0

    def client_factory() -> CoordinatorClient:
        return _client(args, checkout)

    if args.command == "tui":
        from .tui import run as run_tui

        return run_tui(client_factory)

    client = client_factory()
    if args.command == "allocation-history":
        history = client.allocation_history(seconds=args.seconds)
        if emit:
            emit(history)
        else:
            print(f"Allocation history: {history['state']} · last {history['window_seconds']}s · as of {history['captured_at']}", file=out)
            if history["incident"] is not None:
                incident = history["incident"]
                print(f"Recording {incident['state']}: {incident['message']} (retry at Unix second {incident['retry_at']})", file=out)
            for sample in history["samples"]:
                for runtime, values in sample["runtimes"].items():
                    for resource, capacity in values["capacities"].items():
                        print(f"{sample['captured_at']} {runtime} {resource} {values['allocations'][resource]}/{capacity}", file=out)
        return 0
    if args.command == "list":
        snapshot = client.snapshot(
            repository=args.repository,
            agent=args.agent,
            kind=args.kind,
            pool=args.pool,
            limit=args.limit,
        )
        if emit:
            emit(snapshot)
        else:
            maintenance = snapshot.get("maintenance")
            if maintenance is not None:
                broker_pid = maintenance["broker_pid"]
                print(
                    f"AGCoord: {maintenance['state']} as "
                    f"{maintenance['drain_id']} · {maintenance['reason']} · "
                    f"{maintenance['live']} live · broker "
                    f"{broker_pid if broker_pid is not None else 'none'}",
                    file=out,
                )
            for pool_entry in snapshot.get("overflow_pools", ()):
                if isinstance(pool_entry, dict) and pool_entry.get("available") is False:
                    since = pool_entry.get("unavailable_since") or "unknown"
                    last_error = pool_entry.get("last_error")
                    detail = f" — {last_error}" if last_error else ""
                    print(
                        f"AGCoord: overflow pool {pool_entry['name']} unavailable "
                        f"since {since}{detail}",
                        file=out,
                    )
                backoff = (
                    pool_entry.get("capacity_backoff")
                    if isinstance(pool_entry, dict)
                    else None
                )
                if isinstance(backoff, dict):
                    print(
                        f"AGCoord: overflow pool {pool_entry['name']} backing off until "
                        f"{backoff['until']} — no machine arrived within its start wait "
                        f"({pool_entry.get('consecutive_start_wait_timeouts', 0)} in a row)",
                        file=out,
                    )
            color = (
                getattr(out, "isatty", lambda: False)()
                and "NO_COLOR" not in os.environ
                and os.environ.get("TERM") != "dumb"
            )
            print(
                _table(
                    [*snapshot["active"], *snapshot["queued"], *snapshot["recent"]],
                    color=color,
                ),
                file=out,
            )
        return 0
    if args.command == "show":
        row = (
            client.admitted_run_status(args.run_id)
            if os.environ.get(RUN_ID_ENV) == args.run_id
            else client.status(args.run_id)
        )
        if emit:
            emit(row)
        else:
            print(_format_run_show(row), file=out)
        return 0
    if args.command == "wait":
        return _wait_for_run(client, args.run_id, emit=emit, out=out)
    if args.command == "cancel":
        row = client.cancel(args.run_id, reason=args.reason)
        emit(row) if emit else print(
            f"{row['run_id']}: {row['status']}"
            + (" · cancellation requested" if row["cancel_requested"] else "")
            + _cancellation_reason_suffix(row),
            file=out,
        )
        return 0
    if args.command == "promote":
        row = client.promote(args.run_id)
        emit(row) if emit else print(
            f"{row['run_id']}: {row['status']} · promoted at {row['promoted_at']} · "
            f"position {row['position']}",
            file=out,
        )
        return 0
    if args.command == "clear":
        result = client.clear()
        emit(result) if emit else print(f"AGCoord: cleared {result['cleared']} run(s)", file=out)
        return 0
    if args.command == "pool" and args.pool_command == "reset":
        result = client.reset_pool(args.pool)
        if emit:
            emit(result)
        elif result["reset"]:
            print(
                f"AGCoord: reset overflow pool {result['pool']}; pool is available",
                file=out,
            )
        else:
            print(
                f"AGCoord: overflow pool {result['pool']} is already available",
                file=out,
            )
        return 0
    if args.command == "log":
        if emit:
            emit(client.log(args.run_id, offset=0))
            return 0
        if args.follow:
            try:
                follow_log(client, args.run_id, out=out)
            except CoordinatorUnreachable as lost:
                print(f"\nGate queue: {lost}", file=sys.stderr, flush=True)
                return EXIT_COORDINATOR_UNREACHABLE
            return 0
        # The pages' bytes are decoded as one stream, so a character a page ends inside prints
        # whole with the page that completes it; an incomplete character where the log ends,
        # for a running job where its output stands now, prints as U+FFFD.
        text = LogText()
        for page in client.iter_log_pages(args.run_id, offset=0):
            decoded = text.decode(page)
            if decoded:
                print(decoded, end="", file=out)
        remainder = text.finish()
        if remainder:
            print(remainder, end="", file=out)
        paths = getattr(client, "paths", None)
        if paths is not None:
            copy = read_cloud_copy(paths.state_dir, args.run_id)
            if copy is not None and (notice := copy.stale_notice()) is not None:
                try:
                    row = client.status(args.run_id)
                except CoordinatorError:
                    pass  # The log was read. Its freshness hint is optional.
                else:
                    if row["status"] == "running" and row.get("pool") == copy.pool:
                        print(notice, file=sys.stderr)
        return 0

    if not checkout.is_dir():
        raise CoordinatorError(f"checkout does not exist: {checkout}")
    explicit_claims = _resources(args.resource)
    selected_capabilities = list(
        parse_name_selectors(args.require_capabilities, subject="capability")
    )
    selected_runtimes = (
        list(parse_name_selectors(args.runtimes, subject="runtime", allow_empty=False))
        if args.runtimes is not None
        else None
    )
    command = list(args.worker_command)
    if command and command[0] == "--":
        command.pop(0)
    script_path = getattr(args, "script", None)
    if script_path is not None and command:
        raise CoordinatorError("--script cannot be combined with a trailing worker command")
    repository_config = load_repo_config(checkout)
    section = repository_config.run if args.command == "run" else repository_config.gate
    if not command and args.command != "run" and script_path is None:
        command = list(repository_config.gate.command or ())
    if script_path is not None:
        command = _inline_script_command(script_path)
    elif not command:
        hint = "" if args.command == "run" else " (or a [gate] command in agcoord.toml)"
        raise CoordinatorError(f"agc {args.command} needs a command after --{hint}")
    claims = repository_config.resolve_claims(args.command, explicit_claims)
    overflow = args.overflow
    if overflow is None and section.no_overflow:
        overflow = False
    max_runtime = args.max_runtime if args.max_runtime is not None else section.max_runtime
    local_image = args.local_image
    if local_image is None:
        local_image = bool(section.local_image)
        if (
            local_image
            and selected_runtimes is not None
            and LOCAL_RUNTIME not in selected_runtimes
        ):
            local_image = False
    selected_capabilities = list(
        dict.fromkeys([*section.require_capabilities, *selected_capabilities])
    )
    try:
        if args.command == "land":
            run_id = client.submit_land(
                args.adapter,
                args.request,
                command,
                checkout=str(checkout),
                label=args.label,
                resources=claims,
                learned_claims=args.learned_claims,
                agent=args.agent,
                repository=args.repository,
                synchronize_target=args.synchronize_target,
                avoid_commits=args.avoid,
                reuse_full=args.reuse_full,
                deductive_bisect=args.deductive_bisect,
                overflow=overflow,
                require_capabilities=selected_capabilities,
                runtimes=selected_runtimes,
                gate_environment=repository_config.gate.environment,
                host_preflight_command=repository_config.gate.host_preflight_command,
                local_image=local_image,
                max_runtime=max_runtime,
            )
        else:
            extra_env: dict[str, object] = {}
            if args.command == "full":
                extra_env["gate_environment"] = repository_config.gate.environment
            elif local_image and repository_config.run.environment is not None:
                extra_env["local_image_environment"] = repository_config.run.environment
            run_id = client.submit(
                command,
                checkout=str(checkout),
                kind="full" if args.command == "full" else "check",
                label=args.label,
                resources=claims,
                learned_claims=args.learned_claims,
                agent=args.agent,
                repository=args.repository,
                overflow=overflow,
                require_capabilities=selected_capabilities,
                runtimes=selected_runtimes,
                preempt=getattr(args, "preempt", True),
                local_image=local_image,
                max_runtime=max_runtime,
                **extra_env,
            )
    except TmpfsClaimError as exc:
        defaults = (claims.keys() - explicit_claims.keys()) & exc.claims.keys()
        if not defaults:
            raise
        section_name = "run" if args.command == "run" else "gate"
        source = f"[{section_name}.resources] in {repository_config.source}"
        detail = exc.describe(dict.fromkeys(defaults, source))
        raise CoordinatorError(f"{exc.code}: {detail}", code=REFUSED_CODE) from exc

    if (
        args.command in {"full", "land"}
        and not local_image
        and repository_config.gate.environment is None
    ):
        print(
            "AGCoord: no [gate] environment declared. Gates compare the whole submitter "
            "environment, so lands from different shells or worktrees do not batch. "
            "See https://agcoord.readthedocs.io/en/latest/coordinator.html#making-lands-batch",
            file=sys.stderr,
        )
    if args.detach:
        if emit:
            emit({"run_id": run_id})
        else:
            print(f"AGCoord: accepted {run_id}", file=out, flush=True)
        return 0
    if emit:
        try:
            final = wait(client, run_id)
        except CoordinatorUnreachable as lost:
            print(
                json.dumps(
                    {"code": lost.code, "message": str(lost), "run_id": lost.run_id},
                    sort_keys=True,
                ),
                file=sys.stderr,
            )
            return EXIT_COORDINATOR_UNREACHABLE
        except KeyboardInterrupt:
            # This client submitted the job, so an interrupt cancels it, as it does when
            # the client streams the job instead.
            print(json.dumps(cancel_interrupted(client, run_id), sort_keys=True), file=sys.stderr)
            return EXIT_INTERRUPTED
        emit(final)
        return int(final["exit_status"] if final["exit_status"] is not None else 70)
    print(f"AGCoord: accepted {run_id}", file=out, flush=True)
    return follow(client, run_id, out=out)


def _wait_for_run(
    client: CoordinatorClient,
    run_id: str,
    *,
    emit: Callable[[object], None] | None,
    out: TextIO,
) -> int:
    """Wait for any run by ID and exit with the status ``agc run`` would have returned.

    The waiter did not submit the run, so an interrupt stops waiting and cancels nothing.
    """
    client.status(run_id)  # an unknown run is refused at once, not retried
    try:
        final = wait(client, run_id)
    except CoordinatorUnreachable as lost:
        if emit:
            print(
                json.dumps(
                    {"code": lost.code, "message": str(lost), "run_id": lost.run_id},
                    sort_keys=True,
                ),
                file=sys.stderr,
            )
        else:
            print(f"Gate queue: {lost}", file=sys.stderr, flush=True)
        return EXIT_COORDINATOR_UNREACHABLE
    except KeyboardInterrupt:
        print(
            f"\nGate queue: stopped waiting for {run_id}; it was not cancelled",
            file=sys.stderr,
        )
        return EXIT_INTERRUPTED
    exit_status = int(final["exit_status"] if final["exit_status"] is not None else 70)
    if emit:
        emit(final)
    else:
        if final["status"] == "interrupted":
            _report_interruption(final, sys.stderr)
        print(
            f"AGCoord: {run_id} {final['status']} (exit status {exit_status})"
            + _cancellation_reason_suffix(final),
            file=out,
        )
    return exit_status


def _inline_script_command(script_path: str) -> list[str]:
    """Read a portable inline script and select its explicitly supported interpreter.

    The body is passed unchanged, including a shebang comment on line one. This works
    with ``sh -ec``, ``bash -ec``, and ``python3 -c`` and avoids host-local wrapper paths.
    """
    try:
        if script_path == "-":
            stream = sys.stdin
            binary_stream = getattr(stream, "buffer", None)
            body = (
                binary_stream.read().decode("utf-8")
                if binary_stream is not None
                else stream.read()
            )
        else:
            body = Path(script_path).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        source = "stdin" if script_path == "-" else repr(script_path)
        raise CoordinatorError(f"cannot read UTF-8 script from {source}: {exc}") from exc
    if not body.strip():
        raise CoordinatorError("inline script is empty or whitespace-only")
    if "\0" in body:
        raise CoordinatorError("inline script contains a NUL character")

    interpreter = "bash"
    if body.startswith("#!"):
        first_line = body.splitlines()[0]
        try:
            words = shlex.split(first_line[2:].strip())
        except ValueError as exc:
            raise CoordinatorError(f"unsupported script shebang: {first_line}") from exc
        if words and Path(words[0]).name == "env" and len(words) == 2:
            words = words[1:]
        if len(words) != 1:
            raise CoordinatorError(f"unsupported script shebang: {first_line}")
        interpreter = Path(words[0]).name
        if interpreter in {"python", "python3"}:
            return ["python3", "-c", body]
        if interpreter not in {"sh", "bash"}:
            raise CoordinatorError(f"unsupported script shebang: {first_line}")
    return [interpreter, "-ec", body]


def main(argv: Iterable[str] | None = None) -> int:
    selected = list(sys.argv[1:] if argv is None else argv)
    if selected[:1] and selected[0] in OVERFLOW_EXECUTORS:
        # An overflow executor is started by the broker as a placed job's worker and has
        # its own options and carried command, so it parses the rest of the line itself.
        module = importlib.import_module(OVERFLOW_EXECUTORS[selected[0]][0])
        return module.main(selected[1:])
    args = build_parser().parse_args(selected)
    try:
        return run(args, out=sys.stdout)
    except CoordinatorError as exc:
        if args.json and exc.code is not None:
            print(
                json.dumps({"code": exc.code, "message": str(exc)}, sort_keys=True),
                file=sys.stderr,
            )
        else:
            print(f"error: {exc}", file=sys.stderr)
        return 2
