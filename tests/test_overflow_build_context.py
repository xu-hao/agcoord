"""Behavioral tests for live worktree changes and read failures while writing an image build context."""

from __future__ import annotations

import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import textwrap

import pytest

from agcoord.overflow_image import write_build_context
from agcoord.queue import CoordinatorClient
from conftest import RunningCoordinator, caller_environment, wait_for, write_broker_config


def _git(repo: Path, *args: str) -> str:
    completed = subprocess.run(
        [
            "git",
            "-C",
            str(repo),
            "-c",
            "user.name=AGCoord test",
            "-c",
            "user.email=agcoord@example.invalid",
            *args,
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


def _init_overflow_repo(root: Path) -> tuple[Path, str]:
    repo = root / "repo"
    subprocess.run(["git", "init", "-q", str(repo)], check=True)
    (repo / ".gitignore").write_text("secret.env\n", encoding="utf-8")
    (repo / ".agcoord").mkdir()
    (repo / ".agcoord" / "overflow.json").write_text(
        json.dumps({"image": "example-toolchain:1"}),
        encoding="utf-8",
    )
    # Exceeds the default 64 KiB Linux pipe buffer so streamed `docker build -` blocks
    # after `source_files` finishes and before alphabetically later `z_*` entries are read.
    (repo / "a_padding.bin").write_bytes(b"p" * (384 * 1024))
    (repo / "tracked.txt").write_text("committed\n", encoding="utf-8")
    (repo / "z_tracked.txt").write_text("tracked-z\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "initial")
    head = _git(repo, "rev-parse", "HEAD")
    (repo / "secret.env").write_text("API_KEY=local-only\n", encoding="utf-8")
    (repo / "kept_untracked.txt").write_text("keep-me\n", encoding="utf-8")
    return repo, head


def _log_text(client: CoordinatorClient, run_id: str) -> str:
    chunks: list[bytes] = []
    offset = 0
    while True:
        page = client.log(run_id, offset=offset)
        import base64

        data = base64.b64decode(page["data"])
        chunks.append(data)
        offset = int(page["next_offset"])
        if page["eof"]:
            break
    return b"".join(chunks).decode("utf-8", errors="replace")


def _install_fake_ssh_pool_tools(base: Path) -> tuple[Path, Path]:
    """Install fake local `docker` and `ssh` tools that capture the streamed build context.

    When `$FAKE_POOL_STATE/delete_on_build` names an existing file path, `ssh` unlinks that
    path right after reading the first 512 bytes of the streamed `docker build -` tar context
    (after `source_files` finished and before `write_build_context` reaches `z_*` entries).
    """
    bin_dir = base / "fake-ssh-bin"
    state = base / "fake-ssh-state"
    bin_dir.mkdir(parents=True)
    state.mkdir(parents=True)

    docker = bin_dir / "docker"
    docker.write_text(
        f"#!{sys.executable}\n"
        + textwrap.dedent(
            """\
            import pathlib, sys, tarfile

            argv = sys.argv[1:]
            if argv[:2] == ["save", "-o"]:
                with tarfile.open(argv[2], "w"):
                    pass
                raise SystemExit(0)
            if argv[:2] == ["image", "ls"]:
                raise SystemExit(0)
            if argv[:2] == ["builder", "prune"]:
                raise SystemExit(0)
            raise SystemExit(0)
            """
        ),
        encoding="utf-8",
    )
    docker.chmod(0o755)

    ssh = bin_dir / "ssh"
    ssh.write_text(
        f"#!{sys.executable}\n"
        + textwrap.dedent(
            """\
            import os, pathlib, shlex, subprocess, sys

            state = pathlib.Path(os.environ["FAKE_POOL_STATE"])
            remote_cmd = sys.argv[-1]
            words = shlex.split(remote_cmd)

            if words[:2] == ["docker", "image"] and words[2] == "inspect":
                raise SystemExit(0)
            if words[:2] == ["docker", "build"] and words[-1] == "-":
                first = sys.stdin.buffer.read(512)
                marker = state / "delete_on_build"
                if marker.is_file():
                    target = pathlib.Path(marker.read_text(encoding="utf-8").strip())
                    if not target.is_absolute() and (state / "active_cwd").is_file():
                        target = pathlib.Path((state / "active_cwd").read_text(encoding="utf-8").strip()) / target
                    try:
                        target.unlink()
                    except FileNotFoundError:
                        pass
                rest = sys.stdin.buffer.read()
                (state / "context.tar").write_bytes(first + rest)
                raise SystemExit(0)
            if words and words[0] == "timeout":
                idx = words.index("run")
                # Locate the `/bin/sh -c ... agcoord CMD...` payload wrapped by container_command.
                sh_idx = words.index("/bin/sh", idx)
                completed = subprocess.run(words[sh_idx:])
                raise SystemExit(completed.returncode)
            raise SystemExit(0)
            """
        ),
        encoding="utf-8",
    )
    ssh.chmod(0o755)
    return bin_dir, state


def _install_fake_gcp_batch_tools(base: Path) -> tuple[Path, Path]:
    """Install fake local `docker` and `gcloud` tools for `agc overflow-gcp-batch`.

    Here `build_job_image` runs `docker build -q -t IMAGE -` locally on this machine, copying
    the worktree into the build context stream. When `$FAKE_GCP_STATE/delete_on_build` is set,
    fake `docker` unlinks the target file right after reading the first 512 bytes of `stdin`.
    """
    bin_dir = base / "fake-gcp-bin"
    state = base / "fake-gcp-state"
    bin_dir.mkdir(parents=True)
    state.mkdir(parents=True)

    docker = bin_dir / "docker"
    docker.write_text(
        f"#!{sys.executable}\n"
        + textwrap.dedent(
            """\
            import json, os, pathlib, sys

            state = pathlib.Path(os.environ["FAKE_GCP_STATE"])
            argv = sys.argv[1:]
            if argv and argv[0] == "build" and argv[-1] == "-":
                first = sys.stdin.buffer.read(512)
                marker = state / "delete_on_build"
                if marker.is_file():
                    target = pathlib.Path(marker.read_text(encoding="utf-8").strip())
                    try:
                        target.unlink()
                    except FileNotFoundError:
                        pass
                rest = sys.stdin.buffer.read()
                (state / "context.tar").write_bytes(first + rest)
                raise SystemExit(0)
            if argv[:2] == ["image", "inspect"]:
                image = argv[-1]
                repo = image.rsplit(":", 1)[0]
                print(json.dumps([f"{repo}@sha256:" + "a" * 64]))
                raise SystemExit(0)
            if argv and argv[0] == "login":
                sys.stdin.read()
                raise SystemExit(0)
            raise SystemExit(0)
            """
        ),
        encoding="utf-8",
    )
    docker.chmod(0o755)

    gcloud = bin_dir / "gcloud"
    gcloud.write_text(
        f"#!{sys.executable}\n"
        + textwrap.dedent(
            """\
            import json, os, pathlib, sys

            state = pathlib.Path(os.environ["FAKE_GCP_STATE"])
            argv = [a for a in sys.argv[1:] if not a.startswith("--project=") and not a.startswith("--format=")]
            if argv[:2] == ["auth", "print-access-token"]:
                print("fake-token")
                raise SystemExit(0)
            if argv[:3] == ["batch", "jobs", "submit"]:
                (state / "submitted_job.json").write_text(sys.stdin.read(), encoding="utf-8")
                print(json.dumps({"uid": "uid-1", "createTime": "2026-12-24T00:00:00Z"}))
                raise SystemExit(0)
            if argv[:3] == ["batch", "jobs", "describe"]:
                seen = state / "polled_once"
                if not seen.exists():
                    seen.touch()
                    print(json.dumps({"status": {"state": "RUNNING"}}))
                else:
                    print(json.dumps({"status": {"state": "SUCCEEDED"}}))
                raise SystemExit(0)
            if argv[:2] == ["logging", "read"]:
                emitted = state / "logged_once"
                if not emitted.exists():
                    emitted.touch()
                    print(json.dumps([{
                        "insertId": "1",
                        "timestamp": "2026-12-24T00:00:01Z",
                        "textPayload": "gcp-batch-ran-ok",
                    }]))
                else:
                    print("[]")
                raise SystemExit(0)
            raise SystemExit(0)
            """
        ),
        encoding="utf-8",
    )
    gcloud.chmod(0o755)
    return bin_dir, state


def _start_ssh_overflow_broker(
    tmp_path: Path, bin_dir: Path, pool_state: Path
) -> tuple[RunningCoordinator, CoordinatorClient, Path]:
    state_dir = tmp_path / "broker-state"
    executor_wrapper = tmp_path / "run-overflow-ssh"
    executor_wrapper.write_text(
        f"#!{sys.executable}\n"
        + textwrap.dedent(
            f"""\
            import os, pathlib, sys
            os.environ["FAKE_POOL_STATE"] = {str(pool_state)!r}
            os.environ["PATH"] = {str(bin_dir)!r} + os.pathsep + os.environ.get("PATH", "")
            (pathlib.Path({str(pool_state)!r}) / "active_cwd").write_text(os.getcwd(), encoding="utf-8")
            from agcoord.overflow_ssh import main
            raise SystemExit(main(["builder@workstation", *sys.argv[1:]]))
            """
        ),
        encoding="utf-8",
    )
    executor_wrapper.chmod(0o755)
    write_broker_config(
        state_dir,
        overflow_pools=[
            {
                "name": "ssh-pool",
                "capacities": {"jobs": 2, "cpu": 4},
                "executor": [str(executor_wrapper)],
                "wait_threshold": 0,
                "max_runtime": 60,
            }
        ],
    )
    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
    client = running.start()
    return running, client, state_dir


def _start_gcp_batch_overflow_broker(
    tmp_path: Path, bin_dir: Path, gcp_state: Path
) -> tuple[RunningCoordinator, CoordinatorClient, Path]:
    state_dir = tmp_path / "gcp-broker-state"
    executor_wrapper = tmp_path / "run-overflow-gcp-batch"
    executor_wrapper.write_text(
        f"#!{sys.executable}\n"
        + textwrap.dedent(
            f"""\
            import os, sys
            os.environ["FAKE_GCP_STATE"] = {str(gcp_state)!r}
            os.environ["PATH"] = {str(bin_dir)!r} + os.pathsep + os.environ.get("PATH", "")
            from agcoord.overflow_gcp_batch import main
            raise SystemExit(
                main([
                    "--project", "test-proj",
                    "--region", "us-central1",
                    "--registry", "us-central1-docker.pkg.dev/test-proj/agcoord-overflow",
                    "--poll-interval", "0.02",
                    *sys.argv[1:],
                ])
            )
            """
        ),
        encoding="utf-8",
    )
    executor_wrapper.chmod(0o755)
    write_broker_config(
        state_dir,
        overflow_pools=[
            {
                "name": "gcp-pool",
                "capacities": {"jobs": 2, "cpu": 4},
                "executor": [str(executor_wrapper)],
                "wait_threshold": 0,
                "max_runtime": 60,
            }
        ],
    )
    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
    client = running.start()
    return running, client, state_dir


def test_untracked_dot_merge_file_deleted_after_listing_is_left_out_of_build_context(
    tmp_path: Path,
):
    repo, _ = _init_overflow_repo(tmp_path)
    # `!` (0x21) sorts before `.` (0x2e) and exceeds tarfile's 10 KiB stream buffer, so the
    # first flush to `stream.write` happens after `source_files` finished and before
    # `.merge_file_9VAP38` is opened.
    (repo / "!padding.bin").write_bytes(b"!" * (16 * 1024))
    merge_temp = repo / ".merge_file_9VAP38"
    merge_temp.write_text("ephemeral merge driver temp\n", encoding="utf-8")

    class UnlinkOnFirstWrite(io.BytesIO):
        def __init__(self) -> None:
            super().__init__()
            self._unlinked = False

        def write(self, data: bytes | bytearray | memoryview) -> int:
            if not self._unlinked:
                self._unlinked = True
                merge_temp.unlink()
            return super().write(data)

    stream = UnlinkOnFirstWrite()
    count = write_build_context(repo, "example-toolchain:1", stream)
    assert not merge_temp.exists()

    stream.seek(0)
    with tarfile.open(fileobj=stream) as archive:
        names = set(archive.getnames())
        assert archive.extractfile("workspace/tracked.txt").read() == b"committed\n"
        assert archive.extractfile("workspace/kept_untracked.txt").read() == b"keep-me\n"
    assert "workspace/.merge_file_9VAP38" not in names
    assert "workspace/secret.env" not in names
    workspace_files = [n for n in names if n.startswith("workspace/")]
    assert count == len(workspace_files)


def test_untracked_file_deleted_between_listing_and_reading_keeps_remote_check_alive(
    tmp_path: Path,
):
    repo, _ = _init_overflow_repo(tmp_path)
    vanishing = repo / "z_merge_file_9VAP38"
    vanishing.write_text("ephemeral\n", encoding="utf-8")
    bin_dir, pool_state = _install_fake_ssh_pool_tools(tmp_path)
    (pool_state / "delete_on_build").write_text(str(vanishing), encoding="utf-8")

    running, client, _ = _start_ssh_overflow_broker(tmp_path, bin_dir, pool_state)
    try:
        run_id = client.submit(
            ["/bin/sh", "-c", "echo remote-check-alive"],
            checkout=str(repo),
            label="vanishing untracked file",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(run_id)["status"] in {"passed", "failed", "interrupted"},
            "run never finished",
        )
        row = client.status(run_id)
        log = _log_text(client, run_id)
        assert row["status"] == "passed", f"row={row}\nlog={log}"
        assert row["exit_status"] == 0
        assert row["failure_reason"] is None
        assert "remote-check-alive\n" in log
        assert "Traceback" not in log

        with tarfile.open(pool_state / "context.tar") as archive:
            names = set(archive.getnames())
        assert {
            "Dockerfile",
            "workspace/a_padding.bin",
            "workspace/tracked.txt",
            "workspace/z_tracked.txt",
            "workspace/kept_untracked.txt",
        } <= names
        assert "workspace/z_merge_file_9VAP38" not in names
        assert "workspace/secret.env" not in names
    finally:
        running.stop()


def test_tracked_file_deleted_between_listing_and_reading_with_and_without_exact_head(
    tmp_path: Path,
):
    repo, head = _init_overflow_repo(tmp_path)
    bin_dir, pool_state = _install_fake_ssh_pool_tools(tmp_path)
    running, client, _ = _start_ssh_overflow_broker(tmp_path, bin_dir, pool_state)
    try:
        # 1. Without an exact head: treated like a tracked file deleted before the listing
        #    (omitted from the context, check runs and passes).
        (pool_state / "delete_on_build").write_text(str(repo / "z_tracked.txt"), encoding="utf-8")
        without_head = client.submit(
            ["/bin/sh", "-c", "echo ran-without-exact-head"],
            checkout=str(repo),
            label="vanishing tracked file without exact head",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(without_head)["status"] in {"passed", "failed", "interrupted"},
            "check without exact head never finished",
        )
        row_without = client.status(without_head)
        log_without = _log_text(client, without_head)
        assert row_without["status"] == "passed", f"row={row_without}\nlog={log_without}"
        assert row_without["exit_status"] == 0
        assert row_without["failure_reason"] is None
        assert "ran-without-exact-head\n" in log_without
        assert "Traceback" not in log_without
        with tarfile.open(pool_state / "context.tar") as archive:
            assert "workspace/z_tracked.txt" not in set(archive.getnames())
            assert "workspace/tracked.txt" in set(archive.getnames())

        # Restore z_tracked.txt for the exact-head runs.
        (repo / "z_tracked.txt").write_text("tracked-z\n", encoding="utf-8")

        # 2. Check bound to an exact head (`head_sha=head`): deleting z_tracked.txt between
        #    listing and reading ends the row with its named reason and says in one sentence
        #    which file is missing, without running the check or tripping the pool.
        (pool_state / "delete_on_build").write_text(str(repo / "z_tracked.txt"), encoding="utf-8")
        with_head = client.submit(
            ["/bin/sh", "-c", "echo must-not-run && exit 0"],
            checkout=str(repo),
            head_sha=head,
            label="vanishing tracked file with exact head",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(with_head)["status"] in {"passed", "failed", "interrupted"},
            "exact-head check never finished",
        )
        row_with = client.status(with_head)
        log_with = _log_text(client, with_head)
        assert row_with["status"] == "interrupted", f"row={row_with}\nlog={log_with}"
        assert row_with["exit_status"] == 125
        assert row_with["failure_reason"] == "overflow-build-context-failed"
        assert "must-not-run" not in log_with
        assert "Traceback" not in log_with
        assert "z_tracked.txt" in log_with
        assert "missing" in log_with.lower()

        # 3. A standalone `full` gate (always bound to an exact head in a clean gate tree)
        #    where z_tracked.txt disappears between listing and reading reports the same
        #    missing-file sentence and named failure reason.
        (repo / "z_tracked.txt").write_text("tracked-z\n", encoding="utf-8")
        (repo / "kept_untracked.txt").unlink()
        (pool_state / "delete_on_build").write_text("z_tracked.txt", encoding="utf-8")
        full_id = client.submit(
            ["/bin/sh", "-c", "echo full-must-not-run"],
            checkout=str(repo),
            kind="full",
            label="vanishing tracked file in full gate",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(full_id)["status"] in {"passed", "failed", "interrupted"},
            "full gate never finished",
        )
        row_full = client.status(full_id)
        log_full = _log_text(client, full_id)
        assert row_full["status"] == "interrupted", f"row={row_full}\nlog={log_full}"
        assert row_full["exit_status"] == 125
        assert row_full["failure_reason"] == "overflow-build-context-failed"
        assert "full-must-not-run" not in log_full
        assert "Traceback" not in log_full
        assert "z_tracked.txt" in log_full
        assert "missing" in log_full.lower()

        # None of these worktree build-context failures should blame or trip the pool.
        pools = client.snapshot()["overflow_pools"]
        assert pools[0]["available"] is True
        assert pools[0]["consecutive_prestart_failures"] == 0
    finally:
        running.stop()


@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses mode-000 read permissions")
def test_unreadable_file_ends_row_with_its_named_reason_instead_of_traceback_and_exit_1(
    tmp_path: Path,
):
    repo, _ = _init_overflow_repo(tmp_path)
    unreadable = repo / "unreadable.txt"
    unreadable.write_text("unreadable payload\n", encoding="utf-8")
    bin_dir, pool_state = _install_fake_ssh_pool_tools(tmp_path)
    running, client, state_dir = _start_ssh_overflow_broker(tmp_path, bin_dir, pool_state)
    unreadable.chmod(0o000)
    try:
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "agcoord",
                "run",
                "--state-dir",
                str(state_dir),
                "--checkout",
                str(repo),
                "--label",
                "unreadable file in worktree",
                "--overflow",
                "--resource",
                "cpu=2",
                "--",
                "/bin/sh",
                "-c",
                "echo must-not-run",
            ],
            env=caller_environment(),
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert completed.returncode == 125, (completed.stdout, completed.stderr)
        combined = completed.stdout + "\n" + completed.stderr
        assert "Traceback" not in combined
        assert "unreadable.txt" in combined
        assert "overflow-build-context-failed" in combined
        assert "must-not-run" not in combined

        recent = client.snapshot()["recent"]
        assert len(recent) == 1
        row = recent[0]
        assert row["status"] == "interrupted"
        assert row["exit_status"] == 125
        assert row["failure_reason"] == "overflow-build-context-failed"

        shown = subprocess.run(
            [
                sys.executable,
                "-m",
                "agcoord",
                "show",
                row["run_id"],
                "--state-dir",
                str(state_dir),
            ],
            env=caller_environment(),
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        assert "Status: interrupted" in shown.stdout
        assert "Exit: 125 · Failure reason: overflow-build-context-failed" in shown.stdout

        pools = client.snapshot()["overflow_pools"]
        assert pools[0]["available"] is True
        assert pools[0]["consecutive_prestart_failures"] == 0
    finally:
        unreadable.chmod(0o644)
        running.stop()


def test_local_job_image_build_path_matches_remote_worktree_packaging_behavior(
    tmp_path: Path,
):
    repo, head = _init_overflow_repo(tmp_path)
    bin_dir, gcp_state = _install_fake_gcp_batch_tools(tmp_path)
    running, client, _ = _start_gcp_batch_overflow_broker(tmp_path, bin_dir, gcp_state)
    unreadable = repo / "unreadable_local.txt"
    try:
        # 1. Untracked file vanishes while `build_job_image` streams the context locally.
        vanishing = repo / "z_local_merge_file"
        vanishing.write_text("ephemeral\n", encoding="utf-8")
        (gcp_state / "delete_on_build").write_text(str(vanishing), encoding="utf-8")
        run_untracked = client.submit(
            ["/bin/sh", "-c", "true"],
            checkout=str(repo),
            label="gcp local build vanishing untracked",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(run_untracked)["status"] in {"passed", "failed", "interrupted"},
            "gcp untracked check never finished",
        )
        row_u = client.status(run_untracked)
        log_u = _log_text(client, run_untracked)
        assert row_u["status"] == "passed", f"row={row_u}\nlog={log_u}"
        assert "gcp-batch-ran-ok" in log_u
        with tarfile.open(gcp_state / "context.tar") as archive:
            names = set(archive.getnames())
        assert "workspace/z_local_merge_file" not in names
        assert "workspace/tracked.txt" in names
        assert "workspace/kept_untracked.txt" in names

        # 2. Tracked file vanishes without exact head -> omitted, check runs.
        for marker in ("polled_once", "logged_once", "submitted_job.json"):
            (gcp_state / marker).unlink(missing_ok=True)
        (gcp_state / "delete_on_build").write_text(str(repo / "z_tracked.txt"), encoding="utf-8")
        run_tracked_no_head = client.submit(
            ["/bin/sh", "-c", "true"],
            checkout=str(repo),
            label="gcp local build vanishing tracked without head",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(run_tracked_no_head)["status"]
            in {"passed", "failed", "interrupted"},
            "gcp tracked-no-head check never finished",
        )
        assert client.status(run_tracked_no_head)["status"] == "passed"
        with tarfile.open(gcp_state / "context.tar") as archive:
            assert "workspace/z_tracked.txt" not in set(archive.getnames())

        # 3. Tracked file vanishes WITH exact head -> interrupted with overflow-build-context-failed,
        #    naming z_tracked.txt in one sentence without submitting a Batch job.
        (repo / "z_tracked.txt").write_text("tracked-z\n", encoding="utf-8")
        for marker in ("polled_once", "logged_once", "submitted_job.json"):
            (gcp_state / marker).unlink(missing_ok=True)
        (gcp_state / "delete_on_build").write_text(str(repo / "z_tracked.txt"), encoding="utf-8")
        run_tracked_head = client.submit(
            ["/bin/sh", "-c", "true"],
            checkout=str(repo),
            head_sha=head,
            label="gcp local build vanishing tracked with exact head",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(run_tracked_head)["status"]
            in {"passed", "failed", "interrupted"},
            "gcp exact-head check never finished",
        )
        row_th = client.status(run_tracked_head)
        log_th = _log_text(client, run_tracked_head)
        assert row_th["status"] == "interrupted", f"row={row_th}\nlog={log_th}"
        assert row_th["exit_status"] == 125
        assert row_th["failure_reason"] == "overflow-build-context-failed"
        assert "z_tracked.txt" in log_th
        assert "Traceback" not in log_th
        assert not (gcp_state / "submitted_job.json").exists()

        # 4. Unreadable file -> interrupted with overflow-build-context-failed, no Batch submit.
        if os.geteuid() != 0:
            (repo / "z_tracked.txt").write_text("tracked-z\n", encoding="utf-8")
            (gcp_state / "delete_on_build").unlink(missing_ok=True)
            unreadable.write_text("unreadable\n", encoding="utf-8")
            unreadable.chmod(0o000)
            run_unread = client.submit(
                ["/bin/sh", "-c", "true"],
                checkout=str(repo),
                label="gcp local build unreadable file",
                resources={"cpu": 2},
                overflow=True,
                caller_pid=os.getpid(),
                environment=caller_environment(),
            )
            wait_for(
                lambda: client.status(run_unread)["status"]
                in {"passed", "failed", "interrupted"},
                "gcp unreadable check never finished",
            )
            row_ur = client.status(run_unread)
            log_ur = _log_text(client, run_unread)
            assert row_ur["status"] == "interrupted", f"row={row_ur}\nlog={log_ur}"
            assert row_ur["exit_status"] == 125
            assert row_ur["failure_reason"] == "overflow-build-context-failed"
            assert "unreadable_local.txt" in log_ur
            assert "Traceback" not in log_ur
            assert not (gcp_state / "submitted_job.json").exists()
    finally:
        if unreadable.exists():
            unreadable.chmod(0o644)
        running.stop()


def test_remote_command_exiting_122_after_running_keeps_its_failed_verdict(tmp_path: Path):
    repo, _ = _init_overflow_repo(tmp_path)
    bin_dir, pool_state = _install_fake_ssh_pool_tools(tmp_path)
    running, client, _ = _start_ssh_overflow_broker(tmp_path, bin_dir, pool_state)
    try:
        run_id = client.submit(
            ["/bin/sh", "-c", "echo real-command-exit-122 && exit 122"],
            checkout=str(repo),
            label="command exits 122",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(run_id)["status"] in {"passed", "failed", "interrupted"},
            "run exiting 122 never finished",
        )
        row = client.status(run_id)
        log = _log_text(client, run_id)
        assert row["status"] == "failed", f"row={row}\nlog={log}"
        assert row["exit_status"] == 122
        assert row["failure_reason"] is None
        assert "real-command-exit-122\n" in log
    finally:
        running.stop()


@pytest.mark.skipif(os.geteuid() == 0, reason="root bypasses mode-000 read permissions")
def test_gcp_cloud_run_local_build_context_error_ends_with_named_reason(tmp_path: Path):
    repo, head = _init_overflow_repo(tmp_path)
    bin_dir, gcp_state = _install_fake_gcp_batch_tools(tmp_path)
    state_dir = tmp_path / "gcp-run-broker-state"
    executor_wrapper = tmp_path / "run-overflow-gcp-run"
    executor_wrapper.write_text(
        f"#!{sys.executable}\n"
        + textwrap.dedent(
            f"""\
            import os, sys
            os.environ["FAKE_GCP_STATE"] = {str(gcp_state)!r}
            os.environ["PATH"] = {str(bin_dir)!r} + os.pathsep + os.environ.get("PATH", "")
            from agcoord.overflow_gcp_run import main
            raise SystemExit(
                main([
                    "--project", "test-proj",
                    "--region", "us-central1",
                    "--registry", "us-central1-docker.pkg.dev/test-proj/agcoord-overflow",
                    "--poll-interval", "0.02",
                    *sys.argv[1:],
                ])
            )
            """
        ),
        encoding="utf-8",
    )
    executor_wrapper.chmod(0o755)
    write_broker_config(
        state_dir,
        overflow_pools=[
            {
                "name": "gcp-run-pool",
                "capacities": {"jobs": 2, "cpu": 4},
                "executor": [str(executor_wrapper)],
                "wait_threshold": 0,
                "max_runtime": 60,
            }
        ],
    )
    running = RunningCoordinator(state_dir, capacities={"jobs": 1, "cpu": 1})
    client = running.start()
    try:
        (gcp_state / "delete_on_build").write_text(str(repo / "z_tracked.txt"), encoding="utf-8")
        run_id = client.submit(
            ["/bin/sh", "-c", "true"],
            checkout=str(repo),
            head_sha=head,
            label="cloud run exact-head missing tracked file",
            resources={"cpu": 2},
            overflow=True,
            caller_pid=os.getpid(),
            environment=caller_environment(),
        )
        wait_for(
            lambda: client.status(run_id)["status"] in {"passed", "failed", "interrupted"},
            "cloud run exact-head check never finished",
        )
        row = client.status(run_id)
        log = _log_text(client, run_id)
        assert row["status"] == "interrupted", f"row={row}\nlog={log}"
        assert row["exit_status"] == 125
        assert row["failure_reason"] == "overflow-build-context-failed"
        assert "z_tracked.txt" in log
        assert "Traceback" not in log
    finally:
        running.stop()

