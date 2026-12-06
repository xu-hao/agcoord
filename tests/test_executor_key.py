"""Creating the key of the service account a Google Cloud executor acts as.

``agc overflow-gcp-batch create-executor-key`` and the same command under ``overflow-gcp-run``
run as real subprocesses against the fake ``gcloud`` described in ``gcp_fakes``.  Nothing here
contacts a cloud API, and ``HOME`` is a test directory, so the operator's own key is never read
or replaced.
"""

from __future__ import annotations

import errno
import json
import os
from pathlib import Path
import shlex
import stat
import subprocess
import sys

import pytest

import agcoord
from gcp_fakes import PRIVATE_KEY, PROJECT, Cloud


ACCOUNT = f"agcoord-overflow-executor@{PROJECT}.iam.gserviceaccount.com"
KEY = Path(".config", "agcoord", "overflow-executor.json")
FIRST_KEY_ID = "0123456789abcdef0123456789abcdef01234567"


@pytest.fixture(params=["overflow-gcp-batch", "overflow-gcp-run"])
def cloud(request: pytest.FixtureRequest, tmp_path: Path) -> Cloud:
    return Cloud(tmp_path, request.param)


@pytest.fixture
def home(tmp_path: Path) -> Path:
    home = tmp_path / "home"
    home.mkdir()
    return home


def _create(
    cloud: Cloud,
    home: Path,
    *options: str,
    hook: str | None = None,
) -> subprocess.CompletedProcess[str]:
    pythonpath = [str(Path(agcoord.__file__).resolve().parents[1])]
    if hook is not None:
        hook_dir = cloud.state / "hook"
        hook_dir.mkdir(exist_ok=True)
        (hook_dir / "sitecustomize.py").write_text(hook, encoding="utf-8")
        pythonpath.insert(0, str(hook_dir))
    return subprocess.run(
        [
            sys.executable,
            "-m",
            "agcoord",
            cloud.executor,
            "create-executor-key",
            f"--project={PROJECT}",
            f"--iam-account={ACCOUNT}",
            *options,
        ],
        env={
            "PATH": f"{cloud.bin}{os.pathsep}{os.environ['PATH']}",
            "HOME": str(home),
            "PYTHONPATH": os.pathsep.join(pythonpath),
            "FAKE_STATE": str(cloud.state),
        },
        capture_output=True,
        text=True,
        timeout=60,
    )


def _mode(path: Path) -> int:
    return stat.S_IMODE(path.lstat().st_mode)


def _keys_created(cloud: Cloud) -> list[list[str]]:
    return cloud.called("iam", "service-accounts", "keys", "create")


def _assert_private_material_hidden(completed: subprocess.CompletedProcess[str]) -> None:
    output = completed.stdout + completed.stderr
    assert PRIVATE_KEY not in output
    assert "PRIVATE KEY" not in output


def test_it_creates_the_executor_key_privately_and_says_how_pools_use_it(
    cloud: Cloud, home: Path
):
    completed = _create(cloud, home, "--account=owner@example.com")

    assert completed.returncode == 0, completed.stderr
    key = home / KEY
    document = json.loads(key.read_text(encoding="utf-8"))
    assert document["client_email"] == ACCOUNT
    assert document["private_key"] == PRIVATE_KEY
    assert _mode(key) == 0o600
    assert _mode(key.parent) == 0o700
    assert sorted(os.listdir(key.parent)) == [KEY.name]
    # The operator's own login mints the key; the executor account cannot mint its own.
    assert [call for call in cloud.gcloud() if "--account=owner@example.com" not in call] == []
    (call,) = _keys_created(cloud)
    assert call[5] == f"--iam-account={ACCOUNT}"
    assert cloud.state.joinpath("keys-create-umask").read_text() == oct(0o077)
    _assert_private_material_hidden(completed)
    assert FIRST_KEY_ID in completed.stdout
    # The next steps: sign gcloud in as the account, and name it in each pool.
    assert f"gcloud auth activate-service-account {ACCOUNT} --key-file={key}" in completed.stdout
    assert f"--account {ACCOUNT}" in completed.stdout
    assert "gcloud config set account" in completed.stdout


def test_it_never_overwrites_an_existing_executor_key_without_replace(
    cloud: Cloud, home: Path
):
    key = home / KEY
    key.parent.mkdir(parents=True)
    key.write_text("existing key\n", encoding="utf-8")

    completed = _create(cloud, home)

    assert completed.returncode == 1
    assert "--replace" in completed.stderr
    assert key.read_text(encoding="utf-8") == "existing key\n"
    assert _keys_created(cloud) == []


def test_a_rotated_key_is_activated_before_the_old_one_is_revoked(cloud: Cloud, home: Path):
    key = home / KEY
    key.parent.mkdir(parents=True, mode=0o700)
    key.write_text(
        json.dumps({"private_key_id": "old0key0id", "private_key": "OLDPRIVATEKEYMATERIAL"}),
        encoding="utf-8",
    )
    key.chmod(0o600)
    cloud.answer("key-ids", ["new0key0id"])

    completed = _create(cloud, home, "--replace")

    assert completed.returncode == 0, completed.stderr
    assert json.loads(key.read_text(encoding="utf-8"))["private_key_id"] == "new0key0id"
    assert _mode(key) == 0o600
    activate = completed.stdout.index(f"gcloud auth activate-service-account {ACCOUNT}")
    revoke = completed.stdout.index(
        f"gcloud iam service-accounts keys delete old0key0id --iam-account={ACCOUNT} "
        f"--project={PROJECT}"
    )
    # gcloud keeps using the old key until the new one is activated, so revoking it first
    # would stop every pool.
    assert activate < revoke
    _assert_private_material_hidden(completed)
    assert "OLDPRIVATEKEYMATERIAL" not in completed.stdout + completed.stderr


def test_an_explicit_output_path_is_named_in_the_activation(
    cloud: Cloud, home: Path, tmp_path: Path
):
    # A space in the path must survive copying the printed command into a shell.
    output = tmp_path / "my keys" / "executor.json"

    completed = _create(cloud, home, f"--output={output}")

    assert completed.returncode == 0, completed.stderr
    assert _mode(output) == 0o600
    assert not (home / KEY).exists()
    (line,) = [
        line for line in completed.stdout.splitlines() if "activate-service-account" in line
    ]
    command = shlex.split(line[line.index("gcloud auth activate-service-account") :])
    assert command == [
        "gcloud",
        "auth",
        "activate-service-account",
        ACCOUNT,
        f"--key-file={output}",
    ]
    _assert_private_material_hidden(completed)


def test_the_executor_key_is_never_written_to_standard_output(cloud: Cloud, home: Path):
    completed = _create(cloud, home, "--output=-")

    assert completed.returncode == 1
    assert "standard output" in completed.stderr
    assert _keys_created(cloud) == []


@pytest.mark.parametrize("link_errno", [errno.EPERM, errno.ENOTSUP])
@pytest.mark.parametrize("rename_supported", [True, False])
def test_no_hardlinks_never_overwrites_an_appeared_executor_key(
    cloud: Cloud, home: Path, link_errno: int, rename_supported: bool
):
    if rename_supported and sys.platform != "linux":
        pytest.skip("renameat2 is Linux-specific")
    key = home / KEY
    rename_hook = (
        ""
        if rename_supported
        else (
            "import ctypes, errno, types\n"
            "def fake_renameat2(olddirfd, oldpath, newdirfd, newpath, flags):\n"
            "    ctypes.set_errno(errno.ENOSYS)\n"
            "    return -1\n"
            "ctypes.CDLL = lambda *args, **kwargs: types.SimpleNamespace(renameat2=fake_renameat2)\n"
        )
    )
    hook = (
        "import os\n"
        "def fail_link(src, dst, *args, **kwargs):\n"
        f"    with open({str(key)!r}, 'w', encoding='utf-8') as f:\n"
        "        f.write('existing executor key\\n')\n"
        f"    raise OSError({link_errno}, os.strerror({link_errno}), src, None, dst)\n"
        "def forbid_rename(*args, **kwargs):\n"
        "    raise AssertionError('os.rename must not be used for no-replace install')\n"
        "os.link = fail_link\n"
        "os.rename = forbid_rename\n"
        f"{rename_hook}"
    )

    completed = _create(cloud, home, hook=hook)

    assert completed.returncode == 1
    if rename_supported:
        assert "appeared while the key was being created" in completed.stderr
    else:
        assert "--output" in completed.stderr
        assert "hard link" in completed.stderr.lower()
    assert key.read_text(encoding="utf-8") == "existing executor key\n"
    assert sorted(os.listdir(key.parent)) == [KEY.name]
    _assert_private_material_hidden(completed)
