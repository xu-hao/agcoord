"""Creating this workstation's result-cache client key through the operator's ``gcloud``.

``agc overflow-gcp-batch create-result-cache-key`` and the same command under
``overflow-gcp-run`` run as real subprocesses against the fake ``gcloud`` described in
``gcp_fakes``.  Nothing here contacts a cloud API, and ``HOME`` is a test directory, so the
operator's own key is never read or replaced.
"""

from __future__ import annotations

import errno
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

import pytest

import agcoord
from gcp_fakes import PRIVATE_KEY, PROJECT, Cloud


ACCOUNT = f"agcoord-result-cache-client@{PROJECT}.iam.gserviceaccount.com"
KEY = Path(".config", "agcoord", "result-cache-client.json")
SECRET = "FAKEPRIVATEKEYMATERIALNEVERPRINTED"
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
            "create-result-cache-key",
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
    assert SECRET not in output
    assert "PRIVATE KEY" not in output


def test_the_key_is_created_through_the_named_account(cloud: Cloud, home: Path):
    completed = _create(cloud, home, "--account=pool-b@example.com")

    assert completed.returncode == 0, completed.stderr
    calls = cloud.gcloud()
    assert _keys_created(cloud)
    assert [call for call in calls if "--account=pool-b@example.com" not in call] == []


def test_it_creates_the_default_key_privately_and_never_prints_it(cloud: Cloud, home: Path):
    completed = _create(cloud, home)

    assert completed.returncode == 0, completed.stderr
    key = home / KEY
    assert json.loads(key.read_text(encoding="utf-8"))["private_key"] == PRIVATE_KEY
    assert _mode(key) == 0o600
    assert _mode(key.parent) == 0o700
    # gcloud wrote the key under umask 077 into a private directory beside the final path,
    # from which it was moved into place; nothing else is left behind.
    (call,) = _keys_created(cloud)
    written = Path(call[4])
    assert written.parent.parent == key.parent
    assert call[5:] == [f"--iam-account={ACCOUNT}", f"--project={PROJECT}", "--quiet"]
    assert cloud.state.joinpath("keys-create-umask").read_text() == oct(0o077)
    assert sorted(os.listdir(key.parent)) == [KEY.name]
    _assert_private_material_hidden(completed)
    assert FIRST_KEY_ID in completed.stdout
    assert str(key) in completed.stdout


@pytest.mark.parametrize("existing", ["file", "dangling-link"])
def test_it_never_overwrites_an_existing_key_without_replace(
    cloud: Cloud, home: Path, existing: str
):
    key = home / KEY
    key.parent.mkdir(parents=True)
    if existing == "file":
        key.write_text("existing key\n", encoding="utf-8")
    else:
        key.symlink_to(home / "missing.json")

    completed = _create(cloud, home)

    assert completed.returncode == 1
    assert "--replace" in completed.stderr
    if existing == "file":
        assert key.read_text(encoding="utf-8") == "existing key\n"
    else:
        assert key.is_symlink() and not key.exists()
    assert _keys_created(cloud) == []


def test_replace_installs_a_new_key_and_names_the_old_one_for_revocation(
    cloud: Cloud, home: Path
):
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
    assert sorted(os.listdir(key.parent)) == [KEY.name]
    assert "new0key0id" in completed.stdout
    assert (
        f"gcloud iam service-accounts keys delete old0key0id --iam-account={ACCOUNT} "
        f"--project={PROJECT}"
    ) in completed.stdout
    _assert_private_material_hidden(completed)
    assert "OLDPRIVATEKEYMATERIAL" not in completed.stdout + completed.stderr


def test_an_explicit_output_path_is_created_privately(
    cloud: Cloud, home: Path, tmp_path: Path
):
    output = tmp_path / "keys" / "client.json"

    completed = _create(cloud, home, f"--output={output}")

    assert completed.returncode == 0, completed.stderr
    assert json.loads(output.read_text(encoding="utf-8"))["client_email"] == ACCOUNT
    assert _mode(output) == 0o600
    assert _mode(output.parent) == 0o700
    assert not (home / KEY).exists()
    # Local jobs find a key outside the default path only through the pool's executor.
    assert f"--result-cache-key {output}" in completed.stdout
    _assert_private_material_hidden(completed)


def test_a_failed_key_creation_leaves_nothing_behind(cloud: Cloud, home: Path):
    cloud.state.joinpath("gcloud-fails").write_text("create")

    completed = _create(cloud, home)

    assert completed.returncode == 1
    assert "fake gcloud failure" in completed.stderr
    assert os.listdir(home / KEY.parent) == []
    _assert_private_material_hidden(completed)


def test_the_key_is_never_written_to_standard_output(cloud: Cloud, home: Path):
    completed = _create(cloud, home, "--output=-")

    assert completed.returncode == 1
    assert "standard output" in completed.stderr
    assert _keys_created(cloud) == []
    _assert_private_material_hidden(completed)


@pytest.mark.parametrize("link_errno", [errno.EPERM, errno.ENOTSUP])
def test_no_hardlinks_never_falls_back_to_check_then_rename(
    cloud: Cloud, home: Path, link_errno: int
):
    """Force the TOCTOU race between lexists and rename; it must never overwrite the destination."""
    key = home / KEY
    hook = (
        "import ctypes, errno, os, types\n"
        f"TARGET = {str(key)!r}\n"
        "link_attempted = False\n"
        "real_lexists = os.path.lexists\n"
        "def fail_link(src, dst, *args, **kwargs):\n"
        "    global link_attempted\n"
        "    link_attempted = True\n"
        f"    raise OSError({link_errno}, os.strerror({link_errno}), src, None, dst)\n"
        "def racing_lexists(path):\n"
        "    if link_attempted and os.fspath(path) == TARGET:\n"
        "        with open(TARGET, 'w', encoding='utf-8') as f:\n"
        "            f.write('concurrent existing key\\n')\n"
        "        return False\n"
        "    return real_lexists(path)\n"
        "def fake_renameat2(olddirfd, oldpath, newdirfd, newpath, flags):\n"
        "    ctypes.set_errno(errno.EINVAL)\n"
        "    return -1\n"
        "os.link = fail_link\n"
        "os.path.lexists = racing_lexists\n"
        "ctypes.CDLL = lambda *args, **kwargs: types.SimpleNamespace(renameat2=fake_renameat2)\n"
    )

    completed = _create(cloud, home, hook=hook)

    assert completed.returncode == 1
    assert "--output" in completed.stderr
    assert "hard link" in completed.stderr.lower()
    assert not key.exists() or key.read_text(encoding="utf-8") == "concurrent existing key\n"
    assert [name for name in os.listdir(key.parent) if name != KEY.name] == []
    _assert_private_material_hidden(completed)


@pytest.mark.parametrize(
    ("link_errno", "rename_mode"),
    [
        (errno.EPERM, "EINVAL"),
        (errno.ENOTSUP, "ENOSYS"),
        (errno.EPERM, "ENOTSUP"),
        (errno.ENOTSUP, "EPERM"),
        (errno.EPERM, "missing"),
        (errno.ENOTSUP, "non-linux"),
    ],
)
@pytest.mark.parametrize("destination", ["absent", "appeared"])
def test_no_hardlinks_and_no_rename_noreplace_fails_closed(
    cloud: Cloud, home: Path, link_errno: int, rename_mode: str, destination: str
):
    key = home / KEY
    if rename_mode == "non-linux":
        platform_hook = "import sys\nsys.platform = 'darwin'\n"
    elif rename_mode == "missing":
        platform_hook = (
            "import ctypes, types\n"
            "ctypes.CDLL = lambda *args, **kwargs: types.SimpleNamespace()\n"
        )
    else:
        platform_hook = (
            "import ctypes, errno, types\n"
            "def fake_renameat2(olddirfd, oldpath, newdirfd, newpath, flags):\n"
            f"    ctypes.set_errno(errno.{rename_mode})\n"
            "    return -1\n"
            "ctypes.CDLL = lambda *args, **kwargs: types.SimpleNamespace(renameat2=fake_renameat2)\n"
        )
    appear_hook = (
        f"    with open({str(key)!r}, 'w', encoding='utf-8') as f:\n"
        "        f.write('existing key\\n')\n"
        if destination == "appeared"
        else ""
    )
    hook = (
        "import os\n"
        "def fail_link(src, dst, *args, **kwargs):\n"
        f"{appear_hook}"
        f"    raise OSError({link_errno}, os.strerror({link_errno}), src, None, dst)\n"
        "def forbid_rename(*args, **kwargs):\n"
        "    raise AssertionError('os.rename must not be used for no-replace install')\n"
        "os.link = fail_link\n"
        "os.rename = forbid_rename\n"
        f"{platform_hook}"
    )

    completed = _create(cloud, home, hook=hook)

    assert completed.returncode == 1
    assert "--output" in completed.stderr
    assert "hard link" in completed.stderr.lower()
    assert FIRST_KEY_ID in completed.stderr
    assert f"gcloud iam service-accounts keys delete {FIRST_KEY_ID}" in completed.stderr
    if destination == "appeared":
        assert key.read_text(encoding="utf-8") == "existing key\n"
        assert sorted(os.listdir(key.parent)) == [KEY.name]
    else:
        assert not key.exists()
        assert os.listdir(key.parent) == []
    _assert_private_material_hidden(completed)


@pytest.mark.skipif(sys.platform != "linux", reason="renameat2 is Linux-specific")
@pytest.mark.parametrize("link_errno", [errno.EPERM, errno.ENOTSUP])
@pytest.mark.parametrize("destination", ["absent", "file", "dangling-link"])
def test_no_hardlinks_uses_linux_renameat2_noreplace(
    cloud: Cloud, home: Path, link_errno: int, destination: str
):
    key = home / KEY
    if destination == "file":
        appear_hook = (
            f"    with open({str(key)!r}, 'w', encoding='utf-8') as f:\n"
            "        f.write('concurrent existing key\\n')\n"
        )
    elif destination == "dangling-link":
        appear_hook = f"    os.symlink({str(home / 'missing.json')!r}, {str(key)!r})\n"
    else:
        appear_hook = ""
    hook = (
        "import os\n"
        "def fail_link(src, dst, *args, **kwargs):\n"
        f"{appear_hook}"
        f"    raise OSError({link_errno}, os.strerror({link_errno}), src, None, dst)\n"
        "def forbid_rename(*args, **kwargs):\n"
        "    raise AssertionError('os.rename must not be used for no-replace install')\n"
        "os.link = fail_link\n"
        "os.rename = forbid_rename\n"
    )

    completed = _create(cloud, home, hook=hook)

    if destination == "absent":
        assert completed.returncode == 0, completed.stderr
        assert json.loads(key.read_text(encoding="utf-8"))["private_key"] == PRIVATE_KEY
        assert _mode(key) == 0o600
        assert sorted(os.listdir(key.parent)) == [KEY.name]
    else:
        assert completed.returncode == 1
        assert "appeared while the key was being created" in completed.stderr
        assert f"gcloud iam service-accounts keys delete {FIRST_KEY_ID}" in completed.stderr
        if destination == "file":
            assert key.read_text(encoding="utf-8") == "concurrent existing key\n"
        else:
            assert key.is_symlink() and not key.exists()
        assert sorted(os.listdir(key.parent)) == [KEY.name]
    _assert_private_material_hidden(completed)


def test_replace_still_works_without_hardlinks_or_rename_noreplace(cloud: Cloud, home: Path):
    key = home / KEY
    key.parent.mkdir(parents=True, mode=0o700)
    key.write_text(
        json.dumps({"private_key_id": "old0key0id", "private_key": "OLDPRIVATEKEYMATERIAL"}),
        encoding="utf-8",
    )
    key.chmod(0o600)
    cloud.answer("key-ids", ["new0key0id"])
    hook = (
        "import ctypes, errno, os, types\n"
        "def fail_link(src, dst, *args, **kwargs):\n"
        "    raise OSError(errno.EPERM, os.strerror(errno.EPERM), src, None, dst)\n"
        "def fake_renameat2(olddirfd, oldpath, newdirfd, newpath, flags):\n"
        "    ctypes.set_errno(errno.ENOSYS)\n"
        "    return -1\n"
        "os.link = fail_link\n"
        "ctypes.CDLL = lambda *args, **kwargs: types.SimpleNamespace(renameat2=fake_renameat2)\n"
    )

    completed = _create(cloud, home, "--replace", hook=hook)

    assert completed.returncode == 0, completed.stderr
    assert json.loads(key.read_text(encoding="utf-8"))["private_key_id"] == "new0key0id"
    assert _mode(key) == 0o600
    assert sorted(os.listdir(key.parent)) == [KEY.name]
    assert "old0key0id" in completed.stdout
    _assert_private_material_hidden(completed)
