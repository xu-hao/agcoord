"""Transactional orchestration for verified managed native-host operations."""

from __future__ import annotations

from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
import shutil
from pathlib import Path
import re
import stat
import subprocess
import tarfile
import tempfile
import time
from typing import Any, Callable, Iterator, Mapping, Sequence
from uuid import uuid4

from . import __version__
from .config import (
    DEFAULT_NATIVE_BROKER_PATH,
    BrokerConfigError,
    NativeBrokerConfig,
    config_path,
    load_broker_config,
    parse_broker_config,
)
from .native_client import (
    NATIVE_IMPLEMENTATION,
    NATIVE_PROTOCOL,
    NativeBrokerCommand,
    NativeClientError,
    on_release_line,
)
from .queue import (
    RUN_ID_ENV,
    CoordinatorPaths,
    STATE_DIR_ENV,
    CoordinatorClient,
    CoordinatorError,
    _validated_maintenance_receipt,
    configured_capacities,
    queue_paths,
    wait,
)
from .resources import ResourceContractError, validate_resource_bindings


MIB = 1024**2
MEMORY_RESERVE_FLOOR = 4 * 1024**3
MEMORY_RESERVE_DIVISOR = 8
TMPFS_BYTES_PER_INODE = 8192

SUDO = Path("/usr/bin/sudo")
SYSTEMCTL = Path("/usr/bin/systemctl")
INSTALLED_BROKER = Path(DEFAULT_NATIVE_BROKER_PATH)
INSTALLED_IMAGE_BWRAP = Path("/usr/libexec/agcoord/agcoord-image-bwrap")
ACTIVE_IMAGE_BWRAP_MARKER = Path("/var/lib/agcoord/native-host-active/local-image-bwrap")
#: Package manifest entries whose installation depends on the nested-``bwrap`` opt-in.
PACKAGED_IMAGE = "/usr/libexec/agcoord/agcoord-image"
PACKAGED_NESTED_BWRAP = "/usr/libexec/agcoord/nested-bwrap/usr/bin/bwrap"
PACKAGED_PROFILE = "/etc/apparmor.d/usr.libexec.agcoord.agcoord-broker"
PACKAGED_BWRAP_PROFILE = (
    "/usr/share/agcoord/apparmor/usr.libexec.agcoord.agcoord-broker.local-image-bwrap"
)
SERVICE = "agcoord-broker.service"
OWNERSHIP_TIMEOUT = 30.0
# A known replacement can be migrating a large spool; keep a separate, finite bound.
STARTUP_TIMEOUT = 600.0
OWNERSHIP_POLL_INTERVAL = 0.1
PACKAGE_NAME = "agcoord-native-host-x86_64-linux.tar.gz"
PROOF_REPOSITORY = "agcoord-native-host-proof"
PROOF_BRANCH = "main"
RELEASE_LINE_UPGRADE_DOCS = "docs/native_host.md#upgrading-across-release-lines"


@contextmanager
def _temporary_proof_repository() -> Iterator[Path]:
    with tempfile.TemporaryDirectory(prefix="agcoord-host-proof-") as raw:
        root = Path(raw).resolve()
        git_dir = root / ".git"
        (git_dir / "objects").mkdir(parents=True)
        (git_dir / "refs" / "heads").mkdir(parents=True)
        (git_dir / "HEAD").write_text(f"ref: refs/heads/{PROOF_BRANCH}\n", encoding="utf-8")
        (git_dir / "config").write_text(
            "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = false\n",
            encoding="utf-8",
        )
        yield root
CHECKER_NAME = "check-native-host-package"
INSTALLER_NAME = "install-native-host"
PROBE_NAME = "test-native-host-enforcement"
MANIFEST_NAME = "./usr/share/doc/agcoord/native-host-manifest.json"
BROKER_NAME = "./usr/libexec/agcoord/agcoord-broker"
BROKER_ASSET_NAME = "agcoord-broker-x86_64-unknown-linux-musl"
USER_BROKER_NAME = "agcoord-broker"
PIN_NAME = "native_host_pin.json"
PIN_PATH = Path(__file__).with_name(PIN_NAME)
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_BROKER_BYTES = 128 * 1024 * 1024
BROKER_READ_SIZE = 1024 * 1024
_SHA256_LINE = re.compile(r"^([0-9a-f]{64})  ([^\r\n]+)\n?$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_RELEASE_BUILD = re.compile(r"^sha256:[0-9a-f]{64}$")
_DRAIN_ID = re.compile(r"^drain-[0-9a-f]{12}$")
_PEP440_VERSION = re.compile(
    r"^[vV]?"
    r"(?:(?P<epoch>\d+)!)?"
    r"(?P<release>\d+(?:\.\d+)*)"
    r"(?P<pre>[-_.]?(?P<pre_l>alpha|a|beta|b|preview|pre|c|rc)[-_.]?(?P<pre_n>\d+)?)?"
    r"(?P<post>(?:-(?P<post_n1>\d+))|(?:[-_.]?(?P<post_l>post|rev|r)[-_.]?(?P<post_n2>\d+)?))?"
    r"(?P<dev>[-_.]?(?P<dev_l>dev)[-_.]?(?P<dev_n>\d+)?)?"
    r"(?:\+(?P<local>[0-9A-Za-z]+(?:[-_.][0-9A-Za-z]+)*))?$",
    re.IGNORECASE,
)
_SEMVER_VERSION = re.compile(
    r"^(?P<release>\d+\.\d+\.\d+)"
    r"(?:-(?P<pre>[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?"
    r"(?:\+(?P<local>[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$"
)
_PRE_LABELS = {
    "a": "a",
    "alpha": "a",
    "b": "b",
    "beta": "b",
    "c": "rc",
    "pre": "rc",
    "preview": "rc",
    "rc": "rc",
}


def _parse_local(raw: str | None) -> tuple[tuple[int, int, str], ...]:
    if not raw:
        return ()
    return tuple(
        (1, int(part), "") if part.isdigit() else (0, 0, part.lower())
        for part in re.split(r"[-_.]", raw)
    )


def _version_sort_key(raw: str) -> tuple[Any, ...]:
    """Return a total-ordered comparison key for one PEP 440 or SemVer string."""
    if not isinstance(raw, str) or not raw or raw != raw.strip():
        raise ValueError(f"unparseable version {raw!r}")
    matched = _PEP440_VERSION.fullmatch(raw)
    if matched is not None:
        epoch = int(matched.group("epoch") or 0)
        release_parts = [int(part) for part in matched.group("release").split(".")]
        while release_parts and release_parts[-1] == 0:
            release_parts.pop()
        release = tuple(release_parts)

        pre_label = matched.group("pre_l")
        post_group = matched.group("post")
        dev_label = matched.group("dev_l")

        if pre_label is None and post_group is None and dev_label is not None:
            pre_key: tuple[int, tuple[tuple[int, int, str], ...]] = (-2, ())
        elif pre_label is None:
            pre_key = (1, ())
        else:
            canonical = _PRE_LABELS[pre_label.lower()]
            pre_num = int(matched.group("pre_n") or 0)
            pre_key = (-1, ((1, 0, canonical), (0, pre_num, "")))

        if post_group is None:
            post_key = (-1, 0)
        else:
            post_num = int(matched.group("post_n1") or matched.group("post_n2") or 0)
            post_key = (0, post_num)

        if dev_label is None:
            dev_key = (1, 0)
        else:
            dev_key = (0, int(matched.group("dev_n") or 0))

        local_key = _parse_local(matched.group("local"))
        return (epoch, release, pre_key, post_key, dev_key, local_key)

    semver = _SEMVER_VERSION.fullmatch(raw)
    if semver is not None:
        release_parts = [int(part) for part in semver.group("release").split(".")]
        while release_parts and release_parts[-1] == 0:
            release_parts.pop()
        release = tuple(release_parts)
        pre_raw = semver.group("pre")
        if pre_raw is None:
            pre_key = (1, ())
        else:
            segments: list[tuple[int, int, str]] = []
            for index, segment in enumerate(pre_raw.split(".")):
                if segment.isdigit():
                    segments.append((0, int(segment), ""))
                else:
                    lowered = segment.lower()
                    if index == 0 and lowered in _PRE_LABELS:
                        lowered = _PRE_LABELS[lowered]
                    segments.append((1, 0, lowered))
            pre_key = (-1, tuple(segments))
        local_key = _parse_local(semver.group("local"))
        return (0, release, pre_key, (-1, 0), (1, 0), local_key)

    raise ValueError(f"unparseable version {raw!r}")


def compare_versions(left: str, right: str) -> int:
    """Compare two PEP 440 or semantic version strings, returning -1, 0, or 1."""
    left_key = _version_sort_key(left)
    right_key = _version_sort_key(right)
    if left_key < right_key:
        return -1
    if left_key > right_key:
        return 1
    return 0


def user_broker_dir() -> Path:
    """Return where ``agc host install --user`` places the broker: the caller's home now."""
    return Path.home() / ".local" / "libexec" / "agcoord"


def _managed_state_dir() -> Path:
    configured_home = os.environ.get("XDG_STATE_HOME")
    root = (
        Path(configured_home).expanduser().resolve()
        if configured_home
        else Path.home() / ".local/state"
    )
    return (root / "agcoord").resolve()


MANAGED_STATE_DIR = _managed_state_dir()


def _invalid_bundle(message: str) -> CoordinatorError:
    return CoordinatorError(message, code="native-host-bundle-invalid")


def _regular_owner_file(path: Path, *, subject: str) -> os.stat_result:
    try:
        details = path.lstat()
    except OSError as exc:
        raise _invalid_bundle(f"cannot inspect {subject} {path}: {exc}") from exc
    if stat.S_ISLNK(details.st_mode) or not stat.S_ISREG(details.st_mode):
        raise _invalid_bundle(f"{subject} must be a regular file, not a symlink: {path}")
    if details.st_uid != os.geteuid():
        raise _invalid_bundle(f"{subject} must be owned by the current user: {path}")
    if details.st_mode & 0o022:
        raise _invalid_bundle(f"{subject} must not be group- or world-writable: {path}")
    return details


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as source:
            while chunk := source.read(1024 * 1024):
                digest.update(chunk)
    except OSError as exc:
        raise _invalid_bundle(f"cannot hash native-host asset {path}: {exc}") from exc
    return digest.hexdigest()


def _verify_sidecar(path: Path) -> None:
    _regular_owner_file(path, subject="native-host asset")
    sidecar = path.with_name(path.name + ".sha256")
    _regular_owner_file(sidecar, subject="native-host checksum")
    try:
        raw = sidecar.read_text(encoding="ascii")
    except (OSError, UnicodeError) as exc:
        raise _invalid_bundle(f"cannot read native-host checksum {sidecar}: {exc}") from exc
    matched = _SHA256_LINE.fullmatch(raw)
    if matched is None or matched.group(2) != path.name:
        raise _invalid_bundle(f"native-host checksum has an invalid format: {sidecar}")
    if _sha256(path) != matched.group(1):
        raise _invalid_bundle(f"native-host asset checksum does not match: {path}")


def _verified_bundle(package: str | os.PathLike[str]) -> tuple[Path, Path, Path]:
    requested = Path(package).expanduser()
    try:
        selected = requested.resolve(strict=True)
    except OSError as exc:
        raise _invalid_bundle(f"cannot resolve native-host package {requested}: {exc}") from exc
    if selected.name != PACKAGE_NAME:
        raise _invalid_bundle(
            f"native-host package must be named {PACKAGE_NAME}: {selected}"
        )
    directory = selected.parent
    try:
        details = directory.stat()
    except OSError as exc:
        raise _invalid_bundle(f"cannot inspect native-host bundle directory: {exc}") from exc
    if not stat.S_ISDIR(details.st_mode) or details.st_uid != os.geteuid():
        raise _invalid_bundle("native-host bundle directory must belong to the current user")
    if details.st_mode & 0o022:
        raise _invalid_bundle(
            "native-host bundle directory must not be group- or world-writable"
        )

    checker = directory / CHECKER_NAME
    installer = directory / INSTALLER_NAME
    probe = directory / PROBE_NAME
    for asset in (selected, checker, installer, probe):
        _verify_sidecar(asset)
    for helper in (checker, installer, probe):
        try:
            helper.chmod(0o755)
        except OSError as exc:
            raise _invalid_bundle(
                f"cannot restore executable mode on native-host helper {helper}: {exc}"
            ) from exc
    return selected, installer, probe


def _release_manifest(package: Path) -> dict[str, Any]:
    try:
        with tarfile.open(package, "r:gz") as archive:
            member = archive.getmember(MANIFEST_NAME)
            if member.size > MAX_MANIFEST_BYTES or not member.isfile():
                raise _invalid_bundle("native-host package manifest is invalid")
            source = archive.extractfile(member)
            if source is None:
                raise _invalid_bundle("native-host package manifest is unreadable")
            raw = source.read(MAX_MANIFEST_BYTES + 1)
    except (OSError, tarfile.TarError, KeyError) as exc:
        raise _invalid_bundle(f"cannot read native-host package manifest: {exc}") from exc
    if len(raw) > MAX_MANIFEST_BYTES:
        raise _invalid_bundle("native-host package manifest is oversized")
    try:
        manifest = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise _invalid_bundle("native-host package manifest is not valid JSON") from exc
    identity = manifest.get("identity") if isinstance(manifest, dict) else None
    expected_keys = {
        "name",
        "version",
        "protocol",
        "implementation",
        "build",
        "target",
        "sqlite",
    }
    if (
        not isinstance(manifest, dict)
        or manifest.get("format") != 1
        or manifest.get("development") is not False
        or not isinstance(identity, dict)
        or set(identity) != expected_keys
        or identity.get("name") != "agcoord-broker"
        or identity.get("protocol") != NATIVE_PROTOCOL
        or identity.get("implementation") != NATIVE_IMPLEMENTATION
        or not isinstance(identity.get("build"), str)
        or _RELEASE_BUILD.fullmatch(identity["build"]) is None
        or identity.get("target") != "x86_64-unknown-linux-musl"
        or not isinstance(identity.get("sqlite"), str)
        or not identity["sqlite"]
    ):
        raise _invalid_bundle("native-host package manifest has an invalid release identity")
    if identity.get("version") != __version__:
        raise CoordinatorError(
            f"native-host package version {identity.get('version')!r} does not match "
            f"the installed agc client {__version__}; install the matching client first",
            code="native-host-version-mismatch",
        )
    return manifest


def _expected_identity(package: Path) -> dict[str, Any]:
    return dict(_release_manifest(package)["identity"])


def native_host_pin() -> dict[str, Any]:
    """Return this client's checked-in native-host pin."""
    try:
        raw = PIN_PATH.read_bytes()
    except OSError as exc:
        raise CoordinatorError(
            f"cannot read the native-host pin shipped with this client: {exc}",
            code="native-host-pin-invalid",
        ) from exc
    try:
        pin = json.loads(raw)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise CoordinatorError(
            "the native-host pin shipped with this client is not valid JSON",
            code="native-host-pin-invalid",
        ) from exc
    digest = pin.get("broker_sha256") if isinstance(pin, dict) else None
    if (
        not isinstance(pin, dict)
        or pin.get("format") != 1
        or not isinstance(pin.get("version"), str)
        or not pin["version"]
        or not (digest is None or (isinstance(digest, str) and _DIGEST.fullmatch(digest)))
    ):
        raise CoordinatorError(
            "the native-host pin shipped with this client is malformed",
            code="native-host-pin-invalid",
        )
    return {"format": 1, "version": pin["version"], "broker_sha256": digest}


def pinned_broker_digest() -> str | None:
    """Return the broker digest this exact client release was pinned to, if any.

    A development checkout, or a pin left behind by an earlier version, carries no
    enforceable expectation and returns ``None``.
    """
    pin = native_host_pin()
    if pin["version"] != __version__:
        return None
    return pin["broker_sha256"]


def expected_broker_digest(supplied: str | None = None) -> str | None:
    """Return the digest a package must carry, honoring an operator's own digest.

    A supplied digest lets a development client demand a comparison it could not make
    on its own. It never relaxes one: a released client's shipped pin wins, and a
    supplied digest that disagrees with it is a refusal rather than an override.
    """
    pinned = pinned_broker_digest()
    if supplied is None:
        return pinned
    if not isinstance(supplied, str) or _DIGEST.fullmatch(supplied) is None:
        raise CoordinatorError(
            f"supplied broker digest {supplied!r} is not 64 lowercase hexadecimal digits",
            code="native-host-digest-invalid",
        )
    if pinned is not None and supplied != pinned:
        raise CoordinatorError(
            f"supplied broker digest {supplied} does not match the digest {pinned} this "
            f"agc {__version__} client was released against; a supplied digest cannot "
            "replace a shipped pin",
            code="native-host-pin-conflict",
        )
    return supplied


def require_expected_broker_digest(supplied: str | None = None) -> str:
    """Return the expected broker digest, refusing an operation that has none."""
    digest = expected_broker_digest(supplied)
    if digest is None:
        raise CoordinatorError(
            f"this agc {__version__} client carries no native-host pin, so a downloaded "
            "bundle cannot be verified against an independent digest; install a release "
            "client, pass a bundle path you verified yourself, or supply the digest you "
            "expect with --broker-sha256",
            code="native-host-unpinned-client",
        )
    return digest


def _archived_broker_digest(package: Path) -> str:
    """Digest the broker the package actually carries rather than its own claims."""
    reader = hashlib.sha256()
    try:
        with tarfile.open(package, "r:gz") as archive:
            member = archive.getmember(BROKER_NAME)
            if not member.isfile():
                raise _invalid_bundle("native-host package broker entry is not a file")
            if member.size > MAX_BROKER_BYTES:
                raise _invalid_bundle("native-host package broker entry is oversized")
            source = archive.extractfile(member)
            if source is None:
                raise _invalid_bundle("native-host package broker entry is unreadable")
            remaining = MAX_BROKER_BYTES
            while remaining > 0:
                block = source.read(min(BROKER_READ_SIZE, remaining))
                if not block:
                    break
                remaining -= len(block)
                reader.update(block)
            if source.read(1):
                raise _invalid_bundle("native-host package broker entry is oversized")
    except (OSError, tarfile.TarError, KeyError) as exc:
        raise _invalid_bundle(f"cannot read the native-host package broker: {exc}") from exc
    return reader.hexdigest()


def _verify_pinned_broker(
    package: Path,
    *,
    require_pin: bool,
    supplied: str | None = None,
) -> str | None:
    """Compare the package's own broker bytes against the expected digest.

    The package manifest and the ``.sha256`` sidecars travel with the bytes they
    describe, so they cannot establish that a bundle is the one this client was
    released against. Only a digest that reached the host another way can: the pin that
    arrived with the client, or one the operator supplies for a client without a pin.
    """
    expected = (
        require_expected_broker_digest(supplied)
        if require_pin
        else expected_broker_digest(supplied)
    )
    if expected is None:
        return None
    actual = _archived_broker_digest(package)
    if actual != expected:
        raise CoordinatorError(
            f"native-host package broker digest {actual} does not match the digest "
            f"{expected} pinned by this agc {__version__} client; the package is not the "
            "one this client was released against",
            code="native-host-pin-mismatch",
        )
    return actual


def _cpu_capacity() -> int:
    try:
        available = len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        available = os.cpu_count() or 1
    return max(1, available)


def _total_memory() -> int:
    """Total usable RAM this host reports, or zero when it reports none."""
    try:
        reported = Path("/proc/meminfo").read_text(encoding="utf-8")
    except OSError:
        return 0
    for line in reported.splitlines():
        if line.startswith("MemTotal:"):
            fields = line.split()
            if len(fields) >= 2 and fields[1].isdigit():
                return int(fields[1]) * 1024
    return 0


def _memory_capacity(*, total: int | None = None, reserve: int | None = None) -> int:
    """Declarable memory: everything but a reserve for the host, rounded down to whole MiB."""
    available = _total_memory() if total is None else total
    if available <= 0:
        return 0
    held_back = (
        max(MEMORY_RESERVE_FLOOR, available // MEMORY_RESERVE_DIVISOR)
        if reserve is None
        else reserve
    )
    return max(0, available - held_back) // MIB * MIB


def _delegated_controllers(cgroup_root: str | os.PathLike[str]) -> set[str]:
    """Controllers the broker's own leaf can enable, read from its parent's delegation."""
    try:
        delegated = (Path(cgroup_root).parent / "cgroup.controllers").read_text(encoding="utf-8")
    except OSError:
        return set()
    return set(delegated.split())


def _binding(kind: str, unit: str) -> dict[str, str]:
    return {"kind": kind, "unit": unit, "mode": "required", "backend": "cgroup-v2"}


def derive_host_config(
    *,
    managed: bool,
    broker_path: str | os.PathLike[str] | None = None,
    cgroup_root: str | os.PathLike[str] | None = None,
    cpu: int | None = None,
    jobs: int | None = None,
    memory: int | None = None,
    reserve: int | None = None,
    tmpfs: int | None = None,
    tmpfs_inodes: int | None = None,
) -> dict[str, Any]:
    """Describe this host as one broker configuration, enforcing only what it can.

    A capacity is declared whether or not the host can enforce it, because admission is what
    keeps agents from overcommitting the machine. A binding is added only for a kind whose
    controller is delegated to the broker's slice, so the derived configuration is never one
    the broker refuses at startup.
    """
    selected_cpu = _cpu_capacity() if cpu is None else cpu
    selected_jobs = selected_cpu if jobs is None else jobs
    if selected_cpu < 1 or selected_jobs < 1:
        raise _state_error("cpu and jobs capacities must each be at least one")
    selected_memory = _memory_capacity(reserve=reserve) if memory is None else memory
    if selected_memory < 0:
        raise _state_error("memory capacity cannot be negative")
    capacities: dict[str, int] = {"cpu": selected_cpu, "jobs": selected_jobs}
    if selected_memory > 0:
        capacities["memory"] = selected_memory
    root = str(_managed_cgroup_root() if cgroup_root is None else cgroup_root)
    bindings: dict[str, dict[str, str]] = {}
    if managed:
        delegated = _delegated_controllers(root)
        bindings["cpu"] = _binding("cpu", "logical-cpu")
        if "memory" in delegated and "memory" in capacities:
            bindings["memory"] = _binding("memory", "bytes")
    if tmpfs is not None:
        if "memory" not in bindings:
            raise _state_error(
                "tmpfs scratch needs an enforced memory binding, which this host does not "
                "offer; its pages are charged against the same memory limit"
            )
        if tmpfs > capacities["memory"]:
            raise _state_error("tmpfs capacity cannot exceed the memory capacity")
        capacities["tmpfs"] = tmpfs
        capacities["tmpfs_inodes"] = (
            tmpfs // TMPFS_BYTES_PER_INODE if tmpfs_inodes is None else tmpfs_inodes
        )
        if capacities["tmpfs_inodes"] < 1:
            raise _state_error("tmpfs inode capacity must be at least one")
        bindings["tmpfs"] = _binding("tmpfs", "bytes")
        bindings["tmpfs_inodes"] = _binding("inodes", "inodes")
    document: dict[str, Any] = {"capacities": dict(sorted(capacities.items()))}
    if bindings:
        document["bindings"] = dict(sorted(bindings.items()))
    if managed:
        document["cgroup_root"] = root
    default_broker = INSTALLED_BROKER if managed else user_broker_dir() / USER_BROKER_NAME
    document["native_broker"] = {
        "path": str(default_broker if broker_path is None else broker_path),
        "allow_development": False,
        "managed_service": managed,
    }
    _validate_derived_config(document)
    return document


def _validate_derived_config(document: Mapping[str, Any]) -> None:
    """Refuse a derived document the client or broker would reject when it loads it."""
    encoded = json.dumps(document)
    try:
        configuration = parse_broker_config(encoded, source="derived configuration")
        configured_capacities(configuration.capacities)
        validate_resource_bindings(configuration.bindings)
    except (BrokerConfigError, CoordinatorError, ResourceContractError) as exc:
        raise _state_error(f"derived broker configuration is invalid: {exc}") from exc


def host_config(
    *,
    state_dir: str | os.PathLike[str],
    managed: bool = True,
    write: bool = False,
    force: bool = False,
    cpu: int | None = None,
    jobs: int | None = None,
    memory: int | None = None,
    reserve: int | None = None,
    tmpfs: int | None = None,
    tmpfs_inodes: int | None = None,
    cgroup_root: str | os.PathLike[str] | None = None,
) -> dict[str, Any]:
    """Derive this host's broker configuration, and write it when asked."""
    document = derive_host_config(
        managed=managed,
        cgroup_root=cgroup_root,
        cpu=cpu,
        jobs=jobs,
        memory=memory,
        reserve=reserve,
        tmpfs=tmpfs,
        tmpfs_inodes=tmpfs_inodes,
    )
    directory = Path(state_dir).expanduser()
    destination = config_path(directory)
    if not write:
        return {
            "state_dir": str(directory),
            "path": str(destination),
            "written": False,
            "configuration": document,
        }
    if (destination.exists() or destination.is_symlink()) and not force:
        raise _state_error(
            f"{destination} already exists; pass --force to replace it. A live broker keeps "
            "the configuration it acquired the spool with, so restart it to adopt a new one"
        )
    try:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(directory, 0o700)
    except OSError as exc:
        raise _state_error(f"cannot prepare state directory {directory}: {exc}") from exc
    encoded = (json.dumps(document, indent=2, sort_keys=True) + "\n").encode()
    temporary = destination.with_name(f"{destination.name}.partial")
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW
    try:
        descriptor = os.open(temporary, flags, 0o600)
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, destination)
    except OSError as exc:
        temporary.unlink(missing_ok=True)
        raise _state_error(f"cannot write broker configuration {destination}: {exc}") from exc
    return {
        "state_dir": str(directory),
        "path": str(destination),
        "written": True,
        "configuration": document,
    }


def _state_error(message: str) -> CoordinatorError:
    return CoordinatorError(message, code="native-host-state-invalid")


def _validate_state_directory(
    state_dir: Path,
    *,
    create: bool,
    subject: str = "managed state directory",
) -> None:
    if create:
        try:
            state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        except OSError as exc:
            raise _state_error(f"cannot create {subject} {state_dir}: {exc}") from exc
    try:
        details = state_dir.lstat()
    except OSError as exc:
        raise _state_error(f"cannot inspect {subject} {state_dir}: {exc}") from exc
    if (
        stat.S_ISLNK(details.st_mode)
        or not stat.S_ISDIR(details.st_mode)
        or details.st_uid != os.geteuid()
        or details.st_mode & 0o077
    ):
        raise _state_error(
            f"{subject} must be a real current-user-owned directory with mode 0700: "
            f"{state_dir}"
        )



def _refuse_live_broker(paths: CoordinatorPaths) -> None:
    """Refuse to replace a broker executable while a broker owns the spool."""
    try:
        descriptor = os.open(paths.owner_lock, os.O_RDWR)
    except FileNotFoundError:
        return
    except OSError as exc:
        raise _state_error(
            f"cannot open broker ownership file {paths.owner_lock}: {exc}"
        ) from exc
    try:
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise CoordinatorError(
                f"a broker currently owns {paths.state_dir}; run `agc drain` and let it exit "
                "before replacing its executable",
                code="native-host-user-live-broker",
            ) from None
        fcntl.flock(descriptor, fcntl.LOCK_UN)
    finally:
        os.close(descriptor)


def _user_config_plan(state_dir: Path, target: Path) -> bool:
    """Return whether a configuration must be written, refusing one for another broker."""
    path = config_path(state_dir)
    if not path.exists() and not path.is_symlink():
        return True
    try:
        configuration = load_broker_config(state_dir)
    except BrokerConfigError as exc:
        raise _state_error(str(exc)) from exc
    native = configuration.native_broker
    if native.path == str(target) and not native.managed_service:
        return False
    managed = " as a managed service" if native.managed_service else ""
    raise CoordinatorError(
        f"{path} already selects {native.path}{managed}; edit it to select {target} with "
        "managed_service false, or choose another --state-dir for the user-owned broker",
        code="native-host-user-config-conflict",
    )


def _write_user_config(state_dir: Path, target: Path) -> None:
    configuration = derive_host_config(managed=False, broker_path=target)
    destination = config_path(state_dir)
    encoded = (json.dumps(configuration, indent=2, sort_keys=True) + "\n").encode()
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    try:
        descriptor = os.open(destination, flags, 0o600)
    except OSError as exc:
        raise _state_error(f"cannot create broker configuration {destination}: {exc}") from exc
    try:
        with os.fdopen(descriptor, "wb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
    except OSError as exc:
        raise _state_error(f"cannot write broker configuration {destination}: {exc}") from exc


def install_user_broker(
    source: str | os.PathLike[str],
    *,
    state_dir: str | os.PathLike[str] | None = None,
    destination_dir: str | os.PathLike[str] | None = None,
    broker_sha256: str | None = None,
) -> dict[str, Any]:
    """Install this client's release broker as a user-owned executable for an unmanaged spool.

    ``source`` is a downloaded copy of the standalone release broker. Its bytes are compared
    with the digest this client was released against before anything is placed, the placed
    copy is verified again, and it is then selected exactly as a later client will select
    it. No privilege is used and no service is created; the spool may be the default state
    directory or any ``--state-dir``.
    """
    if os.environ.get(RUN_ID_ENV):
        raise CoordinatorError(
            "the user broker cannot be installed from an admitted AGCoord job",
            code="native-host-upgrade-nested",
        )
    expected = require_expected_broker_digest(broker_sha256)
    source_path = Path(source).expanduser().resolve()
    _regular_owner_file(source_path, subject="downloaded broker")
    actual = _sha256(source_path)
    if actual != expected:
        raise CoordinatorError(
            f"broker digest {actual} does not match the digest {expected} pinned by this "
            f"agc {__version__} client; the file is not the broker this client was "
            "released with",
            code="native-host-pin-mismatch",
        )
    paths = queue_paths(state_dir=state_dir)
    spool = paths.state_dir
    _validate_state_directory(spool, create=True, subject="state directory")
    _refuse_live_broker(paths)
    destination = Path(destination_dir or user_broker_dir()).expanduser().resolve()
    target = destination / USER_BROKER_NAME
    write_config = _user_config_plan(spool, target)
    try:
        destination.mkdir(parents=True, exist_ok=True)
        details = destination.lstat()
        if details.st_mode & 0o022:
            os.chmod(destination, stat.S_IMODE(details.st_mode) & ~0o022)
            details = destination.lstat()
    except OSError as exc:
        raise _state_error(f"cannot prepare {destination}: {exc}") from exc
    if (
        stat.S_ISLNK(details.st_mode)
        or not stat.S_ISDIR(details.st_mode)
        or details.st_uid != os.geteuid()
    ):
        raise _state_error(
            f"{destination} must be a real current-user-owned directory"
        )
    staging = destination / f".{USER_BROKER_NAME}.partial"
    try:
        shutil.copyfile(source_path, staging)
        os.chmod(staging, 0o755)
        os.replace(staging, target)
    except OSError as exc:
        staging.unlink(missing_ok=True)
        raise _state_error(f"cannot place the broker at {target}: {exc}") from exc
    placed = _sha256(target)
    if placed != expected:
        target.unlink(missing_ok=True)
        raise CoordinatorError(
            f"the placed broker {target} does not carry the pinned digest {expected}",
            code="native-host-pin-mismatch",
        )
    try:
        NativeBrokerCommand.select(
            NativeBrokerConfig(
                path=str(target),
                allow_development=False,
                managed_service=False,
            )
        )
    except NativeClientError as exc:
        raise CoordinatorError(
            f"the installed user broker was not selectable: {exc}",
            code=exc.code or "native-host-user-broker-invalid",
        ) from exc
    if write_config:
        _write_user_config(spool, target)
    return {
        "state": "complete",
        "operation": "install-user",
        "version": __version__,
        "broker": str(target),
        "broker_sha256": placed,
        "state_dir": str(spool),
        "configured": write_config,
    }


def _default_managed_config() -> dict[str, Any]:
    return derive_host_config(managed=True)


def _managed_cgroup_root() -> str:
    uid = os.getuid()
    return (
        f"/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/"
        "app.slice/agcoord-broker.service"
    )


def _write_default_config(state_dir: Path) -> None:
    destination = config_path(state_dir)
    encoded = (json.dumps(_default_managed_config(), indent=2, sort_keys=True) + "\n").encode()
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
    try:
        descriptor = os.open(destination, flags, 0o600)
    except FileExistsError:
        return
    except OSError as exc:
        raise _state_error(
            f"cannot create managed broker configuration {destination}: {exc}"
        ) from exc
    try:
        with os.fdopen(descriptor, "wb") as target:
            target.write(encoded)
            target.flush()
            os.fsync(target.fileno())
    except OSError as exc:
        raise _state_error(
            f"cannot write managed broker configuration {destination}: {exc}"
        ) from exc


def _validate_managed_config(state_dir: Path) -> None:
    path = config_path(state_dir)
    try:
        details = path.lstat()
    except OSError as exc:
        raise _state_error(f"cannot inspect managed broker configuration {path}: {exc}") from exc
    if (
        stat.S_ISLNK(details.st_mode)
        or not stat.S_ISREG(details.st_mode)
        or details.st_uid != os.geteuid()
        or details.st_mode & 0o077
    ):
        raise _state_error(
            "managed broker configuration must be a real current-user-owned file "
            f"with mode 0600: {path}"
        )
    try:
        configuration = load_broker_config(state_dir)
    except BrokerConfigError as exc:
        raise _state_error(str(exc)) from exc
    try:
        capacities = configured_capacities(configuration.capacities)
        bindings = validate_resource_bindings(configuration.bindings)
    except (CoordinatorError, ResourceContractError) as exc:
        raise _state_error(str(exc)) from exc
    native = configuration.native_broker
    cpu_binding = {
        "backend": "cgroup-v2",
        "kind": "cpu",
        "mode": "required",
        "unit": "logical-cpu",
    }
    if (
        native.path != str(INSTALLED_BROKER)
        or native.allow_development
        or not native.managed_service
        or capacities.get("cpu", 0) < 1
        or bindings.get("cpu") != cpu_binding
        or configuration.cgroup_root != _managed_cgroup_root()
        or configuration.capacities is None
        or configuration.bindings is None
    ):
        raise _state_error(
            "managed broker configuration must select the fixed release host, a positive "
            "cpu capacity, the required cgroup-v2 logical-cpu binding, and the managed "
            "service cgroup root"
        )


def _prepare_state(
    state_dir: Path,
    *,
    operation: str,
) -> None:
    if state_dir.resolve() != MANAGED_STATE_DIR:
        raise _state_error(
            f"the managed user service owns only {MANAGED_STATE_DIR}, not {state_dir}"
        )
    if operation == "install":
        _validate_state_directory(state_dir, create=True)
        database = state_dir / "queue.sqlite3"
        if database.exists() or database.is_symlink():
            raise _state_error(
                f"a queue already exists at {database}; use `agc host upgrade`"
            )
        if not config_path(state_dir).exists():
            _write_default_config(state_dir)
        _validate_managed_config(state_dir)
        return
    _validate_state_directory(state_dir, create=False)
    _validate_managed_config(state_dir)
    database = state_dir / "queue.sqlite3"
    try:
        details = database.lstat()
    except OSError as exc:
        raise _state_error(
            f"no existing queue is available at {database}; use `agc host install`"
        ) from exc
    if (
        stat.S_ISLNK(details.st_mode)
        or not stat.S_ISREG(details.st_mode)
        or details.st_uid != os.geteuid()
        or details.st_mode & 0o077
    ):
        raise _state_error(f"existing queue file is unsafe: {database}")


def _run_checked(
    arguments: Sequence[str | os.PathLike[str]],
    *,
    phase: str,
    code: str,
    timeout: float | None = None,
) -> subprocess.CompletedProcess[str]:
    command = [str(value) for value in arguments]
    try:
        completed = subprocess.run(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            check=False,
            **({"timeout": timeout} if timeout is not None else {}),
        )
    except subprocess.TimeoutExpired as exc:
        raise CoordinatorError(f"native-host {phase} exceeded {timeout}s; inspect the retained recovery guard", code=code) from exc
    except OSError as exc:
        raise CoordinatorError(
            f"native-host {phase} could not run: {exc}",
            code=code,
        ) from exc
    if completed.returncode != 0:
        detail = completed.stderr.strip() or completed.stdout.strip() or "no diagnostic"
        raise CoordinatorError(
            f"native-host {phase} failed with exit status {completed.returncode}: {detail}",
            code=code,
        )
    return completed


def _validate_drain(receipt: object, *, cancel_queued: bool) -> dict[str, Any]:
    try:
        receipt = _validated_maintenance_receipt(receipt, cancel_queued=cancel_queued)
    except CoordinatorError as exc:
        raise CoordinatorError(
            f"native-host upgrade did not receive a valid drain receipt: {exc}",
            code="native-host-upgrade-drain-invalid",
        ) from exc
    if (
        receipt["state"] != "drained"
        or receipt["live"] != 0
        or receipt["broker_pid"] is not None
    ):
        raise CoordinatorError(
            "native-host upgrade did not receive a drained protocol-5 receipt",
            code="native-host-upgrade-drain-invalid",
        )
    return receipt


def _decode_installed_identity(
    output: str,
    expected: dict[str, Any],
    *,
    operation: str,
) -> dict[str, Any]:
    try:
        identity = json.loads(output)
    except json.JSONDecodeError as exc:
        raise CoordinatorError(
            "installed native-host broker returned invalid identity JSON",
            code=f"native-host-{operation}-verification-failed",
        ) from exc
    if identity != expected:
        raise CoordinatorError(
            "installed native-host broker identity does not match the selected package",
            code=f"native-host-{operation}-verification-failed",
        )
    return identity


def _validate_proof(
    proof: object,
    run_id: str,
    *,
    operation: str,
) -> dict[str, Any]:
    receipt = proof.get("resource_receipt") if isinstance(proof, dict) else None
    if (
        not isinstance(proof, dict)
        or proof.get("run_id") != run_id
        or proof.get("status") != "passed"
        or proof.get("exit_status") != 0
        or not isinstance(receipt, dict)
        or not isinstance(receipt.get("requested"), dict)
        or not isinstance(receipt.get("applied"), dict)
        or not isinstance(receipt.get("peak"), dict)
        or receipt["requested"].get("cpu") != 1
        or receipt["applied"].get("cpu") != 1
        or not isinstance(receipt["peak"].get("cpu"), int)
        or receipt["peak"]["cpu"] < 1
    ):
        raise CoordinatorError(
            f"native-host enforcement proof {run_id} did not retain an enforced cpu=1 receipt",
            code=f"native-host-{operation}-proof-failed",
        )
    return proof


def _operator_context() -> None:
    if os.environ.get(RUN_ID_ENV):
        raise CoordinatorError(
            "native-host installation and upgrade cannot run from an admitted AGCoord job",
            code="native-host-upgrade-nested",
        )
    if STATE_DIR_ENV in os.environ:
        raise _state_error(
            f"unset {STATE_DIR_ENV} for managed native-host operations; the fixed user "
            f"service owns only {MANAGED_STATE_DIR}"
        )


def _release_inputs(
    package: str | os.PathLike[str],
    *,
    require_pin: bool = False,
    broker_sha256: str | None = None,
) -> tuple[Path, Path, Path, dict[str, Any]]:
    selected, installer, probe = _verified_bundle(package)
    _run_checked(
        [selected.parent / CHECKER_NAME, selected],
        phase="package validation",
        code="native-host-bundle-invalid",
    )
    _verify_pinned_broker(selected, require_pin=require_pin, supplied=broker_sha256)
    return selected, installer, probe, _expected_identity(selected)


def _await_spool_ownership(
    client: CoordinatorClient,
    *,
    operation: str,
    state_dir: Path,
) -> None:
    """Wait for the expected executable to serve, with a bound on each startup phase."""
    started = time.monotonic()
    expected_starting = False
    phase = "awaiting-owner"
    last_error: CoordinatorError | None = None
    def expired(bound: float) -> CoordinatorError:
        return CoordinatorError(
            f"native-host {operation} started the service but the expected broker "
            f"did not serve {state_dir} within {bound:.0f}s; phase={phase}"
            + (f": {last_error}" if last_error else ""),
            code=f"native-host-{operation}-verification-failed",
        )
    while True:
        bound = STARTUP_TIMEOUT if expected_starting else OWNERSHIP_TIMEOUT
        remaining = started + bound - time.monotonic()
        if remaining <= 0:
            raise expired(bound) from last_error
        try:
            client.ping(timeout=remaining)
            if time.monotonic() >= started + bound:
                raise expired(bound)
            return
        except CoordinatorError as exc:
            # A response arriving after this probe's deadline cannot extend the wait.
            if time.monotonic() >= started + bound:
                raise expired(bound) from exc
            last_error = exc
            if exc.code == "broker-owner-mismatch":
                raise CoordinatorError(
                    f"native-host {operation} found an unexpected executable owning "
                    f"{state_dir}; phase=identity-mismatch: {exc}",
                    code=f"native-host-{operation}-verification-failed",
                ) from exc
            expected_starting |= exc.code == "broker-starting"
            phase = "starting" if exc.code == "broker-starting" else "awaiting-owner"
        bound = STARTUP_TIMEOUT if expected_starting else OWNERSHIP_TIMEOUT
        time.sleep(min(OWNERSHIP_POLL_INTERVAL, max(0.0, started + bound - time.monotonic())))


def _verify_running_host(
    *,
    operation: str,
    expected_identity: dict[str, Any],
    probe: Path,
    state_dir: Path,
    checkout: Path,
) -> tuple[dict[str, Any], str, dict[str, Any]]:
    _run_checked(
        [SYSTEMCTL, "--user", "is-active", "--quiet", SERVICE],
        phase="service verification",
        code=f"native-host-{operation}-verification-failed",
    )
    identity_result = _run_checked(
        [INSTALLED_BROKER, "identity", "--json"],
        phase="broker identity verification",
        code=f"native-host-{operation}-verification-failed",
    )
    identity = _decode_installed_identity(
        identity_result.stdout,
        expected_identity,
        operation=operation,
    )
    proof_client = CoordinatorClient(
        state_dir=state_dir,
        checkout=checkout,
        autostart=False,
    )
    _await_spool_ownership(
        proof_client,
        operation=operation,
        state_dir=state_dir,
    )
    with ExitStack() as stack:
        try:
            proof_run_id = proof_client.submit(
                [str(probe)],
                checkout=str(checkout),
                kind="check",
                label=f"native host enforcement {expected_identity['version']}",
                resources={"cpu": 1},
                learned_claims=False,
            )
        except CoordinatorError as exc:
            if "is not inside a Git repository" not in str(exc):
                raise
            temporary_checkout = stack.enter_context(_temporary_proof_repository())
            proof_run_id = proof_client.submit(
                [str(probe)],
                checkout=str(temporary_checkout),
                repository=PROOF_REPOSITORY,
                branch=PROOF_BRANCH,
                kind="check",
                label=f"native host enforcement {expected_identity['version']}",
                resources={"cpu": 1},
                learned_claims=False,
            )
        proof = _validate_proof(
            wait(proof_client, proof_run_id),
            proof_run_id,
            operation=operation,
        )
    return identity, proof_run_id, proof


def _active_local_image_bwrap() -> bool:
    """Return whether nested ``bwrap`` for ``--local-image`` is enabled on the host."""
    try:
        marker = ACTIVE_IMAGE_BWRAP_MARKER.read_text(encoding="utf-8").strip()
    except OSError:
        marker = ""
    if marker == "enabled":
        return INSTALLED_IMAGE_BWRAP.is_file()
    if marker == "disabled":
        return False
    return INSTALLED_IMAGE_BWRAP.is_file()


def install_native_host(
    package: str | os.PathLike[str],
    *,
    state_dir: str | os.PathLike[str] | None = None,
    checkout: str | os.PathLike[str] | None = None,
    require_pin: bool = False,
    broker_sha256: str | None = None,
    enable_local_image_bwrap: bool = False,
) -> dict[str, Any]:
    """Install one verified managed native host onto a fresh default spool."""
    _operator_context()
    selected, installer, probe, expected_identity = _release_inputs(
        package,
        require_pin=require_pin,
        broker_sha256=broker_sha256,
    )
    checkout_path = Path(checkout or ".").expanduser().resolve()
    paths = queue_paths(state_dir=state_dir, checkout=checkout_path)
    _prepare_state(paths.state_dir, operation="install")
    _run_checked(
        [SUDO, installer, "stage", selected],
        phase="package staging",
        code="native-host-install-stage-failed",
    )
    activated = False
    try:
        _run_checked(
            [SUDO, "-v"],
            phase="activation authorization",
            code="native-host-install-authorization-failed",
        )
        activate_command = [SUDO, installer, "activate", paths.state_dir]
        if enable_local_image_bwrap:
            activate_command.append("--enable-local-image-bwrap")
        _run_checked(
            activate_command,
            phase="package activation",
            code="native-host-install-activation-failed",
        )
        activated = True
        _run_checked(
            [SYSTEMCTL, "--user", "daemon-reload"],
            phase="service reload",
            code="native-host-install-reload-failed",
        )
        _run_checked(
            [SYSTEMCTL, "--user", "enable", "--now", SERVICE],
            phase="service enable",
            code="native-host-install-start-failed",
        )
        identity, proof_run_id, proof = _verify_running_host(
            operation="install",
            expected_identity=expected_identity,
            probe=probe,
            state_dir=paths.state_dir,
            checkout=checkout_path,
        )
    except CoordinatorError as exc:
        cleanup = "the user service was not changed"
        if activated:
            try:
                _run_checked(
                    [SYSTEMCTL, "--user", "disable", "--now", SERVICE],
                    phase="failed-install service cleanup",
                    code="native-host-install-cleanup-failed",
                )
                cleanup = "the unproved service was disabled and stopped"
            except CoordinatorError as cleanup_error:
                cleanup = f"service cleanup also failed: {cleanup_error}"
        raise CoordinatorError(
            f"native-host installation did not complete: {exc}; {cleanup}; rerun the "
            "same install command after correcting the failure",
            code="native-host-install-incomplete",
        ) from exc
    return {
        "state": "complete",
        "operation": "install",
        "version": expected_identity["version"],
        "package": str(selected),
        "service": "active",
        "identity": identity,
        "local_image_bwrap": enable_local_image_bwrap,
        "proof_run_id": proof_run_id,
        "proof": proof,
    }


def _active_broker_identity() -> dict[str, Any]:
    """Return the identity reported by the currently installed managed broker."""
    completed = _run_checked(
        [INSTALLED_BROKER, "identity", "--json"],
        phase="active broker identity check",
        code="native-host-upgrade-active-identity-failed",
    )
    try:
        identity = json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise CoordinatorError(
            "installed native-host broker returned invalid identity JSON",
            code="native-host-upgrade-active-identity-invalid",
        ) from exc
    version = identity.get("version") if isinstance(identity, dict) else None
    if (
        not isinstance(identity, dict)
        or identity.get("name") != "agcoord-broker"
        or not isinstance(version, str)
        or not version.strip()
    ):
        raise CoordinatorError(
            "installed native-host broker returned an invalid identity",
            code="native-host-upgrade-active-identity-invalid",
        )
    return identity


def _line_label(version: str) -> str:
    """Name the major.minor release line of one version for an operator's message."""
    matched = re.match(r"[vV]?(?:\d+!)?(\d+)\.(\d+)", version)
    return f"{matched[1]}.{matched[2]}" if matched else version


def _outgoing_drain(client: CoordinatorClient) -> dict[str, Any] | None:
    """Return the outgoing broker's maintenance receipt, or ``None`` while it is open."""
    try:
        return client.drain_status()
    except CoordinatorError as exc:
        if exc.code == "broker-not-draining":
            return None
        raise


def _refuse_release_line_cancel_queued(
    *, active_version: str, target_version: str, direction: str
) -> CoordinatorError:
    return CoordinatorError(
        f"refusing --cancel-queued for a release-line {direction} from {active_version} to "
        f"{target_version}: queued work is cancelled by the drain that comes before the client "
        "changes, so this step has nothing queued to cancel; nothing was changed. Instead, run "
        f"`agc drain --cancel-queued` with an agc {_line_label(active_version)} client until it "
        f"reports `drained`, {direction} the client to {target_version} with the installer it "
        "came from, then run `agc host upgrade` without --cancel-queued. See "
        f"{RELEASE_LINE_UPGRADE_DOCS}",
        code="native-host-upgrade-cancel-queued-release-line",
    )


def _require_completed_drain(
    client: CoordinatorClient,
    *,
    active_version: str,
    target_version: str,
    direction: str,
) -> None:
    """Refuse a release-line change unless the outgoing broker's drain is complete.

    The overflow executors a broker starts run the installed client, which accepts only a
    broker of its own release line. Once the drain is complete nothing runs or starts, so the
    client can change line before the broker does, and the upgrade continues from that drain.
    """
    maintenance = _outgoing_drain(client)
    if maintenance is not None and maintenance["state"] == "drained":
        return
    if maintenance is None:
        observed = "the outgoing broker is open"
    elif maintenance["state"] == "draining":
        observed = (
            f"the outgoing broker is still draining as {maintenance['drain_id']} with "
            f"{maintenance['live']} queued or running jobs"
        )
    else:
        observed = f"the outgoing broker is {maintenance['state']} as {maintenance['drain_id']}"
    raise CoordinatorError(
        f"refusing to {direction} the active broker {active_version} to {target_version} across "
        f"release lines before its drain is complete: {observed}; nothing was changed. A "
        "release-line change runs in three steps: 1. run `agc drain` (or "
        f"`agc drain --cancel-queued`) with an agc {_line_label(active_version)} client, until it "
        f"reports `drained`; 2. {direction} the client to {target_version} with the installer it "
        "came from; 3. run `agc host upgrade` again, which continues from that drain. See "
        f"{RELEASE_LINE_UPGRADE_DOCS}",
        code="native-host-upgrade-drain-required",
    )


def _activation_is_complete(package: Path, *, local_image_bwrap: bool) -> bool:
    """Return whether every file an activation of ``package`` installs is in place.

    Activation replaces the broker before the files that go with it, so the broker's identity
    alone does not show that an interrupted activation reached its end.
    """
    files = dict(_release_manifest(package)["files"])
    opt_in_profile = files.pop(PACKAGED_BWRAP_PROFILE, None)
    if local_image_bwrap:
        # The opt-in profile takes the base profile's place, and the image entrypoint is
        # installed a second time under the name that profile attaches to.
        if opt_in_profile is not None:
            files[PACKAGED_PROFILE] = opt_in_profile
        if PACKAGED_IMAGE in files:
            files[str(INSTALLED_IMAGE_BWRAP)] = files[PACKAGED_IMAGE]
    else:
        files.pop(PACKAGED_NESTED_BWRAP, None)
    try:
        return all(
            hashlib.sha256(Path(path).read_bytes()).hexdigest() == digest
            for path, digest in files.items()
        )
    except OSError:
        return False


def _service_is_active() -> bool:
    try:
        _run_checked(
            [SYSTEMCTL, "--user", "is-active", "--quiet", SERVICE],
            phase="service inspection",
            code="native-host-upgrade-verification-failed",
        )
    except CoordinatorError:
        return False
    return True


def _refuse_unfinished_maintenance(maintenance: Mapping[str, Any]) -> None:
    """Refuse to finish an activation under any guard but a drain that is wholly complete."""
    guard = maintenance["drain_id"]
    if maintenance["state"] == "recovering":
        raise CoordinatorError(
            f"guarded host recovery {guard} is active, and only `agc host recover` can finish "
            "it; nothing was changed. Rerun `agc host recover` with the same verified package",
            code="host-recovery-required",
        )
    if maintenance["state"] != "drained" or maintenance["live"] != 0:
        observed = f"has {maintenance['live']} queued or running jobs"
    elif maintenance["broker_pid"] is not None:
        observed = f"still has a live owner, process {maintenance['broker_pid']}"
    else:
        return
    raise CoordinatorError(
        f"the installed broker is already at this release, but its drain {guard} is "
        f"{maintenance['state']} and {observed}; nothing was changed. Wait for `agc drain` to "
        "report `drained`, then rerun `agc host upgrade`. If the broker cannot run to finish "
        "the drain, use `agc host recover`",
        code="native-host-upgrade-drain-incomplete",
    )


def _upgrade_incomplete(
    exc: CoordinatorError, *, drain_id: str | None, coordinator: str, service: str
) -> CoordinatorError:
    where = f"at drain {drain_id}" if drain_id else "while finishing an interrupted activation"
    return CoordinatorError(
        f"native-host upgrade stopped {where}: {exc}; coordinator {coordinator}; "
        f"service {service}",
        code="native-host-upgrade-incomplete",
    )


def _start_activated_host(
    *,
    drain_id: str | None,
    service: str,
    expected_identity: dict[str, Any],
    probe: Path,
    state_dir: Path,
    checkout: Path,
) -> dict[str, Any]:
    """Reopen, start, and prove a host whose package is activated.

    ``drain_id`` is the completed drain to resume, or ``None`` when the spool is already
    open. ``service`` describes the service as it was before the start, for a failure.
    Every step may be repeated, and none needs privilege.
    """
    coordinator = "remains drained" if drain_id else "is open"
    receipts: dict[str, Any] = {}
    try:
        _run_checked(
            [SYSTEMCTL, "--user", "daemon-reload"],
            phase="service reload",
            code="native-host-upgrade-reload-failed",
        )
        if drain_id is not None:
            resume_client = CoordinatorClient(
                state_dir=state_dir,
                checkout=checkout,
                autostart=False,
            )
            receipts["resume"] = resume_client.resume(drain_id)
            coordinator = "is open"
        _run_checked(
            [SYSTEMCTL, "--user", "start", SERVICE],
            phase="service start",
            code="native-host-upgrade-start-failed",
        )
        service = "was started but verification failed"
        identity, proof_run_id, proof = _verify_running_host(
            operation="upgrade",
            expected_identity=expected_identity,
            probe=probe,
            state_dir=state_dir,
            checkout=checkout,
        )
    except CoordinatorError as exc:
        raise _upgrade_incomplete(
            exc, drain_id=drain_id, coordinator=coordinator, service=service
        ) from exc
    return {
        **receipts,
        "service": "active",
        "identity": identity,
        "proof_run_id": proof_run_id,
        "proof": proof,
    }


def upgrade_native_host(
    package: str | os.PathLike[str],
    *,
    state_dir: str | os.PathLike[str] | None = None,
    checkout: str | os.PathLike[str] | None = None,
    require_pin: bool = False,
    broker_sha256: str | None = None,
    allow_downgrade: bool = False,
    cancel_queued: bool = False,
    enable_local_image_bwrap: bool | None = None,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Upgrade one managed native host without reopening an unverified activation.

    Within one release line the upgrade drains the outgoing broker itself. Across release
    lines the outgoing broker's drain must already be complete, because the client changed
    after it; the upgrade then continues from that drain.

    When this package is already installed, the result is ``unchanged`` only for an open spool
    served by the active service. Otherwise an earlier upgrade stopped after activation, and
    this one resumes its completed drain if it is still held, starts the service, and proves
    the host, without privilege.
    """
    _operator_context()
    selected, installer, probe, expected_identity = _release_inputs(
        package,
        require_pin=require_pin,
        broker_sha256=broker_sha256,
    )
    checkout_path = Path(checkout or ".").expanduser().resolve()
    paths = queue_paths(state_dir=state_dir, checkout=checkout_path)
    _prepare_state(paths.state_dir, operation="upgrade")
    target_version = expected_identity["version"]
    active_identity = _active_broker_identity()
    active_version = active_identity["version"]
    try:
        relation = compare_versions(target_version, active_version)
    except ValueError as exc:
        raise CoordinatorError(
            f"cannot compare active broker version {active_version!r} with client "
            f"version {target_version!r}: {exc}",
            code="native-host-upgrade-version-invalid",
        ) from exc
    currently_enabled_bwrap = _active_local_image_bwrap()
    effective_bwrap = (
        currently_enabled_bwrap
        if enable_local_image_bwrap is None
        else enable_local_image_bwrap
    )
    if relation < 0 and not allow_downgrade:
        raise CoordinatorError(
            f"refusing to downgrade active broker {active_version} to older client "
            f"{target_version}; pass --allow-downgrade to override, or follow the "
            "rollback section in docs/native_host.md#normal-restart-and-rollback",
            code="native-host-upgrade-downgrade-refused",
        )
    drain_noun = "downgrade" if relation < 0 else "upgrade"
    crosses_line = not on_release_line(active_version)
    if crosses_line and cancel_queued:
        raise _refuse_release_line_cancel_queued(
            active_version=active_version,
            target_version=target_version,
            direction=drain_noun,
        )
    drain_client = CoordinatorClient(
        state_dir=paths.state_dir,
        checkout=checkout_path,
        autostart=False,
        host_maintenance=True,
    )
    if relation == 0 and effective_bwrap == currently_enabled_bwrap:
        maintenance = _outgoing_drain(drain_client)
        if maintenance is not None:
            _refuse_unfinished_maintenance(maintenance)
        if active_identity == expected_identity:
            service_active = _service_is_active()
            if maintenance is None and service_active:
                serving_client = CoordinatorClient(
                    state_dir=paths.state_dir,
                    checkout=checkout_path,
                    autostart=False,
                )
                try:
                    serving_client.ping(timeout=OWNERSHIP_TIMEOUT)
                except CoordinatorError:
                    pass  # Verification below waits for the owner and reports what it finds.
                else:
                    return {
                        "state": "unchanged",
                        "operation": "upgrade",
                        "version": target_version,
                        "active_version": active_version,
                        "local_image_bwrap": currently_enabled_bwrap,
                        "package": str(selected),
                    }
            if _activation_is_complete(selected, local_image_bwrap=effective_bwrap):
                if progress is not None:
                    progress(
                        f"AGCoord: finishing the interrupted activation of {target_version}"
                    )
                result = {
                    "state": "complete",
                    "operation": "upgrade",
                    "finished_interrupted_activation": True,
                    "version": target_version,
                    "previous_version": active_version,
                    "package": str(selected),
                    "local_image_bwrap": effective_bwrap,
                }
                if maintenance is not None:
                    result.update(drain_id=maintenance["drain_id"], drain=maintenance)
                return result | _start_activated_host(
                    drain_id=result.get("drain_id"),
                    service="was not stopped" if service_active else "remains stopped",
                    expected_identity=expected_identity,
                    probe=probe,
                    state_dir=paths.state_dir,
                    checkout=checkout_path,
                )
    if crosses_line:
        _require_completed_drain(
            drain_client,
            active_version=active_version,
            target_version=target_version,
            direction=drain_noun,
        )
    verb = "downgrading" if relation < 0 else "upgrading"
    if progress is not None:
        progress(f"AGCoord: {verb} {active_version} -> {target_version}")
    _run_checked(
        [SUDO, installer, "stage", selected],
        phase="package staging",
        code="native-host-upgrade-stage-failed",
    )
    transition = (
        f"{active_version} -> {target_version}" if cancel_queued else f"to {target_version}"
    )
    try:
        receipt = drain_client.drain(
            reason=f"native host {drain_noun} {transition}",
            cancel_queued=cancel_queued,
            wait=True,
        )
    except CoordinatorError as exc:
        if exc.code == "broker-cancel-queued-unsupported":
            raise CoordinatorError(
                f"the outgoing broker cannot confirm cancellation of queued work: {exc}",
                code="native-host-upgrade-cancel-queued-unsupported",
            ) from exc
        raise
    drain = _validate_drain(receipt, cancel_queued=cancel_queued)
    drain_id = drain["drain_id"]
    service = "was not stopped"
    try:
        _run_checked(
            [SUDO, "-v"],
            phase="activation authorization",
            code="native-host-upgrade-authorization-failed",
        )
        _run_checked(
            [SYSTEMCTL, "--user", "stop", SERVICE],
            phase="service stop",
            code="native-host-upgrade-stop-failed",
        )
        service = "remains stopped"
        activate_command = [
            SUDO,
            installer,
            "activate",
            paths.state_dir,
            "--drain-id",
            drain_id,
        ]
        if enable_local_image_bwrap is True:
            activate_command.append("--enable-local-image-bwrap")
        elif enable_local_image_bwrap is False:
            activate_command.append("--disable-local-image-bwrap")
        _run_checked(
            activate_command,
            phase="package activation",
            code="native-host-upgrade-activation-failed",
        )
    except CoordinatorError as exc:
        raise _upgrade_incomplete(
            exc, drain_id=drain_id, coordinator="remains drained", service=service
        ) from exc
    started = _start_activated_host(
        drain_id=drain_id,
        service=service,
        expected_identity=expected_identity,
        probe=probe,
        state_dir=paths.state_dir,
        checkout=checkout_path,
    )
    return {
        "state": "complete",
        "operation": "upgrade",
        "version": target_version,
        "previous_version": active_version,
        "package": str(selected),
        "drain_id": drain_id,
        "drain": drain,
        "local_image_bwrap": effective_bwrap,
        **started,
    }


RECOVERY_PHASE_TIMEOUT = 120.0
RECOVERY_PROOF_TIMEOUT = 120.0
_RECOVERY_ID = re.compile(r"^recovery-[0-9a-f]{12}$")


def _recovery_invoke(command: str, state_dir: Path, arguments: Sequence[str] = ()) -> Any:
    try:
        selected = NativeBrokerCommand.select(load_broker_config(state_dir).native_broker)
        return selected.invoke(command, state_dir=state_dir, arguments=arguments)
    except (NativeClientError, BrokerConfigError) as exc:
        raise CoordinatorError(str(exc), code=getattr(exc, "code", "host-recovery-invalid")) from exc


def _recovery_original_drain(value: object) -> dict[str, Any] | None:
    if value is None:
        return None
    if (not isinstance(value, dict)
        or set(value) != {"state", "drain_id", "reason", "started_at"}
        or value["state"] not in ("draining", "drained")
        or not isinstance(value["drain_id"], str) or not _DRAIN_ID.fullmatch(value["drain_id"])
        or not isinstance(value["reason"], str) or not 1 <= len(value["reason"]) <= 256
        or "\0" in value["reason"] or not isinstance(value["started_at"], str)):
        raise CoordinatorError("invalid retained recovery drain", code="host-recovery-invalid")
    try:
        started = datetime.fromisoformat(value["started_at"])
        if started.tzinfo is None or started.utcoffset() != timezone.utc.utcoffset(started):
            raise ValueError("maintenance time must be UTC")
    except ValueError as exc:
        raise CoordinatorError("invalid retained recovery drain time", code="host-recovery-invalid") from exc
    return value


def _recovery_completion(value: object, recovery_id: str, proof_id: str,
                         original_drain: dict[str, Any] | None) -> dict[str, Any]:
    if (not isinstance(value, dict)
        or set(value) != {"state", "recovery_id", "proof_run_id", "drain_id"}
        or value["recovery_id"] != recovery_id or value["proof_run_id"] != proof_id
        or (original_drain is None and (value["state"] != "open" or value["drain_id"] is not None))
        or (original_drain is not None and (
            value["state"] not in ("draining", "drained")
            or value["drain_id"] != original_drain["drain_id"]))):
        raise CoordinatorError("invalid recovery completion receipt", code="host-recovery-invalid")
    return value


def _recovery_receipt(value: object, expected_identity: dict[str, Any]) -> dict[str, Any]:
    keys = {"format", "recovery_id", "identity", "probe", "probe_sha256", "proof_run_id",
            "attempts", "phase", "incident", "state", "protocol", "original_drain"}
    if (not isinstance(value, dict) or set(value) != keys or type(value["format"]) is not int or value["format"] != 2
        or value["state"] != "recovering" or value["protocol"] != NATIVE_PROTOCOL
        or value["identity"] != expected_identity
        or not isinstance(value["recovery_id"], str) or not _RECOVERY_ID.fullmatch(value["recovery_id"])
        or type(value["attempts"]) is not int or not 0 <= value["attempts"] <= 3
        or value["phase"] not in {"guarded", "verifying", "parked"}
        or not isinstance(value["probe"], str) or not Path(value["probe"]).is_absolute()
        or not isinstance(value["probe_sha256"], str) or not _DIGEST.fullmatch(value["probe_sha256"])
        or not (value["proof_run_id"] is None or isinstance(value["proof_run_id"], str))
        or not (value["incident"] is None or isinstance(value["incident"], str))):
        raise CoordinatorError("invalid guarded recovery receipt", code="host-recovery-invalid")
    _recovery_original_drain(value["original_drain"])
    return value


def recover_native_host(
    package: str | os.PathLike[str],
    *,
    state_dir: str | os.PathLike[str] | None = None,
    checkout: str | os.PathLike[str] | None = None,
    require_pin: bool = True,
    broker_sha256: str | None = None,
) -> dict[str, Any]:
    """Recover a dead managed owner without admitting retained jobs before proof."""
    _operator_context()
    # Recovery always requires a pinned replacement, including bundles supplied by path.
    selected, installer, probe, expected_identity = _release_inputs(
        package, require_pin=True, broker_sha256=broker_sha256,
    )
    checkout_path = Path(checkout or ".").expanduser().resolve()
    paths = queue_paths(state_dir=state_dir, checkout=checkout_path)
    _prepare_state(paths.state_dir, operation="recover")
    recovery_id: str | None = None
    continuing = False
    try:
        _refuse_live_broker(paths)
    except CoordinatorError as live_owner:
        if live_owner.code != "native-host-user-live-broker":
            raise
        try:
            active = _recovery_receipt(_recovery_invoke("host-recover-status", paths.state_dir), expected_identity)
            if active["probe"] != str(probe) or active["probe_sha256"] != _sha256(probe):
                raise CoordinatorError("running recovery uses a different proof helper", code="host-recovery-invalid")
        except CoordinatorError:
            raise live_owner from None
        recovery_id = active["recovery_id"]
        original_drain = active["original_drain"]
        continuing = True
    phase = "staging"
    service_touched = continuing

    def run(arguments: Sequence[str | os.PathLike[str]], selected_phase: str) -> subprocess.CompletedProcess[str]:
        nonlocal phase
        phase = selected_phase
        return _run_checked(arguments, phase=selected_phase, code="native-host-recovery-incomplete", timeout=RECOVERY_PHASE_TIMEOUT)

    try:
        if not continuing:
            run([SUDO, installer, "stage", selected], "staging")
            run([SUDO, "-v"], "authorization")
            service_touched = True
            run([SYSTEMCTL, "--user", "stop", SERVICE], "service-stop")
            # Exclusive maintenance ownership spans the guard commit and host activation.
            run([SUDO, installer, "recover", paths.state_dir, "--probe", probe], "guarded-activation")
            receipt = _recovery_receipt(_recovery_invoke("host-recover-status", paths.state_dir), expected_identity)
            recovery_id = receipt["recovery_id"]
            original_drain = receipt["original_drain"]
            run([SYSTEMCTL, "--user", "daemon-reload"], "service-reload")
            run([SYSTEMCTL, "--user", "start", SERVICE], "service-start")
        run([SYSTEMCTL, "--user", "is-active", "--quiet", SERVICE], "service-verification")
        identity_result = run([INSTALLED_BROKER, "identity", "--json"], "identity-verification")
        identity = _decode_installed_identity(identity_result.stdout, expected_identity, operation="recovery")
        client = CoordinatorClient(state_dir=paths.state_dir, checkout=checkout_path, autostart=False)
        phase = "owner-verification"
        _await_spool_ownership(client, operation="recovery", state_dir=paths.state_dir)
        with ExitStack() as stack:
            # Reuse the ordinary client preparation policy; the native recovery boundary alone
            # authorizes the one fixed proof command while regular submit remains guarded.
            try:
                prepared = client._prepare_submission(
                    checkout=str(checkout_path),
                    repository=None,
                    branch=None,
                    head_sha=None,
                    caller_pid=None,
                    environment=None,
                    exact_head=False,
                )
            except CoordinatorError as exc:
                if "is not inside a Git repository" not in str(exc):
                    raise
                temporary_checkout = stack.enter_context(_temporary_proof_repository())
                prepared = client._prepare_submission(
                    checkout=str(temporary_checkout),
                    repository=PROOF_REPOSITORY,
                    branch=PROOF_BRANCH,
                    head_sha=None,
                    caller_pid=None,
                    environment=None,
                    exact_head=False,
                )
            proof_id = "check-" + uuid4().hex[:12]
            arguments = client._native_submission_arguments(run_id=proof_id, kind="check",
                label="native host recovery enforcement", identity=prepared.identity,
                branch=prepared.branch, head_sha=prepared.head_sha, resources={"jobs":1,"cpu":1},
                agent="host-recovery", caller_pid=prepared.caller_pid, environment={**prepared.environment, "_AGCOORD_NO_LEARNED_CLAIMS": "1"},
                command=[str(probe)])
            phase = "proof-submission"
            settlement_deadline = time.monotonic() + OWNERSHIP_TIMEOUT
            while True:
                try:
                    submitted = _recovery_invoke("host-recover-proof", paths.state_dir,
                        ["--recovery-id", recovery_id, *arguments])
                    break
                except CoordinatorError as settlement_error:
                    if settlement_error.code != "host-recovery-settling" or time.monotonic() >= settlement_deadline:
                        raise
                    time.sleep(OWNERSHIP_POLL_INTERVAL)
            if not isinstance(submitted, dict) or set(submitted) != {"run_id"} or not isinstance(submitted["run_id"], str):
                raise CoordinatorError("invalid recovery proof submission receipt", code="host-recovery-invalid")
            proof_id = submitted["run_id"]
            phase = "enforcement-proof"
            deadline = time.monotonic() + RECOVERY_PROOF_TIMEOUT
            while True:
                proof = client.status(proof_id)
                if proof["status"] not in {"queued", "running"}:
                    break
                if time.monotonic() >= deadline:
                    raise CoordinatorError("enforcement proof exceeded its deadline", code="host-recovery-proof-timeout")
                time.sleep(0.1)
            proof = _validate_proof(proof, proof_id, operation="recovery")
        phase = "completion"
        for attempt in range(3):
            try:
                completed = _recovery_invoke("host-recover-complete", paths.state_dir, ["--recovery-id", recovery_id])
                break
            except CoordinatorError:
                if attempt == 2:
                    raise
                time.sleep(0.1)
        completed = _recovery_completion(completed, recovery_id, proof_id, original_drain)
    except CoordinatorError as exc:
        incident = phase
        details: list[str] = []
        if recovery_id is not None:
            try:
                _recovery_invoke("host-recover-park", paths.state_dir,
                    ["--recovery-id", recovery_id, "--reason", incident])
            except CoordinatorError as park_error:
                details.append(f"park report: {park_error}")
        # Stopping never clears the durable guard. A stop timeout is itself reported rather
        # than claiming the service stopped or releasing accepted work.
        service = "service was not changed"
        if service_touched:
            try:
                run([SYSTEMCTL, "--user", "stop", SERVICE], "failure-stop")
                service = "service stopped"
            except CoordinatorError as stop_error:
                service = f"service stop unconfirmed: {stop_error}"
        retained = f"recovery {recovery_id}" if recovery_id else "any established recovery guard"
        guard_state = "completion could not be confirmed; inspect its durable receipt" if incident == "completion" else f"{retained} remains retained"
        raise CoordinatorError(
            f"native-host recovery failed at {incident}: {exc}; {guard_state}; "
            f"{service}; retry the same verified package after addressing the incident"
            + ("; " + "; ".join(details) if details else ""),
            code="native-host-recovery-incomplete",
        ) from exc
    return {"state":"complete", "operation":"recover", "version":expected_identity["version"],
        "package":str(selected), "recovery_id":recovery_id, "service":"active" if completed["state"] == "open" else "verified", "identity":identity,
        "proof_run_id":proof_id, "proof":proof, "completion":completed}
