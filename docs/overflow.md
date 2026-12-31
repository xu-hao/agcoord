# Prepare a repository for overflow

An overflow pool gives the broker another runtime when local capacity is busy or a job
selects that runtime. The broker schedules the job locally; an executor carries its
source and toolchain to a remote container. Prepare the repository once, then choose
[SSH](overflow_ssh.md) for a machine you own or [Google Cloud](overflow_gcp.md) for
machines or jobs created on demand.

Start with a working [local submission](quickstart.md) and
[repository defaults](repository.md).

## Check the local container runtime

The SSH, Batch, and Cloud Run executors build the toolchain on the broker's machine
as admitted workers. On a managed host, the worker's AppArmor profile denies user
namespace creation. Daemonless rootless Podman needs a user namespace and can fail
at this build even when `podman info` succeeds in your login shell. Use a local
container daemon that the worker can reach, such as Docker Engine or a Podman
service accessed through its socket.

From a Git checkout, test the client and socket you will use for the executor by
submitting a probe as an admitted local worker.

```bash
agc run --label "Check local container runtime" --no-overflow --resource cpu=1 -- docker info
```

For a Podman service, configure the executor's client with `CONTAINER_HOST` pointing
at its Unix socket and run the same probe with `podman info`. Check that it reports
the server successfully before registering a pool. The executor selects Docker when
present, otherwise Podman. Its `--runtime podman` option selects the local Podman
client. On a submission, `agc run --runtime POOL_NAME` selects a pool. See
[Podman's client connection settings](https://docs.podman.io/en/latest/markdown/podman.1.html#container-host).

The images the executors build here take disk space on the broker's machine. They keep only
each pool's current toolchain for each repository, remove the rest, and trim Docker's build cache
to 20 GiB after each build; a pool's `--build-cache-limit BYTES` executor option changes that cap.
[Images and build cache on this machine](coordinator.md#images-and-build-cache-on-this-machine)
describes when each image goes.

## 1. Declare the toolchain

This version opts a repository in with **`.agcoord/overflow.json`**, not an `[overflow]`
table in `agcoord.toml`. The TOML file accepts only `[gate]` and `[run]` and controls
submission defaults; an `[overflow]` table is rejected as an unknown key.

At the repository root, create `.agcoord/overflow.json`:

```json
{"dockerfile": ".agcoord/Dockerfile"}
```

Create `.agcoord/Dockerfile` with the tools the command needs. A minimal Python smoke-test
toolchain is:

```dockerfile
FROM python:3.12-slim
WORKDIR /workspace
```

Add your compiler and pinned dependencies for real checks. Keep source compilation and
tests in the submitted command: the executor adds source as a separate image layer.
Leave the image able to execute `/bin/sh` and the supplied command (avoid an entrypoint
that consumes or changes it). The image's `USER` controls the remote user; unset means
container root.

By default the toolchain build context is `.agcoord/`. If dependencies are locked at the
repository root, opt into that context:

```json
{"dockerfile": ".agcoord/Dockerfile", "context": "."}
```

Then copy only the required files, for example `COPY requirements.txt /tmp/requirements.txt`,
and install them in the Dockerfile. The toolchain build reads this context directly,
honoring the container tool's ignore file; avoid `COPY .` and keep credentials outside
it. Alternatively, `{"image": "registry.example/team/toolchain:2026-11"}` selects an
existing image. For SSH it must be available to the local container tool for `save`;
the remote host receives it over SSH without logging into a registry.

To reuse dependency or build caches across local-image runs without breaking overflow
portability, add an optional `"caches"` list of safe single-component names:

```json
{"dockerfile": ".agcoord/Dockerfile", "caches": ["pip", "cargo"]}
```

Each declared name is mounted writable at `/cache/NAME` in local-image runs (scoped one set per
repository, bounded by `cache_store_limit`, and inspected with `agc cache list`), while in an
overflow pool container `/cache/NAME` starts as an empty writable directory (including under a
non-root `USER`). Write commands so they succeed when `/cache/NAME` starts empty and only run
faster when warm.

To enforce kernel read-only immutability on the unpacked image root filesystem during
`--local-image` runs (matching `docker run --read-only` or sealed root-owned image paths in
multi-UID containers), add `"read_only_rootfs": true`:

```json
{"dockerfile": ".agcoord/Dockerfile", "read_only_rootfs": true}
```

When `"read_only_rootfs": true` is set (`false` by default), `--local-image` remounts `/`
read-only (`EROFS` on writes, unlinks, and renames under `/`, `/opt`, `/usr`, `/usr/local`, and
`/etc` while keeping binaries executable) and keeps `/workspace`, `/tmp`, `/var/tmp` (a separate
per-run cgroup-accounted directory), `/cache/NAME`, `/dev/shm`, `/dev/pts`, and a non-excluded
`$HOME` (preserving image-built dotfiles via copy-up) writable.

The [repository opt-in and image contract](coordinator.md#repository-opt-in-and-the-job-image)
defines valid paths, context, source selection, cache names, `read_only_rootfs`, and image behavior.

To build the declared image and look at its files before you register a pool, unpack it on this
machine, or run checks and gates directly inside the unpacked image with `--local-image` (or
`local_image = true` under `[gate]` / `[run]` in `agcoord.toml`):

```bash
agc image prepare
agc image list
agc run --local-image --label "Smoke test in local image" --resource cpu=1 --resource tmpfs=1073741824 --resource tmpfs_inodes=65536 --resource memory=2147483648 -- python3 --version
```

The first command prints the directory that holds the files. `--local-image` (and
`local_image = true`) works on `agc run`, `agc full`, and `agc land` (pass `--no-local-image`
to override a repository default and run one job natively), stays independent of `no_overflow`,
requires a bounded scratch claim (`tmpfs` or `project-quota`) for `/tmp`, gives the job a
writable `overlayfs` backed by cgroup-accounted `tmpfs` (so writes to `$HOME`, `/var`, and `/etc`
work and count against `memory`), hides `.git`, and takes `PATH` and `HOME` from
the image (even if listed in `[gate] environment` or `[run] environment`). For `agc land`, the
land worker itself stays native for Git and forge access while its gate — including every batch
and bisection slice — runs in the image resolved from the tree being gated, allowing lands from
different worktrees and shells to batch without a host gate `PATH`. Differences that remain from
overflow pools (host kernel, processor, network, host `/proc`, no `HOSTNAME`, local ignored
files, raw `unshare -U` denied, and nested `/usr/bin/bwrap` requiring both host opt-in
`--enable-local-image-bwrap` and `--require-capability bwrap`) are documented under
[unpacked repository images](coordinator.md#unpacked-repository-images).

## 2. Make the command portable

The remote command starts in `/workspace`. The source layer includes tracked files and
untracked files not excluded by Git's ignore rules. It omits `.git`, ignored untracked
files, submodule contents, and temporary untracked files that disappear while the build
context is written. If a file cannot be read (or a tracked file is missing for an
exact-head run), the row ends `interrupted` with `failure_reason=overflow-build-context-failed`
naming the file in `agc log` rather than looking like a failed test. Do not rely on a local
virtual environment, an absolute workstation path, Git history, or an ignored configuration
file. Ensure secrets are untracked and ignored; a tracked secret is still source.

Commit the declaration and toolchain with your repository. `full` and `land` require a
clean checkout and ship the exact committed source. `run` can ship working changes.
Keep host-bound checks local with `--no-overflow` and split them from portable tests.
The remote container receives only environment variables the pool executor explicitly
forwards with `--env NAME`, plus applied scratch variables. It has no local broker
socket, so do not use local admission callbacks or child leases inside it. `pytest -n auto`
starts [as many workers as the job claims CPUs](coordinator.md#pytest-workers-in-an-overflow-job).
Bound the worker counts of other tools explicitly for the CPU claim.

## 3. Choose capabilities and defaults

Ordinary Docker/Podman confinement does not supply the `userns` or `bwrap` capability used by
nested sandbox tools. For jobs that invoke Bubblewrap (`/usr/bin/bwrap`) and should run cleanly on
both opted-in `--local-image` hosts (`agc host install/upgrade --enable-local-image-bwrap`) and
capable overflow pools, request `--require-capability bwrap` or add
`require_capabilities = ["bwrap"]` to `[run]` or `[gate]` in `agcoord.toml`. For jobs that
require unrestricted unprivileged user namespaces (`unshare -U`), request
`--require-capability userns` (never granted inside `--local-image`). The broker routes only to
runtimes advertising every requested capability.

For SSH or Batch, `"privileged": true` in the **operator's pool configuration** enables privileged
containers and automatically implies both `"userns"` and `"bwrap"` (and pools advertising
`"userns"` automatically advertise `"bwrap"` too). Only use `"privileged": true` on a remote host
trusted for that code. A verified custom runtime may instead advertise explicit
`capabilities`; merely adding a name does not enable the underlying feature. Cloud Run
does not support privileged containers. See the
[capability contract](coordinator.md#overflow-pools).

The built-in SSH and Cloud Batch executors learn memory from a parent cgroup
that survives the container. Other claims, including tmpfs, stay submitted, so
learned memory is raised if necessary to contain page-rounded submitted tmpfs,
and is capped at submitted memory. Cloud Run and
custom executors use submitted claims. The broker requires a supported executor’s explicit measurement declaration,
not a capability advertisement, and uses that destination's envelope for
placement, `max_claim`, budget reservations and waiting demand. Missing, malformed,
stale or above-limit readings never train history; exit 137 alone proves nothing.
See [overflow claims](coordinator.md#overflow-claims) for measurement and retry details.

Review `agc repo-config`. Remove `no_overflow = true` from the applicable table when
portable jobs should overflow by default, or retain it and pass `--overflow` explicitly
for selected jobs. `--overflow` requires a valid declaration and overrides that TOML
default; it does not force remote placement. The local runtime remains preferred when
allowed and suitable. Select a pool with `--runtime POOL_NAME` to test remote placement.

## 4. Register a pool and validate a real job

Continue with [Set up an SSH overflow pool](overflow_ssh.md) or
[Set up a Google Cloud overflow pool](overflow_gcp.md). Both guides register a pool,
route a smoke test, inspect the job's placement and output, and check cleanup. Every
resource in the effective job claim must appear in the pool's capacities, including
repository defaults and the implicit `jobs=1` claim. A missing declaration keeps default
jobs local; an invalid declaration refuses submission unless `--no-overflow` skips it.
