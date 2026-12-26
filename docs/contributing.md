# Contributor workflow

This guide contains the repository procedure summarized by
[the contributor guardrails](guardrails.md). The [coordinator guide](coordinator.md) remains authoritative
for scheduling and landing behavior, and the [release guide](releasing.md) remains
authoritative for package releases.

## Track and isolate the change

Before changing code, tests, documentation, packaging, or live state, create a
descriptive issue. Whenever reporting its number, include a sentence that explains the
work it tracks.

Create an issue-specific branch and Git worktree from `main`, then make and validate the
change there. Do not develop in the primary checkout. Preserve unrelated edits, and
never inspect or clean another contributor's worktree, coordinator state, or temporary
resources.

Keep the coordinator core forge-neutral. Forge-specific metadata, credentials, and
publication behavior belong in optional adapters.

## Test behavior and document contracts

Reproduce a bug with a failing behavioral test before changing runtime code. Exercise
public APIs, commands, subprocesses, Git repositories, and the real TUI as appropriate;
assertions against source code or documentation text do not prove runtime behavior.

Every runtime change needs focused tests and updates to affected canonical
documentation. Register new canonical documents in
[the documentation index](index.md), and record published user-facing changes in
[the changelog](changelog.md). Tests must own and stop every broker, worker,
repository, and temporary state they start.

In the native scheduler tests (`native/agcoord-broker/tests/scheduler.rs`), a job a test
starts holds its claim until the test releases it or the test process exits, never until a
timer of its own runs out: on a slow enough host such a timer ends the job at a moment the
test did not choose. Each such test releases the jobs it starts, or has its broker end them,
before it stops that broker; a job that a failed assertion leaves behind ends with the test
process. The test's waits for a broker to exit, including every `serve` it runs to the end,
stop at a hang guard that fails the test instead of waiting forever.

A test's outcome must not depend on how much real time passes between two of its steps,
because a saturated host can stretch any of them:

- Both suites wait for a broker they start to serve only once its socket accepts a
  connection and its snapshot reports that serving owner. The broker binds the socket after it
  has created and opened its spool, and `snapshot` checks the owner record before opening
  SQLite and refuses `phase=starting`, so the wait neither reads a spool its broker is still
  creating nor returns before `phase=serving` is published. Such an overlapping read could
  refuse the start of a broker given a short `database_timeout`, because the host can stop the
  read for longer than that bound. Readiness and worker or drain waits end only at the suite's
  hang guard (`HANG_GUARD`).
- The overflow clock that debug brokers read is real time plus the offset a test writes, so
  it keeps moving after the test sets it. A test that sets it short of a bound, to show the
  bound is not reached yet, leaves `CLOCK_MARGIN`, one hang guard, between the clock and the
  bound. A value derived from such times, such as a budget reservation, is checked against
  the stage times the broker recorded.
- A test that needs the broker to give up on contention the test causes on purpose, for
  example by holding the spool's write lock, holds the contention until it sees the broker
  meet it: a probe refused for it, or the worker the broker gave up on gone. It never holds it
  for a fixed time measured against a bound the broker counts on its own clock. A test that
  needs the broker to ride out such contention must end it within that bound, which runs on
  the broker's monotonic clock and so cannot be held still; it keeps the contention short.

### Keep tests away from a live coordinator

Every test runs in a home of its own. `tests/conftest.py` points `HOME` and the XDG base
directories at a fresh directory for each test, and removes `AGCOORD_STATE_DIR`,
`AGCOORD_RUN_ID`, and `AGCOORD_RUN_KIND` from the test process, which inherits them when the
suite itself runs as an admitted job. The default state directory in that home is a regular
file, so a client that a test gives no state directory fails at once, naming it, instead of
reaching the user's default state directory, where a live coordinator may be serving. Give
every client the test's own state directory: `state_dir=` in Python, or `--state-dir` before
`--` on a command line, because everything after `--` belongs to the job's command.

While each test's setup, call, and teardown run, the suite also fails the test if it opens,
lists, creates, removes, or connects to a path inside a directory the session started with:
the default state directory and an admitted run's own, and the user broker directory
`~/.local/libexec/agcoord`, where `agc host install --user` places the broker an unmanaged
spool selects. It equally fails a test that names one of them to a child process, on its
command line or in its environment, or starts a child whose environment would resolve the
default state directory or the user broker directory there. A child whose environment has no
`HOME`, such as one started with a scratch environment, `env -i`, or `sudo -u`, uses the home
in the password database, so it is checked against that home. Paths are compared after
resolving `..` and symbolic links. The check refuses the operation before it happens and never
reads those directories. The suite's own checkout, working directory, and temporary directory
stay usable even inside one, because `agc full` runs a gate from a checkout in its
coordinator's state directory, but a path that leaves them is checked; only absolute paths
count on a child's command line or in its environment.

The check sees only operations Python audits (`open`, `os.mkdir`, `socket.connect`, and child
process starts, for example), not every system call: `os.stat` and `os.mkfifo`, among others,
pass unseen, so the per-test home remains the first defence. It also leaves `XDG_RUNTIME_DIR`
and `DBUS_SESSION_BUS_ADDRESS` alone, so `systemctl --user` still reaches the user's service
manager: the opt-in tests that drive a real transient unit need it, and a client reaches its
service start only through a managed configuration in the default state directory, which in
the per-test home is a regular file. Building the development broker keeps the session's Rust
toolchain through `CARGO_HOME` and `RUSTUP_HOME`.

## Coordinate validation

Once AGCoord is installed, submit every check through the local coordinator and declare
each scarce resource it consumes:

```bash
agc run \
  --label "focused tests" \
  --resource cpu=1 \
  -- python -m pytest -q tests/test_area.py
agc full --label "standalone full validation"
```

`agc full` and `agc land` take their command and claims from this repository's
`agcoord.toml`. That gate tests the gate tree only: it imports Python from the gate tree's
`src` and clears `AGCOORD_TEST_NATIVE_BROKER`, so it never tests another checkout that the
submitter's Python environment has installed, nor a broker built from another tree. Do not
replace it with a command of your own.

The repository also declares its [gate environment](coordinator.md#declared-gate-environment)
as `HOME` and `PATH`, so a gate sees nothing else from the shell that submitted it. `PATH`
supplies the interpreter (the gate runs `python`) and the Rust toolchain, and `HOME` locates
the toolchain's default directories. Put the virtual environment with the test extra (which
includes the documentation build's requirements), and
`$HOME/.cargo/bin`, on `PATH` before submitting. If your toolchain lives elsewhere, the gate
needs `CARGO_HOME` and `RUSTUP_HOME` too, which this repository does not declare. Gates batch only
when the declared values are equal, so lands submitted with different `PATH`s gate one at a time.

To let queued `agc land` requests from different worktrees [share a batch gate](coordinator.md#one-gate-environment-per-batch),
point every shell's `PATH` at one shared virtual environment (for example
`$HOME/.venvs/agcoord/bin` ahead of `$HOME/.cargo/bin`) instead of a per-worktree virtual
environment. Because `[gate] command` prepends `PYTHONPATH="$PWD/src"` and clears
`AGCOORD_TEST_NATIVE_BROKER`, each gate imports `agcoord` from the tree being gated and
compiles its own broker rather than testing the checkout that populated the virtual
environment. Re-run `python -m pip install -e '.[test]'` in that shared environment whenever
`pyproject.toml` dependencies, entry points, or `src/agcoord/__init__.py`'s `__version__`
change, because `tests/test_distribution.py` checks the installed distribution metadata
through `importlib.metadata`.

### Why this repository's gate stays native

`agcoord.toml` keeps `no_overflow = true` and `environment = ["HOME", "PATH"]` rather than
opting into [`local_image = true`](coordinator.md#running-local-jobs-in-an-unpacked-image-agc-run---local-image).
Formatting, `scripts/check-docs`, `cargo clippy --frozen`, and
`scripts/check-conformance --coverage-only` need only tracked files and offline compilers,
but running `pytest` and the native Rust suites inside `--local-image` would either fail
outright or silently skip host-boundary checks that this gate exists to enforce:

- **Masked `.git` metadata breaks distribution verification.** `--local-image` masks
  `/workspace/.git` (`src/agcoord/local_image.py`, `agcoord-image`) so Git sees no
  repository, matching overflow containers. `tests/test_release_candidate.py` clones the
  checkout with `git clone --no-hardlinks`
  (`test_flit_core_build_under_umask_077_matches_git_modes`) and calls
  `_git_tracked_entries` in `scripts/verify-release-candidate` (`git ls-files -s -z`) across
  its wheel and sdist metadata checks to verify packaged file modes against Git's index;
  those tests fail outright without `.git`.
- **Single-level Bubblewrap and AppArmor user-namespace rules block or skip `--local-image`
  tests.** Both `agcoord-image-job` and `agcoord-image-bwrap-job` enforce `deny userns`,
  `deny capability`, `deny /usr/libexec/agcoord/agcoord-image x`, and
  `deny /usr/libexec/agcoord/agcoord-image-bwrap x`. Without host
  `--enable-local-image-bwrap` (off by default) and `require_capabilities = ["bwrap"]`,
  `/usr/bin/bwrap` cannot create user namespaces inside the image, silently skipping the
  end-to-end Bubblewrap sandbox suites in `tests/test_local_image.py` and
  `tests/test_named_caches.py` as well as direct `agcoord-image` overlayfs and
  VFS-immutability verification (`test_agcoord_image_overlay_and_vfs_immutability_direct`).
  Even on a host that opts into `--enable-local-image-bwrap`, requiring `bwrap` would refuse
  the gate on default managed hosts, raw `unshare(CLONE_NEWUSER)` stays denied so
  test-built `agcoord-image` binaries still cannot enter user namespaces or mount
  `overlayfs`, and `agcoord-bwrap-child` forbids a third user-namespace level so nested
  `bwrap` inside a test-spawned `--local-image` job can never execute.
- **No host container daemon socket inside the sandbox.** `--local-image` mounts a minimal
  `/dev` without `/var/run/docker.sock`, so live container-parity checks
  (`test_local_image_process_contract_hides_git_and_matches_container` in
  `tests/test_local_image.py` and
  `test_overflow_container_with_non_root_user_has_empty_writable_caches` in
  `tests/test_named_caches.py`) would skip instead of comparing sandbox execution against
  real Docker containers.
- **Host policy tools and native broker probes.** `tests/test_native_host_package.py`,
  `tests/test_native_host_assets.py`, and `native/agcoord-broker/tests/host_deployment.rs`
  (`scripts/check-native-host-package`) compile the shipped base and opt-in AppArmor profiles
  with `apparmor_parser` and verify `agcoord-broker.service` with `systemd-analyze` (skipping
  when absent), and test-owned `agcoord-broker` instances started without `--local-userns`
  probe the host's native `bwrap` and `userns` runtime (`native/agcoord-broker/src/overflow.rs`).
  They are unmanaged, so neither they nor their `--local-image` jobs probe or run an installed
  `/usr/libexec/agcoord/agcoord-image*`. In-process tests get an empty host installation of
  their own (`_own_host_installation` in `tests/conftest.py`): every `agcoord` module constant
  naming a file under `/usr/libexec/agcoord` or `/var/lib/agcoord` points into it, so what the
  workstation has installed cannot change a result. `DEFAULT_NATIVE_BROKER_PATH` and
  `INSTALLED_BROKER` stay exempt (`HOST_INSTALLATION_NAMES_KEPT`): they are configuration that
  tests compare as text, and the code runs that broker only through a test's subprocess double.
- **Memory-accounted scratch.** `--local-image` requires a bounded scratch claim (`tmpfs` or
  `project-quota`) for `/tmp`, charging every `pytest` temporary directory, staged debug
  `agcoord-broker` and `agcoord-image` binary (`tests/conftest.py`), unpacked test rootfs,
  and writable `overlayfs` page against the gate's hard `8G` `memory` cgroup limit with swap
  disabled. The native gate leaves `tmpfs` unclaimed so temporary test trees stay on disk.

### What the gate runs and what stays in CI

`agc land` publishes on its own gate's verdict without waiting for CI, so the gate runs every
CI check that a source change can break and that an ordinary development host can run. It
runs them cheapest first and stops at the first failure:

1. `cargo fmt --all --check`.
2. `scripts/check-docs`, the strict documentation build that Read the Docs runs: the same
   `docs/conf.py`, the same requirements (the package's `docs` extra, which the `test` extra
   includes), and every Sphinx warning, such as a link to a heading anchor the build does not
   generate, an error. It builds into a temporary directory and leaves the tree untouched, and
   needs no network, because the requirements come from the gate's own environment. CI's
   `docs` job runs the same script, and `agcoord.toml` names it as the repository's
   `docs_command` for a change to the documentation alone.
3. `cargo clippy --frozen --workspace --all-targets -- -D warnings`.
4. `scripts/check-conformance --coverage-only`, which validates the
   [conformance manifest](conformance.md), checks that every scoped Python test module using the
   native broker declares the `broker` bundle (or `telescoped = false`) in `pyproject.toml`, and
   confirms that every native selector the manifest names is collected.
5. The Python suite, `scripts/run-python-suite`, as
   [described below](#the-python-suite-in-the-gate).
6. The native suites, `cargo test --frozen --workspace -- --test-threads=1`, with the single
   test thread the conformance contract requires.

Together, steps 4 to 6 are what CI's `scripts/check-conformance` step runs. Every cargo step
builds with four jobs, one for each CPU the gate claims, into the gate tree's `target`
directory, so the Python suite's broker build and the native suites reuse what clippy and the
coverage check already compiled. A gate tree keeps that directory between gates on the same
branch; the first gate on a branch starts cold. Steps 1, 3 and 4 add about half a minute to a
cold gate, and the documentation build about seven seconds. The native suites add about eight minutes on four CPUs, over half again the Python
suite's time. They run in the gate anyway: they pass within the gate's existing claims, under
its enforced four-CPU quota and with a memory peak near 1 GiB of its 8 GiB, and a failure
only they catch would otherwise reach main.

These CI checks stay CI-only, because they need something an ordinary host does not provide:

| CI check | Why it stays in CI |
| --- | --- |
| `scripts/build-native-broker`, `scripts/check-native-reproducible` | They build in the builder image that `native/build-toolchain.json` pins by digest, which they pull from the network. |
| `scripts/audit-native-broker`, `scripts/check-native-licenses`, `scripts/build-native-host-package` | They inspect or package the static musl broker that the builder image produced. |
| The `native-host enforcement` job | It installs the host package as root, starts a systemd user manager and the managed service, and needs an AppArmor host that restricts unprivileged user namespaces. |
| The `test` job's Python 3.11 and 3.13 runs | The gate runs the suite on the submitter's one interpreter. |
| The `artifacts` job (`python -m build`, `twine check`) and the `release-candidate` job | The build downloads its build backend into an isolated environment, and the release candidate needs every artifact above. |

### The Python suite in the gate

`scripts/run-python-suite` runs every Python test under
[pytest-telescope](https://pytest-telescope.readthedocs.io), which runs up to four test modules at
once and reuses a module's passed result while nothing the module can read has changed. The gate
and `scripts/check-conformance` both use it. Run it yourself the same way:

```bash
agc run --label "Python suite" -- python scripts/run-python-suite
```

It builds the development broker once, before any test, and stages `agcoord-broker` and
`agcoord-image` without debug information or a build ID under `target/python-suite`, so checkouts
with the same Rust source hold the same bytes. It also makes the suite an environment of its own there: a copy
of the installed `test` requirements and an editable install of this checkout. Whatever AGCoord
the caller's environment has installed therefore never reaches a test.

`pyproject.toml` puts each test in one of three groups, under `[tool.pytest_telescope]`:

| Group | How it runs | What reruns it |
| --- | --- | --- |
| Pure Python modules | In a Bubblewrap sandbox that shows the module, what it imports, `src/agcoord`, and the bundles its override names. | A change to any of those files, the module's pytest settings, the interpreter, an installed package version, or the host's system programs. |
| Native-broker modules, which select the `broker` bundle | The same sandbox, with the staged broker binaries, the Rust sources and `packaging` in it. | The same, or any change to the binaries, `native`, `packaging`, `Cargo.toml`, `Cargo.lock`, or `rust-toolchain.toml`. |
| Host modules and single tests, declared `telescoped = false` | Ordinary pytest on the host, one after another, with its Docker socket, nested namespaces, `.git`, and toolchain. | They run every time. |

A new test module is sandboxed until an override says otherwise. In the sandbox an undeclared
file does not exist, so a test that needs one fails instead of passing on a stale result. Add the
`repository` bundle for tracked files outside `src` and `tests`, `broker` if the module starts a
broker, `overflow-stand-in` if it runs an executor against the fake clouds, or an `inputs` entry
for any other file that no import statement names. Declare a module, or a single test as
`path.py::name`, `telescoped = false` when it needs the host itself, when an environment variable
enables it, when it races a real deadline of a second or two, or when it edits a copied checkout
file. The host tests run alone, before any sandboxed module, so nothing slows a deadline down. The
sandbox makes checkout files read-only, and a copy keeps the mode. Before compiling Rust or running
pytest, both `scripts/check-conformance` and `scripts/run-python-suite` inspect the `tests/` AST
and refuse any scoped test that uses broker fixtures or helpers without declaring the `broker`
bundle (or `telescoped = false`) under `[tool.pytest_telescope.dependency_graph.overrides]` in
`pyproject.toml`. The runner also refuses a suite in
which a sandboxed test skipped, because a sandbox can hide the program or service the test looked
for, and one in which any collected test has no result. It also refuses a module that leaves a
process running more than 30 seconds after its last test.

A host that can sandbox tests therefore needs `jq` and `apparmor_parser` (Debian and Ubuntu package
`apparmor`): sandboxed tests skip without them, which fails the suite. The one test that uses
`systemd-analyze` runs on the host and only skips where it is missing.

Results are kept in `$XDG_CACHE_HOME/agcoord/python-suite`, by default
`~/.cache/agcoord/python-suite`. Every checkout and gate tree of the user shares them, so a
branch's first gate reuses what an earlier branch proved. The modules that select the `repository`
bundle do not carry over between an ordinary checkout and a gate tree, because a file's execute
permissions are part of the key and a gate tree grants them to its owner alone. Deleting the
directory only costs the next run its reuse; `--cache-dir` names another one, and `--force` reruns
every test. The report names the modules it executed and the ones it reused, and prints the counts.

Measured on one shared host with a claim of four CPUs, broker build included, when the suite was
adopted:

| Run | Time | Tests executed | Results reused |
| --- | --- | --- | --- |
| One plain serial pytest session, before | 1,013 s | 1,565 | 0 |
| No cached result | 520 s | 1,573 | 0 |
| Nothing changed | 192 s | 155, all on the host | 1,418 |
| A comment added to a Rust source file | 340 s | 1,085 | 488 |

Inside an admitted run the suite takes its workers as a
[child CPU lease](coordinator.md#child-cpu-leases-for-parallel-tools), so it never uses more than
the run claimed. It leases with this checkout's client, which commands only a broker of its own
release line. A release commit that starts a new line therefore cannot lease from a host still
running the previous one. The runner then says so and runs one module at a time, which needs no
lease and stays within any claim, so expect that gate to take longer. Any other failure to
lease, such as a broker that is not running, refuses the suite.

On a host where Bubblewrap is missing or cannot create namespaces, the runner says so and runs
every test as one plain serial pytest session, as `--plain` does anywhere. That session uses the
same environment and staged broker. The same tests run; only parallelism and reuse are lost. CI runs the suite without a saved cache: its `test` job on
each supported Python version runs it sandboxed, and its conformance step, whose Ubuntu 24.04 image
has no Bubblewrap, runs the plain session.

The opt-in native tests (`real_cgroup_*`, block I/O, and the real ext4 project quota) return
without exercising anything unless their variables are set, in the gate and in CI alike;
run them as described below.

The Python suite drives a test-owned native broker rather than an in-process reference.
`tests/conftest.py` builds it on first use with `cargo build --locked -p agcoord-broker` and
stages one private mode-0755 copy for the session, so a fresh checkout needs the pinned Rust
toolchain; set `AGCOORD_TEST_NATIVE_BROKER` to an absolute prebuilt executable to skip the
build (a relative path is read from the checkout). The override is for local runs only: a prebuilt
broker goes stale as soon as the tree it was built from changes, and the repository's gate ignores
it. Every test starts and stops the brokers it creates.

When one admitted gate starts multiple worker-owning tools concurrently, each controller
must acquire a [child CPU lease](coordinator.md#child-cpu-leases-for-parallel-tools) and use
the granted count. Do not give every tool the gate's complete CPU allocation through one
gate-wide environment value. Tool-specific translation, such as mapping a lease to a test
runner's worker option, belongs in that tool's adapter rather than the coordinator core. The
built-in optional [pytest-xdist adapter](coordinator.md#optional-pytest-xdist-adapter) applies
this contract for positive `-n` modes; use `--maxprocesses` when several automatic controllers
should reserve room for one another.

The cgroup lifecycle suite is the native broker's `cgroup::tests` unit tests and the
`scheduler` integration tests whose names contain `cgroup`. It uses real subprocesses with a
deterministic, test-owned kernel seam, so it is safe on hosts whose cgroup hierarchy is not
delegated. Run it with:

```bash
agc run --label "native cgroup lifecycle tests" -- \
  cargo test --locked -p agcoord-broker --bin agcoord-broker --test scheduler cgroup \
  -- --test-threads=1
```

That selection includes the opt-in `real_cgroup_*` tests, which return without exercising
anything unless `AGCOORD_TEST_CGROUP_ROOT` names a delegated subtree. To exercise the real kernel
boundary and the CPU, PID, memory, and tmpfs controllers, give them an exclusive, disposable
subtree that satisfies the
[delegated cgroup contract](coordinator.md#delegated-cgroup-v2-lifecycle) and run the test
process inside it. Run them from a host shell, not through `agc run`: an admitted job sees only
its own cgroup namespace and cannot create the nested namespaces the tests need. On a systemd
host, a delegated user scope provides the subtree; the script moves itself into a leaf so the
scope can enable controllers for its children, and systemd removes the scope when the command
ends:

```bash
systemd-run --user --scope -p Delegate=yes -- sh -c '
  root=/sys/fs/cgroup$(sed -n "s/^0:://p" /proc/self/cgroup)
  mkdir "$root/runner"
  echo $$ > "$root/runner/cgroup.procs"
  echo "+cpu +memory +pids" > "$root/cgroup.subtree_control"
  AGCOORD_TEST_CGROUP_ROOT="$root" cargo test --locked -p agcoord-broker \
    --test scheduler real_cgroup_ -- --test-threads=1
'
```

The tests remove only their own owner and run leaves; they never create, change ownership of, or
remove the configured root. They start the broker built in the checkout, which no AppArmor
profile confines, so they need unprivileged user namespaces. On a host that restricts them, as
Ubuntu does by default (`kernel.apparmor_restrict_unprivileged_userns=1`), every run they start
fails with `namespace-mapping-failed`.

To additionally exercise block-I/O enforcement, run the same command as init-namespace root with
`systemd-run --scope` (without `--user`) and `AGCOORD_TEST_CGROUP_IO=1` set beside
`AGCOORD_TEST_CGROUP_ROOT`. The I/O test formats and mounts its own loop-backed ext4 image, runs
buffered and direct workloads, and unmounts only that test-owned filesystem. It covers symmetric
and directional bandwidth and IOPS units plus I/O weight.

Exercise the native persistent-scratch owner against a real ext4 project-quota filesystem with:

```bash
AGCOORD_TEST_PROJECT_QUOTA=1 \
  agc run --label "native real project-quota tests" --resource cpu=1 -- \
  cargo test -p agcoord-broker --test scheduler \
  real_ext4_project_quota_enforces_bytes_inodes_and_parallel_identity --offline
```

Run this opt-in test as init-namespace root on an exclusive disposable host with `mkfs.ext4`,
`mount`, and `umount` available. It owns a loop-backed image and mount, proves byte and inode
exhaustion, parallel project identity, cleanup, and replacement-broker crash recovery, and
unmounts only its test-owned filesystem.

With a running systemd user manager, set `AGCOORD_TEST_SYSTEMD_USER=1` and run
`tests/test_broker_stop_cleanup.py` to stop a broker the way the managed service is stopped.
The test runs a test-owned development broker as the main process of a transient user service
with the installed unit's `KillMode=mixed` and delegation, makes it wait for its cgroup as the
managed broker does with the development-only `--cleanup-grace` option, stops that service, and
checks that the cleanup a stopped overflow executor handed off still finishes. It names its
service uniquely, stops it, and never touches the installed `agcoord-broker.service`. Run this
one file directly rather than through `agc run`, because the transient service is started
outside the admitted job.

The Terraform module below `packaging/terraform/` has opt-in static checks. With `terraform`
installed, set `AGCOORD_TEST_TERRAFORM=1` and run `tests/test_terraform_gcp_overflow.py` to check
its formatting, validate it against the provider schema, and run `terraform test` against a mock
provider (Terraform 1.7 or later) to check the result-cache bucket's privacy, retention, and
writers; the provider is downloaded into a temporary copy. These checks never contact a cloud
API. A snap-installed `terraform` refuses to
start inside an admitted job on an enforced host, so run this one file directly rather than
through `agc run` there. Applying the module, or running a job on real cloud infrastructure, is
an operator action or a benchmark, never part of a test suite.

The SSH overflow executor's toolchain transfer has an opt-in check against real Docker daemons,
one per image store. Start throwaway Docker-in-Docker containers, privileged but each in a
network namespace of its own (`--network none`), one with
`--feature containerd-snapshotter=true` and one with `false`; set
`AGCOORD_TEST_DOCKER_DAEMONS` to their names, and run
`tests/test_overflow_ssh_docker_daemon.py` directly; the exact commands are in that file's
docstring. Never give such a daemon the host's network: a Docker daemon manages the bridge and
firewall of the namespace it runs in, and one started with `--bridge=none` deletes the
host's own `docker0`. The check refuses a daemon container that shares any namespace with
the host. The daemon pulls from a registry on its own loopback address through a relay
container (`python:3.12-slim`) that joins its network namespace for each transfer. The test
adds and removes its own images and relay containers; remove the daemon containers and their
volumes afterwards with `docker rm -f -v`.

Use `agc full` from a clean checkout when an exact-head verdict is useful
independently of publication. It is ordinary lane work, not a barrier or an undeclared
machine-global lock. Do not invoke `agc`, a gate wrapper, or publication from inside
an admitted AGCoord job; nested submissions are rejected to prevent self-deadlock.

The canonical native release check is the versioned
[cross-implementation conformance gate](conformance.md):

```bash
agc land <request> \
  --label "conformance gate and publish" \
  --resource cpu=4 \
  -- ./scripts/check-conformance
```

The checker validates collected native selectors, builds the development broker with four
Rust build jobs, then runs both complete suites. Python test modules run up to four at once, each
in its own process namespace, and the Rust tests run in one thread, so process-lifecycle tests
retain exclusive ownership of every broker and child they create. Do
not replace it in a native release path with an unversioned `cargo test` invocation.

The final release-artifact boundary is `scripts/verify-release-candidate`. It accepts only the
two clean Python distributions, the exact five-file native artifact set, and the exact
eight-file host artifact set produced from one clean versioned commit. It re-audits every
identity and sidecar, installs the wheel and sdist into fresh environments, runs the migration
and rollback rehearsal against the installed wheel, and only then writes an aggregate manifest
and `SHA256SUMS`. The CI and tag workflows download the independently built inputs and run this
same verifier; missing coverage or any artifact is a closed gate, not a manual checklist waiver.
The verifier owns temporary state and never targets the default coordinator.

In a fresh AGCoord development environment, direct package installation and focused
tests are allowed only long enough to make `agc run` available. Bootstrap is never
an exception for a direct full gate or publication.

## Land and clean up

Push the ticket branch and open its publication request. Then use one landing request
whose gate validates that exact clean 40-character head and publishes it without
releasing the repository lane or declared resources:

```bash
agc land <request> --label "gate and publish"
```

Do not use a direct target-branch push, a forge merge command, a separate
full-plus-merge sequence, or any equivalent path that separates the landing verdict
from publication.

By default, a stale target is merged mechanically into an otherwise unchanged
same-repository request branch before the gate. The exact lease-protected push becomes the
durable head that is gated; AGCoord does not rebase or rewrite existing commits. Pass
`--no-target-sync` when the request requires a stale-target refusal instead. A merge conflict,
concurrent source change, or target movement during the gate hands the work back to the
contributor and never reuses the earlier verdict.

If the target branch was deliberately rewritten to remove a commit, do not land any request
branch that still reaches it, and do not rely on target synchronization to make it safe. Store the
removed commit with `agc avoid SHA --reason ...` so every later landing on the machine refuses to
publish anything that reaches it, then rebuild the request as a fresh branch from the current
target and land it with `--no-target-sync`. The coordinator guide describes the
[avoided-commit refusal](coordinator.md#avoided-commits-after-a-target-rewrite).

Landing repository work does not authorize cutting or publishing a release. Publish an
AGCoord release only when the user explicitly requests it; permission to implement, test,
commit, push, or open or merge a pull request is not release permission. When a release is
explicitly requested, publish the PyPI upload and the matching GitHub release together so
neither channel is left without the other. Follow the [release guide](releasing.md) for
the exact procedure.

Remove the merged ticket worktree and branch only after publication succeeds.
