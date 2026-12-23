# Packaging and release

AGCoord is a standalone Python distribution. Its PyPI project, installed distribution,
import package, and module entry point are named `agcoord`; its installed console command is
`agc`:

```text
pip install agcoord
import agcoord
python -m agcoord --help
agc --help
```

The source uses the `src/agcoord/` layout and tests live in `tests/`. Runtime code must not
import a parent application or assume a sibling source checkout. A wheel must work in a
clean environment with no project checkout on `PYTHONPATH`.

## Native broker artifact

The native broker is a separate Linux release artifact, not a copied Python interpreter or a
file silently injected into a universal Python wheel. The currently supported release matrix
has one target: `x86_64-unknown-linux-musl`. Other architectures remain unsupported until they
have a native CI runner and the same kernel conformance coverage.

Build inputs are pinned by `rust-toolchain.toml`, `Cargo.lock`, exact direct dependency
requirements, `native/build-toolchain.json`, and the source digest produced by
`scripts/native-source-id`. The Rust release, the C compiler, and the musl headers that compile
the bundled SQLite all come from one builder image, which `native/build-toolchain.json` names by
content digest:

```json
{
  "format": 2,
  "builder_image": "docker.io/library/rust@sha256:<digest>",
  "c_compiler_version": "<first line of gcc --version in the image>",
  "musl_version": "<musl version in the image>"
}
```

`build-native-broker` compiles inside that image with Docker, so nothing installed on the build
machine enters the build except Docker itself, `jq`, and the core utilities: a package update on
a maintainer host or a new hosted runner image can neither change the broker nor refuse the
build. The compile step runs without network access, from the read-only checkout and the crates
`Cargo.lock` names. A digest names the same bytes in every registry, so when the declared
registry is unavailable the same image can be pulled from another repository that serves it:

```bash
AGCOORD_NATIVE_BUILDER_MIRROR=mirror.gcr.io/library/rust ./scripts/build-native-broker
```

A failed pull is retried twice before the build stops and names that setting. An image that is
already present is not pulled again.

`scripts/native-toolchain describe` reports the toolchain the declared image carries.
`build-native-broker` refuses to compile when that differs from the declaration, and both
`check-native-reproducible` and the release-candidate verifier refuse a broker whose provenance
records another image, compiler, or musl, so none of them can silently change a pinned digest.
The declaration is part of the source digest. Changing the toolchain is a deliberate source
change: choose an image that carries the Rust release `rust-toolchain.toml` pins, a C compiler,
and musl; put its digest and the two versions `native-toolchain describe` reports in the
declaration, which gives a new build identity; and re-pin at the next release. The artifact
embeds the source digest as its build identity and reports protocol, implementation, target, and
bundled SQLite version through `identity --json`. On any x86_64 Linux machine with Docker, as in
the native CI and tag jobs, run:

```bash
./scripts/build-native-broker
./scripts/build-native-bwrap
./scripts/audit-native-broker \
  dist/native/agcoord-broker-x86_64-unknown-linux-musl
./scripts/audit-native-broker \
  dist/native/agcoord-image-x86_64-unknown-linux-musl
./scripts/audit-native-broker \
  dist/native/bwrap-x86_64-unknown-linux-musl
./scripts/check-native-licenses \
  dist/native/agcoord-broker-x86_64-unknown-linux-musl \
  --bwrap dist/native/bwrap-x86_64-unknown-linux-musl
./scripts/check-native-reproducible
./scripts/build-native-host-package \
  dist/native/agcoord-broker-x86_64-unknown-linux-musl \
  dist/host \
  --image-bin dist/native/agcoord-image-x86_64-unknown-linux-musl \
  --bwrap-bin dist/native/bwrap-x86_64-unknown-linux-musl \
  --bwrap-provenance dist/native/bwrap-x86_64-unknown-linux-musl.provenance.json
```

The broker build emits both static Rust executables (`agcoord-broker` and `agcoord-image`),
SHA-256 sidecars, and JSON provenance recording artifact and source digests, Rust and Cargo
versions, C compiler and musl versions, target, protocol, and source epoch; `build-native-bwrap`
builds the isolated static `bubblewrap` executable separately under pinned `musl`/`libcap`
sources with a separate `BWRAP_LICENSE` notice. The audit requires a static or static-PIE ELF,
no program interpreter, no `DT_NEEDED` entry, a valid checksum, and an exact identity from an
empty environment. Bundled SQLite is part of `agcoord-broker`. The Rust dependency graph must
exactly match `native/THIRD_PARTY_LICENSES.tsv`, use only the crates.io registry or workspace
source, and contain only permissive reviewed license expressions (separate from the standalone
`LGPL-2.0-or-later` `bwrap` notice).

Reproducibility CI builds two fresh checkout copies with separate Cargo target directories and
crate downloads, disabled incremental compilation, a fixed source epoch, and the declared
builder image; their executable bytes must match. Inside the image the checkout, the Cargo home,
and the target directory always sit at the same paths, so the artifact does not depend on where
any of them is on the builder, and the check refuses an artifact that embeds the builder's
checkout or temporary build path. Because every compiler input is the image, the checkout, or a
locked crate, a maintainer host and the release runner produce the same bytes whatever packages
either has installed. The build has no host-compiler mode: a broker compiled outside the
declared image is never accepted by the reproducibility check or the release verifier.

The host-package build emits a deterministic root-owned tar archive, package checker, staged
installer, enforced-host probe, and their SHA-256 sidecars under `dist/host/`. CI retains these
together with the raw native executable. The archive's manifest binds the executable identity,
service unit, and AppArmor policy; see the [native host runbook](native_host.md) for supported
hosts, activation, and rollback.

The client and native broker ship at the same stable version, the native artifact and host
manifest must report the same protocol-5 identity, and the running owner must match the exact
configured build. The native broker is the only broker AGCoord ships.

Building the artifact does not activate it. Host packaging installs the verified executable at
`/usr/libexec/agcoord/agcoord-broker`, and a development configuration may explicitly select
another absolute path with `native_broker.allow_development=true`. Python clients verify the
regular-file mode and ownership plus the exact `identity --json` version, protocol,
implementation, build, and target before startup and commands. They never search `PATH`, accept
a symlink, or silently fall back to an unpinned broker. The Python wheel deliberately contains
no native executable.

## Dependency posture

Queue ownership, durable state, scheduling, process supervision, and the forge-neutral
atomic-landing protocol belong to the core distribution. Forge credentials and SDKs do not.
GitHub is an optional adapter and `gh` is not required to import or use the core coordinator.
Textual is a base dependency because the installed `agc tui` command is part of the core
interface. The supported framework line is `textual>=8.2,<9`; older releases have no
compatibility promise, and a new Textual major requires explicit real-TUI validation before the
upper bound moves. Whichever install extras the package declares are also part of the published
interface and must be smoke-tested from the built wheel.

## Version numbers

A release takes the next version by the most significant change it carries since the last
release:

- A release with any new feature or other new behavior takes a new minor version, such as
  1.4.2 to 1.5.0.
- A release that carries only fixes takes a new patch version, such as 1.4.2 to 1.4.3. A fix
  makes existing behavior match what the documentation already promises.
- A breaking change takes a new major version. While the major version is 0, it takes a new
  minor version instead, and the changelog names the change and what users must do.

The client admits only a broker of its own release line, the same major and minor version, so a
new minor or major version is also a new client and broker line. Its changelog entry tells users
to upgrade the client and the host's broker in the release-line order step 10 follows: drain the
broker with the installed client, then upgrade the client, then the broker. The line follows the
version set in step 1; there is no separate setting to move.

## Release checklist

1. Start from one clean release commit. Set the same stable version in
   `src/agcoord/__init__.py`, the three native `plugin.json` manifests, the Cargo workspace,
   and `Cargo.lock`; development suffixes are
   release refusals. Add a dated matching section to [the changelog](changelog.md). Record the
   release's broker digest in `src/agcoord/native_host_pin.json` in that same commit; step 5
   explains where the digest comes from and step 6 refuses a candidate without it.
2. Land that exact commit through `agc land` with
   `sh -c './scripts/check-docs && ./scripts/check-conformance'`. The documentation check runs
   the strict build Read the Docs runs, so a broken link in the new changelog section refuses the
   land. The conformance checker validates the version-3 manifest and collected native selectors before running both
   complete suites serially at their process boundary. It includes generic scheduling, atomic
   publication, real TUI behavior, resources/receipts, migration/rollback, malformed
   state, contention, cancellation, and crash-recovery safety properties. Missing declared
   coverage closes the gate.
3. On every host, run the deterministic cgroup lifecycle suite:

   ```bash
   agc run --label "native cgroup lifecycle tests" -- \
     cargo test --locked -p agcoord-broker --bin agcoord-broker --test scheduler cgroup \
     -- --test-threads=1
   ```

   On an exclusive delegated v2 host that allows unprivileged user namespaces, run the opt-in
   `real_cgroup_*` namespace, CPU, PID, memory, tmpfs, and cleanup tests from a host shell inside
   the delegation and require them to pass; without `AGCOORD_TEST_CGROUP_ROOT` they pass without
   exercising anything. On a systemd host:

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

   On an init-namespace-root host, run the same command with `systemd-run --scope` (without
   `--user`) and `AGCOORD_TEST_CGROUP_IO=1` set beside `AGCOORD_TEST_CGROUP_ROOT` for the owned
   loop-device bandwidth and IOPS test. The
   [contributor guide](contributing.md#coordinate-validation) explains each command. These do not
   replace the supported-Ubuntu host proof.
4. Build into three initially absent directories and audit the inputs:

   ```bash
   umask 022
   python -m build --outdir dist/python
   python -m twine check dist/python/*
   ./scripts/build-native-broker dist/native
   ./scripts/build-native-bwrap dist/native
   ./scripts/audit-native-broker \
     dist/native/agcoord-broker-x86_64-unknown-linux-musl
   ./scripts/audit-native-broker \
     dist/native/agcoord-image-x86_64-unknown-linux-musl
   ./scripts/audit-native-broker \
     dist/native/bwrap-x86_64-unknown-linux-musl
   ./scripts/check-native-licenses \
     dist/native/agcoord-broker-x86_64-unknown-linux-musl \
     --bwrap dist/native/bwrap-x86_64-unknown-linux-musl
   ./scripts/check-native-reproducible
   ./scripts/build-native-host-package \
     dist/native/agcoord-broker-x86_64-unknown-linux-musl dist/host \
     --image-bin dist/native/agcoord-image-x86_64-unknown-linux-musl \
     --bwrap-bin dist/native/bwrap-x86_64-unknown-linux-musl \
     --bwrap-provenance dist/native/bwrap-x86_64-unknown-linux-musl.provenance.json
   ```

5. Confirm the release commit's native-host pin names the broker just built:

   ```json
   {"format": 1, "version": "<release version>", "broker_sha256": "<broker digest>"}
   ```

   The digest is the reproducible checksum `./scripts/check-native-reproducible` prints, which
   equals `sha256sum dist/native/agcoord-broker-x86_64-unknown-linux-musl`. A second machine
   must report it too before it is pinned: the `native-broker` CI job prints the same line for
   the same native source, so compare the two. Because that build is
   reproducible and the pin file is not an input to `scripts/native-source-id`, the digest can be
   computed before the release commit exists and recording it does not change the broker it
   names. Between releases `broker_sha256` may remain at the previous release's pin or `null`
   without blocking ordinary PR/push CI; any client built with `broker_sha256: null` or another
   version refuses `agc host install --download` instead of fetching bytes it cannot check. The
   [pin contract](native_host.md#the-native-host-pin) explains what the pin establishes.

6. From that still-clean source commit, assemble the candidate through the single artifact
   boundary:

   ```bash
   ./scripts/verify-release-candidate \
     --require-pin \
     --python-dir dist/python \
     --native-dir dist/native \
     --host-dir dist/host \
     --output-dir dist/release
   (cd dist/release && sha256sum --check SHA256SUMS)
   ```

   The verifier requires exactly two Python files, five native files, and eight host files. It
   rejects extras, missing helpers, unsafe archive paths/modes, Python archive members whose mode
   is not exactly `0644` (regular files and generated metadata) or `0755` (executable files and
   directories) with no setuid, setgid, or sticky bit and matching git's `100644`/`100755` mode
   for tracked files, untracked sdist members (the top-level directory must be a `0755` directory),
   untracked wheel members inside `agcoord/`, and wheel members outside `agcoord/` and
   `agcoord-<version>.dist-info/` (generated metadata such as `PKG-INFO` and the matching
   `.dist-info/` excepted), symlinks unless git tracks the path as `120000` with the same target,
   dirty source, unstable
   or unequal versions, a wrong wheel name/entry point, a copied broker in the wheel, changed
   sidecars, non-static ELF, unreviewed dependencies, differing raw/host identities, and differing
   raw vs. packaged host broker executables. With `--require-pin` (or `--tag` in the `Release`
   workflow), it also rejects a native-host pin that is absent, `null`, names another version, or
   does not match the released broker; in untagged `CI` runs without `--require-pin`, it validates
   pin structure and reports the pin comparison in `pin_status` without failing when the broker
   source changed since the previous release. It then
   installs the wheel with `xdist` and the sdist into separate fresh environments outside the
   checkout, and verifies `agc`/module entry points and the pytest plugin. Only
   after those checks pass does it create `release-manifest.json` and aggregate `SHA256SUMS`.
   GitHub's zipped workflow-artifact transport normalizes file modes, so the workflow restores
   `0755` on only the fixed broker and three fixed helper names before running this verifier;
   content sidecars and the host archive's internal modes remain independently checked.
7. Publishing a release requires explicit maintainer authorization; permission to implement,
   test, or land repository work does not authorize it. PyPI and GitHub Releases must carry the
   same release because `pip install agcoord==<version>` and `agc host install --download` or
   `agc host upgrade --download` depend on both channels. Before tagging `v<version>`, dispatch
   the release-only `Release` workflow against the landed release commit (`gh workflow run
   release.yml --ref main -f require_pin=true`, adding `-f previous_version=<version>` only when
   rehearsing an upgrade from a published stable release older than the latest; omit
   `-f require_pin=true` only when rehearsing an unpinned pre-release branch) and require
   `native-host-upgrade (ubuntu-24.04)` and `release-candidate` to finish green. Then tag that
   exact landed release commit `v<version>` and push the tag to `origin`. Before uploading to
   production PyPI in step 8, require both the hosted `CI` workflow on `main` and the hosted
   `Release` tag workflow (including `native-host-upgrade (ubuntu-24.04)`) to complete green.
   Ordinary pull-request and push `CI` runs test a fresh host install and never run the
   release upgrade gate. On `workflow_dispatch` and `v*` tags alike, `Release` independently
   rebuilds the inputs, reruns conformance, rehearses the real Ubuntu 24.04 managed-host upgrade
   (`scripts/verify-release-upgrade`) from the previous published stable PyPI wheel and GitHub
   Release host bundle over populated spool history while concurrently polling `agc list` and
   `agcoord-broker inspect` (following the cross-line pre-drain sequence when `major.minor`
   changes and the within-line upgrade sequence otherwise, and requiring exact shipped-pin
   verification on `v*` tags), runs `./scripts/verify-release-candidate` (with
   `--tag v<version>` on tag pushes), and blocks `release-candidate` bundle assembly whenever
   `native-host-upgrade` fails.
8. Upload the exact wheel and sdist named in `release-manifest.json` from `dist/release` to
   production PyPI with Twine. Twine reads an owner-only `~/.pypirc` and a project-scoped token;
   never put credentials in the repository, command line, workflow, or long-lived environment.
   Read production PyPI JSON for the uploaded version, require exactly that wheel and sdist,
   compare their SHA-256 digests to `SHA256SUMS`, and install `agcoord==<version>` from the
   production simple index into one more clean environment; never substitute TestPyPI evidence.
9. Immediately create the matching GitHub Release `v<version>` and attach every file from the
   verified `dist/release` bundle. The wheel and sdist must be byte-identical to the exact files
   accepted by production PyPI. Never leave either release channel without the other.
10. Upgrade or install the host bundle on the supported Ubuntu configuration. Within one release
   line, install the matching non-editable `agcoord==<version>` client from production PyPI
   first, then run `agc host upgrade --download` (or `agc host install --download` on a fresh
   host; pass the verified local bundle path when the host has no GitHub access) as described in
   the [native host runbook](native_host.md). For a new release line, first run `agc drain` (or
   `agc drain --cancel-queued`) with the client installed now until it reports `drained`, then
   install the new client, then run `agc host upgrade --download`, which continues from that
   drain; see [Upgrading across release lines](native_host.md#upgrading-across-release-lines).
   For an existing spool with a functioning outgoing owner,
   retain the exact durable drain receipt, require activation to match its ID, and resume only
   after owner-locked maintenance completes. If the outgoing owner is dead or cannot start, use
   `agc host recover --download` (the
   [guarded managed recovery path](native_host.md#guarded-recovery-when-the-outgoing-broker-cannot-drain))
   with the exact pinned replacement. Retain its recovery ID and proof receipt; ordinary work
   stays blocked until verified completion, and normal drain/resume cannot clear that guard.
   If recovery inherited a normal drain, completion restores its original ID and metadata;
   accepted work finishes under that drain while new submissions remain blocked. Retain both
   receipts and resume the exact original drain only after its intended maintenance succeeds.
   Keep `kernel.apparmor_restrict_unprivileged_userns=1`, start the ordinary unprivileged managed
   service, and retain the shipped `cpu=1` receipt proving its AppArmor transition, cgroup
   namespace root, exact CPU control, and durable applied/peak evidence. A spool left below
   protocol 5 by a pre-0.6.0 release is migrated through AGCoord 0.5.2 per the
   [pre-native spool guide](native_migration.md).

The release workflow contains no package-index credentials, upload step, service activation, or
implicit spool migration. It fails closed on a dirty/mistagged source, missing conformance,
artifact or identity mismatch, failed clean install, or incomplete
checksum set. Release automation owns only temporary state and never opens the user's default
spool.
