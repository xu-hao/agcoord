# Native broker host deployment

This runbook is the canonical installation and operations contract for AGCoord's native broker
host package. It applies to x86_64 Ubuntu hosts with AppArmor ABI 4, unified cgroup v2 mounted
read-write with `nsdelegate`, `kernel.apparmor_restrict_unprivileged_userns=1`, and systemd 254
or newer. The broker is an ordinary unprivileged user service; no root daemon is installed.

## Package boundary

The release produces `agcoord-native-host-x86_64-linux.tar.gz` and its SHA-256 sidecar, plus
`check-native-host-package`, `install-native-host`, and `test-native-host-enforcement` with
individual sidecars. The tar archive contains only these root-owned host files:

- `/usr/libexec/agcoord/agcoord-broker`, `/usr/libexec/agcoord/agcoord-image`, and their SHA-256
  sidecars (and `/usr/libexec/agcoord/nested-bwrap/usr/bin/bwrap` bundled for optional opt-in
  activation alongside `/usr/libexec/agcoord/agcoord-image-bwrap`);
- `/usr/lib/systemd/user/agcoord-broker.service`;
- `/etc/apparmor.d/usr.libexec.agcoord.agcoord-broker`, plus the staged opt-in AppArmor snippet
  `/usr/share/agcoord/apparmor/usr.libexec.agcoord.agcoord-broker.local-image-bwrap` (copied into
  `/etc/apparmor.d/` only when opted in);
- the exact native identity and file-digest manifest, AGCoord license, reviewed Rust dependency
  inventory, and separate Bubblewrap third-party license/provenance notice (`BWRAP_LICENSE`,
  `bwrap.provenance.json`) under `/usr/share/doc/agcoord/`.

The builder normalizes its creation umask to `022`, so archive directory modes and bytes do not
depend on the invoking shell. The checker rejects a changed package checksum, unexpected path,
symlink, non-root archive owner, unsafe mode, changed embedded file, mismatched identity, or
invalid AppArmor policy. It preserves the archived permissions in its test-owned extraction, so
it validates the artifact's modes independently of the caller's umask, including the broker's
restrictive admitted worker umask. When `apparmor_parser` is available on `PATH` or in
`/usr/sbin` or `/sbin`, the checker validates the profile names and enforce modes and compiles
a non-empty binary without loading it into the kernel; this catches execute-rule conflicts that
names and debug output alone do not detect. The installer rechecks the package before staging
and rechecks the installed binary's digest and identity after activation. A production activation also
requires a release musl identity and installs every live file as root-owned.

The Python wheel intentionally contains no broker executable. “One executable” describes the
statically linked Rust runtime, not a one-file installation: configuration, durable state,
systemd supervision, AppArmor policy, checksums, provenance, and the Python clients remain
external and independently auditable. The exact boundary is defined in the [native broker contract](native_broker.md).

## Configuration

The managed service owns only the default `%S/agcoord` state directory and stays alive until
systemd stops it. It reads capacities and bindings from that directory's `config.json`; command
line capacity and idle-timeout overrides are refused. Replace `1000` below with `id -u` and set
the capacities and bindings appropriate for the host:

```json
{
  "capacities": {"jobs": 4, "cpu": 4},
  "bindings": {
    "cpu": {
      "kind": "cpu",
      "unit": "logical-cpu",
      "mode": "required",
      "backend": "cgroup-v2"
    }
  },
  "cgroup_root": "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app.slice/agcoord-broker.service",
  "native_broker": {
    "path": "/usr/libexec/agcoord/agcoord-broker",
    "allow_development": false,
    "managed_service": true
  }
}
```

Create the state directory as the broker user with mode `0700` and `config.json` with mode
`0600`. Do not set `AGCOORD_STATE_DIR` for a managed service. `Delegate=yes`, the explicit
`app.slice`, and `DelegateSubgroup=supervisor` make the configured service root deterministic
and keep the broker process out of the inner node where it enables controllers.

On a fresh `agc host install`, an absent configuration is derived from the host: `cpu` and `jobs`
both take the invoking process's available CPU-affinity count, `memory` takes `MemTotal` minus a
reserve of the larger of 4 GiB or an eighth of RAM, and each of those kinds receives the required
cgroup-v2 binding shown above only when its controller is delegated to the service's slice. A
kind whose controller is missing keeps its capacity and stays admission-only, so the derived
configuration is never one the broker refuses at startup. Run `agc host config` first to see
exactly what this host would be given, and `agc host config --write` to install it before the
first `agc host install`. The scheduler greedily packs each job's complete declared resource
vector against those totals; it does not divide the machine into a fixed number of equal CPU
partitions. `jobs` remains a ceiling for submissions that omit other claims. To add RAM-disk,
persistent-disk, I/O, or project-defined capacities, or to choose your own memory reserve or a
tmpfs scratch policy, write the owner-only configuration before first install, with
`agc host config --tmpfs SIZE --write` or by hand; the command validates and preserves an
existing safe configuration instead of overwriting it.

On every managed start, the broker fails before acquiring the spool unless all of these match:

- the running executable is the fixed, root-owned, non-writable release file and its installed
  checksum and musl build identity agree;
- configuration selects that file, release trust, and managed-service mode;
- the fixed executable has attached the enforced `agcoord-broker` AppArmor domain while Ubuntu's global
  unprivileged-user-namespace restriction remains enabled;
- its unique unified cgroup is the `supervisor` subgroup of the configured service root, both
  directories are owned safely, the mount is read-write with `nsdelegate`, and CPU, memory, and
  PID controllers are delegated.

The cgroup backend then performs its destructive probe, including user-, cgroup-, and mount-
namespace creation and controller-file protection. An unavailable required binding refuses the
run before user code; it is never silently treated as admission-only.
The capability probe first mounts the namespace-rooted cgroup2 view directly. Linux may report
`EBUSY` when that view collides with the inherited cgroup2 mountpoint; in that case the broker bind
mounts only its already-attached leaf over the inherited view. `CLONE_NEWCGROUP` and `nsdelegate`
still protect the namespace root, and the probe verifies both properties before admitting work.
Other refusals distinguish `namespace-propagation-mount-failed`,
`namespace-cgroup2-mount-failed-errno-N`, and `namespace-cgroup2-bind-failed-errno-N`, where `N` is
the retained Linux error number. A later worker-side refusal is normalized to the stable
`namespace-mount-failed` setup code. Inspect the kernel journal alongside that receipt to
distinguish a kernel namespace refusal from an AppArmor denial. Controller metrics accept the
kernel's dotted field names, including Linux 6.17's `core_sched.force_idle_usec` CPU statistic.

### Updating configuration and overflow pools on a live host

A live broker freezes `capacities`, `bindings`, `capabilities`, and `overflow_pools` when it
acquires the spool. Edits to that spool's `config.json` take effect when a new broker starts.

`agc host config` synthesizes only local host `capacities`, `bindings`, `cgroup_root`, and
`native_broker` for initial setup. It refuses to replace an existing `config.json` without
`--force`, and running `agc host config --write --force` overwrites the file with local-only
settings rather than merging—discarding any configured `overflow_pools`, `capabilities`, or custom
capacities and timeouts. Conversely, `agc host upgrade` validates and preserves `config.json`
(including `overflow_pools`) in place without regenerating it. Day-2 changes—such as adding a pool
or updating a pool's capacities, `max_claim`, `budget`, or `"privileged": true`—therefore modify
the existing owner-only `config.json` in place across a maintenance drain.

When wiring a [Google Cloud overflow project](overflow_gcp.md#gcp-project-for-overflow-executors)
managed from an operator root such as `~/.config/agcoord/gcp-overflow`, map the module outputs from
`terraform -chdir="$HOME/.config/agcoord/gcp-overflow" output -json overflow` and raw integer resource
units into an [overflow pool](coordinator.md#overflow-pools) entry:

- `project_id` → `--project`, `region` → `--region`, `registry` → `--registry`, and
  `runner_service_account` → `--service-account` in the pool's `executor` argv;
- `capacities` and optional `max_claim` use raw positive integers (`jobs`, logical `cpu`, `memory`
  and `tmpfs` in exact bytes, and `tmpfs_inodes` in inodes). Every resource a placed job claims must
  appear in the pool's `capacities`, and each `max_claim` entry must be no larger than the pool's
  capacity for that resource. For Batch VMs, keep `cpu` within the project's granted Compute Engine
  CPU quota (`granted_cpu_quota` when requested through the module). Cloud Run jobs have their
  own regional quotas. See [GCP project for overflow executors](overflow_gcp.md#gcp-project-for-overflow-executors).
- `"privileged": true` marks the pool's containers as privileged (supported by `agc overflow-ssh`
  and `agc overflow-gcp-batch`, refused by `agc overflow-gcp-run`) and automatically implies both
  `"userns"` and `"bwrap"` capabilities without listing either manually in `capabilities`;
- optional `budget` sets `cpu_hours_per_day` and `rollover_utc` (`"HH:MM"` in UTC, default
  `"00:00"`).

For example, in a private operator directory, prepare one Batch entry from the Terraform
outputs. Adjust the capacities, per-job limits, and budget to the project's grants.

```bash
(
  set -euo pipefail
  umask 077
  tf_json=$(terraform -chdir="$HOME/.config/agcoord/gcp-overflow" output -json overflow)
  jq -n --argjson tf "$tf_json" '{
    name: "gcp-batch",
    capacities: {
      jobs: 4, cpu: 64, memory: 274877906944,
      tmpfs: 34359738368, tmpfs_inodes: 4194304
    },
    max_claim: {cpu: 32, memory: 137438953472},
    executor: [
      "agc", "overflow-gcp-batch",
      "--project", $tf.project_id, "--region", $tf.region,
      "--registry", $tf.registry, "--service-account", $tf.runner_service_account
    ],
    wait_threshold: 300,
    max_runtime: 3600,
    privileged: true,
    budget: {cpu_hours_per_day: 100, rollover_utc: "00:00"}
  }' >pool.json
)
```

With `pool.json` ready, run the [pool update commands](overflow_ssh.md#managed-host-configuration)
from that directory. The same commands apply to SSH, Batch, and Cloud Run entries.

1. **Drain the selected spool.** The drain guard closes new submissions and waits for
   queued and running work to finish. At `state: "drained"` and `live: 0`, the outgoing
   broker releases `broker.lock`. The managed service stays stopped (`Restart=on-failure`).
   Waiting for a long queue can take hours. With `cancel_queued=1` set, the commands drain
   with [`agc drain --cancel-queued`](coordinator.md#durable-maintenance-drain) instead:
   running work still finishes, and every row still queued ends `cancelled` with exit
   status `130` and the drain's reason appended to its log, to be submitted again after the
   update. The commands print each cancelled run ID.
2. **Back up and atomically replace the configuration.** Keep the printed spool, drain ID,
   and backup path. The mode-`0600` replacement preserves the order of existing pools and
   replaces a pool of the same name in place. The broker tries pools from first to last, so
   decide where a new pool belongs: it is appended unless `pool_index` is set, where
   `pool_index=0` inserts it first and `pool_index=1` after the first existing pool. A
   machine that costs nothing to use usually goes before pools that bill for use.
3. **Verify the pool while drained.** With no live owner, `agc --json list` reads the
   edited configuration through the native snapshot and checks the pool schema. The
   update commands also check the drain ID and the requested pool settings.
4. **Resume that drain and verify the new broker.** A drained spool refuses startup
   with `broker-drained`. Resume requires the exact ID and a released lock
   (`broker-resume-owner-live`). The commands then restart the managed user service
   and poll its live snapshot for the same pool for up to 60 seconds, because a
   restarted broker takes some seconds to publish one. A check made once, straight
   after the restart, can fail although the update succeeded.

If the edit or drained snapshot fails, the drain guard remains in place. If the final
poll gives up, the configuration is replaced and the drain resumed; restore only after
confirming that the broker failed to start. For a startup
failure, inspect `journalctl --user -u agcoord-broker.service` and `broker.log` in the
printed spool. If a broker already owns the spool again, drain it before restoring the
backup and use the new drain ID.

To restore, set `state_dir` and `backup` to the printed absolute paths. Set `drain_id`
to the active drain's ID. If startup failed after resume and the spool is open with
no owner, set `drain_id` to an empty string. Run the restore in Bash.

```bash
(
  set -euo pipefail
  umask 077
  config=${state_dir:?set the printed spool path}/config.json
  : "${drain_id?set the active drain ID or an empty string for an open spool}"
  restored=$(mktemp "$config.XXXXXX")
  trap 'rm -f "$restored"' EXIT
  cp "${backup:?set the printed backup path}" "$restored"
  managed=$(jq -r '.native_broker.managed_service // false' "$restored")
  mv "$restored" "$config"
  if [[ -n $drain_id ]]; then
    agc --state-dir "$state_dir" --json list | jq -es --arg id "$drain_id" '
      length == 1 and (.[0] | .broker_pid == null and .maintenance.state == "drained"
                           and .maintenance.drain_id == $id)'
    agc --state-dir "$state_dir" resume "$drain_id"
  fi
  if [[ $managed == true ]]; then
    systemctl --user restart agcoord-broker.service
  fi
  deadline=$((SECONDS + 60))
  until agc --state-dir "$state_dir" --json list 2>/dev/null | jq -es '
    length == 1 and (.[0] | .broker_pid != null and .maintenance == null)' >/dev/null; do
    if ((SECONDS >= deadline)); then
      printf 'The restored broker did not publish a snapshot within 60 seconds\n' >&2
      exit 1
    fi
    sleep 1
  done
  printf 'The broker serves the restored configuration\n'
)
```

## First install

Install the exact matching Python client with **one** installer and stick to it for future
upgrades (`pipx install` / `pipx upgrade`, `uv tool install` / `uv tool upgrade`, or
`python -m pip install` / `python -m pip install --upgrade` inside one virtual environment —
never mix `pip install -U agcoord` after `pipx` or `uv tool`). Confirm which `agc` binary is
first on `PATH`, then let the client fetch its own bundle:

```bash
pipx install agcoord                     # or: uv tool install agcoord
                                         # or in one virtualenv: python -m pip install agcoord
agc --version && command -v agc
agc host install --download
```

Pass `--enable-local-image-bwrap` alongside `--download` (or a bundle path) when `--local-image`
jobs on this managed host should satisfy `--require-capability bwrap` with AGCoord's bundled
static `/usr/bin/bwrap` layer; without it, nested `bwrap` stays disabled inside `--local-image`
while writable memory-accounted overlays still work. (`--enable-local-image-bwrap` requires the
managed host installer and is refused with `--user`.)

`--download` resolves the eight release files for the installed client's exact version through
the optional GitHub adapter, caches them in an owner-only
`${XDG_CACHE_HOME:-~/.cache}/agcoord/native-host/v<version>` directory, and installs from that
directory, creating each directory and asset owner-only regardless of the invoking umask.
A complete, intact cache is reused rather than refetched, with its modes normalized first. The coordinator core never
learns where a bundle came from; see [the pin contract](#the-native-host-pin) for what makes a
downloaded bundle trustworthy, and [downloaded bundles](#downloaded-bundles) for the adapter's
transport rules.

A host without network access, or an operator mirroring releases deliberately, downloads the
package, all four `.sha256` sidecars, and the three helpers into one owner-only directory and
passes that path instead:

```bash
# Install the matching client version with your chosen installer, then confirm:
agc --version && command -v agc
chmod 0700 /path/to/native-host-bundle
agc host install /path/to/native-host-bundle/agcoord-native-host-x86_64-linux.tar.gz
```

The two forms are mutually exclusive: passing both a path and `--download`, or neither, is a
refusal rather than a guess.

The command prints the running client's version and resolved path on its first output line so an
unexpected `agc` on `PATH` is immediately visible. It refuses an ambient `AGCOORD_STATE_DIR`,
any nondefault spool, an admitted AGCoord job, an existing queue, a mismatched client/package
version, or an unsafe or incomplete bundle before activation. It verifies every sidecar, restores the helpers' executable modes, runs the
package checker, creates or validates the owner-only state and configuration, stages and
activates the package, reloads and enables the user service, checks its exact installed identity,
waits for the started broker to own the spool, and submits the shipped one-CPU enforcement
proof. `agc host install`, `agc host upgrade`, and `agc host recover` may be run from any working
directory; when invoked outside a Git repository, the enforcement proof runs in a disposable
temporary repository (`agcoord-native-host-proof`) that is removed once the proof finishes. An
existing safe configuration without a
queue is preserved. Use `agc host upgrade`, not install, when a queue already exists.
Installation uses the same [startup ownership wait](#startup-ownership-wait) as upgrade
and recovery, including the longer bound while the expected broker is starting.
If activation succeeds but service verification or the enforcement proof fails, the command
disables and stops the unproved fresh service before reporting recovery instructions.

### The native host pin

Every client ships `native_host_pin.json`, which records the SHA-256 digest of the broker
executable that client release was built against. `scripts/build-native-broker` is byte-for-byte
reproducible from the source tree — `scripts/check-native-reproducible` builds it twice, compares
the results, and prints the digest — and `scripts/build-native-host-package` installs that exact
binary into the archive, so the digest is a property of the release commit rather than of any
particular build machine.

Before staging, `agc host` digests the broker the package actually carries and compares it to the
pin. A mismatch is `native-host-pin-mismatch` and stops the operation before the privileged
staging step.

The same pin lets a client trust a broker it did not install as root: a current-user-owned
executable whose digest equals the pin is selected without `allow_development`, which is how
[the user install](#a-user-owned-broker-without-root) works.

The pin is what makes a download meaningful. A package's embedded manifest and the `.sha256`
sidecars beside it travel with the files they describe, so a source serving a substituted bundle
can serve matching sidecars and a matching manifest just as easily. Only the pin reaches the host
through a different channel — the Python distribution — so only the pin can establish that a
bundle is the artifact its client was released against.

A development checkout, or a client whose pin names another version, carries no enforceable
expectation. Such a client still installs a bundle passed by path, exactly as before, but refuses
`--download` with `native-host-unpinned-client` rather than fetching bytes it cannot check. Tagged
release builds (`--tag`) and local release checks (`--require-pin`) enforce that the pin matches
the released broker before publishing, while ordinary untagged CI checks between releases report the
comparison informationally without failing on post-release broker changes.

`--broker-sha256 <digest>` supplies the expected digest for one operation, which is how a
maintainer running a development client exercises the download path against a host bundle they
built themselves:

```bash
agc host install --download --broker-sha256 "$(sha256sum \
  dist/native/agcoord-broker-x86_64-unknown-linux-musl | awk '{print $1}')"
```

It applies to a bundle path too, so an operator can demand the comparison an unpinned client
would otherwise skip. It only ever adds an expectation. A supplied digest that disagrees with a
shipped pin is `native-host-pin-conflict`, and one that is not 64 lowercase hexadecimal digits is
`native-host-digest-invalid`; both refuse before any download begins.

### Downloaded bundles

The download adapter is deliberately narrow. It fetches only the eight published assets for one
tag, requires an `https` source (loopback `http` is permitted so tests can serve a release without
a certificate), refuses a redirect target it cannot digest, and verifies each file against its
published sidecar before the bundle is used at all — that catches a corrupt transfer, while the
pin catches a substituted one. A failed or interrupted fetch leaves no partial bundle behind: the
download assembles a `.partial` directory and replaces the cache only once every file verifies.

`AGCOORD_HOST_RELEASE_REPOSITORY` and `AGCOORD_HOST_RELEASE_BASE_URL` redirect the adapter at a
mirror or a test origin. Neither relaxes the pin.

### Manual activation and recovery

The following low-level sequence exposes the boundaries used by the public command and remains
available for migration, rollback, and recovery. Verify the three helper sidecars, restore the
helpers' declared executable mode (ordinary HTTP and workflow-artifact downloads do not carry a
POSIX mode), then let the checker validate the package:

```bash
chmod 0755 check-native-host-package install-native-host test-native-host-enforcement
sha256sum --check check-native-host-package.sha256
sha256sum --check install-native-host.sha256
sha256sum --check test-native-host-enforcement.sha256
./check-native-host-package agcoord-native-host-x86_64-linux.tar.gz
sudo ./install-native-host stage agcoord-native-host-x86_64-linux.tar.gz
```

`stage` writes only `/var/lib/agcoord/native-host-pending/<package-sha256>` and an owner-only
selection marker. It is safe while jobs run and does not change a live file, policy, unit, or
service. Install the matching Python client before changing the host files. For an existing
spool, atomically close submissions and retain the exact durable drain receipt:

```bash
state=${XDG_STATE_HOME:-$HOME/.local/state}/agcoord
agc --json --state-dir "$state" drain --reason "native host activation" \
  >native-host-drain.json
drain_id=$(jq -er 'select(.state == "drained" and .live == 0) | .drain_id' \
  native-host-drain.json)
systemctl --user stop agcoord-broker.service
sudo ./install-native-host activate "$state" --drain-id "$drain_id"
systemctl --user daemon-reload
```

`drain` rejects every later submission at the database transaction boundary. By default accepted
work finishes normally. `--cancel-queued` cancels rows still queued in that same transaction
and lets running rows finish. The owner commits `drained` and yields its lock
when the live count reaches zero. Activation then takes that same lock, validates the complete
durable marker, independently confirms zero live rows, and requires `--drain-id` to match it
exactly. It installs and verifies the selected files without starting or restarting the service.
An unmarked, still-draining, mismatched-ID, live, or owned existing spool is refused.
The holder's stable JSON codes are `host-drain-required`, `host-drain-incomplete`,
`host-drain-live-work`, `host-drain-owner-live`, `host-drain-state-invalid`,
`host-drain-lock-invalid`, and `host-drain-protocol-mismatch`. The installer additionally exits
with status 2 before acquiring the lock when an existing spool has no syntactically valid
`--drain-id` or a fresh spool is given one; a holder receipt that does not match the exact ID is
an activation failure with status 1.

For a fresh owner-only state directory with no database, omit `--drain-id`. The native
maintenance holder creates `broker.lock` as that directory's owner with mode `0600` and keeps it
locked through final identity verification. A fresh spool rejects a drain ID. Existing locks
with a wrong owner, mode, type, or link count are refused rather than repaired by a root shell.

For a fresh state directory, activate without a token, reload, and start:

```bash
state=${XDG_STATE_HOME:-$HOME/.local/state}/agcoord
sudo ./install-native-host activate "$state"
systemctl --user daemon-reload
systemctl --user start agcoord-broker.service
agc list
```

For an existing spool, follow the explicit transition in the
[pre-native spool guide](native_migration.md); a spool left below protocol 5 by a pre-0.6.0
release is migrated through AGCoord 0.5.2 before this host runs, so the spool this host adopts is
already protocol 5. After activation and reload, keep the service stopped while completing the
remaining steps:

```bash
agc resume "$drain_id"
systemctl --user start agcoord-broker.service
agc list
```

Activation preserves the drain marker and never removes it.
Resume only after every owner-locked maintenance step has succeeded. If any step fails, leave
the service stopped and the marker in place; rerunning `drain` reports the same ID.

## A user-owned broker without root

`agc host install --user` is the unprivileged counterpart of the managed install. It fetches
this client's standalone release broker, `agcoord-broker-x86_64-unknown-linux-musl`, and its
`.sha256` sidecar through the same GitHub adapter and the same `AGCOORD_HOST_RELEASE_BASE_URL`
and `AGCOORD_HOST_RELEASE_REPOSITORY` overrides as `--download`, verifies the transfer against
the sidecar and the bytes against the digest pinned in the client, places the file at
`~/.local/libexec/agcoord/agcoord-broker` with mode `0755`, selects it once exactly as a later
client will, and writes an unmanaged `config.json` into the spool when none exists:

```json
{
  "capacities": {"cpu": 8, "jobs": 8},
  "native_broker": {
    "path": "/home/you/.local/libexec/agcoord/agcoord-broker",
    "allow_development": false,
    "managed_service": false
  }
}
```

The spool is the default state directory unless `AGCOORD_STATE_DIR` or `--state-dir` selects
another; the user install accepts any spool because an unmanaged broker does. A configuration
that already selects that path is left alone, so the command is idempotent and is the upgrade
path after upgrading the client with the same installer: a client accepts a user-owned broker only when the
file's digest equals its own pin, and refuses one from another release with the instruction to
rerun the command. A configuration that selects a different broker, or a managed service, is
refused as `native-host-user-config-conflict` rather than rewritten, and a spool whose broker
is live is refused as `native-host-user-live-broker` until `agc drain` lets it exit.
`--user` takes neither a bundle path nor `--download`, and `--broker-sha256` keeps its meaning
for a client without a pin.

What the user install does not provide is enforcement: every resource is admission accounting,
no systemd service or AppArmor profile exists, and the broker is not root-owned. Moving a
machine to the managed host later needs an empty default spool: drain the user spool, move
`~/.local/state/agcoord` aside, and run the [first install](#first-install).

## Enforced-host proof

Run the shipped probe as an ordinary coordinated job with exactly one CPU unit; do not invoke
it from a nested coordinator. It proves the admitted AppArmor transition, user-namespace
denial, cgroup namespace root, exact `cpu.max`, release owner identity, and the restricted
profile reached when admitted work invokes the broker. When `/usr/bin/bwrap` is installed it also
proves that Bubblewrap can build an unprivileged sandbox whose processes keep the
capability- and user-namespace-denied restriction. It also calls the installed Python
client's operation-specific callback by showing the exact admitted run while it is live; this
guards the complete `agc`-to-native path used by land reporting and pytest-xdist child leases.
The final assertion proves that the durable public receipt records the enforced allocation:

```bash
agc --json run --label "native host enforcement" --resource cpu=1 \
  -- ./test-native-host-enforcement >native-host-receipt.json
jq -e '
  .status == "passed"
  and .resource_receipt.requested.cpu == 1
  and .resource_receipt.applied.cpu == 1
  and .resource_receipt.peak.cpu >= 1
' native-host-receipt.json
```

The requested and applied values prove the exact configured CPU limit. The nonzero peak proves
that usage was measured; it is a conservative ceiling of sampled usage concurrency and may exceed
the quota when short parallel bursts are rounded upward.

The setup-only `agcoord-broker` profile attaches only to the fixed root-owned executable; it is
not selected by the user-editable systemd unit. The public binary has no internal-worker or
arbitrary setup-domain exec command. The broker's authenticated in-process worker makes a one-way
transition into `agcoord-admitted`, verifies it, clears capabilities, and sets `no_new_privs`
before release. The `agcoord-admitted` anchor is the domain the kernel records at `no_new_privs`,
so every later transition must retain it. The anchor never runs submitted code as itself: its
`/** px -> agcoord-admitted//&agcoord-job` exec rule means every program it runs transitions, at
`execve`, to the stack `agcoord-admitted//&agcoord-job`. Stacking a profile onto the retained
anchor is always permitted under `no_new_privs` (it only removes permission), and the transition
fails closed — the command cannot start — if `agcoord-job` is not loaded. `agcoord-job` is the
step that confines submitted code: the anchor alone permits user-namespace creation and
capabilities, but submitted code always runs as `agcoord-admitted//&agcoord-job`, and `agcoord-job`
— like the inner profile of every other stack — denies both. When admitted work invokes the fixed
broker, AppArmor substitutes `agcoord-broker-client` for `agcoord-job` on the anchor; this keeps
the anchor without requesting a replacement domain after `no_new_privs`.

Before the admitted transition, exact-head gate setup may execute the fixed `/usr/bin/git`
helper in `agcoord-gate-git`. This separate profile permits repository worktree metadata and
spool-cache writes, denies capabilities, namespaces, ptrace and explicit profile changes,
and retains that profile for the system Git binary and `/usr/lib/git-core/git` and its
`git-*` helpers. All other executables, including filters and descendants of those paths,
transition into the admitted restriction. The launcher disables Git hooks and fsmonitor and
clears inherited Git environment routing. Ordinary Git
invoked by admitted work stays under its admitted restriction. See
[gate-tree ownership](coordinator.md#coordinator-owned-gate-trees).

One exec is widened on purpose: when admitted work runs the fixed system Bubblewrap executable
`/usr/bin/bwrap`, AppArmor transitions it to `agcoord-admitted//&agcoord-bwrap`, which may create a
user namespace and use capabilities inside that namespace to assemble and pivot into an
unprivileged sandbox. This is a static rule in the packaged policy, not a per-job flag, operator
allowlist, or executable digest, so an ordinary distribution upgrade of Bubblewrap keeps working.
Everything `/usr/bin/bwrap` launches transitions to the stack of `agcoord-admitted`,
`agcoord-job`, and `agcoord-bwrap-child`, which denies capabilities and user-namespace creation and
stays confined across every further exec, so the sandbox builder cannot hand its namespace
permission to arbitrary code — the pattern of Ubuntu's `bwrap-userns-restrict` profile. AppArmor
renders a stacked label with its profiles in sorted order, so a sandboxed process reports
`agcoord-admitted//&agcoord-bwrap-child//&agcoord-job (enforce)`. Only the fixed `/usr/bin/bwrap`
path is widened: a program of that name reached through another mount namespace is named under a
distinct disconnected prefix and never matches the rule, and submitted code that is not
`/usr/bin/bwrap` still cannot create a user namespace at all. The `/usr/bin/bwrap` transition
preserves the job environment, including `TMPDIR` when the broker provisions managed scratch.
Bubblewrap can change the environment it passes to the sandbox.

The `agcoord-bwrap` profile permits executable file mappings only under `/usr`, `/lib`, `/lib32`,
and `/lib64`. To block mappings from job-controlled paths, the host must
ensure that admitted jobs have no write access anywhere in these trees, including `/usr/local`.
`LD_PRELOAD` and `LD_AUDIT` can still name system libraries that are mappable within the allowed
trees. Nine base profiles (`agcoord-broker`, `agcoord-admitted`, `agcoord-job`, `agcoord-bwrap`,
`agcoord-bwrap-child`, `agcoord-broker-client`, `agcoord-gate-git`, `agcoord-image`, and
`agcoord-image-job`) use explicit enforce mode and broad enumerated host permissions. Activation
fails closed unless all active profiles (nine by default, eleven when `--enable-local-image-bwrap`
adds `agcoord-image-bwrap` and `agcoord-image-bwrap-job`) are loaded in enforce mode. Ubuntu 24.04
implements `default_allow` as an unconfined profile, which cannot enforce these restrictions.

Ordinary `--local-image` jobs enter via `/usr/libexec/agcoord/agcoord-image` into
`agcoord-admitted//&agcoord-job//&agcoord-image-job`, which allows writable memory-accounted
`overlayfs` (`$HOME`, `/var`, `/etc`, etc. charged against `memory.max`, or opt-in read-only `/`
with writable `/var/tmp` and `$HOME` when `.agcoord/overflow.json` sets `"read_only_rootfs": true`)
while withholding both `userns` and any `/usr/bin/bwrap` transition. Only when the operator explicitly passes
`--enable-local-image-bwrap` on `agc host install` or `agc host upgrade` does the host install
root-owned `/usr/libexec/agcoord/agcoord-image-bwrap` and
`/usr/libexec/agcoord/nested-bwrap/usr/bin/bwrap` alongside the two opt-in profiles so jobs
requesting `--require-capability bwrap` can enter `agcoord-image-bwrap-job`, execute single-level
immutable `/usr/bin/bwrap` (`agcoord-admitted//&agcoord-bwrap` → `agcoord-bwrap-child`), and have
unlinking or renaming `/usr/bin/bwrap`, `/usr/bin`, or `/usr` fail with `EROFS`/`EBUSY` while
`unshare -U` remains denied at every level.

Only a host-managed broker (`agcoord-broker serve --host-managed`) probes or runs these
installed entrypoints, and it never falls back: without a working
`/usr/libexec/agcoord/agcoord-image` it refuses `--local-image` (`local-image-userns-unavailable`),
and without the opt-in `/usr/libexec/agcoord/agcoord-image-bwrap` it refuses
`--require-capability bwrap`. An
unmanaged broker ignores them whatever the host has installed: its `--local-image` jobs run in
`/usr/bin/bwrap` (or a development `agcoord-image` named by `AGCOORD_LOCAL_IMAGE_BIN`), it
accepts `--local-image` only when its own user-namespace probe passes, and it never offers nested
`bwrap` inside them.

Native `/usr/bin/bwrap` on the host itself remains optional: AGCoord neither requires nor installs
a distro package; without host `/usr/bin/bwrap`, native `agcoord-bwrap` rules stay inert (though
opted-in `--local-image` still serves AGCoord's isolated static binary inside image jobs).
Install distro `bubblewrap` (`sudo apt-get install bubblewrap`) only when native host jobs
themselves invoke `/usr/bin/bwrap`.
The enforced-host probe exercises native `/usr/bin/bwrap` widening when present and prints
`bubblewrap sandbox widening verified`; otherwise it prints that the widening was not exercised
and still proves the user-namespace denial. When a C compiler is also available, the probe checks
that a benign preload library runs under the ordinary job profile, that the Bubblewrap loader
reports a mapping failure for the same library, and that Bubblewrap still runs the sandbox command.

Within the admitted user namespace, `stat(2)` reports the host-root-owned installed binary with
the overflow UID because host root is intentionally absent from the one-entry identity map. The
Python client does not weaken its ordinary root-ownership policy or whitelist that UID. Only its
admitted callback selector accepts this view, and only after checking the fixed installed path,
managed release configuration, exact UID/GID maps, denied `setgroups`, and the native restricted
profile preflight. The selector exposes own-run status, authenticated child leases, and land
verification/phase/result reporting; it does not turn `agc` into a nested submission mechanism.

## Upgrade, recovery, and rollback

How a managed host upgrades depends on whether it crosses a release line. A client accepts only
a broker of its own release line, the same major and minor version, and the overflow executors a
broker starts run the installed client. A broker accepts executors of its own line, so within one
line the single `agc host upgrade` command drains and switches the broker after the client
changed, except for the legacy ownership transition described below. Across release lines the outgoing broker must drain before the client changes; see
[Upgrading across release lines](#upgrading-across-release-lines).

### Upgrading within a release line

When upgrading from a broker on **0.17.1 or earlier**, first drain with the client that is
installed now and wait for `drained`, before upgrading the Python client, even for a patch
release:

```bash
agc drain --reason "upgrading startup ownership"
```

This finishes accepted work while its matching client is still installed. The new client's
ordinary commands require startup-aware ownership inspection. Its host maintenance path can
reuse the completed outgoing drain during the broker upgrade.

For an upgrade within one release line, such as a patch release, upgrade the Python client with
the **same installer** you used to install it (`pipx upgrade agcoord`, `uv tool upgrade agcoord`,
or `python -m pip install --upgrade agcoord` inside the same virtual environment — never run
`pip install -U agcoord` after installing with `pipx` or `uv tool`, which leaves a second copy
of `agc` on `PATH`). Check `agc --version` and `command -v agc` before running the host upgrade:

```bash
pipx upgrade agcoord                     # or: uv tool upgrade agcoord
                                         # or in the same virtualenv: python -m pip install --upgrade agcoord
agc --version && command -v agc
agc host upgrade --download
```

`agc host upgrade` accepts the same two bundle sources as install, under the same pin contract:

```bash
chmod 0700 /path/to/native-host-bundle
agc host upgrade /path/to/native-host-bundle/agcoord-native-host-x86_64-linux.tar.gz
```

On its first output line, `agc host upgrade` prints the version and resolved path of the `agc`
client running it (`AGCoord: using agc <version> (<path>)`). Before staging or installing a drain
guard, it queries the active installed broker's identity and compares its version with the
running client's release:

- **Same release**: when the coordinator is open and the active service serves it, prints that the
  active broker is already at that release, installs no drain guard, does not drain, and exits
  `0`. When an earlier upgrade stopped before that point, it
  [finishes that upgrade](#finishing-an-interrupted-upgrade) instead. The exception is
  when `--enable-local-image-bwrap` or `--disable-local-image-bwrap` explicitly changes the host's
  current nested-`bwrap` opt-in state: the managed upgrade then runs to apply that toggle.
- **Older release**: refuses before draining (`native-host-upgrade-downgrade-refused`), naming
  both the active broker and client versions and pointing to
  [Normal restart and rollback](#normal-restart-and-rollback), unless `--allow-downgrade` is
  explicitly passed.
- **Newer release**: prints `AGCoord: upgrading <active> -> <client>` and proceeds with staging,
  draining, and activation.

Pass `--enable-local-image-bwrap` or `--disable-local-image-bwrap` to opt a managed host into or
out of nested static `/usr/bin/bwrap` inside `--local-image` jobs requesting capability `bwrap`;
omitting both preserves the host's current opt-in state across plain `agc host upgrade`.

When the two versions are on different release lines, it first requires the outgoing broker's
completed drain, as [Upgrading across release lines](#upgrading-across-release-lines) describes.

When the client is newer (or `--allow-downgrade` is explicitly passed for an older release), the
command verifies and stages the package while the current service remains available, drains
accepted work to zero through the installed outgoing broker's own identity, retains the exact ID,
refreshes `sudo` authorization, stops the service, activates only against that drain, reloads,
resumes the same ID, restarts, verifies the installed identity, waits for the restarted broker to
own the spool, and runs the enforced-host proof. It refuses to run from an admitted job or against
a nondefault, unsafe, fresh, or pre-protocol-5 spool, and it validates and preserves the existing
`config.json` (including `overflow_pools`) in place without regenerating it; see
[updating configuration and overflow pools on a live host](#updating-configuration-and-overflow-pools-on-a-live-host)
for day-2 configuration edits. A failure before activation leaves the live
host unchanged; a failure after stop reports the exact drain ID and leaves the service stopped
and coordinator drained unless the resume step had already succeeded. After either, fix the
reported cause and rerun the same command.

Within a release line, `agc host upgrade --cancel-queued` asks the outgoing broker to cancel
queued rows atomically with closing submissions. Running rows, including authoritative
publication, finish normally. The cancellation reason records the active and target versions,
and the JSON result's `drain` receipt reports the cancelled IDs and count. If the outgoing broker
predates this option, the upgrade refuses before service stop or activation. Rerun without
`--cancel-queued` to let accepted work finish under the normal drain.

### Finishing an interrupted upgrade

An upgrade can fail after it installed the new broker and before the host was running and proved,
which leaves the service stopped and the coordinator drained or open. Rerun the same
`agc host upgrade` command. When the installed broker's identity and the nested-`bwrap` opt-in
state already match, it reads the coordinator's maintenance state and the service before deciding
what is left:

| Coordinator | Service | Result |
| --- | --- | --- |
| Open | Active and serving | `unchanged`; nothing is done. |
| Open | Stopped, or active without serving | Starts the service and proves the host. |
| `drained`, nothing queued or running, no live owner | Any | Resumes that exact drain ID, starts the service, and proves the host. |
| `draining`, or `drained` while its broker is still exiting | Any | Refuses (`native-host-upgrade-drain-incomplete`); nothing is changed. |
| `recovering` | Any | Refuses (`host-recovery-required`); only `agc host recover` finishes a guarded recovery. |

Finishing uses no `sudo`: it reloads the user manager, resumes the drain if there is one, starts
the service, and runs the same identity check, ownership wait, and enforcement proof as a full
upgrade. The JSON result is `complete` with `finished_interrupted_activation: true`, and carries
`drain_id`, `drain`, and `resume` only when a drain was resumed. A repeated failure reports the
same `native-host-upgrade-incomplete` state, and the command can be rerun again.

It takes this path only when every installed file has the digest the package manifest records.
If the activation itself stopped partway through, or the installed broker is another build of the
same version, the command stages and activates the package again as a full upgrade, which uses
`sudo` and keeps a drain that is already held.

A completed drain is resumed whoever started it, as in any upgrade. If you drained the
coordinator for other maintenance, do not run `agc host upgrade` until that maintenance is done.
`--cancel-queued` has no effect when nothing is drained: work queued on an open coordinator runs
once the service starts. `unchanged` does not repeat the enforcement proof, so after an upgrade
that failed in the proof itself, check the host with the
[enforced-host proof](#enforced-host-proof) before relying on it.

### Startup ownership wait

A broker publishes its version, build, process identity, and `phase=starting` as soon as it
acquires `broker.lock`, before it creates, migrates, or reconciles the spool. The lock file's
inode stays fixed; the complete `broker.owner` record is written to a private sibling file,
synced, and atomically renamed into place. Readers see the previous complete record or the
new complete record, never a truncated or partial publication. It publishes
`phase=serving` when its client socket is ready. Host maintenance holders publish their own
maintenance identity when they take the lock, so guarded snapshots show no serving broker.
Startup backfills commit all their rows in one transaction; a failed placement-scope backfill leaves the recorded scopes unchanged.

While the selected executable is still starting, client commands retry for their connection
bound and then report `native broker <version> (<build>) is starting; phase=starting; retry
shortly`. This message describes the new broker, even when the previous owner was another
release. A version or build mismatch is reported only against a live owner with that different
identity. Clients do not treat a dead previous owner's lock record as the current identity:
read-only ownership probes share `broker.lock` with `LOCK_SH | LOCK_NB` and retry the bounded
250-millisecond handoff window before a new holder's atomic `broker.owner` rename or an exiting
holder's lock release, while Python read commands (`agc list`, `agc show`, `agc log`) re-run
preflight inspection within their connection bound if an owner replacement begins mid-read.

Ordinary `inspect` refuses a starting broker with `broker-starting`, including for a released
0.17.1 client, so that client cannot mistake startup for readiness or submit the host proof
early. A client that understands startup explicitly requests the starting identity, then
checks its version and build before retrying. Current records require both the process start
token and phase; a reused PID cannot make an old record current.

The new client's ordinary commands refuse a running 0.17.1 broker that lacks this inspection
capability (`broker-owner-record-unsupported`). The host maintenance path alone retains the
outgoing broker's inspection format so it can drain that broker during upgrade. It first
requests current startup inspection and falls back only when the outgoing executable
explicitly rejects that option. Drain with the outgoing client before replacing it when crossing
release lines or moving from 0.17.1 or earlier, including a patch upgrade. The new client's
`host upgrade` reuses that completed drain before replacing the broker. Ordinary commands
become available when the new broker serves.

`agc host upgrade`, `agc host install`, and `agc host recover` poll until the expected broker
serves before submitting the enforcement proof. With no expected owner they wait up to 30
seconds. Once they observe the expected identity in `starting`, they allow up to 600 seconds
(10 minutes), measured from the beginning of the ownership wait, including time already spent
waiting for an owner. This deadline never resets at each poll. A confirmed executable mismatch
fails immediately. Every probe receives only the remaining deadline budget, including identity
selection and socket or subprocess transport; readiness arriving at or after the deadline is
refused. If the bound expires, the incident names the operation, elapsed bound, and
last observed phase (for example, `phase=starting`); preserve it and inspect the broker's
startup log before retrying.

### Upgrading across release lines

A new minor version (or a new major version) is a new release line. When the active broker and
the new client are on different lines, upgrade in this order:

1. With the client that is installed now, drain the broker and wait until the drain reports
   `drained`:

   ```bash
   agc drain --reason "moving to the next release line"
   # Or cancel the queued rows and let only running work finish:
   agc drain --cancel-queued --reason "moving to the next release line"
   ```

   Without `--cancel-queued`, accepted work finishes first. With it, queued rows end
   `cancelled` and only running work finishes.
2. Upgrade the client with the installer it came from, and check it:

   ```bash
   pipx upgrade agcoord                     # or: uv tool upgrade agcoord
                                            # or in the same virtualenv: python -m pip install --upgrade agcoord
   agc --version && command -v agc
   ```
3. Switch the broker with `agc host upgrade --download` (or a bundle path). It continues from
   the completed drain under the same drain ID: it stages the package, waits for the drained
   broker to exit if it has not yet, then stops the service, activates against that drain,
   resumes it, restarts, and proves the host as within a line.

After a completed drain nothing runs or starts, so no overflow executor of the new client meets
the outgoing broker, and the broker then moves to the client's line. Upgrading the client first
instead breaks the work the outgoing broker still has: each placed job's executor runs the new
client, whose reports a broker of the other line does not accept, so the job fails on every
pool it is placed on.

Across release lines `agc host upgrade` refuses before staging, draining, or changing anything
unless the outgoing broker's drain is complete (`native-host-upgrade-drain-required`), and the
refusal names the three steps and what it found: an open broker, or one still draining with
queued or running jobs. `agc host upgrade --cancel-queued` is refused across release lines
(`native-host-upgrade-cancel-queued-release-line`): by the third step nothing is queued, so
cancel queued work with `agc drain --cancel-queued` in the first. If the client has already
changed, install the outgoing line's client again with the same installer (for example
`pipx install --force agcoord==<active version>`) to run the first step. A rollback across
release lines with `--allow-downgrade` follows the same three steps.

### Manual upgrade

For manual upgrade or recovery where the outgoing broker can drain, run `stage` while the
current service remains available. Inspect the staged package digest, run `agc drain`, retain
its exact ID, and stop the user service after the receipt says `drained`. Run
`activate --drain-id ID`, `daemon-reload`, any required `migrate`,
exact-ID `resume`, and `start` in that order. Across release lines, change the client only after
the drain reports `drained`. An explicitly chosen cancellation policy may shorten
the drain, but cancellation never replaces its durable submission guard. Never replace the live
binary and ask systemd to restart while work remains. After start, inspect `systemctl --user
status agcoord-broker.service`, `agc list`, and rerun the enforced-host proof.

### Guarded recovery when the outgoing broker cannot drain

The normal drain flow depends on a functioning outgoing broker. It cannot produce a completed
drain when that broker is dead or cannot start. Use the separate managed recovery operation
with the exact matching client and a pinned replacement:

```bash
agc host recover /path/to/native-host-bundle/agcoord-native-host-x86_64-linux.tar.gz
# Or fetch the matching release bundle:
agc host recover --download
```

Recovery always requires a broker pin, including a bundle supplied by path. Starting a new
recovery refuses a live owner, live or ambiguous recorded workers, unavailable identity
evidence, and an invalid package. It never substitutes a forced activation or deletion of the
spool. Normal `agc host upgrade` and its drain flow remain unchanged.

An existing normal drain is maintenance intent, not permission to reopen submissions. Recovery
preserves its original drain ID, state, reason, and start time as durable audit
metadata within the shared protocol-5 recovery contract. Its submission guards remain continuous
while the recovery guard temporarily blocks ordinary accepted-job admission for host verification. Malformed original maintenance metadata
refuses recovery; neither a retry nor repair may replace its identity or reset proof attempts.

The command stages the verified replacement and stops the failed service. The staged native
holder takes the exclusive owner/maintenance lock, proves every recorded worker identity and
process group is gone (treating `/proc` entries that vanish during inspection or have already
detached their kernel signal and process-group state during exit teardown as gone, while still
refusing unreadable or live entries), and establishes a durable `recovery-` ID followed by 12
hexadecimal digits. It holds the
lock through activation and installed-identity verification. The restarted replacement
settles dead running rows as `interrupted`, without an execution verdict. Queued job IDs and
their work, terminal history, and the spool remain intact; recovery never reruns an interrupted
or terminal command.

The durable guard blocks new submissions and ordinary queued-job admission through activation
and restart. Recovery admits only the exact bound enforcement helper, with `cpu=1` and
`jobs=1`, while ordinary work stays blocked. Completion requires that proof to pass with exit
status zero, a receipt with requested and applied CPU both 1 and observed peak CPU at least 1,
the unchanged helper digest, and no running rows. Only successful completion ends the
verification-only guard. If no normal drain existed, completion returns the spool to `open`.
If recovery inherited a normal drain, completion atomically restores that original drain and
its submission guards. Accepted queued jobs then finish through their normal state machines;
proven-dead running rows remain interrupted. The owner reaches `drained` and yields when no
accepted work remains. New submissions stay blocked until explicit `agc resume` with the exact
original drain ID after the intended maintenance succeeds. Host proof never performs that
resume. A process exit, service restart, normal `agc drain`, or `agc resume` cannot clear an
active recovery guard.

If the verified replacement is already running under the same active recovery guard, rerunning
`agc host recover` continues that guard instead of stopping or reactivating the service. The
replacement identity and helper path and digest must match exactly. An ordinary live owner or
a mismatched guard still refuses. Continuation reuses a queued, running, or passed proof while
that recovery is verifying; it does not submit a duplicate or spend another proof attempt.

The native hold, status, proof, completion, and park operations retain the exact recovery ID,
replacement identity, helper path and digest, proof job ID, attempt count, phase, incident,
and any original drain metadata. The completed recovery audit retains that original drain.
Each host command phase and enforcement proof is bounded to 120 seconds. The
[startup ownership wait](#startup-ownership-wait) allows 30 seconds without an expected owner
or up to 600 seconds while the expected broker is starting; dead-row settlement remains
bounded to 30 seconds. At most three proof attempts are allowed
across retries. Retrying must use the same exact verified replacement package and helper path;
it continues the same recovery identity and never resets the attempt budget. Exhausted proof
attempts require operator repair, with no reset bypass.

Before completion, a failed or interrupted operation parks safely with the guard intact and
nonsecret evidence of the failed phase. If the service was touched, failure stops it or
explicitly reports that the stop is unconfirmed; an earlier staging failure leaves it unchanged.
The command does not silently resume work or claim an unproved host is ready. Preserve the
recovery ID and address the reported incident before retrying the same package.

Completion retries up to three times with the exact recovery ID. If completion committed but
its reply was lost, the native operation validates the retained completed identity and passed
CPU proof, then returns the same completion receipt without another proof or recovery
operation. The completion receipt carries `state`, `recovery_id`, `proof_run_id`, and `drain_id`.
Without an inherited drain, its state is `open` and `drain_id` is null. With an inherited drain,
it retains that original ID and reports `draining` if accepted work remains, or `drained` if
none remains. Completion retries return that recorded result and never implicitly resume it.
The public host result reports service `verified` for a retained drain, since the broker may
finish the accepted work and yield before the command returns; `active` applies to recovery
that opens the spool.
If completion still cannot be confirmed, inspect the durable recovery and original drain
receipts. Do not assume submissions reopened or that the verification-only guard remains.

A stranded drain has an original marker plus accepted queued or running rows, while the
outgoing broker is dead or cannot start. Repeating the normal drain returns the same marker
but cannot make those rows progress. Earlier recovery refused this state with `normal
maintenance is active; recovery cannot replace its identity`. Use the verified recovery path
above; retain both IDs and the original maintenance metadata. Raw database edits, premature
resume, or cancelling accepted work are not repair workarounds.

### Normal restart and rollback

`Restart=on-failure` recovers an unexpected broker exit without an idle shutdown. The durable
spool remains the authority: the replacement adopts only identity-verified live workers and
never reruns their command. A deliberate `systemctl stop` does not restart.

`systemctl --user stop` and `restart` are graceful: the broker stops admitting, lets running jobs
finish, and exits, so the command returns when the last running job ends or `stop_grace` (600
seconds unless configured) elapses and the broker interrupts the rest as `broker-stopped`. Queued
jobs wait for the restarted owner. The unit's `TimeoutStopSec=infinity` keeps systemd from
killing work during that wait. A job placed in an overflow pool is interrupted the same way: its
executor hands the deletion of its remote job, and of the job's image, to a detached cleanup
process in the broker's cgroup. The unit's `KillMode=mixed` makes systemd kill every process left
in the unit as soon as the broker exits, so before it exits the broker waits up to 60 seconds
more for the processes still in its cgroup, and logs each one's command, since each may be such a
cleanup. One still running after those 60 seconds is named in the journal on an
`AGCoord: incident:` line, and systemd kills it with the unit; a remote job it was deleting then
runs until its provider's own limit ends it. No such line is written when the broker crashes or
is killed with `SIGKILL`, or when a shorter stop timeout ends the unit first: a finite
`TimeoutStopSec` in a drop-in, or a reboot or logout, where the user manager's own stop timeout
applies (as short as 5 seconds on some distributions). After any of these, look for remote jobs
left running as the [stop budget](coordinator.md#stop-budget) describes. The unit also sets
`OOMScoreAdjust=100` (the user-manager floor for unprivileged user services), while the broker
raises each job worker's `/proc/self/oom_score_adj`
to at least `200` before `exec`, so under host-wide memory pressure the kernel kills a job or an
external memory-heavy process before the broker. When the kernel's global OOM killer ends a job
without the job's own cgroup `memory.max` triggering (`memory.events` records `oom_kill` with
`oom` at zero), the broker finishes the job as `interrupted` with `failure_reason=host-oom` rather
than `failed` / `memory-oom`. To interrupt running jobs at once, send the broker alone a second
stop signal with `systemctl --user kill --kill-whom=main --signal=SIGTERM agcoord-broker.service`;
a plain `systemctl kill` signals every process in the unit, including the jobs, and bypasses
the broker's record of why they ended. If staging is
interrupted, no live file changed; repeat it. If activation is interrupted, leave the service
stopped and repeat activation for the same selected package, which revalidates every final
file before start. Never delete or replace the state directory as host-package recovery.

To roll back between protocol-compatible native packages, either install the matching older client
and run `agc host upgrade --allow-downgrade` (with `--download` or the retained bundle path;
across release lines, drain first, as
[Upgrading across release lines](#upgrading-across-release-lines) orders it), or
stage the previously retained bundle and use the identical drain, stop, activate, reload, resume,
and start sequence. Host activation
never rewrites the spool. To roll a spool back to its retained protocol-4 baseline, first drain
and stop the native service, run `/usr/libexec/agcoord/agcoord-broker rollback --state-dir PATH`
while the current binary is still installed, then `agc resume ID`. That rollback restores the
verified protocol-4 baseline, replays terminal native history, and invalidates every old gate
receipt through the recorded cutoff, after which AGCoord 0.5.2 owns the protocol-4 spool.
Preserve the state directory and its rollback backup; a fresh exact-head gate is required before
legacy publication. The [pre-native spool guide](native_migration.md) covers migrating forward
again.
