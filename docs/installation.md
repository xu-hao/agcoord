# Installation, upgrades, and uninstallation

AGCoord is composed of two components:

1. A Python client package (`agcoord`, providing the `agc` command) that agents and users interact
   with.
2. A standalone native broker executable (`agcoord-broker`) that manages queue concurrency,
   repository lanes, lease allocations, process lifecycles, and atomic landing.

AGCoord supports two deployment models:

- **User mode (unmanaged / no-root)**: Runs on any x86_64 Linux machine without root privileges.
  The broker executable is placed in `~/.local/libexec/agcoord/agcoord-broker`, runs on demand as a
  normal user process without systemd services, and uses the spool at `~/.local/state/agcoord`.
  This mode provides queue coordination, task history, and atomic landing, but does not enforce
  hardware cgroup limits.
- **Managed mode (enforced host)**: Supported on Ubuntu 24.04-class hosts with unified cgroup v2
  (`nsdelegate`), AppArmor ABI 4, `kernel.apparmor_restrict_unprivileged_userns=1`, and systemd 254
  or newer. The broker is installed as a root-owned binary at `/usr/libexec/agcoord/agcoord-broker`,
  runs as a managed systemd user service (`agcoord-broker.service`), and executes under an
  enforcing AppArmor profile that guarantees hardware isolation (CPU, memory, tmpfs, project quota,
  and IOPS limits).

---

## 1. Install the Python client

Pick **one** installer for `agcoord` (Python 3.11+) and stick to it for future upgrades and
removal: `pipx`, `uv tool`, or `pip` inside one dedicated virtual environment. Mixing
`pip install -U agcoord` after installing with `pipx` or `uv tool` puts a second `agc` binary
into another Python environment on `PATH`, so later commands can invoke the wrong copy.

```bash
# Option 1: pipx (isolated command)
pipx install agcoord

# Option 2: uv tool (isolated command)
uv tool install agcoord

# Option 3: pip inside one activated virtual environment
python -m pip install agcoord
```

### Pytest distributed testing extra

If you plan to run distributed pytest suites coordinated through AGCoord, install the `xdist` extra
with your chosen installer (for example, inside that virtual environment):

```bash
python -m pip install 'agcoord[xdist]'
```

Verify both the version and the exact binary on `PATH`:

```bash
agc --version
command -v agc
```

---

## 2. Install the broker

The Python client and broker executable ship at the same stable version. The client embeds the
exact SHA-256 checksum of the matching native release broker and will refuse any broker whose
identity does not match.

### Option A: User mode (no root required)

To set up an unmanaged user broker on any x86_64 Linux host:

```bash
agc host install --user
```

This command:
1. Downloads the standalone `agcoord-broker` binary and its checksum sidecar from the release assets
   matching the installed client version.
2. Verifies the downloaded binary against the client's internally pinned SHA-256 digest.
3. Installs the binary to `~/.local/libexec/agcoord/agcoord-broker` with permissions `0755`.
4. Creates the default state directory at `~/.local/state/agcoord` with a configuration declaring
   detected CPU capacity and `managed_service: false`.

Verify the installation:

```bash
agc list
```

### Option B: Managed host mode (hardware-enforced limits)

To enable hardware-enforced resource quotas on a supported Ubuntu 24.04+ system, run the privileged
installer. The default spool must be empty (drain and move any existing `~/.local/state/agcoord`
aside first):

```bash
agc host install --download
```

This command:
1. Downloads the verified native host release bundle matching the client version.
2. Stages the package and prompts for `sudo` to perform privileged activation.
3. Installs root-owned `/usr/libexec/agcoord/agcoord-broker` and `/usr/libexec/agcoord/agcoord-image`
   (and, when `--enable-local-image-bwrap` is passed, `/usr/libexec/agcoord/agcoord-image-bwrap`
   plus AGCoord's static `/usr/libexec/agcoord/nested-bwrap/usr/bin/bwrap`).
4. Installs and enforces the AppArmor policy at
   `/etc/apparmor.d/usr.libexec.agcoord.agcoord-broker` (plus the opt-in snippet when
   `--enable-local-image-bwrap` is passed).
5. Installs and starts the systemd user service `agcoord-broker.service`.
6. Executes an internal verification probe that verifies AppArmor confinement, user-namespace
   delegation, and cgroup v2 CPU throttling before reporting success.

For air-gapped or offline hosts, supply a pre-downloaded bundle archive instead of `--download`:

```bash
agc host install /path/to/agcoord-native-host-x86_64-unknown-linux-musl-0.7.5.tar.gz
```

---

## 3. Upgrading AGCoord

A client commands only a broker from its own exact release line, the same major and minor
version. When upgrading the Python client, always upgrade with the **same installer** you used
originally and upgrade the broker to match. Never run `pip install -U agcoord` on a machine where
`agc` was installed with `pipx` or `uv tool`. On a managed host, an upgrade to a new release line
drains the broker before the client changes; see
[Upgrading Managed host mode](#upgrading-managed-host-mode).

### Upgrading the Python client

```bash
# Use the same installer that installed agcoord:
pipx upgrade agcoord
# Or, if installed with uv tool:
uv tool upgrade agcoord
# Or, inside the same virtual environment:
python -m pip install --upgrade agcoord
```

Before upgrading the broker, verify that the `agc` first on `PATH` is the new version:

```bash
agc --version
command -v agc
```

### Upgrading User mode

In user mode, reinstalling the broker pulls the matching release binary:

```bash
# 1. Drain pending work (optional, allows running tasks to complete cleanly)
agc drain --reason "upgrading broker"

# 2. Fetch and install the matching release broker
agc host install --user

# 3. If drained, replace DRAIN_ID with the ID printed by agc drain
agc resume DRAIN_ID
```

### Upgrading Managed host mode

Within one release line, such as a patch release, upgrade the client first and then run one
command, which by default waits for all accepted work to finish:

```bash
agc host upgrade --download
```

Pass `--enable-local-image-bwrap` or `--disable-local-image-bwrap` to opt `--local-image` runs
with `--require-capability bwrap` into or out of AGCoord's immutable static `/usr/bin/bwrap`
layer; plain `agc host upgrade` preserves the host's existing opt-in state. Passing either flag
when the active broker is already at the client's release applies the toggle when it differs from
the active host state.

Pass `--cancel-queued` to cancel jobs that are still queued when the drain starts and let
running jobs finish. This requires support in the outgoing broker. If it rejects the flag,
rerun the upgrade without it to wait for all accepted work.

Across release lines, such as a new minor version, drain before the client changes, because the
overflow executors the outgoing broker starts run the installed client:

```bash
# 1. With the client installed now, until the drain reports "drained"
#    (add --cancel-queued to cancel queued work and let only running work finish):
agc drain --reason "moving to the next release line"
# 2. Upgrade the client with the installer it came from, then check it:
pipx upgrade agcoord
agc --version && command -v agc
# 3. Switch the broker; this continues from the completed drain under its drain ID:
agc host upgrade --download
```

Across release lines `agc host upgrade` refuses before changing anything until the outgoing
broker's drain is complete, and refuses `--cancel-queued`; the refusal names these three steps.
See [Upgrading across release lines](native_host.md#upgrading-across-release-lines).

`agc host upgrade` (and `agc host install`) prints the running client's version and resolved path
on its first output line, then compares the client's release against the active broker before
staging or draining:

- **Same release**: prints that the active broker is already at that release, installs no drain
  (unless `--enable-local-image-bwrap` or `--disable-local-image-bwrap` explicitly changes the
  current nested-`bwrap` opt-in state)
  guard, does not drain, and exits `0`.
- **Older release**: refuses before draining, naming both versions and pointing to the
  [rollback instructions](native_host.md#normal-restart-and-rollback), unless `--allow-downgrade`
  is explicitly passed.
- **Newer release**: prints `upgrading <active> -> <client>` and proceeds:
  1. Stages the verified package via `sudo`.
  2. Drains incoming submissions while allowing in-flight work to complete; across release
     lines, continues the drain that is already complete instead.
  3. Stops `agcoord-broker.service` and activates the staged root-owned binaries, AppArmor profile,
     and systemd unit against the exact drain ID via `sudo`.
  4. Reloads the systemd user daemon, resumes the queue with the retained drain ID, and restarts
     `agcoord-broker.service`.
  5. Verifies the newly running broker's identity and runs the enforcement proof.

---

## 4. Uninstallation and removal

### Removing User mode

To cleanly remove an unmanaged user-mode installation:

```bash
# 1. Drain and stop any running broker process
agc drain --reason "uninstalling"

# 2. Remove the spool and the broker executable
rm -rf ~/.local/state/agcoord ~/.local/libexec/agcoord

# 3. Uninstall the Python client with the same installer you used to install it
pipx uninstall agcoord
# Or if installed via uv tool:
uv tool uninstall agcoord
# Or inside the virtual environment:
python -m pip uninstall -y agcoord
```

### Removing Managed host mode

To cleanly uninstall AGCoord and all host integration from a managed host:

```bash
# 1. Drain any active or queued work
agc drain --reason "uninstalling"

# 2. Stop and disable the systemd user service
systemctl --user disable --now agcoord-broker.service
systemctl --user daemon-reload

# 3. Unload and delete the AppArmor profile (requires sudo)
sudo apparmor_parser -R /etc/apparmor.d/usr.libexec.agcoord.agcoord-broker 2>/dev/null || true
sudo rm -f /etc/apparmor.d/usr.libexec.agcoord.agcoord-broker

# 4. Remove root-owned binaries, systemd units, and package cache (requires sudo)
sudo rm -f /usr/lib/systemd/user/agcoord-broker.service
sudo rm -rf /usr/libexec/agcoord /usr/share/doc/agcoord /var/lib/agcoord

# 5. Remove the user spool directory
rm -rf ~/.local/state/agcoord

# 6. Uninstall the Python package with the same installer you used to install it
pipx uninstall agcoord
# Or if installed via uv tool:
uv tool uninstall agcoord
# Or inside the virtual environment:
python -m pip uninstall -y agcoord
```

---

## Next: wire up a repository

With the local broker working, [configure repository gates and claims](repository.md),
then [prepare portable checks](overflow.md) before adding an overflow pool.

## Related documentation

- [Quickstart](quickstart.md) — Two-minute hands-on walkthrough.
- [Native host deployment runbook](native_host.md) — Detailed host requirements, offline
  packaging, systemd unit definitions, AppArmor policies, and guarded recovery.
- [Troubleshooting](troubleshooting.md) — Resolving installation, upgrade, or host probe refusals.
