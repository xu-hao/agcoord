# Set up an SSH overflow pool

This guide takes you from one working local `agc` to a check running on another Linux
machine. If you have never used AGCoord, finish the [quickstart](quickstart.md) first.
The [installation guide](installation.md) covers the optional enforced host.

Your local machine runs `agc`, the broker, and a container client. On a managed host
the executor needs a daemon-backed runtime for the local build. Verify it with the
[admitted-worker probe](overflow.md#check-the-local-container-runtime). The remote machine
needs SSH that allows remote port forwarding, Docker or Podman, and the standard Linux
`timeout` command; it needs no AGCoord installation, Git checkout, container registry, or
Git/forge credentials. The executor builds the toolchain locally and
[sends the layers the destination lacks](#how-the-toolchain-reaches-the-destination) over
SSH. For each attempt it sends source, builds a run image, runs the command, relays
output, and removes the container and run image. The toolchain stays cached on the
destination; this machine keeps only the pool's current one and caps its build cache (see
[Images and build cache on this machine](coordinator.md#images-and-build-cache-on-this-machine)).
Both machines must be able to run the image's architecture.

SSH learns memory from kernel counters in an attempt-specific parent cgroup,
read after the container exits. Its stdin stays `/dev/null`; there is no observer
beside the command. The parent is removed after reading. A systemd slice is held
active explicitly until cleanup. Measurement requires the systemd cgroup driver;
cgroupfs is refused before the carried command starts because its relative parent
path depends on daemon configuration. The destination must expose cgroup v2 `memory.peak`, `memory.max` and `memory.events`.

Rootful Docker management needs only the login's existing docker-group access; it
never invokes sudo. Before and after the command, a short-lived helper invokes
`chroot` from AGCoord's pinned official BusyBox 1.37.0-musl image:
`docker.io/library/busybox@sha256:ab3c17bffe320906cb217e1ef8d840a2c188a4a133b53216f6f10acb6360981d`.
This is the multi-platform index digest. The helper mounts the destination root
read-only, drops all capabilities except `SYS_CHROOT` and `SYS_ADMIN`, has no network or host
namespaces, and is not privileged. Its static BusyBox enters the destination root;
all subsequent shell, systemd and Docker commands are destination-owned binaries.
`SYS_ADMIN` authorizes unit management through systemd's D-Bus API. The helper sets
`DBUS_SYSTEM_BUS_ADDRESS=unix:path=/run/dbus/system_bus_socket` and
`SYSTEMCTL_FORCE_BUS=1` to use the destination's system bus rather than the private
PID 1 transport, which does not work from its private PID namespace. It sets
`SYSTEMD_OFFLINE=0`, `SYSTEMD_IGNORE_CHROOT=1` and `SYSTEMD_IN_CHROOT=0` so both older
and newer systemctl versions execute start/stop inside the chroot. See systemd's
[environment controls](https://systemd.io/ENVIRONMENT/). The read-only root bind
includes the destination's existing `/run` sockets; no socket or service is created.
When Docker reports AppArmor enabled, only this management helper uses
`--security-opt=apparmor=unconfined`. Docker's default application profile can deny
host D-Bus calls, including property reads, independently of UID and capabilities.
This explicit helper exception avoids changing destination policies or provisioning;
it does not change the carried job's AppArmor options. The helper retains its
read-only root mount, private namespaces, capability allowlist and resource limits.
See [Docker's AppArmor policy selection](https://docs.docker.com/engine/security/apparmor/).
No management step executes code from the job image. The helper's own memory is
bounded at 64 MiB and runs outside the measured parent, whose `MemoryMax` remains
exactly the attempt limit. Rootless Docker and Podman use the login's existing user
manager directly. No credentials, sudo rules or destination services change.

An explicit transient slice retains the counters with `StopWhenUnneeded=false`.
This avoids charging a sentinel container's memory to the job, and cleanup explicitly
stops the slice: systemd does not generally drop an unused slice automatically.
Measured containers use `--rm`, just like ordinary placements. The executor takes the
verdict from `docker run` and the peak/OOM counters from the retained parent; it does
not inspect an exited container. Attempt images have the ordinary SSH lifecycle.

Preparation finishes before the executor reports `running`. If counters, the driver,
helper image or existing authority are unavailable, a structured preparation record
proves that the command never started. Only that evidence permits executor exit 123
with an attempt-bound refusal and reason. A carried command that exits 123 runs once
and retains that verdict. Missing evidence never permits a retry. The broker remembers the pool and executor/destination
in its spool, including across restarts, and uses submitted claims for five minutes.
The next eligible row retries; another refusal becomes a visible incident with
thirty-minute retries. A changed executor identity or configured destination permits
an immediate retry. A valid reading clears the incident. JSON pool status and
`agc show` expose `memory_learning`; the TUI displays the reason and retry time.
The row requeues without excluding the pool, charging it, or tripping its circuit
breaker. If no allowed runtime fits the submitted fallback, the row ends through
the normal `overflow-not-started` path. Ordinary placements without measurement do
not invoke the helper.

A failed post-exit read yields no sample; it does not change the command's verdict.
Removal is always attempted, and only an empty parent is stopped. There is no
recovery timer or destination inventory scan. The executor journals exact acquired
attempt identities locally. A later measured connection retries removal of those
exact slices after their start-wait, runtime and grace bound, using fractional uptime.
An empty retained slice holds counters but no running process or reserved memory.
If the executor dies, the destination runtime bound still ends the `--rm` container;
an empty slice can remain until a later connection. Lost local journal state can
leave an empty slice requiring operator cleanup. No unrelated container or image is
selected by label or enumeration. Attempt-image cleanup has the same executor-loss
gap as unmeasured SSH on main; this feature does not claim to recover those images.
See [overflow claims](coordinator.md#overflow-claims).

## Step 1: Prepare the remote host

Choose a Linux machine with enough free CPU, memory, and disk for your builds. The
following Docker example uses an Ubuntu host. Install Docker Engine using the
[official Ubuntu installation steps](https://docs.docker.com/engine/install/ubuntu/),
then, as its administrator, enable the daemon and create or choose a build user:

```bash
sudo systemctl enable --now docker
sudo adduser builder
sudo usermod -aG docker builder
```

Skip `adduser` if the account already exists. Start a new login as `builder` after
changing its groups, then verify `docker info` works **without sudo**. The executor
cannot answer a sudo password prompt. Membership in the Docker group grants
root-equivalent control of this remote host; give it only to a user trusted to run
these builds. See [Docker's non-root setup](https://docs.docker.com/engine/install/linux-postinstall/).
A privileged container using that rootful daemon also has extensive host access.

Alternatively, on the **SSH destination**, install Podman and configure
[rootless Podman](https://docs.podman.io/en/latest/markdown/podman.1.html#rootless-mode)
for `builder`, including subordinate UID/GID ranges and the cgroup support needed by
your resource limits. Here Podman runs directly as the SSH user under the remote
host's policy. The submitting host's AppArmor profile applies to the local executor.
Verify `podman info` in that user's fresh SSH session and use `--remote-runtime podman`
in step 4. Rootless privilege is limited by that user's host permissions; validate
nested user namespaces and resource enforcement before advertising them as capabilities.

Enable the distribution's OpenSSH server and allow access from the broker's machine.
For an Ubuntu host without it installed:

```bash
sudo apt-get install openssh-server
sudo systemctl enable --now ssh
command -v timeout
```

Keep host administration separate from running builds; the remote build user does not
need AGCoord or forge credentials.

### Keep the destination reachable

The broker places a job whenever the pool has room, so the destination must answer SSH
at any hour under one name:

- **Stay awake.** A desktop or laptop distribution may suspend an idle machine. Disable
  that on the destination:

  ```bash
  sudo systemctl mask sleep.target suspend.target hibernate.target hybrid-sleep.target
  ```

- **Keep one address.** Give the destination a DHCP reservation or a name that always
  resolves to it. The enrolled host key in step 2 is recorded under the name or address
  in the pool's destination, so a destination that moves fails strict host-key checking
  as well as the connection.
- **Prefer a wired link.** The executor sends the toolchain image's missing layers and every
  job's source over SSH. A destination that drops off during a transfer stalls that job's
  preparation until the pool's `max_start_wait` ends it, and the job is then requeued.
  Adding `--ssh-option ServerAliveInterval=15` in step 4 makes `ssh` give up on a silent
  connection after about 45 seconds instead, and the executor then
  [tries the transfer again](#how-the-toolchain-reaches-the-destination).

### Allow remote port forwarding

The executor sends the toolchain image by letting the destination's container runtime pull
it through an SSH remote port forward, so the destination's SSH server must grant one to
the build user. OpenSSH does by default; `AllowTcpForwarding no` (or `local`) in
`sshd_config`, a `PermitListen` that excludes loopback ports, or a forced command in
`authorized_keys` that refuses forwarding stops it. The forward listens on a loopback port
of the destination only, and the runtime must reach the destination's own loopback address.
That holds for Docker Engine and rootful Podman, and for rootless Podman; a rootless Docker
daemon in a separate network namespace does not reach it. Before it saves or sends anything,
the executor opens such a forward once; if it is refused, the job's log says
`the overflow destination refused the SSH remote port forward that sending the toolchain
image needs`, nothing runs, and the job is requeued as not started. To check it yourself,
run `ssh -o BatchMode=yes -o ExitOnForwardFailure=yes -R 127.0.0.1:40000:127.0.0.1:40000
builder@build-host true` with the options from step 2; it must exit zero.

### User namespaces on an Ubuntu destination

Skip this section unless the pool will set `"privileged": true` so that jobs can use
nested sandbox tools such as `bwrap`. A privileged pool advertises the `userns`
capability, but the destination's kernel policy still decides whether a process in the
container may create a user namespace.

Ubuntu sets `kernel.apparmor_restrict_unprivileged_userns=1`. With it, a process that
is root in the privileged container can create a user namespace, but one running as a
non-root image `USER` cannot: `bwrap` fails with
`setting up uid map: Permission denied`. Keep the sysctl on; it protects every other
program on the destination. Instead, as the destination's administrator, install an
AppArmor profile that attaches to the sandbox tool's path and grants it `userns`. The
profile attaches by path inside the container too, so name the path the toolchain image
installs the tool at, usually `/usr/bin/bwrap`. Ubuntu publishes such a profile for
`bwrap`, named `bwrap-userns-restrict`, among AppArmor's extra profiles (the
`apparmor-profiles` package installs them under `/usr/share/apparmor/extra-profiles/`).
Copy it into `/etc/apparmor.d/` and load it:

```bash
sudo apt-get install apparmor-profiles
sudo cp /usr/share/apparmor/extra-profiles/bwrap-userns-restrict /etc/apparmor.d/
sudo apparmor_parser -r /etc/apparmor.d/bwrap-userns-restrict
```

Files in `/etc/apparmor.d/` are loaded again at boot. The profile applies to that path
for every user of the destination, not only to overflow jobs.
[Step 5](#verify-user-namespaces-on-a-privileged-pool) checks the result with the job's
own container options.

## Step 2: Configure non-interactive SSH

Perform the local setup as **the user that runs the broker**. In user mode this is the
account running `agc`. A managed host uses `agcoord-broker.service` in that account's
systemd **user** manager; it does not imply a separate account named `agcoord`. If an
operator installed the service under a dedicated Linux account, use that account's
home, keys, and permissions. An administrator's successful SSH login proves nothing
about the broker account's login. Inspect the service with
`systemctl --user cat agcoord-broker.service` from its account.

Generate a dedicated key that needs no interactive passphrase. Protect its private
file, and restrict the remote account to trusted build work. Before accepting a host
key in `ssh-copy-id` or `ssh`, compare its fingerprint with the remote administrator
through a trusted channel:

```bash
umask 077
mkdir -p "$HOME/.ssh"
chmod 0700 "$HOME/.ssh"
ssh-keygen -t ed25519 -N '' -f "$HOME/.ssh/agcoord_overflow" -C agcoord-overflow
ssh-copy-id -i "$HOME/.ssh/agcoord_overflow.pub" builder@build-host
```

Replace `builder@build-host` with your destination. Do not overwrite an existing key.
`ssh-copy-id` appends the public key to the remote user's `~/.ssh/authorized_keys`.
If an administrator installs it manually, that directory must belong to `builder`
with mode `0700`, and `authorized_keys` with mode `0600`. Never copy the private key
to the remote host.

Make one interactive connection to enroll the host key. Compare its fingerprint with
the remote host administrator through a trusted channel before accepting it:

```bash
ssh -i "$HOME/.ssh/agcoord_overflow" \
  -o UserKnownHostsFile="$HOME/.ssh/agcoord_overflow_known_hosts" builder@build-host true
```

Then require non-interactive authentication and an already trusted host key:

```bash
ssh -o BatchMode=yes -o StrictHostKeyChecking=yes \
  -o IdentityFile="$HOME/.ssh/agcoord_overflow" \
  -o UserKnownHostsFile="$HOME/.ssh/agcoord_overflow_known_hosts" \
  builder@build-host docker info
```

For Podman, replace `docker info` with `podman info`. With the same identity and host
key configured in the broker user's `~/.ssh/config`, the short verification is
`ssh -o BatchMode=yes user@host docker info` (or
`ssh -o BatchMode=yes user@host podman info`). Both must exit successfully without a
password or host-key prompt. The executor itself always adds `BatchMode=yes`.

A managed service may have no interactive shell environment or SSH agent. Give its
executor explicit `--ssh-option IdentityFile=...` and
`--ssh-option UserKnownHostsFile=...` paths as in step 4, readable by the service user.
Check local socket access again from an admitted worker after changing the service
user's groups.

## Step 3: Opt the repository into overflow

Follow [Prepare a repository for overflow](overflow.md) to add
`.agcoord/overflow.json` and a minimal toolchain Dockerfile, make commands portable,
and choose capabilities. `agcoord.toml` contains gate/run defaults, not an `[overflow]`
table. The Python smoke test below assumes the minimal Python toolchain from that guide.

## Step 4: Register the pool

Pools belong in the selected spool's owner-only `config.json`. A new broker reads
pool changes at startup. Keep the existing local capacities, bindings, and
`native_broker` settings when editing the pool list.

Save this **single pool entry** as `pool.json` in a private operator directory
outside any repository. Replace the example absolute home paths and destination:

```json
{
  "name": "ssh-build",
  "capacities": {
    "jobs": 2,
    "cpu": 8,
    "memory": 17179869184,
    "tmpfs": 4294967296,
    "tmpfs_inodes": 524288
  },
  "executor": [
    "agc", "overflow-ssh",
    "--ssh-option", "IdentityFile=/home/operator/.ssh/agcoord_overflow",
    "--ssh-option", "UserKnownHostsFile=/home/operator/.ssh/agcoord_overflow_known_hosts",
    "--ssh-option", "StrictHostKeyChecking=yes",
    "--remote-runtime", "docker",
    "builder@build-host"
  ],
  "wait_threshold": 0,
  "max_start_wait": 900,
  "max_runtime": 3600,
  "privileged": false
}
```

These numbers are examples, not detected host capacity. `jobs` is simultaneous jobs;
`cpu` is logical CPUs; `memory` and `tmpfs` are **integer bytes**; `tmpfs_inodes` is an
inode count. Size aggregate capacities to what you can devote to builds. Every claimed
resource, including defaults from `agcoord.toml` and implicit `jobs=1`, must be present
and fit. Adding a capacity does not create an enforcement binding; the submitting
broker's resource contract determines which container limits are applied.

`wait_threshold` is the minimum queue age in whole seconds before this pool can take a
job; zero makes the smoke test immediate, while ordinary eligible jobs still prefer
local capacity. Increase it later, for example to 120. `max_start_wait` bounds preparation
and `max_runtime` bounds the running command. The latter is required; the SSH executor
also enforces it remotely with `timeout`. See the [pool schema](coordinator.md#overflow-pools).

Put **all executor options before the destination**. Add repeated `--ssh-option`
entries for options such as `Port=2222` or `IdentitiesOnly=yes`. `--remote-runtime podman`
selects remote Podman; `--runtime podman` selects local Podman. Add `--env CHECK_MODE`
to forward that variable from the submitting environment; the container does not
otherwise inherit it. A `full` or `land` gate of a repository with a
[declared gate environment](coordinator.md#declared-gate-environment) receives it only when
the repository also declares it. Add `--destination-file NAME=PATH` to mount a file kept on the
destination, such as a key, into each job; see
[Credentials and a shared result cache](#credentials-and-a-shared-result-cache).
`privileged: true` enables privileged execution and implies
`userns`; review the [shared capability guidance](overflow.md#3-choose-capabilities-and-defaults)
before changing it. Prefer the pool flag over an executor-only `--privileged` flag,
so the scheduler knows what the pool provides.

### User-mode configuration

Before the first broker starts, add the pool to `overflow_pools` in its mode-`0600`
`config.json`. Set `state_dir` to that spool's absolute path and check the published
entry with `agc --state-dir "$state_dir" --json list`. For an existing user-mode
broker, use the procedure below.

### Managed-host configuration

Run this block in Bash as the broker's user from the directory holding `pool.json`,
with `jq` and Python 3 available. If you normally pass `--state-dir`, set
`AGCOORD_STATE_DIR` to that path first. It takes precedence over
`$XDG_STATE_HOME/agcoord`. With neither variable set, the default is
`$HOME/.local/state/agcoord`. For the packaged managed service, select the user
manager's `%S/agcoord` spool.

Drain waits for accepted work to finish, queued rows included. On a busy host that can
take as long as the whole queue. Set `cancel_queued=1` before the block to drain with
`agc drain --cancel-queued` instead: running jobs still finish, while every row still
queued ends `cancelled` with exit status 130 and the drain's reason appended to its log.
Their submitters must submit them again after the update. The block prints the cancelled
run IDs.

Order matters because the broker tries pools from first to last. The edit replaces a
pool that already has this name in its original position. A new pool is appended unless
you set `pool_index` before the block: `pool_index=0` inserts it first, and
`pool_index=1` after the first existing pool. A machine you already own usually belongs
before pools that bill for use.

Starting a broker takes a few seconds, so the last check polls the new broker's
snapshot for up to 60 seconds rather than reading it once.

```bash
(
  set -euo pipefail
  umask 077
  state_dir=${AGCOORD_STATE_DIR-${XDG_STATE_HOME:-$HOME/.local/state}/agcoord}
  state_dir=$(python3 -c 'import pathlib, sys; print(pathlib.Path(sys.argv[1]).expanduser().resolve())' \
    "${state_dir:?AGCOORD_STATE_DIR is empty}")
  config=$state_dir/config.json
  managed=$(jq -r '.native_broker.managed_service // false' "$config")
  pool=$(jq -ces 'select(length == 1) | .[0] | select(.name | strings | length > 0)' pool.json)
  pool_index=${pool_index-}
  if [[ -n $pool_index && ! $pool_index =~ ^[0-9]+$ ]]; then
    printf 'pool_index must be empty or a whole number\n' >&2
    exit 1
  fi

  drain_options=(--reason "update overflow pool")
  if [[ ${cancel_queued-} == 1 ]]; then
    drain_options+=(--cancel-queued)
  fi
  drain_json=$(agc --state-dir "$state_dir" --json drain "${drain_options[@]}")
  drain_id=$(jq -ers 'select(length == 1) | .[0] | select(.state == "drained" and .live == 0)
                      | .drain_id | strings | select(length > 0)' <<<"$drain_json")
  printf 'Drained %s (ID %s)\n' "$state_dir" "$drain_id"
  jq -rs '.[0].cancelled_queued_ids // [] | .[] | "Cancelled queued run \(.)"' <<<"$drain_json"

  backup=$(mktemp "$config.bak.XXXXXX")
  cp "$config" "$backup"
  printf 'Saved configuration to %s\n' "$backup"
  pool_tmp=$(mktemp "$config.XXXXXX")
  trap 'rm -f "$pool_tmp"' EXIT
  jq -e --argjson pool "$pool" --argjson at "${pool_index:-null}" '
    .overflow_pools |= ((. // []) | (map(.name) | index($pool.name)) as $i
                        | if $i != null then .[$i] = $pool
                          elif $at == null then . + [$pool]
                          else .[:$at] + [$pool] + .[$at:] end)
  ' "$config" >"$pool_tmp"
  mv "$pool_tmp" "$config"
  jq -e --argjson pool "$pool" 'any(.overflow_pools[]; . == $pool)' "$config" >/dev/null

  pool_snapshot() {
    agc --state-dir "$state_dir" --json list | jq -es --argjson pool "$pool" '
      ($pool | {name, capacities, max_claim, executor, wait_threshold, max_start_wait, max_runtime, privileged}
             | with_entries(select(.value != null))) as $expected
      | if length == 1 and any(.[0].overflow_pools[]; (. + $expected) == .)
      then .[0] else error("expected pool settings for " + $pool.name) end'
  }
  pool_snapshot | jq -e --arg id "$drain_id" '
    .broker_pid == null and .maintenance.state == "drained" and .maintenance.drain_id == $id'

  agc --state-dir "$state_dir" resume "$drain_id"
  if [[ $managed == true ]]; then
    systemctl --user restart agcoord-broker.service
  fi
  deadline=$((SECONDS + 60))
  live='.broker_pid != null and .maintenance == null'
  until pool_snapshot 2>/dev/null | jq -e "$live" >/dev/null; do
    if ((SECONDS >= deadline)); then
      printf 'The new broker did not publish the pool within 60 seconds\n' >&2
      pool_snapshot | jq -e "$live" || true
      exit 1
    fi
    sleep 1
  done
  printf 'The broker serves pool %s\n' "$(jq -r '.name' <<<"$pool")"
)
```

The on-disk entry must match `pool.json` in full. While drained, `list` reads that
configuration through the broker's native snapshot. The snapshot must report the
requested name, exact capacities, ordered executor arguments, and the timing and
privilege settings supplied above. A failed edit or check leaves the spool drained.
After resume, the final check waits up to 60 seconds for the running broker's snapshot
to show the pool. If it gives up, the configuration is already in place and the drain
already resumed: inspect the service before restoring anything. Use the
printed spool, drain ID, and backup path for
[recovery](native_host.md#updating-configuration-and-overflow-pools-on-a-live-host).

### Credentials and a shared result cache

An SSH job holds no credentials of the submitting machine or of a cloud project:

- `--env NAME` forwards a variable's value and nothing else. A variable that names a
  file, such as `GOOGLE_APPLICATION_CREDENTIALS`, would carry only a path on the
  submitting machine.
- The executor mounts nothing from the submitting machine into the container. The job
  sees the toolchain image, the repository's source, and any file the pool's operator
  mounts from the destination with `--destination-file`, described below.
- A workstation's [result-cache key](coordinator.md#gcp-result-cache) is given only to
  jobs admitted on that workstation. It never reaches a placed job's executor.

A repository whose cache tool reads a [shared result cache](overflow_gcp.md#gcp-result-cache)
therefore finds no identity in an SSH job unless the pool mounts one, even when `--env`
forwards the cache's URL. Without an identity the
tool cannot read or add entries, so the job computes every result again; make sure
the tool treats a missing identity as a cache miss rather than a failure.

Access to the cache's bucket is an operator's grant, independent of AGCoord. The
`gcp-result-cache` module's `runners` map takes any service-account email under a label
of your choosing, so a service account created for the destination can be listed beside
the cloud pools' job service accounts. Listing it grants both read and add; the module
has no read-only form. Entries a destination adds are served to every other machine that
uses the cache, so list only destinations whose results you trust. A key for that
account kept on the destination stays valid until you revoke it with
`gcloud iam service-accounts keys delete`, and anyone who controls the destination's
build user or its container daemon can read it.

The grant alone does not connect a job to the cache; the job also needs the key. Keep the
key on the destination and name it in the pool's `executor`, before the destination:

```json
"executor": [
  "agc", "overflow-ssh",
  "--destination-file", "GOOGLE_APPLICATION_CREDENTIALS=/home/builder/agcoord-keys/cache-key.json",
  "builder@build-host"
]
```

Every job placed on the pool then has the file mounted read-only at
`/run/agcoord/files/GOOGLE_APPLICATION_CREDENTIALS`, and that variable holds the mounted
path. `NAME=PATH` takes any environment variable name and any absolute path on the
destination, and the option can be repeated for several files. A name can be given once
and cannot also be passed with `--env`. The file never passes through the submitting
machine, and the executor never reads it.

The mount keeps the file's owner and mode, so the user the toolchain image runs as must
be able to read it. One layout that works with any image user is a file of mode `0644`
inside a directory of mode `0700` owned by the build user:

```bash
install -d -m 0700 ~/agcoord-keys
install -m 0644 cache-key.json ~/agcoord-keys/cache-key.json
```

The directory keeps other accounts on the destination away from the file, while the
container, which is given the file alone, can read it as any user. Every job placed on
the pool can read a mounted file, so mount only what every repository using the pool may
hold.

Before it builds anything, the executor checks over SSH that each path is a regular file
the build user can read. If one is not, the job's log says
`destination file NAME is not a readable regular file on the destination: PATH`, nothing
runs, and the job is requeued; repeated on every placement, this marks the pool
unavailable until the file is restored and the pool is reset.

## Step 5: Smoke-test placement and cleanup

### How the toolchain reaches the destination

Before it sends a toolchain image, the executor asks the destination for it with
`docker image inspect` (or `podman image inspect`) and reuses the image it finds. When the
destination lacks it, the executor saves the image into a temporary directory on the
submitting machine (about the image's size; it follows `TMPDIR`), starts a read-only registry
on a loopback port there, and runs on the destination, through an SSH connection that forwards
a loopback port of the destination to that registry:

```bash
docker pull 127.0.0.1:PORT/agcoord-transfer:image
docker tag 127.0.0.1:PORT/agcoord-transfer:image agcoord-toolchain:TAG
docker rmi 127.0.0.1:PORT/agcoord-transfer:image
```

The destination's own runtime asks for the image's layer list and fetches only the layers it
does not already hold, which is how every pull from a registry works. The destination installs
and runs nothing for it. The registry speaks HTTPS with a self-signed certificate the executor
makes for that one transfer, because Docker's containerd image store (the default on new
Docker Engine installations) speaks only HTTPS to a loopback registry, while its classic image
store and Podman accept either. Every supported runtime treats a loopback registry as
insecure and skips verifying the certificate (the executor passes `--tls-verify=false` to
Podman), and the connection never leaves the SSH tunnel, so nothing needs to be trusted or
configured on the destination: no `insecure-registries` entry and no `daemon.json` change.
The machine that runs the executor needs the `openssl` tool to make the certificate; without
it the placement ends as not started with a message that says so. On a slow link this means:

- **A changed toolchain costs its changed layers.** A lock bump or one added tool re-sends the
  layers from the first changed one on, not the whole image, because the layers below it are
  already on the destination. Only the layers the destination lacks are sent, however many
  images it holds; `agc log` says `toolchain image ... is on the destination: sent N of M
  layers (B bytes)`.
- **One placement sends an image at a time.** A placement that needs an image another
  placement on this machine is already sending to the same destination logs
  `waiting for another job to finish sending toolchain image ...`, sends nothing, and looks
  again when that transfer ends; it usually finds the image there. Placements for different
  images or destinations do not wait for each other. The wait is a lock on this machine
  that is released if the executor ends or is stopped.
- **The stream is compressed.** The SSH connection runs with `Compression=yes`, which covers
  the layers and each job's source; an `--ssh-option Compression=no` in the pool's executor
  turns it off.
- **An interrupted transfer is tried again.** If the connection drops or the pull fails, the
  executor waits 2 seconds and tries the pull again, then 4 seconds, for 3 attempts in all.
  The destination keeps the layers it finished only where its runtime does (its content
  store); a retry then fetches the rest. After the third failure the executor exits 123 with
  `cannot send toolchain image ... to the destination after 3 attempts: ...` and the
  destination's last error, the pool counts one pre-start failure, and the job is requeued.
- **The job is not running while this happens.** The broker lists a placed job as
  `running`, but `agc --json show RUN_ID` has `overflow_stages.running` null until the
  executor is about to start the container, and the log names what the executor is doing.

The time the transfer takes still counts against the pool's `max_start_wait`. The first
send of a large image over a slow link can exceed it, so send the first image once yourself.

### Send the toolchain image ahead of the first job

The first job that needs an image the destination has never seen sends all of its layers
inside that job's preparation, which for a multi-gigabyte image on a slow link can take longer
than `max_start_wait`. Sending it once yourself lets the first job start in seconds; the
executor then sends only the layers a later toolchain changes.

For a repository that declares a `dockerfile`, the executor names the image
`agcoord-toolchain:` followed by the first 24 hexadecimal digits of the built image's
ID. From the repository root, build it with the local container tool the executor uses,
give it that name, and send it with the SSH options from step 2. Replace
`.agcoord/Dockerfile` and the context directory `.agcoord` with the repository's
declared `dockerfile` and `context`:

```bash
(
  set -euo pipefail
  image_id=$(docker build -q -f .agcoord/Dockerfile .agcoord)
  image_id=${image_id#sha256:}
  toolchain=agcoord-toolchain:${image_id:0:24}
  docker tag "$image_id" "$toolchain"
  docker save "$toolchain" | ssh -o BatchMode=yes -i "$HOME/.ssh/agcoord_overflow" \
    -o UserKnownHostsFile="$HOME/.ssh/agcoord_overflow_known_hosts" \
    builder@build-host docker load
  printf 'Sent %s\n' "$toolchain"
)
```

A repository that declares an `image` uses that reference unchanged: `docker save` and
load it the same way. A job that still has to send the image logs
`sending toolchain image agcoord-toolchain:TAG`; that line names the image to send
after the toolchain changes.

A `docker load` of the saved image sends every layer. When an earlier image of the toolchain
is already on the destination, skip this section and let the first job send only what
changed.

### Run a job on the pool

From the prepared repository, submit a real job restricted to this pool:

```bash
agc run --label "SSH overflow smoke test" --overflow --runtime ssh-build \
  --resource cpu=1 --resource memory=1073741824 -- \
  python -c 'import os; print("SSH overflow ready", os.getcwd())'
```

`--overflow` overrides a repository `no_overflow = true` default;
`--runtime ssh-build` forces placement there even when local CPUs are idle. Other
repository defaults still apply, so account for scratch claims or capability requirements.
The command should print `SSH overflow ready /workspace` and exit zero. The executor
logs the built `agcoord-run:RUN_ID-TOKEN` image; use the run ID printed by `agc`:

```bash
agc show RUN_ID
agc log RUN_ID
agc --json show RUN_ID | jq '{status, pool, overflow_stages, resource_receipt}'
```

Expect `status: "passed"`, `pool: "ssh-build"`, and `image_pushed` and `running`
timestamps. SSH does not report `submitted` or `scheduled` stages. The receipt records
claims; use the [executor contract](coordinator.md#repository-opt-in-and-the-job-image)
to interpret remote enforcement rather than expecting local cgroup usage measurements.

After completion, use the same SSH options from step 2 to inspect remote state:

```bash
ssh -o BatchMode=yes -i "$HOME/.ssh/agcoord_overflow" \
  -o UserKnownHostsFile="$HOME/.ssh/agcoord_overflow_known_hosts" \
  builder@build-host docker ps -a --filter name=agcoord-RUN_ID
ssh -o BatchMode=yes -i "$HOME/.ssh/agcoord_overflow" \
  -o UserKnownHostsFile="$HOME/.ssh/agcoord_overflow_known_hosts" \
  builder@build-host docker image ls agcoord-run
```

Substitute the actual run ID and use `podman` if selected. There should be no container
or `agcoord-run:RUN_ID-TOKEN` tag for this attempt; unrelated active jobs may appear.
The `agcoord-toolchain` cache is expected to remain. Cancellation hands cleanup to a
detached SSH process, so allow it to finish. If connectivity prevented cleanup, restore
SSH and remove only the exact attempt's container and image, never prune other jobs.

### Verify user namespaces on a privileged pool

The smoke test runs a trivial command, so it passes on a destination that refuses user
namespaces. If the pool sets `"privileged": true`, run the sandbox tool on the
destination with the options the executor gives a privileged job's container, in the
toolchain image and therefore as the image's own `USER`. Use the `agcoord-toolchain`
tag that `docker image ls agcoord-toolchain` lists there:

```bash
ssh -o BatchMode=yes -i "$HOME/.ssh/agcoord_overflow" \
  -o UserKnownHostsFile="$HOME/.ssh/agcoord_overflow_known_hosts" \
  builder@build-host docker run --rm --privileged --security-opt=no-new-privileges \
  agcoord-toolchain:TAG bwrap --unshare-user --ro-bind / / true
```

It must exit zero and print nothing. `setting up uid map: Permission denied` means the
destination restricts unprivileged user namespaces: follow
[User namespaces on an Ubuntu destination](#user-namespaces-on-an-ubuntu-destination).
The check needs `bwrap` in the toolchain image; substitute the sandbox tool your jobs use.

## Step 6: Common pitfalls and recovery

| Symptom | Check and recovery |
| --- | --- |
| SSH wants a password, passphrase, or host-key confirmation | Repeat step 2 as the broker user. Pre-start SSH/image failures return executor exit **123**; the broker requeues them and may trip the pool's circuit breaker. A connection lost after start returns **125**, with no verdict. |
| Job remains local or queued | Local is preferred unless excluded. Inspect `agc show RUN_ID` and all effective claims: a missing `memory`, `tmpfs`, or `tmpfs_inodes` capacity makes that pool ineligible. If only this pool is allowed and cannot hold the claim, submission is refused instead. Check queue lanes, threshold, and pool availability too. |
| `--require-capability userns` cannot be placed | An ordinary unprivileged pool does not advertise it. Use a verified capable runtime, or enable `privileged: true` on a trusted SSH pool through the drain/edit/resume procedure. A capability label alone does not change container confinement. |
| Missing repository opt-in | Add the declaration from [repository preparation](overflow.md). Default submissions stay local without it; `--overflow` or an overflow-only runtime selection refuses the missing declaration. |
| SSH works in a shell but fails in the managed service | Verify the service user, ownership and mode of the private key and known-hosts file, explicit paths, non-interactive runtime access, and current group membership. Do not rely on an interactive SSH agent. |
| Pool is marked unavailable | Fix the underlying failure, then run `agc pool reset ssh-build` to clear its pre-start circuit breaker. The default is three consecutive pre-start failures; automatic recovery admits a probe after the default 300-second cooldown. A job interrupted after exhausting its own pre-start retries needs a fresh submission. |
| Preparation times out on the first large image | The log's last line is `sending toolchain image …` or `sent layer …`. [Send the image ahead of the job](#send-the-toolchain-image-ahead-of-the-first-job), so that later jobs find it on the destination; after that only the layers a toolchain change adds are sent. Increase `max_start_wait` through a configuration update only if preparation legitimately needs longer with the image already there. `max_runtime` is a separate running-command limit. |
| The log says `the overflow destination refused the SSH remote port forward` | The destination's SSH server does not grant the build user a remote forward. Nothing ran and the job is requeued. [Allow remote port forwarding](#allow-remote-port-forwarding), then run `agc pool reset ssh-build` if the pool was marked unavailable. |
| The log says `cannot send toolchain image …: the \`\`openssl\`\` tool is needed` | The machine that runs the executor cannot make the one-transfer certificate the registry serves with. Install `openssl` there. Nothing ran and the job is requeued. |
| The log says `cannot send toolchain image … after 3 attempts: …` | The destination's pull failed three times; the text after the colon is its last error. A rootless Docker daemon that cannot reach the destination's loopback address, a full disk on the destination, or a link that keeps dropping show up here. Repair that, then run `agc pool reset ssh-build`; a retried job fetches only the layers the destination still lacks. |
| The log says `waiting for another job to finish sending toolchain image …` for a long time | Another placement on this machine is sending the same image to the same destination; this one sends nothing. See [how the toolchain reaches the destination](#how-the-toolchain-reaches-the-destination) for the time it can take on your link. |
| Preparation stalls or jobs are requeued at some hours only | The destination suspended, changed address, or dropped off a wireless link. Follow [Keep the destination reachable](#keep-the-destination-reachable), then `agc pool reset ssh-build` if the pool was marked unavailable. |
| `bwrap: setting up uid map: Permission denied` in a job on a privileged pool | The destination restricts unprivileged user namespaces for the image's non-root user. Follow [User namespaces on an Ubuntu destination](#user-namespaces-on-an-ubuntu-destination) and repeat the [privileged check](#verify-user-namespaces-on-a-privileged-pool). Do not turn the host-wide sysctl off. |
| A cache tool finds no credentials, or every result is recomputed, only in SSH jobs | An SSH job receives no key or credential file unless the pool mounts one with `--destination-file`. See [Credentials and a shared result cache](#credentials-and-a-shared-result-cache). |
| The log says `destination file NAME is not a readable regular file on the destination: PATH` | The pool names a file with `--destination-file` that is missing, is not a regular file, or cannot be read by the build user. Nothing ran and the job is requeued. Restore the file or its mode on the destination, or correct the path through a configuration update, then run `agc pool reset ssh-build` if the pool was marked unavailable. |
| A job fails reading a mounted file with a permission error | The pre-start check reads as the build user, but the job reads as the image's user. Give the file a mode that user can read, such as `0644` inside a `0700` directory. |
| The pool update ends with `The new broker did not publish the pool within 60 seconds` | The configuration is replaced and the drain resumed, but no broker serves the spool with that pool yet. Read the error printed after that line, `systemctl --user status agcoord-broker.service`, and `broker.log` in the spool before deciding to [restore](native_host.md#updating-configuration-and-overflow-pools-on-a-live-host). |

See [troubleshooting](troubleshooting.md) for general refusals and
[the SSH executor reference](coordinator.md#ssh-executor) for exact flags and lifecycle.
