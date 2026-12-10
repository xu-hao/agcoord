# Set up an SSH overflow pool

This guide takes you from one working local `agc` to a check running on another Linux
machine. If you have never used AGCoord, finish the [quickstart](quickstart.md) first.
The [installation guide](installation.md) covers the optional enforced host.

Your local machine runs `agc`, the broker, and Docker or Podman. The remote machine
needs SSH, Docker or Podman, and the standard Linux `timeout` command; it needs no
AGCoord installation, Git checkout, container registry, or Git/forge credentials.
The executor builds the toolchain locally and streams it over SSH once per cached
image. For each attempt it sends source, builds a run image, runs the command, relays
output, and removes the container and run image. The toolchain stays cached. Both
machines must be able to run the image's architecture.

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

Alternatively, install Podman using your distribution's packages and configure
[rootless Podman](https://docs.podman.io/en/latest/markdown/podman.1.html#rootless-mode)
for `builder`, including subordinate UID/GID ranges and the cgroup support needed by
your resource limits. Podman is daemonless: no Docker daemon or Docker group is needed.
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
The local container runtime must also work for that user, including after a service
restart picks up newly granted group membership.

## Step 3: Opt the repository into overflow

Follow [Prepare a repository for overflow](overflow.md) to add
`.agcoord/overflow.json` and a minimal toolchain Dockerfile, make commands portable,
and choose capabilities. `agcoord.toml` contains gate/run defaults, not an `[overflow]`
table. The Python smoke test below assumes the minimal Python toolchain from that guide.

## Step 4: Register the pool

Pools belong in the broker's owner-only `config.json`, normally
`${XDG_STATE_HOME:-$HOME/.local/state}/agcoord/config.json`. If you use `--state-dir`,
edit that spool's file and pass the same option to the commands below. Pool changes
are read only by a new broker. Preserve the local capacities, bindings, and
`native_broker` settings; do not regenerate them with `agc host config --write --force`.

Save this **single pool entry** as `ssh-pool.json` in a private operator directory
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
otherwise inherit it. `privileged: true` enables privileged execution and implies
`userns`; review the [shared capability guidance](overflow.md#3-choose-capabilities-and-defaults)
before changing it. Prefer the pool flag over an executor-only `--privileged` flag,
so the scheduler knows what the pool provides.

### User-mode configuration

Before the first broker starts, directly edit or create `config.json`, adding the pool
to its `overflow_pools` array while preserving the existing configuration. Use
`umask 077`, a mode-`0600` file, and verify it with `agc --json list`.
If a user-mode broker is already running, use the drain and atomic edit below too;
editing a live broker's file alone does not reload it. After resume, the next client
starts the user-mode broker automatically; omit the systemd restart.

### Managed-host configuration

Use the [live-host configuration procedure](native_host.md#updating-configuration-and-overflow-pools-on-a-live-host).
Run the following in Bash as the broker's user, from the directory holding
`ssh-pool.json`; it requires `jq`. Drain waits for accepted work to finish:

```bash
drain_json=$(agc --json drain --reason "add SSH overflow pool")
drain_id=$(jq -er 'select(.state == "drained" and .live == 0) | .drain_id' <<<"$drain_json")
```

Continue only after this succeeds. Back up and atomically merge the pool under private
permissions. This replaces only an existing pool with the same name:

```bash
(
  set -euo pipefail
  umask 077
  state=${XDG_STATE_HOME:-$HOME/.local/state}/agcoord
  cp -p "$state/config.json" "$state/config.json.bak"
  chmod 0600 "$state/config.json.bak"
  pool_tmp=$(mktemp "$state/config.json.XXXXXX")
  trap 'rm -f "$pool_tmp"' EXIT
  jq --slurpfile pools ssh-pool.json '
    $pools[0] as $pool
    | .overflow_pools = (
        ((.overflow_pools // []) | map(select(.name != $pool.name))) + [$pool]
      )
  ' "$state/config.json" >"$pool_tmp"
  chmod 0600 "$pool_tmp"
  mv -f "$pool_tmp" "$state/config.json"
)
agc --json list | jq '{maintenance, overflow_pools}'
```

While drained, `list` validates the configuration without starting the broker. If it
fails, restore the backup using the linked host recovery procedure before resuming.
When validation succeeds, clear the drain marker and start the new managed broker:

```bash
agc resume "$drain_id"
systemctl --user restart agcoord-broker.service
agc --json list | jq -e '
  .broker_pid != null and .maintenance == null
  and (.overflow_pools | any(.name == "ssh-build"))
'
```

For user mode, omit only the systemd command. Never resume after a failed edit or
validation; the [host procedure](native_host.md#updating-configuration-and-overflow-pools-on-a-live-host)
also covers restoring the backup and investigating startup errors.

## Step 5: Smoke-test placement and cleanup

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

## Step 6: Common pitfalls and recovery

| Symptom | Check and recovery |
| --- | --- |
| SSH wants a password, passphrase, or host-key confirmation | Repeat step 2 as the broker user. Pre-start SSH/image failures return executor exit **123**; the broker requeues them and may trip the pool's circuit breaker. A connection lost after start returns **125**, with no verdict. |
| Job remains local or queued | Local is preferred unless excluded. Inspect `agc show RUN_ID` and all effective claims: a missing `memory`, `tmpfs`, or `tmpfs_inodes` capacity makes that pool ineligible. If only this pool is allowed and cannot hold the claim, submission is refused instead. Check queue lanes, threshold, and pool availability too. |
| `--require-capability userns` cannot be placed | An ordinary unprivileged pool does not advertise it. Use a verified capable runtime, or enable `privileged: true` on a trusted SSH pool through the drain/edit/resume procedure. A capability label alone does not change container confinement. |
| Missing repository opt-in | Add the declaration from [repository preparation](overflow.md). Default submissions stay local without it; `--overflow` or an overflow-only runtime selection refuses the missing declaration. |
| SSH works in a shell but fails in the managed service | Verify the service user, ownership and mode of the private key and known-hosts file, explicit paths, non-interactive runtime access, and current group membership. Do not rely on an interactive SSH agent. |
| Pool is marked unavailable | Fix the underlying failure, then run `agc pool reset ssh-build` to clear its pre-start circuit breaker. The default is three consecutive pre-start failures; automatic recovery admits a probe after the default 300-second cooldown. A job interrupted after exhausting its own pre-start retries needs a fresh submission. |
| Preparation times out on the first large image | Inspect the log and `max_start_wait`; increase the bound through a configuration update if the image transfer legitimately needs longer. `max_runtime` is a separate running-command limit. |

See [troubleshooting](troubleshooting.md) for general refusals and
[the SSH executor reference](coordinator.md#ssh-executor) for exact flags and lifecycle.
