# Coordinator contract and operations

AGCoord coordinates development jobs submitted by multiple agents, terminals, worktrees, and
repositories on one machine. One detached broker is the scheduling and process-supervision
authority for the current OS user. Clients communicate through a private durable spool; they
do not launch a job merely because they inserted a row.

The public Python surface uses `CoordinatorBroker` and `CoordinatorClient`. The public CLI is
installed as `agc`; `python -m agcoord` remains an equivalent module entry point. Both expose
`run`, `full`, `list`, `show`, `log`, `cancel`, `promote`, `tui`, `land`, `drain`, `resume`,
`migrate`, and `clear`. Worker and broker verbs used to detach or validate an admitted process are
internal interfaces, not alternate user workflows.

## Machine state and ownership

All repositories for one user share a default state directory:

```text
${XDG_STATE_HOME:-~/.local/state}/agcoord
```

`AGCOORD_STATE_DIR` overrides that location. `--state-dir` overrides it for one command and
is useful for tests or a deliberately isolated coordinator. The state path is independent of
the current checkout, so two unrelated repositories converge on one broker while retaining
different stable repository and worktree identities.

The state directory, spool, lock, broker diagnostics, run logs, and transient sidecars are
owner-only, and the spool is private to the broker. Clients never open `queue.sqlite3` or
`broker.lock`: they submit, observe, and inspect by running the broker's own commands, so
the spool's generation, its live owner, and any durable drain are answered by the one
component that defines them and every refusal carries a stable broker code. An ownership
lock elects exactly one broker. Simultaneous first clients either join that owner or fail
without an accepted row; they never create two supervisors for the same spool. An unmanaged development configuration lets the first ordinary client start the
explicitly selected native executable as a detached owner on demand. A production managed
configuration instead asks systemd to start the installed long-lived user service; clients
never spawn that broker directly. Closing the submitting terminal does not cancel accepted
work. Concurrent first clients converge on the same ownership lock; a loser joins the exact
compatible owner instead of starting a second supervisor.

An unmanaged broker may exit after the queue is empty and idle; the managed user service does
not. Durable history and logs remain, and a later unmanaged client or systemd starts a
replacement owner against the same spool. An unclean restart observes
the recorded process identity before classifying a live job; it never reruns an already
spawned command merely because the old broker disappeared. An exception that ends the broker
does not request cancellation or signal live process groups: ownership is released so a
replacement can adopt each worker whose recorded PID and process-start token still match.
A graceful stop — SIGTERM or SIGINT, which is what `systemctl --user stop` and `restart` send —
drains instead of cancelling. The owner stops admitting work, leaves queued rows for the next
owner, keeps observing running jobs and granting their child CPU leases, and releases ownership
once the workers finish. Batch followers waiting only for a deferred log keep their durable
cancellation requests for the replacement owner. If jobs are still running when `stop_grace`
elapses, or when a second stop signal arrives, the owner ends each one that is not publishing as a complete process group and
records it `interrupted` with exit status 125 and failure reason `broker-stopped`, so its agent
can tell an operator stop from a verdict and submit it again. A publishing land or retained
merge is never interrupted; the owner waits for its authoritative result. A caller's own
`agc cancel` during a stop still records `cancelled`.

Once no job is running, and before it exits after a stop or a completed drain, the managed
service's broker waits up to 60 seconds for the other processes still in its own cgroup, and
keeps answering clients meanwhile. Overflow executors run in that cgroup, so such a process is
usually the cleanup an executor handed off to delete the remote job of a run that was just
stopped or finished (see the [stop budget](#stop-budget)). A local job that claims a resource
bound to the `cgroup-v2` backend runs in a cgroup of its own, which the broker neither waits for
nor reports; a process that another local job moved out of its process group stays in the
broker's cgroup and is waited for too. The managed unit uses `KillMode=mixed`: as soon as the
broker has exited, the service manager kills every process still in the unit, so exiting first
would leave that remote job running until its provider's own limit ends it. Further stop
signals do not shorten this wait. The broker writes the processes it waits for to the
service's journal, each with its command, since each may be a remote job's cleanup. If any is
still running after the 60 seconds, the broker writes an `AGCoord: incident:` line that names
each one and exits without them. A broker that a client started never waits: no service
manager ends what it leaves, so it exits at once and lets go of the state directory, as a host
install after `agc drain` requires.

A land worker reports its final overall status durably while its row is still running. After
an unclean owner loss, a replacement preserves the live worker's lane and resources, never
reruns its gate, waits for the exact process group to disappear, reclaims scratch, and then
exposes the reported passed or typed-failed result. If the worker disappears before it can
report a result, `interrupted` is the only safe terminal classification.

If systemd recreated the broker service's delegated cgroup root after every recorded worker
using the old root disappeared, the replacement abandons only its private recovery metadata
for that old root, records the dead rows `interrupted`, and prepares later work under the new
root. The decision comes from the owner record, not from the rows: a clean stop and start
leaves no running row, yet the recorded root is still gone, and with no recorded worker the
proof holds trivially. It never removes or signals anything in the new root. A matching live worker, or any
other identity mismatch, still refuses recovery rather than treating a reused path as owned.

## Durable maintenance drain

Maintenance closes the submission race before waiting for an idle spool:

```bash
agc --json drain --reason "native host upgrade" >drain-receipt.json
drain_id=$(jq -r '.drain_id' drain-receipt.json)
# Perform owner-locked maintenance while the coordinator remains drained.
agc resume "$drain_id"
```

`drain` takes an immediate SQLite write transaction that creates a durable `draining` marker
and submission guards. The transaction is the linearization point: every competing submission
commits completely before the guard or is refused completely after it. Native clients receive
the stable `broker-draining` code; a direct or older SQLite writer receives
`agcoord-maintenance-draining`. With `--json`, `agc` writes the native-style `code` and `message`
refusal object to standard error. Repeating `drain` while a marker exists retains its original
ID, reason, and start time.

Queued and running rows remain owned work. The broker admits or recovers them, preserves
resource and repository-lane ownership, and lets them reach a durable terminal result. A land
whose authoritative publication transition has committed remains authoritative. `list`,
`show`, `log`, the TUI, and named cancellation remain available while draining; new `run`,
`full`, and `land` submissions and `clear` are refused. A replacement owner may start only to
recover live rows while the state is `draining`. Once no live row remains, the owner commits
`drained` and yields its ownership lock even when configured as a managed service; a drained
spool cannot autostart an ordinary owner.

`agc drain --cancel-queued` cancels every row still queued when the drain takes the write lock.
The guard and cancellations commit together, so an admission that commits first remains running
and every row still queued at that point ends with status `cancelled` and exit status `130`.
Already-running work, including publishing lands, finishes normally. A repeat invocation with
`--cancel-queued` applies the same policy to any rows currently queued under the original guard.
Each cancelled row gets this invocation's `--reason` or the default `maintenance drain`, even
when the existing guard has a different reason. The broker appends the reason to each run log
before committing the cancellations. If a log write fails, the transaction rolls back and notices
already appended describe the attempted cancellation.

The drain receipt contains `state`, `drain_id`, `reason`, `started_at`, `protocol`, `live`,
and `broker_pid`. With `--cancel-queued`, the receipt also reports `cancelled_queued_ids` in
submission order and `cancelled_queued_count` for this invocation. The marker and its SQLite
guards survive client exit, broker crash, host
activation, migration, and rollback. `resume` requires the exact `drain-…` identifier. While
`state` is `draining`, `resume` atomically removes the marker and guards inside an immediate
SQLite write transaction without stopping live rows or displacing the serving owner, cancelling
an unwanted drain before maintenance begins. Once `state` is `drained`, `resume` requires zero
queued or running rows and exclusive owner-lock acquisition so it cannot race an active
maintenance holder. A wrong or stale identifier cannot reopen submissions. Migration and
rollback preserve the current marker across the protocol boundary and never resurrect a marker
already removed by a successful resume.

A normal drain stranded behind a dead or unstartable managed owner may be repaired through
[guarded managed host recovery](native_host.md#guarded-recovery-when-the-outgoing-broker-cannot-drain).
The original drain ID, state, reason, and start time remain durable maintenance
intent. Submission guards stay continuous while the temporary recovery guard admits only its
bound host proof. After verification, recovery atomically restores the original drain;
accepted queued work finishes normally, and the owner yields after the last accepted row
becomes terminal. New submissions remain refused until explicit `resume` with the exact
original drain ID after the intended maintenance succeeds. Repair and proof do not authorize that resume.
Recovery completion and its retry receipt retain the original drain audit rather than always
reporting `open`. Invalid maintenance metadata or live/ambiguous worker identities refuse;
retries never reset proof attempts. Repeating a stranded drain alone cannot make an
unstartable broker progress, and raw spool edits or cancellation of accepted work are not a
repair path.

## Repository lanes and resources

Each submission belongs to a stable repository lane and records its resolved worktree. A
lane preserves publication order without turning one repository's full gate into a lock on
the entire machine:

- `check` is ordinary work. Compatible work overlaps across repositories, worktrees, and
  kinds whenever the declared resources fit.
- `full` is ordinary lane work with a clean exact-head submission requirement and a durable
  receipt. It is not a barrier: checks, other fulls, and lands in other worktrees overlap it
  when their resources fit and the gates name different branches.
- `land` is the only barrier. It is one gate-and-publication barrier in its lane: no other
  land in the lane, and no job from the same worktree, can begin between its preflight, gate,
  and atomic publication. Work from other worktrees of the same repository only competes for
  capacity, except that exact-head gates for the same branch serialize. Retained legacy
  `merge` rows are barriers of the same shape, remain identifiable
  in migrated history, and are not the normal public landing workflow.

### Coordinator-owned gate trees

`full` and `land` run in a reusable detached Git worktree per repository identity and
branch below `<state-dir>/gate-trees/`. Checks continue to run in the submitted checkout.
The broker reserves a branch tree from admission through completion, including pending
setup. A full is still ordinary lane work; only other gates for its branch serialize.
Queued gates report `gate-tree:active:<run_id>` while an admitted gate holds their tree,
and `gate-tree:fifo:<run_id>` while a queued gate ahead of it for the same branch waits.

After attaching the authenticated launcher and its resources, the launcher materializes
and resets the tree with plain `git worktree add --detach` and `git reset --hard <head>`.
It removes nonignored untracked outputs before reuse. Unchanged tracked files keep their
mtimes and ignored build caches survive. The first gate on a branch is cold; ignored
files from the submitter's checkout are not copied. Commands and tools must be available
in the committed tree or through absolute paths and the submitted environment.

Git operations and cache scans run in the forked worker setup path, never in the
single-threaded scheduler. While setup is pending, other lanes and checks remain
admissible, cancellation stops the setup process group, and replacement owners retain
its reservation until that process group is gone. A replacement owner interrupts unfinished
setup with `worker-setup-lost` (exit 125); resubmit the job. Setup has a five-minute deadline.
A setup failure returns exit 125 with `gate-tree-checkout-missing`,
`gate-tree-head-missing`, `gate-tree-setup-failed`, or `gate-tree-capacity`; the run log
contains the detail. Restore the source checkout/head or resolve the reported filesystem
failure, then resubmit. No gate command or publication runs on a setup refusal.

Checks and recovery proof workers do not materialize a gate tree. The broker completes their
setup and releases them during admission instead of deferring setup to a later scheduler tick.

The executed row's `checkout` becomes the prepared gate tree before command release.
`worktree_id` remains the submitter's logical identity, so `--reuse-full` still matches
receipts from that worktree, exact head and command. Workers verify their executed
checkout. Overflow executors start there too and hand off that tree's source; target
synchronization and publication run there without changing the submitter's files or
local branch. Independent clones with the same repository identity reuse that branch tree
by importing the requested commit objects from the current source clone. After synchronization, fetch the pushed branch and reconcile the local
checkout before another submission.

At each gate setup, the spool prunes idle trees whose local branch ref or source Git
repository is gone, then evicts least recently prepared idle trees to retain at most
16 trees and 20 GiB of allocated cache blocks. Active and pending trees are protected;
admission refuses if those prevent eviction or a materialized tree exceeds the budget.
This is a setup-time cache budget, not a runtime filesystem quota: a running gate may
grow ignored artifacts, which the next setup accounts for. Setup/eviction is serialized
under a spool-owned file lock. Before forking a gate launcher, the broker atomically
publishes the active gate paths in `gate-reservations.json`; setup reads that snapshot
under the lock without reopening the broker's inherited SQLite state. Only exact
spool-owned worktree paths are removed; no
repository-wide `git worktree prune` or contributor cleanup runs. When removing a gate tree or
cleaning an unprotected torn entry missing `owner.json`, setup restores owner `0700` permissions on
real directories inside that entry (without following symlinks) and removes `checkout/` before
`owner.json`, while leaving directory permissions inside warm-reused trees untouched.

The broker now has authority to update the source repository's `.git/worktrees` metadata
and its own gate cache. On managed hosts, only the trusted launcher enters the fixed
`/usr/bin/git` helper's `agcoord-gate-git` AppArmor profile; hooks and fsmonitor are
disabled, helper programs transition to admitted restrictions, and submitted Git retains
its ordinary admitted profile.

The client and broker share `config.json` in the state directory.
It holds at most `capacities`, `capabilities`, `bindings`, `cgroup_root`, `cgroup_io`,
`database_timeout`, `land_gate_reuse_max_age`, `land_max_batch_size`, `stop_grace`,
`preempt_after`, `reserve_after`, `max_runtime`, `native_broker`, and `overflow_pools`; invalid JSON, a top-level
value that is not an object,
an unknown key, a section that is not an object, or an empty `cgroup_root` is refused when the
client or broker loads its configuration. When present, `cgroup_io` contains exactly one
nonempty `paths` list of unique absolute strings. `database_timeout` is a positive finite number
of seconds no greater than `2147483.647` (SQLite's millisecond limit) and defaults to `10`.

Only the broker reads the optional **`gate.json`** beside `config.json`, at startup.
This keeps the shared configuration readable by clients pinned to 0.17.1. Use a JSON
object with at most one key, `gate_path`. For example:

```json
{"gate_path": "/opt/tools/bin:/usr/bin:/bin"}
```

This host setting supplies the search path for local gates whose
[environment declaration](#declared-gate-environment) omits `PATH`. Use colon-separated
absolute directories with no empty entries or ASCII control characters. The default is
`/usr/bin:/bin`. Check the effective `gate_path` in `agc list --json`. A repository
cannot set this key.

`land_gate_reuse_max_age` is a finite number of seconds from `0` to `2147483.647`, defaults to
`3600`, and bounds how long a passed `full` receipt may stand in for a land gate; `0` refuses
every reuse on that host even when a caller asks for one. `land_max_batch_size` is either a
positive signed 64-bit integer (`>= 1`) or `null`, defaults to `8` when omitted, and bounds the
adaptive power-of-two batch size ceiling: `1` disables batch claiming so queued lands execute one
at a time, any larger integer clamps the ceiling to the largest power of two `<= land_max_batch_size`,
and `null` removes the configured ceiling so batch size is bounded only by the adaptive failure-rate
curve and ready queue length. `stop_grace` is a finite number of
seconds from `0` to `2147483.647`, defaults to `600`, and bounds how long a gracefully stopping
broker lets running jobs finish before it interrupts them; `0` interrupts them at once.
`preempt_after` is a finite number of seconds from `0` to `2147483.647` and is how long the
first queued job in queue order that lacks only local capacity waits, counted from when it last
entered the queue, before it may [preempt lower-priority checks](#first-fit-admission-and-preemption);
it defaults to `300` seconds, independent of any overflow pool's `wait_threshold`. A `land` and
any [promoted](#promoting-a-queued-run) run do not wait for it.
`reserve_after` is a finite number of seconds from `0` to `2147483.647`, defaults to `900`, and is
how long a job that may overflow waits, counted from when it last entered the queue, before it may
[reserve capacity in one overflow pool](#reserving-one-pool-for-a-starving-job); a promoted run does
not wait for it. An older client or broker refuses a `config.json` that sets this key.
`max_runtime` holds the host's default [time limits](#maximum-runtime-on-this-machine) for jobs
that run on this machine. An
absent file uses `/usr/libexec/agcoord/agcoord-broker`, requires its release trust policy, and
defaults capacity to `jobs=2`.

Only `agc image` reads the optional owner-only **`images.json`** beside `config.json`. Keeping it
separate leaves `config.json` untouched for older clients, older brokers, and broker rollbacks.
Use a JSON object with at most one key, `image_store_limit`: a positive whole number of bytes
(default `21474836480`, 20 GiB) that bounds the disk that
[unpacked repository images](#unpacked-repository-images) use together. Unknown keys, `null`, and
non-positive or non-integer values are refused with `image-config-invalid`.

Likewise, `agc cache` and local-image cache preparation read the optional owner-only
**`caches.json`** beside `config.json`. Use a JSON object with at most one key,
`cache_store_limit`: a positive whole number of bytes (default `21474836480`, 20 GiB) that bounds
the disk that [named repository caches](#named-repository-caches) use together. Unknown keys,
`null`, and non-positive or non-integer values are refused with `cache-config-invalid`.

`agc host config` prints the configuration this host would be given, and writes it with
`--write`; it refuses to replace an existing file without `--force`, because a live owner keeps
the configuration it acquired the spool with. The same derivation writes the configuration an
install creates when a state directory has none: `cpu` and `jobs` from the available
CPU-affinity count, `memory` from `MemTotal` minus a reserve, and a required cgroup-v2 binding
for each of those kinds whose controller is delegated to the broker's slice, so a derived
configuration is never one the broker refuses at startup. `--cpu`, `--jobs`, `--memory`, and
`--reserve` override what is derived, `--cgroup-root` selects the slice to inspect, and
`--tmpfs` with `--tmpfs-inodes` adds the scratch policy, which stays opt-in because its bytes
are charged against the same memory capacity.

```json
{
  "capacities": {"jobs": 4, "cpu": 8, "browser": 1},
  "bindings": {
    "cpu": {"kind": "cpu", "unit": "logical-cpu", "mode": "required", "backend": "cgroup-v2"}
  },
  "cgroup_root": "/sys/fs/cgroup/user.slice/user-1000.slice/user@1000.service/app.slice/agcoord-broker.service",
  "database_timeout": 30,
  "land_gate_reuse_max_age": 3600,
  "native_broker": {
    "path": "/usr/libexec/agcoord/agcoord-broker",
    "allow_development": false,
    "managed_service": true
  }
}
```

`native_broker.path` must be absolute. The default/release policy requires a root-owned,
non-writable-by-group-or-others x86_64 Linux artifact with the supported protocol, version,
implementation, and SHA-256 build identity; host packaging separately audits its static ELF
contract. A current-user-owned release executable is accepted without any flag when its
SHA-256 equals the digest pinned in the client (`native_host_pin.json`), which the client
computes before executing the file; `agc host install --user` places and configures such a
broker. Development from a checkout is explicit: select the absolute regular executable and
set `allow_development` to `true`. That permits only a current-user- or root-owned supported GNU
or musl development build; it does not weaken file, identity, protocol, or live-owner matching
checks. `managed_service=true` is valid only for the installed service's default state directory
and makes autostart call the fixed user unit instead of spawning the binary. Clients never
search `PATH` and never fall back to an unpinned broker.

No environment variable configures capacity, bindings, the delegated cgroup root, or block-I/O
paths or the database timeout; `AGCOORD_STATE_DIR` selects which state directory, and therefore
which configuration file, a client and broker share. A live owner keeps the capacity and
enforcement configuration with which it acquired the spool, so editing those sections changes
the next broker rather than the running one. Each process retains the `database_timeout` it
read when opening the spool; newly started clients or brokers can therefore use an updated lock
wait without changing existing connections.

Schema setup places every current-protocol spool in SQLite WAL journal mode, including an
existing spool the next time a compatible client or broker opens it. Readers therefore do not
block behind an ordinary writer. A live owner also keeps one connection open for as long as
it owns the spool. Closing the last connection to a WAL database checkpoints and removes the
WAL under an exclusive lock that every opening reader must wait behind, so an owner whose own
short-lived connections were the last would stall clients on a slow disk. The configured
timeout bounds each remaining lock wait, and a lock that outlasts it is reported as the
retryable `broker-database-busy`, never as a schema fault. A starting broker applies the same
bound to its whole spool setup, including waits SQLite does not put under the timeout, such as
switching a spool into WAL mode while another connection writes: it repeats the setup until it
succeeds and exits with `broker-database-busy` only once one `database_timeout` has passed;
transient busy or locked results in the broker pump and idle health check are retried, and a
contended best-effort activity heartbeat never changes an already successful public operation
into an apparent failure.

Every job implicitly requests `jobs=1`. Jobs add resources with repeatable
`--resource NAME=UNITS` options. Names are generic machine capabilities such as `cpu`,
`memory`, `browser`, or a project-defined singleton; units are positive integers and the name
must exist in the configured capacity map. Admission requires every request to fit, and
allocation is held until the complete worker process group is gone. A request that can never
fit is rejected rather than left queued forever, unless it allowed overflow and an
[overflow pool](#overflow-pools) offers it. Scheduling does not infer resource use from
labels or commands.

### Maximum runtime on this machine

Every `check`, `full`, and `land` that runs on this machine has a time limit, so a command that
hangs cannot hold its worktree, its repository's lands, and its claims for good. The broker
enforces it; the submitting client need not be running. The limit is, in this order:

1. `--max-runtime SECONDS` on `agc run`, `agc full`, or `agc land` (`max_runtime=` on
   `CoordinatorClient.submit` and `submit_land`);
2. `max_runtime` in `[run]` or `[gate]` of the
   [repository's configuration](#repository-gate-and-resource-defaults);
3. `max_runtime` in the host's `config.json`, an object with the optional keys `run` (checks)
   and `gate` (full gates and lands);
4. `3600` seconds (one hour) for a check and `10800` seconds (three hours) for a full gate or a
   land.

Each value is a whole number of seconds from `1` to `2147483647`; there is no way to switch the
limit off. For example, a host that gives checks 30 minutes and gates four hours has:

```json
{"max_runtime": {"run": 1800, "gate": 14400}}
```

The limit is settled when the job is submitted and stored with the row (`max_runtime`). A
changed `config.json` therefore applies to later submissions, without a broker restart. A broker
that starts on a spool of an earlier release gives each live row without a limit the host's
default for its kind. Clients and brokers older than this key refuse a `config.json` that has it,
so add it only after every one of them is upgraded.

The time counts from the job's start (`started_at`), not from its submission, and starts again
when a preempted check runs again. Preparing a [local image](#running-local-jobs-in-an-unpacked-image-agc-run-local-image)
counts, because it happens after the start.
When the limit is reached, the broker writes a line to the job's log and stops the job as it
stops a cancelled one: the whole process group receives SIGTERM, and SIGKILL two seconds later if
anything is left; a job in a cgroup is killed there. Once every process is gone the broker
releases all claims, and the row ends `failed` with exit status `124` and
`failure_reason=runtime-exceeded`. Jobs that waited for its worktree or its claims start on the
next pass. A stopped job is not run again. An `agc cancel` that arrives while it stops wins, and
the row ends `cancelled`.

Three cases differ:

- **Publishing.** A land in its `publishing` phase is never stopped for its limit, as it is never
  cancelled: its gate has passed, and its forge request is allowed to finish. A retained `merge`
  only publishes and has no limit.
- **Land batches.** A [batch leader](#batching-and-bisecting-queued-lands) runs one gate after
  another for its members, so the time starts again with each gate, and the longest limit among
  the active members applies. When one gate reaches it, the batch ends: a member already published
  stays published, and if nothing was published the other members return to the queue at their
  original place and get gates of their own.
- **Overflow pools.** A job placed in an [overflow pool](#overflow-pools) follows the pool's own
  `max_runtime`, counted from its remote start, and ends with
  `failure_reason=overflow-runtime-exceeded`. The limit described here applies again if the job
  returns to the queue and starts on this machine.

`stop_grace` is a different bound: it is how long a broker that was told to stop lets running
jobs finish. A job that reaches its limit during that time is still stopped for it.

### First-fit admission and preemption

Admission is first fit. On each pass the scheduler walks the queue in submission order, across
all repositories and row kinds, after any runs an operator
[promoted](#promoting-a-queued-run), and starts every queued job whose blockers are empty: its
repository lane and worktree allow it, this machine offers the runtime and capabilities it
needs, and each resource it claims fits beside the claims that are already running. A blocked
job—waiting for a land, for its worktree, or for capacity—never holds back a later job that
fits; only lands keep submission order among themselves and behind earlier same-worktree work,
except that a land [passes one that waits only for its own worktree](#lands-and-busy-worktrees).
No capacity of this machine is reserved for a waiting job
([one overflow pool](#reserving-one-pool-for-a-starving-job) may be). Thus an eight-CPU host can overlap requests for six
and two CPUs, or four requests for two CPUs, without a preselected “two jobs at four CPUs each”
partition, and a job that is short of one resource leaves the others in use by later jobs.
`jobs` remains an independent concurrency ceiling and does not replace CPU, memory,
temporary-storage, or disk claims. A queued job reports what blocks it in `blocked_by`:
`repository:*` and `gate-tree:*` for its lane, `runtime:local` or `capability:<name>` for an
exclusion from this machine, `resource:<name>` for each claimed resource that is short,
`backoff:<pool>` for each [overflow pool](#overflow-pools) that has room for it but is in
[capacity backoff](#capacity-backoff), `budget:<pool>` for each pool whose remaining daily
budget alone keeps it from being placed there, `reservation:<pool>:<run>` for a pool whose free
capacity is [reserved](#reserving-one-pool-for-a-starving-job) for an earlier job, and `excluded-pool:<pool>` for each pool its
runtime selector allows that it may no longer be placed on because a placement there
[failed before start](#overflow-pools).
These blockers appear in `agc list --json`, `agc show`, and the TUI's selection and detail
views.

`blocked_by` is a flat summary. `blocked_by_options` says exactly what would start the job: a list
with one `{"pool", "shape", "missing"}` object for each runtime that could ever run it, `local`
first and then the pools in configured order. The job may start as soon as **any one** entry misses
nothing; within an entry **everything** in `missing` must clear. `shape` is the runtime's closest
[execution shape](#overflow-pools) (`host` for `local`). `missing` holds the names of short resources
or quota buckets, and these conditions:

| Entry in `missing` | What must clear |
| --- | --- |
| a bucket name, such as `cpu` or `family:c3d:cpu` | Running work must release units of it. |
| `budget` | The pool's daily budget must have room for the shape's worst case. |
| `reservation:<run>` | That earlier job must start, or leave the queue. |
| `wait-threshold` | The job must have waited the pool's `wait_threshold`. |
| `capacity-backoff`, `pool-unavailable` | The pool must accept placements again. |
| `repository:*`, `gate-tree:*` | As in `blocked_by`; every entry repeats them. |
| `preemption:<run>`, `local-image-prepare:<run>` | As in `blocked_by`; only under `local`. |

A pool the job is excluded from has no entry. `agc show` (`Options:`) and the TUI condense the list
for a job that has a pool among its options: first what every option needs, then the option with
the fewest other needs, for example
`every option needs cpu; shortest batch/c3d-standard-8 needs family:c3d:cpu (2 options)`. The
[technical report](placement_csp.md#waiting-is-an-or-of-ands) derives the form and defines
“closest”.

The broker observes running jobs on every tick, but walks the queue again only when that could
start, place, or preempt something: after any committed change to the spool from any process (a
submission, a cancellation, a job ending or being requeued, a child CPU lease, a pool's state, a
recovery), after the broker delivers a preemption stop, and when a time threshold that the
last pass found pending comes due (`preempt_after`, an overflow pool's `wait_threshold` or
`probe_after` cooldown, its budget day rollover, `reserve_after`, or a preemption's stop bound). Those thresholds
are measured on the wall clock, so the broker also walks the queue at least once a minute: a
threshold that came due while the machine was suspended acts within a minute of its resuming.
A pass that started nothing is otherwise not repeated, so an idle broker costs the same however
many jobs wait. The exception is a guarded recovery: while one is active the broker walks the
queue on every tick, because the proof helper on disk also decides admission, and an idle
broker's cost then grows with the queue. Each pass applies the rules here unchanged, so this
changes when the queue is walked, not which job starts.

First fit keeps the machine busy, but by itself it lets one job wait indefinitely: a job that
needs a large share of one resource stays short while later, smaller jobs keep fitting.
Preemption shortens that wait when the later work is checks, which can be stopped and run
again. It does not bound the wait; see [the starvation gap](#the-starvation-gap) below.

- **The starving job.** Only one queued job may preempt at a time: the first job in queue
  order (submission sequence across all repositories, after any
  [promoted](#promoting-a-queued-run) runs) that is blocked by `resource:*` shortages alone
  and whose complete claim fits this machine when idle. A job that also waits on its repository
  could not start even with the capacity, and a claim accepted only because an overflow pool
  offers it can never run here, so neither preempts anything.
- **When.** The starving job may preempt once it has been queued for `preempt_after` seconds,
  fractions included, counted from when it last entered the queue: its submission, or the moment a preemption
  returned it to the queue. A check that was just requeued therefore waits the whole
  `preempt_after` again before it may stop other checks in its turn. A `land` and any
  [promoted](#promoting-a-queued-run) run (`land`, `full`, or `check`) do not wait: a `land` holds
  up every later landing in its repository and a promoted run was placed ahead by an operator,
  so either may preempt immediately (0 seconds wait) as soon as it is the starving job and its
  non-capacity blockers have cleared.
- **Overflow first.** In every pass the broker first admits everything that fits here, then
  places jobs in [overflow pools](#overflow-pools), and only then preempts. A starving job that
  a pool can take now is placed there instead, even if `preempt_after` has elapsed, while the
  default `preempt_after` (`300` seconds) stays independent of overflow `wait_threshold`.
- **Victims.** Victims are running `check` jobs on this machine that stand strictly behind the
  starving job in queue order: for an unpromoted starving job, unpromoted checks submitted after
  it; for a promoted starving job, every unpromoted check (including checks submitted before it)
  and any check promoted after it, never a check promoted ahead of it. Eligible victims are
  ordered lowest priority tier first—unpromoted checks before later-promoted checks, and
  later-promoted checks before earlier-promoted checks—and within the same tier youngest running
  attempt first (`started_at` descending, then submission `sequence` descending) so the least work
  in flight is restarted. They are taken in that order until their claims cover every shortage; a
  victim whose claim is not needed after all is then spared in reverse order (highest priority and
  earliest started first), so the stopped set is minimal. When no set of victims would let the
  starving job fit, nothing is preempted and it keeps waiting. A `land`, a `full`, and a retained
  `merge` are never victims, because they hold barriers or produce reusable receipts. Neither is a
  job placed in an overflow pool, a check submitted with `--no-preempt`, or a check that was
  already preempted twice, which bounds how often one job is restarted.
- **Stopping and requeueing.** A victim is stopped exactly like a cancelled job: its process
  group or cgroup is signalled, it keeps its claim until every descendant is gone, and its
  scratch and enforcement state are reclaimed. While it is being stopped the row stays
  `running` with `cancel_requested` set and `failure_reason` `preempted`. Instead of becoming
  terminal it then returns to `queued` with its original sequence, creation time, and submitted
  environment, a fresh resource receipt, and `attempts` raised by one; `preempted_by` names the
  job it was stopped for. Its log receives the line
  `AGCoord: preempted by <run> at <time>, attempt <n>; requeued at its original position as attempt <n+1>`,
  and the next attempt appends to the same log. The client that submitted the check keeps
  waiting and receives the final attempt's status. A caller's own `agc cancel` during the stop
  wins: the job ends `cancelled`.
- **A victim that passes first.** A victim whose command passes on its own before the broker
  has delivered any stop to it keeps that verdict: the requested stop is withdrawn, the row ends
  `passed`, and it is not run again. A victim that fails in that window is requeued like any
  other, because the requested stop may have caused the failure: its
  [child CPU leases](#child-cpu-leases-for-parallel-tools) are cancelled as soon as the stop is
  requested.
- **A victim that is not reclaimed.** A victim is requeued only when everything its attempt
  held was reclaimed cleanly, judged by the final state of each enforced resource: the outcome
  of the last cancel, finish, or cleanup step its backend recorded for it. A cancel that gave up
  waiting for a cgroup to empty, followed by a clean finish and cleanup, counts as clean; the
  victim is requeued and its log, and the broker's diagnostics, receive
  `AGCoord: incident: the cancel of <victim> for the preemption requested by <run> failed (<backend> <resource>: <code>); the attempt was reclaimed cleanly afterwards, so <victim> is requeued`.
  If that last step failed instead, for example because a cgroup leaf is still populated when it
  is to be removed, the row ends `interrupted` with exit status 125 and `failure_reason`
  `preemption-reclaim-failed`, its resource receipt keeps the failed events, and its log receives
  `AGCoord: preempted by <run> at <time>, attempt <n>; not requeued, because the resources of that attempt were not reclaimed cleanly (preemption-reclaim-failed)`.
  Like a cancelled job whose cleanup fails, the row releases its claim at that transition,
  although the host may still hold what was not reclaimed; the receipt says what that is.
- **What waits while victims stop.** From the moment a preemption is requested until its
  victims are gone, a job queued behind the starving job in queue order is not admitted here if
  admitting it would leave the starving job unable to fit once the victims are gone: for some
  resource both claim, the units held now, the stopping victims included, plus both claims exceed
  the capacity. Such a job reports `preemption:<starving_run_id>` in `blocked_by`, so the capacity
  being released reaches the starving job. A lower-priority job that claims nothing the starving
  job claims, or that fits beside it, and every job ahead of the starving job in queue order is
  admitted as usual, and a waiting job may still be placed in an overflow pool.
- **A victim that does not stop.** If a victim is still present five seconds after the owning
  broker first delivered its stop (its first signal, or the kill of its cgroup), the broker
  abandons that preemption. The five seconds run from that delivery, not from the request, so a
  replacement broker that completes a request its predecessor made gives the victim the whole
  bound. Later jobs stop waiting behind the abandoned preemption, and the victim keeps its claim
  until its processes are really gone, so nothing is admitted into its claim while any of them
  still runs. The broker records
  `AGCoord: incident: <victim> was still running 5 seconds after it was told to stop for the preemption requested by <run>; …`
  in the victim's log and in its own diagnostics. The victim is still requeued once it
  disappears, and the starving job may preempt other checks meanwhile.

A requested preemption is durable. A replacement broker adopts the live victim, stops it,
requeues it, and only then admits the starving job. So that a preempted check can restart
unchanged, the broker keeps the submitted environment of a running check that may still be
preempted in the owner-only spool until that attempt ends. It keeps none for a job that is
never a victim, and a starting broker discards any environment or requested stop it finds kept
for a row that is not running.

A check that is safe to run twice is not necessarily safe to restart after it was killed. A
victim's attempt is ended by `SIGTERM`, then `SIGKILL` after two seconds, or by the kill of its
cgroup, so it can leave behind state that a clean finish would have removed, such as a stale
`.git/index.lock`, and its next attempt starts in that state. Submit a check that is not safe
in either sense with `--no-preempt`.

#### Promoting a queued run

Submissions are first in, first out, and nothing in a submission changes that. When a queued run
must go first, for example a fix that unblocks the gates behind it, an operator can move it
without cancelling anything:

```bash
agc promote <run-id>
```

A promoted run stands ahead of every queued run that was not promoted. Several promoted runs
keep the order in which they were promoted, so a later promotion never overtakes an earlier one.
Promoting a run that is already promoted succeeds, changes nothing, and reports the original
`promoted_at`. A promotion cannot be withdrawn, and it lasts while the run lives: a promoted run
that returns to the queue, for example a preempted check, stands ahead again.

Promotion puts the run ahead in queue order everywhere that order counts: starting here,
placement in an [overflow pool](#overflow-pools), a repository's lane, the candidates of a
[land batch](#batching-and-bisecting-queued-lands), and
[preemption](#first-fit-admission-and-preemption):

- A promoted run still waits for its repository lane, its worktree, a running land's barrier, its
  branch's gate tree, and capacity, and reports them in `blocked_by`. Once its non-capacity
  blockers clear, it goes before the queued runs behind it, and an older queued land in the same
  lane waits for it.
- Capacity of this machine is never reserved or held back for it (pure preemption only); if it may
  overflow, it may at once [reserve one pool](#reserving-one-pool-for-a-starving-job). While it does not fit,
  other runs that fit still start, except under the temporary preemption hold while its chosen
  victims are stopping.
- Once its non-capacity blockers have cleared and it lacks only local capacity, a promoted run
  (`land`, `full`, or `check`) waives `preempt_after` and may immediately preempt running local
  `check` jobs behind it in queue order—including older unpromoted checks submitted before it and
  checks promoted after it—preferring unpromoted checks before later-promoted checks and, within
  a tier, the youngest running attempt first (`started_at` descending, then submission `sequence`
  descending). Stopped checks return to the queue at their original sequence and run again.
- It never displaces a `land`, a `full`, a retained `merge`, a job placed in an overflow pool, a
  check submitted with `--no-preempt`, a check already preempted twice, or a running check
  promoted ahead of it. If running unstoppable work prevents it from fitting, nothing is
  preempted and the promoted run keeps waiting under
  [the starvation gap](#the-starvation-gap).

Only a `queued` run can be promoted. A running or finished run is refused as
`broker-run-not-queued`, and an unknown ID as `broker-run-unknown`; the command then exits `2`
and changes nothing. A land that a batch has already claimed counts as running. A running broker
of an earlier release would ignore the new order, so the command is refused as
`broker-promotion-unsupported`: upgrade the broker first.

The broker records the promotion in the run's row, so it survives a broker restart and stays in
history. `promoted_at` in `agc show --json`, `agc list --json`, and `agc promote --json` is the
time of the promotion, or null. `agc list` shows a waiting promoted run as `queued (promoted)`,
`agc show` prints a `Promoted:` line, and `agc tui` marks its state `queued ↑` and shows the time
in the selection and modal detail. Rows accepted by an earlier release have no promotion.

Promotion is for operators. An agent should not promote its own run unless it was asked to: if
every submitter does it, the queue is first in, first out again.

#### Lands and busy worktrees

A land shares its worktree with no other job, so a check or a full gate that runs in worktree A
holds up a land of worktree A. It never blocks a land of worktree B directly: jobs of other
worktrees do not count against a land, apart from exact-head gates of the same branch.

The lands of one repository start in queue order, and a land that waits for its own worktree does
not hold up the others. A later land passes it when all of these hold:

- the two lands have different worktrees and different branches;
- running checks or full gates in the earlier land's worktree, together with the capacity they
  hold, are the only thing the earlier land waits for.

The earlier land keeps its place. As soon as its worktree is free it is again the next land of
the repository, ahead of every land behind it, and it starts when the land that passed it ends.
A land that waits for anything else, such as capacity held by other jobs, a capability, or an
earlier job queued for its worktree, still holds up the lands behind it, as `repository:*:fifo:*` in their
`blocked_by`. Two lands of one repository never run at the same time.

A job that hangs in a worktree frees it at its
[maximum runtime](#maximum-runtime-on-this-machine).

#### The starvation gap

Preemption never stops a `land`, a `full`, a `merge`, a job placed in an overflow pool, a check
submitted with `--no-preempt`, a check that was already preempted twice, or a running check ahead
of the starving job in queue order (an earlier-promoted check, or an older check ahead of an
unpromoted starving job), and admission holds nothing back for a waiting job—even a
[promoted](#promoting-a-queued-run) one. A job whose shortage can be covered only by such
unstoppable work may therefore wait indefinitely, for as long as such work keeps starting. For
example, on a host with four CPUs, a check—or a promoted land—that claims all four waits for as
long as two-CPU `full` jobs from other repositories keep overlapping one another, because one of
them always holds two CPUs and none of them is ever stopped. AGCoord accepts this gap rather than
idling capacity for a job that cannot start yet; such a job starts once that work stops arriving,
or earlier in an [overflow pool](#overflow-pools) when its submitter allowed overflow, where
[a reservation](#reserving-one-pool-for-a-starving-job) protects it.

### Resource bindings and enforcement

Capacity and enforcement are separate contracts. An unbound name is always a generic
`admission-unit`, even when it is spelled `cpu`, `memory`, or `disk`: AGCoord schedules it but
does not claim to have constrained or measured the process. Bind selected capacity names before
the broker starts with the `bindings` section of `config.json`:

```json
{
  "bindings": {
    "cpu": {
      "kind": "cpu",
      "unit": "logical-cpu",
      "mode": "required",
      "backend": "cgroup-v2"
    },
    "memory": {
      "kind": "memory",
      "unit": "bytes",
      "mode": "required",
      "backend": "cgroup-v2"
    },
    "memory_pressure": {
      "kind": "memory-high",
      "unit": "bytes",
      "mode": "required",
      "backend": "cgroup-v2"
    },
    "swap": {
      "kind": "swap",
      "unit": "bytes",
      "mode": "required",
      "backend": "cgroup-v2"
    }
  }
}
```

A binding contains exactly `kind`, `unit`, `mode`, and `backend`, plus an optional `exec` on a
`tmpfs` binding (see [bounded tmpfs scratch](#bounded-tmpfs-scratch)). The supported typed pairs are
`cpu/logical-cpu`; `memory`, `memory-high`, `swap`, `tmpfs`, or `storage` with `bytes`;
`io-bandwidth` with `bytes-per-second`, `read-bytes-per-second`, or
`write-bytes-per-second`; `io-operations` with `operations-per-second`,
`read-operations-per-second`, or `write-operations-per-second`; `io-weight/weight`;
`inodes/inodes`; and `processes/processes`. `generic/admission-unit` remains available for an
explicitly typed admission-only resource. `admission-only` requires a null backend,
`best-effort` runs when its backend or unit is unavailable but records that it was not applied,
and `required` fails the row with exit status 125 and
`failure_reason=resource-enforcement-failed` before releasing the blocked worker launcher. A
binding does not create capacity; its name must still be present in the `capacities` section
before a job can request it.

Backends expose a sanitized capability probe and the idempotent lifecycle `prepare`, `attach`,
`usage`, `finish`, `cancel`, and `cleanup`. Attach happens before user code can start; usage,
finish, cancellation, and cleanup remain owned by the broker. The core currently defines this
backend-neutral seam, a Linux cgroup v2 lifecycle backend, and a Linux project-quota scratch
backend. Controller values, provisioned filesystems, process-specific adapters, and executors
remain separate implementations; a configured backend is never silently treated as successful.

### Overflow pools

An overflow pool extends this machine's capacity with capacity somewhere else: another machine
the operator owns, or a machine a cloud provider creates for one run. The coordinator core does
not know which. A pool is only a name, its own capacities and runtime capabilities, an optional
privileged-container flag, and an *executor* command; reaching the other machine is the
executor's job, so provider-specific behavior stays in adapters.

`local` and `overflow_pools` share one unified runtime capability model. The host runtime is
always named `local` (`"privileged": false`, native host execution with no local container
runtime). When the broker starts, it probes whether an admitted local process can create an
unprivileged user namespace (exercising `/usr/bin/bwrap` when installed, under the admitted AppArmor
profile when confined) to advertise `"userns"` and `"bwrap"` natively, and separately probes the
managed `agcoord-image` (writable overlay sandbox) and opt-in `agcoord-image-bwrap` (nested
static `/usr/bin/bwrap`) entrypoints for `--local-image` runs, merged with any optional top-level
`"capabilities"` list in `config.json`. Native `local` capability `"userns"` is never exposed
inside `--local-image` runs; `--local-image` runs expose `"bwrap"` only when the host explicitly
opted in with `--enable-local-image-bwrap`.

Pools are the ordered `overflow_pools` list in `config.json`, and like every other section they
are frozen when the broker starts:

```json
{
  "capacities": {"jobs": 8, "cpu": 16},
  "capabilities": ["kvm"],
  "overflow_pools": [
    {
      "name": "workstation",
      "capacities": {"jobs": 2, "cpu": 32},
      "executor": ["run-on-workstation"],
      "wait_threshold": 120,
      "max_runtime": 3600,
      "privileged": true,
      "capabilities": ["kvm"]
    },
    {
      "name": "cloud",
      "capacities": {"jobs": 4, "cpu": 64},
      "max_claim": {"cpu": 16},
      "executor": ["run-in-cloud"],
      "wait_threshold": 300,
      "max_start_wait": 900,
      "max_runtime": 3600,
      "budget": {"cpu_hours_per_day": 100, "rollover_utc": "08:00"},
      "cpu_hour_price": 0.034
    }
  ]
}
```

Each pool has only these keys. `name` follows the resource-name rules, is unique, and may not
be `local` (reserved for the host runtime). `capacities` lists every named quota bucket the
pool tracks (such as `jobs`, `cpu`, `memory`, or per-family buckets like `family:c3d:cpu`) as
positive integers. `shapes` is an optional non-empty list of execution-shape objects
`{"name", "supply", "consume", "cost", "capabilities"?}` defining per-job resource ceilings
(`supply`), pool bucket deductions (`consume`, either a non-empty bucket map referencing keys
in `capacities` or `"pass-through"`), non-negative numeric selection `cost` (tie-broken by
pool priority and shape order), and optional extra shape `capabilities`; see the
[constrained-placement CSP report](placement_csp.md) for the exact formulation and worked
examples. When `shapes` is omitted (on `local` or an overflow pool), the broker synthesizes
one continuous pass-through `"host"` shape (`cost = 0.0`) whose `supply` is `capacities`
bounded by `max_claim` and whose `consume` deducts the job's claimed resources directly
(`jobs` defaulted to `1`). `max_claim` is optional (valid only when `shapes` is omitted) and
gives, per listed resource, the largest amount one job may claim there; a job above it skips
this pool and is offered to the next one. `executor` is a non-empty command.
`wait_threshold` is whole seconds, default `0`. `max_runtime` is required positive whole
seconds and bounds the command once it is running. `max_start_wait` is optional positive whole
seconds and bounds the wait from placement until the command is running; it defaults to `900`,
or to `max_runtime` when that is shorter ([start wait and runtime](#start-wait-and-runtime)).
`privileged` is an optional boolean, default `false`; setting `"privileged": true` marks the
pool's containers as privileged and automatically implies both the `"userns"` and `"bwrap"`
capabilities without requiring manual duplication (and any pool advertising `"userns"`
automatically advertises `"bwrap"` as well). Privileged pools remain eligible for ordinary overflow
jobs—no per-job permission flag is required to land on one. `capabilities` is an optional list of
unique capability names following the resource-name rules (as is top-level `"capabilities"` for
`local`). `budget` is optional: `cpu_hours_per_day` is a positive number and `rollover_utc` is
the `HH:MM` UTC time at which a new budget day begins, default `00:00`. `cpu_hour_price` is an
optional non-negative number that clients may use to display an estimated cost; the broker never
enforces anything with it. `failure_threshold` is an optional positive integer (default `3`)
giving how many consecutive pre-start executor failures mark the pool unavailable, and
`probe_after` is optional positive whole seconds (default `300`) giving the cooldown before an
unavailable pool admits one automatic recovery probe job. Both `local` runtime metadata and pool metadata are published in the
broker's ownership handshake. An invalid capability list or pool is `broker-config-invalid`. To add
or update `overflow_pools` on an already-running managed host without disrupting active work or
overwriting existing pools with `agc host config --write --force`, follow
[updating configuration and overflow pools on a live host](native_host.md#updating-configuration-and-overflow-pools-on-a-live-host).

A job submitted with `agc run`, `agc full`, or `agc land` is eligible for overflow by default
when its checkout contains `.agcoord/overflow.json`. Pass `--no-overflow` to keep a job on this
machine, for example when it needs local files, tools, or ignored state. Pass `--overflow` to
require a valid repository declaration. These options are mutually exclusive. Repeat
`--require-capability NAME` to require runtime capabilities (such as `userns`) and repeat
`--runtime NAME` (`local` or configured pool names) to restrict which runtimes may run the job;
`CoordinatorClient.submit` and `submit_land` expose `require_capabilities` and `runtimes`. No
per-job privilege selector exists: jobs request capabilities or runtimes, and pool configuration
remains the single source of truth for container privilege. Submission fails closed before
queuing when an identifier or runtime is unknown, when selecting only overflow runtimes
conflicts with `--no-overflow` or lacks a valid `.agcoord/overflow.json`, or when no single
allowed runtime offers every requested resource and capability together. A pool with a `budget`
counts as such a runtime only when at least one eligible execution shape's worst-case
reservation—charging the chosen shape's provisioned CPUs (`consume.cpu`, not raw `claim.cpu`)
across `max_start_wait + max_runtime`—fits the pool's whole daily budget, since no budget day
could place it otherwise; when only such pools would offer the claim, the refusal names each
of them with the reservation and the budget, for example, for a pool with a 24 CPU-hour
budget, `overflow pool cloud can never hold this claim: it reserves 25 CPU-hours (20 CPUs for
the 900-second start wait plus the 3600-second runtime), more than the pool's daily budget of
24 CPU-hours`. A retained `merge` never overflows.

This machine is always preferred when `local` is an allowed runtime and holds every required
capability. In each scheduling pass the broker first admits everything that fits locally. Rows
excluded from `local` by `--runtime` or `--require-capability` report `runtime:local` and/or
`capability:<name>` in `blocked_by` and never preempt local work. Next, the broker
takes the earliest queued job that allowed overflow, is blocked only by `resource:*`,
`preemption:*`, `runtime:local`, `local-image-prepare:*`, and/or `capability:*` reasons, and
has been queued for at least a matching pool's `wait_threshold`, and places it onto the
lowest-`cost` feasible `(pool, shape)` pair (tie-broken by configured pool order and shape
order) that is allowed by `--runtime`, that the job is not excluded from after a pre-start
failure there (below), whose shape supplies every requested resource and capability, and whose
pool has room for the shape's `consume` vector and enough daily budget for `consume.cpu`. Lane and barrier rules are unchanged: a placed job
still counts as active work in its repository and worktree, and a job waiting for a land or for
its worktree never overflows around it. For an eligible job, a claim larger than this machine's
capacity or requiring a capability `local` lacks is accepted at submission when one allowed pool
satisfies both the complete resource claim and every required capability together, and reaches
that pool by the same rule. With `--no-overflow`, claims and capabilities must fit `local`.
A job that waits behind an in-flight
[preemption](#first-fit-admission-and-preemption) may overflow after that threshold:
placement consumes the pool's capacity rather than local capacity, so it does not delay the job
the preemption serves. A starving job preempts local checks only when no pool can take it. Pool
allocations are excluded from local shortages, and a job placed in a pool is never a preemption
victim, while its repository and worktree exclusions still apply.

A placed job's row moves to `running` with its `pool` and `placement_shape` set. Its worker on
this machine is `EXECUTOR... -- COMMAND...`, started in the executed checkout (the gate tree
for `full`/`land`) with the usual admission environment (after stripping any caller-supplied
`AGCOORD_OVERFLOW_*` variables and `AGCOORD_PLACEMENT_SHAPE`) plus `AGCOORD_OVERFLOW_POOL`,
`AGCOORD_PLACEMENT_SHAPE` (the chosen shape's `name`, `"host"` when `shapes` is omitted; unset
on `local` runs), `AGCOORD_OVERFLOW_MAX_RUNTIME` and `AGCOORD_OVERFLOW_MAX_START_WAIT` in
seconds, `AGCOORD_OVERFLOW_RESOURCES` (the claim as a JSON object), `AGCOORD_OVERFLOW_CONTRACT`
(the row's `resource_contract`, which gives each claim's kind and unit), and
`AGCOORD_OVERFLOW_PRIVILEGED` (`1` when placed onto a `"privileged": true` pool, `0` on an
unprivileged pool; unset on `local` runs). Variables a submission reserves for a run on this
machine, such as the workstation key described under [GCP result cache](#gcp-result-cache), are
added only to a job admitted locally and never reach a placed job's executor. The executor runs
the command on the pool's machine, relays its output, and exits with its status; that exit
status, the log, and cancellation are those of any other worker, so stopping the job signals the
executor's process group and the executor must stop the remote run. The built-in executors act
on that signal at once, even during a wait of their own (between checks of a Google Cloud job,
or between the SSH executor's `running` reports) and even when it arrives just as the wait
begins.

Executors separate build-context failures, pre-start failures, and post-start losses:

- **Exit status `122` (`EXIT_BUILD_CONTEXT_FAILED`):** writing the working tree's build context
  failed before the remote command started—for example, a file in the working tree could not be
  read, or a tracked file was missing for a run bound to an exact head. The job ends `interrupted`
  at once with exit status `125` and `failure_reason=overflow-build-context-failed`, without
  counting a pre-start failure against the pool or excluding the job from it; for a `land`
  nothing is published and no gate verdict is claimed, while innocent batch followers return to
  `queued`. A command that already reported `running` and then exited `122` keeps its own `failed`
  verdict and exit status `122`.
- **Exit status `123` (`EXIT_NOT_STARTED`):** nothing started remotely—for example, image build or
  push failed, registry or cloud authentication failed, job submission failed, the remote job
  ended before ever entering a running state, or the pool's `max_start_wait` stopped the executor
  before the provider accepted the job (no `submitted` or `scheduled` stage was reported). A start
  wait that runs out after the provider accepted the job is not a failure: see
  [capacity backoff](#capacity-backoff). Because user code never ran, the broker returns the job
  to `queued` at its original `sequence` (preserving queue position), releases the pool placement
  and budget reservation with zero CPU-seconds charged, and records one pre-start return on the
  job. The job is also excluded from that pool: it is never placed there again, because the
  failure may belong to the job rather than the pool (an image the destination cannot receive,
  say), while it stays eligible for this machine and every other pool it may use. While
  queued it reports `excluded-pool:<pool>` in `blocked_by`, and the pool's `waiting` claims
  leave it out. Exclusions are kept in the spool, so they survive a broker restart, and are
  forgotten when the job ends. Up to `3` pre-start returns per job are allowed; a fourth
  pre-start failure ends the job `interrupted` with exit status `125` and
  `failure_reason=overflow-not-started` so no job can loop forever. A pre-start failure that
  leaves the job no runtime it may use (`local` is not allowed or can never hold its claim or
  capabilities, and every allowed pool that could hold it has excluded it) ends it the same way
  at once, with a log line naming the pools it is excluded from. A start wait that runs out
  after the provider accepted the job ([capacity backoff](#capacity-backoff)) excludes nothing,
  and neither does a failure after the job started.
- **Exit status `125` (`EXIT_NO_VERDICT`):** either a static job-specific refusal (such as a
  required claim the target cannot enforce) or a failure after the remote job may already have
  started (such as a lost connection or preempted machine). The job ends `interrupted` with
  `failure_reason=overflow-executor-failed` rather than `failed`, and for a `land` nothing is
  published and no gate verdict is claimed.

A requeued job is placed again under the same run ID as soon as its executor has exited, without
waiting for the cleanup that executor handed to a detached process, which may still be deleting
the remote job and image. Each placement starts a new attempt, and the built-in executors name
everything they create elsewhere after the attempt, never after the run alone:
`RUN_ID-TOKEN`, where `TOKEN` is eight random hexadecimal digits the executor draws when it
starts. A new attempt therefore never meets a name an earlier attempt still holds, and a cleanup
removes only its own attempt's resources. A custom executor that creates remote resources should
name them the same way.

The broker also tracks consecutive `123` pre-start failures per pool. Any job that starts
remotely on a pool resets that pool's consecutive counter to `0`. After `failure_threshold`
(default `3`) consecutive pre-start failures, the broker marks the pool unavailable, records
`unavailable_since` (UTC timestamp) and `last_error` (the executor's last diagnostic line), and
stops placing jobs on that pool so waiting jobs run locally or on another available pool. Each
entry in `snapshot["overflow_pools"]` (`agc list --json`) exposes `available`,
`unavailable_since`, `last_error`, `consecutive_prestart_failures`, `probe_at`, and
`probe_run_id` (the probe placement that is out, or null). `probe_at` is the UTC timestamp
at which the `probe_after` cooldown ends and the broker lets the next eligible job through
as a probe. It is null while the pool is available, while a probe is out, and while jobs
still run in the pool, because the broker lets no probe through until they end; a
timestamp in the past means the cooldown is over and the pool waits for a job it can take.
Also, `agc list` prints an
`AGCoord: overflow pool <name> unavailable since <timestamp> — <last_error>` banner line for each
unavailable pool; and `agc tui` marks unavailable pools in its status bar and in its
[utilization view](#utilization-view). An unavailable pool
recovers in two ways: immediately when an operator runs `agc pool reset <pool>`
(`CoordinatorClient.reset_pool(pool)`, which refuses unknown pool names as `broker-pool-unknown`;
the reset also lifts every job's exclusion from that pool, since an operator resets a pool after
repairing it, so queued jobs become eligible for it again),
or automatically after `probe_after` seconds (default `300`), when the broker allows at most one
eligible job onto the pool as a probe. If that probe starts remotely, the pool returns to
available and clears `unavailable_since` and `last_error`; if it fails before start again, the
pool stays unavailable and updates `unavailable_since`, `last_error`, and the cooldown timer.

### Capacity backoff

A pool whose provider accepted a job but had no machine for it within the start wait is short of
machines, not broken, and a job is never ended for waiting for a machine. When the broker stops an
executor because the start wait ran out after a `submitted` (or `scheduled`) stage was reported
and before any `running` report, then however the executor ends (`123`, `143`, or killed), the
broker requeues the job at its original `sequence` with zero CPU-seconds charged, uses up none of
its pre-start returns, and leaves the pool's `consecutive_prestart_failures` and availability
unchanged. Instead the pool enters a capacity backoff, a state distinct from unavailable: until
the backoff ends, the broker places no new job on the pool, so waiting jobs run locally or on
another pool; jobs already placed there keep running. This requeue relies on the executor handing
off its remote cleanup at once when stopped, before any call to the provider (see the
[start wait](#start-wait-and-runtime) and [stop budget](#stop-budget)), so no round of a shortage
leaves a paid remote job behind. The first consecutive start-wait timeout
backs the pool off for `probe_after` seconds (default `300`), each further one doubles that, and
the backoff never exceeds 1800 seconds (or `probe_after`, when that is longer), as the Kubernetes
cluster autoscaler backs off a node group whose nodes do not arrive. Only a job placed after the
previous backoff ended grows it: jobs placed before or during the current backoff belong to the
same shortage, and their timeouts requeue them without changing the count or the end time, so jobs
that time out together grow the backoff once. A `running` report from any job on the pool ends the
backoff and resets the count, and `agc pool reset <pool>` clears both and reports the pool as
reset. A failure before the provider accepted the job takes the pre-start path above unchanged.

Each entry in `snapshot["overflow_pools"]` exposes `consecutive_start_wait_timeouts` and
`capacity_backoff`, which is `null` unless a backoff is in force and otherwise
`{"reason": "overflow-start-wait-exceeded", "until": <UTC timestamp>}`. While the backoff is in
force, an eligible queued job that the pool has room for reports `backoff:<pool>` in
`blocked_by` (`agc show`, `agc list --json`, and the TUI). `agc list` prints an
`AGCoord: overflow pool <name> backing off until <timestamp> — no machine arrived within its
start wait (<n> in a row)` banner line, and `agc tui` shows `backing off until <timestamp>` for
the pool in its status bar.

#### Reserving one pool for a starving job

Placement is first fit in pools too, so small jobs could keep a wide one out of all of them. The
broker therefore holds at most one reservation at a time, in one pool:

- **Holder.** The first job in queue order that may overflow, was
  [promoted](#promoting-a-queued-run) or has been queued for `reserve_after` seconds (default `900`,
  counted from when it last entered the queue), lacks only capacity, cannot be placed now, and is
  not already being served by a [preemption](#first-fit-admission-and-preemption) here.
- **Target.** One `(pool, shape)` it may use now: among pools whose `wait_threshold` has passed, that
  accept placements, and whose remaining budget covers the shape, the one whose running work frees
  enough units first if each job uses its whole start wait and runtime. Ties go to the lower `cost`,
  then configured order.
- **Effect.** A job behind the holder in queue order is not placed on that pool if the holder would
  then no longer fit in the pool's buckets or budget, and reports `reservation:<pool>:<run>`. It may
  still use other shapes or units that leave room, every other pool, and this machine. Jobs ahead of
  the holder are not restricted.
- **End.** The target does not move while it stays usable. The reservation ends when the holder starts
  anywhere or leaves the queue, and passes on when a job ahead of the holder qualifies.

The holder's row shows it as `reservation`, `{"pool", "shape"}` (null on every other row), and
`agc show` and the TUI as `Reserved: <pool>/<shape>`. The broker keeps it in the spool, so it survives
a restart. A high `reserve_after`, up to `2147483.647`, in effect limits reservations to promoted runs.
See the [technical report](placement_csp.md#one-reservation-on-one-pool) for the reasoning, worked
examples, and limits.

A `land` keeps its local worker for preflight
and publication, and only its gate command goes through the executor. The claim is held by the
pool, not by this machine: it does not appear in `allocations`, and no local enforcement is
applied. Enforcing the claim becomes the executor's duty: it must run the command in an
environment sized to the claim, such as a container or a machine with those CPU and memory
limits, and must exit 125 instead of running a claim it cannot enforce. Each enforced binding,
`required` or best-effort, is recorded in the receipt as a `prepare` event with status
`recorded` and code `overflow-delegated`, and `agc list` shows such a job's enforcement as
`delegated`.

#### Stop budget

The broker sends the stop signal to the executor's process group on every pass of its loop
(every 25 milliseconds) and kills the group two seconds after the first signal. An executor's
whole stop has to fit in those two seconds, so the built-in executors accept the first signal
and ignore the repeats, and the two Google Cloud executors spend the time in this order:

1. At once, before any call to the provider, they hand their cleanup to a detached process in its
   own session: for Batch, deleting the job; for Cloud Run, cancelling the execution and deleting
   the job; for both, deleting the pushed image. The process holds the cleanup until the executor
   releases it, or until the executor ends, however the executor ends while the broker keeps
   running.
2. If they never saw the job start, they ask the provider once for its state, for at most 1.75
   seconds (the grace less a quarter second to exit), because it may have started since the last
   check. The job is read before the cleanup can delete it.
3. They release the cleanup and exit, `123` if the provider answered that nothing had started,
   and `128` plus the signal number otherwise. A check that fails or does not answer within the
   1.75 seconds does not confirm that nothing started, so that run is not requeued unless the
   provider had already accepted it (see [capacity backoff](#capacity-backoff)).

A kill by the broker's group stop that still arrives before the executor releases the cleanup, for
example from a machine too loaded to finish in time, therefore cannot leave the remote job or
image behind: the cleanup runs when the executor's end releases it. Only the executor's verdict is
lost, so the run ends as for any exit other than `123`. When the managed service itself stops,
the service manager kills every process left in the broker's unit as soon as the broker has
exited, so the broker first waits up to 60 seconds for the processes still in its cgroup, where
the detached process runs (see [machine state and ownership](#machine-state-and-ownership)). A
cleanup that ends within that wait leaves nothing behind. One still running when the wait ends is
named on an `AGCoord: incident:` line, and its remote job and image are left to the provider's
own limits.

No line is written, and the cleanup can still be killed, when the broker does not reach the end
of that wait: when it crashes or is killed with `SIGKILL`, or when a shorter stop timeout ends
the unit first, such as a finite `TimeoutStopSec` in a drop-in, or the service manager's own stop
timeout at a reboot or logout, which some distributions set as short as 5 seconds for user
managers. After any of these, look for remote jobs left running. Each overflow run that ended
`interrupted` with `broker-stopped`, or finished just before the stop, may have left one, named
`agcoord-` followed by its run ID. List them with `gcloud batch jobs list` or
`gcloud run jobs list` in the pool's project and region, or with
`docker ps --all --filter name=agcoord-` (or the pool's container tool) on an SSH destination,
and delete those whose run has ended, together with their images.

A provider that answers the state check slower than 1.75 seconds is treated as not answering. A
custom executor that touches a remote resource should likewise hand off its cleanup in the first
moments of a stop, before any call that can be slow.

#### Start wait and runtime

A placed job has two bounds, one after the other. The start wait runs from placement until the
executor reports that the command is running, and covers building and pushing the job image,
the provider's queue, provisioning a machine, and pulling the image. The runtime runs from that
report and covers the command. Neither bound eats into the other, and their sum bounds the
whole placement.

The start wait defaults to 900 seconds, or to `max_runtime` when that is shorter. That is
several times the three to five minutes a spot machine on Google Cloud Batch was measured to take
from placement to a running command, image push, provisioning, and image pull included. A job
that runs past it has not started, so it is requeued rather than failed. A pool whose provider
is regularly slower sets `max_start_wait` itself.

An executor reports how far a placed job has come with
`CoordinatorClient.report_overflow_stage(stage)` (the broker command `overflow-stage`). The
built-in executors run in the host namespace and select the broker through the normal host
client boundary. A stage report never starts a broker. The broker requires the supplied PID and
start token to identify a live descendant of the run's admitted worker, while the run is
running, placed, and not being stopped. Callbacks from restricted admitted workers, including
admission verification, child CPU leases, and land reporting, retain their separate namespace
and AppArmor attestation. The stages are `image-pushed`, `submitted`, `scheduled`, and `running`;
the broker records the time of the first report of each and ignores repeats. A report that
arrives once the bound then in force has passed (the start wait
before `running`, the runtime after it) is refused with `broker-overflow-stage-late`, even if
the broker has not yet stopped the job, so a late report never extends a job. Two stages change
what the broker does: `running` starts the runtime bound, and `submitted` or `scheduled` decides
whether a start-wait timeout is a [capacity backoff](#capacity-backoff) or a pre-start failure.
An executor therefore reports `submitted` only once its provider has accepted the job. The
built-in executors report what they observe:

| Executor | `image-pushed` | `submitted` | `scheduled` | `running` |
| --- | --- | --- | --- | --- |
| `overflow-gcp-batch` | job image pushed | Batch job submitted | job first seen `SCHEDULED` | job first seen `RUNNING` or `SUCCEEDED` |
| `overflow-gcp-run` | job image pushed | execution started | never | execution first seen with a running task, or succeeded |
| `overflow-ssh` | job image built on the destination | never | never | just before the remote container is started |

A failed `image-pushed` or `scheduled` report is written to the job's log and not sent again. The
Batch and Cloud Run executors send a failed or refused `submitted` report again at each later
state poll, up to 12 reports, so a lost report does not turn a wait for a machine into a pre-start
failure. A `running` report that fails or is refused is retried: the Batch and Cloud Run executors
send it again at each later state poll, and after 12 failed reports they end the job without a
verdict (exit status 125, `failure_reason=overflow-executor-failed`) and delete the remote job.
A job that finishes before any of those reports is accepted ends the same way, however few
failed, after its output is drained: the broker takes no `command-finished` verdict for a job
it has not recorded as running.
The SSH executor sends it up to three times, a second apart, before it starts the container, and
if none is accepted it exits 123 without starting anything, so the job is requeued. An executor
that never reports `running`, such as one written before this callback existed, is bounded by the
start wait alone and is stopped when it runs out.

The broker always ends a job at its bound; a provider's own limit is only the backstop for a
lost broker or executor. Batch's `maxRunDuration` and Cloud Run's task timeout count from the
task's start, and the runtime counts from the broker's record of `running`, which comes later by
however long the executor takes to see the task running and get its report accepted, retries
included. That delay is bounded by the broker, not the executor: the task cannot start before
its placement, and the broker refuses a `running` report once the start wait has passed since
placement, so the runtime ends less than `max_start_wait` plus `max_runtime` after the task's
start. The built-in executors therefore set the provider's limit to `max_start_wait` plus
`max_runtime` plus 60 seconds, for the broker's pass, the stop, and any difference between the
provider's clock and the broker's. The SSH executor reports `running` before it starts the container, so the destination's
limit, `max_runtime` from the container's start, ends after the broker's.

When the start wait runs out before `running` is reported, the broker stops the executor like a
cancelled job with `failure_reason=overflow-start-wait-exceeded`. An executor that then exits
`123` has confirmed that nothing ran. If the provider had accepted the job (a `submitted` or
`scheduled` stage was reported, and no `running`), the job is requeued with nothing charged and
the pool enters a [capacity backoff](#capacity-backoff) whatever the executor's exit: `123`,
`143`, or killed. No verdict can come from that attempt, because the broker refuses a `running`
report after the start wait and the executor deletes the remote job, so requeueing is the only way
to get one. The requeue therefore depends on one requirement of every executor that reports
`submitted`: when stopped, it hands off its remote cleanup at once, before any call to the
provider, so a kill that follows cannot leave a paid remote job behind. The Google Cloud executors
meet it with the cleanup hand-off described under [stop budget](#stop-budget). Before the provider
accepted the job, an exit `123` takes the not-started path above: the job is requeued at its
original position and counts one pre-start return, so a job that never reaches its provider is
placed at most four times and then ends `interrupted` with exit status 125 and
`failure_reason=overflow-not-started`. Any other exit before acceptance ends the job `interrupted`
with exit status 125 and `failure_reason=overflow-start-wait-exceeded`, because the broker cannot
tell whether the command ran. A job that has run for `max_runtime` after its `running` report is
stopped like a cancelled job and ends `failed` with exit status 124 and
`failure_reason=overflow-runtime-exceeded`. The bounds are what bound a budget reservation, and
they stop a forgotten remote machine from running on. An executor for a paid pool must also set a
limit on the remote resource itself, counted from the command's start and longer than
`max_start_wait` plus `max_runtime`, so that a lost broker cannot leave it billing.

`agc show --json` reports a placed job's stages in `overflow_stages`: `placed` (the placement
the job currently holds or last held), `image_pushed`, `submitted`, `scheduled`, `running`, and
`finished` (the job's end), each a UTC timestamp or `null` when no one observed that stage. A
requeued job starts a new placement, so its stages describe its latest attempt. A job that never
used a pool has `"overflow_stages": null`. Stage times are kept with the placement's accounting
record, for three budget days after it settles. Any command that opens the spool, not only a
serving broker, adds the stage columns to a placements table written before they existed, so
`agc show` reads such a spool before its broker is restarted.

#### Overflow claims

The broker asks direct `agc overflow-ssh` and `agc overflow-gcp-batch` entry points
(including their `python -m` forms) for a local `--describe-memory` declaration.
The declaration uses the row’s executor environment so executable and module resolution
match the job invocation. It receives no destination or job arguments, is bounded by two seconds
in its own process group, and must return exactly `{"memory_readings":1}`.
Names only select the probe grammar; the declaration enables learning. No new option
is added to the job invocation. Released 0.17.1 clients, wrappers, custom executors
and Cloud Run retain submitted claims and run normally. Capability strings alone
cannot enable learning. Probes use bounded nonblocking output and kill their process
group on completion or timeout; an inherited pipe cannot block the serving broker.
The broker caches declarations for its lifetime by pool, exact executor environment,
executor command and resolved executable identity (canonical path, device, inode, size and
modification/change timestamps). For `python -m` entry points and standard Python console-script launchers it also fingerprints the
loaded AGCoord package's Python and extension files. It asks the selected interpreter
for package locations once, watches import directories and `.pth` files for resolution
changes, and stats package code before reusing a declaration. In-place package upgrades
therefore recheck support without restarting the broker. Generated `__pycache__` files
do not invalidate the declaration. An unresolved package keeps submitted claims;
failed location probes are retried after one minute. Interpreter invocation preserves
its virtual-environment path and the launcher’s `PYTHONSAFEPATH` import behavior. Replacing the executable rechecks support; destination
arguments and changes to resolved package code also invalidate the decision.
Import-location inputs such as PATH and PYTHONPATH are checked when resolving that
code; ordinary row metadata such as CI build identifiers never resets the cooldown. Relative executable
paths and relative PATH entries conservatively retain submitted claims.

Local enforcement still learns memory and tmpfs. SSH and Batch learn memory only;
all other claims stay submitted. Memory contains submitted tmpfs rounded down to the
same whole-page size used for validation and never exceeds submitted memory.
The exact mixed vector is valid through admission, receipts, retries and restart. Placement,
pool `max_claim`, budget reservation and waiting demand use the destination envelope.
An SSH preparation refusal is returned before `running`, remembers the pool and
executor/destination across broker restarts, and requeues without penalizing ordinary
rows. Placements there use submitted claims during a five-minute cooldown. The next
eligible row retries measurement; the cooldown deadline wakes already queued rows
without another submission. Another refusal creates a visible incident with
thirty-minute retries. Only one retry is outstanding per destination. A changed executor
identity or destination permits an immediate retry, and a valid reading clears the
incident. `agc show --json` and pool status expose `memory_learning` with `state`,
`reason`, `retry_at`, `failures` and, during a retry, `probe_run_id`; plain `show` and
the TUI display the reason and next retry time. The incident does not disable ordinary
work or open the pool circuit breaker. If no allowed runtime can run the refused row
at its fallback claim, it takes the normal `overflow-not-started` terminal path
instead of waiting indefinitely. Unmeasured SSH placements skip the helper entirely.

The contract protects against accidents, not deliberately hostile jobs, executors or
submission credentials. Kernel counters are read outside the carried container and
separately from its output. SSH reads `memory.peak`, `memory.max` and the `oom_kill`
counter in `memory.events` from an explicitly retained parent after container exit.
It then attempts to remove that empty parent. Measured containers use `--rm` and
retain no exited container metadata. Later measured connections remove only exact
expired slice identities recorded after successful creation; no timer, object labels
or destination inventory select cleanup targets. Empty retained slices hold counters,
not processes or reserved memory. Attempt images keep the ordinary SSH lifecycle,
including its existing executor-loss cleanup gap. Measurement requires the systemd
cgroup v2 driver; other drivers are refused before the command. An OOM kill and
child-cgroup deletion cannot remove the parent counters. Rootful Docker uses the pinned,
short-lived [management helper](overflow_ssh.md) through existing docker-group access,
without sudo or job-image code. No observer runs alongside the job, whose stdin remains `/dev/null`.

Batch has three foreground runnables: prepare the parent on the VM, run the container
with `--cgroup-parent`, and read/remove the parent on the VM. The final runnable uses
[`alwaysRun`](https://docs.cloud.google.com/batch/docs/reference/rest/v1/projects.locations.jobs#Runnable),
so a container failure or OOM still reaches it. VM loss and the provider's overall
timeout can prevent it; these yield no usable reading. The final step attempts removal
even when reading fails. Preparation writes a structured record bound to the placement token before the
container can start. Only a record proving preparation failed permits refusal 123,
even if Batch reported RUNNING during preparation. A carried exit 123 remains a
command verdict and never causes another execution. A missing or failed task lookup
does not prove that nothing ran. A missing post-exit reading supplies no sample and does not
turn a successful command into a failed job. The final step emits a
structured Cloud Logging result labelled with the placement token. The executor
selects that result by the provider job UID and label. Carried command output stays
sequence-framed and cannot accidentally become this structured result. No job-output
text is parsed as a measurement. When a measured job ends `FAILED`, the executor first
extracts any structured `agcoord_preparation` record already relayed from `batch_task_logs`
(avoiding a redundant preparation query), and otherwise queries by indexed `job_uid`,
`batch_task_logs`, and `agcoord-preparation` label with bounded retries (up to three
30-second requests) before concluding that preparation evidence is missing. Every Batch
log request has a finite timeout. After provider completion, the executor first drains the
job's remaining output to completion under its own three-minute budget (30-second
per-request timeout and bounded retries, advancing page by page when behind), and only
afterwards collects optional memory telemetry under a separate five-second budget (using
any structured `agcoord_memory` record already seen during output drain first), with no
sleep after the final lookup of either phase. A slow or timed-out memory reading therefore
never skips or truncates command output. Before collection the executor reports
`command-finished` with the exit status through the existing descendant-checked stage
API. Any placed attempt that was reported running can report it, measured or not (the Batch
and Cloud Run executors report it for every job they finish with a verdict), before its runtime
expires; the broker keeps the verdict with the live placement, and any
second completion verdict is refused, including after a duplicate running report. The broker then gives collection, including the post-finish output drain, its own four-minute
grace in place of the pool's runtime bound. If the report fails, the executor still drains the
job's output but skips optional memory telemetry. If collection hangs, it drains the executor and preserves the known command
verdict. Collection errors, including writing the optional result file, also preserve
that verdict. Measured Batch output is flushed only after final collection, so late
earlier sequence numbers remain in order. Explicit cancellation still cancels; a gate verdict never grants land
publication authority. The receipt also binds the collector's PID and start token;
after that process exits, the collection grace cannot expire later land work. A later
gate gets a fresh collection phase after the previous collector exits.
If the completion report is refused, optional collection is skipped.

Every declaring executor receives a fresh placement token and preparation-file path,
including unmeasured cooldown fallbacks. Before allowing a command to start, preparation
records the token and its outcome. A generic confirmed non-start has exactly `attempt`
and `prepared: false`; a measurement refusal has exactly `attempt`, `unavailable: true`
and `reason`. Only matching evidence allows pre-start requeueing, and only a matching
live attempt can start the measurement cooldown. A command’s exit 123,
a failed task lookup or an uncertain start-wait timeout cannot provide that evidence.
Released executors without the declaration retain the current-release protocol.

Only measured attempts also receive a separate memory-result path. The broker records
that permission with the attempt and rejects memory samples from unmeasured attempts.
Executors atomically write exactly `attempt`, `limit`, `peak`, and `oom_kill`. The
broker requires the current token, an exact applied limit, nonnegative integer counters
and `peak <= limit`. Missing, malformed, stale and oversized readings never train history and do not
change the carried command’s verdict. The ordinary stage callback remains separate; there is no
resource-receipt callback. Each land gate clears its predecessor's result before
starting, including before an exec failure. These files are accidental-mixup guards,
not secrets or a security boundary against someone deliberately using executor access.

A nonzero kernel `oom_kill` records a hit sample at the enforced limit and permits one
retry at the submitted ceiling, retaining row and sequence and preserving both attempts'
budget charges. Exit 137 alone is insufficient. For example, three 1 GiB SSH peaks with
an 8 GiB submission and at most 1 GiB tmpfs yield a 2 GiB memory limit. An OOM at 2 GiB
records a 2 GiB corrective sample and reruns once at 8 GiB; the next recommendation is
3 GiB. Missing final evidence never supplies that corrective sample.

Batch machine selection is unchanged: `computeResource.cpuMilli` is the CPU claim
times 1000 and `memoryMib` is memory rounded up to MiB. `--machine-type` fixes the VM
type; `--machine-family` takes the family's smallest machine type that holds these
requirements ([machine types and fallback](#gcp-batch-machine-types-and-fallback)); otherwise
Batch chooses a type satisfying them. Reduced memory
can lower the request but does not guarantee a smaller or cheaper machine: CPU and
available machine shapes may keep it unchanged. With a fixed machine type there is
no machine-price saving from memory learning alone.

A pre-start overflow refusal restores local learned claims before considering another
runtime. A row already retried at the submitted ceiling retains that ceiling.

#### Preparing jobs

A placed job is `running` in its row from its placement, but its command has not started until
its executor reports `running`: before that the executor is still preparing the destination,
for example building or moving the job image or waiting for a machine. Every row of a list
snapshot (`agc list --json`, `agc tui`) carries the same `overflow_stages` object as
`agc --json show` for that job, `null` for a job that never used a pool, and the readable
views show a placed job whose `overflow_stages.running` is still `null` as preparing, with the
furthest stage it has reached: `placed` when the executor has reported nothing, then
`image-pushed`, `submitted`, or `scheduled`. The row's `status` stays `running`, so
automation, cancellation, and the bounds read it as before.

| View | Preparing job | Job whose executor reported `running` |
| --- | --- | --- |
| `agc list` status column | `preparing (image-pushed)` | `running` |
| `agc show` status line | `Status: preparing (image-pushed)` | `Status: running` |
| `agc tui` `STATE` column | `preparing` | `running` |
| `agc tui` selection detail | `pool: <pool> · stage: image-pushed` | `pool: <pool>` |
| `agc tui` detail view (`Enter`) | `Status: preparing (image-pushed)` | `Status: running` |

A placement made by a broker before this release has no stage times. After the upgrade its start
wait counts from its placement, and a `running` report from an upgraded executor starts its
runtime as for any other job; one from an executor started before the upgrade never comes, so
such a placement is stopped when its start wait runs out.

A budget counts CPU-hours of the `cpu` claim per budget day. The charge counts from placement,
not from `running`, because a provider bills for the machine from provisioning and the broker
cannot see when that begins. Placement reserves the worst case, the claimed CPUs for
`max_start_wait` plus `max_runtime`, in the same transaction that admits the row, so concurrent
placements cannot exceed the budget. Recording `running` lowers the reservation, in the same
transaction, to the claimed CPUs for the time from placement to `running`, counted in whole
seconds exactly as the final charge counts them (rounded down, plus one), plus `max_runtime`.
When the run ends the charge becomes the claimed CPUs for the time it actually held the pool, from placement to its end, and the rest is returned. A job
whose reservation does not fit today's remaining budget is not placed and keeps waiting for
local capacity. While that pool would otherwise place it now (the job is allowed there, holds its
capabilities, has waited its `wait_threshold`, and fits beside the pool's running jobs, and the
pool is available), the job reports `budget:<pool>` in `blocked_by` next to its local blockers. The budget counts claimed CPU time, not a provider's bill; use the provider's
own billing alert as the backstop. `agc clear` does not reset a budget day.

#### Repository opt-in and the job image

For a minimal toolchain and an adoption walkthrough, see
[Prepare a repository for overflow](overflow.md).

A repository declares that its jobs can run away from this machine with one file,
`.agcoord/overflow.json`, which names its toolchain in exactly one of two ways:

```json
{"dockerfile": ".agcoord/Dockerfile"}
```

```json
{"dockerfile": ".agcoord/Dockerfile", "context": "."}
```

```json
{"dockerfile": ".agcoord/Dockerfile", "caches": ["pip", "cargo"]}
```

```json
{"dockerfile": ".agcoord/Dockerfile", "read_only_rootfs": true}
```

```json
{"image": "registry.example/team/toolchain:2026-11"}
```

`dockerfile` is a relative path inside the repository; the toolchain image is built from it on
this machine with Docker or Podman, using the optional relative `context` directory inside the
repository (or the Dockerfile's directory when `context` is omitted) as build context and the
tool's own layer cache. The container tool reads `context` directly (honoring `.dockerignore` or
`.containerignore`), so a toolchain Dockerfile with a wider context should `COPY` only specific
tracked files such as a dependency lockfile rather than `.`. `image` names a prebuilt image
instead and cannot be combined with `context`.

The optional `caches` field is a JSON array of unique cache names mounted at `/cache/NAME`. Each
cache name must be 1 to 64 ASCII letters, digits, `.`, `_`, or `-`, starting with an ASCII
letter or digit (`.`, `..`, `/`, `\`, whitespace, NUL, non-ASCII characters, duplicates, and empty
strings are refused before anything starts). In an overflow pool, the job's build context creates
empty writable `/cache/NAME` directories inside `/cache` (working even when the toolchain image
uses a non-root `USER`), so commands succeed with an empty cache and only run faster when a
local-image run has warmed them. The optional `read_only_rootfs` field is a strict JSON boolean
(`false` when omitted; non-booleans such as integers, strings, or `null` are refused) that opts
`--local-image` runs into mounting `/` read-only (`--read-only-rootfs` on `agcoord-image` /
`agcoord-image-bwrap`) while keeping `/workspace`, `/tmp`, `/var/tmp`, declared `/cache/NAME`
mounts, `/dev/shm`, `/dev/pts`, and a non-excluded `$HOME` writable (see
[Running local jobs in an unpacked image](#running-local-jobs-in-an-unpacked-image-agc-run---local-image)).
Because the file is part of the checkout, a branch that changes
its toolchain, cache list, or `read_only_rootfs` policy changes it in the same commit. An absent file keeps default
submissions local. A present but invalid file, including a broken symlink or missing Dockerfile,
refuses default submissions before anything is queued. `--overflow` also refuses an absent file;
`--no-overflow` skips the file entirely. The Python client exposes the same choices as
`overflow=None` (default), `True`, and `False` on `submit` and `submit_land`.

The built-in executors run a job from an image made of that toolchain plus the job's source as
one copied layer at `/workspace`, which is also the working directory. Nothing is compiled when
the image is built. The source is the working tree's tracked files and untracked files not
ignored by Git. Ignored untracked files are excluded, so keep local `.env` and credential
files untracked and ignored; a tracked secret is still shipped. An untracked file that
disappears between listing and reading (such as a temporary `.merge_file_XXXXXX` written and
deleted by Git during a concurrent merge-driver operation in the worktree) is omitted and the
job runs with every other file. A tracked file that disappears between listing and reading is
treated like one deleted before the listing: omitted for an ordinary working-tree `check`, while
for a run bound to an exact head (`full`, `land`, or a `check` submitted with `head_sha`, where
the broker passes `AGCOORD_OVERFLOW_HEAD`) the executor reports in one sentence which tracked
file is missing and exits `122` (`EXIT_BUILD_CONTEXT_FAILED`). Any other error while reading or
writing the build context (such as an unreadable file or non-regular special file) likewise exits
`122` with a single-line diagnostic rather than a traceback, ending the row `interrupted` with
exit status `125` and `failure_reason=overflow-build-context-failed`. A job that needs excluded
files cannot overflow. A `full` or `land` runs from a clean exact head, so its image holds
exactly that commit. Submodule contents are not included.

Enforced claims become container limits: `cpu` to a CPU limit, `memory` to a memory limit with
no additional swap unless `swap` is claimed, `memory-high` to a memory reservation, `tmpfs` to a
sized `/tmp` (with `inodes` as its inode limit), and `processes` to a process limit. A `required`
claim of any other kind is refused with exit status 125 before anything runs; a best-effort one
is skipped.

SSH and Batch preserve the `tmpfs` binding's executability: `"exec": true` adds `exec` to
the `/tmp` mount options; false or omitted retains the container runtime's `noexec` default.
Whenever a built-in executor applies scratch, it sets `TMPDIR`, `TMP`, and `TEMP` to `/tmp`
inside the container, overriding those names passed with `--env`. Admission-only or skipped
scratch claims do not mount scratch or inject these variables.

Remote container process contract:

- **User:** runs as the `USER` configured in the repository's toolchain image (or container root
  if the Dockerfile leaves `USER` unset).
- **Umask:** `0077`, matching local managed broker rows; the built-in executors wrap the command
  in `/bin/sh -c 'umask 0077 && exec "$@"'` before exec'ing user code.
- **`no_new_privs`:** enabled (`--security-opt=no-new-privileges`, `NoNewPrivs=1`) on Docker/Podman
  and GCP Batch containers, matching local rows. Cloud Run runs in its own sandbox without setuid
  privilege escalation.
- **Capabilities, `bwrap`, and `userns`:** unprivileged pools (`"privileged": false`, the default)
  do not provide unprivileged user namespaces (`bwrap --unshare-user` fails inside default
  container confinement). Jobs that need Bubblewrap without raw `unshare -U` should request
  `--require-capability bwrap` (satisfied by opted-in managed `--local-image` hosts, capable
  native hosts, or pools with `"privileged": true` / explicit `"userns"` or `"bwrap"`). Jobs
  that require raw `unshare -U` must pass `--require-capability userns` so they stay off
  `--local-image` and route only to native `local` (when supported) or a pool configured with
  `"privileged": true` (or explicit `"capabilities": ["userns"]`).
- **Checkout:** `/workspace` holds only tracked and untracked working-tree files (for `full` and
  `land`, the exact clean commit); `.git`, ignored untracked files, and submodule contents are absent.

#### Images and build cache on this machine

The built-in executors build in this machine's container tool. Each builds the toolchain and tags
it `agcoord-toolchain:ID`; the Google Cloud executors also build the job's image and tag it, and
the toolchain, under the pool's registry (`REGISTRY/run:RUN_ID-TOKEN`,
`REGISTRY/toolchain:ID`) to push them. Only a toolchain is worth keeping here, so that the next
job of the same repository finds it instead of building it again. The executors remove the rest
themselves:

- **Job images.** A Google Cloud executor removes the local copy of the job's image once Batch or
  Cloud Run has accepted the job, because the job's machine pulls the image from the registry, and
  at the latest when the job ends, whether the pool refused it, it failed, or it was stopped.
  The SSH executor builds the job's image on the destination, never here.
- **Superseded toolchains.** Once the destination holds a toolchain, pushed to the registry or sent
  to the SSH destination, its local tags become the current toolchain of that pool and repository,
  and the tags of the toolchain it replaces are removed. Every worktree of a repository counts as
  that repository, and each repository that shares a pool keeps its own current toolchain there.
  A repository whose clone was deleted or moved has no current toolchain any more. Images left
  under these names by earlier versions go the same way: anything under them that is current for
  no pool and repository, so after an upgrade each pool and repository builds its toolchain once
  more.
- **Build cache.** After each build, Docker's build cache is trimmed, oldest entries first, to at
  most `--build-cache-limit BYTES` (default `21474836480`, 20 GiB, the
  [default Docker Desktop gives its builder](https://docs.docker.com/build/cache/garbage-collection/)). Every built-in executor takes the option; add it to the pool's `executor`
  to change the cap. The trim is `docker builder prune --max-used-space`, which Docker 28 and later
  accept. It applies to the daemon's whole build cache, so builds of your own share the cap.
  Podman keeps no build cache apart from its images, so nothing is trimmed there.

Every executor tidies, removing and trimming as above, once the destination holds what the job
needs and again whenever the job ends. A stopped executor tidies from a process of its own, which
outlives the broker's kill of the executor and reports in the job's log. Removal is never forced,
so an image that a container uses stays. A removal or trim that fails, for that or any other
reason, is reported in the job's log and never fails the job; it is tried again at the next tidy.

While a job still needs its local images, from its toolchain build until the destination holds
them, it holds a shared lock in the `overflow-images` directory of the broker's state directory.
Removal and trimming happen only while no job holds it: a job that finishes with another job still
holding it leaves the removal to that job, which removes what both left once it is done. The same
directory records the current toolchain of each pool and repository, and the names the executors
tag images under, so whichever executor tidies removes what any other left. An executor that cannot
open the lock file builds nothing, because nothing would protect its images.

[`agc image prepare`](#unpacked-repository-images), a local-image job, and a land that resolves its
image for `--reuse-full` build the same toolchain. They hold the same shared lock, from before the
build until the image is unpacked or its content ID is known. They do not tidy: what a placed job
leaves to them is removed when a later placed job tidies. The lock covers one state directory. A
broker with another state directory that uses the same container tool does not see it.

#### SSH executor

For host preparation, SSH keys, pool registration, and a placement smoke test, follow
[Set up an SSH overflow pool](overflow_ssh.md).

`agc overflow-ssh` runs a placed job in a container on another machine the operator owns:

```json
{
  "name": "workstation",
  "capacities": {"jobs": 2, "cpu": 32, "memory": 68719476736},
  "executor": ["agc", "overflow-ssh", "builder@workstation"],
  "wait_threshold": 120,
  "max_runtime": 3600
}
```

The destination needs a non-interactive SSH login for the broker's user and Docker or Podman.
It needs no registry and no forge credentials. `--ssh-option OPTION` adds an `ssh -o` option
such as `Port=2222`, `--runtime` selects the local container tool, `--remote-runtime` the
destination's (default `docker`), `--privileged` passes `--privileged` to the remote container
`run` command (also enabled automatically when the broker sets `AGCOORD_OVERFLOW_PRIVILEGED=1`
for a `"privileged": true` pool), and `--env NAME` passes one environment variable into the
container; by default the container receives none of the submitter's environment.

`--destination-file NAME=PATH` (repeatable) mounts a file kept on the destination into the
job's container. `PATH` is an absolute path on the destination and `NAME` an environment
variable name. The container run gains
`--mount=type=bind,source=PATH,target=/run/agcoord/files/NAME,readonly` and
`--env=NAME=/run/agcoord/files/NAME`, with Docker and Podman alike, so the job finds the file
through `NAME`. The file never passes through the submitting machine and the executor never
reads it. The executor refuses, before contacting the destination, a `NAME` that is not an
environment variable name, is given twice, or is also passed with `--env`, and a `PATH` that
is not absolute or contains a comma. Before it builds anything, it checks over SSH that each
`PATH` is a readable regular file; if one is not, it names `NAME` and `PATH`, never the
contents, and exits 123. The mount keeps the file's owner and mode, so the image's user must be
able to read it; [the SSH guide](overflow_ssh.md#credentials-and-a-shared-result-cache) gives a
layout.

For each job the executor has the destination pull the layers of the toolchain image it lacks
(through a registry served over an SSH remote port forward; one transfer per destination and
image at a time, compressed, tried up to three times) unless the destination already holds the
image, streams the source and builds the job's image there as `agcoord-run:RUN_ID-TOKEN`,
and runs the command in a container named `agcoord-RUN_ID-TOKEN` with the limits above, where
`RUN_ID-TOKEN` names this [attempt](#overflow-pools) at the job. The destination itself stops
the container after the pool's `max_runtime`, so a lost connection or broker cannot leave it
running. When the job ends or is stopped, the container and the job's image are removed; the
toolchain image stays on the destination as a cache, and on this machine as the pool's
[current toolchain](#images-and-build-cache-on-this-machine). The executor exits with the command's
status, 123 when SSH, a destination file check, or image preparation failed or was stopped
before the remote container started, or 125 when the connection was lost after the container started or a static claim was
refused.

#### GCP project for overflow executors

Google Cloud executors require a billing-enabled project, an Artifact Registry Docker
repository, and a job service account. The canonical Terraform inputs and outputs live
in `packaging/terraform/gcp-overflow/`; the [Google Cloud setup guide](overflow_gcp.md)
covers provisioning, IAM, quotas, and pool registration. The executor contracts below
define runtime behavior; the [pool schema](#overflow-pools) applies to both.

##### Manual and operator setup steps

The walkthrough moved to [manual and operator setup steps](overflow_gcp.md#manual-and-operator-setup-steps).

##### Several overflow projects

See [several overflow projects](overflow_gcp.md#several-overflow-projects) for provider
aliases, per-project quotas, and one shared cache.

##### Moving a result cache out of the overflow module

See [the result-cache migration](overflow_gcp.md#moving-a-result-cache-out-of-the-overflow-module)
for Terraform `moved` blocks that preserve the bucket and existing keys.

#### GCP result cache

AGCoord does not read or write cached results. The repository's cache tool uses the
private bucket provisioned by `packaging/terraform/gcp-result-cache/`; its canonical
inputs, outputs, retention, and IAM resources are in that module. The
[setup guide](overflow_gcp.md#gcp-result-cache) covers sharing it across projects and
connecting workstations. Writers receive object viewer and creator roles, not deletion
or overwrite rights; only grant write access to identities whose results you trust.

`agc overflow-gcp-batch create-result-cache-key` creates the workstation credential.

`--project` takes the project that holds the cache, the result-cache module's `project_id`, and
`--iam-account` its `result_cache_client_email` output; `agc overflow-gcp-run
create-result-cache-key` is the same command. It asks the operator's
`gcloud` login for a new key and stores it at `~/.config/agcoord/result-cache-client.json`, or at
`--output PATH`, readable only by the workstation's user: `gcloud` writes the key under umask
`077` into a private directory beside that path, and only the complete key is moved into place,
with mode `0600`, so a failure leaves no partial key behind. The command prints the new key's ID
but never its private material, and it never writes the key to standard output. It refuses to
overwrite an existing file, installing the staged key with an atomic create-if-absent operation
(a hard link, or Linux `renameat2(..., RENAME_NOREPLACE)` where hard links are unavailable); on
a filesystem that supports neither, it discards the staged key and fails rather than risking an
overwrite, so pass `--output` on another filesystem. `--replace` puts a new key in its place and prints the replaced key's
ID together with the `gcloud iam service-accounts keys delete` command that revokes it, because a
replaced key stays valid until it is revoked. If the organization enforces the
`iam.disableServiceAccountKeyCreation` constraint, key creation fails until an organization policy
administrator exempts the project—either by setting `exempt_key_creation_org_policy = true` on the
Terraform module (which enables `orgpolicy.googleapis.com` and overrides
`iam.disableServiceAccountKeyCreation` on `projects/PROJECT_ID` alone, leaving organization-wide
enforcement intact; the applying operator needs `roles/orgpolicy.policyAdmin`) or by managing that
project policy out of band. List and revoke keys with `gcloud iam service-accounts keys
list` and `gcloud iam service-accounts keys delete`, passing the same `--iam-account`.

Jobs on the workstation then find the key without any shell profile or service environment. While
the broker has a Google Cloud pool, one whose `executor` runs `agc overflow-gcp-batch` or
`agc overflow-gcp-run`, and the key file exists, every `run`, `full`, and `land` job admitted on
this machine receives `GOOGLE_APPLICATION_CREDENTIALS` naming it. A value the submitter's
environment already sets, even an empty one, is kept instead. The repository's cache tool finds
the key through that variable, like any Google Cloud client library. The default key is
`.config/agcoord/result-cache-client.json` under the submitting environment's `HOME`; a key kept
elsewhere is named by adding `--result-cache-key PATH` to each Google Cloud pool's `executor`,
where a leading `~/` stands for that `HOME`. The first Google Cloud pool that names a key decides,
and the executor itself ignores the option. Without a Google Cloud pool, or without the key file,
jobs run with their environment unchanged and nothing warns about a missing key, so a machine that
does not use Google Cloud overflow never needs one.

The key never leaves the workstation. A job placed in a pool does not receive the variable, and
the Google Cloud executors never pass `GOOGLE_APPLICATION_CREDENTIALS` into a job's container,
even when an `executor` lists `--env GOOGLE_APPLICATION_CREDENTIALS`; they leave it out and say so
in the job's log, so the job reaches Google Cloud as the job service account.

A user's application default credentials do not confine a workstation the same way, even with
service account impersonation. `gcloud auth application-default login
--impersonate-service-account=EMAIL` writes a credential file whose source credential is the
user's own refresh token; impersonation is only the first exchange the client library makes.
Code that can read that file can use the refresh token directly and act as the user, with every
role the user holds, which for a project owner is the whole project. A client service account
key carries only the client account's two bucket roles.

#### The result-cache key inside a local image

A [local-image job](#running-local-jobs-in-an-unpacked-image-agc-run---local-image) sees neither
the home directory nor any other host path, so it cannot open the key where the workstation keeps
it. Whenever a native job on this machine would receive the variable, by
[the rule for local jobs](#gcp-result-cache), a
`run`, `full`, or `land` job in a local image gets the key file itself instead:

- The one key file is bound read-only at the fixed path `/run/agcoord/result-cache-client.json`,
  and the job receives `GOOGLE_APPLICATION_CREDENTIALS=/run/agcoord/result-cache-client.json`
  whether or not the repository declares that name in `[run] environment` or
  `[gate] environment`. The key's host path never enters the job's environment or command line.
- Nothing else from the key's directory, `~/.config`, or the home directory is mounted.
  `/run/agcoord` is a `tmpfs` that holds only the files AGCoord provides, this key and a land
  gate's attribution file, and shadows whatever the image keeps at that path; an image in which
  `/run` or `/run/agcoord` is a symbolic link is refused at step `enter` rather than followed. Both it and the key are mounted read-only without execute permission, so writing,
  truncating, unlinking, renaming, or replacing the key, and creating anything beside it, fail
  with `EROFS` or `EBUSY` for every user in the image.
- Only a regular file is mounted. If the key path is a symbolic link, a directory, or any other
  kind of file, the job does not start: it ends `failed` with
  `failure_reason=local-image-unavailable` at step `enter`, like any other sandbox that cannot be
  set up. A key that has been removed since the job was submitted is left out, as on a workstation
  that has none: no `/run/agcoord`, and no variable.
- A value the submitter's environment sets, even an empty one, is kept as for a native job and is
  never mounted. It enters the image only when the repository declares the name, and it names
  a path inside the image.
- The mount is not part of the [gate environment comparison](#declared-gate-environment). Its
  path is the same for every submitter and worktree, so lands in local images keep batching, and
  a batch's gate uses the key of the request that leads it.

The fallback an unmanaged broker uses when it has no `agcoord-image`, plain `bwrap`, has a
read-only root, so there `/run` is a read-only `tmpfs` that shows the image's own entries beside
`agcoord`, and an image without a `/run` directory is refused at step `enter`. An installed
`agcoord-image` too old to take the key runs the job without it and says so in the job's log.

#### GCP executor service account

The executor identity submits and cleans up cloud jobs; the runner identity executes
repository code; the result-cache client identity only reads and adds cached results.
Neither executor nor client keys are passed into cloud jobs. The Terraform module
`packaging/terraform/gcp-overflow-executor/` defines the executor account; each overflow
module's `executors` map grants it access to that project. See the
[executor setup and rotation guide](overflow_gcp.md#gcp-executor-service-account).

`agc overflow-gcp-batch create-executor-key` creates the executor credential.

`--project` takes the project that holds the account and `--iam-account` its `email` output;
`--account` names the owner's own login when it is not `gcloud`'s active account, and `agc
overflow-gcp-run create-executor-key` is the same command. The key is written to
`~/.config/agcoord/overflow-executor.json`, or to `--output PATH`, readable only by the user, in
the same way as the result-cache key: never partially, never over an existing file without
`--replace`, and never printed. The command prints activation instructions; rotation requires
activating the new key in `gcloud` before revoking the old key.

#### GCP Batch executor

`agc overflow-gcp-batch` runs a placed job on a Google Cloud Batch machine that exists only for
that run. Its project options match the
[Terraform module outputs and pool example](overflow_gcp.md#register-a-batch-or-cloud-run-pool).

This machine needs Docker or Podman and a `gcloud` that is signed in with permission to push to
the repository and submit Batch jobs, as a person or as an
[executor service account](#gcp-executor-service-account); the executor holds no credentials of
its own and asks for
everything through that `gcloud`. It acts as `gcloud`'s active account unless `--account
ACCOUNT` names another signed-in account, which every `gcloud` call of the executor then uses,
including the cleanup after the job, so a pool in a project of another Google account keeps
acting as that account whichever account is active. `--machine-type` fixes the Compute Engine machine type; without
it Batch chooses one that fits the job. `--machine-family`, `--fallback-auto`, and
`--fallback-wait` size the machine from a family and list machine types to try in order, as
[GCP Batch machine types and fallback](#gcp-batch-machine-types-and-fallback) describes.
`--spot` uses a Spot machine, which is cheaper but can be
preempted. `--runtime` selects the local container tool, `--privileged` adds `--privileged` to
the Batch container's `options` (also enabled automatically when `AGCOORD_OVERFLOW_PRIVILEGED=1`
is set for a `"privileged": true` pool), `--env NAME` passes one environment
variable into the container except `GOOGLE_APPLICATION_CREDENTIALS`, and `--poll-interval` sets
how often the job is checked. `--result-cache-key PATH` names the workstation's result-cache key
for jobs that run on this machine, as described under [GCP result cache](#gcp-result-cache), and
does nothing for a placed job.

For each job the executor builds the job's image on this machine, pushes the repository's
toolchain image as `toolchain` and the job's image as `run:RUN_ID-TOKEN` in the registry, and
submits one Batch job named `agcoord-RUN_ID-TOKEN` with a single task that runs the command in
that image by digest, where `RUN_ID-TOKEN` names this [attempt](#overflow-pools) at the job.
The registry login uses a short-lived access token in a private temporary directory, so the
operator's own container configuration is neither read nor changed. Because the toolchain stays
in the registry, later jobs upload only their source layer.

The machine is sized to the job: its CPU and memory requirements are the job's enforced `cpu` and
`memory` claims, or, for a job whose claims are only admission units, the claims named `cpu` and
`memory` in bytes. Enforced claims are also applied to the container as the limits described
above. The task carries the pool's `max_start_wait` plus `max_runtime` plus 60 seconds as its
own maximum run duration (see [Start wait and runtime](#start-wait-and-runtime)) and is never
retried, so a lost broker cannot leave a machine running and the command never runs twice.

The executor checks the job's state at each poll. It copies output from Cloud Logging at each
poll while a reader has [subscribed](#live-cloud-logs), or every five minutes otherwise. To preserve
the same line-for-line order as a local row (`stdout` and `stderr` merged onto one log file), the
container wrapper merges standard error into standard output at capture and tags each emitted line
or chunk with a per-run token and monotonic sequence number (splitting long lines under 16 KiB).
Reads stay anchored at the job's creation timestamp while advancing a `receiveTimestamp` lookback
window and deduplicating by `insertId`, so buffered lines or entries indexed out of
emission-timestamp order are still collected; each read fetches bounded pages (`--limit=500`)
and advances its timestamp cursor page by page if live polling falls behind, keeping pages
already received across transient errors without dropping or duplicating lines. Transient
live log-read failures are reported in the job's log (at least once) rather than dropped
silently. `LogRelay` strips the sequence tags, holds out-of-order chunks until earlier
sequences arrive, drains finished output under a dedicated three-minute budget with
30-second per-request timeouts and bounded retries before deleting the job, and flushes any
remaining lines in sequence order on finish (reporting on standard error if a sequence gap
remained). When output still cannot be read after retries, the executor reports the failure
and prints the exact `gcloud logging read` command so `agc log` tells the operator how to
fetch the job's logs later. Cloud Logging can hold every line of a finished job and still answer
a search without them for a while, so three reads in a row without a new entry end the drain only
once a line of the command has arrived. Until then the executor goes on reading within the
three-minute budget, with pauses that double from at most one second to 10 seconds, because all
jobs of a Google Cloud project share its quota of 60 log reads a minute. For example, output that
can first be found 40 seconds after the job ended is relayed in full. A command that prints
nothing therefore ends up to three minutes later than its job, with its own exit status and the
same report. AGCoord's own records in the log do not count as output, and a job that ended without
a command verdict, or whose verdict the broker did not accept, is not waited for. Output that
arrived only in part is not recognized as incomplete unless a sequence number is missing inside
it. Once Batch has finished a job with a command verdict, measured or
not, the executor reports `command-finished` with that exit status before it drains the
remaining output, so the broker gives the drain its four-minute collection grace instead of
stopping it at the pool's runtime bound (see [overflow claims](#overflow-claims)); the output is
drained even when that report fails, and a job that ends without a verdict is drained before
the executor exits without one. That includes a finished job whose `running` report the broker
never accepted, which ends without a verdict. `agc overflow-ssh` also merges standard
error into standard output inside the container before streaming. The executor
exits with the command's status. Operational failures or stops before the Batch job enters
`RUNNING` (such as registry login, image push, `gcloud` submission, stops while `QUEUED` or
`SCHEDULED`, and on unmeasured placements a pre-start Batch failure or cancellation) exit 123 so
the job is requeued and counts toward the pool's pre-start circuit breaker. On measured
placements, once Batch has accepted the job, a job that ends `FAILED` without preparation
evidence or ends `CANCELLED` fails closed with exit 125 so the command cannot run twice; only
an explicit preparation refusal from the VM preparation step exits 123 and enters destination
cooldown. After the job starts running, a task stopped by
Batch at the runtime limit exits 124, and any other failure that is Batch's rather than the
command's, such as a preempted Spot machine or lost contact, exits 125 so the run ends without
a verdict. When the job ends or is stopped, the Batch job and the attempt's tag of the job
image in the registry are deleted; deleting the Batch job is what stops its machine. The local
copy of the job's image is removed as soon as Batch has accepted the job, as
[Images and build cache on this machine](#images-and-build-cache-on-this-machine) describes. Identical sources build identical images, so another attempt, or another job of the
same source, can hold the very same image under its own tag. The image is therefore deleted with
the attempt's tag only when no other tag holds it, which Artifact Registry checks itself;
otherwise only the tag is removed, and the image goes with the last tag that holds it.

The executors' standard error is the job's log, so the progress reports `gcloud` prints there,
such as "Creating job... Done." and console links that name the project, are kept out of it.
What `gcloud` said is shown only when one of its commands fails, as part of the error.

Both Google Cloud executors keep following a job through `gcloud` calls that fail for a while:
a failed check of the job's state is repeated at the next poll, and only twelve failures in a
row end the run without a verdict.

#### GCP Batch machine types and fallback

Without `--machine-type` Batch chooses the machine itself, from the `e2` series. One
`--machine-type NAME` puts every job of the pool on that machine type, whatever the job claims.
Two further choices sit between those:

- `--machine-family FAMILY` sizes the machine to each job. The job gets the family's smallest
  predefined machine type that has at least the job's CPUs and memory, the same requirements
  the Batch task carries: the fewest CPUs first and, among those, the least memory. A job that
  claims no CPUs needs one, and a job that claims no memory needs none.
- Repeating `--machine-type` and `--machine-family`, in any mix, lists machine types to try in
  the order given. `--fallback-auto` adds Batch's own choice after them, and needs at least one
  of the two options before it.
- When the pool declares discrete `shapes` for the [constrained-placement CSP](placement_csp.md)
  (generated with `agc overflow-gcp-batch shapes`), the broker passes
  `AGCOORD_PLACEMENT_SHAPE=<name>` (`"host"` when `shapes` is omitted). Whenever
  `AGCOORD_PLACEMENT_SHAPE` names a concrete machine type (anything other than `"host"`), the
  executor tries that broker-selected machine type **first**, ahead of any `--machine-type` or
  `--machine-family` fallbacks, deduplicating repeated names. If fallback launches a different
  concrete machine type before the command runs, the executor reports the launched shape on its
  stage callback (`CoordinatorClient.report_overflow_stage(..., shape=<launched>)` /
  `agcoord-broker overflow-stage --shape <launched>`), and the broker reconciles
  `placement_shape`, the pool's active bucket allocations (`consume`), and
  `budget.cpu_hours_per_day` reservations and final settlement against the pool's declared
  `shapes` catalog (refusing any shape change after `running` is recorded).

The families are `e2`, `n2`, `n2d`, `n4`, `c2d`, `c3`, `c3d`, `c4`, and `c4d`, each as
`-highcpu`, `-standard`, and `-highmem`, and `t2d-standard` and `t2a-standard`. Two of them
need care, and neither was run on real Batch machines for this option:

- `t2a` machines are Arm (`arm64`). The job's image is built on the machine the executor runs
  on, so an `x86_64` image fails there; list `t2a` only when that machine builds `arm64` or
  multi-architecture images.
- `n4`, `c4`, and `c4d` machines boot only from Hyperdisk volumes, not from standard
  Persistent Disks. The executor names no boot disk, so the disk is Batch's default for the
  job. Check that a job starts on these series in your project before relying on them. A job
  whose machine cannot be created never starts, and is treated like any other machine type
  that cannot be had.

The machine
types are listed one by one, as `gcloud compute machine-types list` reports them, because
neither the CPU counts nor the memory follow one rule: `c3d` goes from 16 to 30 CPUs and `c3`
from 8 to 22, and `c3d-highcpu-30` has 59 GiB, not 60. A job that needs more memory than a
family gives its CPU count therefore gets a machine type of that family with more CPUs: 8 CPUs
and 24 GiB make `c3d-highcpu-16`. A series name without a family, such as `c3d`, stands for
all its families together, so the same job makes `c3d-standard-8`, and 8 CPUs with 4 GiB make
`c3d-highcpu-8`. An unknown family, a machine type name that is blank or malformed, a
`--fallback-wait` that is not a positive number, and `--fallback-auto` alone are refused when
the executor starts, before it builds anything.

A family with no machine type large enough for a job is left out for that job, with a line in
the job's log, and a machine type that two options give is tried once. When every listed family
is too small and `--fallback-auto` is absent, the job is refused before its image is built and
ends without a verdict (exit 125); set the pool's `max_claim` so that such a job is not placed
there.

```json
"executor": [
  "agc", "overflow-gcp-batch",
  "--project", "my-overflow-project",
  "--region", "us-central1",
  "--registry", "us-central1-docker.pkg.dev/my-overflow-project/agcoord-overflow",
  "--spot",
  "--machine-family", "c3d-highcpu",
  "--machine-family", "n2d-highcpu",
  "--fallback-auto"
]
```

The released Batch API takes one machine type per job, so the order is kept by the executor
rather than by Batch. The job's image is built and pushed once. The first machine type is
submitted as the job `agcoord-RUN_ID-TOKEN`, exactly as a run without fallback is, and the
machine type at position *N* in the list, counted from zero, as `agcoord-RUN_ID-TOKEN-fN`. While
another machine type is left to try, the executor gives up the one in use when:

- Batch refuses the submission with an error that names the machine type, a quota, or
  exhausted resources. A refused login or permission (`PERMISSION_DENIED`, `UNAUTHENTICATED`),
  or any other failure of the submission, ends the attempt as it does without fallback.
- The job is `QUEUED` or `SCHEDULED` and its status events report a zone without such a
  machine available (`ZONE_RESOURCE_POOL_EXHAUSTED`, "does not have enough resources"), or that
  a CPU quota of the machine's family is exhausted: `CPUS_PER_VM_FAMILY`, or a family's own
  quota such as `C3_CPUS` or `N2D_CPUS`. The event may name one zone of the region; the
  executor does not wait for Batch to try the others.
- The job becomes `FAILED` without the executor having seen it `RUNNING` and without any
  execution of its task. This applies to unmeasured placements only: a measured placement
  whose job ends keeps the evidence rule described above, and is never given another machine
  type.
- The job is still `QUEUED` or `SCHEDULED` `--fallback-wait` seconds after it was submitted
  (default 180). The wait counts from the job's submission, so it leaves out the image build
  and push that the three to five minutes measured under
  [start wait and runtime](#start-wait-and-runtime) include. The default is a judgement, not a
  measurement: a wait shorter than a machine takes to start gives up machines that were about
  to start, so raise it for a pool whose machines start slowly.

A quota that is no family's own, such as `CPUS`, `CPUS_ALL_REGIONS`, or `IN_USE_ADDRESSES`,
is not a reason to fall back at once, because the next machine type may meet it too; such a
job waits for the fallback wait like any other that has not started. The last machine type in
the list is never given up: it waits for its machine until the pool's
[start wait](#start-wait-and-runtime) stops the executor, as a run without fallback does.

The command never runs twice, because a job is replaced only when its whole history shows
that its task never started:

1. The executor reads the job's state again. A job that has become `RUNNING` or `SUCCEEDED`
   is followed to its end from that state, and no other machine type is tried. A state that
   cannot be read, or that Batch does not name (`STATE_UNSPECIFIED`), confirms nothing: the
   job keeps its place and the check is made again at the next poll.
2. A job that is `QUEUED` or `SCHEDULED` is cancelled (`gcloud batch jobs cancel`), not
   deleted, and the executor waits until Batch shows it `CANCELLED`. A job can start between
   the read of its state and the cancellation; a cancelled job stays in Batch with its
   history, which is what makes that visible. A job that is `FAILED` by itself is already at
   rest and is not cancelled.
3. The executor then reads the job and its task afresh. Any of these counts as a start: a
   `RUNNING` state the executor saw while it waited for the cancellation, time the job spent
   running (`runDuration`), a status event of the job or of the task that names `RUNNING`, a
   task that is or was `RUNNING`, `SUCCEEDED`, or `FAILED`, any execution of the task with or
   without an exit code, and, on a measured placement, the preparation step's report from the
   machine. When Batch never created the task, `gcloud batch tasks describe` answers "not found"
   (such as `Could not fetch resource: Resource "..." was not found.` or `NOT_FOUND`); that
   counts as proof that the task never started only when the job's own status proves it never
   left `QUEUED` (a final `CANCELLED` or `FAILED` state, readable `statusEvents` showing
   `QUEUED` with no `SCHEDULED`, `RUNNING`, `SUCCEEDED`, or `ASSIGNED` event, no non-zero
   `runDuration`, no allocated instances, and no unexpected or executed task-group counts).
   Any other task-read failure (such as permission denied, timeouts, invalid JSON, or server
   errors), a "not found" task whose job status does not prove it never left `QUEUED`, or an
   answer that is not a job or a task with its status shows nothing either way, and counts as a
   read that failed.
4. Only a job without any of them is deleted, and only then is the next machine type
   submitted. Its deletion also stays in the cleanup that runs when the executor ends, so a
   deletion that fails does not hold up the next machine type: the job can no longer start.

A job that the executor cancelled and that turns out to have started, or whose history cannot
be read after three tries, ends the attempt without a verdict (exit 125) and nothing more is
submitted: the cancellation may have stopped a running command, so it must not run again. A
job that failed by itself and whose task ran is not replaced either, and ends as it does
without fallback. A cancellation that Batch refuses leaves the job in its place, and it is
asked for again at the next poll. Each fallback is one line in the job's log that names the
machine type given up, the reason, and the machine type tried next.

What remains outside this guarantee is what Batch itself reports: the check trusts that a
task that started leaves at least one of the traces above in the cancelled job or its task.
It was exercised against a stand-in for Batch, not against a real job that started during its
cancellation.

Fallback changes none of the run's bounds. All machine types share the one start wait, which
the broker counts from placement, so keep the fallback waits of the machine types before the
last, and the time Batch takes to cancel a job, well inside `max_start_wait`. Every job
carries the same maximum run duration. The `submitted`, `scheduled`, and `running` stages are
reported once for the run, whichever job reaches them. A stop deletes the job in use; when
that job had not started, the executor exits 123 as described above, whatever was given up
before it. A stop that arrives once the executor has asked for a job's cancellation cannot
say that the job never started, whatever state Batch still shows for it, so the executor does
not report the run as not started. The last machine type ends the attempt exactly as the only
job of a run without fallback does.

Cancelling needs no further grant: `roles/batch.jobsEditor`, which the
[executor's account](overflow_gcp.md#gcp-project-for-overflow-executors) already holds, is the
role Google documents for it.

Spot capacity and quotas differ by machine family. A project needs CPU quota for every family
it lists, as [the project guide](overflow_gcp.md#gcp-project-for-overflow-executors) describes.

#### GCP Cloud Run executor

`agc overflow-gcp-run` runs a placed job as a Cloud Run job that exists only for that run. It
takes the same project, region, registry, service account, and `--account` as the Batch
executor, and the same `--env` and `--result-cache-key` options; `--env` never passes
`GOOGLE_APPLICATION_CREDENTIALS` into the job here either. It is not faster to start: measured
once in `us-central1`, a job's first output arrived 89 seconds after the executor started,
against 81 seconds on Batch. What it offers is no machine to manage, at the cost of being smaller
and limiting less. See the
[Cloud Run pool example](overflow_gcp.md#cloud-run).

One Cloud Run job gets at most 8 CPUs and 32 GiB of memory, so give the pool a `max_claim` that
says so; a larger job then goes to the next pool instead of failing here. Cloud Run does not
support privileged containers: if a privileged placement (`AGCOORD_OVERFLOW_PRIVILEGED=1`) or
`--privileged` reaches `agc overflow-gcp-run`, it fails closed with exit status 125 before
building or pushing any image. Cloud Run can enforce
only `cpu`, `memory`, and `tmpfs` claims. A limit on `swap` always holds, because Cloud Run has
none. A `required` claim of any other kind, such as an inode or process limit, is refused with
exit status 125 before anything is built, so list in the pool's `capacities` only the resources
Cloud Run provides: a job that claims anything else is then never placed here.

The executor chooses the smallest Cloud Run size that holds the claim, from 1, 2, 4, 6, or 8
CPUs. Scratch space is held in memory on Cloud Run, so a `tmpfs` claim becomes sized in-memory
scratch space at `/tmp` and is added to the memory the job is given. A job that claims no memory
gets the most its CPU count allows, 4 GiB for each CPU; claim memory to pay for less. The job
carries the pool's `max_start_wait` plus `max_runtime` plus 60 seconds as its own timeout (see
[Start wait and runtime](#start-wait-and-runtime)) and is created to never retry, and the
executor reads the created job back and refuses to execute one that Cloud Run would retry.

Cloud Run's [in-memory volume API](https://cloud.google.com/run/docs/reference/rest/v1/Volume#EmptyDirVolumeSource)
exposes a medium and size limit, with no `exec`/`noexec` mount option or documented
executability guarantee. The executor therefore refuses a required `tmpfs` binding with
`"exec": true` before building or pushing an image, and skips a best-effort one. Other tmpfs
bindings use Cloud Run's managed mount defaults; they carry no `noexec` guarantee. Use SSH or
Batch when scratch executability must match the local binding.

Cloud Run applies the CPU limit from outside the container, and the container cannot read it:
`nproc` and the processor count Python or a test runner sees can be larger than the CPUs the job
claimed (a 2-CPU job saw 6), and the cgroup limit files are not readable. A command that sizes
its parallelism from the visible processor count oversubscribes its claim and runs slower, so
give it the count to use, for example `make -j2`. For `pytest -n auto` the executor does that, as
[every overflow executor](#pytest-workers-in-an-overflow-job) does.

Output is relayed from Cloud Logging on the [same subscription schedule](#live-cloud-logs) as
Batch. The relay copies the command's standard output and standard error as the
job's output, and what Cloud Run itself reports about the job on standard error. A line the
command printed as JSON is relayed as JSON. Reads page, catch up, report transient failures, and
print a recovery `gcloud logging read` command exactly as for Batch, output of which no line has
arrived yet is waited for in the same way, and once the execution
finished with a command verdict the executor reports `command-finished` before draining the
remaining output, so the drain runs under the broker's four-minute collection grace rather than
the pool's runtime bound. A finished execution is drained too when it ends without a verdict, as
one does when the broker never accepted that it was running. The executor exits with the command's
status. Pre-start failures or stops before the Cloud Run
execution enters `RUNNING` (such as registry login, image push, job creation, `maxRetries`
refusal, or `PENDING` failure/cancellation/stop) exit 123 so the job is requeued and counts
toward the pool's pre-start circuit breaker. Once the execution has started, when Cloud Run ends
the job without an exit status from the command, for example at a memory limit, the executor
exits 125 and the run ends without a verdict. As with Batch, the Cloud Run job is named
`agcoord-RUN_ID-TOKEN` and the job's image `run:RUN_ID-TOKEN` after the
[attempt](#overflow-pools). When the job ends, the Cloud Run job and the attempt's tag of the
job's image in the registry are deleted, the image itself only when no other tag holds it; when it
is stopped, its execution is cancelled first. The local copy goes as soon as Cloud Run has
accepted the job, as for Batch.

### Unpacked repository images

`agc image` keeps unpacked copies of repository images on this machine. A copy holds the files of
the image that the repository [declares for overflow](#repository-opt-in-and-the-job-image), so
they can be used without a container. Pass `--local-image` to `agc run` to run a local check inside
the repository's unpacked image using AGCoord's dedicated root-owned entry binary
(`agcoord-image`) with a writable memory-accounted overlay filesystem.

```bash
agc image prepare [--checkout PATH] [--state-dir PATH] [--json]
agc image list [--state-dir PATH] [--json]
agc image remove IMAGE [--state-dir PATH] [--json]
agc run --local-image --label "Run checks in image" --resource cpu=1 --resource tmpfs=1073741824 --resource tmpfs_inodes=65536 --resource memory=2147483648 -- pytest -q
```

**`prepare`** gets the image that `.agcoord/overflow.json` declares in the checkout, unpacks it if
there is no copy of it yet, and prints where the files are. It needs no broker. It needs Docker or,
without Docker, Podman. The steps have these names in messages:

| Step | What happens |
| --- | --- |
| `build` or `fetch` | The container tool builds the Dockerfile as the overflow executors do, or pulls the named image if it does not have it. The result is the image's content ID. |
| `wait` | Another process holds the lock for this image or for the store, or a placed job is [removing unused images](#images-and-build-cache-on-this-machine) from the container tool. |
| `check` | The files of an existing copy are compared with the record made when it was unpacked. |
| `room` | Older images are deleted if the new one would not fit otherwise. |
| `export` | The container tool writes out the image's files. It creates a container for this, never starts it, and removes it afterwards. |
| `unpack` | The files are written to a new directory, flushed to disk, and published by a rename. |

The copies are in `<state-dir>/images/`, one directory per content ID:

- `rootfs/` holds the image's files. All of them belong to the user who ran `prepare`. The image's
  own device files in `/dev` are left out, and a directory that its owner may not list is opened
  to the owner.
- `image.json` holds what an image keeps outside its files (`environment`, `user` and
  `working_directory`), the number of entries, the disk they use, and a digest for the check.
- `use.json` holds the time of the last use and the processes that use the copy.

**One unpack for all callers.** Callers that need the same image at the same time unpack it once;
the others wait and use that copy. The store unpacks one image at a time.

**Never half a copy.** A directory named after an image is complete, also after a crash, a
`SIGKILL` or a power loss. What a killed `prepare` leaves has another name, is never used, and is
removed by the next `prepare` of any image.

**Checked before every use.** The check covers the path, type, mode, size, link target and change
time of every entry. It finds a file that was removed, added, shortened or rewritten, even if its
size and modification time were put back, because a process cannot set the change time. It does
not read file contents, so it does not find damage on the disk itself. A damaged copy is removed and
the image is unpacked again. If a live process still uses the damaged copy, that process keeps its
files, and they are deleted by the first `prepare` after it ends.

**When a step fails**, the whole preparation is tried again, at most three times and within 15
minutes in total, waiting for other processes included. Then `prepare` prints one
`AGCoord: incident:` line that names the step, and exits with status 125. It offers nothing in place
of the image. A missing or invalid declaration is refused at once with exit status 2.

**The limit.** All copies together must fit within `image_store_limit` bytes (20 GiB by default)
in the optional owner-only `images.json` beside `config.json`
([host configuration](#coordinator-owned-gate-trees)). The disk must stay at most 89% full so
that `df` shows less than 90%. Under the store lock, `prepare` checks both bounds before unpacking
with the size the container tool reports, watches the disk during unpacking, and checks both bounds
again after writing the files and records, just before publication. Idle copies go first in order
of least recent use. A live process protects its copy, even when that copy has been set aside.

**How space is counted.** A size shown to an operator, a measurement for the store limit and
space freed on disk serve different purposes.

- **Admission requires a complete measurement.** The limit counts the blocks currently allocated
  to the files and directories below each `rootfs/`, including growth since unpacking. It also
  counts stray files in a damaged copy, such as a tree moved aside inside the copy. A hard-linked
  inode counts once per copy even if a link disappears during the scan. The store retries a scan
  interrupted by an unlink or a detected change. A file can grow without changing its directory,
  so admission requires two complete walks to agree on each copy's size. A partial scan or the
  bytes in `image.json` cannot establish that a new image fits.
- **A failed measurement stops admission.** If a required scan still fails, the `room` step
  follows the retry policy above. The final incident names the copy and `prepare` exits 125.
  Wait for any users, remove the named image with `agc image remove IMAGE`, and retry.
  For a set-aside copy, wait for its users to exit and retry so the store can clean it up.
  Reusing a verified image requires no new space and no scan of other copies.
- **The filesystem decides disk space.** The store reads free space with `statvfs`. It plans
  evictions from the blocks still present, including the copy's metadata. A file with links
  outside the proposed deletions cannot free its blocks. After eviction the store measures
  both bounds again. A missing or shortened file earns no credit for its former size, and even
  an unlinked file may still occupy space while open.

A process uses a copy from the moment it has prepared it until it ends. For `agc image prepare` at
a shell that is the command itself, so nothing protects a copy that you go on to use by hand, except
that it is the most recently used one.

**`list`** shows each published image with its size on disk, its last use, and whether a process
uses it (along with the holding PIDs). It also shows set-aside copies (for example a damaged copy
that was replaced) while live processes still hold them, marked as `yes, removing (<pids>)` so
operators can see every copy that counts against the limit. With `--json` it prints `images`, a
list of objects with `image` (the content ID), `bytes`, `last_used`, `processes` (the PIDs of the
live processes that use it), and `published` (`true` for published copies, `false` for in-use
set-aside copies). If an image is republished under the same ID during a listing, the store
reads the replacement's size and use record together.

A damaged copy stays visible and removable even when its `rootfs/` is missing or unreadable.
If the current size cannot be shown, `list` labels the unpack size as `recorded`, or shows
`unknown` when that record is also unavailable. In these cases JSON adds `size_source` with
the same label and `bytes` is the recorded count or `null`, respectively. Removal needs no
size measurement and still refuses a copy in use.

Invalid `images.json` content, including invalid UTF-8, is refused with `image-config-invalid`.

**`remove`** deletes one image, given its content ID or the start of it. It refuses an image in use.

The images that the container tool itself keeps are separate, and none of these commands removes
them.

#### Named repository caches

When `.agcoord/overflow.json` declares `"caches": ["pip", ...]`, local-image jobs mount each
declared cache writable at `/cache/NAME` from an AGCoord-owned, owner-only directory under
`<state-dir>/caches/<repo_key>/<name>/data/`. `<repo_key>` is derived from the canonical
repository identity (matching the broker's `repository_id`), so every worktree, check, `full`,
and `land` gate tree of one repository shares the same caches while distinct repositories never
share or read one another's caches.

Inside the Bubblewrap sandbox, `/cache` itself is mounted as an empty `tmpfs` (shadowing any
image `/cache` entries or symlinks) with only the declared `/cache/NAME` bind mounts writable and
`/cache` remounted read-only so jobs cannot create undeclared entries or escape `/cache`. While a
local-image job runs, `use.json` records its PID, process start token, and lease token so active
caches cannot be evicted mid-run; crash-killed processes drop their pin automatically once they
exit.

All named caches together are bounded by `cache_store_limit` in the optional owner-only
`caches.json` beside `config.json` (default 20 GiB) and by the 89% filesystem fullness bound.
Eviction runs both before starting a job and after a job releases its caches, removing the least
recently used idle entries until both bounds hold (or refusing `room` if pinned in-use caches
alone exceed a bound). Idle caches that grow beyond `cache_store_limit` are evicted cleanly so
caches cannot grow unboundedly.

```bash
agc cache list [--state-dir PATH] [--json]
agc cache remove NAME [--checkout PATH | --repo PREFIX] [--state-dir PATH] [--json]
```

**`list`** shows each cache entry's repository key prefix, cache name, measured size, last use,
and whether live processes use it (`--json` emits `caches`). **`remove`** deletes one idle cache
entry for the selected checkout or `--repo` prefix/repository ID, refusing active caches with
`cache-in-use`. Invalid `caches.json` content is refused with `cache-config-invalid`.

#### Running local jobs in an unpacked image (`agc run --local-image`)

`agc run`, `agc full`, and `agc land` can run a local job inside the unpacked copy of the
repository's declared toolchain image (`.agcoord/overflow.json`), either by declaring
`local_image = true` in `[gate]` or `[run]` of `agcoord.toml` (`[tool.agcoord]`) or by passing
`--local-image` on the command line (and `--no-local-image` to override a repository default and
run one job natively). The broker wraps the submitted command through the AGCoord local-image
executor (`python -m agcoord.local_image`), which prepares and checks the image through the image
store, marks it in-use for the job's lifetime, and enters the unpacked image through
`/usr/libexec/agcoord/agcoord-image` (or `/usr/libexec/agcoord/agcoord-image-bwrap` when both the
host opted in via `agc host install/upgrade --enable-local-image-bwrap` and the job requested
capability `bwrap`). For `agc land`, the land worker itself stays native (because it needs Git and
forge credentials); only its gate invocation — including every batch slice and bisection step — runs
through the local-image executor, resolving the image from the exact tree being gated so a PR or
batch that modifies `.agcoord/Dockerfile` or `.agcoord/overflow.json` is gated in the changed
image. Because the sandboxed job remains an ordinary child of its worker, CPU, memory, process,
scratch, and inode claims, cancellation, and preemption act on it exactly as on a native job and
leave no process, mount, or scratch behind.

- **Independent of `no_overflow`:** `local_image = true` controls only how a job executes when
  placed on this machine and does not disable overflow pools. Without `no_overflow = true` (or
  `--no-overflow`), eligible jobs may still overflow to a configured pool when this machine is
  busy; an overflow-placed run reports `local_image: false`, `local_image_id: null`, and
  `Execution: overflow (<pool>)`. Combining explicit `--local-image` with `--runtime` selectors
  that exclude `local` is refused (`local-image-placement-conflict`).
- **Required claims and capabilities:** `--local-image` (or `local_image = true`) requires a valid
  `.agcoord/overflow.json`, local image sandbox entry support, and a bounded scratch claim
  (`tmpfs` or `project-quota`) for `/tmp`. Submissions missing any of these are refused before
  entering the queue, naming what to claim. Requests for `require_capabilities = ["bwrap"]` (or
  `--require-capability bwrap`) run inside `--local-image` only when the managed host opted in
  with `--enable-local-image-bwrap`; otherwise they overflow to a `bwrap`-capable pool or refuse
  before queuing when overflow is disallowed or no capable pool exists. Requests for capability
  `userns` never execute inside `--local-image` because raw `unshare -U` is intentionally withheld
  at every level inside local-image sandboxes.
- **Process and mount contract:**
  - By default (`"read_only_rootfs": false` or omitted in `.agcoord/overflow.json`), the unpacked
    root filesystem is backed by a **writable `overlayfs` (`userxattr`)** whose `upperdir` and
    `workdir` reside on a private `tmpfs` inside the job's existing memory cgroup v2. Writes to
    `$HOME`, `/var`, `/etc`, `/opt`, and system paths succeed for the lifetime of the run (without
    mutating the unpacked image store) and are strictly bounded by the job's `memory` claim,
    triggering kernel `memory-oom` if exceeded.
  - When `.agcoord/overflow.json` declares **`"read_only_rootfs": true`**, `agcoord-image` (and
    `agcoord-image-bwrap`, when nested `bwrap` is enabled) passes `--read-only-rootfs`: `/` (and
    `/usr` under `--bwrap`) is remounted read-only (`ro` in `/proc/mounts`, `noexec=false` so image
    binaries under `/bin`, `/usr/bin`, `/usr/local/bin`, and `/opt` remain executable, while writes,
    unlinks, and renames under `/`, `/opt`, `/usr`, `/usr/local`, and `/etc` fail with `EROFS`). A
    separate per-run writable directory (`01777`, backed by the job's cgroup-accounted pivot
    `tmpfs`, distinct from `/tmp`) is mounted at `/var/tmp`, and whenever the image user's `$HOME`
    is an absolute normalized path other than `/` and outside `/workspace`, `/tmp`, `/var/tmp`,
    `/cache`, `/dev`, `/proc`, and `/sys`, `$HOME` is mounted writable from the cgroup-accounted
    pivot `tmpfs` — as a single-level copy-up `overlayfs` directly over the unpacked host rootfs
    `$HOME` directory when present (preserving Dockerfile-shipped dotfiles without mutating the
    image store or stacking `overlayfs` on `overlayfs`), or as a fresh writable directory (`0755`)
    when absent in the rootfs (failing closed if a symlink or non-directory sits along `$HOME`).
    The unmanaged Bubblewrap fallback (`--ro-bind <rootfs> /`) likewise provides writable `tmpfs`
    mounts at `/var/tmp` and non-excluded `$HOME` when `"read_only_rootfs": true` is set.
  - When the host opted in (`--enable-local-image-bwrap`) **and** the job requires capability `bwrap`,
    `agcoord-image-bwrap` bind-mounts AGCoord's root-owned static, permissively/LGPL-packaged
    `/usr/libexec/agcoord/nested-bwrap/usr/bin/bwrap` read-only onto `/usr/bin/bwrap` and enforces
    kernel VFS immutability: `/usr` is a dedicated mount point and both `/usr/bin` and
    `/usr/bin/bwrap` are bind-mounted read-only, so attempts to unlink or overwrite
    `/usr/bin/bwrap` or rename `/usr/bin` or `/usr` fail with `EROFS` or `EBUSY` while
    `/usr/local`, `$HOME`, `/var`, `/etc`, `/opt`, `/tmp`, and `/workspace` stay writable. Ordinary `--local-image` jobs without capability `bwrap` run under
    `agcoord-image` / `agcoord-image-job`, never mount `/usr/libexec/agcoord/nested-bwrap`, and
    remain denied access to nested `bwrap` even on opted-in hosts.
  - The checkout is bound writable at `/workspace` (also the default working directory when the
    image's `WorkingDir` is empty or `/`), with `.git` hidden (a read-only empty tmpfs for a `.git`
    directory, or `/dev/null` for a `.git` worktree file) so Git sees no repository, matching
    overflow pools.
  - The job's bounded scratch is bound at `/tmp` with `TMPDIR=/tmp`, `TMP=/tmp`, and `TEMP=/tmp`.
  - Any caches declared in `.agcoord/overflow.json` (`"caches"`) are bound writable at
    `/cache/NAME` from `<state-dir>/caches/<repo_key>/<name>/data/`, inside a read-only `/cache`
    `tmpfs` that shadows any image `/cache` entries or symlinks.
  - The workstation's [result-cache client key](#gcp-result-cache), when a native job
    on this machine would receive it, is bound read-only at
    `/run/agcoord/result-cache-client.json`, in the same read-only `/run/agcoord`, and the job gets
    `GOOGLE_APPLICATION_CREDENTIALS` naming that path. See
    [the key inside a local image](#the-result-cache-key-inside-a-local-image).
  - Image `Env`, `User` (mapped to the broker's user), `WorkingDir` (default `/workspace`),
    umask inherited from the broker worker, `no_new_privs` (`CapBnd=0`, `CapEff=0`), minimal `/dev`
    (including an isolated `devpts` mount at `/dev/pts` and `/dev/ptmx -> pts/ptmx` for
    container-scoped pseudoterminals), host `/proc`, read-only `/sys`, `/etc/resolv.conf`, and
    `/etc/hosts` are applied.
  - Only declared variables enter the image from the submitter (`[run] environment` for checks,
    `[gate] environment` for `full` and `land` gates); when undeclared, no submitter variables
    enter. `PATH` and `HOME` always come from the image even if listed. No broker control socket
    and no `AGCOORD_*` or `_AGCOORD_*` environment variables are exposed inside the image, whether
    they come from AGCoord, the image, or the submitter, with one exception: the variable of the
    next item.
  - The gate of a [multi-PR batch slice](#batching-and-bisecting-queued-lands) gets its
    empty failure-attribution file at `AGCOORD_BATCH_ATTRIBUTION_FILE=/run/agcoord/batch-attribution.json`,
    the same path on every host. `/run/agcoord` is a private read-only `tmpfs` that holds only this
    file and, when the job receives one, the read-only result-cache key. The gate can write and truncate the file in place, but removing, renaming, or replacing it,
    or adding another file, fails with `EROFS` or `EBUSY`. It stays writable when
    `"read_only_rootfs": true` makes `/` read-only. The host file lies outside every other
    mount of the image, in the `land` worker's scratch, so what a gate writes still counts against
    the `land` request's scratch claim. A symlink or anything else that is not a regular file is
    refused as an `enter` failure. No other local-image job (`agc run`, `agc full`, or a one-PR
    `land` gate) has the variable or the file; such a job has `/run/agcoord` only when it
    receives [the result-cache key](#the-result-cache-key-inside-a-local-image), and then the
    directory holds the key alone. An installed `agcoord-image` older than this
    contract still runs the batch gate, but without the file: the job log says so, and a failure is
    bisected until the host is upgraded.
- **Differences from overflow pools that remain:** host kernel and processor, the host's network,
  host processes visible in `/proc`, no container `HOSTNAME`, ignored files present in the local
  checkout, no raw `userns` (`unshare -U` denied inside every local-image domain), nested `/usr/bin/bwrap`
  only via explicit host opt-in plus `--require-capability bwrap` (single nesting level, no third
  level inside nested `bwrap`), and overlay writes accounted against memory rather than container
  root disk.
- **Failure path:** if `build`/`fetch`, `wait`, `check`, `room`, `export`, `unpack`, or `enter`
  fails after 3 attempts within 15 minutes, the job ends `failed` with exit status 125 and
  `failure_reason=local-image-unavailable`, emitting an `AGCoord: incident:` line naming the
  failing step in both the job log and the broker journal. The command never falls back to native
  execution. The broker learns this via a stage report, so a command's own exit status 125 inside
  the image is not misclassified as `local-image-unavailable`, and a land preflight refusal
  (`head-changed`, `stale-main`, `pr-not-ready`, `merge-error`, `avoided-commit`) keeps its own
  reason.
- **Broker compatibility:** an older broker that does not advertise local-image support is refused
  cleanly by the client (`broker-local-image-unsupported`) rather than silently running natively.
- **Queueing during image preparation:** while one admitted local-image job for a repository is
  still preparing its image (before it reaches `prepared`, `enter`, or `unavailable`), subsequent
  local-image jobs targeting that same repository on this machine remain `queued` without holding
  CPU, memory, or scratch claims, and report `local-image-prepare:<run_id>` in `blocked_by`
  (`agc show`, `agc --json show`, `agc --json list`, and `agc tui`), with `agc list`, `agc show`,
  and the `agc tui` detail modal displaying `queued (image prepare)`. Native jobs for the same
  repository and jobs for other repositories continue to schedule normally, and overflow-eligible
  local-image jobs are not blocked from overflowing to an available pool while this machine
  prepares the image. As soon as the preparing job finishes preparation (even while its command
  is still running), fails (`local-image-unavailable`), is cancelled, is preempted, or its worker
  exits abruptly, the hold clears immediately so queued local-image jobs schedule without ever
  being stranded.
- **Visibility:** `agc list`, `agc show`, `agc --json show`, `agc --json list`, and `agc tui`
  report whether a local job ran natively or in a local image (`local_image`), record its content
  ID (`local_image_id`), and show when a queued job is waiting on image preparation
  (`local-image-prepare:<run_id>` in `blocked_by`, `queued (image prepare)` in status output).

### Delegated cgroup v2 lifecycle

The built-in `cgroup-v2` backend owns process-tree lifecycle and, when the matching controllers
are delegated, aggregate CPU bandwidth, task counts, memory, swap, and explicitly mapped block
I/O. Both broker implementations expose the same binding and receipt contract; the Rust owner
performs its probe, leaf lifecycle, controller operations, namespace setup, tmpfs supervision,
measurement, recovery, and cancellation inside the single executable described by the
[native broker architecture and security contract](native_broker.md). Configure one exclusive
delegated root and explicitly bind the capacity names before the broker starts:

```json
{
  "capacities": {"jobs": 2, "cpu": 4, "pids": 128},
  "bindings": {
    "cpu": {
      "kind": "cpu",
      "unit": "logical-cpu",
      "mode": "required",
      "backend": "cgroup-v2"
    },
    "pids": {
      "kind": "processes",
      "unit": "processes",
      "mode": "required",
      "backend": "cgroup-v2"
    }
  },
  "cgroup_root": "/sys/fs/cgroup/user.slice/example.slice/agcoord.service"
}
```

```bash
agc run --label "cgroup tests" --resource cpu=2 --resource pids=64 -- python -m pytest -q
```

The root must be an absolute, real directory on the unified cgroup v2 hierarchy, writable by
the broker, dedicated to that state directory's owner, and an ancestor of the broker so its
children can be moved within the delegation boundary. Its cgroup2 mount must be read-write with
`nsdelegate`; unprivileged user, cgroup, and mount namespaces must also be available. The probe
creates and removes an empty child to verify delegation, `cgroup.kill`, namespace rooting, and
controller-file protection. It publishes only stable refusal codes and controller
capabilities—never the configured path or an operating-system exception. Missing CPU or PID
controllers, an unsupported valid kind/unit, or a setting that cannot be written and read back
fails a `required` run before user code with exit status 125; `best-effort` records the refusal
and runs without claiming application. A syntactically invalid binding is rejected when the
broker configuration is loaded.

Before creating a typed leaf, AGCoord enables only its requested controllers in
`cgroup.subtree_control` at the configured root and private owner node. Both must be empty inner
nodes for domain controllers; a populated or partially delegated boundary is a preparation
failure, never a reason to run a required job without its limit.

For systemd-managed hosts, place the broker in a dedicated service or scope with `Delegate=yes`
and give AGCoord that unit's delegated cgroup, rather than a slice or the hierarchy root. On
systemd 254 or newer, `DelegateSubgroup=supervisor` keeps the broker out of the inner node that
distributes controllers. Keep systemd as the single writer above that boundary. For
direct delegation, a privileged manager must create one exclusive subtree, place the broker in
a supervisor child of that boundary, and grant only the delegatable directory and membership
files to the broker user; do not recursively change ownership of controller files. The kernel's
[cgroup v2 delegation contract](https://www.kernel.org/doc/html/latest/admin-guide/cgroup-v2.html#delegation)
and systemd's
[delegation guidance](https://systemd.io/CGROUP_DELEGATION/) are the authoritative host setup
references.

Ubuntu hosts may additionally set `kernel.apparmor_restrict_unprivileged_userns=1`. On those
hosts, an otherwise correct systemd delegation can probe as unavailable with
`reason=namespace-mapping-failed`: the unconfined broker is moved into Ubuntu's restrictive
user-namespace profile before it can write its private UID and GID maps. Do not disable that
host-wide policy merely to start the broker, and do not switch a binding to `required` until the
backend probe succeeds. Attaching `userns` permission to a general-purpose Python interpreter,
including one copied into a root-owned virtual environment, is not a narrow workaround: the
broker account could invoke that interpreter directly with arbitrary code under the same
permission. A general-purpose interpreter therefore has no supported AppArmor exception for
this host policy. The Rust executable provides the narrow broker-specific target, but it does not bypass
AppArmor by itself: use the native backend only after the documented host package and broker
profile are installed and verified. Otherwise keep the cgroup backend disabled unless the
administrator deliberately accepts a broader account-level user-namespace opt-in.
The supported service, AppArmor policy, preflight, installation, and real enforced-receipt
procedure are defined by the [native host runbook](native_host.md).

For each run, AGCoord creates an owner-specific, collision-safe leaf and records device/inode
identities plus a random ownership token in the private spool. The existing launcher stays
blocked while the broker moves it into that leaf and verifies membership. On real cgroupfs, the
launcher then creates private cgroup and mount namespace views rooted at the leaf; `nsdelegate`
keeps the parent controller files kernel-unwritable while descendants may only redistribute
resources beneath the run boundary. The configured root and internal isolation marker are
removed from the job environment.

`cpu/logical-cpu=N` is a hard aggregate fair-scheduler bandwidth ceiling, not a worker count or
affinity request. AGCoord uses a fixed 100000µs period and writes `cpu.max` as
`N*100000 100000`; integer allocations therefore need no quota rounding. It deliberately leaves
`cpu.weight` unchanged. It does not write `cpuset.cpus`, so a CPU binding makes no placement,
NUMA, exclusive-core, or affinity claim. Realtime scheduling is outside this bandwidth contract.

CPU peak measurement samples `cpu.stat usage_usec`, divides each usage delta by elapsed wall
time, and rounds a positive fractional result upward to a conservative integer logical-CPU
peak. If `nr_throttled` or `throttled_usec` reports throttling, one deduplicated
`cpu-throttled` resource event is retained. The event is a stable violation fact rather than raw
kernel text; the applied map retains the exact logical-CPU limit.

`processes/processes=N` writes `pids.max=N` for the complete run subtree. The kernel counts tasks,
including threads, so the blocked launcher and every later descendant consume this shared limit;
PID exhaustion returns `EAGAIN` to the owning run and does not cancel sibling runs. Peak usage
comes from `pids.peak` when the host provides it, otherwise from broker samples of
`pids.current`. A nonzero `pids.events max` counter records one deduplicated `pids-limit-hit`
event. Normal completion and cancellation capture final CPU and PID measurements after the leaf
is unpopulated but before it is removed.

`memory/bytes=N` writes the hard `memory.max=N` envelope for the complete run subtree and sets
`memory.oom.group=1`, so a local hard-limit OOM terminates the run as one workload instead of
leaving a partial process tree. With no explicit `swap/bytes` binding on that run,
`memory.swap.max` defaults to `0`; a RAM budget therefore cannot silently consume unbounded host
swap. With no `memory-high/bytes` binding, `memory.high` keeps its disabled `max` default.

`memory-high/bytes=N` writes the reclaim and throttle boundary `memory.high=N`; if no hard memory
binding is present, `memory.max` and `memory.swap.max` retain `max` and
`memory.oom.group` remains `0`. A high value above an explicitly requested hard value is refused
as `memory-limit-impossible`. Crossing the high boundary records `memory-high-throttled`, and
nonzero per-cgroup PSI stall totals record `memory-pressure`; neither is reported as an OOM.

`swap/bytes=N` writes `memory.swap.max=N`. A positive explicit swap budget is refused as
`swap-disabled` when `/proc/meminfo` reports no host swap. Missing controller files, an
undelegated memory controller, malformed counters, and an unmeasurable pressure interface also
fail a required binding before user code begins. The backend reports the greatest observed
`memory.current`/`memory.peak` value under each selected memory name and the greatest observed
`memory.swap.current`/`memory.swap.peak` value under the swap name. It converts final
`memory.events`, `memory.swap.events`, and pressure counters into deduplicated
`memory-max-hit`, `memory-oom`, `host-oom`, `swap-limit-hit`, and pressure events before removing the leaf.

A group OOM whose own cgroup limit triggered (`oom > 0` alongside `oom_kill > 0` or
`oom_group_kill > 0`) normally makes the command observable as status `failed`, exit status `137`
(SIGKILL), and `failure_reason=memory-oom`. When `oom_kill > 0` or `oom_group_kill > 0` is recorded
with `oom == 0` (the host-wide OOM killer ended a process before the job reached its own memory
claim), the backend records `host-oom` and the broker finishes the run as `interrupted` with
`failure_reason=host-oom`. An explicit user or broker cancellation retains its
own `cancelled` status and is never relabeled as OOM, even if final memory evidence is present.

Configure the schedulable hard-memory capacity below the effective ancestor `memory.max`, after
reserving operator-chosen headroom for the broker, operating system, page cache outside admitted
leaves, and unrelated sibling services. Do not derive it blindly from host `MemTotal`, especially
inside a container or user slice. High-boundary capacity may deliberately overcommit when the
operator wants reclaim pressure, but every safety-critical run should also request a hard-memory
binding. Swap capacity should not exceed the swap the host can lose without harming those
uncontrolled services.

### Bounded tmpfs scratch

The `cgroup-v2` backend can provide a run with bounded in-memory scratch. Bind one `tmpfs/bytes`
name and one `inodes/inodes` name to that backend, and bind a required `memory/bytes` name in the
same run:

```json
{
  "capacities": {
    "jobs": 2,
    "memory": 2147483648,
    "tmpfs": 1073741824,
    "tmpfs_inodes": 131072
  },
  "bindings": {
    "memory": {
      "kind": "memory", "unit": "bytes", "mode": "required", "backend": "cgroup-v2"
    },
    "tmpfs": {
      "kind": "tmpfs", "unit": "bytes", "mode": "required", "backend": "cgroup-v2"
    },
    "tmpfs_inodes": {
      "kind": "inodes", "unit": "inodes", "mode": "required", "backend": "cgroup-v2"
    }
  },
  "cgroup_root": "/sys/fs/cgroup/user.slice/example.slice/agcoord.service"
}
```

```bash
agc run --label "tmpfs scratch tests" --resource memory=1073741824 --resource tmpfs=536870912 \
  --resource tmpfs_inodes=65536 -- python -m pytest -q
```

The client and broker check the bounded tmpfs policy at submission, before the broker creates
a queue row. The refusal uses the configured binding names and one of these codes.

| Code | What to change |
| --- | --- |
| `tmpfs-policy-incomplete` | Claim both tmpfs bytes and tmpfs inodes. |
| `tmpfs-memory-required` | Claim a hard memory resource whose cgroup binding has mode `required`. |
| `tmpfs-size-impossible` | Request at least one system page of tmpfs bytes. |
| `tmpfs-memory-impossible` | Raise hard memory or lower tmpfs. The refusal reports both byte claims. The comparison rounds tmpfs down to a whole number of pages. |

All three names reserve their independently configured admission capacities, while actual tmpfs
pages are charged by the kernel inside the same run cgroup's `memory.max`; tmpfs therefore cannot
act as hidden memory. Because a hard-memory run defaults `memory.swap.max` to zero unless it also
requests swap, its tmpfs pages cannot spill into undeclared host swap. Leave memory headroom for
the interpreter, subprocesses, and non-tmpfs allocations instead of setting both limits equal.

After the launcher is attached to its cgroup but before user code can execute, it enters the
verified private user/cgroup/mount namespace and mounts `tmpfs` at the already-owned run temp
directory with explicit `size`, `nr_inodes`, `mode=700`, `uid`, and `gid`, plus
`nosuid,nodev,noexec`. It verifies the mount type, options, ownership, and effective ceilings,
reports success to the broker, and waits for a second release. Only then does AGCoord durably mark
the tmpfs resources applied and let the command start. `TMPDIR`, `TMP`, and `TEMP` all name that
mount (or, when the mount path exceeds 48 bytes, a short broker-owned symlink alias pointing to it
so Unix-domain sockets created beneath `TMPDIR` stay within `sun_path`); the private setup record
and ownership token are removed from the command environment.
The `noexec` policy means tools must execute generated programs through an interpreter or place
executables outside temporary scratch. A machine whose jobs legitimately execute what they write
under `TMPDIR` — command doubles a test suite runs, throwaway virtual environments, plugin
executables a tool downloads into a temporary data directory — opts in once, in its
configuration, by setting `"exec": true` on the `tmpfs` binding; the run's scratch is then mounted
`nosuid,nodev` without `noexec`, and verified as such. This is the operator's decision for the
machine, never a per-row claim: a job cannot request executable scratch a configuration did not
grant. `exec` on any other binding kind, or a non-boolean value, is refused when the
configuration is loaded, and a stored resource contract carries `exec` only when it is set.

The launcher supervises the direct command and samples `statvfs` while the mount exists. Receipts
retain peak allocated bytes and user-created inodes (above the mount's initial root inode), plus
deduplicated `tmpfs-byte-limit-hit` or `tmpfs-inode-limit-hit` events. The configured inode limit
is the kernel filesystem ceiling and includes tmpfs's own root inode. A token-bound report in the
private backend metadata lets a replacement broker retain the last sample without exposing file
names or contents.

A namespace-rooting failure always stops before user code with exit status 125 and
`failure_reason=resource-enforcement-failed`; the launcher is never released with parent controls
visible. A required tmpfs mount failure has the same outcome. If both tmpfs bindings are
`best-effort`, a mount-specific failure is recorded as unapplied and the command continues with
`TMPDIR`, `TMP`, and `TEMP` absent; the verified namespace and hard memory control remain applied.
AGCoord does not substitute an unbounded disk directory for the unavailable request.

Exit status 125 belongs only to a setup or release that fails before user code. Once a
tmpfs-backed command has started, the supervising launcher relays that command's own exit status
or termination signal as the run's result and never replaces it with 125. It has already dropped
every capability by then, so it does not unmount the scratch itself.

Every successfully applied tmpfs request gets a distinct mount namespace and target. The mount
remains alive while any process in that worker tree retains the namespace, then the kernel tears
it down when the tree is gone; only afterward does the broker remove the owned underlying
directory and token-bound report. Normal completion, cancellation, and replacement-broker
recovery use the same ordering. Tmpfs is temporary virtual memory rather than a general
filesystem sandbox; the kernel's
[tmpfs contract](https://www.kernel.org/doc/html/latest/filesystems/tmpfs.html) defines its size,
inode, and swap behavior.

### Persistent quota-backed scratch

The optional `project-quota` backend provides disk-backed scratch with a hard storage-byte limit
and a separate hard inode limit. Put the state directory on a dedicated local ext4 or XFS block
filesystem that was prepared by an operator for project quotas and mounted read-write with
`prjquota` (or XFS `pquota`). Then bind one `storage/bytes` name and one `inodes/inodes` name to
the backend with the same enforcement mode:

```json
{
  "capacities": {
    "jobs": 2,
    "disk": 107374182400,
    "disk_inodes": 2000000
  },
  "bindings": {
    "disk": {
      "kind": "storage",
      "unit": "bytes",
      "mode": "required",
      "backend": "project-quota"
    },
    "disk_inodes": {
      "kind": "inodes",
      "unit": "inodes",
      "mode": "required",
      "backend": "project-quota"
    }
  }
}
```

```bash
agc run --label "quota scratch tests" --resource disk=8589934592 --resource disk_inodes=200000 \
  -- python -m pytest -q
```

The two resources form one atomic policy and cannot be requested separately or with different
modes. Byte limits must be exact multiples of 1024 bytes, the common granularity used by this
backend across ext4 and XFS. The inode ceiling includes the scratch root itself, and filesystem
directory blocks and other quota-accounted data consume part of the byte ceiling. A run cannot
combine persistent quota scratch with bounded tmpfs scratch because both would claim `TMPDIR`.

The backend supports only a directly identifiable ext4 or XFS local block device. It refuses
overlay, network, read-only, quota-disabled, invisible, and device-mapper-backed mounts rather
than inferring that a directory is constrained. It never enables a filesystem feature, changes a
mount, or edits `/etc/projects` or `/etc/projid`. Quota administration and project-inherit
attributes require `CAP_SYS_ADMIN` in the initial user namespace; provision that capability only
for the explicitly managed broker. Before user code starts, the worker clears its effective,
permitted, inheritable, and ambient capabilities and enables `no_new_privs`, so the broker's
quota authority is not lent to the command. It reports that verified state to the broker and
waits for a second durable release before executing the command.

Preparation creates an owned `0700` tree below `<state_dir>/project-quota/runs`, applies a fresh
high-range project ID and project inheritance, installs both hard limits, reads them back, and
only then exposes the path through `TMPDIR`, `TMP`, and `TEMP`. Allocation takes a mount-global
advisory lock, verifies that the selected quota record has no limits or usage, and records the
path device/inode, project ID, mount identity, token, and request in a private durable manifest.
Concurrent coordinators using this backend therefore cannot knowingly reuse a live AGCoord
project identity on the same mount.

Receipts retain the greatest sampled kernel quota usage for bytes and inodes, including the final
sample after the worker tree is gone, and record `storage-byte-limit-hit` or
`storage-inode-limit-hit` when usage reaches a hard ceiling. Cancellation uses the same terminal
sample. Cleanup validates the manifest and exact path identity, removes only that owned tree,
waits for its quota usage to reach zero, clears the limits, verifies the project ID is reusable,
and then removes the manifest. A replacement broker adopts an incomplete or live allocation from
the manifest; a changed path, mount, attributes, limits, or token is refused rather than removed.

Required probe or setup failures stop before user code with
`failure_reason=resource-enforcement-failed`. When both bindings are `best-effort`, an unavailable
backend or pre-spawn setup failure is recorded as unapplied and the command continues with
`TMPDIR`, `TMP`, and `TEMP` absent. AGCoord does not substitute an unbounded disk directory. A
worker that cannot prove it dropped the broker's capabilities is never released, regardless of
quota mode. The checkout, bind mounts, and every path outside `TMPDIR` remain outside the quota.
Project quotas are resource accounting, not a confidentiality boundary: processes of the same
account may be able to name sibling paths. The kernel [`quotactl(2)`
contract](https://man7.org/linux/man-pages/man2/quotactl.2.html), [ext4 project-quota
options](https://www.man7.org/linux/man-pages/man5/ext4.5.html), and [XFS project-tree
semantics](https://www.man7.org/linux/man-pages/man8/xfs_quota.8.html) define the underlying
enforcement.

The Python and Rust broker owners enforce this same contract and use compatible durable handles,
receipts, and protocol-5 recovery rules. The native owner performs the filesystem attribute and
quota operations through kernel interfaces in the static broker; it does not invoke `chattr`,
`setquota`, `xfs_quota`, or another host-side quota helper.

### Per-device block I/O

The `cgroup-v2` backend can enforce bandwidth and operation-rate ceilings for explicitly
configured scratch devices. The paths identify devices; AGCoord does not create those paths,
redirect `TMPDIR`, or limit filesystem capacity. Bind directional names, and configure one or
more scratch paths in the same broker file:

```json
{
  "capacities": {
    "jobs": 2,
    "read_bps": 268435456,
    "write_bps": 134217728,
    "read_iops": 4000,
    "write_iops": 2000
  },
  "bindings": {
    "read_bps": {
      "kind": "io-bandwidth", "unit": "read-bytes-per-second",
      "mode": "required", "backend": "cgroup-v2"
    },
    "write_bps": {
      "kind": "io-bandwidth", "unit": "write-bytes-per-second",
      "mode": "required", "backend": "cgroup-v2"
    },
    "read_iops": {
      "kind": "io-operations", "unit": "read-operations-per-second",
      "mode": "required", "backend": "cgroup-v2"
    },
    "write_iops": {
      "kind": "io-operations", "unit": "write-operations-per-second",
      "mode": "required", "backend": "cgroup-v2"
    }
  },
  "cgroup_root": "/sys/fs/cgroup/user.slice/example.slice/agcoord.service",
  "cgroup_io": {"paths": ["/srv/agcoord-scratch"]}
}
```

```bash
agc run --label "block I/O tests" --resource read_bps=134217728 --resource write_bps=67108864 \
  --resource read_iops=2000 --resource write_iops=1000 -- python -m pytest -q
```

The generic `bytes-per-second` and `operations-per-second` units apply the same requested value
to both directions. They cannot be combined with a directional binding that would claim the
same `rbps`, `wbps`, `riops`, or `wiops` control in one run. An optional `io-weight/weight`
binding writes a per-device proportional weight from 1 through 10000; kernel or scheduler
support is still verified, and the requested weight consumes its ordinary named admission
capacity like every other resource.

Before creating the run leaf, AGCoord resolves every configured path to a distinct device and
records the sorted major:minor and filesystem identities in private ownership metadata. It
accepts only real, writable mount trees on directly identifiable whole block devices using
ext2, ext4, F2FS, or XFS. It refuses symlinks, bind/subdirectory mounts, overlay and network
filesystems, Btrfs, partitions, device mapper, MD, and other stacked devices. Linux itself
rejects partition numbers for per-block-cgroup settings, so AGCoord never substitutes a parent
disk and pretends that it is the requested target. The mapping is resolved again before launcher
attachment and during recovery; any identity change fails closed.

AGCoord writes and reads back every requested `io.max` or `io.weight` value before releasing
user code. The policy applies to all I/O issued by the complete run cgroup to each recorded
device, including other paths on that device; it does not constrain checkout or scratch I/O on
an unlisted device. The requested number is applied independently to every selected device; it
is not divided into one aggregate multi-device ceiling. Multiple configured paths that resolve
to one device are deduplicated and receive one policy.

Receipts retain the exact named limits in `applied`. The backend samples the recorded devices'
monotonic `io.stat` byte and operation counters and reports the greatest interval rate under
each binding in `peak`; a symmetric binding uses the greater directional rate. A terminal sample
is taken after the worker tree is gone but before the leaf is removed for normal completion and
cancellation. A weight has no absolute usage peak. The raw device identity stays in the private
handle so public output does not disclose host topology. Temporary bursts remain possible under
the kernel's `io.max` contract, and buffered writeback is supported only for the filesystems
listed above. Block-I/O controls do not limit bytes or inodes stored; use the separate project
quota or tmpfs contracts when capacity is the requirement. See the kernel's
[`io.max`, `io.weight`, `io.stat`, and writeback contract`](https://www.kernel.org/doc/html/latest/admin-guide/cgroup-v2.html#io)
for the underlying behavior.

Normal finish and cancellation use `cgroup.kill`, wait for `cgroup.events` to report
`populated 0`, and remove only the identity recorded for that run. Removal takes the leaf's empty
descendant cgroups first, deepest first, because the kernel refuses to remove a cgroup that still
has children, so a job that created a child cgroup under its leaf leaves nothing behind. A
populated cgroup at any depth is refused and never signalled.

A failed removal keeps the run's manifest as the durable record of its leaf, and the owner record
stays until no manifest remains. The broker retries the removal on each tick, after 1, 2, 4, 8,
and 16 seconds. The sixth failed attempt writes one `AGCoord: incident: cgroup cleanup of run`
line to the broker's stderr, naming the run, its leaf, and its manifest, and this broker process
makes no further attempt for that run. A successful retry removes the manifest, which releases the
owner record once no manifest remains. A restart retries every manifest that no queued or running
row owns, starting a new series of attempts. A restart that finds such a manifest with no
`cgroup-v2` binding configured refuses to start with `broker-row-invalid`.

A replacement broker adopts a still-live durable handle without creating a second leaf. Missing
partial state is cleaned idempotently, while a changed device/inode, mismatched token, unrecorded
collision, or populated stale leaf is refused and never removed as if it were owned.

Optional tmpfs and project-quota trees plus block-I/O policies are resource controls rather than
credential, network, or general security sandboxes.

Fairness applies across lanes and capacity: a compatible check can overlap work in another
repository or in another worktree of its own, but it cannot leapfrog an earlier land in its own
worktree. Capacity is handed out in submission order to whatever fits, and
[preemption](#first-fit-admission-and-preemption) lets an older job stop later checks that
hold what it lacks. Nothing bounds how long a job waits behind later work that is never
preempted; see [the starvation gap](#the-starvation-gap).

## Durable job shape

The snapshot top level is strict:

```text
protocol · broker_pid · captured_at · capacities · allocations · waiting
resource_bindings · resource_capabilities · local_runtime · overflow_pools
maintenance · available_filters · active · queued · recent
```

`capacities` maps each configured resource to a positive integer; `allocations` maps it to
the nonnegative units currently held; `waiting` maps it to the units that queued jobs claim
and this machine could hold. A queued job counts toward a runtime's `waiting` when that
runtime could ever run it, whatever is running now: its runtime selector allows the runtime,
the runtime has every capability it requires, and each of its claims fits the runtime's
capacity and `max_claim`. A pool additionally counts only jobs that allowed overflow, never
a `merge` job, and never a claim whose worst-case reservation exceeds the pool's whole daily
budget. One job
can therefore count toward several runtimes, and a server-side filter never changes
`allocations` or `waiting`. `local_runtime` holds this machine's `privileged` flag and
sorted `capabilities`. `resource_bindings` is the exact machine binding map
frozen by the live broker. `resource_capabilities` maps each installed or referenced backend to
its `available`, `kinds`, `units`, `operations`, and stable `reason` fields. It contains no host
paths or backend exception text. `overflow_pools` lists each configured
[overflow pool](#overflow-pools) in order with its configuration (including `privileged` and
sorted `capabilities`), the `allocations` its running
jobs hold, the `waiting` claims of queued jobs it could hold, its circuit-breaker state
(`available`, `unavailable_since`, `last_error`, `consecutive_prestart_failures`, `probe_at`,
`probe_run_id`, and `capacity_backoff`), and, inside a configured `budget`, the current budget
day's `used_cpu_hours`, `remaining_cpu_hours`, and `reserved_cpu_hours`. `used_cpu_hours`
is everything charged to the day: the CPU time finished placements used plus what live
placements still reserve. `reserved_cpu_hours` is that second part alone, the worst-case
reservations of jobs still placed in the pool, which return to the budget as those jobs end
early. Active jobs appear in submission order, and queued jobs in the order the scheduler
considers them, [promoted](#promoting-a-queued-run) runs first; recent
contains retained terminal history ordered by completion time (`finished_at` descending, tie-broken
by sequence descending).

Each row contains exactly:

```text
run_id · sequence · status · kind · label · agent
repository_id · repository · worktree_id · checkout · branch · head_sha
barrier · resources · resource_contract · resource_receipt · blocked_by
blocked_by_options · reservation
allowed_runtimes · required_capabilities · pool · placement_shape
overflow_stages · attempts · preempted_by
gate_run_id · publication · failure_reason · phase · gate_exit_status
caller_pid · command · created_at · started_at · finished_at
exit_status · worker_pid · cancel_requested · cancellation_reason
promoted_at · max_runtime · output_age_seconds · log_bytes · position
```

`kind` is exactly `check`, `full`, `merge`, or `land`; `merge` remains representable for
existing receipt-backed history while new public landing uses `land`. `publication` is
either null or the normalized `{adapter, request}` record for publication work. `resources`
is the immutable requested-unit mapping,
including implicit `jobs=1`. `resource_contract` freezes each requested name's exact
`{backend, kind, mode, unit}` meaning when the row is accepted. `resource_receipt` has exactly
`requested`, `applied`, `peak`, and `events`: the first three are resource-to-integer maps, and
each event has exactly `at`, `backend`, `resource`, `stage`, `status`, and a stable `code`.
Applied values are recorded only after a successful pre-release attach; peak values are
backend measurements in the bound unit. Admission-only claims have empty applied, peak, and
event fields. A backend sample may also return stable, sanitized observations such as a
controller-limit event; the broker validates the resource and code, records each observation
once, and never exposes a raw controller file or exception. Backend handles and host paths remain
private spool state and never enter the public row;
`blocked_by` identifies repository predecessors, resource shortages, an in-flight preemption
(`preemption:<run_id>`), local runtime or capability exclusions (`runtime:local`,
`capability:<name>`), overflow pools whose remaining daily budget alone refuses the row
(`budget:<pool>`), and overflow pools the row is excluded from after a pre-start failure there
(`excluded-pool:<pool>`) currently preventing admission, and an overflow pool reserved for an
earlier row (`reservation:<pool>:<run_id>`). `blocked_by_options` lists
[each way the row could start](#first-fit-admission-and-preemption), and is empty for a row that is
not queued. `reservation` is the `{pool, shape}`
[reserved for the row](#reserving-one-pool-for-a-starving-job), or null. `allowed_runtimes` and
`required_capabilities` say where the job may run, as the broker resolved its submission; they
never change afterwards and every row carries both. `allowed_runtimes` is null for a job that
allowed overflow and selected no runtime, which may run on any runtime that fits; it is exactly
`["local"]` for a job that did not allow overflow (`--no-overflow`, or a checkout without the
overflow opt-in) and for a `merge`; otherwise it is the job's `--runtime` selection, `local`
first when selected and then the pools by name. `required_capabilities` is the sorted list of
capabilities the job requires (`--require-capability`), empty when it requires none.
The broker records both when it accepts the row (a row drops its submitted environment once it
starts) and reports the record for the rest of the row's life. A broker that starts on a spool
whose rows an earlier release accepted records them once: a queued row from the submission it
still holds, and a row that had already started as exactly the runtime it ran on with no
required capabilities, which is all that remains known about it. They
describe the submitter's restriction, not what is free now: `blocked_by` still names what keeps
a queued job waiting, and a pool the job was excluded from after a pre-start failure stays in
`allowed_runtimes`. `pool` is the
name of the overflow pool the job was placed in, or null for a job that ran or will run on this
machine. `placement_shape` is the name of the execution shape chosen for a placed job
(such as `"c3d-standard-8"`, or `"host"` on a pool that omits `shapes`), or null when the job
is queued, ran on `local`, or finished under an earlier release that recorded no shape. `overflow_stages` holds the stage times of the job's current or latest placement,
the same object `agc --json show` reports, or null for a job that never used a pool (see
[preparing jobs](#preparing-jobs)). `attempts` is the number of the row's current or next attempt: `1` until a
[preemption](#first-fit-admission-and-preemption) requeues the row, and one more after
each. `preempted_by` is the run ID of the job that most recently preempted the row, including
one whose stop is still in progress, or null. `promoted_at` is when an operator
[promoted](#promoting-a-queued-run) the row, or null. `max_runtime` is the job's
[time limit on this machine](#maximum-runtime-on-this-machine) in seconds; it is null for a
`merge` and for a row that finished under an earlier release. `output_age_seconds` is how many
whole seconds a running job has written nothing to its log, counted from its attempt's start if
it has written nothing since then, and null for a job that is not running. A member of a land
batch reports the log of its leader, which runs the gate. Repository and
worktree IDs are stable opaque identities, while their resolved values remain available for
operators. `label` is a required, non-empty human-readable string supplied explicitly via `--label`
on `agc run`, `agc full`, and `agc land` (and as the required keyword-only `label` argument on
`CoordinatorClient.submit` and `CoordinatorClient.submit_land`, or `--label` on
`python -m agcoord.queue submit`); it has no fallback default, surrounding whitespace is stripped
before queueing, and empty or whitespace-only values are refused before any broker starts or row is
created (`runs.label TEXT NOT NULL` in protocol 5). `agent` is the explicit `--agent` value, then
`AGCOORD_AGENT`, or the stable value `unnamed` when neither is set; `caller_pid` remains the exact
submitting process diagnostic and is never used as the fallback identity. Missing times and kind-specific values are null rather
than guessed. A queued
position is one-based; active and terminal rows use null.

The durable status state machine is
`queued -> running -> passed|failed|cancelled|interrupted`, with direct
`queued -> cancelled` allowed; a preempted check also returns from `running` to `queued` for
its next attempt. `phase` is always present. Checks, full gates, and retained
merge jobs use `queued -> running -> complete` and keep `gate_exit_status` null. A land job
uses `queued -> preflight -> gating -> publishing -> complete`; its gate status remains null
until the gate finishes and is then the actual shell status. Terminal rows are immutable
history. `passed` and `failed` carry the overall job status, `cancelled` uses the
coordinator's cancellation status, and `interrupted` never claims a gate or publication
verdict.

## Repository gate and resource defaults

A repository can state its gate command and resource claims once, in a tracked file, instead of
repeating them on every submission. The file is optional. A repository without one submits
exactly what the command line says.

`agc` reads `agcoord.toml` at the top level of the Git worktree that contains `--checkout`, so a
subdirectory and the top level behave alike and each linked worktree reads its own branch's
copy. Outside a Git worktree it reads `<checkout>/agcoord.toml` and searches no parent
directory. Only when `agcoord.toml` is absent does it read the `[tool.agcoord]` table of
`pyproject.toml` in the same directory, with the same keys (`[tool.agcoord.gate]`,
`[tool.agcoord.run.resources]`, and so on). The two are never merged: even an empty
`agcoord.toml` replaces `[tool.agcoord]`.

See [Wire up a repository](repository.md) for a complete example and submission walkthrough.

The only top-level tables are `gate` and `run`, and every key is optional.

| Key | Meaning |
| --- | --- |
| `[gate] command` | The gate for `agc full` and `agc land` when the command line gives none. A list is used as written. A string is split with Python's `shlex.split`; no shell interprets it, so pipes, `&&`, variables, and globs need an explicit `["bash", "-ec", "..."]`. It must name an executable. |
| `[gate] docs_command` | The repository's documentation-only gate, in the same two forms. `agc` validates it and prints it from `agc repo-config` for people and tools that choose it; no `agc` submission selects it. |
| `[gate] host_preflight_command` | Optional host-side pre-publish check for `agc land`, in the same two forms as `[gate] command`. Runs on the host gate checkout (with `.git` and host credentials) before `--reuse-full` substitution or the isolated `--local-image` / overflow / native gate command. Ignored by `agc full` and `agc run`. See [host-side land preflight hook](#host-side-land-preflight-hook). |
| `[gate] environment` | The [declared gate environment](#declared-gate-environment): a list of variable names, the only ones a `full` or `land` gate on this machine receives from the submitter. Absent, a native gate receives the submitter's whole environment, whereas a local-image gate receives no submitter variables (`PATH`, `HOME`, and `AGCOORD_*` never enter a local image even when listed). |
| `[run] environment` | Variable names a local-image check (`agc run` with `local_image = true` or `--local-image`) receives from the submitter. `PATH` and `HOME` always come from the image even if listed, and a submitter's `AGCOORD_*` never enters the image. Ignored for native `agc run`. |
| `local_image` (`[gate]`, `[run]`) | `true` runs local jobs in the repository's unpacked `.agcoord/overflow.json` image unless `--no-local-image` is passed on the command line. `false` or absent keeps local runs native unless `--local-image` is passed. Independent of `no_overflow`. |
| `no_overflow` (`[gate]`, `[run]`) | `true` submits as if `--no-overflow` were passed whenever neither `--overflow` nor `--no-overflow` is on the command line. `false` or absent keeps the ordinary [overflow default](#repository-opt-in-and-the-job-image). |
| `max_runtime` (`[gate]`, `[run]`) | The [time limit](#maximum-runtime-on-this-machine) of a job that runs on this machine, as a whole number of seconds: `[run]` for `agc run`, `[gate]` for `agc full` and `agc land`. It replaces the host's default, and `--max-runtime` replaces it. Absent keeps the host's default. |
| `require_capabilities` (`[gate]`, `[run]`) | Capabilities added to those from `--require-capability`. The command line cannot remove one. |
| `[run] allow_undeclared_resources` | Defaults to `true`. `false` makes `agc run` refuse a claim on a name that `[run.resources]` does not declare. A rule there may then require only declared names. |
| `[gate.resources]` | One entry per resource name: a scalar default or a rule table. |
| `[run.resources]` | One rule table per resource name. A scalar is refused. |

A rule table has these optional keys:

| Rule key | Meaning |
| --- | --- |
| `type` | `"int"` accepts integers in `default`, `min`, and `max`. `"bytes"` also accepts `"<N>[K\|M\|G\|T]"` strings: a whole number with an optional upper-case, 1024-based suffix. When `type` is absent, a string in any of the three makes the rule `"bytes"`; otherwise it is `"int"`. A scalar default follows the same rule. |
| `required` | `true` refuses a submission whose merged claims do not include the resource. |
| `default` | The claim used when the command line gives none. |
| `min`, `max` | Inclusive bounds on the merged claim. A `default` must satisfy them. |
| `requires` | Resources that must also be claimed whenever this one is. A rule cannot require itself. |

`type` only describes how the file writes values. A claim on the command line is still an
integer in the bound unit, such as `--resource memory=8589934592`.

`agc run` uses only `[run]`, and `agc full` and `agc land` use only `[gate]`. Claims merge the
same way in both:

1. An explicit `--resource NAME=UNITS` always replaces that name's default.
2. A default on a rule **without** `requires` always applies.
3. A default on a rule **with** `requires` is conditional: it applies only when every required
   name is claimed, either explicitly or by another default that applies. Defaults that require
   only each other therefore apply together. A `required` rule's default always applies, so a
   missing dependency is reported by name.
4. The merged claims must then satisfy every `required`, `min`, `max`, `requires`, and
   `allow_undeclared_resources` rule.

A companion default for `tmpfs_inodes` should require `tmpfs`; otherwise it applies
even without a scratch claim, which the [bounded tmpfs policy](#bounded-tmpfs-scratch)
refuses. See the [scratch example](repository.md#add-bounded-scratch-only-when-needed).
These rules only shape the request. The broker still checks every merged claim against its
configured capacities and bindings.

When `agc full` or `agc land` gets no worker command (nor, for `full`, `--script`), it submits
`[gate] command`; a command on the command line replaces it. The resource rules, `local_image`,
`no_overflow`, and `require_capabilities` apply either way. `agc run` always needs its own
command. Pass `--no-local-image` to override `local_image = true` for one native submission, or
`--local-image` to opt one submission into the image; passing both is refused. Selecting only
overflow runtimes with `--runtime` conflicts with a `no_overflow = true` default as it does with
the flag (pass `--overflow` to override); it disables a `local_image = true` default from the
file, while combining it with explicit `--local-image` is refused (`local-image-placement-conflict`).

The file is applied by the `agc` command alone, once, when it submits. The broker receives an
ordinary command, claim set, and placement selection, plus the names of a
[declared gate environment](#declared-gate-environment), which is the one key that needs a
broker of the same release. An admitted or queued row never rereads the file: a later edit,
including one that arrives through target synchronization, does not change a row already
submitted. For `full` and `land`, the clean exact-head requirement means a tracked
`agcoord.toml` is the committed copy. The Python `CoordinatorClient` applies none of it. An
`agc` release without the `repo-config` command ignores the file.

Validate the file, and print what `agc` will use, without a broker or a state directory:

```bash
agc repo-config [--checkout PATH] [--state-dir PATH] [--json]
```

`--json` prints `root`, `source` (`null` when the repository declares nothing), and the
normalized `gate` and `run` sections, with every byte string converted to an integer and every
scalar default expanded to a rule. `batch_screen` holds the `command` and `max_runtime` of the
checkout's [fast check](#fast-check-before-a-claim), or `null` when it declares none.

The command checks the tmpfs policy of the defaults that would apply in each section. It treats
a required resource without a default as caller-supplied and checks its size when a value is
available. Offline validation uses the managed host names `tmpfs`, `tmpfs_inodes`, and
`memory`. Pass `--state-dir` to validate against the bindings in an existing operator
configuration, including custom resource names. Submission always uses the live broker's
bindings. When a merged claim violates the tmpfs policy, the CLI identifies each contributing
repository default with its value, section, and source file.

A file that cannot be used is refused with exit status 2 and the code `repo-config-invalid`
before anything is queued: malformed TOML, text that is not UTF-8, an unreadable path
(including a broken symlink), an unknown key, a wrong type, or contradictory bounds. This
includes a malformed `pyproject.toml` when there is no `agcoord.toml`, because `agc` cannot
tell whether it declares `[tool.agcoord]`. A submission whose merged claims break a rule is
refused the same way with `repo-config-resource-refused`; the message names the resource, the
section, and the file. `agc repo-config` refuses an unusable `.agcoord/batch-screen.json` with
the same code, but a submission never reads that file.

### Declared gate environment

By default a gate runs with the environment of the shell that submitted it, so its verdict
can depend on that shell: a tool override, a `PATH` without a toolchain, or a virtual
environment that points at another worktree. A repository removes that dependence by listing
the variables its gate needs:

```toml
[gate]
command = ["python", "-m", "pytest", "-q"]
environment = ["HOME", "PATH"]
```

With `environment` present, an `agc full` or `agc land` gate that runs on this machine receives:

- each listed variable that the submitter's captured environment sets, with the submitter's
  value. A listed variable the submitter leaves unset stays unset;
- what AGCoord sets for every job: the
  [admission context](#admission-context-for-repository-wrappers), `TMPDIR`, `TMP`, and
  `TEMP` only when scratch was really mounted for the job, `AGCOORD_BATCH_ATTRIBUTION_FILE` in a
  batch slice, and a variable AGCoord supplies to jobs on this machine, such as the location
  of the [result-cache key](#gcp-result-cache), when the narrowed environment does not hold
  that name;
- the broker's `gate_path` as `PATH` when the list omits `PATH`. If the list includes
  `PATH`, the submitter supplies it as before, with the ordinary worker fallback
  `/usr/bin:/bin` when unset. Overflow containers keep their image's search path when
  the declaration omits `PATH`.

Nothing else from the submitter's shell reaches the gate. An empty list is a valid declaration
that passes nothing. The declaration belongs to the repository, so it applies whether the gate
command comes from `[gate] command`, the command line, or `--script`. It never applies to
`agc run`.

The declaration narrows only the gate process. A `land` worker keeps the submitter's whole
environment for its own Git and forge commands, such as credentials and the forge client on
`PATH`; the broker hands it the gate's environment separately and it starts the gate with
exactly that, adding the scratch variables of its own environment, which are the ones that
follow what was mounted. A `full` gate is its worker, so the broker starts it with the narrowed
environment directly. Both are built by the same broker code, so the two kinds of gate see the
same variables for the same declaration.

A gate placed in an [overflow pool](#overflow-pools) is narrowed at its container. The pool's
executor is AGCoord's own process and keeps the submitter's whole environment, which holds the
credentials it reaches the pool with. The broker tells it the declared names in
`AGCOORD_OVERFLOW_GATE_ENVIRONMENT`, and the built-in executors (`agc overflow-ssh`,
`agc overflow-gcp-run`, `agc overflow-gcp-batch`) then forward a variable into the container
only when the pool passes it with `--env` and the repository declares it. A pool that passes
`--env CHECK_MODE` therefore gives a gate that declares `["HOME", "PATH"]` no `CHECK_MODE`.
What the executor itself provides, such as the container's scratch variables or a
`--destination-file` name, is unaffected. An executor of your own must apply the same rule.

`environment` must be a list of distinct names made of letters, digits, and underscores that
do not start with a digit. A name that AGCoord sets itself is refused, because the submitter's
value could never reach the gate: `AGCOORD_RUN_ID`, `AGCOORD_RUN_KIND`, `AGCOORD_STATE_DIR`,
`AGCOORD_BATCH_ATTRIBUTION_FILE`, `AGCOORD_LAND_GATE_ENVIRONMENT`, `TMPDIR`, `TMP`, `TEMP`,
and every name that starts with `_AGCOORD_` or `AGCOORD_OVERFLOW_`. Each of these is a
`repo-config-invalid` refusal that names the entry. `agc repo-config --json` prints the
sorted list as `gate.environment`, or `null` when the repository declares none.

`CoordinatorClient.submit(kind="full", ...)` and `submit_land` take the same list as
`gate_environment`, with the same refusals; a check refuses it. The client sends the sorted
names with the submission in the reserved `_AGCOORD_GATE_ENVIRONMENT` variable, which the
broker validates again (`broker-submission-invalid`) and never passes to a job. A broker older
than this key ignores it and runs the gate with the whole environment, so upgrade the client
and the host broker together.

When there is no declaration, native `agc full` and `agc land` warn once on standard error that
lands from different shells or worktrees do not batch. The warning also applies to a
detached or JSON submission. An explicit empty list counts as a declaration, and local-image
gates omit the warning because they never inherit undeclared submitter variables (`PATH` and
`HOME` always come from the image, so no host gate `PATH` is needed).

### Making lands batch

Two approaches let queued lands share a gate across different worktrees and shells:

1. **Run gates in the repository's unpacked image (`[gate] local_image = true`):** declare the
   toolchain in `.agcoord/overflow.json`, set `local_image = true` under `[gate]` with a bounded
   scratch default (`tmpfs` or `project-quota`), and list only stable non-`PATH`/non-`HOME`
   variables in `[gate] environment` (or omit it). Because `PATH`, `HOME`, `PWD`, and
   `VIRTUAL_ENV` never enter the image, lands from different worktrees and shells batch
   automatically without a host gate `PATH`, and a batch changing `.agcoord/Dockerfile` runs its
   gate in the changed image.
2. **Native gates:** build the gate's dependencies **inside the gate checkout**, from the lock
   file in the tree being gated. Have the gate script synchronize a checkout-local environment to
   that lock on every run, including when a warm checkout already has one. This lets a batch
   test a dependency change from any member without relying on a submitter's virtual environment.

This example assumes the only stable shell input the script needs is `HOME`.

```toml
[gate]
command = ["./scripts/gate"]
environment = ["HOME"]
```

Declare only names whose values are identical for every submitter. Leave `PATH` out and
check `gate_path` in `agc list --json` for the tools that can bootstrap the gate. Leave out
worktree-specific variables such as `PWD` and `VIRTUAL_ENV` too. Use `environment = []` if
the gate needs no shell inputs.

While a land waits, read `agc show <id>` or the TUI detail. For example,
`Not batched: gate environment differs (PATH, PWD, VIRTUAL_ENV)` identifies the names to
investigate. The same text after the label appears in `not_batched` in JSON. See
[one gate environment per batch](#one-gate-environment-per-batch) for how the broker
compares requests.

## Running checks and standalone full gates

Submit a check and follow its combined output to completion:

```bash
agc run \
  --label "API unit tests" \
  --resource cpu=2 \
  -- python -m pytest -q tests/api
```

Use `full` for an exact-head verdict that is useful independently of publication:

```bash
agc full \
  --label "full repository gate" \
  --checkout /absolute/path/to/worktree \
  --resource cpu=4 \
  -- ./scripts/test.sh
```

The public `full` command resolves the repository and worktree, requires a clean checkout,
captures the exact 40-hex Git `HEAD`, and submits `kind=full`. The admitted worker verifies
its exact durable identity, the unchanged head, and cleanliness again after waiting in the
queue. A passed row is therefore an immutable validation receipt for that repository,
branch, and head. It remains useful for standalone release preparation and audit, but normal
publication uses the gate embedded in one `land` row rather than treating a prior full
receipt as a separate authorization step. The one exception is the opt-in described in
[reusing a full receipt as the land gate](#reusing-a-full-receipt-as-the-land-gate), which
still records the verdict inside the same land row rather than making the receipt a separate
authorization.

`full` is neither a lane barrier nor machine-wide exclusivity. Declare every scarce machine
resource it requires. Capacities—not the fact that the job is named “full”—decide whether
other work can overlap it.

A check may be [preempted](#first-fit-admission-and-preemption): stopped and requeued
so that an older job that has waited long enough can start. The submitting client keeps waiting
and reports the final attempt. Pass `--no-preempt` to `agc run`, or `preempt=False` to
`CoordinatorClient.submit`, for a check that must not be restarted, such as one that is not safe
to run twice; it is then never stopped for another job. A `full` and a `land` are never
preempted, so they take no such option.

A check that is still running after one hour, and a full gate or a land after three, is stopped
and ends `failed` with `failure_reason=runtime-exceeded`. Pass `--max-runtime SECONDS` for a job
that needs longer or should be stopped sooner, or set the limit for the repository or the host;
see [maximum runtime on this machine](#maximum-runtime-on-this-machine).

The coordinator snapshots the submitting client's execution environment for its worker, but
does not expose it through rows, CLI output, or the TUI, and clears it when the job starts or
is cancelled while queued. The one exception is a running check that may still be preempted:
its environment stays in the owner-only spool until that attempt ends, so that the check can
be restarted unchanged. A reserved admission marker prevents a coordinated worker from
submitting another coordinated job and deadlocking behind itself.

### Admission context for repository wrappers

Every admitted worker receives three coordinator-owned environment values:

```text
AGCOORD_RUN_ID · AGCOORD_RUN_KIND · AGCOORD_STATE_DIR
```

The broker overwrites caller-supplied values with the durable run ID, exact durable kind
(`check`, `full`, `land`, or a retained legacy `merge`), and absolute resolved state
directory that owns the admission. This includes a state directory selected with
`--state-dir`; a repository wrapper must use the supplied value instead of assuming the
user-scoped default. These values are private process context, not public job fields. They do
not add rows or keys to the snapshot, `show`, or TUI, and they do not contain or grant forge
credentials.

The values are claims, not admission by themselves. A repository gate wrapper proves them with
the public verifier, passing its resolved checkout, fresh exact head, and process identity:

```bash
agc verify-admission --state-dir "$AGCOORD_STATE_DIR" --checkout "$root" \
  --run-id "$AGCOORD_RUN_ID" --kind "$AGCOORD_RUN_KIND" --head-sha "$head" --worker-pid "$pid"
```

It exits 0 when the process is the exact durable admission and 2 with an `error:` line when it
is not. It needs no `agcoord` in the wrapper's own interpreter: a machine that installs one `agc`
beside its one native broker resolves it from `PATH` like `run`, `full`, and `land`. The hidden
`python -m agcoord.queue verify-admission` entry point keeps the same arguments and exit codes for
wrappers that still import the package. A `full` wrapper is the admitted worker and verifies with
its own PID. A `land` gate is a child of the admitted land worker and verifies with its parent
PID. Checks receive the same context for diagnostics and nested-run protection, but
admission verification accepts only `full`, `merge`, and `land` rows and therefore rejects them.

A worker that declared a scratch policy presents exactly the same thing. Under a tmpfs or
project-quota policy the coordinator starts a launcher that enters the namespace, mounts the
scratch, and only then starts the command as its direct child; the durable row records the
launcher as the worker. Verification therefore also accepts the live direct child of the live
recorded launcher, proven by the child's own start identity, so `$$` in a `full` wrapper and
`$PPID` in a `land` gate keep working unchanged. A grandchild, or any process once the launcher
has gone, is still refused.

Verification fails closed when the state directory has no matching live owner or when the
run ID, kind, checkout, head, PID, or process start identity differs from the durable active
row. Repository wrappers should verify immediately before protected gate work and treat a
refusal as a failed gate. Verification is a proof about the calling process, not a second
submission: it never creates a row or starts a broker.

On a managed native host, these verifier calls and the other run-scoped operations below use an
explicit admitted callback path. The path accepts only the exact current run and state context,
the fixed installed release, the worker's exact one-entry user-namespace maps, and the restricted
native client-profile attestation. `agc show "$AGCOORD_RUN_ID"` uses the same path for the exact
parent row. Other CLI reads and every submission retain ordinary client selection, so a gate
script remains a standalone command and never needs to invoke a nested coordinator. A submission
made from inside an admitted run is refused by the client before it selects or starts any broker,
so the attempt leaves no owner or queue behind in the target state directory; a dirty checkout is
still refused before the nesting rule is.

### Child CPU leases for parallel tools

A job that declares `--resource cpu=N` owns one finite worker-token budget for its entire
descendant process tree. Parallel tools must divide that budget instead of each treating `N`
as its private worker count. An admitted subprocess can acquire a tool-neutral child lease
through the public Python client without submitting a nested job. See the
[child lease walkthrough](repository.md#divide-cpu-among-parallel-tools) for an example.

Omitting `minimum` requests an exact grant: if that many tokens exceed the parent's CPU
budget, acquisition fails immediately. Supplying `minimum` permits a partial grant between
that value and `requested`; a minimum above the parent budget also fails immediately. A
compatible request waits when the tokens are merely busy, and `timeout` cancels that waiting
request. The context manager releases its grant on normal or exceptional exit.

Waiting is FIFO within the parent run, with one bounded bypass when the oldest request cannot
fit the temporarily available tokens and a younger request can. This lets mixed large and
small requests make progress without allowing a stream of small requests to starve the older
large one. Active grants for a run never total more than its declared parent CPU allocation.
Child leases partition that allocation only: they do not change machine-level allocations,
repository barriers, publication order, or the normal job history, and they do not replace an
OS enforcement backend such as cgroup v2.

The three admission environment values select the parent but do not authenticate it. Lease
acquisition also verifies the live worker and caller through durable PID start identities and
requires the caller to be a current descendant of that worker. A copied environment from an
unrelated process is refused. Parent cancellation cancels both waiting and active leases;
owner exit or crash reclaims its tokens. Lease rows are durable, so a replacement broker
preserves a still-live owner after verifying both identities and otherwise cancels the stale
grant without minting capacity.

`CoordinatorClient.child_cpu_leases(run_id)` exposes current waiting and active leases to the
owner-only spool's operators. Each record reports the lease and parent IDs, status, requested,
minimum and granted counts, whether the grant is full, owner PID, timestamps, and waiting
position. Terminal lease records are omitted unless `include_terminal=True`; none appear as
child jobs in `list`, `show`, the TUI, or ordinary run history.

#### Optional pytest-xdist adapter

The [repository guide](repository.md#divide-cpu-among-parallel-tools) covers installing
and using `agcoord[xdist]`.

The installed pytest plugin is inert unless xdist is present, a positive `-n` mode is selected,
and the process is the controller inside an admitted AGCoord run. Plain pytest and `-n 0` stay
serial and acquire no lease; installing the extra never enables distribution by itself. Xdist
workers, including replacements after a worker crash, recognize their worker context and never
acquire recursively. Outside an admitted run the hook returns control to xdist unchanged.

Inside an admitted run, precedence is deliberate:

- `-n N` for a positive integer acquires exactly `N` tokens. The adapter never rewrites it;
  a permanently impossible request fails with a pytest usage error before workers start, while
  temporarily busy tokens follow the generic fair wait.
- `-n auto` and `-n logical` request a partial lease up to the parent's declared CPU count and
  start exactly the granted number of workers. `--maxprocesses=N` caps that request. The lease
  grant takes precedence over xdist's host detection and `PYTEST_XDIST_AUTO_NUM_WORKERS`; AGCoord
  does not set or copy a gate-wide worker count for parallel controllers.
- A distributed mode without a parent `cpu=N` declaration fails clearly. `--collect-only` and
  xdist's `--pdb` serial fallback do not lease worker tokens.

The controller holds its lease until pytest has torn down the worker session. Normal and
exceptional pytest shutdown releases it; controller exit, crash, or AGCoord cancellation lets
the broker reclaim it from durable process identity. If a gate deliberately starts several
controllers and wants them to overlap instead of allowing the first automatic controller to
take the complete budget, give each an appropriate `--maxprocesses` cap. Across all cases the
adapter only sizes worker processes; cgroup CPU and PID limits remain the aggregate enforcement
boundary.

#### pytest workers in an overflow job

An overflow job runs in a container on another machine. It has no broker to lease tokens from, and
its CPU limit does not change the processor count that a program sees there. pytest-xdist would
therefore start a worker for each processor of that machine: a job that claimed two CPUs got 16
workers on a machine with 32 logical processors, and slow tests ran into their time limits.

The SSH, Batch, and Cloud Run executors set `PYTEST_XDIST_AUTO_NUM_WORKERS` in the container to the
job's `cpu` claim, so `-n auto` and `-n logical` start that many workers. pytest-xdist reads the
variable itself, with or without `agcoord[xdist]` in the image. `-n N` starts `N` workers as
before, and `--maxprocesses` still caps the count. A value that the image sets, or that the pool
passes with `--env PYTEST_XDIST_AUTO_NUM_WORKERS`, is kept. A job without a `cpu` claim gets no
value. The count is for one pytest: if a job runs several at once, give each its own `-n`.

A check in a [local image](#running-local-jobs-in-an-unpacked-image-agc-run---local-image) has no broker to ask
either, and its worker count is not set. Pass `-n` there.

### Inline scripts for `run` and `full`

`agc run` and `agc full` accept either the existing trailing worker command or `--script FILE`;
the two forms are mutually exclusive. One is required, except that `agc full` with neither uses
the repository's [`[gate] command`](#repository-gate-and-resource-defaults) when it declares
one. `--script -` reads UTF-8 text from
standard input. A file is read as UTF-8 by the submitting client, then its text is sent as the
worker command, so the worker does not need the submitter's script path. Missing, unreadable,
non-UTF-8, whitespace-only, and NUL-containing scripts are refused before submission.

The complete script body, including its first line, is passed unchanged to one portable
interpreter command. With no shebang the command is `bash -ec BODY`. A first line beginning
with `#!` dispatches `sh` to `sh -ec BODY`, `bash` to `bash -ec BODY`, and `python` or
`python3` to `python3 -c BODY`. A simple absolute interpreter path and `/usr/bin/env NAME`
form are accepted for those names. Any other shebang or shebang arguments are refused so a
script cannot silently run under the wrong language. The leading shebang remains part of the
body; each supported interpreter treats it as a comment.

Inline scripts use the same `--overflow` and `--no-overflow` behavior as trailing commands.
The default still opts into overflow when the checkout contains a valid
`.agcoord/overflow.json`; `--no-overflow` keeps the run local, and `--overflow` explicitly
requires a valid declaration. The script body itself is submitted as command data and does not
change overflow eligibility.

### Atomic landing

The normal landing operation is one durable request containing the forge adapter/request,
exact checkout/branch/head, gate command, private caller environment, and resource claim:

```bash
agc land 123 \
  --label "land #123 retry budget" \
  --checkout /absolute/path/to/worktree \
  --resource cpu=4 \
  -- ./scripts/test.sh
agc land 123 --adapter github --label "land #123 retry budget" -- ./scripts/test.sh
```

The CLI defaults `--adapter` to `github` as a convenience, while the client API and durable
publication record keep the adapter and request separate. The current GitHub adapter accepts
a pull-request number; future adapters can normalize their own request shape. Submission
requires a clean checkout at one full 40-hex `HEAD` and inserts exactly one `kind=land`
repository barrier. Before queueing a GitHub land request, the optional GitHub adapter reads the
pull request's current head (retrying transient forge errors with a bounded wait) and compares it
to the submitted head: equal heads enter the queue normally, behind heads are refused as
`submitted-head-behind` naming both heads and `git fetch && git merge --ff-only origin/<branch>`,
diverged or unpushed heads are refused as `submitted-head-diverged`, and persistent forge read
errors refuse as `forge-unavailable` without creating a row. Its command and environment are the gate, not a second queued job, and it
is submitted with a null `gate_run_id`. The coordinator sets that field only when it authorizes
[reuse of a full receipt](#reusing-a-full-receipt-as-the-land-gate), where it names the receipt
the verdict came from; a land that ran its own gate keeps it null.

The worker first validates local and forge identity, readiness, and the current target and
source refs. If the target advanced while an open, ready, same-repository request waited, the
default GitHub adapter fetches that exact target commit and creates one ordinary `--no-ff` merge
commit in the coordinator-owned detached gate tree. It verifies the ordered parents
`(old source, target)`, pushes
the commit to the request branch with an exact `--force-with-lease`, and atomically replaces the
row's durable head while it is still in `preflight`. Preflight is then repeated against the new
head. This retry is bounded if the target keeps moving. `--no-target-sync` instead returns the
original `stale-main` refusal without changing the source.

Immediately after that push, the forge's pull-request metadata can still report the head the
push replaced. The repeated preflight treats exactly that head as read-after-write lag: it
re-reads the metadata every 2 seconds for at most 30 seconds before deciding, and proceeds once
the forge reports the synchronized head. Any other head, or the replaced head still reported when
the wait ends, is the ordinary `head-changed` refusal. The tolerance applies only to the head the
coordinator itself just replaced and never relaxes the remote-ref comparison or the atomic
before-OID checks, so lag cannot admit a real concurrent source change.

A merge conflict is aborted before the gate, restores the exact clean gate tree, and
reports the conflicting paths. A concurrent source update or rejected push also fails before
the gate; the lease prevents overwriting another writer. Once preflight succeeds, the worker
runs the gate once with the captured environment, or with only the
[declared gate environment](#declared-gate-environment) when the repository lists one, and a
combined transcript. A red gate records
its actual shell status with `failure_reason=gate-failed` and never calls the publisher. A green
gate transitions the same row directly to `publishing` while retaining the repository barrier
and every resource allocation. No same-worktree job, gate, or second landing in that lane can
enter the gap because no separate job or gap exists.

Publication repeats the exact validation after the gate. Let `M` be the target's observed
remote commit and `H` the submitted head; `M` must be an ancestor of `H`. The forge-neutral
publisher creates candidate `C` with tree exactly `H` and parents exactly `(M, H)`, without
moving a reference, then performs one atomic compare-and-update for target `M -> C` and
source `H -> H`. Both comparisons participate even though the source value does not change.
A real non-main target such as `release` uses the same contract; an absent reported base is
a readiness refusal. GitHub support is an optional adapter and is not needed to install,
import, or run checks in the core coordinator.

If the target advances after preflight or during the gate, the result is `stale-main`; a passed
gate is never reused after either ref moves. If the source head advances, the result is
`head-changed`. `pr-not-ready`, `publish-failed`, and `merge-error` remain distinct handbacks.
A failed publication leaves the remote target untouched. If the exact `H` is already an
ancestor of the remote target, recovery/retry is idempotent success even if forge metadata still
says open or an auto-delete removed the source reference.

#### Transient forge errors during publication

The GitHub adapter reconciles and boundedly retries a transient failure inside the landing lane,
so a passing gate is not lost to a momentary GitHub fault. It classifies every failed call. An
internal GraphQL error (`Something went wrong while executing your query`), HTTP `500`, `502`,
`503`, or `504`, and a connection-level failure with no answer (reset, timeout, DNS, unexpected
EOF) are transient. Every other answer, such as a validation, permission, or policy refusal or a
before-OID mismatch, is permanent and fails on its first attempt without a retry.

Creating candidate `C`, and uploading any blob or tree it needs, is content-addressed and moves
no reference, so a transient failure there is simply repeated. The atomic compare-and-update is
different: GitHub may have applied it and lost only the response. After a transient failure of
that request the adapter reads the remote refs before it sends anything again:

| Remote refs after the failure | Result |
| --- | --- |
| Every ref the transaction moves already holds its new value (the target is at `C`) | GitHub applied it: publication succeeded, with no second mutation. A later branch cleanup does not revoke it. |
| Every guarded ref still holds its old value (`M` and `H`) | Nothing was applied: the same transaction is sent again after the next wait. |
| Any other value, such as an advanced target or a moved source branch | A compare-and-swap mismatch: fail at once without a retry, as `stale-main` or `head-changed` for a single land. |
| The refs cannot be read | The outcome is unknown, so the transaction is never resent blind; the adapter re-reads after each wait. |

A permanent refusal of a resend, which can be GitHub reporting the earlier attempt's success as
a before-OID mismatch, is checked against the refs the same way before it is reported.

The budget is four retries after waits of 0.5, 1, 2, and 4 seconds, so five attempts and at
most 7.5 seconds of waiting. The gate never reruns, and the repository barrier and every
resource allocation stay held throughout. Each retry and reconciliation is written to the
landing log as a `GitHub publisher:` line. When transient errors outlast the budget the request
fails as `publish-failed` and the log names the attempts and the last error. If the refs could
not be read to the end, the log says GitHub's outcome could not be confirmed; check whether the
target already contains `H` before resubmitting, which is idempotent when it does.

The pre-gate merge is the only automatic worktree mutation: AGCoord never rebases, amends, or
rewrites existing source commits, and it never moves the target without a green gate. A conflict
or changed-head refusal hands control back to the agent. Resolve the branch or submit its new
exact head in a fresh `agc land` request; use `--no-target-sync` when policy requires every stale
target to be handled manually. Do not substitute a separate full-plus-merge sequence or direct
target update.

A land request is cancellable while queued, preflighting, or gating. Once its durable phase
is `publishing`, cancellation is refused because killing a client during an authenticated
atomic mutation would leave the outcome indeterminate. A graceful broker stop lets every phase
finish; once `stop_grace` elapses it interrupts earlier phases as `broker-stopped` but still
waits for publishing and records its authoritative result.

### Batching and bisecting queued lands

When an admitted `land` row starts while other queued `land` rows target the same repository,
target branch, normalized gate command, compatible resource envelope, and
[identical gate environment](#one-gate-environment-per-batch), the coordinator bounds the
batch to an adaptive power-of-two size $B = 2^k$ (clamped by `land_max_batch_size`, default `8`,
or bounded only by the queue when `land_max_batch_size` is `null`). $B$ follows the
repository's recent gate-bearing `land` outcomes on that `repository_id`, newest first:
`status = 'passed'` rows, plus `status = 'failed'` rows whose
`failure_reason` is a genuine gate or claim-limit failure (`gate-failed`, `memory-oom`,
`runtime-exceeded`, or `overflow-runtime-exceeded`). Pre-gate merge/preflight refusals such as
`merge-error`, `stale-main`, `head-changed`, `pr-not-ready`, `avoided-commit`, and
`host-preflight-failed`, post-gate `publish-failed` errors, and infrastructure/host failures
such as `resource-enforcement-failed`, `gate-tree-setup-failed`, `gate-tree-checkout-missing`,
`batch-leader-failed`, or `interrupted` rows are left out, so they neither count as failures nor break a clean streak.

"Newest" means last finished: rows sort by `COALESCE(finished_at, created_at)` (every passed or
failed gate write sets `finished_at`), then by `sequence` for a tie. So a
[promoted](#first-fit-admission-and-preemption) land that finishes first never hides the later
failure of a land submitted before it.

The coordinator estimates the current failure rate from those outcomes, weighting recent failures
most, so a resolved outage is forgotten instead of limiting batches for thousands of lands. One
formula covers every history, including an empty one: a repository earns batching by passing its
gate. Count the newest outcome as age `1`. A failure of age $a$ weighs $\gamma^{a-1}$, where
$\gamma = 0.5^{1/8}$: its weight halves every 8 gate-bearing outcomes. Let $s$ be the current clean
streak (passes since the most recent gate failure), $d$ range over the ages of the gate failures
among the last 4096 outcomes, $c_d$ be the summed weight of the failures no older than $d$, and
$n_d = (1 - \gamma^d) / (1 - \gamma)$ be the discounted number of outcomes in that span (never more
than about `12`). The estimate is the largest over every span:

```text
p_hat = max( 1 / (s + 2),  max over d of min(1, 1 / (d + 2) + c_d / (n_d + 2)) )
```

A further pass never raises $\hat{p}$, so clean lands only ever keep or grow $B$.

$B$ is then the largest power of two on the exact deductive binary-splitting golden-ratio doubling
curve (Sobel-Groll / Hwang / Ungar): doubling from $B/2$ to $B$ reduces expected gate runs per PR
iff $(1 - \hat{p})^{B/2} > 1 / \phi$ ($\phi = (1 + \sqrt{5}) / 2$), equivalently
$\hat{p} < 1 - \phi^{-2/B}$, and $B = 1$ for $\hat{p} \ge 1 - 1/\phi \approx 0.381966$:

| Batch $B$ | Exact doubling threshold $1 - \phi^{-2/B}$ | Clean streak $s$ that reaches $B$ |
| --- | --- | --- |
| `1` | — | `0` (a new repository, `1/2`) |
| `2` | `0.381966` | `1` (`1/3 = 0.3333`) |
| `4` | `0.213849` | `3` (`1/5 = 0.2000`) |
| `8` | `0.113348` | `7` (`1/9 = 0.1111`) |
| `16` | `0.058378` | `16` (`1/18 = 0.0556`) |
| `32` | `0.029628` | `32` (`1/34 = 0.0294`) |
| `64` | `0.014925` | `66` (`1/68 = 0.0147`) |
| `128` | `0.007491` | `132` (`1/134 = 0.0075`) |
| `256` | `0.003752` | `265` |
| `512` | `0.001878` | `531` |
| `1024` | `0.000939` | `1063` |
| `2048` | `0.000470` | `2127` |
| `4096` | `0.000235` | `4255` |

The failure terms make the estimate react at once: whenever the newest outcome is a gate failure,
$\hat{p} \ge 2/3$ and $B = 1$, however long the clean history before it. After an isolated failure
following a long clean streak, clean lands earn `2` after 2, `4` after 6, `8` after 11, `16` after
20, `32` after 36, `64` after 66, and `128` after 132. A burst of failures decays the same way:
after 18 failures in 45 lands, `3` clean outcomes earn `2`, `8` earn `4`, `16` earn `8`, `25` earn
`16`, and `66` earn `64`, however many failures came before the burst. A steady failure rate keeps
batches small at every point of its cycle: one failure in every 2 lands holds $B = 1$, one in 3 or
4 holds $B \le 2$, one in 10 holds $B \le 4$, one in 20 holds $B \le 8$, and one in 100 holds
$B \le 64$. When all of the last 4096 outcomes passed and more than 2048 lands could share the
batch, the coordinator keeps counting the streak past 4096, only as far as that batch could use and
never past `1 << 24` outcomes, so a clean streak earns $B$ up to $2^{23}$ (`8,388,608`), before any
`land_max_batch_size` cap. When $Q$
ready compatible `land` requests are available, the leader claims the
largest power of two $\le \min(Q, B)$ (leaving trailing requests queued for the next batch):

1. **Pre-claim screening and pre-gate assembly (`T_i = merge(T_{i-1}, P_i)`):**
   Starting from the fetched target `T_0`, the leader checks its own readiness, live
   head, `--no-target-sync` ancestry, avoided commits on both head and target, and clean
   mergeability before claiming followers. A failed leader check falls back to standalone
   execution without claiming peers. Candidates receive the same checks in queue order,
   including a clean three-way merge onto the accumulated tip using `git merge-tree --write-tree`
   and synthetic commits in the object store, without changing `HEAD`, the index, or worktree.
   Candidates failing readiness (`pr-not-ready`), changed-head (`head-changed`),
   disabled target-sync (`stale-main`), avoided-commit, or mergeability screening stay queued;
   later compatible requests can fill their places. If the target branch declares a
   [fast check](#fast-check-before-a-claim), the leader and then each remaining candidate must
   also pass it on the accumulated merge. The leader claims a power-of-two batch
   $\le B$ from the screened requests, checks out the current target, and sequentially runs
   `git merge --no-ff` in the gate tree.
   If target movement after claiming or a later slice re-merge introduces a conflict, the
   member is recorded as `merge-error` (exit `79`) and dropped with reason `merge-conflict`,
   allowing remaining clean members to continue from the preceding tip.
2. **Combined gating and atomic multi-PR publication:** The leader runs the gate command once on
   the combined merge tree `T_k`. When the gate succeeds and `main` plus all `P_1..P_k` head SHAs
   still match, the leader constructs chained merge commits `M_1..M_k` on GitHub and advances
   `main` to `M_k` along with each PR's `avoid-commit` / closure ref via `update_refs` in one
   atomic transaction, closing every member row as `passed` with the batch log. Commit creation
   and that one transaction use the same
   [bounded in-lane reconciliation and retry](#transient-forge-errors-during-publication) as a
   single land, so a transient GitHub error neither drops the batch nor reruns its gate.
3. **Deductive power-of-two bisection on gate failure:** If `T_k` fails its gate (`k > 1`), the
   slice splits at the largest power of two strictly less than `k` into `Left` and `Right`. `Left`
   is assembled and gated first against the current `main`; when every member of `Left` publishes
   cleanly onto `main` ($M' = M + \text{Left}$) and `Right` re-merges onto $M'$ with zero drops to
   the exact root tree SHA that already failed in the parent slice, `Right` is deductively known to
   fail without re-running its combined or singleton gate (`deduced-bisected` for $|Right| \ge 2$,
   or `deduced-gate-failed` finalizing a singleton immediately as `gate-failed`). Any cancellation,
   preflight invalidation, merge conflict, or external target move changes the tree and invalidates
   `known_bad`, running an explicit gate instead. Pass `--no-deductive-bisect` on `agc land` when a
   flaky non-deterministic gate requires an explicit singleton failure log on every rejected PR.
4. **Causal failure-attribution eviction (`AGCOORD_BATCH_ATTRIBUTION_FILE`):** Before invoking the
   gate for any multi-PR batch slice (`k >= 2`), the leader creates an owned empty temporary file
   outside the checkout and sets `AGCOORD_BATCH_ATTRIBUTION_FILE=<path>` in the gate environment
   (cleaned up after each gate). A `--local-image` gate sees the same file at the fixed path
   [`/run/agcoord/batch-attribution.json`](#running-local-jobs-in-an-unpacked-image-agc-run---local-image).
   Dependency-aware test runners may write an optional JSON receipt
   (`<= 4 MiB`, regular non-symlink file):

   ```json
   {
     "format": "agcoord-failure-attribution-v1",
     "failures": [
       {
         "unit": "tests/test_billing.py",
         "causal_paths": ["src/billing/invoice.py", "tests/test_billing.py"]
       }
     ]
   }
   ```

   Each `causal_paths` entry must be a canonical repository-relative POSIX file or directory path
   (no leading/trailing `/`, `.`/`..`, backslashes, or symlinks; a directory `"src/billing"` matches
   any changed path below `src/billing/`). On non-zero gate exit, `LandCoordinator` intersects each
   failure's `causal_paths` with every slice member's `git diff --name-only <T_0>...<head>`. When
   one or more members form a strict subset uniquely blamed by individual failing units (`|M_f| == 1`),
   those culprits are finalized immediately as `gate-failed` (recording `attributed-gate-failed` and
   `attributed` `[{run_id, units}]` in batch history) without solo confirmation gates, and the
   remaining unblamed members proceed in a fresh slice (`known_bad=False`). Missing, malformed,
   zero-match, or multi-member-match receipts fall back safely to deductive binary splitting.

For the complete mathematical derivation, recency-weighted pure-Laplace failure-rate estimator,
worked scenarios, and honest model limits, see
[Adaptive land batching](adaptive_land_batching.md).

#### One gate environment per batch

A batch gate and every bisection slice run in the leader's worker, so a request joins a batch
only when its gate would receive exactly the submitter variables the leader's gate receives.
No request is ever gated under another member's environment. The broker compares, for the
candidate and the leader:

- when the request runs locally in a [local image](#running-local-jobs-in-an-unpacked-image-agc-run---local-image):
  only the declared `[gate] environment` names excluding `PATH`, `HOME`, and `AGCOORD_*` (empty
  when `[gate] environment` is omitted), and their values. Submitter `PATH`, `HOME`, `PWD`,
  `VIRTUAL_ENV`, and other undeclared variables are ignored, and no host gate `PATH` is added.
  A native land and a local-image land never share a gate (the waiting land records
  `execution mode differs (local image vs native)`). The image itself is resolved from the
  merged tree being gated for each batch or bisection slice. The
  [result-cache key AGCoord mounts](#the-result-cache-key-inside-a-local-image) is an exception
  to "exactly the submitter variables": its `GOOGLE_APPLICATION_CREDENTIALS` is the same fixed
  path in every image, so it is never compared, whichever key each submitter holds, whether
  one holds a key at all, and whether or not the name is declared. A batch's gate mounts the
  leader's key. Only a value a submitter sets itself for a declared
  `GOOGLE_APPLICATION_CREDENTIALS` is compared, like any other declared name;
- when the request runs natively or in an overflow pool and carries a
  [declared gate environment](#declared-gate-environment): the sorted list of declared names,
  and the value of each declared name, where an unset name differs from an empty one. Two
  requests that declare different lists never share a gate, even with equal values, and a
  declared request never shares one with an undeclared request. This holds on this machine and
  in an overflow pool, whose container receives a subset of the declared names;
- otherwise (an undeclared native or overflow gate): the whole captured environment, name by name.

Variables that AGCoord always sets or consumes itself are left out of the whole-environment
comparison, because the submitter's value never reaches a gate: the admission context,
`TMPDIR`, `TMP`, `TEMP`, and every name that starts with `_AGCOORD_` or
`AGCOORD_OVERFLOW_`, which include each request's own land options.
`AGCOORD_BATCH_ATTRIBUTION_FILE` is compared: AGCoord replaces it only in a slice of two or
more requests, so an undeclared `full` gate, an unbatched land, and a single-request slice
receive the submitter's value. For a gate on this machine, a variable AGCoord supplies to
local jobs is compared with the value it would have in that request's gate; that covers a
native gate only, since a local-image gate receives the mounted key at one fixed path
instead. Submitters of an
undeclared repository therefore batch only from identical shells, which different worktrees
or virtual environments rarely are; declare the gate environment to batch across them.

The broker applies the rule when it offers candidates to a starting leader and again when the
leader claims them, so a claim cannot add a request the rule excludes. A row drops its
environment once its worker exists, so when a `full` or `land` worker starts the broker
records a SHA-256 digest of the compared names and values, and compares digests afterwards.
The digest includes the host search path for a local declared gate that omits `PATH`.
Changing that path prevents reuse of a verdict from the old path. A queued request uses
the path in effect when its gate starts. A leader that survives a broker restart keeps
its original host path for the gate and for claims against its offer. The broker retains
that host setting until the leader exits. It retains no submitter values for comparison.

A request left out stays queued and can lead or join a later batch. The broker stages the
result of its checks while it still has both environments. The leader checks the target
branch even for incompatible requests and reports screening results when it claims
followers, including when it claims none. A different or unknown target leaves the last
confirmed reason alone. The broker discards a failed leader's screening state and removes
stale decisions on restart. A surviving leader can still claim its offer. The size limit
explains a missed batch only after the request passes compatibility and readiness checks.

The `not_batched` field on a waiting land in `agc show --json` and `agc list --json`
holds the latest reason for its repository and target. It is `null` until a reason is
recorded and clears when the land leaves the queue. This is separate from `blocked_by`,
which describes what currently prevents admission.

| Reason | What to check |
| --- | --- |
| `gate environment differs (…)` | Compare the declarations and named inputs. Only names appear, never values. The broker shows up to 16 sorted names of at most 64 ASCII letters, digits or underscores each. An ellipsis marks omissions. |
| `execution mode differs (local image vs native)` | One land opted into `local_image` and the other runs natively; they never share a gate. |
| `gate command differs` | Compare the normalized commands. |
| `resource envelope differs` | Check that the leader covers the claims, resource contracts and runtime requirements. |
| `merge or readiness screening failed` | Check the request's state, head, mergeability, target synchronization, avoided commits and queue conflicts. |
| `batch size reached` | The current limit or power-of-two rounding left this request for the next batch. |
| `fast check refused this combination` | The target branch's [fast check](#fast-check-before-a-claim) refused this request on top of those accepted before it. It says nothing about the request alone. The leader's log names them and holds the check's output. |
| `fast check refused the leader` | The check refused the leader's own merge, so the leader landed alone. Your request was not checked. |
| `fast check gave no verdict` | The check could not run, took too long, or ended with an unexpected status, so nobody more was added. Read the leader's log for the cause. |

A claimed follower's own submitted environment is kept in the owner-only spool only while it
may be requeued unchanged: until it is published, fails, or is cancelled, or its leader ends.
The transaction that ends the follower or its batch membership clears the copy, and a
starting broker clears any copy it finds for a follower that is no longer running in a batch.

While a batch slice's gate runs, the leader's `admitted_run_status` and `agc --json show`
include `batch_slice`: its exact `gating_head_sha` and an ordered `members` array containing
each member's `run_id`, `branch`, `head_sha`, `original_checkout`, and `publication`.
The field is `null` outside an active slice. A gate invoking `verify-admission` with its
checkout's `git rev-parse HEAD` verifies that exact recorded slice head, including during
bisection when the slice does not contain the leader. Any other head is refused. Outside an
active slice, admission continues to require the leader run's recorded head.

Every member of a batch — both the leader (`role: "leader"`) and each follower (`role: "follower"`,
whether dropped on a merge conflict, finalized early on a bisected slice, or published at the end) —
also exposes a durable `batch` provenance object on `status` (`agc --json show`) and `snapshot`
(`agc --json list`, `agc tui`). Standalone runs (including a `land` row that found zero eligible
followers) and followers requeued to `queued` on leader cancellation or crash report `batch: null`;
if a requeued follower is later claimed into a new batch, `batch` reflects that newer batch.
A populated `batch` object records `leader_run_id`, `role`, `target_branch`, `max_batch_size`,
`created_at`, ordered `members` (`position`, `run_id`, `branch`, `head_sha`, `publication`,
`status`, `failure_reason`), and chronological `steps` (`step`, `base_sha`, `gating_head_sha`,
`member_run_ids`, `gated_member_run_ids`, `dropped`, `attributed`, `gate_reused_from`,
`gate_exit_status`, `outcome`, `split`, `published_sha`, `started_at`, `finished_at`) across clean
multi-PR gates, causal failure-attribution culprit evictions (`attributed-gate-failed`), recursive
and deductive binary-split bisections (`bisected`, `deduced-bisected`, `deduced-gate-failed`),
host-preflight failures (`host-preflight-failed`),
merge-conflict drops, `--reuse-full` substitutions, stale-target or changed-head handbacks,
publication failures, and cancellations.

### Fast check before a claim

Requests that are fine one by one can be wrong together: two add a migration with the same
number, or several together exceed a size limit. A repository can give the leader a fast check
to run on each tentative merge, so that such a combination is never claimed and never costs a
full gate. [Screening batch additions](batch_screening.md) explains when that pays and works
through examples; the [repository guide](repository.md#keep-bad-combinations-out-of-a-batch) has
a complete one to copy.

The check is off until the **target branch** contains `.agcoord/batch-screen.json`:

```json
{
  "command": ["python3", "-I", "-B", "scripts/check_batch.py"],
  "max_runtime": 60
}
```

| Key | Meaning |
| --- | --- |
| `command` | Required. The program and its arguments, as a list of strings. No shell interprets it. |
| `max_runtime` | How many seconds one run of the command may take, a whole number from `1` to `300`. Default `60`. |

The leader reads this file, and everything the command uses, from the target commit it merges
onto. A pull request that adds or changes any of it has no effect until it has landed.
`agc repo-config` validates the copy in a checkout.

The file is separate from `agcoord.toml` because an `agc` refuses keys that it does not know. An
older `agc` ignores this file, so a repository can add it at any time. A land submitted with an
older `agc` then batches without the check.

**What is checked.** Nothing, while no other request could join. Otherwise the leader first
runs the command on its own merge with the target. It then goes through the candidates that
passed every other test, in queue order, and runs the command on the merge of each with all
those accepted before it.

| The command ends with | For a candidate | For the leader itself |
| --- | --- | --- |
| Exit status `0` | It joins, and the next candidate is merged on top of it | The first candidate is checked |
| Exit status `1`, a refusal | It is left out, and the next candidate is tried in its place | Nobody is added, and the leader lands alone |
| Anything else: another status, a signal, `max_runtime`, or a command that cannot start | It is left out and nobody more is tried. Those accepted before it can still be claimed | Nobody is added, and the leader lands alone |

For example, the capacity is four and the lands A to E wait. A and A+B pass, A+B+C is refused,
A+B+D and A+B+D+E pass. The leader claims B, D and E, and C stays queued.

A refusal concerns a combination, not a request. The request keeps its place in the queue, is
refused at most once for each land that starts ahead of it, and then leads a land of its own.
A refusal never fails a land: a leader that is refused still gets its full gate. A request also
stays out unchecked, as `batch size reached`, when too few are left to reach the next power of
two.

A declaration that cannot be read or is not valid counts as a check without a verdict: the
lands go alone until the target branch holds a valid one or none.

Before claiming, the leader asks the remote once more for the target and every accepted branch.
It claims only the requests ahead of the first branch that moved, and nobody if the target or
its own branch did. Everything after the claim works as it does without the check. The
[host preflight](#host-side-land-preflight-hook) and the full gate judge every slice that is
really gated, including one that was rebuilt on a moved target. The fast check replaces neither.

#### What the command receives

It starts at the top of the target checkout, with an empty standard input. Its output goes to
the leader's log. It gets these variables and no others:

| Variable | Value |
| --- | --- |
| `AGCOORD_BATCH_SCREEN_TARGET_ROOT` | The checkout of the target commit, which is also the working directory |
| `AGCOORD_BATCH_SCREEN_CANDIDATE_ROOT` | The checkout of the tentative merge |
| `AGCOORD_BATCH_SCREEN_FILE` | The JSON file described below |
| `TMPDIR`, `TMP`, `TEMP` | An empty directory for temporary files |
| `AGCOORD_RUN_ID`, `AGCOORD_RUN_KIND`, `AGCOORD_STATE_DIR` | Those of the leader. A nested `agc` submission is refused, as in every job |
| `PATH`, `HOME`, `USER`, `LOGNAME`, `LANG`, `TZ`, `LC_*` | Those of the leader's submitter. Empty and relative `PATH` entries are removed |
| `GIT_CONFIG_GLOBAL`, `GIT_CONFIG_NOSYSTEM`, `GIT_ATTR_NOSYSTEM`, `GIT_TERMINAL_PROMPT` | Fixed values that keep user and system settings out of Git |

```json
{
  "format": "agcoord-batch-screen-v1",
  "target_branch": "main",
  "target_sha": "<commit of the target checkout>",
  "base_sha": "<merge accepted before this one>",
  "head_sha": "<commit of the candidate checkout>",
  "addition": {
    "run_id": "land-1a2b3c4d5e6f",
    "publication_request": 124,
    "branch": "feat/retry",
    "head_sha": "<head of that request>"
  },
  "accepted": []
}
```

`addition` is the request being checked, and `accepted` lists those before it in the same form,
the leader first. For the leader's own check `accepted` is empty and `base_sha` is the target.
A later AGCoord may add fields.

Each root is a Git checkout with a detached `HEAD`, so `git log` and `git diff` work in it. Git
finds the objects of the leader's checkout there, but no remote. Files hold the exact stored
bytes: no filter, line-ending conversion or hook of the repository runs. In the candidate, a
symbolic link that leads outside the tree is a regular file that holds the link's target.
Submodules are empty directories. Both roots, the temporary directory and the JSON file are new
for every check and are removed after it. They count against the leader's scratch claim when it
has one. Such scratch may be mounted `noexec`, so start scripts through their interpreter.

#### Whom the fast check trusts

The command runs on the host with the rights of the leader's submitter. It is trusted because
the target branch supplies it. The candidate is not: it holds other people's changes that no
gate has passed yet. AGCoord keeps the candidate from choosing what runs, but the script has to
do its part:

- Read the candidate's files, and never run or import them.
- Start Python with `-I`, so that it imports nothing from the directories it works in. The
  script then has to add its own directory if it needs a module from there:
  `sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))`.
- Exit with `2` when something unexpected happens. An uncaught Python exception exits with `1`,
  which reads as a refusal.
- Compare the candidate with the target, rather than with a fixed limit. A target that already
  breaks the rule would otherwise make every land go alone.

This is not a sandbox. The command can read whatever the submitter can, including files under
`HOME`.

#### Limits of the fast check

A round has `300` s. They start before the declaration is read and include every checkout and
the forge lookups between checks. When they are used up, the running check gets no verdict. The
last look at the branches has `30` s of its own. The checks run while the leader holds its lane,
and they use its claim.

When a check ends, for whatever reason, the worker kills every process it started, including
those that moved to another session. Cancelling the land does the same. A process that survives
for `5` s ends the land with `merge-error` before its gate. AGCoord cannot reach a program that
changes its user, or work that the check hands to a daemon such as a container service. When the
worker itself is killed outright, its private directory can stay behind and, on a host without
cgroup enforcement, so can the check it was running.

In a partial clone, Git may have to fetch the files of a candidate while checking it out. That
is not possible here, so the check usually gets no verdict; submit lands from a full or a
shallow clone. A submitter whose access to the remote exists only in `GIT_CONFIG_COUNT`
variables cannot confirm the branches either, and lands alone. Put such settings into a file
named by `GIT_CONFIG_GLOBAL`, or into the user's own Git configuration.

With a broker released before this check, the three `fast check` reasons are recorded as `merge or
readiness screening failed`. The log of the leader always has the full account.

### Host-side land preflight hook

When a repository runs land gates inside an isolated `--local-image` container or an overflow
pool, the gate container intentionally receives neither `.git` nor host forge credentials. A
repository that still needs mechanical host-side checks before publication—such as inspecting
pull-request metadata on the forge, running `git diff --check`, or validating Git index and
ignore invariants on the merged tip—can declare `[gate] host_preflight_command` in
`agcoord.toml` (or `[tool.agcoord.gate]` in `pyproject.toml`), using the same string/argv form
and repository trust model as `[gate] command` (or pass `host_preflight_command=` to
`CoordinatorClient.submit_land`):

```toml
[gate]
command = ["pytest", "-q"]
host_preflight_command = ["python3", "scripts/check_land_hygiene.py"]
local_image = true
```

The hook runs the copy of its script that is in the merged tree, so like the gate it trusts
every request in the batch. A [fast check](#fast-check-before-a-claim) runs only what the target
branch holds, and runs before anybody is claimed.

Repositories that do not declare `host_preflight_command` see zero behavior change. The hook
applies only to `agc land` (including when the command line supplies an explicit gate command);
`agc run` and `agc full` ignore it. Submitting a `host_preflight_command` against an older
broker that does not advertise support is refused before queueing as
`broker-host-preflight-unsupported`.

During `agc land`:

- **Fail-fast host execution before the gate.** After Git/forge preflight prepares the exact
  merged tip in the coordinator-owned gate tree, the land worker executes
  `host_preflight_command` directly on the host gate checkout (`.git` intact) **before**
  checking `--reuse-full` or starting the isolated `--local-image`, overflow, or native gate
  command. The hook inherits the land worker's host environment and credentials, receives
  `AGCOORD_RUN_ID`, `AGCOORD_RUN_KIND` (`land`), and `AGCOORD_STATE_DIR`, and omits
  `AGCOORD_LAND_GATE_ENVIRONMENT` and `AGCOORD_OVERFLOW_*`. The hook must treat the gate tree
  as read-only—never modifying tracked files or leaving untracked outputs behind (write any
  temporary files under `$TMPDIR`). The isolated `--local-image` or
  overflow gate container still receives neither `.git` nor host credentials.
- **Always executed on `--reuse-full`.** Even when a passing `full` receipt covers the exact
  head, `host_preflight_command` runs on the host checkout before publication so pull-request
  metadata changes made between `agc full` and `agc land` cannot bypass verification.
- **Verdict and isolation from infrastructure/claim accounting.** A non-zero exit stops the
  slice before running the gate command or publishing, logs the hook's output and exit status,
  and ends the failed PR with `status = "failed"`, `failure_reason = "host-preflight-failed"`,
  and the hook's exit status. Because the isolated container or overflow executor was never
  invoked, a hook exit status (including `123` or `125`) never triggers `local-image-unavailable`
  or overflow pool circuit-breaking/requeueing, never records a misleading sample in learned
  memory claims, and is excluded from the adaptive land-batch failure window alongside other
  pre-gate refusals.
- **Cross-worktree batching, `batch_slice`, bisection, and attribution.** Queued lands batch
  across worktrees whenever their normalized `host_preflight_command` matches (leading `./`
  stripped, or both absent); mismatched requests stay queued with `not_batched` set to
  `host preflight command differs`. Before invoking the hook on any batch slice, the leader
  publishes `batch_slice` (`gating_head_sha` and `members`), so the hook can inspect the active
  slice via `agc show --json "$AGCOORD_RUN_ID"` and prove admission with `agc verify-admission`.
  For multi-PR slices (`k >= 2`), the leader provides a dedicated `AGCOORD_BATCH_ATTRIBUTION_FILE`
  (separate from and cleaned up before the subsequent gate command's file). If the hook fails
  and writes a valid `agcoord-failure-attribution-v1` receipt that uniquely blames a strict
  subset of PRs, those culprits are evicted immediately as `host-preflight-failed` (recording
  `attributed-gate-failed` in batch history) and the unaffected PRs continue without paying
  container gate time for the bad PR. Without attribution, the batch bisects normally into
  smaller slices without deductive tree skipping so each slice's live metadata and checkout are
  checked directly.
  A leader rejected by the hook keeps `host-preflight-failed` and the hook's exit status even
  if a later follower-only slice gets no verdict from the gate (`122`, `123`, or `125`).
  Followers still unjudged when that leader exits are queued again; they never inherit its
  verdict.

### Reusing a full receipt as the land gate

The two-step a worktree usually follows — `agc full`, then `agc land` — exists so that a red gate
is discovered outside the repository lane barrier rather than while holding it. `--reuse-full`
keeps that pre-barrier check and stops paying for it twice:

```bash
agc land 123 --label "land #123 retry budget" --reuse-full -- ./scripts/test.sh
```

The worker never decides this. After preflight reaches its exact head it asks the coordinator,
which resolves and records the reuse in one immediate transaction, so a gate is skipped only on a
verdict the durable record already holds. A candidate must satisfy every one of:

- `kind` is exactly `full` and its status is `passed`. A `check` is never eligible, because it
  asserts no clean head and so its `head_sha` does not pin a tree.
- the same `repository_id` **and** the same `worktree_id`. A second worktree of the same
  repository at the same commit holds a different ignored working tree, so its receipt is
  not accepted here;
- `head_sha` equal to the head preflight reached, not the head that was submitted;
- an identical gate command;
- an identical gate environment, by the
  [same comparison that forms a batch](#one-gate-environment-per-batch): a verdict reached
  under `GATE_MODE=lenient` is not reused by a land submitted with `GATE_MODE=strict` when the
  repository declares `GATE_MODE`, and an undeclared native repository reuses only a receipt
  from an identical shell. A receipt recorded by a broker that kept no digest is never reused;
- matching execution mode and image content ID: a native land never reuses a local-image
  `full` receipt, a local-image land never reuses a native `full` receipt, and a local-image
  land resolves the image content ID of the tree being gated and requires the `full` receipt's
  recorded `local_image_id` and `bwrap` capability mode (`required_capabilities`) to match it
  exactly;
- `finished_at` no older than `land_gate_reuse_max_age`.

On a hit the row moves to `gating` with gate exit status `0`, its `gate_run_id` names the receipt,
and the transcript records the substitution:

```
Land coordinator: gate reused from full-abc123def456; that receipt already gated the exact head <sha>
```

On a miss nothing changes and the gate runs. Without the flag the coordinator is never asked.

What reuse preserves, because each happens at land time regardless of where the verdict came
from: preflight validates the target inside the barrier; any declared
[`[gate] host_preflight_command`](#host-side-land-preflight-hook) still runs on the host
checkout before publication; publication is one atomic
compare-and-swap on both refs; the barrier still serializes landings in the repository; and the
avoided-commit check still re-reads the target. **A moved target cannot reuse a green result**,
and not by policy: synchronizing an advanced target creates a merge commit, which changes the
exact head, so no earlier receipt can match it.

Target synchronization uses the invoking Git identity when supplied in the environment or Git
configuration. Missing author and committer name or email fields fall back to `AGCoord` and
`agcoord@localhost` for that merge only; configured or environment values remain in effect.

What reuse does not preserve is freshness against a gate that is not a function of the tree. The
same commit is not the same gate inputs when the gate reads the clock, the network, the installed
toolchain, or the ignored working tree — `node_modules`, a virtual environment, a build directory.
A clean `git status` says nothing about those. The coordinator cannot detect it, which is why the
flag is opt-in, why receipts expire, and why an operator can set `land_gate_reuse_max_age` to `0`
to refuse every reuse on a host.

### Avoided commits after a target rewrite

A deliberately rewritten target — `main` force-pushed to replace a commit — cannot be merged
safely by any request branch that still reaches the replaced commit, whether the branch was
created from the old target or received it through target synchronization. Git cannot know the
commit was removed on purpose, so the operator who performed the rewrite records it once:

```bash
agc avoid 0123456789abcdef0123456789abcdef01234567 --reason "removed from main"
agc avoid --list
agc avoid --remove 0123456789abcdef0123456789abcdef01234567
```

The set is an owner-only `avoid.json` beside `config.json`. It needs no broker, is untouched by
`agc clear` (which removes terminal history only), survives broker restarts, and travels with the
state directory through migration and rollback. It is machine-local: a coordinator elsewhere does
not know about it.

Every `agc land` applies the stored set, unioned with any `--avoid SHA` given for that landing.
Before any push it refuses with the stable code `avoided-commit` when an avoided commit is
reachable from the request head or from the current target; target synchronization refuses
before pushing a synchronized head that would reach one, restoring the checkout; and the target
is read again after a green gate so a commit re-imported during the gate is still caught before
publication. The run log names the avoided commits that were checked and any the repository does
not have, which are trivially unreachable. The recovery is always the same: rebuild the request
as a fresh branch from the current target and rerun the full gate.

## Observation and cancellation

Every accepted job has one stable ID, durable row, and combined stdout/stderr log.
Brackets indicate optional arguments in the command synopsis.

```text
agc list [--repository <repo>] [--agent <agent>] [--kind <kind>] [--pool <pool>] [--limit <n>]
agc list --json
agc show [--json] <run-id>
agc wait [--json] <run-id>
agc log <run-id> [--follow]
agc cancel [--json] <run-id> [--reason REASON]
agc promote [--json] <run-id>
```

The non-JSON `list` table shows a placed job whose command has not started as
`preparing (<stage>)` (see [preparing jobs](#preparing-jobs)), summarizes each row's enforcement
as `admission-only`, `applied`, `partial`, `unapplied`, or `failed`, and `agc show <run-id>` prints a readable summary of one durable row
(including a `May run on:` line, described under [Terminal UI](#terminal-ui), its `Attempts`
and the job that last preempted it, and chronological
`Batch & Bisect History:` when the row participated in a land batch).
`list --json` and `show --json` (or `agc --json show`) retain the complete binding, capability,
receipt, and batch fields as JSON so automation can distinguish scheduling, actual application,
and measurement.

A running job that has written no output for ten minutes or longer is pointed out: `agc list`
shows its status as `running (no output for 12m)`, in red on a color terminal, `agc show` adds
`no output for 12m` to its `Status` line, and `agc tui` marks its state `running !`. From one hour
on the time reads `2h 05m`. The mark is a hint and stops nothing: a command that prints only when
it ends looks the same as one that hangs, and only the
[maximum runtime](#maximum-runtime-on-this-machine) ends a job. A placed job whose command has not
started is shown as `preparing` instead. `output_age_seconds` in the JSON output has the exact
time for every running job.

`agc list`, `agc list --json`, and `agc tui` show every queued and running job with all its fields,
however long the queue; `--limit` bounds only the terminal history under `recent`. The client reads
the list straight from the spool through a broker subprocess, so it needs write access to the state
directory, not only to `broker.sock`
(see [the owner socket](native_broker.md#why-the-durable-spool-remains-the-client-protocol-and-the-optional-owner-socket)).

Optional `--repository`, `--agent`, `--kind`, `--pool`, and `--limit` filter flags query the broker for
matching runs across the durable spool rather than limiting matches to the global default window.
`--pool local` selects runs without an overflow placement, including queued runs.

`agc log` and a client streaming its job print the job's log exactly as the job wrote it. The
coordinator reads a log in [pages of bytes](native_broker.md#reading-a-runs-log), and a page can
end inside a multi-byte UTF-8 character: the client prints that character whole, with the page
that completes it. Bytes that are not UTF-8 print as the replacement character U+FFFD, and so
does an incomplete character where the printed log ends: at the end of a finished job's output,
or where a running job's output stood when `agc log` without `--follow` read it. `agc --json log`
prints the log's first page as the broker returns it, with its exact bytes in `data`.

Queued work is cancellable. Running checks and full gates, plus land preflight and gating,
receive process-group cancellation and become terminal only after every descendant is gone.
Cancelling a check that a preemption is already stopping ends it `cancelled` instead of
requeued. Publishing land jobs refuse cancellation as described above. Unknown IDs and terminal jobs
produce named errors rather than silently changing another row.

`agc cancel --reason REASON` takes 1–256 characters after trimming. The broker records the
operator's text in `cancellation_reason` and writes it to the log before the run becomes
terminal. For a batch member, the broker stages the leader's log and the cancellation line
together, then publishes and syncs the complete member log before committing `cancelled`.
If publishing the member's log fails, the batch-finish command acknowledges the member's
current row and leaves its cancellation pending. The broker records `broker-batch-log-unavailable`
as an incident and retries the follower's log after the leader finishes and releases its job slot.
The pending follower retains its repository barrier while the log is unavailable. A graceful
stop hands the retry to the replacement owner.
`agc show --json`, `agc cancel --json`, and `agc wait --json` expose the
field, which is null for rows with no recorded reason. Human-readable `show`, `cancel`, and
`wait` display the reason when present, and streaming clients receive it through the run's log.

A submitting client streams the job it accepted. A preempted check is followed across its
attempts: the client prints the rest of the stopped attempt's output and the preemption line,
reports that the job waits again, and continues with the next attempt. Every line the
coordinator writes about why a job ended or went back to the queue (a preemption, an overflow
pool that did not start it), and the batch log a batched land's member receives from its leader,
is in the job's log before its row changes, so a client that sees the change and prints the log
to its end has printed them all. The row is authoritative: a log the coordinator cannot write
does not hold up the change and is reported in its diagnostics, and a coordinator lost just
before recording a change may leave a line about a change its replacement decides differently
(see [broker-authored transitions](native_broker.md#broker-authored-transitions)). The stream
ends with
the job's own exit
status, with 70 when a terminal row carries none, with 130 when the caller interrupted it
(described below), and with 75 when the client lost contact with the coordinator
after acceptance. In that last case the client first retries a transient error for five
seconds, then prints that the job was not cancelled and is still queued or running, how to wait
for its result (`agc wait <id>`) and read its output (`agc log <id>`), and claims no verdict;
`--json` reports the same
case as `{"code": "coordinator-unreachable", "message": …, "run_id": …}`. The spool
inspection every client command performs is itself a broker command, and the broker waits
through transient SQLite contention for the configured `database_timeout` rather than
aborting on the first busy lock, so a broker committing a publication or checkpointing its
WAL does not end a client that is only watching its own row. A lock that outlives that
timeout is reported as the retryable `broker-database-busy`.

Waiting costs the host close to nothing, however long the queue. While its job is queued, a
following client holds one blocking [broker `wait`](native_broker.md#blocking-wait-for-a-run)
process: it reads only that job's own row and returns when the job's status or attempt changes,
so the client starts no process per poll and sends the broker no request. A job running or among
the first eight in the queue is read every quarter of a second, so its client learns within
about a second that it started, finished, or was cancelled; a job further back is read less
often, at an interval that grows with its position up to two seconds and shrinks again as it
moves forward, so a deep queue's many waiters together cost the host little. A `--json` client
and `agc wait`, which stream nothing, hold the same blocking wait for the job's whole life.

Following a running job costs as little. The client prints the job's log to its end and then
holds the same wait, which also returns once the log grows past what was printed, so a job that
prints nothing for an hour costs its client one held process and the broker no request. The wait
compares the log from its second read on, so new output appears within about a quarter of a
second, and a client following a job that prints continuously starts at most one wait per quarter
second and reads only what was added. `agc log <run-id> --follow` follows any job the same way;
like `agc wait`, it exits 75 without cancelling the job when the coordinator stays unreachable.

The wait also returns when no broker owns the spool. The client then reconnects exactly as any
command does — an unmanaged client starts its broker again, a managed one asks systemd — and
keeps waiting, so a broker restart is invisible to it. A spool with no broker is unreachable
even when it is readable: a drain or host recovery that left no broker running admits nothing,
so the client does not start a wait against it. A follower whose job still prints on such a
spool reads the job's row and log itself, no more often than every quarter of a second, and
prints what was added. A broker that stays unreachable through the
five-second retry window ends the wait with exit 75 as described above; the job keeps its place
in the queue and is not cancelled. A client whose installed broker predates the `wait` command polls
the job's row instead, and reads a running job's log after each poll, at an interval that doubles
from a tenth of a second to one second while neither the job nor its log changes.

`SIGINT` on a submitting client (`agc run`, `full`, or `land`, with or without `--json`) requests
cancellation of the job it submitted and exits 130, whether or not the broker accepts the
cancellation; a land that is already publishing, for example, cannot be cancelled, and its
publication continues. The client ignores a further `SIGINT` until the broker has answered that
request, so a second interrupt cannot end it before it knows whether the cancellation was
committed. A streaming client prints the outcome. A `--json` client prints no final row and
instead writes one object to standard error:
`{"code": "cancellation-requested", "message": …, "run_id": …}`, or
`{"code": "cancellation-failed", "message": …, "reason": …, "run_id": …}`. `reason` is the code
of the error that refused or prevented the cancellation, or `null` when that error carries none:
`broker-run-terminal` when the job had already finished, so its row holds the verdict, and
`broker-publication-authoritative` when a land is publishing, so wait for its result with
`agc wait <run-id>`. An interrupt that arrives before the client has its job's id, while it reads
the repository's configuration, reaches the broker, or submits, ends the client as it ends any
Python program, with a traceback and killed by the signal, and cancels nothing. If the broker had
already accepted the submission, that job stays queued with no client: find it with `agc list`
and cancel it with `agc cancel <run-id>`. Every other way of ending a client, `SIGTERM`
included, leaves the job queued or running; use `agc cancel <run-id>`.

To submit without keeping a client, pass `--detach` to `agc run`, `agc full`, or `agc land`: the
command prints `AGCoord: accepted <run-id>` (with `--json`, `{"run_id": …}`) once the job is
durable and exits 0. To wait from any terminal, replace `RUN_ID` with the ID it printed.

```bash
agc wait RUN_ID
agc --json wait RUN_ID
```

`agc wait` streams nothing, prints the job's final one-line status (with `--json`, the same
final row `agc --json run` prints), and exits with the status `agc run` would have returned:
the job's own exit status, 70 when a terminal row carries none, and 75 when the coordinator
stayed unreachable. `SIGINT` on `agc wait` stops waiting with exit 130 and does not cancel the
job, because the waiter did not submit it; use `agc cancel <run-id>` for that. Read the job's
output with `agc log <run-id>`. Callers therefore never need to pause or end a submitting client
with signals to keep it from waiting.

The broker's scheduling tick and each `status` read only queued
and running rows, and `snapshot` (`agc list`, `agc tui`) and `log` decode only live rows and the
bounded rows or log pages requested, so none of them grows with the terminal history that
accumulates until `agc clear`.

The native owner authenticates a worker with its PID, Linux start token, and requirement that
the PID lead its recorded process group. Replacement recovery adopts only that exact live
identity. If the PID has been reused, its token changed, or it belongs to another group, the run
is interrupted without signaling that process. Only a group already tied to the vanished
verified leader is eligible for recovery drain.

`agc clear` is intentionally narrow. It refuses while any job is queued or running. Once
the coordinator is inactive, it removes terminal rows and their run logs but preserves the
spool, ownership protocol, broker diagnostics, and migration records. There is no `--all`
shortcut that deletes coordinator state.

### Live cloud logs

The TUI's log view of a running job subscribes to the run. `agc log <run-id> --follow` and
`agc run`, `agc full`, or `agc land` streaming their own job subscribe when standard output is a
terminal. Each reader renews a lease of its own in the state directory every five seconds, and
removes it when it closes. A lease that is not renewed expires after 15 seconds. If the file is
unavailable, the reader can still show the local log.

Batch and Cloud Run copy a subscribed job's output on the next poll, five seconds by default.
Without a subscriber they try a copy every five minutes, so a chatty job can keep its local log
fresh, and go on at the next polls while more output is waiting. They still check job state at
every poll and collect output after the job ends. For a running cloud job whose copy is older
than a poll, a plain `agc log <run-id>` reports the last copy on standard error and points to
`--follow`. SSH pools stream over their own connection.
See [how the schedule limits reads](cloud_log_subscriptions.md).

## Terminal UI

`agc tui` is a credential-free live view over the same client API on every supported Python
version. It shows active, queued, and recent terminal jobs across repositories; kind, lane/repository identity, pool,
declared resources, status, phase, label, timing, head, publication, gate exit, and failure details
remain inspectable without truncating the durable values. Persistent selection detail includes
the pool, enforcement summary, where the job may run, a preempted job's attempt and preemptor, and compact batch
position, slice/bisect summary, and leader/follower
role when batched; the modal detail (`Enter`) includes the pool, where the job may run, attempts, exact resource contract,
sanitized receipt events, and live-updating chronological **Batch & Bisect History** across active
and completed batched lands; and the status bar summarizes configured overflow pools' active
allocations and used/limit daily CPU-hour budgets (with estimated used/limit cost when
`cpu_hour_price` is configured). The jobs view is the default; `u` or `Tab` switches to the
[utilization view](#utilization-view) and back.

![agc tui jobs view: a landing in its gating phase, two running checks (one on an overflow pool), two queued jobs, recent history, the selected check's detail, and the capacity footer](assets/agcoord-tui.svg)

Every job says where it may run, from the row's `allowed_runtimes` and
`required_capabilities` [fields](#durable-job-shape): `may run on:` in the persistent selection
detail, and `May run on:` in the modal detail and in `agc show`. The value is one of:

| Job | Line |
| --- | --- |
| allowed overflow, no `--runtime` | `May run on: any runtime that fits` |
| `--no-overflow`, or no overflow opt-in | `May run on: local only` |
| `--runtime local --runtime ssh-builder --runtime gcp-batch` | `May run on: local, ssh-builder, gcp-batch` |
| any of the above with `--require-capability userns` (or `bwrap`) | the same line ending ` · needs: userns` (or `bwrap`) |

The line states the submitter's restriction only; the jobs table carries no marker for it.

A running job that has written [no output for ten minutes](#observation-and-cancellation) shows
its state as `running !` in red, and the selection and modal detail say for how long. Both also
show the [time limit](#maximum-runtime-on-this-machine) of a job on this machine.

The expected key map is:

| Key | Action |
| --- | --- |
| `r` | refresh from the durable snapshot |
| `Enter` | inspect the selected job and exact fields, or the selected runtime in the utilization view |
| `l` | open the selected job's live log |
| `c` | request cancellation; a publishing land explains why it cannot be cancelled |
| `h` | hide or restore terminal history without deleting it or rereading the spool |
| `k` | open the searchable kind picker |
| `p` | open the searchable repository picker |
| `o` | open the searchable pool picker |
| `a` | open the searchable agent picker |
| `u`, `Tab` | switch between the jobs view and the utilization view |
| `?` | show context-sensitive help |
| `q` | quit the view; jobs continue |

Each filter picker starts in a focused search field. Typing narrows the complete snapshot's
choices, `Tab` moves into the scrollable result menu, and `Enter` applies the highlighted
choice. `All repositories`, `All agents`, `All kinds`, or `All pools` clears that filter directly; `Esc` closes the picker
without changing the current filter. Repository choices show their complete readable remote or
local identity rather than the internal hashed lane key.
The broker includes `available_filters` in snapshots with all historically known repositories,
agents, kinds, and pools across the full spool so pickers remain fully populated with choices even while active
filters are narrowing visible table rows. Active filters request server-side filtered snapshots from
the broker, displaying matching runs across the spool beyond the default global recent window.
The agent picker includes stable named identities and the single `unnamed` value. It omits
legacy `pid:<positive integer>` fallback choices from older retained history; those rows remain
visible in the unfiltered snapshot with their separate caller PID diagnostic intact.

Refresh reconciles keyed rows in place, preserving the selected run and both viewport offsets
when that row still exists without first painting a reset-to-top frame. Periodic refreshes wait
the full `refresh_interval` after each completed snapshot (and yield while a log read is in
flight) so slow snapshots never chain back-to-back, while explicit `r`
refreshes and filter selections still queue an immediate update. Pressing `l` opens the selected
job's log. A finished job's log shows its first 1 MiB. A running job's log shows its last
128 KiB and follows new output until the job has finished, also after the job has left the list.
Scroll up to stop following, and press `End` to go on. `agc log <run-id>` prints the whole log.
At 80 columns the compact table is exactly
`STATE · KIND · REPO · RUN · POOL · BRANCH · LABEL · AGE · DUR` and does not require horizontal
navigation, including when a long queue also needs its vertical scrollbar. Adjacent columns
retain a visible gutter; `LABEL` yields the small amount of width needed by that scrollbar
instead of creating a horizontal one. A value wider than its compact cell ends in a visible
ellipsis instead of running into the next column or disappearing at a hard edge. Above 80
columns, `POOL` and `BRANCH` consume additional width up to their useful caps before `LABEL`
expands into the remaining space; all three contract back to compact ellipsis forms when the
terminal narrows. `POOL` shows the overflow pool name for placed work, `local` once a job has
started on this machine, and `—` before placement. `STATE` shows `preparing` for a placed job
whose executor has not yet reported `running`, and the selection detail adds the stage it has
reached after its pool, as [preparing jobs](#preparing-jobs) describes.
`BRANCH` shows the exact captured Git branch rather than relying on the caller-supplied label.
`REPO`
shows the compact repository name derived from the credential-free normalized remote
identity, or from the local Git identity when the checkout has no remote. The
repository-filter header and persistent selection detail retain the complete readable value
so equal basenames remain distinguishable. The hashed `repository_id` remains the internal
lane/filter key and is available with the full repository and worktree identities in the
detail view. `AGE` is time since creation; `DUR` is absent before start, live while running,
and fixed at finish. Full agent, label, checkout, branch, barrier, resources, blockers,
command, exact created/started/finished timestamps, head, receipt, publication, phase, gate
exit, and failure values remain available without abbreviation in persistent selection detail
and the detail view. A land remains one selected row as it moves from gating to publishing,
and `l` reads one combined gate-and-publication transcript rather than separate run logs.

### Utilization view

`u` (or `Tab`) replaces the jobs table with one row per runtime and resource: `local` first,
then each configured overflow pool in placement order. Press it again to return to the jobs
view, which keeps its own selection and scroll position. The view is drawn from the same
snapshot as the jobs view, so both refresh together.

![agc tui utilization view: this machine's jobs, cpu, memory, and tmpfs and an overflow pool's jobs, cpu, and daily budget rows, each with used, capacity, a percentage bar, free units, and waiting claims](assets/agcoord-tui-utilization.svg)

```text
RUNTIME     STATUS         RESOURCE   USED    CAP  %USED       FREE  WAITING
local       OK             cpu           7      8  ████  88%      1        6
local       OK             memory     4.0G  24.0G  █░░░  17%  20.0G    16.0G
gcp-batch   UNAVAILABLE    cpu          16     32  ██░░  50%     16        4
gcp-batch   RESETS 3h12m   cpu-h      41.5  120.0  █░░░  35%   78.5        —
gcp-batch                  reserved   20.0  120.0  █░░░  17%      —        —
gcp-batch                  cost $     1.66   4.80  █░░░  35%   3.14        —
```

| Column | Meaning |
| --- | --- |
| `RUNTIME` | `local` or the pool name |
| `STATUS` | the runtime's state (below); on a budget row, `RESETS` and the time left until the pool's `rollover_utc` |
| `RESOURCE` | a configured capacity, or one of the budget rows `cpu-h`, `reserved`, and `cost $` |
| `USED`, `CAP`, `FREE` | units running jobs hold, the configured capacity, and the difference |
| `%USED` | `USED` as a share of `CAP`, as a bar and a number: green below 70%, yellow from 70%, red from 90%. The bar fills the column beside the number: four cells at 80 columns, up to twenty on a wide terminal |
| `WAITING` | the snapshot's `waiting` claims: units that queued jobs claim and this runtime could hold; `—` when the snapshot does not report them |

Every amount in `USED`, `CAP`, `FREE`, and `WAITING` is right-aligned and takes at most five
cells, the narrowest those columns ever are, so no amount is cut at any terminal width. An
amount too long for five cells drops decimals first and then moves to a larger unit:

- Amounts of a resource bound to the `bytes` unit, or named `memory`, `memory-high`, `swap`,
  `tmpfs`, or `storage` when the machine binds no unit to it, are shown in GiB with a `G`
  suffix up to `9999G`, then in TiB with a `T` suffix (10240 GiB is `10.0T`), and likewise
  in `P`, `E`, `Z`, and `Y`.
- Other counts below 100,000 are shown whole, or rounded when they carry a fraction (12345.6
  is `12346`). From 100,000 they are shortened with `k` (123456 is `123k`, 1234567 is
  `1235k`) and from 10,000,000 with `M`.
- CPU-hours keep one decimal below 1000 and cost keeps two below 100; larger values lose
  decimals and then take `k` or `M` in the same way.
- An amount beyond the largest suffix shows only its magnitude, such as `1e12`.

`Enter` shows exact unit counts.

`STATUS` is the first of these that applies:

| Status | When |
| --- | --- |
| `DRAINING`, `DRAINED`, `RECOVERING` | the coordinator is in that [maintenance](#durable-maintenance-drain) state; every runtime shows it |
| `UNAVAILABLE` | the pool's circuit breaker is open after consecutive pre-start failures |
| `BACKOFF` | the pool is in [capacity backoff](#capacity-backoff) |
| `NO BUDGET` | what is left of the pool's budget day cannot cover the worst-case reservation of a job that claims one CPU (`max_start_wait` plus `max_runtime`), so the pool can place no job that claims `cpu` until jobs return reservations or the day rolls over; a job that claims no `cpu` reserves nothing and can still be placed |
| `OK` | none of the above |

Where the status cell is wide enough (terminals of about 110 columns or more), an unavailable
pool also shows `til` and the UTC time from which the broker lets a probe through,
`probe due` once that time has passed and the pool waits for a job it can take, or `probing`
while a probe is out. It shows no time while jobs still run in the pool, because no probe is
let through until they end. A pool in backoff shows `til` and the time the backoff ends. At 80 columns those times are
in the detail pane instead.

A pool with a `budget` adds budget rows after its resources. `cpu-h` shows the CPU-hours
charged to the budget day, the daily limit, and what is left. `reserved` shows the part of
the charged hours that live jobs' worst-case reservations hold, against the same limit. With
a `cpu_hour_price`, `cost $` shows the estimated cost of the charged hours, of the whole
limit, and of what is left.

The seven-line graph under the table follows the selected **resource** row, for local
resources and overflow pools. It reads history that the broker records continuously, even
without clients. It shows allocated claims as a percentage of capacity at each recorded
instant, not measured CPU or memory consumption. Four 2×4 Unicode Braille rows provide sixteen
vertical levels on a fixed 0–100% `┼`/`│` scale above a `└─┴─` horizontal axis spanning the
last five minutes with non-colliding UTC time ticks. Each cell's two time sub-bins take the
highest **observed** percentage in that sub-bin: adjacent observations connect along the
Braille curve, observed zero draws along the bottom Braille dot row, missing observations
break the curve as blank gaps without interpolating, and values above 100% mark `↑` on the top
row. A short unobserved interval can share a sub-bin with an observation; the graph does not
claim continuous coverage. An absent runtime or resource in a recorded sample makes its
sub-bin unknown. Color reinforces the shape: blue below 70%, yellow from 70%, red from 90%.

The serving broker records at most once per UTC second, retaining fifteen minutes and at most
900 observations in its spool. Records include local and overflow capacities and allocations,
so a capacity change does not reinterpret the past. Existing records survive broker and TUI
restarts. Downtime and recording failures are gaps; neither restarts nor readers backfill them.
An unavailable pool with reported allocations still has valid data. Budget rows ask you to
select a resource because daily budget counters are not allocations.

The TUI never records samples. It requests history only while the utilization view is open,
once immediately on opening and again alongside subsequent refreshes. Reads run independently
of the current table; a slow or failed history read does not delay the jobs view. Switching
views, resizing, or closing the app cannot change broker history. Older brokers without the
history command show history unavailable while current tables and details remain usable.
The upgraded broker initializes an older spool when it starts; reading an older spool alone
returns `not-recorded` and writes nothing.

Outside the TUI, `agc allocation-history [--seconds 1..900]` prints the recorded timestamp,
runtime, resource, and allocation/capacity. Add `--json` for the structured response. The default
window is 300 seconds; the command also works while the broker is stopped and never starts it.
See the [read-only history interface](native_broker.md#reading-recorded-allocations) and the
[allocation history report](allocation_history.md) for the storage, retry policy, verified
binning examples, and limits.

The four-line summary below the graph shows the selected runtime's status, capacities,
allocations, and waiting claims. `Enter` retains its full detail, including its probe or
backoff time, capacities, units in use, waiting claims, `max_claim` and the start-wait and
runtime bounds, capabilities, circuit-breaker state with the last error, the budget as
numbers and percentages with its reset time, and the IDs of the jobs running there. `Enter`
opens the same runtime in full, with exact unit counts and one line per running job (ID,
kind, label, claims, and duration); it follows later snapshots while open. Running jobs are
taken from the snapshot's active rows, so an active job filter narrows that list, while
`USED` and `WAITING` always cover every job.

Refresh updates cells in place and keeps the selected row and the scroll position. If the
set of rows changes, because the broker restarted with different pools or resources, the
table is rebuilt around the same selected row. At 80 columns the table fits without
horizontal scrolling, including beside its vertical scrollbar; a longer runtime or resource
name ends in an ellipsis, and all table columns remain visible. Wider terminals spend the spare width
in a fixed order: `RUNTIME` and then `RESOURCE` grow until they show whole names (by 92
columns), then `USED`, `CAP`, and `FREE` widen together to seven cells so that at least four
blank cells separate neighbouring amounts (by 98 columns), then `STATUS` grows (to its
full width by 110 columns), and last the `%USED` bar lengthens from four cells to twenty (by
126 columns; fourteen at 120), so each cell stands for 5% instead of 25%. The bar is always
as long as its column allows beside the whole percentage, and a resize redraws it at once.
A bar shows at least one filled cell for any use above zero. The job keys (`l`, `c`, `h`, `k`, `p`, `o`, `a`) act only in the jobs view.

## Worker scratch and cleanup

Scratch is an explicit resource entitlement. A run receives an AGCoord-managed temporary path
only after it requests and successfully applies either a complete tmpfs byte/inode/memory policy
or a complete project-quota storage/inode policy. The broker then sets `TMPDIR`, `TMP`, and `TEMP`
to that private path. A job cannot combine the two providers.

If a run declares neither provider, the broker creates no per-run scratch directory and removes
`TMPDIR`, `TMP`, and `TEMP` inherited from the caller. The same no-scratch environment is used when
a best-effort scratch provider cannot be applied. This boundary means the run has no
AGCoord-provided or accounted scratch entitlement; it is not a general filesystem sandbox.
Commands can still name their checkout or other paths directly, and language runtimes may choose
a system fallback such as `/tmp` when all three variables are absent. Jobs that require bounded
temporary storage must declare a provider and use the advertised path.

An applied provider's root exists while the worker process group is live, including both gate and
publication phases of one land. Terminal status is withheld until the group is gone, the leader
is reaped, and owned scratch has been reclaimed. Cleanup restores owner traversal on nested
mode-`000` trees before removal. On restart, the broker preserves a genuinely live recovered
provider root and reclaims only identity-verified terminal or orphan state. Reclamation returns
temporary pages or quota capacity to the kernel and prevents one job inheriting another's files.

## Migrations

AGCoord 0.6.0 retired the Python reference broker and its in-process migrations. The native
broker owns every spool at protocol 5. A client that meets a spool left at protocol 1 through 4
by an earlier release refuses every command before starting or claiming a broker and names
**AGCoord 0.5.2** as the release that migrates it, so an un-migrated spool is never silently
mutated on a hot path. Migrate such a spool by installing 0.5.2, running its `agc migrate` while
the spool is idle, and upgrading; roll a 0.5.2 migration back with 0.5.2 itself. The
[pre-native spool guide](native_migration.md) has the exact steps.
