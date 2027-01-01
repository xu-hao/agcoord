# Native broker architecture and security contract

This document defines the boundary for AGCoord's single-executable Rust broker. It is
normative for the native implementation, Python client compatibility, host packaging, and the
migration of a pre-native protocol-4 spool.

## Scope and one-executable definition

The long-lived scheduler and its pre-exec worker setup run from one root-owned Rust executable.
That executable statically contains its scheduler, SQLite, configuration parser, resource
backends, recovery code, and worker setup. Starting or supervising the broker never imports
Python or loads AGCoord project files.

The one-executable contract does not fold mutable operator data into the binary. These remain
external:

- the state directory, `config.json`, optional `gate.json`, SQLite spool, logs, and recovery manifests;
- the systemd service and AppArmor policy;
- the package manifest, checksums, provenance, and reviewed license inventory;
- the submitted command, its repository, and its own runtime dependencies;
- the Python `agc` CLI, TUI, pytest-xdist plugin, and optional publication adapters.

A `land` worker may execute the Python publication adapter selected by the submitting client.
That adapter is admitted workload, not a broker startup dependency, and runs after the native
worker has left the broker setup profile.

A Python virtual environment, zip application, copied interpreter, or self-extracting Python
bundle is not a compliant broker artifact. A dynamically linked development build is allowed
only when clearly identified as such; a release artifact must pass the documented static-link
audit.

## Process topology

```text
Python clients                 private state directory
agc / TUI / xdist              queue.sqlite3 + logs
       │                                ▲
       │ broker commands                │ sole opener; owns authoritative transitions
       ▼                                │
root-owned Rust broker ─────────────────┘
       │ fork/clone; never execs a setup helper
       ▼
blocked native worker ──attach/verify──> delegated cgroup leaf
       │ private release and setup pipes
       │ user + cgroup + mount namespace; capability drop
       ▼
submitted command (including an optional Python land adapter)
```

The broker owns one state directory by holding an exclusive `flock` on `broker.lock`. It is the
only process allowed to perform scheduler transitions, resource lifecycle operations, worker
release, publication-phase authority, recovery, and terminal receipt updates. It is also the
only process that opens the spool: clients submit, observe, and inspect by running its
commands against the private state directory, never by reading or writing `queue.sqlite3` or
`broker.lock` themselves. There is no network listener.

The exclusion file stays at the same inode. The broker publishes a complete `broker.owner`
record by atomic rename, with a process start token and a `starting` or `serving` phase.
Ordinary commands and inspection refuse startup with `broker-starting`; clients that understand
it explicitly request the starting identity (`inspect --include-starting`) and validate it
before retrying. See the [host startup ownership wait](native_host.md#startup-ownership-wait).

Native startup and maintenance lock acquisition retry `LOCK_EX` for at most 250 milliseconds so
a short ownership probe cannot make the selected broker abandon startup. A lock held through that
bounded interval is still a live-owner conflict and returns `broker-already-owned`; the retry
never permits two owners or weakens the exclusive lock. Ownership probes use a non-blocking
shared `flock` (`LOCK_SH | LOCK_NB`) so concurrent read-only commands never block or masquerade
as exclusive owners to one another, and retry the bounded 250-millisecond handoff window between
an exclusive lock transition and atomic `broker.owner` publication before failing closed with
`broker-owner-metadata-invalid`.

### Why the durable spool remains the client protocol, and the optional owner socket

Restricted agent sessions may refuse local socket creation, while SQLite transactions in a
user-owned directory already support concurrent terminals, crash-safe submission, and offline
inspection. Protocol 5 therefore remains the durable filesystem protocol, while a live broker also
binds an owner-only `AF_UNIX` `SOCK_SEQPACKET` listener at `broker.sock` (mode `0600`) inside the
private `0700` state directory:

- Every socket request carries a 4-byte big-endian length prefix and JSON envelope with `"wire": 1`,
  `"command"`, and `"arguments"` whose `--state-dir` must match the listening broker's directory.
- The broker verifies `SO_PEERCRED` owner UID match (`broker-socket-unauthorized` otherwise),
  replaces stale socket inodes while refusing non-socket obstructions (`broker-socket-failed`),
  dispatches the same command handlers as CLI invocations, and wakes the
  scheduler loop immediately from `poll` on incoming connections.
- When `broker.sock` is present in the state directory, Python clients try the socket first
  (keeping `identity --json` keys unchanged for `0.9.x` worker-environment compatibility) and fall
  back to subprocess invocation when the socket is absent, unreachable, or reports
  `broker-wire-unsupported`. `snapshot` is the exception described below. The database file and state directory are mode `0600` and `0700`
  respectively and must be owned by the broker account.
- A queue-cancelling drain uses a native subprocess without a client-imposed time or receipt-size
  limit. `drain --cancel-queued` requests on the framed socket receive
  `broker-drain-subprocess-required` before the spool changes.
- A `snapshot` (`agc list`, `agc tui`) returns one row for every queued and running job, so its
  size grows with the queue past what one socket frame holds. Python clients therefore always read
  it through a native subprocess with no receipt-size limit. Every queued row is returned with every
  field, none is omitted, and the broker's single serving thread does not stop to build the answer.

The state directory is not a boundary between mutually hostile processes with the same UID.
Any same-UID process that can write the spool is inside the coordinator trust domain. The native
boundary protects kernel resource controls, publication ordering, unrelated processes, and the
host from admitted commands; it does not claim to make a user-writable SQLite file tamper-proof.
A future multi-user service would require a different authenticated IPC and service identity.

### Reading recorded allocations

```text
agcoord-broker allocation-history --state-dir PATH [--seconds N]
```

`N` is 1–900 seconds, default 300. The Python equivalent is
`CoordinatorClient.allocation_history(seconds=300)` and the user command is
`agc allocation-history --json`. These readers open SQLite read-only, without migrations,
recording, pruning, or starting a broker. The native command uses the subprocess transport,
so a large history cannot block the scheduler's socket thread. The existing `snapshot`
response remains unchanged.

The response contains exactly these fields:

```json
{
  "captured_at": "2026-12-31T12:00:00Z",
  "window_seconds": 300,
  "interval_seconds": 1,
  "retention_seconds": 900,
  "state": "recorded",
  "incident": null,
  "samples": [
    {
      "captured_at": "2026-12-31T11:59:59Z",
      "runtimes": {
        "local": {"capacities": {"cpu": 8}, "allocations": {"cpu": 4}},
        "cloud": {"capacities": {"cpu": 32}, "allocations": {"cpu": 0}}
      }
    }
  ]
}
```

`captured_at` at the top is the broker executable's UTC read time; each sample has its own
UTC recording time. `runtimes` maps names to their capacity and allocation dictionaries,
with identical resource keys and nonnegative integer values. Samples are in timestamp order
and limited to 900. `state` is `not-recorded` with an empty `samples` array when an older
protocol-5 spool has no history table; this read does not create one. A nonexistent spool is
`broker-state-missing`. A pre-feature executable refuses the unknown command normally.

The serving owner initializes the optional `allocation_history` table and records independently
of clients. Its retention and failure handling are described in the
[allocation history report](allocation_history.md). `incident`, when non-null, is a broker-written
object with `state` (`retrying` or `parked`), `message`, `failed_at`, and `retry_at` (integer Unix
seconds). A successful recording clears the incident. If the spool cannot store that incident,
the broker also reports it on standard error; scheduling continues.

### Blocking wait for a run

A client waiting for one run uses neither the socket nor a polling loop of short commands. It
starts one process:

```text
agcoord-broker wait --state-dir PATH --run-id ID --status STATUS --attempts N [--log-offset BYTES]
```

`STATUS` and `N` are the `status` and `attempts` of the run's last `status` object the client
saw. A client streaming the run's output passes `BYTES`, how much of the run's log it has read,
and the wait then also ends once the log is larger, so the client waits for new output instead of
polling for it. The command opens the spool once and repeatedly reads only that run's status, attempt
count, and queue position, in one statement that counts no further than position 65, probes
the owner lock, and, given `BYTES`, reads the size of the run's log: every quarter of a second
while the run is running or among the first eight
queued, and for a run further back every quarter of a second times its position divided by
eight, at most every two seconds. Readers are not free: each holds a SQLite connection whose
file locks every other reader's lock call scans, so reading the many runs far back less often
keeps the waiters' total cost close to proportional to their number. It prints the run's
ordinary `status` object and exits 0 as soon as the status or attempt count differs, as soon as
the log is larger than `BYTES` when given, or when no broker owns the
spool, so its caller can reconnect; an unknown run is `broker-run-unknown`, and a missing or
malformed argument is `broker-wait-invalid`, never the generic `broker-command-invalid`. The log
size is compared from the second read on, so a wait that ends for new output has lasted at least
one read interval, and a client following a run that prints continuously starts at most one wait
per interval rather than one per line. The printed object says which ended the wait: one whose
status and attempt count are those the caller passed, and whose `log_bytes` is not larger than
`BYTES`, means no broker owns the spool. It holds no read
transaction between reads, so it never delays a checkpoint. The caller keeps the command's
standard input open for as long as it wants the wait: when that input reaches end of file,
because the caller exited or closed it, the command exits with `broker-wait-abandoned`, so a
killed client never leaves a waiter behind. A wait costs one process for as long as the run
does not change and, given `BYTES`, prints nothing, however long that is, and its reads are
indexed lookups and one file size. Because it blocks, `wait` is a
command-line command only and is never dispatched over the socket, where it would stall the
broker's single serving thread.

The Python client and the broker ship at the same version and the client accepts only a broker
on its own release line, as [executable discovery](#executable-discovery) requires. A broker of
that line released before `wait` existed refuses it as `broker-command-invalid`; a client that
receives that refusal, and only that one, stops asking that broker and polls `status` instead,
with the back-off the [coordinator guide](coordinator.md#observation-and-cancellation)
describes. Any other refusal of `wait` is reported, not read as an older broker.

### Reading a run's log

```text
agcoord-broker log --state-dir PATH --run-id ID --offset BYTES --limit BYTES
```

returns one page of the run's combined log: at most `--limit` bytes, from 1 to 65536, starting
at byte `--offset`, which must not be past the log's end (`broker-log-range-invalid`):

```json
{
  "run_id": "check-0123456789ab",
  "offset": 0,
  "next_offset": 12,
  "data": "aGVsbG8gd29ybGQK",
  "text": "hello world\n",
  "eof": true
}
```

`data` holds the page's exact bytes in standard padded base64, `next_offset` is `offset` plus
their number and is where the next page starts, and `eof` says that the page reached the end of
the log as it stood. A page ends where its byte count does, which can be inside a multi-byte
UTF-8 character, and a job may print bytes that are not UTF-8 at all. `text` is the page decoded
on its own, with U+FFFD for each invalid or incomplete sequence, so it is right only for a
reader of that one page. A reader that joins pages decodes their `data` as one stream: it keeps
the bytes of a character that a page ends inside and decodes them with the page that completes
it. It decodes what is still incomplete, as U+FFFD, only when it stops reading at the log's end;
a reader following a running job stops only once the job has ended and its log can grow no
further. Offsets therefore count the bytes a reader has received, not the characters it printed.

## Trust model

The implementation trusts:

- the kernel primitives it verifies, the root-owned native executable, and the loaded policy;
- systemd above the delegated cgroup boundary;
- the broker account as owner of its configuration and spool;
- the exact publication adapter and request admitted by a `land` row.

It treats these inputs as malformed or hostile until validated:

- every client-authored database field and JSON value;
- repository paths, Git output, commands, environment entries, and labels;
- PIDs, process start tokens, inherited descriptors, recovery manifests, and stale cgroup leaves;
- controller files, mount topology, quota records, stored receipts, and previous broker state;
- direct binary invocation and any attempt to enter internal worker setup independently.

The protected assets are an exact landing verdict, durable history, resource-enforcement truth,
unrelated processes and cgroups, host filesystems, and credentials omitted from public rows.

### Required threat responses

| Threat | Required response |
| --- | --- |
| A second Python or Rust owner | Exclusive lock acquisition fails before any worker or schema mutation. |
| Unsupported or partial schema | Refuse startup with a stable protocol error; never repair implicitly. |
| Malformed submitted or stored data | Refuse or interrupt only the owning row; never pass unchecked data to a syscall. |
| PID reuse or forged worker identity | Match PID, start token, process group, and private inherited channel. |
| Direct internal-worker invocation | No public worker subcommand; setup requires broker-created inherited descriptors and token. |
| Command execs the broker binary | From admitted work it enters the restricted client profile and cannot regain the setup domain. The public setup binary exposes no arbitrary worker mode. |
| Broker crash before worker release | Pipe EOF keeps the blocked launcher from executing user code. |
| Broker crash after release | A replacement adopts only identity-verified live state and never executes the command again. |
| Changed head or target during landing | Refuse publication and discard the prior verdict. |
| Missing or unverifiable enforcement | A required binding fails before release; best-effort records an unapplied event. |
| Cancellation during publication | Once the authoritative ref mutation begins, retain ownership until its result is durable. |
| Spool modified by the broker UID | Revalidate every row and fail closed; do not claim same-UID tamper resistance. |

## Durable protocol 5

Protocol 5 is the first native-owner protocol. Its compatibility boundary consists of the
SQLite schema, canonical JSON shapes, owner-lock metadata, log paging rules, process identity
format, and stable refusal codes. JSON is UTF-8, uses object keys exactly as documented by the
coordinator contract, and stores integers within signed 64-bit range. Commands and environment
values contain no NUL bytes.

Protocol 5 retains the protocol-4 `runs` and `child_cpu_leases` tables so current history can be
migrated without reinterpretation. It adds these `coordinator_meta` values:

```json
{
  "protocol": "5",
  "owner_implementation": "rust-native",
  "schema_fingerprint": "agcoord-spool-v5"
}
```

Native `status` can inspect a queued land offline before the first upgraded broker starts.
On a protocol-5 spool written by 0.17.1 it reports `not_batched` as `null` without installing
the diagnostic schema. At startup the upgraded broker records the `gate_path` key in
`coordinator_meta` (even for the default path) in the transaction that installs
`land_batch_wait`, `land_gate_paths` and the cleanup trigger. That key marks the schema
revision within protocol 5. Once recorded, a missing table or trigger is a schema error.

While maintenance is active, either protocol also carries the complete conditional key set
`maintenance_state`, `maintenance_id`, `maintenance_reason`, and `maintenance_started_at`.
The state is `draining` or `drained`, the ID is `drain-` plus 12 lowercase hexadecimal
characters, and three named SQLite triggers guard run insertion and drained-owner activity.
Missing keys or triggers invalidate the marker. Successful `resume` removes the complete set
and its triggers atomically; absence of those keys means the coordinator is open.

The owner lock is newline-delimited UTF-8 with unique keys. The broker rejects missing,
duplicate, unknown-version, invalid-JSON, or oversized metadata while the lock is held, and
reports the validated record to clients as `broker-owner-metadata-invalid` otherwise. A
canonical native owner record is:

```text
pid=12345
protocol=5
implementation=rust-native
version=0.7.1
build=sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
capacities={"cpu":8,"jobs":2}
resource_bindings={}
resource_capabilities={}
started_at=2026-08-31T17:00:00+00:00
```

The build digest may be `development` only for an explicitly selected development binary. A
release client refuses that value when its configured policy requires a release artifact.

### Executable discovery

Every Python client selects one absolute executable from the state directory's `config.json`.
The default is the host-package path `/usr/libexec/agcoord/agcoord-broker`; clients never search
`PATH`, copy an interpreter, import a checkout as the broker, or fall back to the Python owner.
When selecting the command, the client rejects symlinks, non-executable or group/world writable
files, unsupported hosts and targets, and incompatible identity JSON. A release binary must be
root-owned, identify the `x86_64-unknown-linux-musl` target, and report a SHA-256 build identity;
host artifact auditing establishes that it is static. A release binary owned by the current
user is accepted instead when the file's SHA-256, computed before the file is executed, equals
the digest pinned in the client's `native_host_pin.json`; a client whose pin does not name its
own version refuses such a file as `native-broker-unpinned-client`, and a digest that differs
is `native-broker-pin-mismatch`. A deliberately selected development binary may be owned by
the current user and report `development` only when `allow_development` is true.

```json
{
  "native_broker": {
    "path": "/absolute/path/to/target/debug/agcoord-broker",
    "allow_development": true,
    "managed_service": false
  }
}
```

The selected executable and a live owner must have the same supported version and build
identity. A missing, stale, malformed, or incompatible executable produces an actionable
refusal without accepting work or replacing the live owner.

One managed host upgrade is the single exception, and it is narrower than it sounds. The
upgrade's drain must command the broker that is still installed, which is on the outgoing
release line until activation replaces it, so that selection admits any stable version on the
same durable protocol. Every other selection boundary is unchanged: the file must still be a
non-symlink, non-group-writable, correctly owned regular executable reporting the exact
protocol, implementation, and supported target. Ordinary client commands keep the strict
release-line policy. Across release lines that drain is complete before the upgrade starts,
because it ran with the outgoing line's client before the client changed; the upgrade reads it
and continues from it under the same drain ID
([Upgrading across release lines](native_host.md#upgrading-across-release-lines)).

Managed admitted workers retain a deliberately narrow callback surface for their own run:
admission verification, land phase/result reporting, own-run status, authenticated child
CPU leases, and an overflow executor's
[stage reports](coordinator.md#start-wait-and-runtime). A user namespace cannot represent the installed file's host-root owner, so Linux
reports that owner as the overflow UID inside the worker. The callback selector never treats an
overflow UID as ownership evidence by itself. It accepts only the fixed host-package path in
managed release mode, with exact one-entry UID and GID identity maps, denied `setgroups`, the
configured overflow UID, and an exact `host-client-preflight` receipt from the stacked enforced
`agcoord-admitted`/`agcoord-broker-client` profiles. It then applies the normal executable mode,
identity, target, build, and live-owner checks.

This is an operation-specific callback path, not general client re-entry. The Python land worker
and pytest-xdist adapter call it explicitly; `agc show` selects it only when asked for the exact
`AGCOORD_RUN_ID` in the matching `AGCOORD_STATE_DIR`. Ordinary snapshot, submission,
cancellation, history, migration, and unrelated-run status paths continue to use normal
root-owner selection. An absent or forged admission environment, arbitrary overflow-owned path,
inexact namespace map, or failed confinement attestation is refused before a callback command
runs.

Publication workers retain the submitting Python entry-point exactly, including a virtual
environment's `bin/python` symlink. Resolving that entry-point to the base interpreter would drop
the virtual environment's installed client and could run a stale AGCoord version at the admitted
callback boundary.

### Implemented scheduler and state boundary

The native executable implements the protocol-5 owner lock, SQLite spool initialization,
submission validation, first-fit admission in submission order, operator promotion of queued rows, maximum runtimes, preemption of
checks, repository barriers, generic capacity accounting, cancellation, land-phase authority,
land gate-reuse
authority, history reads,
worker observation, child leases, durable drain/status/resume, spool inspection, and
protocol-4-to-5 migration and rollback. `inspect` answers what a client used to read out of
the spool itself — the generation, the live owner's identity and capacities, and any durable
drain — and unlike `snapshot` it succeeds when nothing owns the state directory, because "no
owner" is one of the answers a client asks for. The Python client, TUI, and pytest-xdist adapter use these native commands while
retaining their public JSON and environment contracts; migration and rollback are broker-internal
and are no longer exposed as client commands.

Where a row may run is kept the same way, in the coordinator-private `run_placement_scopes`
table: the transaction that accepts a row records the runtimes it may use and the capabilities
it requires, `snapshot` and `status` report that record as the row's
[`allowed_runtimes` and `required_capabilities`](coordinator.md#durable-job-shape), and land
batch claiming (`claim-batch`) and gate reuse (`reuse-gate` and `batch-reuse-gate`) consult it
once a started or completed row has dropped `environment_json`. A row
without a record is a damaged spool (`broker-state-invalid`), never an unrestricted row: a
starting owner records the rows an earlier release accepted before it serves, and clearing
terminal history removes their records.

[Preemption](coordinator.md#first-fit-admission-and-preemption) keeps its
state in the coordinator-private `run_preemptions` table, so the `runs` columns keep their
protocol-5 shape: a row's attempt count and last preemptor, when a requeued row last entered
the queue, a requested stop that has not completed, and the submitted environment of a running
check that may still be preempted. The stop request commits in one transaction for every
victim, and each victim's requeue, or its terminal transition when it is not requeued, commits
in the transaction that would otherwise make it terminal. That transition drops the kept
environment and any stop in flight, a row that was never preempted leaves no record once it
ends, and a starting broker drops a kept environment or stop it finds for a row that is not
running.

`serve` validates the complete schema and every stored run before changing activity metadata,
puts new and migrated databases in WAL mode, and uses `database_timeout` and
`land_gate_reuse_max_age` from the state directory's strict `config.json`. Busy or locked pump
transactions are retried. Startup repeats its whole spool setup (schema, WAL mode, recovery, and
reconciliation) while the spool is busy, including on the waits SQLite answers at once rather than
under the busy timeout, and refuses with `broker-database-busy` only once `database_timeout` has
passed. Every additive protocol-5 table, index, column, or backfill migration follows a two-phase
WAL rule: steady-state openers return lock-free only when the complete target schema already
matches, and otherwise acquire `BEGIN IMMEDIATE` (or a savepoint inside an existing write
transaction), re-check and validate on that single locked snapshot, and commit the migration
atomically. Other structural errors stop the owner with a stable JSON refusal; one executable that
cannot be spawned fails only its owning row.

Admission commits before worker creation and worker identity commits separately. A replacement
therefore classifies a committed admission with no live worker as `interrupted`, adopts an exact
live PID/start-token identity without running the command twice, and preserves an already
terminal commit. Debug builds expose bounded crash-injection points for these commits and their
cleanup; release builds reject the injection option.

On `SIGINT` or `SIGTERM`, the owner stops admitting work, leaves queued rows durable for the next
owner, requests cancellation of active checks, full gates, and pre-publication lands, and drains
them. A running legacy merge or a land whose `publishing` transition committed remains
authoritative and is drained to a durable result. The identity-verified land-phase transaction
and cancellation transaction both take the same immediate SQLite write lock, so exactly one
wins their race.

The maintenance `drain` operation is distinct from a process signal. It atomically installs the
durable marker and submission trigger, then lets every accepted row follow its ordinary state
machine without requesting cancellation. When the last live row becomes terminal, the owner
commits `drained` and exits even in managed-service mode. If it crashes first, a replacement may
start only while the marker is `draining` and live rows remain; it adopts or safely interrupts
those rows and completes the handoff. A `drained` marker prevents activity writes and ordinary
autostart until exact-ID `resume` holds the owner lock and removes every guard.

Guarded managed-host recovery may temporarily suspend a stranded normal drain's accepted-job
admission to verify a pinned replacement, without relaxing its submission guards. It retains
the original drain ID, state, reason, and start time in its durable recovery audit.
Successful host proof restores that drain atomically instead of opening submissions: accepted
queued rows finish normally and the owner yields when the drain completes. Only explicit
`resume` with the exact original drain ID after maintenance reopens submissions. Completion retries preserve
the same restoration result and never reset proof attempts or perform an implicit resume.
Malformed maintenance metadata and live or ambiguous worker identities refuse repair. The
[host recovery contract](native_host.md#guarded-recovery-when-the-outgoing-broker-cannot-drain)
defines the verification-only admission, bounded failure, and parking rules.

### Implemented worker boundary

The native owner now forks its launcher path directly without an internal command-line mode.
Two `O_CLOEXEC` pipes and a kernel-random 256-bit token bind the launcher hello, its PID and
process-group identity, the setup result, and two distinct releases. The broker commits the
PID/start token and clears the durable environment before the first release. EOF, a short or
substituted channel, a stale token, launcher death, or broker death before final release exits
the child with status 125 and cannot execute the submitted command.

Between the releases, the child resets inherited broker signal handlers and completes namespace
and scratch setup. When it inherited the managed `agcoord-broker` AppArmor domain, it makes the
one-way transition into `agcoord-admitted` and verifies that domain before clearing effective,
permitted, inheritable, and ambient capabilities, setting `no_new_privs`, and verifying those
values from `/proc/self/status`. The `agcoord-admitted` anchor's exec rule then confines the
submitted command: its `execve` transitions, at exec, to the stack `agcoord-admitted//&agcoord-job`
(`agcoord-job` is the restriction that denies namespace creation and capabilities). Stacking onto
the retained anchor is always allowed under `no_new_privs`, and the exec fails closed if
`agcoord-job` is not loaded. It closes every inherited descriptor except standard I/O and the
two private channels, reports the token-bound setup result, waits for final release, closes those
channels, verifies the final descriptor set, and calls `execve`. Under an applied tmpfs policy it
instead forks once more, supervises the command from those namespaces while sampling the mount for
the receipt, and when the command ends exits with that command's status or re-raises its
termination signal; having dropped every capability, it never unmounts the scratch, whose private
mount namespace ends with the worker tree. Submitted `_AGCOORD_*` variables
are removed; the broker supplies only the public admission context itself. A land request's
reserved facts — the target-sync opt-out and the commits avoided for that landing — are
translated into the land worker's `--no-target-sync` and `--avoid` arguments before that removal,
and an invalid setting is refused at submission. A
[declared gate environment](coordinator.md#declared-gate-environment) arrives the same way, as
a sorted JSON list of names in `_AGCOORD_GATE_ENVIRONMENT`. For a gate on this machine the
broker starts a `full` worker with only those submitted variables plus its own, and gives a
`land` worker the gate's environment, without scratch variables, as a JSON object in
`AGCOORD_LAND_GATE_ENVIRONMENT`, which that worker removes from its own environment before it
runs anything. A placed run's executor keeps the whole submitted environment and receives the
declared names in `AGCOORD_OVERFLOW_GATE_ENVIRONMENT`. When a `full` or `land` worker starts,
the broker records a SHA-256 digest of the variables its gate may receive in
`gate_environment_digests`; batch claims and gate reuse compare that digest. A submission's local-only variables, carried in
`_AGCOORD_LOCAL_ENVIRONMENT` as a JSON object of ordinary names (none in AGCoord's own
`AGCOORD_` or `_AGCOORD_` namespaces) to strings, are added to a run admitted on this machine
wherever the submitter left the name unset, and never to a placed run's executor; an invalid
object is refused at submission. Debug builds can
inject bounded launcher, token, channel, privilege, descriptor, setup, and release failures;
release builds do not accept those controls.

Cancellation targets the verified process group and keeps the row and allocation live until
every descendant is gone, escalating from `SIGTERM` to `SIGKILL`. Recovery adopts only a live
leader whose PID, start token, and process group all match. A conflicting live PID is classified
as lost without receiving any signal; a vanished verified leader may leave its original group
to be drained. For cgroup-backed runs, cancellation instead uses the identity-verified owned leaf
and `cgroup.kill`, waits for that leaf to become empty, retains its final measurements, and then
removes only the recorded leaf, after its empty descendant cgroups, and then the owner metadata once no run manifest remains. A failed removal is retried and reported as described in [the delegated cgroup lifecycle](coordinator.md#delegated-cgroup-v2-lifecycle).

The native `cgroup-v2` backend now implements the delegated-root probe, collision-safe owner and
run leaves, controller enablement and readback, attachment, namespace rooting, recovery,
cancellation, and cleanup. It enforces CPU, process, memory, memory-pressure, swap, tmpfs,
bandwidth, IOPS, and I/O-weight bindings, and retains conservative peaks and deduplicated events
in the same receipt shape as the Python owner. Required setup failures stop before user code;
after capability and descriptor cleanup still verifies, a best-effort tmpfs mount failure can
receive an explicit second release only with `TMPDIR`, `TMP`, and `TEMP` removed. It never gains
an unbounded disk fallback.

The native `project-quota` backend implements the same independent persistent-scratch contract as
the Python owner. It resolves a directly identifiable local ext4 or XFS mount, allocates a
collision-safe high-range project ID under a mount-global lock, applies and reads back byte and
inode limits, and records the exact mount, tree, and project identity for recovery. Required
failures stop before user code. When a best-effort backend is unavailable before allocation, the
command continues without AGCoord-managed scratch. After allocation, a failure to prove
capability cleanup and `no_new_privs` always stops the worker. Completion, cancellation, and
replacement-broker recovery retain terminal usage before clearing limits and removing only the
identity-verified owned tree. Unsupported or changed topology and durable state are refused
without enabling filesystem features, editing system project databases, or mutating an
unverified tree.

### Client-authored operations

Clients author these through the broker's commands, which commit one short SQLite transaction
each rather than mutating live processes:

- submission inserts one complete `runs` row in `queued` state with an immutable command,
  environment, logical worktree identity, resource request and contract;
  for `full`/`land`, the forked launcher prepares the coordinator-owned gate tree and the
  broker commits its executed `checkout` before final release;
- cancellation sets the durable cancellation request, except that a queued row may be made
  terminal atomically; cancelling a check that a preemption is stopping also clears that stop
  in the same transaction, so the check ends cancelled instead of requeued;
- child lease acquisition inserts a waiting lease tied to the admitted run, PID and start token;
- lease release or cancellation updates only the authenticated lease request;
- an admitted land adapter reports phase and result only when run ID, kind, current durable
  checkout head, worker PID and start token all match. During `preflight` only, that authenticated
  adapter may atomically replace the durable head after a lease-protected target merge; later
  phases cannot change it;
- an admitted land leader claiming or updating follower rows in a land batch (`claim-batch`,
  `record-batch-step`, `batch-status`, `batch-phase`, `batch-reuse-gate`, `batch-finish`)
  authenticates with its admitted run ID, worker PID and start token, persists active membership in
  `land_batch_members` plus durable batch and slice/bisect history in `land_batches`,
  `land_batch_entries`, and `land_batch_steps`, and reconciles any un-finalized followers and open
  steps on leader exit. `batch-status` lists in `screened_outcomes` which results of the leader's
  screening this broker can record, and the leader reports no other. A `claim-batch` with an
  unknown one is refused whole (`broker-command-invalid`), before it records or claims anything.

Every mutation is committed before success is returned. The broker independently validates the
complete row before acting. Client code never performs admission, attaches resources, releases
a worker, marks publication authoritative, or writes an applied enforcement receipt.

The canonical queued submission fields remain the protocol-4 columns. This logical fixture
omits broker-owned null fields but fixes the submitted values:

```json
{
  "run_id": "check-0123456789ab",
  "status": "queued",
  "kind": "check",
  "phase": "queued",
  "label": "focused tests",
  "agent": "unnamed",
  "repository_id": "sha256:repository",
  "repository": "github.com/example/project",
  "worktree_id": "sha256:worktree",
  "checkout": "/absolute/ticket-worktree",
  "branch": "issue-123-example",
  "head_sha": null,
  "barrier": 0,
  "resources_json": "{\"cpu\":1,\"jobs\":1}",
  "command_json": "[\"python\",\"-m\",\"pytest\",\"-q\"]"
}
```

Public snapshot, status, log, lease and migration results retain their current strict JSON
shapes unless a later protocol explicitly versions them. Unknown fields may be added only where
the current validator permits them; otherwise a protocol increment is required.

### Broker-authored transitions

The broker owns these state-machine edges:

```text
queued ──admit──> running ──worker result──> passed | failed
   │                 │
   └─cancel────────> cancelled
                     ├─cancel─────────────> cancelled
                     └─lost identity──────> interrupted

land phases: queued -> preflight -> gating -> publishing -> complete
```

It writes `started_at`, `finished_at`, worker identity, resource private state, applied and peak
receipts, failure reason, exit status, authoritative gate status, and publication phases. Each
transition and its durable evidence commit atomically. The pump retries only SQLite busy or
locked results; semantic and structural failures are terminal or broker-fatal according to the
coordinator contract.

The broker writes the coordinator lines that explain an end or a return to the queue (an
overflow pool's return or exhaustion, a preemption notice or incident) into the run's log, and
makes a batch member it ends a copy of its leader's log, inside the transaction that records the
change and before it commits. A reader that sees the new status and reads the log to its end
therefore reads them, and `log_bytes` in that status covers them. A pass that reaches the same
transition again, after its commit failed or when a replacement owner completes a preemption
requeue, appends its lines only when the log does not already end with exactly those lines.

The row is authoritative; the log describes what the broker decided. When the owner is lost
between writing the lines and committing, the lines stay in the log although their transition
never committed, and a replacement owner decides the row again from what is durable, possibly
differently: an overflow check whose executor exit status was lost ends `interrupted` with
`worker-result-lost` while its log says it was requeued. A log write or copy that fails does not
hold up the transition: the broker commits it without the lines and reports each failure on
standard error as an `AGCoord: incident:` line that names the run and the log's path.

### Stable refusal envelope

Stored resource events keep the existing backend, resource, stage, status and code fields.
Native-only startup and protocol refusals use a stable kebab-case code plus a human message:

```json
{
  "code": "broker-protocol-mismatch",
  "message": "native broker needs spool protocol 5"
}
```

Messages may include an operator-selected path but never credentials, raw kernel exceptions,
environment values, or publication secrets. Clients branch only on codes and protocol numbers.

The scheduler/state implementation freezes these refusal families:

| Family | Stable codes |
| --- | --- |
| Command and configuration | `broker-command-invalid`, `broker-config-invalid`, `broker-wait-invalid`, `broker-wait-abandoned` |
| State and ownership | `broker-state-invalid`, `broker-state-missing`, `broker-already-owned`, `broker-not-running`, `broker-starting`, `broker-owner-lock-unavailable`, `broker-owner-metadata-invalid` |
| Protocol and storage | `broker-protocol-mismatch`, `broker-protocol-unsupported`, `broker-schema-invalid`, `broker-row-invalid`, `broker-wal-unavailable`, `broker-database-busy`, `broker-database-error` |
| Submission and admission | `broker-submission-invalid`, `broker-run-exists`, `broker-run-unknown`, `broker-run-terminal`, `broker-resource-unavailable`, `broker-active-state-invalid` |
| Gate and land authority | `broker-gate-required`, `broker-gate-mismatch`, `stale-gate-verdict`, `broker-land-phase-invalid`, `broker-land-identity-mismatch`, `broker-land-cancelled`, `broker-publication-authoritative` |
| Maintenance | `broker-draining`, `broker-drained`, `broker-not-draining`, `broker-maintenance-invalid`, `broker-drain-id-invalid`, `broker-drain-reason-invalid`, `broker-drain-id-mismatch`, `broker-drain-live-work`, `broker-resume-owner-live` |
| Migration | `broker-migration-live-runs`, `broker-migration-row-invalid`, `broker-migration-state-changed`, `broker-migration-backup-failed`, `broker-migration-backup-invalid` |
| Worker ownership | `broker-worker-start-failed`, `broker-worker-handshake-failed`, `broker-worker-identity-invalid`, `broker-worker-identity-mismatch`, `broker-worker-observation-failed`, `broker-worker-signal-failed`, `worker-privilege-drop-failed`, `worker-privilege-drop-unverified`, `worker-profile-transition-failed`, `worker-profile-transition-unverified`, `worker-descriptor-leak` |

Later resource backends may add backend-specific refusal or receipt-event codes without changing
the meaning of these codes.

## Native worker contract

The serving process forks or clones its worker path inside the same executable. There is no
command-line worker mode. Before the fork, the broker creates release and setup channels with
close-on-exec defaults plus a random 256-bit run token. The child proves the inherited channel
and token, blocks, and exits with status 125 if the broker closes the channel before release.

The broker then:

1. durably prepares every backend;
2. records the child PID, process start token and process group;
3. attaches the complete process tree to the prepared cgroup leaf;
4. verifies membership and every requested control value;
5. commits the attached state; and
6. releases setup exactly once.

The child creates private user, cgroup and mount namespaces, maps only its broker UID and GID,
roots the visible cgroup hierarchy at its leaf, provisions optional tmpfs, enters and verifies
the admitted AppArmor domain when managed policy is active, drops effective, permitted,
inheritable and ambient capabilities, sets `no_new_privs`, reports verified setup, and waits for
the final release. It then `execve`s the submitted command.

Before building the immutable `execve` environment, the owner removes caller-supplied `TMPDIR`,
`TMP`, and `TEMP`. It adds them back only for a successfully prepared tmpfs or project-quota
provider. A job with no scratch declaration therefore receives no native-broker scratch path;
this resource boundary does not prevent the command from explicitly naming paths outside it.

The setup-only `agcoord-broker` AppArmor profile attaches to the immutable root-owned executable,
not to a user-editable service directive. Its public command parser exposes no worker mode or
arbitrary setup-domain exec path. The authenticated worker makes a one-way transition into
`agcoord-admitted` and sets `no_new_privs`; `agcoord-admitted` is therefore the kernel's recorded
anchor, which every later transition retains. The anchor's `/** px -> agcoord-admitted//&agcoord-job`
exec rule confines submitted code at `execve`: the command runs as `agcoord-admitted//&agcoord-job`.
Stacking onto the retained anchor is always allowed under `no_new_privs` (it only removes
permission), and the exec fails closed if `agcoord-job` is not loaded; the anchor alone permits
user-namespace creation, but submitted code always runs with `agcoord-job` stacked, which denies
it. When admitted work invokes the broker, AppArmor substitutes `agcoord-broker-client` for
`agcoord-job` on the anchor; adding confinement is compatible with `no_new_privs` and cannot regain
setup permission. The one deliberate widening is the fixed system Bubblewrap
executable `/usr/bin/bwrap`, which transitions to `agcoord-admitted//&agcoord-bwrap` and may build
an unprivileged sandbox; everything it launches runs as
`agcoord-admitted//&agcoord-bwrap-child//&agcoord-job` (AppArmor's sorted rendering of the stack),
which is capability- and user-namespace-denied and sticky across further execs, so no other
submitted code gains namespace permission. The `agcoord-bwrap` profile permits executable file
mappings only under `/usr`, `/lib`, `/lib32`, and `/lib64`. Blocking mappings from job-controlled
paths requires that admitted jobs have no write access anywhere in those trees, including
`/usr/local`. A system library inside an allowed tree can still be mapped if named in `LD_PRELOAD`
or `LD_AUDIT`. A stacked label grants only what every profile in it grants, so withholding `m` in
`agcoord-bwrap` denies executable mappings outside the allowlist for the whole
`agcoord-admitted//&agcoord-bwrap` label. The transition preserves the job
environment, including `TMPDIR` when the broker provisions managed scratch. Bubblewrap can change the environment it passes to the sandbox. Native `/usr/bin/bwrap` is an
optional host package and the native `agcoord-bwrap` domains are inert without it. For
`--local-image` jobs, nine base domains (`agcoord-broker`, `agcoord-admitted`, `agcoord-job`,
`agcoord-bwrap`, `agcoord-bwrap-child`, `agcoord-broker-client`, `agcoord-gate-git`,
`agcoord-image`, and `agcoord-image-job`) use explicit enforce mode by default, denying nested
Bubblewrap and raw `userns` inside ordinary `--local-image` runs while allowing writable
memory-accounted `overlayfs`. When the operator explicitly opts in via
`agc host install --enable-local-image-bwrap` or `agc host upgrade --enable-local-image-bwrap`, two
additional enforce domains (`agcoord-image-bwrap` and `agcoord-image-bwrap-job`, eleven total) are
loaded alongside `/usr/libexec/agcoord/agcoord-image-bwrap` and AGCoord's static
`/usr/libexec/agcoord/nested-bwrap/usr/bin/bwrap` asset so `--local-image` jobs requesting
capability `bwrap` can invoke single-level immutable `/usr/bin/bwrap` while raw `unshare -U` and
third-level nesting stay denied.

During gate preparation only, the trusted launcher executes fixed `/usr/bin/git` in
`agcoord-gate-git`, which denies capabilities, namespaces, ptrace and explicit profile changes;
arbitrary Git helpers enter admitted restrictions.
Submitted Git never enters the setup helper profile. A failure to verify the loaded setup profile, the
service cgroup, the global restriction, or the backend namespace probe makes required work
unavailable; a missing `agcoord-job` profile makes the submitted command's exec transition fail
closed so the command cannot start.
The complete package and transition contract is in [the native host runbook](native_host.md).

## Compatibility and migration

Python protocol-4 and Rust protocol-5 owners never share a live state directory. Migration is
explicit and requires:

1. no held owner lock;
2. no queued or running rows;
3. a private verified backup of the database, WAL and SHM state after checkpoint;
4. validation of every protocol-4 row, receipt and lease;
5. one atomic metadata transaction changing protocol and native-owner fingerprint; and
6. a post-migration open by the exact native binary selected for startup.

The production procedure establishes a durable drain before these steps. Migration preserves
the exact current marker and guards across protocol 4 to 5, so it does not reopen submissions
between schema transition and host startup. A later rollback likewise retains the current
marker while restoring the verified baseline; it deliberately removes any maintenance marker
found only in that older backup, so a previously resumed drain is never resurrected.

Protocol 1 through 3 first use their already-defined migrations to protocol 4. Rollback is a
separate explicit idle operation that restores the verified protocol-4 backup; neither client
nor broker performs an implicit down-migration. A moved binary, changed build digest, target
branch move, or incompatible client invalidates previous startup or landing evidence.

The native migration command checkpoints WAL, creates and fsyncs a mode-`0600` backup, verifies
its owner, protocol, SQLite integrity, schema, rows, and lack of live work, and only then commits
the protocol-5 owner fingerprint and the first sequence eligible to authorize native
publication. Protocol-1 through protocol-3 input is transactionally normalized to protocol 4
first, without inventing resource enforcement or child leases, and the normalized protocol-4
database is the rollback baseline.

Rollback also requires an idle owner lock. In one transaction it restores that verified
protocol-4 baseline and replays terminal protocol-5 rows and leases, preserving history while
discarding no authoritative result. It records `invalid_gate_through_sequence` at the greatest
sequence observed before rollback. A protocol-4 client excludes every receipt at or below that
cutoff, whether selected automatically or named explicitly, so publication requires a new full
gate after rollback.

AGCoord 0.6.0 retired the Python reference broker, its `serve` entry point, and the client's
in-process migrations. A default/autostart client that meets a spool below protocol 5 refuses
every command and names AGCoord 0.5.2 as the release that migrates it; it never launches or joins
a pre-native owner. The native broker still carries the protocol-4-to-5 `migrate` and `rollback`
commands that AGCoord 0.5.2 drives and that the conformance suite exercises directly, but the
current client no longer invokes them. Operators migrating a pre-native spool follow the
[pre-native spool guide](native_migration.md).

## Implementation and release order

The epic proceeds through the linked issues in this order: architecture and threat model,
reproducible artifact, scheduler and state, worker lifecycle, cgroup parity, project quota,
Python compatibility, host packaging, conformance, then migration documentation and release.
No resource backend becomes the default until its public behavior passes the shared black-box
conformance suite. No ticket authorizes publishing a release without an explicit user request, and
an authorized release always publishes the PyPI distribution and the GitHub release together.
