# Concepts

This page explains AGCoord's model in plain sentences: what the broker is, what the three kinds
of job promise, why one of them is a barrier and the others are not, how a resource claim
becomes a kernel limit, what a receipt records, and how a job moves through its life. Every
section ends with a link into the [coordinator contract](coordinator.md), which states the
exact rule; this page never overrides it.

## The machine, the broker, and the spool

One OS user on one machine has one coordinator. Its state lives in one directory, the
*spool*, which is `~/.local/state/agcoord` unless `AGCOORD_STATE_DIR` or `--state-dir` says
otherwise. Clients, which are the `agc` command, the TUI, and the pytest-xdist adapter, write
submissions into a SQLite database in that directory and read snapshots back from it. There
is no network listener.

Exactly one *broker* owns the spool at a time, proven by a lock file. The broker is the only
process that admits work, starts and supervises it, applies resource limits, publishes a
landing, and recovers after a crash. Inserting a row never runs anything; the broker does.
An *unmanaged* broker is a user-owned executable that the first client starts on demand and
that exits when idle. A *managed* broker is the root-owned release executable run by a systemd
user service inside an AppArmor profile, which is what makes enforcement possible. One
`config.json` in the spool configures whichever broker owns it.

Exact rules: [machine state and ownership](coordinator.md#machine-state-and-ownership).

## Jobs: check, full, and land

A job is one command from one checkout, with one stable ID, one durable row, and one combined
log. It runs once, except that a check may be preempted and started again. There are three
kinds.

| Kind | You give it | It promises | Barrier? |
| --- | --- | --- | --- |
| `check` | A command from any checkout, clean or not | Runs it when the machine has room, with the resources you declared | No |
| `full` | A command from a clean checkout at an exact head | Runs it against exactly that head and keeps the passed row as a receipt for it | No |
| `land` | A pull request and a gate command from a clean checkout of the pushed head | Brings the target into the branch, runs the gate once, and merges the pull request in the same step, or publishes nothing | Yes |

`check` is the everyday job. `full` adds one thing, an exact-head receipt: the checkout must
be clean, the head is recorded at submission, and the worker refuses to run if either changed
while the job waited. `land` adds publication and is the only job that holds anything against
other jobs.

Exact rules: [running checks and standalone full gates](coordinator.md#running-checks-and-standalone-full-gates)
and [atomic landing](coordinator.md#atomic-landing).

## Lanes, and why land is the only barrier

Every job belongs to a *lane*, which is its repository identity, and records its *worktree*.
Two agents working in two worktrees of the same repository share a lane.

Within a lane, most work overlaps: checks and fulls from different worktrees run side by side
whenever the machine has room. A `land` is different. While it runs, from preflight through
publication, no other `land` in the lane and no job from the land's own worktree can begin.
Everything else in the lane, and everything in other lanes, only competes for capacity.

The reason is the guarantee the landing makes. Between a gate turning green and the merge,
nothing may change what was gated. Holding the lane and the worktree closes that gap without
turning one repository's landing into a lock on the whole machine. A queued job that is
blocked by a land, by its worktree, or by capacity lets later admissible work pass it, so a
long landing never leaves the machine idle.

Exact rules: [repository lanes and resources](coordinator.md#repository-lanes-and-resources).

A land that waits only for a job in its own worktree lets later lands of other worktrees pass and
goes next once that job ends. Every job on this machine also has a time limit, so a command that
hangs is stopped and its worktree and claims are freed; see
[maximum runtime on this machine](coordinator.md#maximum-runtime-on-this-machine).

## Resources: claims, capacities, and bindings

A job *claims* resources with `--resource name=units`, and every job implicitly claims one
`jobs` slot. The broker's `config.json` declares *capacities*, the total units of each name
the machine hands out. Admission is arithmetic: a job starts when, for every name it claims,
the units already held plus its own fit under the capacity. Submitted memory and tmpfs values
are ceilings: the broker can learn smaller effective claims from receipts, using the
[learned claim rule](#learned-memory-and-tmpfs-claims). A name with no capacity, or an effective
claim that no allowed runtime can hold, is refused at submission.

Jobs are admitted *first fit* in submission order: whatever fits starts, and nothing is held
back on this machine for a job that does not fit yet. An operator can move one queued job to the front with
[`agc promote`](coordinator.md#promoting-a-queued-run). A large job can therefore keep waiting while other,
smaller ones keep fitting. To shorten that wait, the first job in queue order that lacks only capacity may
*preempt* running checks behind it in queue order once it has been queued for `preempt_after` since it last entered the
queue, and a land or any promoted run may do so at once (including older unpromoted checks for a promoted run).
Lower-priority checks are stopped first—unpromoted before later-promoted, and youngest running attempt first within a tier—like cancelled jobs
and requeued at their original place, and their callers keep waiting for the final attempt. A
full, a land, a merge, a job in an overflow pool, a check submitted with `--no-preempt`, a check that was already
preempted twice, and any check promoted ahead of the starving job are never stopped, so a job whose shortage only such work could free may wait
indefinitely while that work keeps starting. In overflow pools nothing is preempted; instead one pool is
[reserved](coordinator.md#reserving-one-pool-for-a-starving-job) for the first job that was promoted or has waited `reserve_after`.
Exact rules: [first-fit admission and preemption](coordinator.md#first-fit-admission-and-preemption).

An *overflow pool* is extra capacity somewhere else: another machine you own, or one a cloud
provider creates for a single run. A job submitted with `--overflow` that has waited longer than
the pool's threshold for local capacity is run there instead, through the pool's *executor*
command. The pool has its own capacities, a hard runtime limit, and optionally a daily CPU-hour
budget. This machine is always tried first, nothing overflows unless its submitter allowed it,
and with that permission a claim too large for this machine is accepted when a pool offers it.
Exact rules: [overflow pools](coordinator.md#overflow-pools).

A *binding* gives a name a meaning beyond arithmetic: a kind, a unit, a backend, and a mode.
Without a binding, a claim is *admission accounting*, a promise the job makes and nothing
checks. With a `cgroup-v2` binding, the claim becomes a limit the kernel applies to the job's
whole process tree: `cpu` becomes a `cpu.max` quota, `memory` a hard limit that ends the job as
one group when exceeded, `pids` a process ceiling, `tmpfs` a bounded RAM-backed scratch, and
the block-I/O names bandwidth and operation ceilings on a device. The `project-quota` backend
does the same for persistent scratch on ext4 or XFS.

The mode says what happens when the backend cannot apply the limit. `required` refuses the
job before user code runs. `best-effort` runs the job anyway and records that the limit was
not applied. `admission-only` never tries.

Scratch is opt-in. A job that declares no tmpfs or project-quota policy receives no temporary
directory from AGCoord, and the `TMPDIR`, `TMP`, and `TEMP` it inherited are removed, so a job
that needs scratch must say so with the complete set of names its policy requires.

A job that fans out, such as a test runner with many workers, divides its own `cpu` claim
rather than assuming the machine: the child CPU lease API and the pytest-xdist adapter do that
division inside the job without creating new jobs.

Exact rules: [repository lanes and resources](coordinator.md#repository-lanes-and-resources),
[delegated cgroup v2 lifecycle](coordinator.md#delegated-cgroup-v2-lifecycle), and
[child CPU leases](coordinator.md#child-cpu-leases-for-parallel-tools).

### Learned memory and tmpfs claims

A submitted memory or tmpfs claim is a ceiling. The broker learns from the last 20
eligible receipts for the same claim identity within 14 days. With at least three
samples, it uses the highest measured peak times 1.25, rounded up to a whole GiB,
with a 1 GiB minimum and the submitted claim as the maximum. A submitted ceiling
below 1 GiB still wins. Tmpfs is learned independently and is capped by the effective
memory envelope. CPU, jobs, and inode claims stay as submitted.

For example, memory peaks of 1.2, 2.1, and 2.6 GiB produce a 4 GiB claim from an
8 GiB submission: `ceil(2.6 × 1.25) = 4`. Local admission uses this recommendation.
The built-in SSH and Cloud Batch executors learn memory from a parent cgroup
that survives the container. Other claims, including tmpfs, stay submitted, so
learned memory is raised if necessary to contain page-rounded submitted tmpfs,
and is capped at submitted memory. Cloud Run and
custom executors use submitted claims. The broker requires a supported executor’s explicit measurement declaration,
not a capability advertisement, and uses that destination's envelope for
placement, `max_claim`, budget reservations and waiting demand. Missing, malformed,
stale or above-limit readings never train history; exit 137 alone proves nothing.
See [overflow claims](coordinator.md#overflow-claims) for measurement and retry details.

The identity contains the stable repository id, row kind, and command arguments.
It excludes the worktree, branch, head, label, and environment. A full 40- or
64-character hexadecimal word in an argument is replaced with a typed marker only
when Git confirms that object exists in the submitted repository's object store.
Word boundaries are characters other than ASCII letters, digits, or underscores.
The rule applies to standalone arguments, flag values, and path segments. Unrelated
hexadecimal values stay literal. Object resolution is frozen at submission; deleting
the source worktree or pruning an object later does not change its recorded identity.
All other text, argument boundaries, whitespace,
punctuation, and abbreviated ids stay exact. The typed marker is distinct from every
literal argument. Thus two commits tested by the same command share a history;
changing the command, repository, or kind gives a different history. `full` and
`land` use their submitted gate command, and have separate histories by kind.

Only passed rows and failures of the command itself contribute. Their receipts must
contain an enforced memory peak; admission-only measurements, cancellations,
interruptions, and infrastructure failures are excluded. Tmpfs samples must also carry
an enforced tmpfs peak. Samples and decisions live in the broker's SQLite spool, so
restarts retain them. The recent window is pruned on submissions and recorded samples;
clearing terminal history also clears its samples.

A row that hits a reduced memory or tmpfs byte limit is requeued once at its submitted
claims, after its worker and resources have been reclaimed. It keeps its run id and
sequence, so its caller continues waiting and it keeps its original queue position.
The hit contributes a sample at least as high as the limit reached. A reduced land
gate obtains a fresh broker measurement before publication; released 0.17.1 clients
can finish this checkpoint without handling a new pending refusal. A limit hit refuses
publication and returns it for the capped retry. Once any member of a land batch gains
publication authority, no member of that batch restarts, including after that member
has finished. The one exception is a batch whose leader the host preflight hook rejected:
followers that the batch never judged are queued again, even after an earlier member
published (see [host-side land preflight hook](coordinator.md#host-side-land-preflight-hook)). A pre-start overflow refusal restores the local learned claim before
checking whether the row can return to its original queue position. A row already
retried at the ceiling stays at the ceiling. If no allowed
runtime can hold the ceiling, the row fails with
`memory-retry-unavailable` instead of queuing an impossible retry. A second hit, or a
hit when already using the submitted claim, follows the ordinary failure behavior.
Pass `--no-learned-claims` to `agc run`, `agc full`, or `agc land` to use the submitted
claim exactly. The native-host enforcement proof uses this opt-out.

## Receipts

When the broker accepts a job it freezes a *resource contract*: for each claimed name, the
backend, kind, mode, and unit it meant at that moment, so a later configuration change cannot
reinterpret an old row. When the job runs, the broker fills a *receipt* with four fields:
`requested`, the claim; `applied`, what the backend actually set, recorded only after a
successful attach; `peak`, what the backend measured in the bound unit; and `events`, stable
facts such as `cpu-throttled` or `tmpfs-byte-limit-hit`, each recorded once. Admission-only
names have empty `applied`, `peak`, and `events`.

`agc list` compresses a receipt into one word, `admission-only`, `applied`, `partial`,
`unapplied`, or `failed`, and `agc --json show <id>` returns all of it. The practical use is
sizing: a peak far below a claim says the next claim can shrink, and a throttle event says it
should grow.

Exact rules: [durable job shape](coordinator.md#durable-job-shape).

## The life of a job

```text
                         queued ──────────────► cancelled
                           │  ▲
                           ▼  │  a preempted check waits again
                        running ─────► passed | failed | cancelled | interrupted

  a land's phases inside "running":
                 queued ► preflight ► gating ► publishing ► complete
                                       │           │
                       red gate: failed (gate-failed)   moved refs: failed (stale-main,
                                                        head-changed), nothing published
```

Every job is `queued` until the broker admits it, `running` while its command lives, and then
exactly one of four terminal states. `passed` and `failed` carry the command's verdict.
`cancelled` means someone asked with `agc cancel`; the whole process group is gone before the
row becomes terminal. `interrupted` means the coordinator claims no verdict: the worker vanished
before it could report (`worker-result-lost`), a stopping broker ended the job after its
stop grace (`broker-stopped`), or a preempted check could not be requeued because what its
attempt held was not reclaimed cleanly (`preemption-reclaim-failed`). A graceful broker stop first lets running jobs finish. Terminal rows are immutable
history until `agc clear` removes them while the queue is idle. A check that is preempted is
not terminal: it returns to `queued` at its original place, and `attempts` on its row says
which attempt it is on.

A `land` moves through named phases inside `running`. *Preflight* checks the pull request,
the head, and the target, and merges an advanced target into the branch with an exact lease.
*Gating* runs the gate command once. *Publishing* is one atomic update of the target and the
source on the forge; it is the only phase that cannot be cancelled, because ending a client in
the middle of an authenticated mutation would leave the outcome unknown. If the target or the
source moved at any point, the row fails with a named handback and the verdict is discarded
rather than reused.

If the broker crashes, a replacement adopts each live worker whose recorded process identity
still matches, never reruns a command that already started, and classifies anything it cannot
verify as `interrupted`.

Exact rules: [durable job shape](coordinator.md#durable-job-shape),
[atomic landing](coordinator.md#atomic-landing), and
[observation and cancellation](coordinator.md#observation-and-cancellation).

## The maintenance words

*Drain* closes the queue for maintenance: new submissions are refused with a stable code,
admitted work finishes, and the owner yields; the receipt's `drain-…` ID is the only key that
reopens it with *resume*. *Avoid* records a commit that no landing on this machine may publish
again, which is how a deliberately rewritten target stays rewritten. *Clear* removes terminal
history and its logs while nothing is live, and nothing else.

Exact rules: [durable maintenance drain](coordinator.md#durable-maintenance-drain) and
[avoided commits](coordinator.md#avoided-commits-after-a-target-rewrite).

## Trust, in one paragraph

Everything running as your user can write the spool, so the spool is not a boundary between
processes of the same user; the boundary is around the machine, unrelated processes, and the
landing verdict, and it is enforced against admitted commands. A managed host proves that
boundary with a root-owned release broker under AppArmor and systemd. A user-owned broker is
trusted only when its digest equals the one the client was released with, which
`agc host install --user` arranges. A build from source is trusted only when `config.json`
says so with `allow_development`.

Exact rules: [native broker trust model](native_broker.md#trust-model).
