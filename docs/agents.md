# Using AGCoord from coding agents

AGCoord has no agent-specific API. An agent uses it the way a person does, through the `agc`
command, and the coordinator does not care which model, tool, or terminal submitted a job.
What is specific to agents is how they adopt a tool: they follow the instruction file a
repository gives them and the rules they can read back from the environment. This page is
that instruction file's source material. It gives the paragraph to paste into `CLAUDE.md` or
`AGENTS.md`, explains the rules behind it, lists what an agent sees when the coordinator
refuses or hands work back and what to do next, and covers sandboxed shells. The
[coordinator contract](coordinator.md) remains the authority for every guarantee mentioned.

## The paragraph to paste

The short form covers a repository whose agents run checks and land pull requests:

```text
Run every check through the local coordinator and declare what it uses:
  PATH="<venv>/bin:$PATH" agc run --label "<short plain-English summary>" --resource cpu=2 -- pytest -q ...
--label is required on agc run, agc full, and agc land, and humans read it in agc list
and agc tui: lead with a short plain-English summary of what is checked or landed (for
example, "API unit tests" or "land #123 retry budget"), and never stuff commit SHAs,
branch names, "pre-land" tags, or raw directory paths into --label. Set AGCOORD_AGENT
(or --agent) to your session or worker name when you have one.
When .agcoord/overflow.json exists, agc run opts into overflow unless --no-overflow
is passed. Built-in remote workers run in a container over a working-tree snapshot,
without host venvs, host-local files, .git, or host daemons. Use bare executable names,
checkout-relative paths, and runtime scratch under $TMPDIR. Put multi-step checks in an
existing checkout file with --script FILE or pass the script through stdin with --script -;
the body runs as bash -ec by default, or sh -ec / python3 -c when its first line names
that interpreter in a shebang. An inline `bash -ec '...'` command also works. Do not create
host-local wrapper scripts. Keep fast documentation and lint checks that read .git separate,
submitted with --no-overflow and small resources; do not bundle them with heavy test commands,
so a heavy suite can overflow cleanly. Declare scratch resources when needed, and pass `--require-capability bwrap` when a command
needs Bubblewrap (`bwrap`), `--require-capability userns` when it needs raw unprivileged user
namespaces (`unshare -U`), and `--runtime NAME` when targeting specific runtimes. Use --no-overflow
for checks needing host files or venvs, .git, local services or daemons, or unbundled extras,
and on agc full and agc land when gate scripts verify local admission.
Land a pull request only through one gate-and-publish request; never merge directly:
  agc land <pr> --label "land #<pr> <short summary>" --resource cpu=4 -- <full test command>
Never run agc from inside an admitted job. A stale-main or head-changed refusal means:
update the branch, push, and submit a new land request.
A check can be preempted: stopped and requeued so that an older job can start, at most
twice. agc run keeps waiting and reports the final attempt, so never resubmit a check
that is still queued or running. Pass --no-preempt to a check that is not safe to run twice
or to restart after being killed (for example, one that can leave a stale .git/index.lock).
```

The long form suits a repository with tickets, several agents, and an enforced host:

```text
## Coordinate every check and landing

Run every check through the local coordinator and declare the resources it uses:
  agc run --label "<short plain-English summary>" --resource cpu=<n> -- <command>
--label is required on `agc run`, `agc full`, and `agc land`, and humans read it in
`agc list` and `agc tui`. Lead with a short plain-English summary of what is being checked
or landed (for example, `--label "API unit tests"` or `--label "land #123 retry budget"`).
Do not put commit SHAs, branch names, `"pre-land"` stage prefixes, or raw directory paths
in `--label`—`KIND`, `REPO`, `BRANCH`, and `HEAD` already have separate columns, and
leading boilerplate truncates the subject in narrow TUI views.
When .agcoord/overflow.json exists, agc run opts into overflow unless --no-overflow
is passed. Built-in remote workers run in a container over a working-tree snapshot,
without host venvs, host-local files, .git, or host daemons. Keep commands portable:
prepend a local venv to PATH and use bare executable names, checkout-relative paths,
and runtime scratch under $TMPDIR. Put multi-step checks in an existing checkout file
with --script FILE, or pass the script through stdin with --script -. The body runs as
bash -ec by default; a first-line shebang can select sh -ec, bash -ec, or python3 -c.
An inline `bash -ec '...'` command also works. Do not create host-local wrapper scripts.
Keep fast documentation and lint checks that read .git separate, submitted with
--no-overflow and small resources; do not bundle them with heavy test commands, so a
heavy suite can overflow cleanly. Declare scratch resources when needed, and pass `--require-capability bwrap` when a command
needs Bubblewrap (`bwrap`), `--require-capability userns` when it needs raw unprivileged user
namespaces (`unshare -U`), and `--runtime NAME` when targeting specific runtimes. Use
--no-overflow for checks needing host files or venvs, .git, local services or daemons,
or unbundled extras, and on agc full and agc land when gate scripts verify local
admission.
Use `agc full --label "<short plain-English summary>" --resource cpu=<n> -- <full test command>`
for a clean exact-head verdict when you need one without publishing.
`full` and `land` execute in reusable coordinator-owned worktrees; checks use your
checkout. Concurrent edits in your checkout cannot affect the gated files. The row's
`checkout` names the executed tree, while receipt reuse keeps your logical worktree
identity. Ignored build caches are retained in each gate tree but are not copied from
your checkout; use committed tools or absolute installed paths. Gates on the same branch
serialize. Target synchronization pushes its merge from the gate tree, so fetch and
reconcile your local branch afterwards. See [gate trees](coordinator.md#coordinator-owned-gate-trees)
for cache limits and setup refusals.

Land only through one gate-and-publish request, from a clean checkout of the pushed
head, after the pull request is open and ready:
  agc land <pr> --label "land #<pr> <short summary>" --resource cpu=<n> -- <full test command>
Add --reuse-full when you already have a passed `agc full` for that exact head and the
same gate command, and the gate does not depend on the clock, the network, or anything
outside the commit; the coordinator then reuses that verdict instead of running it twice.
Never use `gh pr merge`, a direct push to the target branch, or a separate full-then-merge
sequence; the coordinator's verdict and the merge are one step.
Never run `agc` from inside an admitted job; nested submissions are refused.
For high-risk or cross-suite changes, optionally run `agc full` before `agc land` and use
`--reuse-full` when exact-head and external gate inputs are unchanged. Compatible queued lands
may share one gate and publish atomically; a failed batch is bisected to isolate the first
breaking PR. Keep `agc run` portable for overflow: use checkout-relative paths and `$TMPDIR`,
declare scratch, and keep `.git` or host-bound checks separate with `--no-overflow`. A
`stale-main` or `head-changed` handback means merge the current target into the request branch,
push, and submit a new land request. AGCoord never rebases or rewrites your commits.
A check can be preempted: stopped and requeued so that an older job can start, at most
twice. `agc run` keeps waiting and reports the final attempt, so never resubmit a check
that is still queued or running. Pass `--no-preempt` to a check that is not safe to run
twice or to restart after being killed (for example, one that can leave a stale
`.git/index.lock`); these are separate properties.
Set `AGCOORD_AGENT` to your session name so the queue shows who submitted what.
```

Fill in the resource names your broker configures. `agc --json list` prints them under
`capacities`, and a claim on a name the broker does not know is refused rather than queued.

### Declare the repeated parts once

Instead of repeating a gate and its claims in every instruction file and wrapper, a repository
can track them in `agcoord.toml` (or `[tool.agcoord]` in `pyproject.toml`):

```toml
[gate]
command = ["./scripts/test.sh"]

[gate.resources]
cpu = 4
memory = "8G"

[run.resources]
cpu = { default = 2 }
```

Agents then land with `agc land <pr> --label "land #<pr> <short summary>"`, check with
`agc run --label "<short plain-English summary>" -- <command>`, and pass `--resource` only to
change a claim. `agc repo-config` shows what applies in a checkout. The
[repository defaults contract](coordinator.md#repository-gate-and-resource-defaults) defines
every key and merge rule. Follow [Wire up a repository](repository.md) for the
step-by-step defaults, scratch, and child CPU lease walkthrough.

## The three rules, and why they exist

**Declare what you use.** Admission is by declared resources. A job that claims less than it
uses starves the jobs admitted beside it; a job that claims more waits longer than it needs
to. On an enforced host the claim is also the limit: `cpu` becomes a `cpu.max` quota, so a
job that declared two CPUs and runs eight threads is throttled rather than killed, while a
job that exceeds a declared `memory` claim is ended as one process group. Scratch is opt-in.
A job that declares neither a tmpfs nor a project-quota policy receives no temporary directory
from AGCoord, and inherited `TMPDIR`, `TMP`, and `TEMP` values are removed, so a job that
needs temporary space declares the scratch names its broker binds. The
[resource contract](coordinator.md#repository-lanes-and-resources) lists the kinds.

### Default overflow, portable check commands, and `--no-overflow`

A checkout containing `.agcoord/overflow.json` opts `agc run`, `agc full`, and `agc land`
into overflow by default. Local capacity is preferred, but built-in executors can run the
command in a remote container over a working-tree snapshot. That snapshot includes tracked
and untracked files, but excludes `.git`, ignored files, and other host-local files. Host
virtualenvs and daemons are unavailable there. See [overflow pools](coordinator.md#overflow-pools)
for configuration, placement, and the job image.

Keep `agc run` commands portable: prepend a local venv to `PATH` before invoking `agc`,
then use bare executable names, checkout-relative paths, and runtime scratch under `$TMPDIR`.
For multi-step checks, pass an existing checkout script with `--script FILE` or send its
UTF-8 body through stdin with `--script -`; AGCoord submits the body as one portable command
without requiring a host-local wrapper path. The default interpreter is `bash -ec`. A first
line shebang selects `sh -ec`, `bash -ec`, or `python3 -c`; unsupported interpreters are
refused. A short one-line command can use `bash -ec '...'` directly. Declare scratch resources
when needed; AGCoord does not provide `TMPDIR` without a scratch policy.

Fast documentation and lint checks that inspect `.git` are local checks: submit them separately
with `--no-overflow` and small resource claims. Keep them out of a heavy test command so that
suite remains eligible to overflow cleanly. Pass `--require-capability bwrap` when a check or
gate needs `bwrap` (satisfied on opted-in `--local-image` hosts, capable native hosts, or
capable overflow pools), or `--require-capability userns` when it needs raw unprivileged user
namespaces (`local` when supported, or a `"privileged": true` / `userns` overflow pool). Repeat
`--require-capability NAME` or `--runtime NAME` (`local` or configured pool names) on `agc run`,
`agc full`, and `agc land` when a job depends on specific runtime capabilities or targets. Pass
`--no-overflow`
for checks needing host files or venvs, `.git`, local services or daemons, or extras not bundled
in the toolchain image, and on `agc full` and `agc land` when gate scripts verify local
admission.

Applied overflow scratch is mounted at `/tmp`, with `TMPDIR`, `TMP`, and `TEMP` set to
that path automatically. SSH and Batch honor `"exec": true` on its binding. Cloud Run
cannot guarantee that setting; see the [Cloud Run scratch contract](coordinator.md#gcp-cloud-run-executor).

**Never submit from inside an admitted job.** A job that submits another job and waits for
it would deadlock behind itself, so the client refuses before any broker is involved:

```text
error: a coordinated job cannot submit another coordinated job; invoke it directly from the checkout
```

Inside a job, run tools directly. The only `agc` calls a job should make are
`agc show "$AGCOORD_RUN_ID"` for its own row and `agc verify-admission` in a gate wrapper;
other reads may be refused on an enforced host, where the admitted namespace cannot see the
broker's owner. The three values every admitted job receives, `AGCOORD_RUN_ID`,
`AGCOORD_RUN_KIND`, and `AGCOORD_STATE_DIR`, are described under
[admission context](coordinator.md#admission-context-for-repository-wrappers).

**Land through one request.** `agc land` is the only path from a green gate to a merged
pull request that the coordinator can vouch for. It holds the repository lane and the declared
resources from preflight through publication, runs the gate exactly once against the exact
head it publishes, and never reuses a verdict after either the target or the source moves. A
`gh pr merge`, a direct push, or a separate full-then-merge sequence reopens the gap between
verdict and publication that the tool exists to close. The
[atomic landing contract](coordinator.md#atomic-landing) describes each phase.

## What the agent sees, and what to do next

Submission refusals arrive as an `error:` line and a non-zero exit before any row exists.
The [troubleshooting page](troubleshooting.md) covers every other refusal, including host
and enforcement codes; this table keeps to what an agent meets while working.
Landing handbacks arrive as a failed row whose `failure_reason` carries a stable code; read it
with `agc --json show <id>` rather than parsing the log, and read the log for the detail.

| What appears | Meaning | Next action |
| --- | --- | --- |
| `agc run: error: the following arguments are required: --label` (and `full`, `land`) | `--label` has no default; every submission requires a human-readable summary. | Pass `--label "<short plain-English summary>"` describing what is checked or landed. |
| `error: label must be a non-empty string` | `--label` was empty or whitespace-only. | Pass a concise non-empty plain-English label. |
| code `repo-config-invalid` (`error: repository configuration … `) | The checkout's `agcoord.toml` or `[tool.agcoord]` cannot be used; no row was queued. | Fix the named file and check it with `agc repo-config`. |
| code `repo-config-resource-refused` (`error: agc …: resource … ([gate] rules in …)`) | The merged claims break a rule the repository declares; no row was queued. | Change `--resource` as the message says; `agc repo-config` shows the rules. |
| `error: … is not inside a Git repository; agc schedules work per repository and worktree, so run it from a checkout or pass --checkout PATH` | The working directory is not in a Git repository. | Run from inside the checkout, or pass `--checkout PATH`. |
| `error: checkout is dirty; commit or remove changes before a full run` | `full` and `land` bind an exact clean head. | Commit or remove the changes; for `land`, push the head first. |
| `gate-tree-checkout-missing` / `gate-tree-head-missing` | The queued gate lost its source checkout or commit. | Restore the checkout and head, then resubmit. |
| `gate-tree-setup-failed` / `gate-tree-capacity` | The coordinator could not prepare its gate tree or retain it within the cache budget. | Read the run log; resolve the filesystem failure or allow active gates to finish, then resubmit. |
| `error: resource 'gpu' has no configured machine capacity` | The broker's `config.json` has no such capacity. | Claim only configured names; ask the operator to add one. |
| `error: resource 'cpu' requests 99, above capacity 4` | The claim can never be admitted. | Lower the claim; `agc --json list` shows `capacities`. |
| `error: unknown runtime '…'` / `error: capability '…' is not available on any allowed runtime` / `error: no single allowed runtime satisfies both the requested resources and capabilities (…) ` | No single permitted runtime offers the requested runtime name, capability, and resource claims together. | Inspect `capacities` and `overflow_pools` in `agc --json list`, adjust `--runtime` / `--require-capability` / `--resource` or drop `--no-overflow`, and resubmit. |
| `error: a coordinated job cannot submit another coordinated job; …` | Nested submission. | Run the tool directly inside the job. |
| `error: … is not the broker this agc <version> client was released with …` | A user-owned broker no longer matches the client's pin, usually after a client upgrade. | Run `agc host install --user` again; set `native_broker.allow_development` only for a build from source. |
| A refusal with code `broker-draining` | Maintenance is closing the queue. | Wait; `agc list`, `show`, and `log` still work. |
| `Gate queue: <id> waiting at position N for branch …` | Queued, not refused. | Wait; `blocked_by` in `agc --json show <id>` names the jobs ahead. |
| `AGCoord: preempted by <run> at <time>, attempt 1; requeued at its original position as attempt 2`, then `Gate queue: <id> waiting …` again | The check was stopped so that an older job that had waited long enough could start. It waits again at its original place, and the same `agc run` exits with the final attempt's status. | Wait, and do not resubmit: the row is still live. Pass `--no-preempt` to a check that must not be restarted. |
| `blocked_by` contains `preemption:<run>` | Checks are being stopped to free capacity for that older job; a later job that would leave it unable to fit waits until they are gone, normally a few seconds. | Wait. |
| `Not batched` in `agc show <id>` or TUI detail | The latest leader that screened this waiting land for its target left it queued. | Read `not_batched` in `agc show <id> --json`. For environment differences it lists names only. See [making lands batch](coordinator.md#making-lands-batch). A `fast check` reason is about the combination, not your change: wait for your turn. |
| `blocked_by` contains `backoff:<pool>` | The pool has room, but is in capacity backoff after a start-wait timeout and accepts no new placements until the backoff ends. | Wait for local capacity, another pool, or the backoff to end (`overflow_pools[].capacity_backoff` in `agc --json list` shows `until`). |
| `blocked_by` contains `excluded-pool:<pool>` | A placement of this job on the pool failed before start, so the job is never placed there again; it stays eligible for this machine and its other allowed pools. | Wait for another runtime. If the pool has been repaired, `agc pool reset <pool>` makes it eligible again. |
| `blocked_by` contains `reservation:<pool>:<run>` | The pool has room, but it is reserved for `<run>`, an earlier job that was promoted or has waited `reserve_after` (default 900 s). | Wait; every other pool and this machine stay open to your job. `blocked_by_options` in `agc --json show <id>` lists each way it could start. |
| `blocked_by` contains `budget:<pool>` | The pool has room, but its remaining daily budget cannot cover the job's worst-case reservation (claimed CPUs for `max_start_wait` plus `max_runtime`). A claim whose reservation exceeds the pool's whole daily budget shows this whenever it waits. | Wait for local capacity, for ended jobs to return budget, or for the budget day to roll over; if the reservation exceeds the whole budget, lower the claim instead. |
| `error: overflow pool <name> can never hold this claim: it reserves N CPU-hours (…), more than the pool's daily budget of M CPU-hours` | No runtime other than pools whose whole daily budget is too small could hold the claim; nothing was queued. | Lower the CPU claim or allow a runtime that can hold it; the pool's budget and bounds are operator configuration. |
| status `interrupted`, reason `preemption-reclaim-failed` | The check was preempted, but what its attempt held could not be reclaimed cleanly, so it was not run again. | Read `agc show <id>` and the log, then submit it again. |
| `Gate queue: lost contact with the coordinator while following <id>: …`, exit status 75 | This client's stream ended; the job was not cancelled and is still queued or running. | Wait for its result with `agc wait <id>` and read its output with `agc log <id>`. Do not report 75 as a failed gate. |
| `error: overflow needs a valid .agcoord/overflow.json in the checkout: …` | The declaration is invalid, or `--overflow` requires a missing declaration; no row was queued. | Fix the indicated configuration or use `--no-overflow` to run locally. |
| `failure_reason: overflow-executor-failed` | The executor could not obtain a verdict; the row is interrupted and a land publishes nothing. | Read the log, resolve the executor or connection problem, and resubmit. |
| `failure_reason: runtime-exceeded` | The job ran on this machine for its whole [maximum runtime](coordinator.md#maximum-runtime-on-this-machine), one hour for a check and three for a full gate or a land unless configured otherwise; the row failed with exit status 124 and its claims are free. | Read the log for where it hung and fix that. Only if the command really needs longer, resubmit with `--max-runtime SECONDS` or raise `max_runtime` in `agcoord.toml`. |
| `failure_reason: overflow-runtime-exceeded` | The command ran for the pool's maximum runtime, counted from when it started running remotely; the row failed with exit status 124. | Read the log and adjust the job or ask the operator to adjust the pool limit before resubmitting. |
| `failure_reason: overflow-start-wait-exceeded` | The pool's start wait expired before the command was reported running, and the executor could not confirm that nothing ran; the row is interrupted with exit status 125 and a land publishes nothing. | Read the log; resubmit, or resubmit with `--no-overflow` if the pool is slow to start. |
| `failure_reason: gate-failed` | The gate command exited non-zero; `gate_exit_status` has the status. | Fix the code, push, and submit a new land request. |
| `failure_reason: stale-main` | The target moved after preflight or during the gate, or `--no-target-sync` met an advanced target. | Update the branch from the target, push, and submit a new land request. |
| `failure_reason: head-changed` | The source branch moved while the landing ran. | Do not push to a branch that is landing; submit a new request for the new head. |
| `failure_reason: pr-not-ready` | The pull request is closed, a draft, on another base, or not at this head. | Fix the pull request, make its head match the local head, and resubmit. |
| `failure_reason: merge-error` | The pre-gate target merge conflicted; the checkout is restored and the log names the paths. | Merge the target locally, resolve, push, and resubmit. |
| `failure_reason: avoided-commit` | The branch reaches a commit the operator removed from the target. | Rebuild the request as a fresh branch from the current target and resubmit. |
| `failure_reason: publish-failed` | The forge rejected the atomic update, or transient GitHub errors outlasted the bounded in-lane retries (the log names the attempts and last error); nothing moved unless the log says the outcome could not be confirmed. | Check `gh auth status`, branch protection, and the pull request; if the outcome was unconfirmed, check whether the target already contains the head; then resubmit. |
| `status: interrupted` | The worker vanished before reporting; no verdict is claimed. | Read the log; unless it says `LANDED`, submit again. |
| `status: cancelled` | Someone ran `agc cancel`, or a graceful broker stop reaped a queued or gating job. | Resubmit when appropriate. |

Two habits keep handbacks rare. Push the head you intend to land and then leave the branch
alone until the row is terminal. And let the default target synchronization do its work: when
`main` advanced while the request waited, the landing merges it into the branch with an exact
lease before the gate, so `stale-main` normally appears only when the target moves again
during the gate itself.

## Name the agent

Set `AGCOORD_AGENT` in each agent's environment, or pass `--agent`, so every row records who
submitted it. Without it the identity is the single value `unnamed`. `--label` is required on
`agc run`, `agc full`, and `agc land` with no fallback default, and it is what a human reads in
`agc list` and `agc tui` to tell rows apart. Lead with a short plain-English summary of what is
being checked or landed, such as `"API unit tests"` or `"land #123 retry budget"`. Do not stuff
commit SHAs, branch names, `"pre-land"` stage prefixes, or raw directory paths into `--label`:
`KIND`, `REPO`, `BRANCH`, and `HEAD` already have separate fields and columns, and leading
boilerplate pushes the actual subject past the compact `LABEL` width in `agc tui`. The TUI's
`a` and `p` keys filter by agent and repository.

## Size claims from receipts

Start with a generous claim, then read what the job actually used. `agc --json show <id>`
returns a `resource_receipt` with `requested`, `applied`, `peak`, and `events`. Under
enforcement, `peak` is the backend's measurement in the bound unit, such as bytes for memory
or tmpfs, and `events` records throttling or limit hits with stable codes. A CPU peak far
below the claim means the next claim can shrink; a throttle event means it should grow.
Admission-only names carry empty `applied`, `peak`, and `events` fields.

### Read learned claims

Memory and tmpfs submissions are ceilings. After three eligible receipts for the same
repository, kind, and command, the broker may reserve and enforce less, using the
[learned claims rule](concepts.md#learned-memory-and-tmpfs-claims). Keep a ceiling that
can accommodate the command's largest expected use. Use `--no-learned-claims` when a
submission must use that exact envelope.

The built-in SSH and Cloud Batch executors learn memory from a parent cgroup
that survives the container. Other claims, including tmpfs, stay submitted, so
learned memory is raised if necessary to contain submitted tmpfs. Cloud Run and
custom executors use submitted claims. The broker recognizes supported executor
commands, not capability advertisements, and uses that destination's envelope for
placement, `max_claim`, budget reservations and waiting demand. Missing, malformed,
stale or above-limit readings never train history; exit 137 alone proves nothing.
See [overflow claims](coordinator.md#overflow-claims) for measurement and retry details.

`agc show` and the TUI display the claim identity, submitted resources, learned
resources, and basis for each byte resource. For the example with an 8 GiB ceiling
and a highest peak of 2.6 GiB, the relevant `agc show` lines are:

```text
Submitted resources: jobs=1, memory=8589934592
Learned resources: jobs=1, memory=4294967296
Claim basis: memory: 3 samples, highest peak 2791728742
Claim learning: enabled · Memory retry: no
```

JSON exposes `claim_identity`, `submitted_resources`, `learned_resources`,
`claim_basis` (`samples` and `highest_peak` per resource), `claim_learning`,
`memory_retry`, and `memory_retry_receipt`. `resources` and the receipt's `requested`
are the effective envelope for the current attempt. They show the destination's learned memory
envelope when measured SSH or Cloud Batch applies it, and the submitted envelope on Cloud Run,
undeclared destinations, and after a limit-hit retry; `learned_resources` retains the first recommendation
and `memory_retry_receipt` retains the hit attempt's receipt. Readable show and the
TUI modal print this prior receipt under `Memory retry receipt`, including its
applied limit, peak and hit events. A pre-start overflow refusal returns the row
to local admission at its learned claim, unless it already used its capped retry.
A retry appears in the
log as:

```text
AGCoord: learned memory or tmpfs limit hit; requeued once at the submitted claim at its original position
```

Wait for that row; its original submission still returns the final attempt's result.

If a hit cannot be retried because no allowed runtime fits the submitted ceiling,
the row ends with `failure_reason: memory-retry-unavailable`. Allow a runtime that
can hold that ceiling before resubmitting.

## Parallel tools inside one job

One job owns one CPU budget for its entire process tree. Tools that fan out must divide it
rather than each assuming the whole machine. The public
[child CPU lease API](coordinator.md#child-cpu-leases-for-parallel-tools) does that for any
tool, and the optional [pytest-xdist adapter](coordinator.md#optional-pytest-xdist-adapter)
applies it to pytest: with `agcoord[xdist]` installed, `-n auto` inside an admitted run starts
exactly the granted number of workers, and a distributed mode without a `cpu` claim on the
job fails clearly before collection. When a gate starts several controllers, cap each with
`--maxprocesses` so they leave room for one another.

## Sandboxed agent shells

Agent sandboxes confine where a command may write and which hosts it may reach. AGCoord's
client talks to its broker through a SQLite spool in the state directory, which is
`${XDG_STATE_HOME:-~/.local/state}/agcoord` unless `AGCOORD_STATE_DIR` selects another.

**Claude Code.** Its sandbox lets commands write to the working directory and the session
temp directory. Add the state directory to the writable paths in your settings:

```json
{
  "sandbox": {
    "enabled": true,
    "filesystem": {
      "allowWrite": ["~/.local/state/agcoord"]
    }
  }
}
```

Landing also needs the sandbox's network allow list to include the GitHub hosts that your
`git` remote and `gh` use. With an unmanaged spool, start the broker from a shell outside the
sandbox first (any `agc list` does it); a broker started inside a sandboxed command may not
outlive that command. The managed host service has no such concern.

**Codex.** In its restricted command sandbox, run the coordinated command outside the sandbox
with scoped approval, so a detached broker survives the command container's exit and the
spool is writable.

Whichever agent runs, the `TMPDIR` the sandbox sets is not what a job sees: the coordinator
removes inherited temporary-directory variables and provides scratch only for jobs that
declare a scratch policy.

## Orchestrators and session managers

Tools that run several agents in parallel worktrees, such as Claude Squad, Conductor, Vibe
Kanban, and Nimbalyst, do not schedule the machine or gate merges. They compose with AGCoord
in two places. The agents inside them read the repository's instruction file, so the paragraph
above reaches them unchanged. And wherever such a tool takes a shell command for setup, tests,
or checks, that command can be `agc run --label "<short plain-English summary>" --resource cpu=<n> -- <command>`, which
queues the work instead of running it immediately. Orchestrators that let agents land their
own work, such as Gas Town rigs or Symphony runs, can point their configured test or landing
step at `agc run` and `agc land` (always passing a human-readable `--label`) in the same way. Nothing in the coordinator needs to know
which tool submitted the job.

## Repository gate wrappers

A repository can make its own test script refuse to run outside an admitted job. Every
admitted job receives `AGCOORD_RUN_ID`, `AGCOORD_RUN_KIND`, and `AGCOORD_STATE_DIR`, and the
public verifier proves that the calling process is that exact admission:

```bash
agc verify-admission --state-dir "$AGCOORD_STATE_DIR" --checkout "$root" \
  --run-id "$AGCOORD_RUN_ID" --kind "$AGCOORD_RUN_KIND" --head-sha "$head" --worker-pid "$pid"
```

It exits 0 for the exact `full` or `land` admission and 2 otherwise, and it never creates a
row or starts a broker. A wrapper that also submits a `full` row when invoked outside any
job gives agents one command that is always coordinated. The
[admission context](coordinator.md#admission-context-for-repository-wrappers) section defines
the proof and which PID each kind verifies with.
