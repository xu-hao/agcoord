# Troubleshooting

AGCoord refuses rather than guesses, and every refusal carries a stable code or a fixed
message. This page collects the ones an operator or an agent meets, what each means, and what
to do next. The [coordinator contract](coordinator.md), the
[native broker contract](native_broker.md), and the [native host runbook](native_host.md)
remain the authority for the behavior behind each entry, and the
[agent guide](agents.md) has the shorter table an agent needs.

For setup-specific checks, see [SSH pool recovery](overflow_ssh.md#step-6-common-pitfalls-and-recovery)
and [Google Cloud pool operation](overflow_gcp.md#smoke-test-and-day-2-operation).

## How a refusal reaches you

- **A command that is refused** prints one `error:` line to standard error and exits with
  status 2. With `--json`, standard error carries `{"code": …, "message": …}` instead, and
  automation should branch on `code`.
- **A stream that is lost** is neither. A submitting client that cannot reach the coordinator
  for five seconds after its job was accepted exits 75, says the job continues, and names the
  commands that follow it; with `--json` it prints `{"code": "coordinator-unreachable", …,
  "run_id": …}`. The verdict is on the row, not in that exit status.
- **An interrupted submitting client** (`SIGINT`, such as Ctrl-C) asks the broker to cancel its
  job and exits 130 whether or not the cancellation was accepted. With `--json` it prints no row
  and writes `{"code": "cancellation-requested", "message": …, "run_id": …}`, or
  `{"code": "cancellation-failed", "message": …, "reason": …, "run_id": …}`. `reason` is the code
  of the error that refused or prevented the cancellation: `broker-run-terminal` means the job
  had already finished, so read its row; `broker-publication-authoritative` means a land is
  publishing and continues, so wait for it with `agc wait <id>`; any other code, or `null`, means
  the cancellation may not have reached the broker, so check the row and use `agc cancel <id>`.
- **A job that ran and failed** is a row: `agc --json show <id>` gives `status`, `phase`,
  `failure_reason`, `gate_exit_status` for a landing, `exit_status`, and a `resource_receipt`
  whose `events` list carries `code`, `stage`, `status`, `backend`, and `resource` for every
  enforcement fact. `agc log <id>` prints the job's combined output; for a landing it is one
  transcript covering preflight, gate, and publication.
- **A host operation** prints a receipt with its own stable codes, and `agc host … --json`
  emits it as an object. Its failures name the phase that failed and what was rolled back.
- **The broker itself** writes `broker.log` in the state directory. On a managed host,
  `journalctl --user -u agcoord-broker.service` has the service log and `journalctl -k` has the
  kernel's AppArmor and namespace messages.

## Submitting work

| What appears | Meaning | Next action |
| --- | --- | --- |
| `agc run: error: the following arguments are required: --label` (and `full`, `land`) | `--label` has no fallback default on job submissions. | Pass `--label "<short plain-English summary>"` naming what is checked or landed. |
| `label must be a non-empty string` | `--label` was empty or whitespace-only. | Supply a concise non-empty plain-English summary. |
| `<dir> is not inside a Git repository; agc schedules work per repository and worktree, so run it from a checkout or pass --checkout PATH` | `run`, `full`, and `land` need a repository and worktree identity. | Run from inside the checkout or pass `--checkout PATH`. |
| `checkout does not exist: <path>` | `--checkout` named a missing directory. | Fix the path. |
| `repo-config-invalid` (`repository configuration <file> …`) | The checkout's `agcoord.toml`, or `pyproject.toml` when there is none, is unreadable, malformed, or has unknown keys or invalid values. | Fix the named file and confirm with `agc repo-config`; the [repository defaults contract](coordinator.md#repository-gate-and-resource-defaults) defines its shape. |
| `repo-config-resource-refused` (`agc <command>: resource … ([gate] rules in <file>)`) | The merged claims miss a required or dependent resource, fall outside `min`/`max`, or name a resource `agc run` may not claim. | Add or change `--resource` as the message says; `agc repo-config` prints the rules. |
| `checkout is dirty; commit or remove changes before a full run` | `full` and `land` bind an exact clean head. | Commit or remove the changes; for `land`, push the head. |
| `resource '<name>' has no configured machine capacity` | The broker's `config.json` declares no such capacity. | Claim only configured names, or add the capacity to `config.json` and restart the broker. |
| `resource '<name>' requests N, above capacity M` | The claim can never be admitted on this machine. | Lower the claim; `agc --json list` prints `capacities`. |
| `a coordinated job cannot submit another coordinated job; invoke it directly from the checkout` | Nested submission from inside an admitted job. | Run the tool directly; a job may only call `agc show "$AGCOORD_RUN_ID"` and `agc verify-admission`. |
| `broker-draining` (`agcoord-maintenance-draining` for a direct SQLite writer) | Maintenance closed submissions. Normal drain finishes admitted work; guarded recovery admits only its bound proof. | Inspect the maintenance state. For `recovering`, follow the managed recovery receipt; ordinary submissions stay blocked until proof succeeds. `list`, `show`, `log`, the TUI, and `cancel` still work. |
| `host-recovery-required` from drain or resume | A guarded host recovery is active; ordinary drain and resume cannot clear its guard. | Preserve the recovery ID and follow [managed recovery](native_host.md#guarded-recovery-when-the-outgoing-broker-cannot-drain); retry the same verified package after repair. |
| `broker-drained` | The spool finished draining and has no owner; nothing autostarts. | `agc resume <drain-id>` with the ID the drain printed, or finish the maintenance that needed it. |
| `AGCoord: overflow pool <name> unavailable since <time> — <error>` in `agc list` | The pool's executor exited `123` (`EXIT_NOT_STARTED`) for `failure_threshold` (default `3`) consecutive placements before any remote command started. Jobs stop routing to that pool and run locally or on another pool instead. | Repair the credential, registry, quota, or destination error shown, then run `agc pool reset <name>` to re-enable the pool immediately (or wait `probe_after` seconds, default `300`, for the automatic single-job probe). |
| A placed job's log ends at `agc overflow-ssh: sending toolchain image …` and the job returns to `queued` | The SSH executor was still sending the toolchain image's missing layers when the pool's `max_start_wait` ended its preparation, or the destination dropped off during the transfer. Nothing ran, so the job is requeued and the next placement sends only the layers the destination still lacks. | [Send the image to the destination once](overflow_ssh.md#send-the-toolchain-image-ahead-of-the-first-job); the executor reuses an image the destination already holds. If transfers stop at some hours only, [keep the destination reachable](overflow_ssh.md#keep-the-destination-reachable). |
| `bwrap: setting up uid map: Permission denied` in a job placed on a `"privileged": true` SSH pool | The destination's kernel restricts unprivileged user namespaces, as Ubuntu does, so the image's non-root user cannot create one even in a privileged container. | Grant the sandbox tool `userns` with an AppArmor profile [on the destination](overflow_ssh.md#user-namespaces-on-an-ubuntu-destination) and leave the host-wide sysctl on. |
| A repository's cache tool finds no credentials in jobs placed on an SSH pool | An SSH job receives only the values of variables named with `--env` and the files the pool mounts with `--destination-file`, and a workstation's result-cache key is given only to jobs admitted locally. | See [credentials and a shared result cache](overflow_ssh.md#credentials-and-a-shared-result-cache) to mount a key kept on the destination; until then the job runs without the cache. |
| `agc overflow-ssh: destination file <NAME> is not a readable regular file on the destination: <path>` in a placed job's log, and the job returns to `queued` | The pool's executor names that file with `--destination-file`, and on the destination it is missing, is not a regular file, or cannot be read by the SSH login. The executor checks before it builds anything, so nothing ran; it exits `123`, and repeated refusals mark the pool unavailable. | Restore the file and its mode on the destination, or correct the path in the pool's `executor`, then run `agc pool reset <name>` if the pool was marked unavailable. |
| `agc overflow-ssh: error: argument --destination-file: …` in a placed job's log, and the job fails with exit 2 | The pool's `executor` gives `--destination-file` a value that is not `NAME=PATH`, a name that is not an environment variable name, is repeated, or is also passed with `--env`, or a path that is not absolute or contains a comma. | Correct the pool's `executor` through a configuration update. |
| `Gate queue: <id> waiting at position N for branch …` | Queued, not refused: capacity or a barrier is holding it. | `blocked_by` in `agc --json show <id>` names the jobs ahead; a `land` in the same lane, or a job from the same worktree, waits for that land. |
| `AGCoord: preempted by <run> at <time>, attempt <n>; requeued at its original position as attempt <n+1>` in a check's log, and `attempts` above 1 on its row | [Preemption](coordinator.md#first-fit-admission-and-preemption) stopped the check so that an older job that lacked only capacity could start. The check is requeued at its original place and its caller keeps waiting for the final attempt. | Nothing; do not resubmit a live row. Submit a check that must not be restarted with `--no-preempt`, and raise `preempt_after` in `config.json` if checks are stopped sooner than the host should allow. |
| `blocked_by` contains `preemption:<run>` | A preemption for that older job is stopping its victims; a job submitted after it waits until they are gone when admitting it would leave the older job unable to fit. | Wait; the hold ends when the victims are gone, or after the five-second stop bound. |
| status `interrupted`, reason `preemption-reclaim-failed` | The check was preempted, but a resource backend could not stop, measure, or remove what that attempt held, so it was not requeued. Its resource receipt keeps the failed events. | Read `agc show` and the log, resolve what kept the resource, such as a populated cgroup leaf, and submit the check again. |
| `AGCoord: incident: the cancel of <victim> for the preemption requested by <run> failed (…); the attempt was reclaimed cleanly afterwards, so <victim> is requeued` in a check's log and the broker's diagnostics | Stopping a preempted check gave up waiting for its cgroup to empty, but the group emptied before it was removed, so nothing was left behind and the check was requeued. | Nothing for this row; if it recurs, find what keeps the check's processes alive after a kill. |
| `blocked_by` contains `backoff:<pool>` | The pool has room for the job, but is in [capacity backoff](coordinator.md#capacity-backoff) after a start-wait timeout and takes no new placements until the backoff ends. The job keeps waiting for local capacity, another pool, or the end of the backoff. | Wait, or run `agc pool reset <pool>` to end the backoff at once; `overflow_pools` in `agc --json list` shows `capacity_backoff.until`. |
| `blocked_by` contains `excluded-pool:<pool>` | A placement of the job on the pool [failed before start](coordinator.md#overflow-pools) (executor exit `123`), so the job is never placed there again. It keeps waiting for this machine or another pool it may use; when none remains it ends `interrupted` (`overflow-not-started`) and its log names the excluded pools. | Read the job's log for the executor's error. Once the pool is fixed for such jobs, `agc pool reset <pool>` lifts every job's exclusion from it. |
| `blocked_by` contains `budget:<pool>` | The pool has room for the job, but its worst-case reservation (claimed CPUs for the pool's `max_start_wait` plus `max_runtime`) does not fit what is left of the pool's daily budget. The job keeps waiting for local capacity or for budget to return. A claim this machine can hold but whose reservation is larger than the pool's whole daily budget shows this whenever it waits, because no budget day can ever place it there. | Wait: reservations of jobs that end are returned, and the budget day rolls over at `rollover_utc`; `overflow_pools` in `agc --json list` shows `remaining_cpu_hours`. If the reservation exceeds the pool's whole `cpu_hours_per_day`, waiting never helps that pool: lower the claim or `max_start_wait`, or raise the budget. |
| `overflow pool <name> can never hold this claim: it reserves N CPU-hours (…), more than the pool's daily budget of M CPU-hours` | Submission refused: this machine or `--runtime` rules out every other runtime, and the claim's worst-case reservation exceeds the pool's whole daily budget, so it could never be placed. Nothing was queued. | Lower the CPU claim, allow a runtime that can hold it, or raise the pool's `budget` (or shorten its `max_start_wait`/`max_runtime`) in `config.json`. |
| A check waits with only `resource:*` in `blocked_by` while later jobs keep starting, and nothing is preempted for it | The capacity it lacks is held by work that is never preempted: lands, fulls, merges, checks submitted with `--no-preempt`, or checks already preempted twice. Nothing bounds this wait; see [the starvation gap](coordinator.md#the-starvation-gap). | Wait for that work to stop arriving, allow the job to overflow to a pool, or reduce its claim. |
| `AGCoord: incident: <victim> was still running 5 seconds after it was told to stop for the preemption requested by <run>; …` in a check's log and the broker's diagnostics | A preempted check's process group or cgroup outlived its stop, so that preemption was abandoned. The check keeps its claim until it is gone and is requeued then. | Find what keeps the group alive, such as a process that cannot be killed; the row stays `running` with `failure_reason` `preempted` until it disappears. |
| `Gate queue: lost contact with the coordinator while following <id>: …` and exit status 75 | The client could not reach a broker for five seconds after acceptance, including a spool left drained or in recovery with no broker running. The job was not cancelled and is still queued or running. | `agc wait <id>` to wait for its result and `agc log <id>` for its output. Never read 75 as a refusal or a red gate. |
| `native broker executable does not exist: /usr/libexec/agcoord/agcoord-broker; install the host package or configure native_broker.path` | No broker is installed and the configuration selects the default managed path. | Run `agc host install --user` for an unmanaged broker, or `agc host install --download` on a supported host. |
| `native broker version is unsupported: <v>` | The client and the broker are on different minor lines. | Upgrade the client with the same installer you installed it with (`pipx upgrade agcoord`, `uv tool upgrade agcoord`, or `python -m pip install -U agcoord` in the same virtual environment), check `agc --version` and `command -v agc`, and then upgrade the broker: `agc host upgrade --download` on a managed host, `agc host install --user` for a user-owned broker. |

## Landing handbacks

These arrive as a failed row. `failure_reason` is stable; the log has the detail.

| `failure_reason` | Meaning | Next action |
| --- | --- | --- |
| `gate-failed` | The gate command exited non-zero; `gate_exit_status` has the status. | Fix the code, push, and submit a new land request. |
| `stale-main` | The target moved after preflight or during the gate, or `--no-target-sync` met an advanced target. | Update the branch from the target, push, and resubmit. With target synchronization on, this normally means the target moved again during the gate. |
| `head-changed` | The source branch moved while the landing ran. | Do not push to a branch that is landing; resubmit for the new head. |
| `pr-not-ready` | The pull request is closed, a draft, on another base, or not at this head. | Fix the pull request so its head equals the local head, then resubmit. |
| `merge-error` | The pre-gate target merge conflicted; the checkout was restored and the log names the paths. | Merge the target locally, resolve, push, and resubmit. |
| `avoided-commit` | The branch, the target, or the synchronized head reaches a commit stored with `agc avoid`. | Rebuild the request as a fresh branch from the current target and resubmit. |
| `publish-failed` | The forge rejected the atomic update, or transient GitHub errors outlasted the [bounded in-lane retries](coordinator.md#transient-forge-errors-during-publication) (the log names the attempts and the last error); nothing moved unless the log says GitHub's outcome could not be confirmed. | Check `gh auth status`, branch protection (a required hosted merge queue rejects the update), and the pull request; if the outcome was unconfirmed, check whether the target already contains the head; resubmit. |
| `memory-oom` | The job exceeded its declared memory and was ended as one process group. | Raise the `memory` claim or reduce the job's footprint; the receipt's `peak` says how far over it went. |
| `resource-enforcement-failed` | A `required` binding could not be applied before user code; the launcher exited 125. | Read the receipt's events for the backend's code; fix the host or make the binding `best-effort`. |
| status `interrupted`, reason `overflow-not-started` | Overflow executors failed, or the pool's start wait ran out before the provider accepted the job (no `submitted` or `scheduled` stage), before the remote command started, across all allowed pre-start requeues (`3` returns, `4` attempts total); no verdict is claimed. | Inspect `agc log <id>` and `agc list` for the pool's `last_error`, repair the pool (and run `agc pool reset <pool>`) or resubmit with `--no-overflow`. |
| status `interrupted`, reason `overflow-start-wait-exceeded` | The pool's start wait (`max_start_wait`, default 900 seconds or `max_runtime` if shorter) expired before its executor reported the command running or the provider accepted the job (`submitted` or `scheduled`), and the stopped executor did not confirm that nothing ran (a Google Cloud executor confirms only when the provider answers its state check within 1.75 seconds, see the [stop budget](coordinator.md#stop-budget)); no verdict is claimed. After acceptance the job is requeued instead, however the executor ends. An executor that never reports `running`, such as a custom executor written before stage reports existed, always ends this way once its start wait runs out. | Read `agc log <id>` and the job's `overflow_stages` in `agc --json show <id>` to see which stage was slow; raise the pool's `max_start_wait`, make a custom executor report `running` (`CoordinatorClient.report_overflow_stage`), or resubmit with `--no-overflow`. |
| `cannot report stage <stage> to the broker: …` in a placed job's log | An overflow executor's stage report failed or was refused, for example `broker-overflow-stage-late` after the bound had passed. A `running` report is retried, and if it is never accepted the job ends without a verdict (Batch, Cloud Run) or as not started (SSH). A `submitted` report is retried up to 12 times (Batch, Cloud Run); if none is accepted, a start-wait timeout of that job counts as a pre-start failure rather than a capacity backoff. | Read the rest of the log; if the broker was unreachable, check `agc list`, then resubmit. If an older client on a managed host reports that admitted callbacks require the restricted user namespace, update to a client containing the overflow stage-reporting fix and keep the client and broker on matching release lines. |
| `AGCoord: overflow pool <name> backing off until <time> — no machine arrived within its start wait (<n> in a row)` in `agc list` | The provider accepted jobs on this pool but started no machine within `max_start_wait`, for example during a spot capacity shortage or with a CPU quota below the pool's `capacities.cpu`. The waiting jobs were requeued with nothing charged, and the pool takes no new job until the time shown ([capacity backoff](coordinator.md#capacity-backoff)). This is not a failure, and no job ends for it. | Nothing is required: jobs run locally or on another pool meanwhile. Lower the pool's `capacities.cpu` to what its quota can run, raise `max_start_wait`, or run `agc pool reset <name>` to end the backoff at once. |
| status `interrupted`, reason `overflow-executor-failed` | An overflow executor could not obtain a verdict (for example, a lost connection or preempted machine after start, or a static claim refusal); no verdict is claimed. | Read `agc log <id>` and resubmit once the cause is understood. |
| status `interrupted`, reason `broker-stopped` | The broker was stopped and the job outlived `stop_grace`, or a second stop signal arrived; no verdict is claimed. | Submit again. Publication is never interrupted. |
| status `interrupted`, reason `host-oom` | The host-wide OOM killer ended the job before it reached its own memory claim; no verdict is claimed. | Submit again once host memory pressure clears; do not raise the job's `memory` claim for this. |
| status `interrupted`, reason `worker-result-lost` | The worker vanished before it could report; no verdict is claimed. | Read the log; unless it ends with `LANDED`, submit again. |
| status `cancelled` | `agc cancel` asked for it. | Resubmit when appropriate. Publication is never cancelled. |

## Maintenance

| Command and code | Meaning | Next action |
| --- | --- | --- |
| `agc drain --reason …` | Installs a durable guard, waits for admitted work, then the owner yields. The receipt's `drain_id` is the only key that reopens the spool. | Save the ID. `--no-wait` returns after installing the guard, and `agc resume <id>` while still `draining` cancels the drain without stopping live work. Repeating `drain` returns the original receipt. |
| `agc drain` does not return while rows are queued | A drain waits for every queued and running row to reach a terminal result. | Wait, or repeat it as `agc drain --cancel-queued --reason TEXT`: running work finishes, and each row still queued ends `cancelled` with exit status 130 and the reason appended to its log. Submit those rows again after maintenance. |
| A pool or configuration update reports no live broker straight after `systemctl --user restart agcoord-broker.service` | A restarted broker takes some seconds to publish its snapshot, so a check made once can run before it. | Poll `agc --json list` for a bounded time, as the [pool update commands](overflow_ssh.md#managed-host-configuration) do, before treating the update as failed. |
| `agc resume <id>` refused with `broker-drain-id-mismatch` or `broker-drain-id-invalid` | Not the exact `drain-…` identifier the drain printed. | Use the receipt's ID; `agc list` prints it in its header while draining or drained. |
| `broker-drain-live-work` | Resume was asked on a `drained` marker while rows are still queued or running. | Inspect the spool or use guarded host recovery preserving the original drain; cancelling accepted work is not a repair workaround. |
| Normal drain marker with queued/running rows, outgoing broker dead or unable to start; earlier recovery says `normal maintenance is active; recovery cannot replace its identity` | The drain is stranded: repeating it preserves its marker but cannot progress accepted work. | Use [guarded host recovery](native_host.md#guarded-recovery-when-the-outgoing-broker-cannot-drain) with the matching client and pinned replacement. Preserve original drain metadata and both IDs; do not raw-edit the spool, prematurely resume, or cancel accepted work to bypass repair. |
| Host recovery completes with retained normal maintenance | Host proof succeeded and restored the original drain as `draining` or `drained`; submissions stay blocked. Public service status `verified` permits the owner to finish accepted work and yield. | Keep the original drain and recovery receipts. Complete intended maintenance, wait for the drain to yield, then explicitly resume its exact original ID. Host completion does not authorize an automatic resume. |
| `broker-resume-owner-live` | A broker still holds the ownership lock. | Let it exit; on a managed host, stop the service first. |
| `broker-not-draining` | Nothing to resume. | No action. |
| `agc avoid` refused with `avoid-sha-invalid` | The commit must be the full 40-character SHA. | Pass the full SHA; `--list` shows the stored set and `--remove SHA` deletes one. |
| `avoid-file-invalid`, `avoid-git-failed` | `avoid.json` beside `config.json` is unreadable, or Git could not be run in the checkout. | Restore the owner-only file, or run from a checkout. |
| `agc clear` refused with `broker-clear-live-work` | Terminal history is removed only while nothing is queued or running. | Wait, or cancel the live rows. `clear` never removes the spool or the avoided set. |
| `agc pool reset <pool>` / `broker-pool-unknown` | Clears pre-start failure state and immediately marks a configured overflow pool available; refuses names not in `overflow_pools`. | Pass a configured pool name from `agc --json list` (`overflow_pools[].name`). |

## Broker startup and the spool

| Code | Meaning | Next action |
| --- | --- | --- |
| `broker-protocol-mismatch`, or a refusal naming AGCoord 0.5.2 | The spool is below protocol 5, left by a release before 0.6.0. | Follow [migrating a pre-native spool](native_migration.md). |
| `broker-already-owned` | Another broker holds the lock; concurrent first clients race for it and the loser joins the winner. | Nothing, normally. If it persists with no live broker, inspect `broker.lock` and `broker.log` in the state directory. |
| `broker-not-running` | A command needed a live owner and found none. | Unmanaged: any `agc list` starts one. Managed: `systemctl --user status agcoord-broker.service`. |
| `broker-database-busy` | SQLite stayed locked longer than `database_timeout` (10 s by default). | Look for a stuck writer; raise `database_timeout` in `config.json` if the disk is slow. |
| `broker-config-invalid` | `config.json` has an unknown key, a non-object section, an invalid binding, or an empty `cgroup_root`. | Fix the file against the [configuration contract](coordinator.md#repository-lanes-and-resources). |
| `broker-row-invalid` naming `root-reused`; or every enforced run failing at once with `resource-enforcement-failed` and a `root-reused` prepare event; or `agc host upgrade` reporting `native-host enforcement proof ... did not retain an enforced cpu=1 receipt` | systemd recreated the delegated cgroup root, after a broker loss or after a clean stop and start, while `cgroup-v2/owner.json` still named the old root. A release before this fix abandoned that record only when a dead running row exposed it, so a clean restart left every enforced run failing. | Upgrade AGCoord and restart the broker. Startup now compares the owner record with the live root and abandons only old private recovery metadata when no recorded worker is alive; a live worker or another identity mismatch still refuses. On a release without the fix, with no run active or queued, stop the service, rename `cgroup-v2` in the state directory aside, and start it again. |
| `broker-state-invalid`, `broker-schema-invalid`, `broker-owner-metadata-invalid`, `broker-owner-lock-unavailable` | The state directory or its files are not what the broker expects. | Do not repair by hand. Check ownership and modes (`0700` directory, `0600` files), then the [native broker contract](native_broker.md#stable-refusal-envelope). |
| `native broker identity is incompatible with this client` | The selected executable is not a protocol-5 AGCoord broker of a supported line. | Point `native_broker.path` at the installed broker, or reinstall it. |

## The managed host

| Code | Meaning | Next action |
| --- | --- | --- |
| `native-host-state-invalid` | An ambient `AGCOORD_STATE_DIR`, a nondefault spool, an unsafe state directory, or a configuration that is not the managed one. | Unset the variable; the managed service owns only the default spool. For an existing user-owned spool, drain it and move it aside first. |
| `a queue already exists at …; use agc host upgrade` | `install` is for a fresh spool. | Use `agc host upgrade --download`. |
| `native-host-version-mismatch` | The bundle is not the installed client's version. | Install the matching client first; `--download` then fetches the right bundle. |
| `native-host-upgrade-downgrade-refused` | The running `agc` client is older than the active managed broker; upgrade stopped before draining. | Check `agc --version` and `command -v agc` to make sure an older copy on `PATH` was not invoked, or pass `--allow-downgrade` / follow [Normal restart and rollback](native_host.md#normal-restart-and-rollback) if downgrading intentionally. |
| `native-host-upgrade-active-identity-failed`, `native-host-upgrade-active-identity-invalid`, `native-host-upgrade-version-invalid` | The active installed broker could not report a valid, parseable version before upgrade staging or drain. | Inspect `/usr/libexec/agcoord/agcoord-broker identity --json`; if the installed broker is damaged or cannot run, use [guarded host recovery](native_host.md#guarded-recovery-when-the-outgoing-broker-cannot-drain). |
| `native-host-bundle-invalid` | A missing, oversized, symlinked, or wrongly owned file in the bundle. | Download the bundle again, or check the directory's modes (`0700`). |
| `native-host-pin-mismatch` | The bundle's broker is not the one this client was released against. | Fetch the release that matches the client. Never override the pin. |
| `native-host-unpinned-client` | A development client carries no pin, so it cannot verify a download. | Install a release client, pass a bundle path you verified yourself, or supply `--broker-sha256`. Recovery always requires a pin, even for a local bundle. |
| `native-host-pin-conflict` | `--broker-sha256` disagrees with the shipped pin. | Drop the option; a supplied digest never replaces a pin. |
| `native-host-bundle-source-conflict`, `native-host-bundle-source-missing` | Both or neither of a bundle path and `--download` (or `--user`). | Pass exactly one source. |
| `native-host-download-insecure-url`, `native-host-download-invalid-repository`, `native-host-download-unknown-adapter`, `native-host-download-digest-mismatch` | The download source or its bytes are not acceptable. | Use an `https` base URL, an `owner/name` repository, the `github` adapter; a transport digest mismatch means a corrupted or substituted download. |
| `native-host-upgrade-nested` | Host operations cannot run from an admitted job. | Run them from an ordinary shell. |
| `native-host-install-authorization-failed`, `native-host-upgrade-authorization-failed` | `sudo` could not authorize the privileged step. | Run the command in a terminal that can answer sudo; nothing was changed. |
| `…-stage-failed`, `…-activation-failed`, `…-reload-failed`, `…-start-failed`, `…-stop-failed` | The named phase failed; the receipt says what was rolled back. | Fix the cause the phase names and rerun the same command. |
| `native-host-install-incomplete`, `native-host-upgrade-incomplete` | Activation happened but verification or the enforcement proof failed; an unproved fresh service is disabled again. | Read the receipt's inner error, fix it, rerun. An upgrade's drain ID is retained; `agc resume` it only when the host is proved. |
| `agc host recover PACKAGE` or `agc host recover --download` | The outgoing managed broker is dead or cannot start, so normal drain cannot finish. Recovery stages a pinned replacement and retains queued work behind its own durable guard. | Use the exact matching client and verified replacement. A new recovery refuses live work; a running matching replacement may continue its exact guard and proof. |
| `native-host-user-live-broker` from recovery | A broker owns the spool without a matching active recovery identity/helper; recovery refuses to replace it. | Use the normal drain/upgrade flow for a working owner. A verified replacement under the exact matching guard may continue without stop or reactivation; retry the same package/helper. |
| `host-recovery-worker-live`, `host-recovery-owner-invalid`, `host-recovery-invalid` | Worker absence, spool ownership, recovery metadata, or the bound replacement/helper cannot be proven. | Resolve the stated cause without deleting the spool or changing the recovery identity. Retry the same exact verified package and helper path. |
| `host-recovery-settling` | Dead running rows have not yet settled; the enforcement proof cannot be admitted. | The command waits up to 30 seconds. If it parks, inspect the reported phase and repair before retrying. Ordinary queued work remains blocked. |
| `host-recovery-proof-failed`, `host-recovery-proof-timeout` | The bound proof did not produce a passed enforced CPU receipt within its 120-second bound. | Repair the enforcement failure and retry the same package/helper. Only a successful applied/peak receipt permits completion; an inherited normal drain is restored, not resumed. |
| `host-recovery-exhausted` | Three proof attempts have already been used across retries. | Operator repair is required. Do not delete or reset the guard, identity, or attempt budget to bypass exhaustion. |
| `native-host-recovery-incomplete` | A bounded recovery phase failed. Before completion, any established guard remains; a completion error instead reports whether its durable result could be confirmed. Service state is reported as unchanged, stopped, or stop unconfirmed. | Preserve the recovery ID and incident evidence. Inspect the durable completion receipt if the reply was lost; exact-ID completion retries return the same validated result after a committed completion, including retained original drain metadata rather than always `open`. Otherwise repair and retry the same package/helper; drain/resume cannot clear an active recovery guard. |
| `native-host-upgrade-drain-invalid` | The drain receipt the upgrade needs is missing or malformed. | Rerun `agc drain`, then the upgrade. |
| `systemctl --user stop` or `restart` does not return | A graceful stop waits for running jobs, up to `stop_grace` (600 seconds by default). | Wait, or interrupt them now with `systemctl --user kill --kill-whom=main --signal=SIGTERM agcoord-broker.service`; they end `interrupted` (`broker-stopped`). Never use a plain `systemctl kill`, which signals the jobs too. |
| `systemctl --user stop` or `restart` returns up to 60 seconds after the last job ended, and the journal shows `AGCoord: waiting up to 60 seconds before the broker exits for <n> processes still in its cgroup` | Before it exits, the managed broker waits for the processes still in its cgroup, each named with its command, because each may be an overflow executor's cleanup deleting a remote job. Once the broker exits, the unit's `KillMode=mixed` kills whatever is left. | Wait; a further stop signal does not shorten this wait. |
| `AGCoord: incident: the broker exits after waiting 60 seconds with <n> processes still in its cgroup` in the journal | A process in the broker's cgroup did not end within the 60-second wait, and systemd killed it with the unit. If it was an overflow executor's cleanup, the remote job or image it was deleting may still exist until its provider's own limit ends it. | The line names each process and its command; a cleanup's command carries the remote job's and image's names. Delete those with the provider's tools, for example `gcloud batch jobs delete` or `gcloud run jobs delete`, and `gcloud artifacts docker images delete`. A crash, a `SIGKILL`, or a shorter stop timeout can leave them without this line; the [stop budget](coordinator.md#stop-budget) says how to find them. |

## Enforced-host probe failures

The managed broker refuses to own the spool, or a required run refuses before user code, when
the host does not match the [host contract](native_host.md#configuration). The code names the
check; `journalctl -k` distinguishes a kernel refusal from an AppArmor denial.

| Code | Meaning | What to inspect |
| --- | --- | --- |
| `host-apparmor-profile-mismatch` | The service did not enter the enforced `agcoord-broker` profile. | `aa-status`; reload the profile from `/etc/apparmor.d`; `systemctl --user restart agcoord-broker.service`. |
| `host-apparmor-restriction-disabled` | `kernel.apparmor_restrict_unprivileged_userns` is not 1. | Restore the sysctl; the boundary depends on it. |
| A submitted command exits with an exec/permission error and never runs | The `agcoord-admitted` exec rule stacks `agcoord-job` at `execve`; if `agcoord-job` (or another of the seven domains) is not loaded, that transition fails closed so the command cannot start. | Confirm all seven domains (`agcoord-admitted`, `agcoord-job`, `agcoord-bwrap`, `agcoord-bwrap-child`, `agcoord-broker`, `agcoord-broker-client`, `agcoord-gate-git`) are loaded in enforce mode (`aa-status`); reload `/etc/apparmor.d/usr.libexec.agcoord.agcoord-broker` and restart the service. A partial or stale policy load is the usual cause. |
| `host-cgroup-controllers-unavailable`, `host-cgroup-mount-invalid`, `host-service-cgroup-mismatch` | CPU, memory, or PID controllers are not delegated, the mount is not read-write `nsdelegate` cgroup2, or the service's cgroup is not the configured root. | `cat /sys/fs/cgroup/user.slice/user-<uid>.slice/user@<uid>.service/cgroup.subtree_control`; compare `cgroup_root` in `config.json` with the unit's `Delegate=yes` and `DelegateSubgroup=supervisor`. |
| `host-executable-digest-mismatch`, `host-executable-identity-mismatch`, `host-executable-invalid`, `host-executable-path-mismatch` | The installed file changed, is not root-owned, or the configuration does not select it with release trust and `managed_service: true`. | Rerun `agc host install --download` or `agc host upgrade --download`; check `native_broker` in `config.json`. |
| `host-drain-required` and the other `host-drain-*` codes | Activation on an existing spool needs the exact drain receipt. | `agc drain`, keep the ID, and let the upgrade pass it. |
| `namespace-mapping-failed` | The admitted worker could not create its user namespace. | Ubuntu's unprivileged-userns restriction is meant to be bypassed only by the enforced profile; confirm the profile is loaded and the broker is the installed root-owned release. |
| `namespace-propagation-mount-failed`, `namespace-cgroup2-mount-failed-errno-N`, `namespace-cgroup2-bind-failed-errno-N` | The private cgroup2 view could not be mounted; `N` is the Linux error number. | `errno 16` (`EBUSY`) is the collision the broker handles by bind-mounting its leaf; `errno 13` (`EACCES`) points at an AppArmor denial in `journalctl -k`; `errno 1` (`EPERM`) at a missing delegation. |
| `namespace-mount-failed` | The worker-side normalization of any of the above. | Read the broker's receipt for the specific code. |

## Enforcement receipts

`agc list` summarizes each row as `admission-only`, `applied`, `partial`, `unapplied`, or
`failed`; `agc --json show <id>` has the full receipt. Events are deduplicated facts, not raw
controller output.

| Event code | Meaning | Next action |
| --- | --- | --- |
| `cpu-throttled` | The job hit its `cpu.max` quota. | Raise the `cpu` claim, or accept the throttling. |
| `pids-limit-hit` | The job reached `pids.max`. | Raise the `pids` claim, or find the process leak. |
| `memory-high-throttled`, `memory-pressure` | Memory reclaim slowed the job; not an OOM. | Raise the claim if the job needs the room. |
| `memory-max-hit`, `memory-oom` | The hard limit was reached; `memory-oom` ended the group. | Raise `memory`, or shrink the job. |
| `host-oom` | The host-wide OOM killer ended a process in the cgroup without `memory.events` `oom` firing. | Resubmit after host pressure subsides; the job's `memory` claim was not exceeded. |
| `memory-limit-impossible` | The claim cannot be honored inside the parent's limits. | Lower the claim or raise the delegated budget. |
| `swap-limit-hit`, `swap-disabled` | The swap envelope was reached, or the host has no swap. | Informational unless the job depends on swap. |
| `tmpfs-byte-limit-hit`, `tmpfs-inode-limit-hit` | The job filled its tmpfs scratch. | Raise `tmpfs` or `tmpfs_inodes`; the receipt's `peak` says what was used. |
| `storage-byte-limit-hit`, `storage-inode-limit-hit` | The job filled its project-quota scratch. | Raise the storage claims. |
| An `unapplied` event on a `best-effort` binding | The backend was unavailable; the job ran without that limit. | Fix the host if the limit matters; a `required` binding refuses instead. |
| `tmpfs-policy-incomplete`, `quota-policy-incomplete` | A scratch policy needs every one of its names declared. | Declare the complete policy the [resource contract](coordinator.md#bounded-tmpfs-scratch) lists. |

A job that declares no scratch policy receives no `TMPDIR`, `TMP`, or `TEMP` from AGCoord. A
tool that then writes to the system temporary directory is not misconfigured by AGCoord; it is
telling you the job needs a declared scratch claim.

## Everything else

The native broker's complete refusal families, including the `quota-*`, `tmpfs-*`, `io-*`,
`worker-*`, and `broker-*` codes that only appear in receipts or in `broker.log`, are frozen in
the [stable refusal envelope](native_broker.md#stable-refusal-envelope), and each resource
backend's section of the [coordinator contract](coordinator.md#repository-lanes-and-resources)
defines its own codes. If a code you see is not on this page, it is there.
