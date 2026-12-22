---
name: agcoord
description: Use agcoord (agc) to run resource-bounded local or overflow checks, size CPU/memory/tmpfs claims, and land pull requests through atomic or batched gates without direct merges.
---

# Use agcoord

1. Coordinate each check with `agc run --label "<short plain-English summary>" --resource cpu=<n> [--resource NAME=<units>] -- <command>`. Declare the CPU, memory, and scratch it needs. Never invoke `agc` recursively inside an admitted job; nested submissions are rejected when `AGCOORD_RUN_ID` is set.
2. Write human-readable labels: `--label` is required on `agc run`, `agc full`, and `agc land` and is read by humans in `agc list` and `agc tui`. Lead with a short plain-English summary of *what* is being checked or landed (for example, `--label "API unit tests"` or `--label "land #123 retry budget"`). Do **not** stuff commit SHAs, branch names, `"pre-land"` stage tags, or raw directory paths into `--label`—`KIND`, `REPO`, `BRANCH`, and `HEAD` already have separate columns, and leading boilerplate truncates the subject in narrow TUI views. Set `AGCOORD_AGENT` or pass `--agent` when you have a session or worker name.
3. Size claims from `agc --json list` (`capacities`) and `agc --json show <id>` (`resource_receipt`). Divide a job's CPU budget among concurrent tools with `agcoord-xdist` or `ChildCpuLease`.
4. Keep `agc run` commands portable so they can overflow when eligible. See [overflow guidance](references/overflow.md). To run local jobs inside the repository's unpacked `.agcoord/overflow.json` image on this machine, set `local_image = true` under `[gate]` or `[run]` in `agcoord.toml` (plus `[run] environment = [...]` for variables an image check receives) or pass `--local-image` on `agc run`, `agc full`, or `agc land` together with a bounded scratch claim (`tmpfs` or `project-quota`) for `/tmp`; pass `--no-local-image` to override `agcoord.toml` and run one job natively. `local_image` is independent of `no_overflow`, `PATH` and `HOME` always come from the image, `.git` is hidden, `AGCOORD_*` never enters, and the unpacked rootfs uses a writable cgroup-memory-accounted `overlayfs` (`$HOME`, `/var`, `/etc`, etc. count against `memory`). Add `require_capabilities = ["bwrap"]` (or `--require-capability bwrap`) for jobs invoking `/usr/bin/bwrap`, which runs inside `--local-image` on hosts opted in via `--enable-local-image-bwrap` or overflows to a capable pool.
5. Check `agc repo-config` for repository defaults from `agcoord.toml` or `[tool.agcoord]`. Where it reports them, omit what they already supply: matching `--resource` claims, and the `-- <gate>` of `agc full` and `agc land` when `[gate] command` is set (`agc run` always needs a command). Pass `--resource` to replace one claim, and fix a `repo-config-invalid` or `repo-config-resource-refused` refusal as it says instead of working around the file. `docs_command` is never selected automatically. When `[gate] environment` lists variable names, a `full` or `land` gate receives only those from your shell, and lands batch or reuse a full verdict only when those values match, so export what the gate needs under a listed name rather than relying on anything else in the shell. An `agc` without the `repo-config` subcommand ignores the file, so pass the claims and gate explicitly.
6. Land pull requests with one guarded `agc land <pr> --label "<short plain-English summary>" --resource cpu=<n> [--resource NAME=<units>] -- <gate>` request. The usual flow is focused `agc run` checks, then `agc land`. For high-risk or cross-suite changes, optionally run `agc full --label "<short plain-English summary>" --resource cpu=<n> -- <gate>` first and add `--reuse-full` to `agc land` when the head and external gate dependencies remain unchanged. See [landing and recovery](references/landing-and-recovery.md).
7. Treat exit 75 as a client stream disconnect, not a failed gate. The job was not cancelled; wait for its result with `agc wait <id>` and read its output with `agc log <id>`. Follow structured landing handbacks without rewriting commits.
8. A check can be preempted: stopped and requeued, at most twice, so that an older job can start. `agc run` keeps waiting and returns the final attempt, so never resubmit a check that is still queued or running. Pass `--no-preempt` to a check that is not safe to run twice or to restart after being killed (for example, one that can leave a stale `.git/index.lock`).
9. To submit without keeping a client running, add `--detach` to `agc run`, `agc full`, or `agc land`: it prints `AGCoord: accepted <id>` and exits 0. Later, `agc wait <id>` blocks without streaming and exits with the job's result as the submitting command would; read the output with `agc log <id>`. A client waiting for its job, or following one that runs, costs the host almost nothing, so never pause, stop, or kill a waiting or streaming `agc` client to save CPU. SIGINT on `agc run`, `agc full`, or `agc land`, with or without `--json`, cancels its job and exits 130; on `agc wait` it only ends the client.

## Making lands batch

Either opt gates into the repository's unpacked toolchain image (`[gate] local_image = true`
with `.agcoord/overflow.json` and a bounded scratch claim — `PATH`, `HOME`, `PWD`, and
`VIRTUAL_ENV` never enter the image, so lands from different worktrees and shells batch
automatically without a host gate `PATH`, and `--reuse-full` verifies the image content ID),
or for native gates build dependencies inside the gate checkout from the gated tree's lock file
on every run. Declare `[gate] environment` with only names whose values are the same for every
submitter (or `environment = []` if none are needed; native gates leave `PATH` to the host's
`gate_path` in `agc list --json`). Native and local-image lands never share a gate. Without a
declaration on a native gate the whole submitter environment is compared, so different shells or
worktrees prevent batching. Read `Not batched` in `agc show <id>` or the TUI detail while a
land waits alone. The JSON field `not_batched` gives the latest reason and names differing
variables.
