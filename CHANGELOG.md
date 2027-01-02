# Changelog

All notable user-facing changes to AGCoord are recorded here. Versions follow semantic
versioning; dates use ISO 8601.

## [Unreleased]

- New: the broker records local and overflow resource allocations with their capacities once
  per second, retaining fifteen minutes across client and broker restarts. `agc allocation-history`
  reads them without starting a broker; the TUI's utilization view draws a five-minute Braille
  capacity graph for the selected resource, with UTC time ticks, observed zero, and missing-data
  gaps. `Enter` retains full runtime details. Recording failures park the recorder without
  interrupting jobs.
  #744 — Record local and overflow allocation history in the broker and display it in the terminal.

## 0.23.0 — 2026-12-31

- **Upgrade:** crossing from 0.22.x to 0.23.0 crosses a release line, so upgrade the Python
  client and the host's broker together: a 0.22 client refuses a 0.23.0 broker, and a 0.23.0
  client refuses a 0.22 broker. Drain the running 0.22 broker with the installed 0.22 client
  (`agc drain`) until `drained`, upgrade the Python client to `agcoord==0.23.0`, then run
  `agc host upgrade --download`, which keeps the host's nested Bubblewrap setting. Existing
  spools upgrade in place when the 0.23.0 broker first starts. See
  [upgrading across release lines](docs/native_host.md#upgrading-across-release-lines).

- New: a repository can keep bad combinations out of land batches with a fast check of its own.
  When the target branch holds `.agcoord/batch-screen.json` (`command`, and `max_runtime` up to
  300 s), a batch leader runs that command on its own merge and then on the merge with each
  waiting request, in queue order, before it claims anyone. Exit status 0 lets the request join.
  Exit status 1 leaves it out and tries the next one in its place. Anything else adds nobody
  more. A request that was left out keeps its place and later gets its own gate; a refusal never
  fails a land. The command, its files and its working directory come from the target branch, and
  the merge under test is only data beside them, so a queued request cannot choose what runs. The
  host preflight and the full gate still judge every slice that is gated. `not_batched` reports
  `fast check refused this combination`, `fast check refused the leader` or `fast check gave no
  verdict`, and `agc repo-config` validates the file and prints it as `batch_screen`. Without the
  file nothing changes, and an older `agc` ignores it. See
  [fast check before a claim](docs/coordinator.md#fast-check-before-a-claim),
  [an example](docs/repository.md#keep-bad-combinations-out-of-a-batch) and
  [when it pays](docs/batch_screening.md).
  #724 — Screen each proposed batch addition with a fast repository check before claiming it.
- Fixed: `agc log` no longer ends without the command's output, and without saying so, when Cloud
  Logging shows a finished Google Cloud job's lines a few seconds late. While no line of the
  command has arrived, `overflow-gcp-batch` and `overflow-gcp-run` keep reading for up to
  three minutes, less and less often, and then print the `gcloud logging read` command
  that fetches the log later. The job's exit status does not change. A command that prints nothing
  ends up to three minutes later than before.
  #732 — A finished Google Batch check loses its whole output when Cloud Logging shows it a few
  seconds late.
- Changed: Google Cloud overflow copies watched logs at each poll and unwatched logs every
  five minutes, or at the next polls while more output is waiting. Open a log in `agc tui` or use
  `agc log --follow` at a terminal for live output. The TUI opens a running job's log at its end,
  shows its last 128 KiB, and follows new output until you scroll up. A plain `agc log` reports a
  stale copy on standard error. `CoordinatorClient.read_log` takes `growing=True` for a log that
  may still end inside a character. See [live cloud logs](docs/coordinator.md#live-cloud-logs).
  #733 — Copy a cloud job's output on demand to reduce Cloud Logging reads.
- Fixed: `pytest -n auto` in an overflow job starts as many workers as the job claims CPUs, not one
  for each processor of the remote machine. The SSH, Batch, and Cloud Run executors set
  `PYTEST_XDIST_AUTO_NUM_WORKERS` in the container unless the image or the pool sets it. See
  [pytest workers in an overflow job](docs/coordinator.md#pytest-workers-in-an-overflow-job).
  #734 — Start as many automatic pytest workers in an overflow job as it claims CPUs.
- Fixed: a stop that arrives while a Google Cloud executor is starting a `gcloud` call also ends that
  call. Before, the call could keep running after the executor had begun its cleanup.
  #742 — A stop that arrives while a command starts can leave that command running.

## 0.22.0 — 2026-12-27

- **Upgrade:** crossing from 0.21.x to 0.22.0 crosses a release line, so upgrade the Python
  client and the host's broker together: a 0.21 client refuses a 0.22.0 broker, and a 0.22.0
  client refuses a 0.21 broker. Drain the running 0.21 broker with the installed 0.21 client
  (`agc drain`) until `drained`, upgrade the Python client to `agcoord==0.22.0`, then run
  `agc host upgrade --download`, which keeps the host's nested Bubblewrap setting. Existing
  spools upgrade in place when the 0.22.0 broker first starts. See
  [upgrading across release lines](docs/native_host.md#upgrading-across-release-lines).

- Fixed: local-image `bwrap` land batching (`claim-batch`) and `agc land --reuse-full`
  (`reuse-gate` and `batch-reuse-gate`) no longer read capability and placement constraints
  from `runs.environment_json` after the broker scrubs `environment_json` to `'{}'` when a run
  starts or completes. Batch selection, post-start batch claiming, and gate-verdict reuse now
  read durable persisted `PlacementScope` records (`run_placement_scopes`) recorded at
  submission, so a `bwrap` local-image land leader claims compatible `bwrap` followers instead
  of rejecting them with `execution mode differs (local-image bwrap)` (while continuing to
  reject non-`bwrap` followers), `claim-batch` omits scrubbed leader `environment_options`
  rather than synthesizing default flags from `{}`, and `--reuse-full` reuses completed
  `bwrap` local-image `full` receipts while refusing mismatched `bwrap` vs. non-`bwrap`
  receipts. See [batching and bisecting queued lands](docs/coordinator.md#batching-and-bisecting-queued-lands),
  [reusing a full receipt as the land gate](docs/coordinator.md#reusing-a-full-receipt-as-the-land-gate),
  and [implemented scheduler and state boundary](docs/native_broker.md#implemented-scheduler-and-state-boundary).
  #720 — Fix local-image bwrap batching and reuse-full broken by reading scrubbed
  `environment_json`.

- Added: wire `agc overflow-gcp-batch` and a new `agc overflow-gcp-batch shapes` helper to
  broker-selected discrete VM shapes (`AGCOORD_PLACEMENT_SHAPE`). When the broker selects a
  concrete placement shape (anything other than synthesized `"host"`), `agc overflow-gcp-batch`
  tries that machine type first before any configured `--machine-family` / `--machine-type`
  fallbacks, and when pre-start fallback launches a different machine type, reports the actual
  launched shape back through the `overflow-stage` callback (`--shape`, `report_overflow_stage(...,
  shape=...)`) so the provider-neutral Rust broker reconciles `placement_shape`, pool bucket
  allocations (`consume`), and `budget.cpu_hours_per_day` reservations and settlement against
  the pool's declared `shapes` catalog. `agc overflow-gcp-batch shapes` emits a ready-to-merge
  provider-neutral `shapes` JSON array for `config.json` from `--machine-family`, `--spot`,
  `--max-cpu`, and `--max-memory` flags. See
  [discrete VM shape catalogs](docs/overflow_gcp.md#discrete-vm-shape-catalogs-for-csp-placement-agc-overflow-gcp-batch-shapes)
  and [constrained-placement CSP](docs/placement_csp.md).
  #706 — Wire GCP Batch executor and config helper to broker-selected discrete VM shapes.

- New: `scripts/check-conformance` (including `--validate-only`, `--coverage-only`, and a
  standalone `--broker-bundles-only` mode) and `scripts/run-python-suite` now verify via Python
  `ast` in under a second—before compiling Rust or starting `pytest-telescope`—that every scoped
  Python test referencing native-broker fixtures or helpers (`native_broker_executable`,
  `RunningCoordinator`, `coordinator` / `broker` fixtures, `CoordinatorClient`, or
  `AGCOORD_TEST_NATIVE_BROKER`, directly or through transitive helpers and fixtures) declares
  `bundles = ["broker"]` or `telescoped = false` under
  `[tool.pytest_telescope.dependency_graph.overrides]` in `pyproject.toml`. See
  [The Python suite in the gate](docs/contributing.md#the-python-suite-in-the-gate) and
  [Executable gate](docs/conformance.md#executable-gate).
  #695 — Add a fast pre-land check for tests missing a pytest-telescope broker bundle in
  `pyproject.toml`.

- Fixed: overflow executors (`agc overflow-gcp-batch`, `agc overflow-gcp-run`, and
  `agc overflow-ssh`) no longer lose a `SIGTERM` or `SIGINT` stop signal when Python delivers it
  inside an object or stream finalizer (such as `subprocess.Popen.__del__` at the end of a `gcloud`
  or container-tool call) or a generic `except Exception:` cleanup block, nor wait out an in-flight
  `gcloud` call whose pipe wait began just after the signal check. Stop requests now stay latched
  until `ignore_stop_signals()` acknowledges them in the executor's stop handler, suppress spurious
  unraisable finalizer tracebacks in the job log, and wake in-flight `gcloud` subprocess waits via
  the stop wakeup pipe so pre-start stops hand off cleanup and exit `123` within the broker's stop
  grace. See [stop budget](docs/coordinator.md#stop-budget).
  #688 — Test `test_stopping_the_executor_before_the_batch_job_runs_reports_not_started` flakes on
  10s subprocess timeout.

- Fixed: concurrent read-only broker commands (`status`, `inspect`, `snapshot`, `wait`, and
  `drain-status`, as well as `agc list`, `agc show`, and `agc log`) no longer fail transiently with
  `broker-owner-metadata-invalid` (`owner lock record has no live process; retry ownership
  inspection`) when probing an unowned spool at the same time or across an owner startup,
  replacement, or exit handoff. Read-only ownership probes now take a shared non-blocking `flock`
  on `broker.lock` so readers never masquerade as exclusive owners to one another, retry the
  bounded 250-millisecond window between exclusive lock acquisition or teardown and atomic
  `broker.owner` publication before failing closed, and re-run client preflight inspection within
  the connection timeout if a replacement owner starts mid-read. See
  [Process topology](docs/native_broker.md#process-topology) and
  [Startup ownership wait](docs/native_host.md#startup-ownership-wait).
  #684 — Concurrent reader test flakes on transient `broker-owner-metadata-invalid`.

- Added: unify local and overflow scheduling under one provider-neutral constrained-placement
  model (`native/agcoord-broker/src/placement.rs`). Each `overflow_pools` entry in `config.json`
  may now declare arbitrary named quota buckets in `capacities` (such as `family:c3d:cpu`) and
  an optional `shapes` array of execution shapes `{"name", "supply", "consume", "cost",
  "capabilities"?}`, decoupling per-job resource ceilings (`supply`) from pool-wide quota
  deductions (`consume`) so VM-per-job and discrete container pools neither require artificial
  cross-VM memory ceilings nor under-count rounded VM sizes. When `shapes` is omitted, the
  broker synthesizes a continuous pass-through `"host"` shape bounded by `capacities` and
  `max_claim`, keeping existing configurations backward compatible. Placed runs deduct the
  chosen shape's `consume` vector from pool buckets, charge `consume.cpu` (provisioned vCPUs)
  against `budget.cpu_hours_per_day` across reservation, `running`-stage lowering, and
  settlement, refuse statically unsatisfiable claims immediately with the unmatched demand,
  record `placement_shape` on placed rows in `agc --json show` and `agc --json list` (and in
  `agc show` and the TUI detail modal), and pass `AGCOORD_PLACEMENT_SHAPE=<name>` to placed
  executors. See [constrained-placement CSP](docs/placement_csp.md) and
  [overflow pools](docs/coordinator.md#overflow-pools).
  #704 — Add provider-neutral CSP placement engine, discrete pool shapes, and placement
  technical report.

- Added: queued rows report `blocked_by_options` in `agc --json show` and `agc --json list`, one
  `{"pool", "shape", "missing"}` entry for each runtime that could run the job, naming its closest
  shape and everything that must clear there; the job starts when any one entry clears. `agc show`
  and `agc tui` condense it to what every option needs and the shortest way to a start.
  `blocked_by` keeps its form. See
  [first-fit admission](docs/coordinator.md#first-fit-admission-and-preemption).
- Added: small jobs can no longer keep a wide job out of overflow pools indefinitely. The first
  queued job that was promoted, or has waited the new `config.json` setting `reserve_after`
  (default `900` seconds), and lacks only capacity reserves one `(pool, shape)`, the one whose
  running work must end first. Later jobs may not take what it needs there and report
  `reservation:<pool>:<run>`, while every other pool and this machine stay open to them. The
  holder's row shows the target in `reservation`. Local capacity is still never reserved. See
  [reserving one pool for a starving job](docs/coordinator.md#reserving-one-pool-for-a-starving-job)
  and the [technical report](docs/placement_csp.md#one-reservation-on-one-pool).
  #705 — Add DNF `blocked_by_options` reporting and single-target anti-starvation reservations for
  CSP placement.

- Fixed: `agcoord-broker host-recover-hold` (used by `agc host recover`) no longer fails transiently
  with `host-recovery-invalid: missing process group` or `host-recovery-worker-live` (`ESRCH`) when
  a process in `/proc` exits or detaches its kernel signal and process-group state (`pgrp = -1` in
  `/proc/<pid>/stat`, or `ESRCH` after reap) while worker-absence inspection scans `/proc`. Live or
  unreadable worker and process-group entries, and malformed `/proc/<pid>/stat` records, still fail
  closed. See
  [Guarded recovery when the outgoing broker cannot drain](docs/native_host.md#guarded-recovery-when-the-outgoing-broker-cannot-drain).
  #686 — Rust test `recovery_preserves_queued_work_and_guards_admission_across_restarts` flakes with
  missing process group.

- Documentation: added a dedicated technical report on adaptive land batching covering the
  group-testing objective and latency tradeoffs, the Sobel-Groll / Hwang / Ungar golden-ratio
  doubling curve, the recency-weighted pure-Laplace failure-rate estimator, worked recovery and
  flake scenarios, and operational model limits. See
  [Adaptive land batching](docs/adaptive_land_batching.md) and
  [batching and bisecting queued lands](docs/coordinator.md#batching-and-bisecting-queued-lands).
  #707 — Add educational technical report for adaptive land batching in
  `docs/adaptive_land_batching.md`.

## 0.21.1 — 2026-12-26

- **Upgrade:** 0.21.1 stays on the 0.21 release line: a 0.21.1 client works with a 0.21.0 broker,
  and a 0.21.0 client with a 0.21.1 broker. On a 0.21.0 host, upgrade the Python client to
  `agcoord==0.21.1` with the installer it came from and run `agc host upgrade --download` to pick
  up the broker's adaptive land batching changes; see
  [upgrading within a release line](docs/native_host.md#upgrading-within-a-release-line). On a
  0.20.x host, drain first with the installed 0.20 client (`agc drain`), upgrade the client, then
  run `agc host upgrade --download`; see
  [upgrading across release lines](docs/native_host.md#upgrading-across-release-lines).

- Fixed: old gate failures no longer pin adaptive land batching to `B = 1` or `B = 2`. The
  failure-rate estimate now halves a failure's weight every 8 gate-bearing lands instead of
  counting each of the last 4096 in full, so a repository recovers from an outage within tens of
  clean lands rather than hundreds or thousands. Clean streaks still grow `B`, up to
  `2^23 = 8,388,608` (the streak scan stops at `1 << 24` outcomes) before any
  `land_max_batch_size` cap.
- Changed: there is no cold start any more. A new repository begins at `B = 1` instead of `4` and
  earns `2` after one passed gate, `4` after three, and `8` after seven, and any fresh gate failure
  drops the next batch to `B = 1`.
- Fixed: adaptive land batching reads gate outcomes in the order they finished, not the order they
  were submitted, so promoted lands that passed earlier no longer hide a later failure.
  #699 — Weight adaptive land batch failure estimates by recency. See
  [batching and bisecting queued lands](docs/coordinator.md#batching-and-bisecting-queued-lands).

- Documentation: the Google Cloud overflow guide now explains how to inspect and raise the
  Compute Engine quotas that limit concurrent Batch VMs (project-wide CPUs, regional and VM-family
  CPUs, external IP addresses, and instances), what to do when Google grants only part of a request
  or denies it, and how to size a pool from the granted limits. See
  [Scale Batch quotas manually](docs/overflow_gcp.md#scale-batch-quotas-manually).
  #701 — Document manual GCP Batch quota scaling across all-regions CPUs, VM families, external
  IPs, and instances.

## 0.21.0 — 2026-12-26

- **Upgrade:** crossing from 0.20.x to 0.21.0 crosses a release line, so upgrade the Python
  client and the host's broker together: a 0.20 client refuses a 0.21.0 broker, and a 0.21.0
  client refuses a 0.20 broker. Drain the running 0.20 broker with the installed 0.20 client
  (`agc drain`) until `drained`, upgrade the Python client to `agcoord==0.21.0`, then run
  `agc host upgrade --download`, which keeps the host's nested Bubblewrap setting. Existing
  spools upgrade in place when the 0.21.0 broker first starts. See
  [upgrading across release lines](docs/native_host.md#upgrading-across-release-lines).

- Fixed: a promoted run (`agc promote <run-id>`, whether `land`, `full`, or `check`) now waives
  `preempt_after` once its non-capacity blockers clear and may immediately preempt running local
  `check` jobs behind it in queue order—including older unpromoted checks submitted before it and
  checks promoted after it—without reserving or holding back capacity, so a promoted wide `land`
  no longer waits for hours behind back-to-back older checks. Victim selection now orders eligible
  checks by lowest priority tier first (unpromoted checks before later-promoted checks, and
  later-promoted before earlier-promoted) and within a tier by youngest running attempt first
  (`started_at` descending, then submission `sequence` descending) to minimize wasted work in
  flight, sparing unnecessary victims in reverse order so the stopped set stays minimal. Stopped
  checks return to the queue at their original sequence; unpromoted queues behave unchanged, and
  `land`, `full`, `merge`, overflow-placed jobs, `--no-preempt` checks, checks already preempted
  twice, and earlier-promoted checks are still never stopped. See
  [first-fit admission and preemption](docs/coordinator.md#first-fit-admission-and-preemption),
  [promoting a queued run](docs/coordinator.md#promoting-a-queued-run), and
  [the starvation gap](docs/coordinator.md#the-starvation-gap).
  #692 — A promoted land still waits for hours behind older checks, because it may not stop them
  and nothing is held for it.

- Fixed: `agc list`, `agc --json list`, and `agc tui` no longer fail with `returned oversized
  output` when many runs are queued. The client now reads the snapshot through a broker subprocess
  with no size limit, so every row and field is returned, and it no longer computes an oversized
  answer twice or holds up the broker's scheduling thread while doing so. The broker also does less
  repeated work for each queued row. See
  [observation and cancellation](docs/coordinator.md#observation-and-cancellation).
  #689 — `agc list` and `agc tui` fail with `oversized output` when a few hundred runs are queued.

- Fixed: a placed job that ends no longer deletes the toolchain image that a local-image job, a
  local-image land, or `agc image prepare` has just built and is about to unpack, which failed with
  `export: … No such image` and, after three attempts, exit status `125`. Local-image
  jobs, including local-image gates, and `agc image prepare` now hold the images lock that placed
  jobs hold, from before the build until the export is over. `agc land --reuse-full` with a local
  image holds it only while it resolves the image's content ID. Waiting for a placed job that is
  removing images is bounded at 15 minutes and reported as step `wait`. When that lock cannot be
  opened, nothing is built unprotected: a preparation fails at step `wait`, `--reuse-full` runs the
  gate instead, and an overflow executor, which used to build anyway, fails as not started. See
  [Images and build cache on this machine](docs/coordinator.md#images-and-build-cache-on-this-machine).
  #691 — A landing in the local image fails with "No such image" because a placed job's clean-up
  deletes the toolchain before its export.

- Fixed: `agc overflow-gcp-batch` machine fallback now treats a "not found" answer from
  `gcloud batch tasks describe` (including `Could not fetch resource: Resource "..." was not
  found.` as well as `NOT_FOUND`) as proof that the task never started when the cancelled (or
  failed) job's own status independently proves it never left `QUEUED` (a final `CANCELLED` or
  `FAILED` state, readable `statusEvents` showing `QUEUED` with no `SCHEDULED`, `RUNNING`,
  `SUCCEEDED`, or `ASSIGNED` event, no non-zero `runDuration`, no allocated instances, and no
  unexpected or executed task-group counts), so the next machine type is submitted instead of
  stopping with exit status `125`. Any other task-read failure (permission denied, timeouts,
  invalid JSON, transient errors), or a "not found" task whose job status does not prove it
  never left `QUEUED`, still ends the attempt without a verdict (exit status `125`) and submits
  nothing so the command can never run twice. See
  [GCP Batch machine types and fallback](docs/coordinator.md#gcp-batch-machine-types-and-fallback).
  #687 — GCP Batch machine fallback stops with exit 125 when the cancelled job's task was never
  created.

- Fixed: `agc overflow-gcp-batch` (and the shared Cloud Logging relay used by `agc overflow-gcp-run`)
  now drains a finished job's complete output under its own three-minute budget (30-second
  per-request timeouts and bounded retries) before collecting optional memory telemetry under a
  separate five-second budget, so a slow or timed-out memory reading never skips or truncates
  command output. `LogRelay` now fetches bounded pages (`--limit=500`) and advances its timestamp
  cursor page by page when live reads fall behind (keeping received pages across transient errors
  without dropping or duplicating lines), surfaces transient live log-read failures in the job log
  at least once, and prints the exact manual `gcloud logging read` command when output still cannot
  be read after retries. On measured Batch jobs, structured `agcoord_preparation` records are
  extracted directly from already-relayed `batch_task_logs` entries first (avoiding a slow second
  query), and fallback preparation lookups use a lighter indexed-label filter with bounded retries
  (30-second requests) before concluding no command verdict. The broker's post-`command-finished`
  collection grace is raised from 30 seconds to four minutes to accommodate multi-minute log drains,
  and it now covers every executor that drains output: both Batch (measured or not) and Cloud Run
  report `command-finished` with the command's exit status before draining, the broker keeps that
  verdict with the live placement for any placed attempt reported running, and the output is still
  drained (with optional memory telemetry skipped) when the broker refuses or misses the report.
  A finished job's output is also drained when the broker never accepted that the job was running;
  that run ends without a verdict (exit status 125), even when its command completed.
  Existing spools gain the placement's verdict columns in place.
  See [GCP Batch executor](docs/coordinator.md#gcp-batch-executor) and
  [overflow claims](docs/coordinator.md#overflow-claims).
  #675 — Read the whole output of a finished Google Batch check, so that a real test failure does
  not look like a broken machine.

- New: repositories can declare `[gate] host_preflight_command` in `agcoord.toml` (or
  `[tool.agcoord.gate]` in `pyproject.toml`, and `host_preflight_command=` in
  `CoordinatorClient.submit_land`) to run an opt-in, forge-neutral host-side pre-publish hook
  on `agc land`. The hook executes on the host gate checkout (with `.git`, normal host
  credentials, `AGCOORD_RUN_ID`, `AGCOORD_RUN_KIND`, `AGCOORD_STATE_DIR`, and
  `AGCOORD_BATCH_ATTRIBUTION_FILE` for multi-PR slices) **before** `--reuse-full` substitution
  or the isolated `--local-image` / overflow / native gate command, failing fast before spending
  container gate time while keeping the isolated gate container completely free of `.git` and
  host credentials. Non-zero exit prevents publication with `failure_reason =
  "host-preflight-failed"`, integrates with cross-worktree land batching (`batch_slice`,
  bisection, and `AGCOORD_BATCH_ATTRIBUTION_FILE` culprit eviction), and still executes on
  `--reuse-full` lands so pull-request metadata changes after `agc full` are always checked.
  Repositories without `host_preflight_command` see zero behavior change; submitting one to an
  older broker refuses as `broker-host-preflight-unsupported`. See
  [host-side land preflight hook](docs/coordinator.md#host-side-land-preflight-hook).
  #665 — Add opt-in host-side pre-publish hook for `--local-image` and overflow land gates.
- **Changed:** every `check`, `full`, and `land` that runs on this machine now has a time limit, so
  a command that hangs can no longer hold its worktree, its claims, and its repository's lands for
  good. The default is one hour (`3600` seconds) for a check and three hours (`10800` seconds) for
  a full gate or a land. The broker stops the whole process group of a job that reaches its limit,
  releases its claims, and ends it `failed` with exit status `124` and the new
  `failure_reason=runtime-exceeded`. **Raise the limit before upgrading if you have longer jobs:**
  pass `--max-runtime SECONDS` to `agc run`, `agc full`, or `agc land`, set `max_runtime` in
  `[run]` or `[gate]` of `agcoord.toml`, or set `"max_runtime": {"run": …, "gate": …}` in the
  host's `config.json`. Earlier clients refuse either file with the new key, and earlier brokers
  refuse such a `config.json`, so add it after upgrading them. A land that is publishing is never stopped, each gate of a land batch has
  the whole limit, and a job in an overflow pool still follows the pool's `max_runtime`. Existing
  spools upgrade in place, and their live jobs get the host's defaults. See
  [maximum runtime on this machine](docs/coordinator.md#maximum-runtime-on-this-machine).
  #671 — Give jobs on this machine a time limit.
- New: `agc list` shows a running job that has written no output for ten minutes or longer as
  `running (no output for 12m)`, `agc show` says so in its status line, and `agc tui` marks it
  `running !`. The new `output_age_seconds` field in the JSON output has the time for every running
  job, and `max_runtime` its time limit.
  #671 — Point out running jobs that have gone silent.
- Fixed: a land whose own worktree is still busy with a check or a full gate no longer holds up the
  repository's other lands. Later lands of other worktrees and branches pass it; it keeps its place
  and is the next land once its worktree is free. See
  [lands and busy worktrees](docs/coordinator.md#lands-and-busy-worktrees).
  #671 — Let lands pass one that waits only for its own worktree.
- Changed: adaptive land batch sizing now picks each power-of-two batch size from the exact
  deductive binary-splitting golden-ratio curve (double from `B/2` to `B` while
  `p < 1 - phi^(-2/B)`), instead of three hardcoded failure-rate cutoffs over the last 16 runs. The
  failure rate is a multi-horizon estimate over the repository's gate-bearing `land` outcomes in
  submission order: the largest of `1 / (max(4, s) + 2)` for the current clean streak `s` and
  `(j + 1) / (max(4, d_j) + 2)` for the `j`-th most recent gate failure at age `d_j` within the last
  4096 outcomes. One gate failure after any clean streak drops `B` to `2` at once, a second within
  four outcomes drops it to `1`, and clean streaks double `B` again (`16` clean outcomes earn `16`,
  `4256` earn `4096`, and so on, without an upper bound). Fewer than four outcomes still use
  `B = 4`, and a `runtime-exceeded` gate counts as a gate failure. `land_max_batch_size` in
  `config.json` no longer stops at `1024`: it accepts any positive signed 64-bit integer, or `null`
  for no configured ceiling (batches are then bounded only by the curve and the queue), still
  defaults to `8`, and `1` still disables batching. Earlier brokers and clients refuse `null` and
  values above `1024`, so set them only after upgrading both. In the Python API,
  `BrokerConfig.land_max_batch_size` is now `8` when the key is omitted and `None` only for an
  explicit `null`. See
  [batching and bisecting queued lands](docs/coordinator.md#batching-and-bisecting-queued-lands).
  #674 — Adaptive golden-ratio doubling curve and unbounded ceiling for land batch sizing.
- Fixed: overflow executors (`agc overflow-ssh`, `agc overflow-gcp-batch`, and
  `agc overflow-gcp-run`) no longer abort with a `FileNotFoundError` traceback and exit status 1
  when a temporary untracked file (such as Git's `.merge_file_XXXXXX` during a concurrent merge
  or `git show --remerge-diff`) disappears between listing the working tree and writing the
  image build context. Vanished untracked files are omitted cleanly and the check runs. A
  tracked file that disappears at that moment is treated like one deleted before the listing:
  omitted for an ordinary working-tree check, and reported in one sentence naming the missing
  tracked file when the run is bound to an exact head. Any build-context read or packaging error
  (including unreadable files and missing exact-head tracked files) now exits `122`
  (`EXIT_BUILD_CONTEXT_FAILED`) and ends the row `interrupted` with exit status `125` and
  `failure_reason=overflow-build-context-failed` without counting against pool availability or
  looking like a failed test. See
  [repository opt-in and the job image](docs/coordinator.md#repository-opt-in-and-the-job-image).
  #670 — Keep a remote check alive when a temporary file disappears while its build context is
  written.
- Fixed: native broker commands that require a serving owner (`snapshot`, `submit`, and live
  mutations and worker callbacks) now refuse a `phase=starting` owner record with
  `broker-starting` before opening SQLite, matching ordinary `inspect`, so callers cannot treat
  a newly bound socket as serving before `phase=serving` is published.
  #669 — Refuse ordinary broker commands until `phase=serving` is published.

## 0.20.0 — 2026-12-24

- **Upgrade:** crossing from 0.19.x to 0.20.0 crosses a release line, so upgrade the Python
  client and the host's broker together: a 0.19 client refuses a 0.20.0 broker, and a 0.20.0
  client refuses a 0.19 broker. Drain the running 0.19 broker with the installed 0.19 client
  (`agc drain`) until `drained`, upgrade the Python client to `agcoord==0.20.0`, then run
  `agc host upgrade --download`, which keeps the host's nested Bubblewrap setting. Existing
  spools upgrade in place when the 0.20.0 broker first starts. See
  [upgrading across release lines](docs/native_host.md#upgrading-across-release-lines).

- New: `agc promote <run-id>` moves one queued run ahead of every queued run that was not
  promoted before it, without cancelling queued work or stopping a running job. The promoted run
  still waits for its repository lane, active land barriers, and capacity, and submissions stay
  first in, first out by default. Runs that are not queued are refused. The new nullable
  `promoted_at` field in `agc show --json` and `agc list --json` records the promotion across
  broker restarts, and `agc list`, `agc show`, and `agc tui` mark promoted runs. Existing spools
  upgrade in place. The running broker must support the command; an older one is refused as
  `broker-promotion-unsupported`. See
  [promoting a queued run](docs/coordinator.md#promoting-a-queued-run).
  #666 — Add operator queue promotion (`agc promote`) for queued runs.
- New: `agc overflow-gcp-batch` sizes a job's machine from a Compute Engine machine family and
  tries machine types in order. `--machine-family FAMILY` (for example `c3d-highcpu`, or the
  series `c3d`) gives each job the family's smallest predefined machine type that holds its CPU
  and memory claims, from the exact shapes Compute Engine lists for the `e2`, `n2`, `n2d`,
  `n4`, `c2d`, `c3`, `c3d`, `c4`, `c4d`, `t2d`, and `t2a` series. `--machine-type` and
  `--machine-family` are repeatable and tried in the order given, and `--fallback-auto` ends
  the list with Batch's own choice. The job's image is pushed once; a machine type that Batch
  refuses, that is out of stock (`ZONE_RESOURCE_POOL_EXHAUSTED`), whose family CPU quota is
  exhausted (`CPUS_PER_VM_FAMILY`, `C3_CPUS`, and the like), whose job fails before it starts,
  or that starts no machine within `--fallback-wait` seconds (default 180) gives way to the
  next. A waiting Batch job is cancelled first, and only when the cancelled job's whole
  history (run duration, status events, and its task's state and executions) shows that its
  task never started is it deleted and the next machine type submitted. A cancelled job that
  did start, or whose history cannot be read, ends the attempt without a verdict (exit 125)
  and nothing more is submitted, so the command never runs twice. `t2a` machines are Arm, and
  `n4`, `c4`, and `c4d` boot only from Hyperdisk volumes; check both in your project before
  listing them. An unset or single `--machine-type` behaves as before; a
  repeated `--machine-type`, of which only the last one used to count, is now such a list. An
  unknown family, a malformed machine type, and a job that no listed family holds are refused
  before anything is built. A pool that names a family needs that family's regional CPU quota
  as well as `CPUS_ALL_REGIONS`. See
  [GCP Batch machine types and fallback](docs/coordinator.md#gcp-batch-machine-types-and-fallback).
  #664 — Support machine-family sizing and ordered machine-type fallback in
  `overflow-gcp-batch`.

## 0.19.0 — 2026-12-23

- **Upgrade:** crossing from 0.18.x to 0.19.0 crosses a release line, so upgrade the Python
  client and the host's broker together: a 0.18 client refuses a 0.19.0 broker, and a 0.19.0
  client refuses a 0.18 broker. Drain the running 0.18 broker with the installed 0.18 client
  (`agc drain`) until `drained`, upgrade the Python client to `agcoord==0.19.0`, then run
  `agc host upgrade --download`, which keeps the host's nested Bubblewrap setting. See
  [upgrading across release lines](docs/native_host.md#upgrading-across-release-lines).

- New: a `--local-image` `run`, `full`, or `land` job now reaches the Google Cloud result cache
  with the workstation's result-cache client key, as a native job already does. Whenever a
  native job on the machine would receive `GOOGLE_APPLICATION_CREDENTIALS`, the one key file is
  bound read-only at the fixed path `/run/agcoord/result-cache-client.json` inside the image and
  the variable names that path; the key's host path, `~/.config`, and the home directory stay
  out of the sandbox. `/run/agcoord` is a read-only `tmpfs` holding only what AGCoord provides:
  the key and, in the gate of a multi-PR `land` batch, the writable failure-attribution file
  beside it. A job can neither change, replace, nor remove the key, nor add a file. A key path that is a symbolic link or not a regular
  file is refused (`local-image-unavailable`, step `enter`), a workstation without the key gets
  neither the mount nor the variable, a value the submitter sets is kept and never mounted, and
  land batching is unaffected because the path is the same for every submitter, so the mounted
  key is not part of the gate environment comparison. `agcoord-image`
  takes the file through its new `--result-cache-credentials` option. See
  [the key inside a local image](docs/coordinator.md#the-result-cache-key-inside-a-local-image).
  #647 — Mount read-only workstation `result-cache-client.json` inside `--local-image` jobs.
- New: the gate of a multi-PR `agc land --local-image` batch now receives
  `AGCOORD_BATCH_ATTRIBUTION_FILE`, always as `/run/agcoord/batch-attribution.json`, so a test
  runner inside the image can name the failure's causes and AGCoord evicts the blamed pull request
  instead of bisecting the batch. The gate can write this one file in place but cannot remove or
  replace it or add others beside it, and no other `AGCOORD_*` variable or host path enters the
  image. A missing, invalid, or oversized receipt falls back to bisection as for native gates.
  Upgrade the native host together with the client: an older installed `agcoord-image` runs the
  gate without the file. See
  [batching and bisecting queued lands](docs/coordinator.md#batching-and-bisecting-queued-lands).
  #648 — Expose the batch attribution file inside `--local-image` land gates.
- New: `.agcoord/overflow.json` now accepts an optional strict boolean `"read_only_rootfs"` key
  (`false` by default) for `--local-image` containers, propagated as `--read-only-rootfs` to
  `agcoord-image` and `agcoord-image-bwrap` (and supported in the unmanaged Bubblewrap fallback).
  When `"read_only_rootfs": true` is configured, `--local-image` remounts `/` (and `/usr` under
  `--bwrap`) read-only (`ro` in `/proc/mounts`, `EROFS` on writes, unlinks, and renames under `/`,
  `/opt`, `/usr`, `/usr/local`, and `/etc` while keeping image binaries executable), mounts a
  separate per-run writable `/var/tmp` directory (`01777`) from the job's memory-cgroup-accounted
  pivot `tmpfs`, and mounts non-excluded `$HOME` writable as a single-level copy-up `overlayfs`
  over the unpacked rootfs `$HOME` (preserving Dockerfile-shipped dotfiles without mutating the
  image store) or a fresh `0755` directory when absent. See
  [running local jobs in an unpacked image](docs/coordinator.md#running-local-jobs-in-an-unpacked-image-agc-run---local-image).
  #653 — Add opt-in `read_only_rootfs` support for `--local-image` containers.
- Fixed: `agcoord-image` (and `agcoord-image-bwrap`) now mount a fresh isolated `devpts`
  filesystem at `/dev/pts` (`newinstance,ptmxmode=0666,mode=0620`, `MS_NOSUID | MS_NOEXEC`) and
  create the `/dev/ptmx -> pts/ptmx` symlink, matching standard Linux container runtimes and
  `bwrap --dev /dev` so PTY workloads (`pty.openpty()`, `tmux`, interactive TUI tests) work inside
  `--local-image` jobs without exposing host PTYs. See
  [running local jobs in an unpacked image](docs/coordinator.md#running-local-jobs-in-an-unpacked-image-agc-run---local-image).
  #651 — Mount isolated `devpts` and create `/dev/ptmx` symlink in `agcoord-image`.
- Contributors: the repository's own gate and `scripts/check-conformance` now run the Python suite
  with `scripts/run-python-suite`, under `pytest-telescope`. It runs up to four test modules at
  once in Bubblewrap sandboxes and reuses a module's passed result while its declared inputs,
  including the built broker, are unchanged. Modules that need the host itself still run there
  every time, and a host without working Bubblewrap runs the whole suite as plain pytest. With
  four CPUs of one host the suite took 520 seconds with nothing cached and 192 seconds with
  nothing changed, down from 1,013. The conformance manifest is now version 4, because its
  execution contract allows four Python test workers. See
  [the Python suite in the gate](docs/contributing.md#the-python-suite-in-the-gate).
  #635 — Adopt pytest-telescope in AGCoord's gate to speed up the Python test suite.
- New: the `Release` workflow (`.github/workflows/release.yml`) now supports pre-tag
  `workflow_dispatch` runs (with optional `previous_version` and `require_pin` inputs) alongside
  `v*` tags and gates `release-candidate` assembly on a release-only
  `native-host-upgrade (ubuntu-24.04)` job (`scripts/verify-release-upgrade`), keeping ordinary
  pull-request and push `CI` runs untouched. The upgrade gate installs the previous published
  stable PyPI client and GitHub Release host bundle on Ubuntu 24.04 under
  `kernel.apparmor_restrict_unprivileged_userns=1` and `nsdelegate` cgroup v2, populates spool
  history with real jobs, runs a concurrent background `agc list` / `agcoord-broker inspect`
  poller across the upgrade window to catch concurrent WAL migration and cutover regressions,
  executes the documented cross-line or within-line upgrade to the candidate wheel and host
  bundle, and verifies active candidate identity, preserved spool history, `bwrap` runtime
  capabilities, the enforcement proof, and `--local-image --require-capability bwrap` execution.
  See [the release checklist](docs/releasing.md#release-checklist). #646 — Add release-only
  Ubuntu 24.04 real-host upgrade gate to Release workflow and release playbook.
- Fixed: `agc host upgrade` no longer reports that there is nothing to upgrade when an earlier
  upgrade installed this release but failed before the host was running again. It now reports
  `unchanged` only when the coordinator is open and the active service serves it with the
  package's broker. Otherwise it resumes the completed drain if one is still held, starts the
  service, and runs the enforcement proof, without `sudo`; if the activation itself stopped
  partway through, it runs the whole upgrade again. It refuses under an unfinished drain
  (`native-host-upgrade-drain-incomplete`) or an active guarded recovery
  (`host-recovery-required`). See
  [finishing an interrupted upgrade](docs/native_host.md#finishing-an-interrupted-upgrade). #642 —
  Finish an interrupted host upgrade instead of reporting it unchanged.
- Fixed: concurrent protocol-5 spool openers (such as `agc host upgrade` resuming a drained host
  while `agc tui` or `agc list` polls the spool in WAL mode) now serialize additive SQLite schema
  upgrades and backfills (`run_claims`, `claim_samples`, `run_preemptions`, `land_batches`,
  overflow tables and stage columns, local-image and gate-environment tables, snapshot indexes,
  and placement-scope backfills) under `BEGIN IMMEDIATE` with a post-lock re-check while keeping
  steady-state reads lock-free and deferring schema-shape refusals to the consistent locked
  snapshot, preventing `table run_claims already exists`, duplicate-column races, and torn
  pre-check errors, while unifying local-image SQLite busy/locked classification under
  `broker-database-busy`. #641 — Serialize concurrent SQLite schema migrations under
  `BEGIN IMMEDIATE`.
- Fixed: an unmanaged broker on a host with AGCoord installed no longer probes or runs the
  host's `/usr/libexec/agcoord/agcoord-image` or `agcoord-image-bwrap`. It previously refused
  `--local-image` with `local-image-userns-unavailable` whenever the installed entrypoint
  could not enter user namespaces from its context (for example inside an admitted job), even
  when its own `bwrap` runtime worked. A host-managed broker now also never falls back to the
  user-namespace runtime when its installed `agcoord-image` is missing or fails its probe:
  `agcoord-broker submit --local-image` refuses with `local-image-userns-unavailable` even when
  the host's own `bwrap` provides `userns`, and it no longer advertises nested `bwrap` it cannot
  enter. An unmanaged broker's `--local-image` jobs never use nested `bwrap`. See
  [the local-image entrypoints](docs/native_host.md).
- New: with `--json`, a client's refusal of a broker on another release line now carries the stable
  code `broker-release-line-unsupported`. Which brokers a client accepts is unchanged.
  #662 — Let the Python suite gate a new release line on a host still running the previous one.
- Contributors: `scripts/run-python-suite`, and so the default gate and
  `scripts/check-conformance`, now passes on a release commit that starts a new release line while
  the host's broker is still on the previous one. The runner cannot lease workers from that broker,
  so it runs one test module at a time, within any CPU claim. Any other lease failure still refuses
  the suite. See [the Python suite in the gate](docs/contributing.md#the-python-suite-in-the-gate).
  #662 — Let the Python suite gate a new release line on a host still running the previous one.

## 0.18.0 — 2026-12-22

- **Upgrade:** crossing from 0.17.x to 0.18.0 crosses a release line: drain the running 0.17
  broker with the installed 0.17 client (`agc drain`) until `drained`, upgrade the Python
  client to `agcoord==0.18.0`, then run `agc host upgrade --download` (passing
  `--enable-local-image-bwrap` only if opting into nested Bubblewrap inside `--local-image`
  jobs). See [upgrading across release lines](docs/native_host.md#upgrading-across-release-lines).

- New: `--local-image` jobs now enter via AGCoord's dedicated static Rust binary
  (`/usr/libexec/agcoord/agcoord-image`) with an always-on writable memory-accounted `overlayfs`
  (`userxattr` backed by cgroup-v2-accounted `tmpfs`), allowing writes to `$HOME`, `/var`,
  `/etc`, and `/opt` under the job's `memory` limit (triggering kernel `memory-oom` when
  exceeded) without exposing raw `userns` (`unshare -U` stays denied) or nested `bwrap` by
  default. Add a distinct `"bwrap"` capability across local, `--local-image`, and overflow
  runtimes (`"privileged": true` and `"userns"` pools automatically imply `"bwrap"`), opt-in
  host controls `agc host install --enable-local-image-bwrap` and
  `agc host upgrade --enable-local-image-bwrap` / `--disable-local-image-bwrap` (preserving
  opt-in state on plain upgrades), separate reproducibly built static `bubblewrap` `0.13.1`
  bundling under `/usr/libexec/agcoord/nested-bwrap/usr/bin/bwrap` with separate
  `BWRAP_LICENSE` attribution in `/usr/share/doc/agcoord/`, kernel VFS immutability on `/usr`
  and `/usr/bin` when nested `bwrap` is active (`EROFS`/`EBUSY` on overwrite/unlink/rename while
  keeping `/usr/local`, `$HOME`, `/var`, and `/workspace` writable), and updated AppArmor policy
  domains (`9` base enforce domains by default, `11` when opted in). #632 — Add opt-in nested
  `bwrap` and writable memory-accounted overlay for local-image jobs.
- New: repositories can declare named caches in `.agcoord/overflow.json`
  (`"caches": ["pip", ...]`) mounted writable at `/cache/NAME` for local-image jobs and created
  as empty writable `/cache/NAME` directories in overflow containers (including images with a
  non-root `USER`). Local-image caches live under `<state_dir>/caches/<repo_key>/<name>` owned
  by AGCoord, shared across worktrees, `full`, and `land` of the same repository and strictly
  isolated between repositories, with symlink-confined `/cache` mounts, live process/lease
  protection, LRU eviction enforcing `cache_store_limit` in `caches.json` (20 GiB default) and
  the 89% disk fullness bound, and `agc cache list` / `agc cache remove` management commands.
  #630 — Add per-repository named caches (`/cache/NAME`) for local-image and overflow jobs.
- New: while one admitted local-image job for a repository is still preparing its image (before
  reporting `prepared`, `enter`, or `unavailable`), subsequent local-image jobs for that same
  repository on this machine remain `queued` without holding CPU, memory, or scratch claims.
  `agc list`, `agc show`, `--json`, and `agc tui` report the wait (`local-image-prepare:<run_id>`
  in `blocked_by`, `queued (image prepare)` in formatted status output). Unrelated repositories
  and native jobs continue scheduling normally, and overflow-eligible local-image jobs can still
  overflow to an available pool while local prepares. As soon as preparation finishes (even while
  the preparing job's command is still running), fails, is cancelled, is preempted, or the worker
  dies, waiting jobs become eligible to schedule immediately and are never stranded. #629 — Keep
  local-image jobs queued without holding claims while another job prepares the image.
- New: `agcoord.toml` (and `[tool.agcoord]` in `pyproject.toml`) now supports
  `local_image = true|false` under `[gate]` and `[run]`, plus `[run] environment = [...]` for
  submitter variables forwarded into local-image checks (`PATH` and `HOME` still come from the
  image even if listed, and `AGCOORD_*` never leaks into the image). `agc repo-config` displays
  the new keys in both text and `--json` output, and `no_overflow` remains independent of
  `local_image` so overflow pools stay eligible when busy (with overflow-placed runs reporting
  `local_image: false` and `Execution: overflow (<pool>)`). `agc run`, `agc full`, and
  `agc land` accept mutually exclusive `--local-image` and `--no-local-image` overrides and
  refuse missing/invalid `.agcoord/overflow.json`, missing bounded scratch claims, missing
  local `userns`, or older brokers (`broker-local-image-unsupported`). When opted in, `agc full`
  and `agc land` gates (including every batch and bisection step) run inside the repository's
  unpacked image resolved from the exact tree being gated — so a batch modifying
  `.agcoord/Dockerfile` runs in the changed image — while the land worker itself stays native
  for Git and forge credentials. Queued local-image lands batch whenever their declared
  `[gate] environment` values match (excluding `PATH` and `HOME`), even across submitters with
  different `PATH`, `PWD`, and `VIRTUAL_ENV`, without needing a host gate `PATH`; native and
  local-image lands never share a gate (`execution mode differs (local image vs native)`).
  Gate receipts record the image content ID (`local_image_id`), and `--reuse-full` requires a
  matching image ID and execution mode in addition to head, command, and declared environment.
  #628 — Add `local_image` in `agcoord.toml` and run `full` and `land` gates in the image so
  lands batch.
- New: `agc run --local-image` runs a local check on this machine inside the unpacked copy of the
  repository's declared toolchain image (`.agcoord/overflow.json`) using `/usr/bin/bwrap`,
  reusing the image store with in-use tracking for the job's lifetime. The unpacked rootfs is
  mounted read-only at `/` (outside `/workspace` and `/tmp`), the checkout is writable at
  `/workspace` with `.git` hidden, the job's bounded scratch is bound at `/tmp`
  (`TMPDIR`/`TMP`/`TEMP=/tmp`), `PATH` and `HOME` always come from the image, and no `AGCOORD_*`
  variables or broker control socket are exposed inside the image. Missing scratch claims,
  missing/invalid `.agcoord/overflow.json`, and older brokers without local-image support are
  refused cleanly. Failed image preparation or entry retries up to 3 times within 15 minutes and
  then ends `failed` with exit 125, `failure_reason=local-image-unavailable`, and an
  `AGCoord: incident:` line naming the failing step in both the job log and broker journal without
  falling back to native execution (while a job's own exit 125 inside the image is not
  misclassified). `agc show`, `--json`, and `agc tui` report native vs local-image execution and
  the image content ID. See
  [Running local jobs in an unpacked image](docs/coordinator.md#running-local-jobs-in-an-unpacked-image-agc-run---local-image).
- Overflow learning keeps preparation evidence separate from command verdicts, so a
  carried exit 123 never triggers measurement fallback. Optional telemetry errors preserve
  completed verdicts. Declaration caches distinguish executor environments, destination
  cooldowns wake waiting rows, and package probes have bounded process-group lifetimes.
  Measured SSH containers auto-remove; exact recorded slices replace timer-based cleanup.
- Fixed: the Python sdist and wheel are now built with `flit_core` instead of `setuptools`, so
  every file in them has mode `0644`, or `0755` for an executable script, whatever the umask.
  The sdist no longer contains `MANIFEST.in`, `setup.cfg`, or the `egg-info` directory, and the
  wheel has no `top_level.txt`. `scripts/verify-release-candidate` now refuses Python archive
  members whose mode is not exactly `0644` (regular files and generated metadata) or `0755`
  (executable files and directories) with no setuid, setgid, or sticky bit, refuses tracked files
  whose executable bit disagrees with git (`git ls-files -s`), refuses files others cannot read,
  refuses symlinks unless git tracks that path as `120000` with the same target, requires the
  sdist top-level member to be a `0755` directory, and refuses untracked sdist members, untracked
  wheel members inside `agcoord/`, and wheel members outside `agcoord/` and
  `agcoord-<version>.dist-info/` (generated metadata such as `PKG-INFO` and the matching
  `.dist-info/` excepted). It reads `entry_points.txt` with `=` as the sole delimiter per the
  entry points specification. #624 — Build the sdist and wheel with the same file modes whatever
  the umask.

- New: `agc image prepare` builds or fetches the image a repository declares in
  `.agcoord/overflow.json` and unpacks it once on this machine, below `images/` in the state
  directory. Every use checks the copy, and a damaged one is unpacked again. A failing step is tried
  at most three times within 15 minutes and then ends in one `AGCoord: incident:` line that names
  it, with exit status 125. `agc image list` shows size, last use, and which processes use each
  image (including in-use replaced copies), and `agc image remove` deletes one that is not in use.
  Together the copies stay within `image_store_limit` (20 GiB by default) in the optional owner-only
  `images.json` beside `config.json`, leaving `config.json` and broker compatibility/rollback
  untouched; the images used least recently go first. No job runs in an unpacked image yet. See
  [Unpacked repository images](docs/coordinator.md#unpacked-repository-images).
- Fixed: image store accounting now includes the current size of grown damaged copies, an
  exporter failure without diagnostics is reported as an export failure, and invalid UTF-8 in
  `images.json` produces a configuration refusal rather than a traceback.
- Fixed: image store size checks use allocated blocks and keep damaged copies visible and
  eligible for removal. A file disappearing during the scan no longer drops the copy from limit
  accounting. A silent shell-wrapped SIGPIPE is reported as an unpack failure when extraction fails.
- Fixed: `agc image prepare` stops with an incident naming any copy it cannot measure for
  admission, counts hard links once and checks actual disk space after eviction. `agc image list`
  labels recorded or unknown sizes and shows the current users when an image is replaced.
- Fixed: harden how an admitted job starts Bubblewrap. The `agcoord-bwrap` AppArmor profile
  now permits executable file mappings only under `/usr`, `/lib`, `/lib32`, and `/lib64`. To
  prevent job-controlled libraries from running with the sandbox builder's namespace and capability
  rights, admitted jobs must have no write access anywhere in those trees, including `/usr/local`.
  System libraries in the allowed trees can still be mapped. The transition preserves the job
  environment, including `TMPDIR` when the broker provisions managed scratch, and admitted jobs
  still get one working level of Bubblewrap. An operator installs the updated policy on a managed
  host.
- Fixed: the overflow executors no longer fill the broker's machine with images and build cache.
  A Google Cloud executor removes its local copy of a job's image once Batch or Cloud Run has
  accepted the job, and at the latest when the job ends however it ends; every executor keeps only
  the current toolchain of each pool and repository and removes the ones it superseded; and
  Docker's build cache is trimmed after each build to the new `--build-cache-limit BYTES`
  executor option (default 20 GiB). Removal is never forced, so an image a container uses stays,
  and a failed removal is reported in the job's log, never fails the job, and is tried again after
  the next build. The first jobs after the upgrade also remove every toolchain image the executors
  tagged earlier, because none is recorded as current yet, so each pool and repository builds its
  toolchain once more. See
  [Images and build cache on this machine](docs/coordinator.md#images-and-build-cache-on-this-machine).
- Hosts can set `gate_path` in the broker-only `gate.json` for local gates that declare
  their environment and omit `PATH`. See the effective path in `agc list --json`.
  `agc full` and `agc land` warn when the declaration is missing. Waiting lands show
  the latest reason they missed a batch in `agc show`, JSON (`not_batched`) and TUI
  detail, with variable names only. Offline native `status` on a pre-upgrade spool
  reports no reason until the upgraded broker starts screening lands.

- Added: memory and tmpfs claims learn from up to 20 recent enforced receipts within
  14 days, using the highest peak plus 25%, rounded up to a GiB and capped by the
  submitted claim. Local admission and enforcement use the learned envelope after three samples.
  SSH and Cloud Batch also learn memory from post-exit parent cgroup counters,
  separately from command output, with attempt and limit validation and one capped OOM
  retry. Cloud Run and custom executors retain submitted claims; capability strings do
  not enable learning. Executors declare support locally before any reduced placement;
  released clients keep submitted claims. SSH prepares before reporting running and
  retries unmeasurable destinations after five minutes, then reports an incident with
  thirty-minute retries without disabling ordinary work. Show, pool JSON and TUI expose
  the reason and next retry; repair, executor replacement or destination changes allow
  recovery. Declarations are cached by resolved executable, loaded Python package code
  including console scripts, so in-place package upgrades recheck support without a broker restart.
  Rootful Docker uses a pinned independent helper and destination-owned management
  binaries through docker-group access, without sudo or job-image code. The helper
  explicitly selects the host system bus, authorizes unit management and disables
  systemctl's chroot no-op. On AppArmor-enabled Docker it also exempts only the pinned
  management helper from the application profile so host D-Bus calls are permitted,
  without changing destination policy or carried-job options. Failed
  post-exit reads supply no sample without changing successful command status; measured
  SSH containers auto-remove with `--rm`, and later measured SSH connections prune expired
  exact recorded slices. Ordinary CI metadata does not
  reset a destination cooldown. Unmeasured SSH placements skip the helper. Mixed
  memory/tmpfs envelopes use one page-rounding rule and stay within submitted ceilings;
  admission and retries preserve the exact vector. Refusals with no fallback runtime
  terminate normally. Batch preparation failures return a measurement refusal, and
  bounded post-completion telemetry preserves the command verdict. Batch always attempts final cleanup.
  Batch uses a final always-run VM step, without changing machine
  selection. Only verified repository object ids are removed from command identities;
  unrelated hexadecimal arguments remain distinct. A reduced-limit hit retries once at the submitted ceiling at the
  original queue position. `agc show`, JSON, and the TUI expose the identity,
  submitted and learned claims, sample basis, and retry receipt; `--no-learned-claims`
  uses the submitted envelope exactly. Once any batch member gains publication
  authority, no member restarts, including after the publishing member finishes.
  Released 0.17.1 clients complete reduced land callbacks. A pre-start overflow refusal restores
  the local learned claim and queue position. Recent receipts seed learning
  in one atomic startup transaction.
- Commit startup placement-scope backfills atomically in one transaction. Brokers publish
  their own `starting` identity before opening the spool, and clients retry startup without
  mistaking the previous owner for a version mismatch. Host install, upgrade, and recovery
  allow up to ten minutes for the expected starting broker to serve before running the proof.
  Owner records publish atomically beside the stable ownership lock and require a process
  start token and phase. Released 0.17.1 clients receive a starting refusal until readiness;
  new clients accept legacy inspection only for outgoing host maintenance. Ownership waits
  budget every probe and reject readiness arriving after their deadline.
  When upgrading from 0.17.1 or earlier, drain with the outgoing client before replacing it,
  including for a patch release; the host upgrade retains that completed drain.

## 0.17.1 — 2026-12-19

0.17.1 is a patch release on the 0.17 line. A 0.17.1 client works with a 0.17.0 broker, and a
0.17.0 client with a 0.17.1 broker; a 0.17 client still refuses a 0.16 broker. The change below
is in the client; the broker changes only its version.

Upgrade notes:

- A host on 0.17.0 stays on its release line: upgrade the client, then run the single
  `agc host upgrade --download` command (or pass a bundle path). See
  [Upgrading within a release line](docs/native_host.md#upgrading-within-a-release-line).
- A host on 0.16 crosses a release line and upgrades in three steps: `agc drain` (or
  `agc drain --cancel-queued`) with the 0.16 client installed now until it reports `drained`,
  then the client upgrade, then `agc host upgrade --download`. See
  [Upgrading across release lines](docs/native_host.md#upgrading-across-release-lines).

- Changed: a managed host upgrade that crosses a release line (a new minor or major version, or
  a downgrade with `--allow-downgrade`) now runs in three steps: `agc drain` (or
  `agc drain --cancel-queued`) with the client installed now until it reports `drained`, then
  the client upgrade with the installer it came from, then `agc host upgrade --download` (or a
  bundle path), which continues from that drain under its drain ID, also when the drained broker
  has already exited. Upgrading the client first broke the work the outgoing broker still had:
  every overflow executor it started ran the new client, whose reports that broker did not
  accept, so placed jobs failed on every pool. Across release lines `agc host upgrade` now
  refuses before staging, draining, or changing anything until the outgoing broker's drain is
  complete (`native-host-upgrade-drain-required`), naming the three steps, and refuses
  `--cancel-queued` (`native-host-upgrade-cancel-queued-release-line`), since by then nothing
  is queued. An upgrade within one release line keeps the single
  `agc host upgrade [--cancel-queued]` command. See
  [Upgrading across release lines](docs/native_host.md#upgrading-across-release-lines). #601 — A
  host upgrade across release lines must drain before the client changes: drain, then client,
  then broker.

## 0.17.0 — 2026-12-19

0.17 is a new client and broker release line. A 0.17 client refuses a 0.16 broker, and a 0.16
client refuses a 0.17 broker, so upgrade the client and the host broker together, back to back,
to 0.17.0.

Upgrade notes:

- The first start of a 0.17 broker records, once and before it serves, where each existing row
  may run. Rows that a 0.16 broker already started report the runtime they ran on.
- The machine that runs the SSH overflow executor needs the `openssl` tool. The executor uses it
  to make the self-signed certificate its loopback registry serves for each toolchain transfer;
  without it, a placement whose image is missing ends as not started with a message that says so.
  See [How the toolchain reaches the destination](docs/overflow_ssh.md#how-the-toolchain-reaches-the-destination).

- Added: every job shows where it may run. `agc tui` (the persistent selection detail and the
  `Enter` modal) and `agc show` print a line such as
  `May run on: local, ssh-builder, gcp-batch · needs: userns`; a job that allowed overflow and
  selected no runtime says `any runtime that fits`, and a `--no-overflow` job says `local only`.
  Each row of `agc --json list` and `agc --json show` carries `allowed_runtimes` (null when
  unrestricted, otherwise the runtime names) and `required_capabilities`, which the broker
  resolves at submission, so a `--runtime`, `--no-overflow` or `--require-capability`
  restriction no longer has to be read out of the spool. Both fields are required in the row.
  History that a 0.16 broker already started reports the runtime it ran on.
  See [durable job shape](docs/coordinator.md#durable-job-shape) and
  [Terminal UI](docs/coordinator.md#terminal-ui). #591 — Show where each job may run: allowed
  runtimes and required capabilities in the TUI, show and list.
- Fixed: a job placed on an overflow pool was listed as `running` by `agc list`, `agc show`
  and `agc tui` from the moment it was placed, while its executor was still preparing the
  destination (for example moving a toolchain image) and its command had not started. Each
  row of the broker's list snapshot now carries the same `overflow_stages` object as
  `agc --json show` (`null` for a job that never used a pool), and until the executor reports
  `running` the job is shown as preparing with the furthest stage it has reached: `agc list`
  shows `preparing (image-pushed)` (or `placed`, `submitted`, `scheduled`), `agc show`
  prints `Status: preparing (image-pushed)`, and `agc tui` shows `preparing` in `STATE`
  with the stage in the selection detail; its `STATE` column is two cells wider and `REPO`
  and `RUN` one cell narrower each. The row's `status` stays `running`. See [preparing jobs](docs/coordinator.md#preparing-jobs). #576 — A placed job is listed as
  running while its executor is still preparing the destination.
- Fixed: an overflow job whose placement failed before start (executor exit `123`) for a
  reason of its own, such as a toolchain image the destination cannot receive, kept returning
  to the same pool until its pre-start returns ran out and then ended `interrupted`, even when
  this machine or another pool could run it; another job starting on the pool kept resetting
  its circuit breaker, so the breaker never tripped. Such a failure now excludes the job from
  that pool: it is never placed there again and runs locally or on its next allowed pool. A
  queued job reports `excluded-pool:<pool>` in `blocked_by`, and a job left with no runtime it
  may use ends `interrupted` (`overflow-not-started`) at once, its log naming the excluded
  pools. The pool's breaker counts the failure as before, exclusions survive a broker restart,
  and `agc pool reset <pool>` lifts them. `agc pool reset` no longer fails with a database
  error on a pool that has recorded pre-start failures but is neither unavailable nor backing
  off. See
  [overflow pools](docs/coordinator.md#overflow-pools). #584 — A row that fails before start on
  one pool keeps returning to it and ends interrupted instead of running elsewhere.
- Fixed: the opt-in check against real Docker daemons
  (`tests/test_overflow_ssh_docker_daemon.py`) told contributors to start its throwaway
  Docker-in-Docker daemons on the host's network with `--bridge=none`, and such a daemon
  deletes the host's own `docker0` bridge, so every later container on the host's default
  network failed until Docker was restarted. Each daemon now runs in a network namespace of
  its own (`--network none`); the check still pulls from a registry on the daemon's loopback
  address, through a relay container that joins that namespace, and refuses a daemon
  container that shares any namespace with the host. See the
  [contributor guide](docs/contributing.md). #587 — The opt-in Docker daemon check's
  documented setup deletes the host's docker0 bridge.
- Fixed: the SSH overflow executor's toolchain transfer failed on a destination whose Docker
  uses the containerd image store (the default on new Docker Engine installations). That
  store speaks only HTTPS to the loopback registry the executor served, so every placement
  whose image was missing failed with `tls: first record does not look like a TLS handshake`.
  The registry now serves HTTPS with a self-signed certificate made for each transfer, which
  Docker's classic and containerd stores and Podman all accept for a loopback registry without
  any destination configuration. The machine that runs the executor needs the `openssl` tool.
  Checked against real Docker daemons on both image stores.
- The `%USED` bar in `agc tui`'s utilization view grows with the terminal. It stays four
  cells long at 80 columns and, once the names, amounts and `STATUS` have their full width
  (110 columns), lengthens to as many as twenty cells (by 126 columns), so each cell stands
  for 5% of the capacity instead of 25%. The percentage stays whole beside it and no amount
  is cut at any width. See the
  [utilization view](docs/coordinator.md#utilization-view).
- Fixed: a cgroup-backed run whose removal failed kept its leaf, its manifest, and the owner
  record forever, because nothing retried it, and a job that created a child cgroup under its leaf
  always failed that removal. Terminal cleanup now removes the leaf's empty descendant cgroups
  deepest first. A failed removal keeps the manifest as the durable record and is retried on the
  broker's tick and at startup; after six failed attempts the broker reports one
  `AGCoord: incident:` line naming the run, its leaf, and its manifest. A successful retry
  releases the manifest and the owner record, and a populated cgroup is never removed or
  signalled. #570 — A failed cgroup cleanup is never retried, leaking the run manifest and keeping the owner record.

## 0.16.2 — 2026-12-18

A 0.16.2 client works with a 0.16.0 or 0.16.1 broker, and a 0.16.0 or 0.16.1 client with a
0.16.2 broker. Both fixes below are in the client; the broker changes only its version.

Upgrade notes for SSH overflow pools:

- The destination's SSH server must allow TCP forwarding for the build user. OpenSSH does by
  default; `AllowTcpForwarding no` (or `local`), or an `authorized_keys` option that refuses
  forwarding, now stops every placement that has to send a toolchain image. See
  [Allow remote port forwarding](docs/overflow_ssh.md#allow-remote-port-forwarding).
- The submitting host needs free temporary space of about the toolchain image's size while it
  sends one; the executor follows `TMPDIR`.

- The SSH overflow executor no longer re-sends a whole toolchain image to the destination for
  every placement. The destination's own Docker or Podman now pulls the image through an SSH
  remote port forward from a registry the executor serves, so only the layers it lacks cross
  the link: a lock bump or one added tool costs the changed layers, not about 4 GB. One
  placement per destination and image sends at a time while the others wait and look again,
  the connection is compressed, and an interrupted transfer is tried again up to three times
  before the placement ends as not started. The destination installs nothing new, but its SSH
  server must grant the build user a remote port forward (OpenSSH's default) and its runtime
  must reach its own loopback address; the executor checks the forward before it saves
  anything and names the requirement when it is refused. The executor needs about the image's
  size free in its temporary directory while it sends. #574 — SSH overflow resends the whole
  toolchain image per placement, so a slow link trips the pool.

- `agc tui`'s utilization view never cuts a number. `USED`, `CAP`, `FREE`, and `WAITING` are
  right-aligned, and every amount fits the five cells those columns have at 80 columns: an
  amount that used to end in an ellipsis now drops decimals or moves to a larger unit
  (10240 GiB is `10.0T`, a count of 12345.6 is `12346`, 1234567 is `1235k`). A terminal wider
  than 80 columns widens the number columns, after whole runtime and resource names and
  before `STATUS`, so at least four blank cells separate neighbouring amounts from 98
  columns. #573 — Utilization view number columns are too narrow and never grow with the
  terminal.

## 0.16.1 — 2026-12-18

A 0.16.1 client works with a 0.16.0 broker and a 0.16.0 client with a 0.16.1 broker. Upgrade
the host broker to get the fix below.

- A broker started after a clean stop of a managed host no longer fails every cgroup-enforced
  run with `root-reused`. When systemd recreates the delegated cgroup root and no recorded
  worker is alive, startup now abandons the stale owner record even if no running row exposes
  it; a live worker or any other identity mismatch still refuses. #567 — Clean managed restart
  leaves a stale cgroup owner record, so every enforced run fails with root-reused.

## 0.16.0 — 2026-12-18

Upgrade the client and the host broker together. The 0.16 client requires a broker from
the 0.16 release line.

- This repository's own gate now runs every CI check that a source change can break and an
  ordinary host can run, cheapest first: `cargo fmt --all --check`, `cargo clippy` with
  warnings denied, the conformance manifest's coverage check, the Python suite, and the native
  cargo suites. A change that only CI used to catch, such as a clippy warning, is now refused
  before `agc land` publishes it. The contributor guide lists the CI checks that stay CI-only
  and why. #559 — The land gate runs only the Python suite, so format, lint and native-test
  failures that CI catches reach main.

- A starting native broker waits for a busy spool for up to `database_timeout`, as any other
  write does, instead of sometimes exiting at once with `broker-database-busy`. SQLite refuses
  some lock waits without consulting the busy timeout, among them switching a spool into WAL
  mode while another connection writes, which a new spool's first owner does while its
  starting clients already open it. The broker now repeats its whole spool setup until it
  succeeds and refuses only once the bound is spent. #555 — A native broker start can exit
  with broker-database-busy instead of waiting for the lock.
- A batch follower's submitted environment no longer stays in the spool after the follower is
  published, fails, or is cancelled, or after its leader ends without requeueing it. The
  transaction that ends the follower or its membership clears the copy, and a starting broker
  clears copies an earlier version left behind. #551 — A finished batch follower's submitted
  environment stays in the spool.

- Add a resource utilization view to `agc tui`, opened with `u` or `Tab`: one row per runtime
  and resource (this machine, then each overflow pool) with units used, capacity, a
  percentage bar, free units, and the claims of queued jobs the runtime could hold, plus each
  pool's status (`OK`, `UNAVAILABLE`, `BACKOFF`, `NO BUDGET`, or the maintenance state) and
  its daily budget: CPU-hours used, reserved by live jobs, and left, estimated cost, and the
  time until the budget resets. `Enter` shows the selected runtime's limits, capabilities,
  circuit-breaker state, and running jobs. The snapshot that `agc --json list` prints gains
  `waiting` and `local_runtime` at the top level and `waiting`, `probe_at`, `probe_run_id`,
  and `budget.reserved_cpu_hours` on each overflow pool; upgrade the host broker with the
  client to see waiting claims, reservations, and probe times. #543 — Show how much of each
  runtime's capacity and budget is in use in a resource utilization view of the terminal UI.
- The contributor guide and release checklist name the native commands for the deterministic
  cgroup lifecycle suite and the opt-in real-cgroup tests, replacing the retired Python test
  files, and say why the real-cgroup tests run from a host shell inside the delegation rather
  than through `agc run`. #542 — The contributor guide names retired Python cgroup test files.
- This repository's own gate now tests only the tree it gates. Its configured command
  imports Python from the gate tree's `src` and clears `AGCOORD_TEST_NATIVE_BROKER`, so
  `agc full` and `agc land` no longer test a prebuilt broker or another checkout's Python
  taken from the submitter's environment. The contributor guide says the prebuilt-broker
  override is for local runs only. #518 — The repository's gate honours a prebuilt-broker
  override from the submitter's environment, so a gate can test a broker built from another
  tree.
- Build the native broker inside a builder image named by content digest in
  `native/build-toolchain.json`. The Rust release, C compiler, and musl now all come from that
  image, so an Ubuntu package update on a maintainer host or a new hosted runner image can no
  longer refuse or change the build. `./scripts/build-native-broker` needs Docker and no longer
  needs Rust or `musl-tools` on the build machine; `AGCOORD_MUSL_CC` is removed, and
  `AGCOORD_NATIVE_BUILDER_MIRROR` pulls the same digest from another registry when the declared
  one is unavailable. The broker digest changes with the toolchain and is pinned at the next
  release. #541 — Pin the native broker C toolchain so Ubuntu point updates cannot break the
  build.
- A repository can declare its gate environment: `environment = ["NAME", ...]` under `[gate]`
  in `agcoord.toml` or `[tool.agcoord]`. An `agc full` or `agc land` gate on this machine
  then receives only those variables from the submitting shell, besides what AGCoord sets for
  the job, so its verdict no longer depends on a tool override, a `PATH` without a toolchain,
  or another worktree's virtual environment. `agc repo-config` prints the list and refuses a
  malformed one, and `CoordinatorClient.submit` and `submit_land` accept it as
  `gate_environment`. Queued `land` requests are now gated together only when their gates
  receive identical submitter variables: the declared ones when the repository declares them,
  otherwise the whole captured environment. A batch gate or bisection slice previously ran
  every member under the leader's environment. Repositories without a declaration batch only
  from identical shells until they add one. In an overflow pool the built-in executors forward
  a `--env` variable to such a gate only when the repository also declares it.
  `agc land --reuse-full` now reuses a full verdict only from an identical gate environment,
  and not one recorded before this release. Upgrade the client and the host broker together:
  an older broker ignores the declaration. #519 — A batched land gate runs every member under
  the leader's captured environment, not each submitter's.

## 0.15.0 — 2026-12-17

Upgrade the client and the host broker together. The 0.15 client requires a broker from
the 0.15 release line.

- Add `--destination-file NAME=PATH` to `agc overflow-ssh`: an SSH overflow pool can mount a
  file kept on the destination, such as a result-cache key, read-only into each job's
  container and name it through an environment variable. The file never passes through the
  submitting machine. A file that is missing or unreadable on the destination ends the
  placement as not started, before anything is built. #534 — Let an SSH overflow pool mount a
  file kept on the destination into each job, so its jobs can carry a credential such as a
  result-cache key.
- Document what adding an SSH overflow pool to a live host takes: keeping the destination
  reachable, user namespaces on an Ubuntu destination and a check that exercises them, sending
  the toolchain image ahead of the first job, and what credentials an SSH job holds. The pool
  update commands can cancel queued work, insert a new pool at a chosen position, and wait
  for the restarted broker instead of checking it once. #535 — Document the destination
  requirements and pool-update steps for adding an SSH overflow pool to a live host.

## 0.14.1 — 2026-12-12

Patch release on the 0.14 line. Upgrade the client and host broker together.

- Fix stage reports from the Batch, Cloud Run, and SSH overflow executors on managed hosts,
  so placed jobs can start and continue past their running-stage reports. #528 — Fix overflow
  stage reporting from the host namespace while preserving restricted callback attestation.

## 0.14.0 — 2026-12-11

Upgrade the client and the host broker together. The 0.14 client requires a broker from the 0.14 release line.

- Add `--cancel-queued` to `agc drain` and `agc host upgrade` to cancel queued work atomically
  with blocking submissions while running work finishes. Record cancellation reasons in run
  logs and JSON receipts with `agc cancel --reason` and queue-cancelling drains. #524 — Add
  queue cancellation to maintenance drains and operator reasons to individual cancellations.

## 0.13.0 — 2026-12-10

Upgrade the client and the host broker together. The 0.13 client requires a broker from
the 0.13 release line.

- Organize documentation into Start, Guides, Reference, and Project, with a progressive
  path through repository configuration, shared overflow preparation, and step-by-step
  SSH and Google Cloud pool setup. Move the cloud walkthrough out of the coordinator
  contract while preserving its existing section links. #520 — Add user-journey guides
  and an SSH overflow pool walkthrough.

- Say when an overflow pool's daily budget or capacity backoff keeps a job from being placed. A
  queued job that a pool would place now but for the pool's remaining budget reports `budget:<pool>`
  in `blocked_by` (`agc show`, `agc list --json`, the TUI), and one kept out by a pool's capacity
  backoff reports `backoff:<pool>`. A submission whose worst-case reservation exceeds a
  pool's whole daily budget no longer counts that pool as a runtime that can hold it, so a claim
  that nothing else can hold is refused at once, naming the pool, the reservation and the budget,
  instead of waiting in the queue for good. Together with the C x (S + R) reservation below, a
  claim an earlier release accepted may now be refused by `agc run` when nothing else can run it:
  with `budget.cpu_hours_per_day` 24, `max_runtime` 3600 and the default start wait of 900
  seconds, a 20-CPU claim that this machine cannot hold reserves 25 CPU-hours and is refused at
  submission; lower `max_start_wait`, raise the budget, or claim fewer CPUs to keep it. #486 — Tell
  users when an overflow pool's budget keeps a job from being placed.
- Cancel the job when its `--json` submitting client (`agc --json run`, `full`, or `land`) is
  interrupted, as a streaming client already does. `SIGINT` used to end such a client with a
  Python traceback, killed by the signal, and leave its job queued or running. The client now
  requests cancellation and exits 130. It prints no final row and instead writes
  `{"code": "cancellation-requested", "message": …, "run_id": …}` to standard error, or
  `{"code": "cancellation-failed", "message": …, "reason": …, "run_id": …}` when the job cannot
  be cancelled, where `reason` is the refusal's code, such as `broker-publication-authoritative`
  for a land that is already publishing. Every submitting client now ignores a second `SIGINT`
  while its cancellation request is in flight, so it always learns whether the cancellation was
  committed. A script that interrupted a `--json` submission to leave its job
  running should submit with `--detach` and wait with `agc wait`, whose interrupt cancels
  nothing, or end the client with `SIGTERM`. #487 — SIGINT on an `agc --json` submission ends the
  client without cancelling its job.
- Write the lines that explain why a job ended or went back to the queue before the job's row
  changes. The coordinator's own lines (an overflow pool that did not start the job, a
  preemption notice or incident) and the batch log a batched land's member receives from its
  leader were written just after the change was recorded, so a client following the job
  (`agc run`, `agc full`, `agc land`, `agc log --follow`) that saw it finished, printed its log
  to the end and exited could miss them, and one that saw it requeued could report that it waited
  again before printing why. They are now in the log before any client can see the change, and a
  change the coordinator reaches again after a failed commit does not write them twice. The row
  stays authoritative: a log that cannot be written no longer fails silently but is reported as
  an `AGCoord: incident:` line in the broker's diagnostics, naming the run and the log's path, and
  does not hold up the change. #508 — lines written after a run's terminal commit can be missed
  by a follower.
- Print a job's log exactly as the job wrote it. `agc run`, `agc full`, `agc land`, `agc log`
  (with or without `--follow`) and the TUI's log view read a log in pages of at most 64 KiB, or
  up to whatever the job has written so far, and decoded each page on its own, so a multi-byte
  UTF-8 character that a page ended inside printed as two or more U+FFFD replacement characters.
  Each broker `log` page now also carries its exact bytes in a new `data` field (standard base64),
  and the clients decode those as one stream, printing such a character whole with the page that
  completes it. Bytes that are not UTF-8 still print as U+FFFD, as does a character left
  incomplete where the printed log ends. `text` remains, decoded from its page alone, so
  `agc --json log` prints it as before alongside `data`. The client refuses a log page without
  `data`, so it requires a broker that sends it, as a broker of its own release line does.
  `CoordinatorClient.read_log` cut short by `max_bytes` inside a character now returns that
  character's first byte as `next_offset`, so a read resuming there prints it whole. #507 — a
  follower prints replacement characters when a multi-byte character is split across log pages.
- Make following a running job cost close to nothing while the job prints nothing. A client
  streaming a running job's log (`agc run`, `agc full`, `agc land`, and
  `agc log <run-id> --follow`) used to read the job's status and a log page every tenth of a
  second, each call preceded by an `inspect`, so every follower sent the broker's single
  socket-serving thread about 37 requests a second. It now holds the same blocking
  `agcoord-broker wait` a queued client holds, passing how much of the log it has read in the
  wait's new `--log-offset BYTES` option, so the wait also ends once the log grows past that. A
  job that prints nothing costs its follower one held process and no broker requests, new output
  appears within about a quarter second, and a job that prints continuously costs its follower at
  most one wait, one log read and two `inspect` requests each quarter second. On a test-owned
  release broker with 24 clients following 24 running jobs, socket requests fell from 879 a
  second to none for jobs that printed one line and then nothing, and the CPU of the broker,
  clients and jobs together from 0.96 to 0.11, as much as with no client following; for jobs that
  printed a line every tenth of a second, requests fell to 274 a second plus 91 waits, and the CPU
  from 0.98 to 0.78. `agc log --follow` now ends with exit 75, without cancelling the job, when
  the coordinator stays unreachable, as `agc run` does. #489 — clients following a running job
  send about 37 socket requests a second each.
- An idle broker no longer uses more CPU the longer its queue is. It used to walk every queued
  job, comparing each with every earlier one, on every 25 ms tick, even when nothing could start:
  a test broker with one running job and 1,000 jobs queued behind it used about 0.9 of a CPU.
  The broker now walks the queue again only after a committed change to the spool, a preemption
  stop it delivered, or a time threshold the last pass found pending coming due (`preempt_after`,
  an overflow pool's `wait_threshold`, `probe_after` cooldown or budget rollover, or a
  preemption's stop bound), and at least once a minute so that a threshold that came due while
  the machine was suspended still acts; while a guarded recovery is active it walks the queue on
  every tick as before. The same broker idles at under 0.1 of a CPU with 0, 100, or 1,000
  queued jobs. Admission order and the blocking rules are unchanged. #488 — Make the broker's
  idle scheduling pass cost independent of the queue length.

- Count an overflow pool's `max_runtime` from the moment the job's command is running instead of
  from placement, so building and pushing the image, the provider's queue, and machine start no
  longer use up the time the command may run. A new optional pool key, `max_start_wait` (positive
  whole seconds, default `900`, or `max_runtime` when that is shorter), bounds the wait from
  placement until the command is running; 900 seconds is several times the three to five minutes a
  spot machine was measured to take, and a job that exceeds it is requeued, not failed. The
  built-in executors report each stage to the broker through a new admitted callback
  (`CoordinatorClient.report_overflow_stage`), retry the `running` report until it is accepted
  (bounded, ending without a verdict or as not started), and `agc show --json` shows a placed
  job's `overflow_stages`: `placed`, `image_pushed`, `submitted`, `scheduled`, `running`, and
  `finished`, with `null` for a stage nobody observed. The broker refuses a stage report that
  arrives after its bound. A job whose start wait runs out is stopped; if its executor confirms
  nothing started it is requeued (see below for when that counts as a pre-start failure), and
  otherwise it ends `interrupted` with exit status 125 and
  `failure_reason=overflow-start-wait-exceeded`. Batch's `maxRunDuration` and Cloud Run's task
  timeout become `max_start_wait` plus `max_runtime` plus 60 seconds, so the broker, not the
  provider, ends a job at its runtime however late the `running` report is accepted; executors
  receive the start wait as `AGCOORD_OVERFLOW_MAX_START_WAIT`. #482 — Start an overflow pool's
  runtime bound when the job's command starts, and bound the wait for a machine separately.

  Budget reservations change. A placement used to reserve the claimed CPUs for `max_runtime`
  (C x R). It now reserves C x (S + R), where S is the pool's start wait, and lowers that to
  C x (time to `running` + R) when the executor reports `running`; the charge when the job ends
  is unchanged, from placement to its end. A claim that fitted a fresh budget day of B CPU-hours
  before (C x R <= B) and satisfies C x (S + R) > B is no longer placed. For example, with
  `budget.cpu_hours_per_day` 24, `max_runtime` 3600 and the default start wait of 900 seconds, a
  16-CPU claim reserved 16 CPU-hours and now reserves 20 at placement, about 16.5 once its command
  runs after two minutes, and still fits; a 20-CPU claim reserved 20 and now needs 25, so it is
  never placed on that pool. Lower `max_start_wait` or raise the budget to keep such claims.

  Operators who upgrade without changing their configuration see: a start wait of at most 900
  seconds on every pool; built-in executors given the full `max_runtime` for the command; larger
  reservations at placement, as above; and a custom executor that never reports `running` stopped
  when its start wait runs out, ending `interrupted`/`overflow-start-wait-exceeded` instead of
  running for `max_runtime`. A job waiting for a machine, for example beyond the provider's CPU
  quota, used to wait until its `max_runtime` ran out; it is now stopped and requeued when its
  start wait runs out. When the provider had accepted it (`submitted` or a later stage was
  reported), the timeout is not a failure: the job keeps its position with nothing charged and
  none of its three pre-start returns used, the pool's `failure_threshold` count is unchanged, and
  the pool instead enters a capacity backoff, shown as `capacity_backoff` (reason and end time)
  and `consecutive_start_wait_timeouts` in `agc list --json`, an `agc list` banner line, and
  `agc tui`. No job is placed on the pool during the backoff. Its length starts at `probe_after`
  and doubles each time a job placed after the previous backoff ended times out, up to 30 minutes
  or `probe_after` when that is longer; jobs that time out together grow it once. A `running`
  report from a job on the pool ends the backoff and resets the count, and `agc pool reset` clears
  both. A job is never ended for waiting for a machine: once the provider accepted it, the broker
  requeues it at the start wait however its executor ends (`123`, `143`, or killed). The Batch and
  Cloud Run executors resend a failed `submitted` report, up to 12 times. Failures before the
  provider accepted the job count toward the returns and `failure_threshold` as before. #497 — A
  start-wait timeout no longer counts against the job and the pool as if the pool were broken.
- Make a waiting client cost the host close to nothing however long the queue. A client whose
  job is queued (and a `--json` client or `agc wait`, for the job's whole life) now holds one
  blocking `agcoord-broker wait` process that reads only its own row (every quarter second near
  the front of the queue, up to every two seconds far back), instead of asking the broker for the
  job's full status about once a second; a busy broker could not answer those requests in time,
  so clients fell back to starting a broker process per poll. On a test-owned broker with 200
  queued clients, broker process starts fell from 149 a second to none and the clients' CPU from
  2.1 CPUs to 0.07; 1,000 waiters use 0.15 CPU together. A broker restart during the wait is
  followed transparently. A broker that stays unreachable, including a spool left drained or in
  recovery with no broker running, ends the wait with exit 75 without cancelling the job, and the
  message now names `agc wait <run-id>`. A client meeting an installed broker without `wait`
  keeps polling; a `wait` refusal of bad arguments is the new `broker-wait-invalid`.
  Add `--detach` to `agc run`, `agc full`, and `agc land` to submit and return the run ID, and
  `agc wait <run-id>` to wait for any run later and exit with its result as `agc run` would.
  #483 — waiting agc run clients poll by starting a status process, so a long queue saturates the
  machine.
- Stop a Google Cloud overflow executor at once when its stop signal arrives just as it begins
  the wait between two checks of the job. Python had not yet run the signal's handler when that
  wait began, so the executor slept through the whole `--poll-interval` (5 seconds by default)
  before checking the job's state and deleting the job. The broker repeats its stop signal
  several times a second, which hid this, but a single signal, for example one sent by hand,
  could leave the job running that long. The SSH executor's one-second pause between `running`
  reports now ends at a stop in the same way. #491 — GCP overflow executors do not exit within
  10 seconds of SIGTERM in their stop tests on hosted CI.
- Keep the test suite away from a live coordinator. A test whose client was given no state
  directory, for example because `--state-dir` followed the job's `--` and so went to the job,
  reached the user's default state directory and submitted its job to the coordinator serving
  there; in-process clients did the same, and when the suite itself ran as an admitted job they
  followed its `AGCOORD_STATE_DIR` to that job's coordinator. Each test now runs with a `HOME`
  and XDG base directories of its own and without the admitted-run variables, and the default
  state directory there is a regular file, so such a client fails inside the test, naming it.
  The suite also fails any test that touches, or hands a child process, a state directory or
  the user broker directory the session started with. `agc host install --user` and
  `agc host config --user` now find `~/.local/libexec/agcoord` in the caller's home when they
  run, instead of the home the client was imported with. #503 — Tests reach the user's live
  coordinator when they forget an explicit state directory.

- Make every stop of a Google Cloud overflow executor hand off its cleanup within the broker's
  two-second grace, however slowly the provider answers. The Batch and Cloud Run executors used
  to ask the provider for the job's state, allowing up to 5 seconds, before they handed the
  deletion of the remote job and image to a detached process; the broker's kill came 2 seconds
  after its first signal, so a provider that took longer left a queued or running job, and its
  machine, behind until the provider's own limit ended it, and the run lost the verdict that
  would have requeued it. For example, with a provider that answered after 3 seconds, a stopped
  executor was killed 2.03 seconds after the first signal and made no deletion call; it now makes
  the deletion calls, ends with `143` after about 1.8 seconds, and the run ends as a stop. The cleanup
  is handed off first and held until the state check is done or the executor ends, so a kill can
  no longer orphan the job, and the state check is bounded to 1.75 seconds (it was 5), the broker's
  grace less a quarter second to exit: a provider that does not answer in that time no longer
  confirms that nothing started, so that stop is not requeued as one that never started. A
  provider that answers within that time, however slow `gcloud` is to start, still gives the `123`
  verdict, and the job is read before it is deleted. The stop budget is documented in the
  coordinator guide, including that stopping the broker service itself still ends the detached
  cleanup with the service's other processes. A repeated stop signal that arrived just as an executor began to handle the
  first could also raise again inside the handling, ending the executor with a traceback and no
  cleanup; only the first stop signal now raises, for every executor. #493 — a stop can kill a
  GCP overflow executor before it hands off cleanup when the remote state check is slow.

- Keep an overflow job's remote cleanup alive when the broker's service stops. A stopped Google
  Cloud or SSH overflow executor hands the deletion of its remote job and image to a detached
  process, which outlives the broker's kill of the executor's process group. The service unit's
  `KillMode=mixed`, though, kills every process left in the unit as soon as the broker exits. A
  `systemctl --user stop` or `restart` while a job was placed could therefore kill that process
  and leave the remote job running, and billing, until its provider's own limit ended it. Now,
  before it exits after a stop or a completed drain, the managed service's broker waits up to 60
  seconds for the other processes still in its own cgroup, where overflow executors and their
  cleanup run; a local job with a `cgroup-v2` claim runs in a cgroup of its own and is not waited
  for. The broker logs each process it waits for with its command, since each may be a remote
  job's cleanup, and writes an `AGCoord: incident:` line that names any still running when the
  wait ends. A broker that a client started does not wait, so `agc drain` followed by a host
  install is unaffected. For example, a test-owned service with the installed unit's
  `KillMode=mixed` that was stopped while its job's cleanup waited on a provider call used to
  stop at once and kill the cleanup; it now stops once the cleanup has finished. A stop can
  therefore take up to 60 seconds longer, but only while such a process is still running. A
  crash, a `SIGKILL`, or a shorter stop timeout (a finite `TimeoutStopSec`, a reboot or a
  logout) still ends the cleanup without that line; the coordinator guide says how to find a
  remote job left running. #504 — stopping the broker service can kill an overflow job's remote
  cleanup and leave the job running.
- Name every remote job, container, and image an overflow executor creates after its attempt,
  `RUN_ID-TOKEN` with eight random hexadecimal digits, instead of after the run. The broker
  places a job that did not start again under the same run ID as soon as its executor exits,
  while that executor's detached cleanup may still be deleting what it created. A requeued Batch
  job was then refused as `ALREADY_EXISTS` while Batch was still deleting the previous attempt's
  job of the same name, and counted as another pre-start failure; a requeued Cloud Run job
  replaced the previous attempt's job, whose cleanup then deleted it and left the run
  `interrupted` without a verdict. Batch jobs are now `agcoord-RUN_ID-TOKEN`, Cloud Run jobs the
  same, job images `run:RUN_ID-TOKEN`, and the SSH executor's container and image
  `agcoord-RUN_ID-TOKEN` and `agcoord-run:RUN_ID-TOKEN`. A Google Cloud executor's cleanup now
  also deletes a job image only when no other tag holds it, and otherwise removes only its own
  tag: identical sources build identical images, so `--delete-tags` removed the image another
  attempt, or another job of the same source, was still to run. #505 — a requeued GCP overflow
  attempt reuses the previous attempt's job name while its cleanup may still run.

## 0.12.0 — 2026-12-08

- Publish the coupled AGCoord `0.12.0` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases. The client and broker line moves to
  `0.12.x`: a `0.12.0` client refuses a `0.11.x` broker outside host maintenance, so upgrade the
  client with your installer (for example `pipx upgrade agcoord`, `uv tool upgrade agcoord`, or
  `pip install agcoord==0.12.0` in its virtual environment) and the broker
  (`agc host upgrade --download`) together. #475 — release AGCoord 0.12.0.
- Confirm remote pre-start state in `agc overflow-gcp-batch` and `agc overflow-gcp-run` before
  exiting `123` (`EXIT_NOT_STARTED`) on `SIGTERM` after job submission, failing closed to
  `128 + SIGTERM` if the remote job has already entered `RUNNING` or if the bounded state check
  fails. #473 — Confirm pre-start state before returning EXIT_NOT_STARTED on SIGTERM in GCP
  overflow executors.
- Exclude pre-gate merge/preflight refusals (`merge-error`, `stale-main`, `head-changed`,
  `pr-not-ready`, `avoided-commit`), post-gate `publish-failed` errors, and infrastructure/host
  failures (`resource-enforcement-failed`, `gate-tree-setup-failed`, `gate-tree-checkout-missing`,
  `batch-leader-failed`, `interrupted` rows) from the 16-run adaptive land batch-size history
  window so only genuine gate outcomes (`passed`, `gate-failed`, `memory-oom`,
  `overflow-runtime-exceeded`) influence adaptive batch sizing. #471 — Exclude pre-gate
  merge/preflight and infrastructure failures from adaptive land batch-size history.
- Stop placing jobs on an overflow pool whose executor keeps failing before a job starts, and
  requeue those unstarted jobs at their original queue position. Overflow executors now exit with
  status `123` (`EXIT_NOT_STARTED`) when nothing started remotely—including registry, `gcloud`,
  or SSH failures before launch, Batch or Cloud Run executions that fail or cancel before
  entering `RUNNING`, and `max_runtime` stops while still queued—reserving `125` for static claim
  refusals and post-start losses and `124` for post-start runtime limits. Unstarted placements
  return to `queued` at their existing `sequence` with zero CPU-seconds charged, bounded to `3`
  returns per job before ending `interrupted` (`overflow-not-started`). After `failure_threshold`
  (default `3`) consecutive pre-start failures on a pool, the broker marks the pool unavailable,
  stops placing jobs on it so work routes to another pool or `local`, and exposes `available`,
  `unavailable_since`, and `last_error` in `snapshot["overflow_pools"]`, `agc list` (text and
  `--json`), and `agc tui`. Pools recover immediately via `agc pool reset <pool>` or
  automatically via a single-job cooldown probe after `probe_after` seconds (default `300`).
  #457 — stop placing jobs on an overflow pool whose executor keeps failing before a job starts,
  and requeue those jobs.
- Protect the managed `agcoord-broker.service` unit from host-wide OOM kills with
  `OOMScoreAdjust=100` while raising job workers to `oom_score_adj=200` (or keeping a higher
  inherited adjustment), so host-wide memory pressure kills a job before the broker. Distinguish
  cgroup-limit OOMs (`memory.events` `oom > 0`, recorded as `failed` / `memory-oom`) from
  host-wide OOM kills (`oom_kill > 0` with `oom == 0`, recorded as `interrupted` / `host-oom`) so
  external memory pressure is not misreported as an exceeded job memory claim. #458 — keep a
  host-wide OOM from killing the broker, and stop reporting jobs it kills as `memory-oom`.
- Guard `agc host upgrade` against draining when the running `agc` client is not newer than the
  active broker, and print the resolved client path and version on the first output line of both
  `agc host install` and `agc host upgrade`. When the active broker is already at the client's
  release, `agc host upgrade` reports that and exits `0` without staging or installing a drain
  guard; when the client is older, it refuses before draining
  (`native-host-upgrade-downgrade-refused`) naming both versions and pointing to the rollback
  runbook unless `--allow-downgrade` is passed; when the client is newer, it prints
  `upgrading <active> -> <client>` before staging and draining. Update the README lifecycle table,
  installation guide, quickstart, and native-host runbook to instruct operators to use one
  installer consistently (`pipx`, `uv tool`, or `pip` in one virtual environment) and check
  `agc --version` and `command -v agc` before upgrading. #455 — Stop agc host upgrade before
  draining when the client is not newer than the active broker, and document one installer.
- Never fall back to check-then-rename when `create-result-cache-key` or `create-executor-key`
  installs a key without `--replace` on a filesystem without hard links. On Linux, the key
  commands now attempt atomic `renameat2(..., RENAME_NOREPLACE)` when hard links are unavailable,
  and when neither atomic create-if-absent operation is supported they discard the staged key and
  fail closed with an error suggesting `--output` on another filesystem. #461 — prevent key
  commands from overwriting an existing key file without `--replace` on filesystems without hard
  links.

## 0.11.1 — 2026-12-06

- Publish the coupled AGCoord `0.11.1` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases. This patch release stays on the
  `0.11.x` client and broker line. #465 — release AGCoord 0.11.1.
- Refuse impossible bounded tmpfs claims before queueing a job. The client and broker report
  both byte claims when page-rounded tmpfs exceeds hard memory. The CLI identifies values
  supplied by repository defaults, and `agc repo-config` checks those defaults offline.
  #463 — catch static tmpfs policy errors at submission.

## 0.11.0 — 2026-12-04

- Publish the coupled AGCoord `0.11.0` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases. The client and broker line moves to
  `0.11.x`: a `0.11.0` client refuses a `0.10.x` broker outside host maintenance, so upgrade the
  client (`pip install agcoord==0.11.0`) and the broker (`agc host upgrade --download`) together.
  The client now derives the broker line it admits from its own version, so a release that moves
  to a new minor version can no longer leave the line behind. #460 — release AGCoord 0.11.0 and
  state which changes take a minor or a patch version.
- Let Google Cloud overflow pools act as a service account, so a pool keeps running when a
  person's `gcloud` login lapses, for example under an organization's reauthentication policy; a
  lapsed login ends every job placed on its pool without a verdict. A new Terraform module,
  `packaging/terraform/gcp-overflow-executor/`, creates the account, granting it no role, with the same
  optional `exempt_key_creation_org_policy` switch as the result-cache module, and outputs its
  `email`. The GCP overflow module takes a new `executors` map from labels to such emails and
  grants each exactly what a submitter gets: Batch jobs editor, Cloud Run developer, logs viewer,
  and service usage consumer on the project, admin of the job image repository, and use of the job
  service account, which covers every call an executor makes. A pool that acts as the account must
  pass the project's job service account with `--service-account`. The labels key the grants, so an account created in
  the same apply can be listed, and existing submitters' grants keep their addresses. `agc
  overflow-gcp-batch create-executor-key` (and the same command under `overflow-gcp-run`) creates
  the account's key through the operator's `gcloud` at `~/.config/agcoord/overflow-executor.json`,
  readable only by the user and never printed, and says how to activate it with `gcloud auth
  activate-service-account` and name it with `--account` in each pool's executor; `--replace`
  rotates it. The [coordinator guide](docs/coordinator.md) documents the setup, the trade-off of a
  long-lived key, and why impersonation does not help. #456 — let GCP overflow pools act as a
  service account so a lapsed personal gcloud login cannot stop a pool.
- Grant members of the GCP overflow module's `submitters` the service usage consumer role on the
  project. Google requires its `serviceusage.services.use` permission for every `gcloud logging`
  command, and `gcloud` bills each of a person's calls to the project, which requires it for every
  call, so a submitter who did not own the project could not submit a job. #456 — let GCP
  overflow pools act as a service account so a lapsed personal gcloud login cannot stop a pool.

## 0.10.8 — 2026-12-03

- Add an optional `exempt_key_creation_org_policy` boolean input (default `false`) to the GCP
  result-cache Terraform module (`packaging/terraform/gcp-result-cache/`). When enabled, the module
  turns on `orgpolicy.googleapis.com` and applies a project-scoped `google_org_policy_policy`
  override for `iam.disableServiceAccountKeyCreation` on the cache's project alone so
  `create-result-cache-key` can mint a confined workstation key inside an organization that
  enforces that constraint by default. The [coordinator guide](docs/coordinator.md) now documents
  the input and the end-to-end manual and operator setup steps for provisioning or cutting over an
  overflow project. #447 — add optional key-creation org-policy exemption to GCP overflow
  Terraform module and document operator setup steps.
- Add optional `cpu_quota` and `quota_contact_email` inputs and a `granted_cpu_quota` output to
  the GCP overflow Terraform module (`packaging/terraform/gcp-overflow/`). When `cpu_quota` is set,
  the module enables `cloudquotas.googleapis.com` and requests that many CPUs under both Compute
  Engine CPU quotas that bound how many job machines run at once, project-wide
  (`CPUS-ALL-REGIONS-per-project`) and in the module's region (`CPUS-per-project-region`).
  `granted_cpu_quota` reports what Google granted, the lower of the two, so an overflow pool's
  `capacities.cpu` can be sized to machines Google will start; a larger pool leaves placed jobs
  waiting for machines while the broker counts them as running. The
  [coordinator guide](docs/coordinator.md) documents the inputs and the pool-sizing rule. #449 —
  let the gcp-overflow Terraform module request the overflow project's CPU quota from a
  configurable value.
- Run Google Cloud overflow pools in several projects, including projects of different Google
  accounts, sharing one result cache. `agc overflow-gcp-batch`, `agc overflow-gcp-run`, and their
  `create-result-cache-key` accept `--account ACCOUNT`, which every `gcloud` call the executor
  makes then uses, including the cleanup after a job; without it the active `gcloud` account is
  used, as before. **The result cache moves out of the GCP overflow module into its own module,
  `packaging/terraform/gcp-result-cache/`**, which takes the project that holds the bucket and a
  `runners` map from labels to every overflow project's job service account, and grants each
  exactly object viewer and object creator; the labels key the grants, so projects created in the
  same apply can share the cache. The overflow module no longer creates a bucket or a result-cache
  client account, and its `result_cache_retention_days` input and `result_cache_url` and
  `result_cache_client_email` outputs move to the new module as `retention_days` and the same two
  outputs. An existing root keeps its bucket and client account by adding the new module with
  the `moved` blocks the [coordinator guide](docs/coordinator.md) lists; without them Terraform
  plans to delete both. The guide also shows a several-project, several-account operator root
  and broker configuration. #451 — run Google Cloud overflow pools in projects under different
  accounts.

## 0.10.7 — 2026-12-01

- Declare a repository's gate and resource policy once in a tracked `agcoord.toml`, or in
  `[tool.agcoord]` in `pyproject.toml` when that file is absent. `agc full` and `agc land` can
  take the gate command from `[gate]`, so the trailing command is now optional there. `agc run`,
  `full`, and `land` merge resource defaults under explicit `--resource` claims, apply
  `no_overflow` and required capabilities, and enforce typed `required`, `min`, `max`, and
  `requires` rules; `agc run` can also refuse undeclared resources. A default on a rule with
  `requires` applies only when those resources are claimed, so claiming `tmpfs` can fill
  `tmpfs_inodes`. The new offline `agc repo-config [--json]` validates and prints the policy.
  An invalid file (`repo-config-invalid`) or claim (`repo-config-resource-refused`) exits 2
  before anything is queued; this includes a malformed `pyproject.toml` when there is no
  `agcoord.toml`. The client applies the file, so the `0.10.x` broker protocol is unchanged and
  no broker upgrade is needed. See the
  [repository defaults contract](docs/coordinator.md#repository-gate-and-resource-defaults).
  #437 — add repository-level `agcoord.toml` gate defaults and typed resource validation.

- Ship the persistent agent trigger as a repository-root `AGENTS.snippet.md` that you can copy
  into `AGENTS.md` or `CLAUDE.md`. The [native Agent Skill guide](docs/skills.md) now includes
  that file instead of carrying its own copy, and the source distribution and the strictly
  validated Antigravity payload contain it. The wording now names the installed `agcoord` skill,
  asks for integer byte resource claims, and limits the overflow-portability rule to heavy checks
  that are not host-bound. The `test` extra adds `setuptools` so packaging tests can build the
  source distribution without network access. #435 — ship a canonical root `AGENTS.snippet.md`
  and single-source the skill guide's trigger instructions.

## 0.10.6 — 2026-11-26

- Publish the coupled AGCoord `0.10.6` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases, shipping in-lane reconciliation and
  bounded retry of transient GitHub publication errors (`#429`). Upgrade the client
  (`pip install --upgrade agcoord==0.10.6`) and then the broker (`agc host upgrade --download`).
  #431 — prepare, gate, and publish AGCoord 0.10.6.

- Reconcile and boundedly retry transient GitHub publication errors inside the landing lane.
  An internal GraphQL error, HTTP `500`/`502`/`503`/`504`, or a connection-level failure while
  creating the merge commit is repeated, and one during the atomic ref update first reads the
  remote refs: refs already at their new values count as published without a second mutation,
  refs still at their old values are retried, and any moved ref fails at once as a
  compare-and-swap mismatch. Retries use waits of 0.5, 1, 2, and 4 seconds (five attempts), never
  rerun the gate, and cover single lands and batches. Permanent refusals are never retried, and
  exhausted retries report `publish-failed` naming the attempts and the last error. #429 —
  reconcile and boundedly retry transient GitHub publication errors inside the landing lane.

## 0.10.5 — 2026-11-24

- Publish the coupled AGCoord `0.10.5` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases, shipping pre-claim land-batch
  mergeability screening (`#423`) and synced `AGENTS.md` `howhard` 5.0 policy (`#425`). Upgrade
  the client (`pip install --upgrade agcoord==0.10.5`) and then the broker
  (`agc host upgrade --download`). #427 — prepare, gate, and publish AGCoord 0.10.5.

- Screen leaders and queued land candidates for clean three-way merges before claiming
  a batch, skipping conflicting peers so later compatible requests can fill it while
  preserving post-claim conflict drops. #423 — verify clean mergeability before claiming
  land batch candidates.

## 0.10.4 — 2026-11-23

- Publish the coupled AGCoord `0.10.4` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases, shipping explicit `--label`
  enforcement, human-readable agent label guidance, and the synced native dependency inventory
  (`native/THIRD_PARTY_LICENSES.tsv` matching `Cargo.lock` after `#415`). Upgrade the client
  (`pip install --upgrade agcoord==0.10.4`) and then the broker
  (`agc host upgrade --download`). #418 — prepare, gate, and publish AGCoord 0.10.4.

- Require an explicit non-empty `--label` on `agc run`, `agc full`, and `agc land` (and keyword-only
  `label` on `CoordinatorClient.submit` and `CoordinatorClient.submit_land`, plus `--label` on
  `python -m agcoord.queue submit`) with no `"run"`, `"full"`, or `"land"` fallback default, clarify
  `--label` `--help` text, and tighten agent skill and documentation guidance so labels lead with a
  short plain-English summary of what is checked or landed rather than commit SHAs, branch names,
  `"pre-land"` prefixes, or directory paths. #416 — require explicit --label on job submissions and
  guide agents to write human-readable labels.

## 0.10.3 — 2026-11-22

- Publish the coupled AGCoord `0.10.3` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases, shipping gate-tree removal
  permission restoration and torn-entry recovery. Upgrade the client
  (`pip install --upgrade agcoord==0.10.3`) and then the broker
  (`agc host upgrade --download`). #411 — prepare, gate, and publish AGCoord 0.10.3.

- Restore owner `0700` permissions on non-symlink directories before removing gate trees, remove
  `checkout/` before `owner.json` in `GateTree::remove`, and clean unprotected torn gate-tree
  entries missing `owner.json` during `GateTree::prepare` so read-only cached directories left by
  killed gate jobs cannot fail eviction or wedge subsequent `full` and `land` setup. #409 —
  restore owner write permissions and recover torn entries when removing gate trees.

## 0.10.2 — 2026-11-22

- Publish the coupled AGCoord `0.10.2` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases, shipping bounded snapshot indexing,
  consolidated client preflights, and non-contending `agc log` / `agc tui` log views. Upgrade the
  client (`pip install --upgrade agcoord==0.10.2`) and then the broker
  (`agc host upgrade --download`). #405 — cut and publish the coupled AGCoord 0.10.2 release.

- Keep `snapshot`, `agc list`, `agc log`, and `agc tui` log views (`l`) fast as retained
  terminal history grows. `store::snapshot` now indexes terminal snapshot ordering and filter
  facets so it decodes only live rows and the bounded `recent` slice instead of deserializing
  every historical row and placement in `queue.sqlite3`. `CoordinatorClient` consolidates read
  and cancellation spool preflights to a single `inspect` call and exposes single-preflight
  multi-page log helpers (`read_log`, `iter_log_pages`), `agc log` and `follow` drain available
  pages without per-page `status` checks or `0.1s` sleeps before `eof`, and `agc tui` paces
  periodic refreshes from the completion of the previous snapshot (yielding while `l` reads a
  log) instead of chaining back-to-back snapshots. #403 — eliminate full-history snapshot scans,
  redundant client preflights, and TUI refresh/log contention.

## 0.10.1 — 2026-11-20

- Publish the coupled AGCoord `0.10.1` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases, enabling automated
  `agc host upgrade --download` from `0.9.x` hosts to `0.10.x`. Upgrade the client
  (`pip install --upgrade agcoord==0.10.1`) and then the broker (`agc host upgrade --download`).
  #399 — cut and publish the coupled AGCoord 0.10.1 release.

- Allow `host_maintenance` `drain`, `drain-status`, and `resume` invocations (used by
  `agc host upgrade`) to proceed when an outgoing pre-`0.10.0` broker rejects `inspect` with
  `broker-command-invalid`, while still translating `broker-protocol-unsupported` refusals and
  failing closed for ordinary clients. #397 — fix `agc host upgrade` against outgoing `0.9.x`
  brokers.

## 0.10.0 — 2026-11-20

- Publish the coupled AGCoord `0.10.0` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases. Advancing the client/broker
  compatibility line to `0.10.x` carries the broker-private gate spool (`inspect`), the owner-only
  Unix socket client-wire protocol (`broker.sock`, `wire: 1`), and everything recorded since
  `0.9.5`. Upgrade the client (`pip install agcoord==0.10.0`) and the broker
  (`agc host upgrade --download`) together. #387 — cut and publish the coupled AGCoord 0.10.0
  release.

- Set up a workstation's GCP result-cache client key with one command and give it to local jobs
  automatically. `agc overflow-gcp-batch create-result-cache-key --project PROJECT --iam-account
  EMAIL` (also under `overflow-gcp-run`) creates the key through the operator's `gcloud` at
  `~/.config/agcoord/result-cache-client.json`, or `--output PATH`, with mode `0600` under umask
  `077`; it refuses to overwrite an existing key without `--replace`, names a replaced key's ID
  for revocation, and never prints private key material. While the broker has a Google Cloud
  overflow pool and that key exists (or the one a pool executor names with the new
  `--result-cache-key PATH` option), every local `run`, `full`, and `land` job receives
  `GOOGLE_APPLICATION_CREDENTIALS` unless its submitter set the variable, so no `~/.bashrc`,
  `~/.profile`, or systemd `environment.d` edit is needed. Machines without Google Cloud
  overflow or without the key run jobs unchanged and see no warning. Jobs placed in a pool never
  receive the key, and the Google Cloud executors now leave `GOOGLE_APPLICATION_CREDENTIALS` out
  of a job's container even when an executor lists it with `--env`. #388 — automate workstation
  result-cache client key setup and local-job credential injection.

- Drain queued `broker.sock` accept-backlog connections after unlinking the socket on broker
  shutdown (`SocketListener::drain_and_close`), and fall back cleanly to subprocess execution when
  an initial socket write fails before transmission or a closing broker resets a read-only command.
  #393 — drain queued broker socket connections on shutdown and fall back on read-only socket
  reset.

- Route admitted-callback spool inspection (`_inspect(admitted_callback=True)`) through
  `select_for_admitted_callback` so callbacks inside the restricted `agcoord-admitted` user
  namespace attest `/usr/libexec/agcoord/agcoord-broker` cleanly instead of refusing the host
  `overflowuid` view of `root`. #390 — route admitted-callback spool inspection through
  select_for_admitted_callback.

- Preserve emission order in remote overflow row logs (`overflow-gcp-batch`, `overflow-gcp-run`,
  `overflow-ssh`). The container wrapper now merges standard error into standard output at capture
  and, for Cloud Logging executors, tags each emitted line or chunk with a per-job monotonic
  sequence number; `LogRelay` strips the tags, buffers out-of-order chunks until earlier sequences
  arrive, and flushes surviving lines in sequence order so stored overflow logs match local runs.
  #383 — remote overflow row logs can be stored out of emission order.

- Verify that a submitted `agc land` head still matches the pull request's head on GitHub before
  queueing the row, retrying transient forge read errors briefly and refusing behind heads
  (`submitted-head-behind`), diverged/unpushed heads (`submitted-head-diverged`), or forge
  outages (`forge-unavailable`) immediately while retaining the preflight `head-changed` guard.
  #371 — refuse behind or diverged land heads before queueing.

- Report `native_host_pin.json` match status informationally (`pin_status`, `built_broker_sha256`)
  during untagged `release-candidate` CI checks while keeping `--tag` and local `--require-pin`
  verification strict, so broker changes on `main` between releases do not break CI or require a
  post-release reset commit. #374 — stop failing between-release CI on prior-release native-host
  pins.

- Serve the broker command set over an owner-only (`0600`) `AF_UNIX` `SOCK_SEQPACKET` socket at
  `broker.sock` (`wire: 1`) with `SO_PEERCRED` peer-UID verification, length-prefixed framing,
  state-directory matching, stale-socket recovery, and immediate scheduler wakeup via `poll` on
  incoming connections. Python clients try the live socket first with CLI refusal parity and fall
  back cleanly to subprocess invocation when no live socket or matching wire version is available
  (keeping `identity --json` backwards-compatible; adding the client-wire protocol opens the next
  minor release line when released). #228 — serve the broker command set on an owner-only Unix
  socket and wake the scheduler on connections.

- The gate spool is now private to the broker. `agc`, the TUI, and the pytest-xdist adapter
  no longer open `queue.sqlite3` or `broker.lock` to learn the spool's generation, its live
  owner, or an active drain; they ask the broker through its new `inspect` command. Two
  implementations of what those bytes mean could disagree, and the client's half could only
  invent refusals of its own, so a busy spool, a partly created one, or a spool left by a
  release before the native broker was reported with a message no caller could match on and
  no adapter could translate. Every such answer now carries the broker's stable code —
  `broker-database-busy`, `broker-state-missing`, `broker-schema-invalid`, or
  `broker-protocol-unsupported`, the last still naming the AGCoord release that migrates a
  pre-native spool. #227 — make the spool private to the broker.

- Grant the GCP overflow Terraform module's result-cache bucket least privilege. The job service
  account now holds `roles/storage.objectViewer` and `roles/storage.objectCreator` on it instead
  of `roles/storage.objectAdmin`, so no job can delete or overwrite a cached result; a new
  `agcoord-result-cache-client` service account holds the same two bucket roles and nothing else,
  and its email is the new `result_cache_client_email` output. Members of `submitters` lose their
  bucket grant: give each workstation a key for the client account, created with
  `gcloud iam service-accounts keys create` outside Terraform and referenced by
  `GOOGLE_APPLICATION_CREDENTIALS`. A repository's cache tool must add entries only when absent.
  Deleting entries is left to project owners. Applying the change replaces the bucket grants and
  adds the client account. #379 — least-privilege result-cache access and a dedicated client
  service account.

- Decouple the default `preempt_after` wait (`300` seconds) from configured overflow pool
  `wait_threshold` values so overflow waits and local check preemption timing remain independent
  unless `preempt_after` is configured explicitly. #376 — decouple default preempt_after from
  overflow wait_threshold.

- Bound worker-identity commit contention retries in the native broker, retry transient busy
  transactions cleanly without leaking started workers, reconcile aborted post-admission runs
  immediately as `interrupted` (`worker-result-lost`), and keep `--idle-timeout` responsive under
  contention or stop signals. #234 — prevent busy worker-identity commits from stranding a
  running row without a worker.

- Shorten long `cgroup-v2` `tmpfs` `TMPDIR`/`TMP`/`TEMP` paths through a broker-owned short symlink
  alias (preferring `/run/user/<uid>` when owner-only, else `/tmp`) when the direct scratch path
  exceeds 48 bytes, keeping the physical mount, quotas, and terminal/recovery cleanup unchanged so
  tools binding Unix-domain sockets beneath `TMPDIR` stay within `sun_path`. #237 — keep cgroup
  scratch paths short enough for Unix-domain sockets.

- Align remote overflow container process environments with local rows by applying `umask 0077`
  across the built-in SSH, GCP Batch, and GCP Cloud Run executors, passing
  `--security-opt=no-new-privileges` on Docker/Podman and GCP Batch containers, and documenting the
  remote container process contract (user, umask, `no_new_privs`, `userns` routing, and
  `/workspace` contents). #370 — align remote overflow process environment and contract docs.

## 0.9.5 — 2026-11-18

- Publish the coupled AGCoord `0.9.5` PyPI distribution and native
  `x86_64-unknown-linux-musl` host bundle on GitHub Releases. Preemption is on by default:
  pass `agc run --no-preempt` to a check that must not be stopped and run again. Upgrade the
  client and then the broker with `agc host upgrade --download`. #372 — cut and publish the
  coupled AGCoord 0.9.5 release.

- Replace front-row reservations with first-fit admission and check preemption. Queued jobs
  now start in submission order, across repositories, whenever their whole claim fits; no
  capacity is held for a waiting job and the `reservation:*` blocker is gone. The oldest job
  that lacks only local capacity may stop the latest-submitted checks that cover its shortage
  once it has been queued for the new `preempt_after` setting since it last entered the queue
  (default: the largest overflow `wait_threshold`, never less than 300 seconds; a `land` does
  not wait). A stopped check is requeued at its original position, its caller keeps waiting
  for the final attempt, its log marks the preemption, and rows gain `attempts` and
  `preempted_by`; a check that passes before its stop reaches it keeps its verdict, and one
  whose resources are not reclaimed cleanly ends `interrupted` as `preemption-reclaim-failed`
  instead of running again. Lands, fulls, merges, checks submitted with the new
  `agc run --no-preempt`, and checks already preempted twice are never stopped, and an overflow
  pool with room is still used first. Nothing bounds the wait of a job whose shortage only such
  work holds. #368 — replace front-row reservations with first-fit admission and
  preemption of check rows.

- Add a private result-cache bucket, `PROJECT_ID-result-cache`, to the GCP overflow Terraform
  module, readable and writable only by the job service account and the `submitters`, whose
  objects expire after `result_cache_retention_days` (default 30), and output its URL as
  `result_cache_url`, so a repository's result cache can outlive the overflow job machine. #366 —
  optional private result-cache bucket in the GCP overflow Terraform module.

## 0.9.4 — 2026-11-17

- Fix `rustfmt` and `clippy::map-entry` CI checks in `agcoord-broker` and publish the coupled
  AGCoord `0.9.4` PyPI distribution and native `x86_64-unknown-linux-musl` host bundle on GitHub
  Releases, superseding the unpublished `v0.9.3` tag. #362 — fix rustfmt and clippy checks in
  agcoord-broker.

## 0.9.3 — 2026-11-17

- Pass `AGCOORD_BATCH_ATTRIBUTION_FILE` to multi-PR batch gates, validate optional
  `agcoord-failure-attribution-v1` causal failure receipts, evict uniquely blamed batch members
  immediately before binary bisection (`attributed-gate-failed`), and surface attributed culprits
  and blaming units in `agc show` and `agc tui`. #355 — evict uniquely blamed batch members via
  optional gate failure-attribution receipts before binary bisection.

- Bound batched `agc land` runs to adaptive power-of-two sizes ($B = 2^k$, configurable via
  `land_max_batch_size` and falling back to $B = 1$ above ~38% recent repository failure rate),
  skip deductively known-failing right-hand slices (`deduced-bisected`, `deduced-gate-failed`) with
  `--no-deductive-bisect` opt-out, and surface `B` and deduced outcomes in `agc show` and `agc tui`.
  #354 — bound land batch size to adaptive powers of two and skip deductively known-failing slices
  during bisection.

- Persist structured land batch membership and chronological slice/bisect step history for leaders
  and followers, render `agc show <id>` as readable plain text with `Batch & Bisect History:` when
  batched (`agc --json show <id>` keeps the full JSON row), and surface compact batch status plus
  live-updating modal history in `agc tui`. #353 — persist structured land batch and bisect history
  and surface it in agc show and the TUI.

## 0.9.2 — 2026-11-15

- Verify admission against the exact active batch slice head and expose its ordered members in
  run status, including during bisection. #349 — record batch slice head and members for
  admission and status.

## 0.9.1 — 2026-11-14

- Publish the coupled PyPI distribution and native Linux x86_64 musl host bundle on
  GitHub Releases, superseding the uncoupled `0.9.0` PyPI upload.
- Fix AppArmor binary compilation for gate Git while preserving its fixed Git helpers and
  confining other executables. Host-package validation now checks binary compilation when the
  parser is available. The disposable hosted recovery rehearsal tests the current broker with a
  private client pin. #343 — fix gate Git policy compilation on supported Ubuntu hosts.
- Harden clean-host landing and worker recovery, stabilize warm gate-tree checks, and require
  green hosted workflows before release uploads. #341 — fix clean-host conformance and release order.

## 0.9.0 — 2026-11-14

- Advance the supported native broker minor line to `0.9.x`. The `0.9.0` client and
  `/usr/libexec/agcoord/agcoord-broker` must upgrade together with
  `agc host upgrade --download`.
- Run `full` and `land` in coordinator-owned reusable Git worktrees, batch queued landing
  requests and bisect failing batches, and add runtime capability selectors for local and
  overflow execution. #230 — isolate exact-head gating and publication; #326 — batch queued
  landing and bisect failures; #329 — model runtime capabilities and privileged overflow.
- Require Python 3.11 or newer, document portable commands for default overflow, preserve
  executable scratch bindings across overflow placement, and show CPU-hour usage and pool
  filters. #317 — drop Python 3.10; #319 — document overflow command portability; #321 — carry
  scratch executability through overflow placement; #322 — clarify overflow budgets and filters.
- Add portable inline scripts to `agc run` and `agc full`, and package the three-host native
  Agent Skill plugin with validation and release artifact checks. #325 — add inline scripts;
  #332 — package the Codex, Claude Code, and Antigravity plugin.

## 0.8.3 — 2026-11-13

- Reserve local capacity for the oldest queued row blocked only by resources, across all
  repositories and row kinds, while allowing later work to use spare unreserved capacity.
  Report `reservation:<front_run_id>:<resource>` blockers in queue views and allow eligible
  reserved-around work to overflow after its pool's wait threshold. Admit the reserved row
  first when completed workers free enough capacity. Repository-blocked and
  oversized overflow-only rows reserve nothing locally. #238 — prevent later narrow rows
  from starving a wide resource-blocked front row.

- Render native UTC timestamps in the TUI on Python 3.10. #314 — accept the broker's UTC
  timestamp suffix so live queue and reservation details render on every supported Python.

- Enable overflow eligibility by default for `run`, `full`, and `land` when the checkout has a
  valid `.agcoord/overflow.json`; add `--no-overflow` to keep a job local, and refuse invalid
  declarations before submission (#311 — enable overflow by default when the repository declares it, with an opt-out).

## 0.8.2 — 2026-11-13

- Allow `agc resume <drain-id>` to cancel an in-progress `draining` state without stopping
  accepted jobs or displacing the serving broker, while continuing to require exclusive lock
  ownership and zero live rows once `drained` (#306).

- Allow `agc host install`, `agc host upgrade`, and `agc host recover` to run outside a Git
  repository by executing the post-activation enforcement proof in a disposable temporary
  repository (`agcoord-native-host-proof`) when the current directory is not a checkout (#305).

## 0.8.1 — 2026-11-13

- Show overflow placement and pool budgets in `agc tui`: add a `POOL` table column (`local`,
  `—`, or the overflow pool name), include the pool in persistent selection detail and the `Enter`
  modal, note active overflow count in the subject bar, and summarize configured `overflow_pools`
  allocations and remaining daily CPU-hour budgets (with estimated cost when `cpu_hour_price` is
  set) in the status bar (#301).

- Allow `.agcoord/overflow.json` to set an optional repository-contained `"context"` directory
  alongside `"dockerfile"`, so a toolchain Dockerfile can copy tracked lockfiles outside
  `.agcoord/` without keeping duplicate copies (#298).

- Keep Google Cloud overflow job logs from dropping lines that Cloud Logging indexes or flushes
  out of emission-timestamp order, or that become readable a few seconds after a fast job finishes
  (#297).

## 0.8.0 — 2026-11-12

- A 0.8 client commands only a 0.8 broker. Overflow pools need the broker's new scheduler,
  configuration section, and placement table, so the client's supported-broker line moves from
  0.7 to 0.8; upgrade the client and the native host package together. The on-disk protocol is
  unchanged and stays 5, and the broker adds its placement table itself, so no spool migration
  is required (#291).
- Add overflow pools: an `overflow_pools` list in `config.json` names extra capacity on another
  machine or an ephemeral cloud machine, reached through a configured executor command. A job
  submitted with the new `--overflow` option that has waited past a pool's `wait_threshold` for
  local capacity runs through that executor instead, under the pool's own capacities, an
  optional single-job `max_claim`, a hard `max_runtime`, and an optional daily CPU-hour budget.
  Enforcing the claim is delegated to the executor and shown as `delegated`. Rows gain a `pool`
  field and snapshots an `overflow_pools` list (#270).

- Add `agc overflow-ssh`, an overflow executor that runs a placed job in a container on
  another machine over SSH, limited to the job's claims. A repository opts in to overflow with
  `.agcoord/overflow.json`, which names its toolchain Dockerfile or image; `--overflow` is
  refused without it. Ignored files never leave the machine (#273).

- Add a Terraform module, `packaging/terraform/gcp-overflow/`, that provisions the GCP project,
  APIs, Artifact Registry repository with cleanup policies, and job service account that the
  Google Cloud overflow executors use (#281).

- Add `agc overflow-gcp-batch`, an overflow executor that runs a placed job on a Google Cloud
  Batch machine that exists only for that run. It pushes the job's image to the project's own
  Artifact Registry repository, sizes the machine to the job's claims, relays output from Cloud
  Logging, and reports Batch's own failures, such as a preempted Spot machine, as no verdict
  rather than a failed job (#274).

- Add `agc overflow-gcp-run`, an overflow executor that runs a placed job as a Google Cloud Run
  job, for jobs of up to 8 CPUs and 32 GiB, with no machine to manage. It is not faster to
  start than Batch, and the job may see more processors than it claimed. The
  Terraform module enables the Cloud Run API. Both Google Cloud executors now keep following a
  job through `gcloud` calls that fail for a while instead of abandoning it (#275).
- Keep `gcloud`'s progress reports and console links, which name the project, out of the logs of
  jobs run by the Google Cloud overflow executors; they are shown only when a `gcloud` command
  fails, as part of its error (#288).

## 0.7.8 — 2026-11-10

- Support server-side filtered snapshot queries across broker, client, CLI (`agc list`), and TUI (`agc tui`).
  Snapshots accept `--repository`, `--agent`, `--kind`, and `--limit`, enabling filtered views to display
  matching runs across the full durable spool rather than restricting results to whatever happened to fall
  within the default recent window (#266).
- Include `available_filters` in broker snapshots containing all historically known repositories, agents,
  and kinds, keeping TUI filter pickers populated with all known choices even while active filters are
  narrowing visible table rows (#266).

## 0.7.7 — 2026-11-09

- Add an interactive kind filter (`k`) to `agc tui`, allowing users to filter active,
  queued, and historical jobs by kind (`check`, `full`, `merge`, `land`) with a searchable
  picker menu and reflected header and help key bindings (#262).

## 0.7.6 — 2026-10-27

- Remove row-wide dimming of completed tasks across TUI and CLI in favor of the colorized
  `STATUS` column, keeping all table cells at high contrast and preventing washed-out or
  inconsistent cursor highlights in the TUI (#258).
- Compare both content and style when reconciling TUI cells so status style transitions are
  reliably reflected even when the string text matches (#258).

## 0.7.5 — 2026-10-27

- Order completed runs in recent snapshot history by completion time (`finished_at` descending),
  tie-breaking by sequence. Previously, terminal history was ordered by reverse submission sequence,
  which caused runs that finished out of submission order (such as long-running gates finishing after
  quicker checks submitted later) to appear below earlier-finished work or be prematurely evicted
  from the retention window (#252).
- Visually distinguish queued, running, and completed tasks across CLI (`agc list`) and TUI
  (`agc tui`). Statuses are rendered with semantic colors (bold yellow for queued, bold cyan for
  running, green for passed, bold red for failed, magenta for cancelled), and completed history
  rows are visually dimmed so live and queued tasks stand out at a glance (#252).
- Document installation, upgrade, and uninstallation workflows across user and managed modes in a
  dedicated guide and README summary (#256).

## 0.7.4 — 2026-10-21

- Make the pinned native broker digest a property of the source and a declared toolchain. The
  C compiler and musl versions that build the bundled SQLite are now declared in
  `native/build-toolchain.json`, included in the native source identity, and recorded in broker
  provenance. `build-native-broker` refuses an undeclared C toolchain, and both
  `check-native-reproducible` and the release-candidate verifier refuse a broker built with one.
  Native CI and tag builds run on a fixed `ubuntu-24.04` runner with exact musl packages instead
  of `ubuntu-latest`, whose image change had produced different broker bytes from identical
  source (#250).

- Let admitted jobs build unprivileged Bubblewrap sandboxes to isolate their own test
  processes, while every other submitted program keeps the user-namespace denial. The packaged
  AppArmor policy enters a permissive `agcoord-admitted` anchor before `no_new_privs`; the
  anchor's exec rule then stacks a restricting `agcoord-job` profile at `execve` (denying
  capabilities and user-namespace creation), so submitted code runs as
  `agcoord-admitted//&agcoord-job`. Stacking onto the retained anchor is always permitted under
  `no_new_privs`, and the transition fails closed — the command cannot start — if `agcoord-job`
  is not loaded. A static rule routes the fixed system executable `/usr/bin/bwrap` to
  `agcoord-admitted//&agcoord-bwrap`, which may create a user namespace and use in-namespace
  capabilities to assemble a sandbox, and routes everything it launches to the sticky, capability-
  and namespace-denied `agcoord-bwrap-child`. The widening needs no per-job flag, operator
  allowlist, or executable digest, so an ordinary Bubblewrap package upgrade keeps working; a
  program of that name reached through another mount namespace is named under a disconnected
  prefix and never matches. Activation refuses unless all six domains are loaded in enforce mode.
  The observable admitted label an admitted job reports changes from `agcoord-admitted (enforce)`
  to `agcoord-admitted//&agcoord-job (enforce)`. Bubblewrap stays an optional host package: the
  enforced-host probe exercises the sandbox widening when `/usr/bin/bwrap` is installed and
  reports that it was not exercised otherwise.

## 0.7.3 — 2026-10-02

- Recover a normal drain stranded behind a dead or unstartable managed broker without losing
  accepted work or maintenance intent. Host repair preserves the original drain ID and
  metadata, keeps submissions continuously guarded, and restores the drain after the bound
  replacement-host proof. Accepted queued jobs finish normally; new submissions remain blocked
  until explicit resume with the original drain ID after maintenance. Completion retries retain
  that restoration result and audit instead of always opening the spool; malformed metadata
  and live or ambiguous workers refuse, and proof attempts are never reset (#244).

## 0.7.2 — 2026-10-01

- Add `agc host recover PACKAGE` and `agc host recover --download` for a dead managed owner
  that cannot drain. Recovery always verifies a pinned replacement; a new recovery refuses live
  or ambiguous workers, and preserves queued IDs and history behind a durable guard. Only the bound
  `cpu=1` enforcement proof can run before successful completion reopens ordinary work. Dead
  running rows become `interrupted`; bounded failures park under the same recovery identity.
  Three proof attempts persist across retries, which require the same replacement and helper.
  A running replacement under the exact matching guard can continue its existing proof without
  reactivation; exact-ID completion retries return the validated durable result after a lost reply
  (#242).
- Recover when systemd recreates the managed broker's delegated cgroup root after every worker
  recorded against the old root is gone. The replacement now abandons only its private recovery
  metadata, records those dead rows `interrupted`, and admits later work against the new root;
  a live worker or any other cgroup identity mismatch still fails closed (#235).
- A fresh host install now declares the machine's memory as well as its CPUs, and enforces both
  when the host allows it. The configuration written when a state directory has none derives
  `memory` capacity from `MemTotal` minus a reserve (the larger of 4 GiB or an eighth of RAM) and
  adds the required cgroup-v2 `memory` binding only when that controller is delegated to the
  broker's slice, so an install can no longer write a configuration the broker refuses at
  startup. A state directory that already holds a configuration keeps it (#226).
- Add `agc host config`, which prints the configuration this host would be given and writes it
  with `--write`, refusing to replace an existing file without `--force`. `--cpu`, `--jobs`,
  `--memory`, and `--reserve` override what is derived, `--cgroup-root` selects the slice whose
  delegated controllers decide the bindings, and `--tmpfs` with `--tmpfs-inodes` adds an
  enforced scratch policy that stays opt-in because it is bounded by the memory capacity (#226).

## 0.7.1 — 2026-09-11

- Fix the native broker and its waiting clients spending a host's CPU in proportion to the
  finished history in the spool. Every 25 ms scheduling tick and every `status` poll decoded
  every terminal row ever recorded, so on a host with a few thousand finished gates the idle
  broker held a whole core and each waiting `agc run` or `agc land` spent about a fifth of a
  CPU-second per poll, leaving an admitted row a fraction of the CPU it claimed. Scheduling,
  observation, and `status` now read only queued and running rows. A following client also
  backs off from a tenth of a second to one second while its job is queued, and a `--json`
  wait does the same for the job's whole life (#217).
- Stopping the native broker, including `systemctl --user stop` and `restart`, now drains instead
  of cancelling in-flight work. The broker stops admitting, lets running jobs finish, and exits;
  queued jobs wait for the next owner. A job still running when the new `stop_grace`
  configuration elapses (600 seconds by default; `0` interrupts at once), or when a second stop
  signal arrives, is ended and recorded `interrupted` with exit status 125 and failure reason
  `broker-stopped`, and a following client says it claims no verdict and should be submitted
  again. Previously such a job was recorded `cancelled` with exit 130, indistinguishable from a
  caller's own cancellation (#218).
- Fix a client or a gate intermittently refused with `broker-schema-invalid: coordinator
  database has no readable protocol metadata` while the spool was only busy. The broker's
  own short-lived connections were often the spool's last, and closing the last connection to a
  WAL database checkpoints and deletes the WAL under an exclusive lock that every opening reader
  waits behind; on a slow disk that outlasted a short `database_timeout`, and the protocol read
  reported the busy lock as a schema fault. A live broker now holds one connection for as long
  as it owns the spool, and a busy protocol read is refused as the retryable
  `broker-database-busy` (#223).

## 0.7.0 — 2026-09-06

- `agc land --reuse-full` lets one passed `agc full` receipt stand in for the land gate instead
  of running the same gate twice against the same commit. The coordinator, not the worker,
  resolves and records the substitution, so a gate is skipped only on a verdict the durable
  record already holds: a candidate must be a passed `full` for the same repository and worktree,
  the exact head preflight reached, and an identical gate command, finished no longer ago than
  the new `land_gate_reuse_max_age` configuration (3600 seconds by default; `0` refuses every
  reuse on a host). The land row names the receipt in `gate_run_id`, which the terminal UI shows
  as its gate receipt. Synchronizing an advanced target creates a merge commit and so changes the
  exact head, which means an advanced target can never reuse a green result. Without the flag
  nothing changes (#213).
- A 0.7 client commands only a 0.7 broker. `--reuse-full` needs the broker's new `reuse-gate`
  command, so the client's supported-broker line moves from 0.6 to 0.7; upgrade the client and
  the broker together. The on-disk protocol is unchanged and stays 5, so no spool migration is
  required (#215).

## 0.6.4 — 2026-09-05

- Add `docs/troubleshooting.md`: how a refusal reaches you, and one table per situation for
  submissions, landing handbacks, maintenance, broker startup and the spool, the managed host,
  the enforced-host probe, and enforcement receipts, each with its meaning and next action
  (#201).
- Add `docs/concepts.md`, which explains the broker and the spool, the three kinds of job,
  lanes and the one barrier, claims, bindings, and receipts, the life of a job, and the
  maintenance words in plain sentences, each section linking to its exact rule (#203).
- Show the terminal UI in the README with `docs/assets/agcoord-tui.svg`, an SVG screenshot that
  Textual exported from the real `agc tui` application driven by a fixed snapshot, with its
  generation record in the assets README (#204).
- Point the distribution's Documentation URL and the README at the documentation site,
  https://agcoord.readthedocs.io, now that it builds there (#208).
- Fix a submitting client aborting with `cannot inspect gate queue protocol …: database is
  locked` while its admitted row kept running, so a wrapper read exit status 2 as a verdict.
  The read-only protocol inspection now waits through transient SQLite contention for the
  configured `database_timeout` instead of failing on the first busy lock; `agc run`, `full`,
  and `land` retry a transient coordinator error for five seconds while following; and a
  stream that is still lost ends with exit status 75, a message that the job continues with
  `agc log <id> --follow` and `agc show <id>`, and, under `--json`, a `coordinator-unreachable`
  object carrying the run ID, so it cannot be mistaken for a refusal or a red gate (#207).

## 0.6.3 — 2026-09-05

- Rewrite the README around the problem AGCoord solves for coding agents that share one
  machine, add a no-root quickstart (`docs/quickstart.md`) that runs the released broker as an
  unmanaged user-owned executable in a dedicated spool, regroup the documentation index by
  reader journey, and replace the unresolved `RELEASE_VERSION` placeholder in the README and
  the native host runbook with runnable commands (#185).
- Publish the documentation as a Sphinx site for Read the Docs: `.readthedocs.yaml`,
  `docs/conf.py` (MyST, Furo, warnings fatal, version read from the installed
  distribution), hidden toctrees in the documentation index, and include pages that carry the
  root README, changelog, and contributor guardrails into the site (#187).
- Add the agent integration guide (`docs/agents.md`): the paragraph to paste into `CLAUDE.md`
  or `AGENTS.md`, the three rules and why they exist, a table of every submission refusal
  and landing handback with the agent's next action, naming agents, sizing claims from
  receipts, parallel tools inside one job, sandboxed shells, and orchestrators (#189).
- Add `docs/why.md`, the case for AGCoord in depth, and `docs/comparison.md`, which places it
  next to hosted merge queues, local job queues, agent session managers, Gas Town, sandboxes,
  and local CI runners by the reader's situation (#191).
- Refuse a `run`, `full`, or `land` submission made outside a Git repository with one line that
  names the rule and the remedy (`… is not inside a Git repository; agc schedules work per
  repository and worktree, so run it from a checkout or pass --checkout PATH`), keeping Git's
  own reason after it instead of printing it alone. Describe the distribution on PyPI as a
  local CI and merge queue for coding agents that share one machine, with keywords, so the
  package can be found (#193).
- Trust a broker executable owned by the current user when its SHA-256 equals the digest
  pinned in the client, computed before the file is executed; every other selection check is
  unchanged, `allow_development` is needed only for a build from source, and a user-owned
  file from another release is refused as `native-broker-pin-mismatch` with the command to
  fetch the right one. Add `agc host install --user`, which downloads this client's standalone
  release broker and sidecar through the GitHub adapter, verifies both, places the file at
  `~/.local/libexec/agcoord/agcoord-broker`, selects it once, and writes an unmanaged
  configuration into the default or `--state-dir` spool when none exists; it needs no
  privilege, is idempotent, is the upgrade path after a client upgrade, and refuses a spool
  configured for another broker or one whose broker is live. The README and quickstart
  try-out become two commands (#195).

## 0.6.2 — 2026-09-03

- Fix a tmpfs-backed `check` or `full` run whose command exited 0 being recorded as failed with
  exit status 125 and no `failure_reason`. The native launcher that supervises a tmpfs-backed
  command tried to unmount the scratch after the command finished, which the kernel refuses once
  the launcher's capabilities are dropped, and it reported that refusal in place of the command's
  status; `land` rows hid the defect because the broker prefers the land worker's own reported
  status. The launcher now relays the command's exit status or termination signal unchanged and
  leaves the private mount namespace to the kernel's teardown (#181).

## 0.6.1 — 2026-09-03

- Let a `tmpfs` binding opt in to executable scratch with `"exec": true` in the broker's
  configuration: the run's tmpfs is then mounted `nosuid,nodev` without `noexec` and verified as
  such, so jobs that execute what they write under `TMPDIR` — command doubles, throwaway virtual
  environments, downloaded plugin executables — can run on accounted scratch. The default and
  every existing configuration stay `noexec`; `exec` on any other kind or a non-boolean value is
  refused at configuration load, and stored contracts carry the flag only when set (#177).

## 0.6.0 — 2026-09-03

- **Breaking:** retire the Python reference broker. `CoordinatorBroker`, the hidden `serve`
  entry point, protocol-4 owner discovery, the legacy drain/resume/maintenance helpers,
  `migrate_queue`, `agc migrate`, and the Python cgroup, project-quota, and worker enforcement
  backends are removed; the wheel's only broker is the native executable it installs. A client
  that meets a coordinator spool below protocol 5 refuses every command before starting or
  claiming a broker and names AGCoord 0.5.2 as the release that migrates it. Conformance
  manifest v3 points its migration behaviour at the native broker's own legacy-synthesis tests,
  and the release verifier no longer runs a Python migration rehearsal. Final stage of
  retiring the Python broker (#165).
- Fix `--repository` against the native broker: an explicit repository identity is now hashed
  into its `repository_id` like a discovered one, so names such as `example/widgets` are no
  longer refused as invalid identifiers (#168).
- Fix `agc land --no-target-sync` and per-request `agc land --avoid` on the native broker. The
  broker removed every coordinator-reserved environment name before launching the land worker,
  so both options were silently ignored; it now passes them to the worker as `--no-target-sync`
  and `--avoid` arguments and refuses an invalid setting at submission (#169).
- Fix failed lands on the native broker recording no `failure_reason`. A red gate now records
  `gate-failed` and every other handback its documented stable code (`stale-main`,
  `head-changed`, `pr-not-ready`, `publish-failed`, `merge-error`, `avoided-commit`), as the
  coordinator guide describes (#170).
- The Python test suite drives a test-owned native broker. `tests/conftest.py` builds the
  development `agcoord-broker` on first use (or takes `AGCOORD_TEST_NATIVE_BROKER`), and
  client-boundary tests run against that protocol-5 owner instead of the in-process protocol-4
  reference; `scripts/check-conformance` builds the broker before the Python suite. Second
  stage of retiring the Python broker (#165).

- Make conformance single-implementation. Manifest version 3 names native test selectors only,
  drops the Python-reference owner-eligibility difference, and `scripts/check-conformance`
  validates and collects one implementation while still running the complete Python and Rust
  suites. The protocol-4 Python broker is no longer a conformance oracle; this is the first stage
  of retiring it (#165).

- Let a `full` or `land` worker that declared a tmpfs or project-quota scratch policy verify its
  admission. Under such a policy both brokers start the command as the direct child of a
  launcher and record the launcher as the worker, so the command's own PID never matched;
  admission verification and land phase reporting now accept the live direct child of the live
  recorded launcher, proven by its start identity. Rows without a scratch policy are unchanged.

## 0.5.2 — 2026-09-03

- Add `agc verify-admission` as a public subcommand with the same arguments and exit codes as the
  hidden `python -m agcoord.queue verify-admission` entry point, so an admitted worker whose own
  interpreter has no `agcoord` installed can prove its exact admission through the machine's `agc`.
  The module entry point keeps working for the transition.

## 0.5.1 — 2026-09-03

- Create every downloaded native-host asset and cache directory owner-only regardless of the
  invoking umask. On accounts with a permissive umask, `agc host install --download` and
  `agc host upgrade --download` wrote group-writable assets and then refused the bundle they had
  just fetched; the downloader now sets explicit modes, and an intact cache left in that state
  by an earlier client is repaired on reuse instead of refused.

## 0.5.0 — 2026-09-03

- Move the client's supported native broker line to 0.5.x. A 0.5.0 Python client selects and
  commands only a 0.5.x broker for ordinary work and refuses a retained 0.4.x executable; the
  host upgrade's maintenance drain still admits the outgoing 0.4.x broker.
- Make `land` the only repository-lane barrier and scope it to its worktree. A `full` keeps its
  clean exact-head submission requirement and receipt but is admitted like a check, and a running
  or earlier-queued land now excludes only other lands in its repository and jobs submitted from
  its own worktree; checks and fulls from other worktrees of the same repository overlap it when
  their declared resources fit. Within one lane, a queued job that is blocked by a land, by its
  worktree, or by capacity lets later admissible lane work pass it, so lane work packs by declared
  resources the way unrelated repositories already did. Both brokers apply the same rule, and the
  conformance manifest pairs the new lane-packing and worktree-scoped-barrier tests.
- Stop refusing a landing as `head-changed` when the forge briefly still reports the head that
  `agc land`'s own target-sync push replaced. The repeated preflight now treats exactly that head
  as read-after-write lag and re-reads for a bounded wait (every 2 seconds, at most 30 seconds)
  before deciding; any other head, or the replaced head outliving the wait, is still refused.
- Accept `--broker-sha256` on `agc host install` and `agc host upgrade`, so a client that ships
  no native-host pin can still download and install a bundle it can actually check, and so an
  operator can demand a digest comparison on a bundle path that an unpinned client would
  otherwise skip. A supplied digest never weakens a released client: one that disagrees with the
  shipped pin is a refusal rather than an override.
- Add `agc avoid SHA [--reason TEXT]`, with `--list` and `--remove SHA`, storing commits that no
  landing on this machine may publish again. Every `agc land` now refuses before any push when a
  stored commit — or one passed with `--avoid SHA` for that landing — is reachable from the
  request head, from the current target, or from the head that target synchronization would
  push, and checks the target once more before publishing. The set lives in an owner-only
  `avoid.json` beside `config.json`, needs no broker, survives `agc clear` and broker restarts,
  and travels with the state directory through migration and rollback. The refusal code is
  `avoided-commit`; the recovery is a fresh request branch from the current target.

- Decide every shared caller-side refusal before starting a broker. `agc run`, `agc full`, and
  the land and merge submissions now settle repository discovery, the exact clean head, the
  caller PID, and the no-nesting rule before selection or autostart, so a refused submission
  can no longer leave a new owner and queue behind in the target state directory. Only the
  owner's declared capacities are checked after a broker exists, and a dirty checkout is still
  refused before a nested submission is.
- Fetch the matching native-host bundle with `agc host install --download` and
  `agc host upgrade --download` instead of requiring an operator to assemble the eight release
  files by hand. The download is an optional GitHub adapter; the coordinator core still accepts
  only a prepared bundle directory, and an explicit bundle path keeps working unchanged for
  hosts without network access.
- Refuse a native-host package whose broker is not the one this client release was built
  against. Clients now ship a checked-in digest of the reproducible broker, compare it against
  the bytes the package actually carries, and refuse to download at all when a client carries no
  pin. A bundle's own manifest and `.sha256` sidecars travel with the files they describe, so
  they cannot establish which release a download is; the shipped pin arrives with the Python
  distribution instead. The release gate refuses to publish a version whose pin is missing or
  does not match the released broker.
- Stop reporting a completed `agc host install` or `agc host upgrade` as a failure. Starting the
  managed service and owning the state directory are separate events, so verification now waits
  for the restarted broker to own the spool before submitting the enforcement proof, and still
  fails closed with the exact drain ID and service state if ownership never appears.

## 0.4.1 — 2026-09-02

- Let one `agc host upgrade` cross a minor release boundary. The upgrade's drain now selects the
  broker that is actually installed, which is still on the outgoing release line until activation,
  instead of refusing it against the client's own supported line. Ordinary client commands keep
  the strict release-line policy, and every other selection boundary is unchanged.

## 0.4.0 — 2026-09-02

- Move the client's supported native broker line to 0.4.x. A 0.4.0 Python client selects and
  commands only a 0.4.x broker and refuses a retained 0.3.x executable, matching the release
  compatibility matrix.
- Stop granting implicit unbounded scratch to jobs that declare no scratch resources. The Python
  and native brokers now remove inherited `TMPDIR`, `TMP`, and `TEMP` values and create no per-run
  scratch directory unless the job requests a complete tmpfs or project-quota policy. A
  best-effort scratch setup failure likewise continues without managed scratch instead of
  falling back to an unbounded disk directory.
- Add `agc host install` and `agc host upgrade` as verified one-command native-host operations
  after the exact matching Python client is installed. They validate the complete release bundle,
  enforce the managed default-spool boundary, orchestrate fresh activation or exact-ID draining,
  verify the restarted identity, and retain an enforced CPU proof. Fresh managed installs create
  CPU and job capacity from the process's available affinity so the existing greedy scheduler can
  pack declared requests without a fixed two-way partition.

## 0.3.2 — 2026-09-02

- Allow the installed Python client to perform only its authenticated run-scoped callbacks from
  a managed admitted user namespace, where Linux represents the fixed host-root-owned broker
  with the overflow UID. Selection still rejects arbitrary overflow-owned paths and requires
  exact namespace maps plus the restricted AppArmor preflight; general nested client operations
  retain the ordinary root-owner policy. Publication workers now preserve a virtual environment's
  Python entry-point instead of resolving it to a potentially stale base installation.
- Normalize host-package creation modes and preserve archived modes during verification, so
  package bytes are independent of the invoking umask and the atomic release gate validates the
  artifact correctly under a restrictive worker umask.

## 0.3.1 — 2026-09-02

- Add durable `agc drain` and exact-token `agc resume` maintenance operations. Drain atomically
  refuses new submissions while admitted checks and authoritative lands finish, survives broker
  replacement and protocol migration/rollback, remains visible through JSON and the TUI, and is
  now required—with its exact receipt—before replacing host files for an existing spool.

## 0.3.0 — 2026-09-01

- Make `land` mechanically merge an advanced target into an unchanged same-repository request
  branch before gating by default. The lease-protected source update becomes the row's durable
  exact head before the gate; conflicts and source races fail closed, and
  `--no-target-sync` retains the explicit stale-target refusal.
- Add a tested native migration and rollback runbook with a compatibility matrix, whole-spool
  backup rehearsal, mixed-owner refusals, capability verification, retirement criteria, and
  stable troubleshooting actions. A clean-install release verifier now binds the Python, native,
  and host artifacts to one versioned manifest and aggregate checksum set before publication.
- Add the verified native host bundle, long-lived delegated systemd user service, and
  three-domain enforcing AppArmor boundary without `default_allow`/unconfined policy. Staged
  installation and upgrade refuse live work and never
  restart implicitly; managed startup verifies the fixed root-owned release identity, service
  cgroup, controllers, global namespace restriction, and setup profile, while admitted broker
  calls and arbitrary submitted commands remain namespace-restricted. A real-host probe proves
  an enforced CPU receipt without weakening Ubuntu's global policy and retains broker and kernel
  diagnostics, including the failing cgroup2 mount's Linux error number, when namespace setup
  fails. Namespace isolation falls back to a leaf-only bind mount when Linux reports that the
  namespace-rooted cgroup2 view collides with the inherited mountpoint, and native metric parsing
  accepts dotted cgroup fields emitted by Linux 6.17 and later. The trusted launcher enters the
  admitted AppArmor profile before setting `no_new_privs`; later broker-client execution stacks
  another restricted profile instead of requesting a forbidden replacement domain.
- Retry native broker startup through a bounded transient ownership-lock collision while
  preserving the stable refusal for a genuinely live owner.
- Publish a native broker's live owner identity only after its termination handlers are ready,
  and require crash-recovery startup checks to observe the exact replacement PID rather than
  accepting stale metadata retained in the locked ownership file.
- Add a strict version-1 Python/native conformance manifest and executable release gate covering
  commands, repositories, atomic publication, the real TUI, protocols, resources and receipts,
  migrations, contention, cancellation, crash recovery, malformed-input corpora, and the core
  no-duplicate/no-stale/no-unrelated-kill/no-unverified-enforcement safety properties.
- Route the Python CLI, client, TUI, atomic publication worker, and pytest-xdist child leases
  through the protocol-5 Rust broker. Native selection now verifies one explicit executable and
  exact live-owner identity, concurrent autostart elects one owner, protocol-4 state requires an
  explicit idle migration, and missing, stale, or incompatible binaries fail without a Python
  fallback.
- Bring the Rust broker's persistent project-quota scratch backend to parity: resolve supported
  ext4 and XFS mounts, allocate collision-safe project identities, apply and verify byte and inode
  ceilings, isolate quota authority from workers, retain terminal usage, and recover or clean up
  only identity-verified state across completion, cancellation, and broker crashes.
- Bring the Rust broker's cgroup v2 backend to enforcement and receipt parity: verify delegated
  namespace rooting, own collision-safe leaves, apply and measure CPU, process, memory, pressure,
  swap, tmpfs, bandwidth, IOPS, and I/O-weight controls, retain terminal and recovery evidence,
  support required refusal or best-effort tmpfs disk fallback, and reject malformed durable
  resource contracts, receipts, state, or recovery handles without rewriting them.
- Replace the native broker's direct command spawn with an authenticated in-process launcher:
  user code remains blocked through durable PID/start-token/process-group ownership, verified
  capability and descriptor cleanup, and a token-bound final release. Cancellation now drains
  the complete owned process group, while recovery refuses conflicting or reused identities
  without signaling unrelated processes.
- Add the protocol-5 Rust scheduler and durable SQLite owner with repository barriers and fair
  lanes, capacity admission, cancellation and atomic land authority, WAL contention handling,
  graceful shutdown, identity-safe crash adoption, stable corruption refusals, and verified
  protocol-1-through-4 migration. Native rollback restores its protocol-4 baseline, preserves
  terminal native history, and prevents reuse of every pre-rollback gate receipt.
- Add a pinned Rust workspace and reproducible static x86_64 Linux broker artifact with bundled
  SQLite, exact protocol/build identity, checksums, provenance, dependency inventory, and
  automated ELF and clean-copy reproducibility audits.
- Define the target single-executable Rust broker architecture, including its trust boundary,
  durable protocol 5, native worker handshake, AppArmor transition, explicit protocol-4
  migration, Python client compatibility, and ordered implementation constraints.
- Document that Ubuntu's unprivileged user-namespace restriction can make an explicitly
  delegated cgroup v2 backend fail with `namespace-mapping-failed`, and that granting `userns`
  permission to a copied Python interpreter or root-owned virtual environment is not a narrow
  broker-specific workaround.

## 0.2.2 — 2026-08-31

- Preserve every identity-verified live worker when a broker exits unexpectedly, allowing a
  replacement owner to adopt it instead of recording an unrequested cancellation; explicit
  broker shutdown remains a graceful cancellation boundary.
- Put current queue databases in WAL mode, retry transient SQLite contention in the pump and
  idle health check, defer contended activity heartbeats without masking successful operations,
  and add a positive `database_timeout` setting (10 seconds by default).

## 0.2.1 — 2026-08-31

- Use one stable `unnamed` identity when neither `--agent` nor `AGCOORD_AGENT` is set, retain
  the exact caller PID separately, and omit legacy per-PID fallbacks from the TUI agent picker.
- Keep the TUI's vertical viewport stable throughout periodic refreshes instead of briefly
  snapping to the top while rows are rebuilt and then restoring the previous position.
- Replace repository and agent filter cycling in the TUI with searchable picker menus that
  provide explicit all-values choices and preserve the current filter when dismissed.
- Show each run's branch in a dedicated TUI table column, prioritizing branch and then label
  width on larger terminals while retaining the no-horizontal-scrollbar 80-column layout.
- Require the supported Textual 8 release line (`textual>=8.2,<9`) instead of maintaining
  compatibility with Textual 1 through 7 or accepting an unvalidated future major.

## 0.2.0 — 2026-08-30

- Rename the installed console command from `agcoord` to `agc` while retaining `agcoord` as
  the PyPI project, import package, module entry point, state namespace, and protocol identity.
- Add typed resource bindings, explicit admission-only/best-effort/required modes, sanitized
  backend capability probes, and durable requested/applied/peak/event receipts. Protocol-1 and
  protocol-2 history migrates without reinterpreting legacy resource names as enforced limits.
- Add authenticated child CPU leases so concurrent tools inside one admitted run can fairly
  divide its declared CPU budget with exact or partial grants, cancellation, crash reclamation,
  and broker recovery without nested jobs or extra history rows. Protocol 3 requires an explicit
  migration that preserves terminal history while adding the durable lease catalogue.
- Add an optional `agcoord[xdist]` pytest plugin that sizes `-n auto`, `-n logical`, and explicit
  positive worker counts from the admitted run's child CPU budget. Plain pytest and `-n 0` stay
  serial, outside-run behavior stays upstream, workers never lease recursively, and controller
  crash or cancellation returns the complete lease.
- Add a rootless Linux cgroup v2 lifecycle backend for an explicit delegated subtree. It probes
  namespace-safe delegation, attaches the blocked launcher before user code, contains later
  descendants behind an `nsdelegate` boundary, kills the full tree, and recovers or cleans only
  identity-verified run leaves across broker restarts, with explicit required and best-effort
  fallback.
- Enforce typed CPU allocations as aggregate `cpu.max` bandwidth with a fixed 100ms period and
  typed process allocations as subtree-wide `pids.max` task limits. Preserve CPU weight and
  affinity as separate policies, measure conservative CPU and PID peaks, and retain deduplicated
  throttle or PID-exhaustion events through normal completion and cancellation.
- Enforce hard memory, pressure, and swap byte budgets with cgroup v2; default hard-memory runs
  to zero swap, terminate local OOMs as one process group, preserve final memory/swap peaks and
  pressure or limit evidence, and expose `memory-oom` without overriding cancellation.
- Provision optional per-run tmpfs scratch with byte and inode ceilings, safe private mount
  options, memory-cgroup accounting, a pre-exec setup handshake, best-effort directory fallback,
  durable usage/limit evidence, and namespace-owned teardown across completion or cancellation.
- Provision optional persistent scratch trees on explicitly project-quota-enabled ext4 or XFS
  filesystems, with atomic byte/inode limits, collision-safe project identities, terminal usage,
  capability-stripped workers, crash recovery, and required or best-effort fallback semantics.
- Enforce typed symmetric or directional per-device bandwidth and IOPS ceilings plus optional
  I/O weights for safely resolved scratch devices, with verified controller values, durable
  device identity, interval-rate peaks, terminal sampling, and fail-closed storage-stack checks.
- Keep the default-width TUI free of an unnecessary horizontal scrollbar when long queues
  require vertical scrolling, without removing the visible gutters between columns.
- Configure every broker from one `config.json` in its state directory, holding `capacities`,
  `bindings`, `cgroup_root`, and optional `cgroup_io` paths. **Breaking:**
  `AGCOORD_CAPACITIES`, `AGCOORD_RESOURCE_BINDINGS`, and `AGCOORD_CGROUP_ROOT`, and the
  comma-separated `name=units` capacity syntax, are removed with no deprecation period; move
  those values into the file. `AGCOORD_STATE_DIR` is unchanged and now selects which
  configuration file a client and broker share.

## 0.1.1 — 2026-08-30

- Replace the cartoon character with a naturalist botanical gourd while retaining
  the stable mascot URL, transparent canvas, and compact README presentation.
- Separate compact TUI columns with visible gutters and mark every clipped value with an
  ellipsis while retaining the complete value in the detail view.
- Expand the TUI `LABEL` column into space available beyond 80 terminal columns and restore
  its compact ellipsis form when the terminal narrows.
- Show compact human-readable remote or local repository names in the TUI table and full
  readable identities in its filter header while retaining hashes as internal lane keys.

## 0.1.0 — 2026-08-30

- Publish the standalone `agcoord` distribution, import package, module entry point, and
  console command for Python 3.10 and newer.
- Coordinate multiple agents, Git worktrees, and repositories through one detached,
  user-scoped broker with durable job IDs, logs, resource capacities, repository barriers,
  cancellation, history clearing, recovery, and private scratch reclamation.
- Add `land`, one durable repository-barrier request that preflights an exact clean head,
  runs its captured gate, and immediately publishes a green result without releasing its
  lane or resources; red gates and stale target/head observations publish nothing.
- Expose land phases, gate exit status, one combined transcript, safe cancellation
  boundaries, and crash recovery that never reruns a gate. Keep `full` as a standalone
  exact-head validation command instead of a full-plus-publication landing sequence.
- Provide GitHub metadata and exact ref-publication adapters without making `gh` a core
  import dependency.
- Add `run`, `full`, `land`, `list`, `show`, `log`, `cancel`, `tui`, `migrate`, and `clear`
  workflows, including a compact live multi-repository terminal view.
- Give admitted workers immutable run ID, exact kind, and resolved state-directory context
  so internal repository gate wrappers can verify the correct full or land admission even
  with an explicit state directory, without exposing environment values or credentials in
  public job rows.
- Build, audit, and clean-install the standalone wheel and source archive before publishing
  those exact artifacts directly to production PyPI.
