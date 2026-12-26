# Conformance

The protocol-5 Rust broker is AGCoord's only implementation. The strict versioned contract in
`conformance/manifest-v4.json` names the public black-box tests that prove its required
behavior. A release is not conformant merely because the test suites happen to pass: every
required domain must remain named in the manifest and backed by collected tests, and a selector
that is renamed or no longer collected fails the gate before any suite runs.

## Version 4 contract

Version 4 changes only the execution contract of version 3: the Python suite runs up to four test
modules at once and may reuse a module's passed result while every input of that result is
unchanged. [The Python suite in the gate](contributing.md#the-python-suite-in-the-gate) describes
which inputs those are.

Version 3 keeps the version-2 domains for a single implementation: public commands, repository
lanes, atomic publication, the real TUI, protocol handling, typed resources and receipts,
migrations, contention, cancellation, and replacement recovery. It separately names crash
boundaries around database transactions, launcher release, cgroup attachment, publication
authority, terminal cleanup, and replacement ownership. Its client and stored-state corpora cover
malformed values, and its safety properties prove no duplicate execution, stale publication,
unrelated process kill, or unverified enforcement claim.

Resource coverage proves the zero-scratch default at the worker boundary — the broker removes
caller temporary-directory variables and creates no managed run scratch path unless a provider is
declared — and that a worker under a declared scratch policy still verifies its admission.
It also proves first-fit admission in submission order across repositories and row kinds,
with no capacity reserved for a waiting row, operator promotion ahead of that order without
bypassing a lane or an active land barrier, and the preemption of later checks for such a row.
It proves that a row on this machine is stopped as `runtime-exceeded` at its maximum runtime and
frees its lane and claims, and that a land passes one that waits only for its own worktree.
The first row in queue order that lacks only local capacity stops the local checks behind it in
queue order that minimally cover its shortage (lowest priority tier first—unpromoted before
later-promoted—and youngest running attempt first within a tier, sparing unnecessary victims in
reverse) once it has been queued for `preempt_after` since it last entered the queue, or at once
when it is a land or promoted, and they are requeued at their original sequence. Lands, fulls,
merges, overflow-placed jobs, opted-out checks, checks already preempted twice, and checks ahead
of the starving row in queue order are never stopped, so a row whose shortage only they hold keeps
waiting with nothing reserved for it; a repository-blocked or
overflow-only row preempts nothing; an overflow pool with room is used first; while victims
stop, a later row waits exactly when admitting it would leave the starving row unable to fit,
whatever its kind; a caller's cancellation wins; a victim that passes before any stop reaches
it keeps its verdict, and one that fails in that window is requeued; a victim whose cancel gave
up but whose group emptied before it was removed is requeued with an incident, while one whose
resources are not reclaimed cleanly ends interrupted with its receipt instead of being
requeued; a victim that does not stop keeps its claim while its preemption is abandoned; a
replacement owner completes a requested preemption with the whole stop bound; a starting owner
keeps no submitted environment or stop for a row that is not running; and a victim under an
enforced binding is reclaimed and prepared again for its next attempt.

Repository coverage also proves reusable coordinator-owned exact-head gate trees, stable
logical worktree identity, same-branch serialization, warm artifact retention, and setup
refusals. A deliberately blocked setup proves checks stay responsive and cancellation and
owner replacement do not release the branch reservation while setup still lives.

Contention coverage includes durable maintenance draining: competing submissions linearize
entirely before or after the guard, accepted work and authoritative publication complete, a
crashed owner is replaced only to recover live work, migration preserves the marker, host
activation requires its exact ID, and only exact-ID resume reopens submissions.

Each behavior lists one or more Rust integration test selectors. Selectors exercise clients,
commands, repositories, subprocesses, the Textual application, and test-owned kernel seams;
documentation or source-text assertions are not conformance evidence.

The manifest records one intentional difference in execution mode: ordinary tests use
deterministic, test-owned cgroup and project-quota seams, while real kernel enforcement remains
an explicit dedicated-host proof.

Version 3 replaced the paired Python-reference selectors of version 2. The protocol-4 Python
broker is no longer a conformance oracle; the Python package is the client, and its own suite
still runs in full as part of the gate. Changing a required domain, the implementation identity,
or the execution contract requires a new manifest version. Adding behavior within version 4
requires a public native test and a manifest entry in the same change.

## Executable gate

Run the canonical checker from a dependency-complete checkout:

```bash
./scripts/check-conformance --validate-only
./scripts/check-conformance --broker-bundles-only
./scripts/check-conformance --coverage-only
./scripts/check-conformance
```

Validation is a fast strict JSON/schema and Python broker-bundle AST check (`--broker-bundles-only`
runs the AST check by itself). Coverage mode also asks Cargo to list the named native
tests and refuses any missing selector. The default mode builds the development broker with the
declared Rust build jobs, then runs the complete Python suite with `scripts/run-python-suite` and
the Rust workspace suites; CI and the tag workflow use this mode, so a native artifact cannot be
released after deleting or renaming declared coverage.

The tests of one process never overlap. The Rust test harness uses one test thread, and each
Python test module runs serially in a pytest session of its own; the up to four sessions that run
at once each have their own process namespace and temporary directory. Individual scenarios still
create real concurrent clients, workers, controllers, and crash replacements, while each session
keeps exact ownership of its processes and temporary state. Rust compilation may use four jobs
because it completes before the serial test harness begins. When the checker is the command of an `agc land` request, declare
`cpu=4`; it runs the Python and Cargo controllers sequentially and never submits nested work.

Real cgroup, I/O, tmpfs, and project-quota opt-ins remain governed by the dedicated-host commands
in [the contributor workflow](contributing.md). The native host package adds its separate
AppArmor/systemd enforcement receipt; deterministic conformance does not claim that a host
resource was applied unless the corresponding real-host probe succeeded.

For the disposable hosted recovery rehearsal, CI runs a private temporary copy of the client
whose broker pin is the digest of the separately built native artifact. The package must match
that pin through the ordinary recovery checks. The checked-in release pin is never changed by
the rehearsal, and release-candidate validation still requires that pin to match the release.
