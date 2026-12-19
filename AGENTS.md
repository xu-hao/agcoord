# AGCoord contributor instructions

Keep this file limited to repository-wide guardrails. Follow the canonical contracts and
procedures listed in [docs/index.md](docs/index.md).

- Keep the core coordinator forge-neutral. Forge-specific metadata and publication
  behavior belong in optional adapters.
- Tests own and stop every broker, worker, repository, and temporary state they create.
  Set `AGCOORD_TEST_NATIVE_BROKER` to an absolute prebuilt debug `agcoord-broker`
  binary (`cargo build --locked -p agcoord-broker`) to skip rebuilding Rust in
  pure-Python checks; release binaries such as `/usr/libexec/agcoord/agcoord-broker`
  omit `cfg!(debug_assertions)` test flags like `--local-userns`.
- Never publish an AGCoord release—to PyPI or as a GitHub release—unless the user
  explicitly requests releasing. When a release is explicitly requested, always publish
  the PyPI upload and the matching GitHub release together; never leave one published
  without the other.
- End changed work with the four-part [session handoff](docs/session_handoff_format.md);
  answer read-only questions directly without an empty handoff shell.
- Follow the [contributor workflow](docs/contributing.md) for commands, bootstrap,
  recovery, and cleanup. The [coordinator guide](docs/coordinator.md) and
  [release guide](docs/releasing.md) define the corresponding component contracts.

<!-- gardenia:begin -->
- File an issue (`#N — one sentence describing the work`) for each code, test, docs, or packaging
  change; work in an issue-named `/var/tmp` worktree from `origin/main`, keep the primary checkout
  read-only, and keep check logs complete (never truncated).
- Verify behavior at public boundaries with focused tests (bug fixes start with a failing one) and
  add canonical docs plus a `CHANGELOG.md` entry for user-facing changes. Tests stop and remove all
  they create and never touch `~/.codex`, `~/.claude`, `~/.gemini`, `~/.config`, or `~/.local`.
- Docs-only changes (every path `README.md`, `CHANGELOG.md`, `AGENTS.md`, Markdown in `docs/`, or
  a `docs/assets/` `.png`/`.svg` with provenance in `docs/assets/README.md`) skip tests and the
  gate; verify the PR file list and diff, then merge via the forge.
- Gate and land only through `agc run` / `agc land <pr>`.
- Never put private project names, machine-local paths, or other repositories' issue links in
  tracked files, commits, or pull requests.
- PyPI uploads and live host or production changes need explicit owner approval per operation.
- Start a release only when every open issue except the release's own carries the `later` label.
<!-- gardenia:end -->

<!-- agrein:begin -->
Default top-level implementation intake, first and later requests, to
workstream-coordinator; honor explicit workflows. Use ticket-delivery before
changes, epic-queue within epics, bug-investigation for defects, owner-escalation
for rulings/live approvals, and handoff to wrap up. Delegate non-trivial
implementation, bug-fix, and review tickets where subagents exist; keep read-only
questions, ticket upkeep, owner escalations, and single-session fallback inline.
Briefs name role and ticket or epic. A ticket belongs to its tracker assignee:
don't start one that is someone else's, assign yourself first, and update it on
handoff or parking. Leaf workers and reviewers do the task themselves (in-process
helper subagents fine, no CLI agents); epic/interior coordinators dispatch.
<!-- agrein:end -->

<!-- agroute:begin -->
Before delegating an authorized task to a worker, invoke the installed `agroute` and `howhard` skills to inspect live
quota, select an eligible route, and honor `needs_review` and the native or cross-agent execution plan; report
unavailable routing or exhausted quota instead of bypassing them. Afterward, record the truthful outcome and measured
usage in `howhard` memory. Assigned leaf workers execute their task directly, without recursive delegation.
<!-- agroute:end -->

<!-- agcoord:begin -->
When running checks or landing pull requests, follow the installed `agcoord` skill: pass a
short plain-English `--label` and integer byte resource claims with `agc run`, and keep
heavy checks portable for overflow unless they are host-bound. Where `agc repo-config` reports
repository defaults (`agcoord.toml` or `[tool.agcoord]`), let them supply claims and the
`full` or `land` gate command, and pass only what you need to change. Use one `agc land` request
for gate and publication. Never run `agc` recursively inside an admitted job or merge a
pull request directly.
<!-- agcoord:end -->
