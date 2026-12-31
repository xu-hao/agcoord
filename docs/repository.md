# Wire up a repository

After the [quickstart](quickstart.md) and [host installation](installation.md), put
repeatable commands and claims in the repository so people and agents submit the same
work. Then add the [coding-agent instructions](agents.md) and [native skill](skills.md).
The [repository defaults contract](coordinator.md#repository-gate-and-resource-defaults)
defines the complete schema and precedence rules.

## 1. Choose the gate and default claims

Create `agcoord.toml` at the Git worktree root. This example suits a small Python
repository; replace the command and sizes with those your checks actually need:

```toml
[gate]
command = ["python", "-m", "pytest", "-q"]
docs_command = ["sphinx-build", "-W", "-b", "html", "docs", "build/docs"]
no_overflow = true

[gate.resources]
cpu = 4
memory = "8G"

[run]
no_overflow = true

[run.resources]
cpu = { default = 1, max = 4 }
memory = { type = "bytes", default = "2G" }
```

`[gate]` applies to `agc full` and `agc land`; `[run]` applies to `agc run` and uses
rule tables rather than scalar resource defaults. `"8G"` means 8 × 1024³ bytes.
Choose capacities your broker offers; defaults describe a request, not new host capacity.
Start with `no_overflow = true` while the checks depend on local tools. Later,
[prepare the repository for overflow](overflow.md) before allowing remote execution.

A job on this machine is stopped when it runs too long: after one hour for `agc run` and three
hours for `agc full` and `agc land`, unless the host sets other defaults. Set limits that suit
the repository's commands, with room for a busy machine:

```toml
[gate]
max_runtime = 5400

[run]
max_runtime = 1200
```

The values are whole seconds. A job that reaches its limit ends `failed` with
`failure_reason=runtime-exceeded`, and `--max-runtime SECONDS` replaces the limit for one
submission. See
[maximum runtime on this machine](coordinator.md#maximum-runtime-on-this-machine).

Once the gate works, list the variables it needs so that its verdict no longer depends on
the rest of the submitting shell:

```toml
[gate]
environment = ["HOME", "PATH"]
```

A `full` or `land` gate on this machine then receives only those variables from the
submitter, plus what AGCoord sets for the job, and queued `land` requests are gated together
only when those variables are equal. Without the list, a native gate inherits the whole shell
and requests batch only from identical shells. The
[declared gate environment](coordinator.md#declared-gate-environment) contract has the details.

If the repository declares a toolchain image in `.agcoord/overflow.json`, you can opt local
checks and gates into running inside the unpacked image with a writable memory-accounted overlay
instead of depending on the host's tools or a host gate `PATH` (and add
`require_capabilities = ["bwrap"]` for jobs that need Bubblewrap on opted-in hosts or capable
overflow pools):

```toml
[gate]
command = ["pytest", "-q"]
host_preflight_command = ["python3", "scripts/check_land_hygiene.py"]
local_image = true
environment = ["CI"]

[gate.resources]
cpu = 4
memory = "8G"
tmpfs = "2G"
tmpfs_inodes = 262144

[run]
local_image = true
environment = ["CI"]

[run.resources]
cpu = { default = 1, max = 4 }
memory = { type = "bytes", default = "2G" }
tmpfs = { type = "bytes", default = "1G", requires = ["memory", "tmpfs_inodes"] }
tmpfs_inodes = { default = 65536, requires = ["tmpfs"] }
```

`local_image = true` is independent of `no_overflow = true`: omit `no_overflow = true` to let
jobs overflow to configured pools when this machine is busy while still using the unpacked image
locally. Inside the image, `PATH` and `HOME` always come from the image (even if listed in
`environment`), a submitter's `AGCOORD_*` never enters, and a bounded scratch claim (`tmpfs` or
`project-quota`) is required for `/tmp`. If `.agcoord/overflow.json` also declares
`"caches": ["pip", ...]`, local-image checks and gates reuse repository-scoped `/cache/NAME`
directories across worktrees, `full`, and `land` (while distinct repositories remain isolated),
and overflow pools start with empty writable `/cache/NAME` directories; if it declares
`"read_only_rootfs": true`, local-image runs mount `/` read-only (`EROFS` on image paths while
keeping `/workspace`, `/tmp`, `/var/tmp`, `/cache/NAME`, and `$HOME` writable). Two queued local-image
lands batch whenever their declared `[gate] environment` values match (excluding `PATH` and
`HOME`), even from different worktrees and shells.

Optional `[gate] host_preflight_command` declares a fast host-side check (such as pull-request
metadata verification or `git diff --check`) that `agc land` runs on the host gate checkout—with
`.git`, normal host credentials, `AGCOORD_RUN_ID`, `AGCOORD_RUN_KIND`, `AGCOORD_STATE_DIR`, and
`AGCOORD_BATCH_ATTRIBUTION_FILE` (for multi-PR batches)—**before** entering the isolated
`--local-image` or overflow gate container and before `--reuse-full` publication. The hook must
not modify tracked or working files in the gate tree (use `$TMPDIR` for temporary files). The isolated
gate container itself still receives neither `.git` nor host credentials, and cross-worktree
land batching continues to work whenever queued requests declare the same
`host_preflight_command`. See [host-side land preflight hook](coordinator.md#host-side-land-preflight-hook).
Pass `--no-local-image` to run a single
`agc run`, `agc full`, or `agc land` natively (for example, a check that talks to a host daemon),
or `--local-image` to opt one submission in.

If you prefer `pyproject.toml`, use `[tool.agcoord.gate]`,
`[tool.agcoord.gate.resources]`, `[tool.agcoord.run]`, and
`[tool.agcoord.run.resources]` with the same contents. Use one location:
`agcoord.toml` takes precedence and the two files are never merged.

## 2. Validate and submit

Validate without starting a broker:

```bash
agc repo-config
agc repo-config --json
```

The output identifies the source file and expands byte values and resource rules.
For host-specific resource bindings, also pass `--state-dir PATH`. Fix a named
`repo-config-invalid` or `repo-config-resource-refused` error before submitting.

A focused run always supplies its command and inherits `[run]` claims:

```bash
agc run --label "API tests" -- python -m pytest -q tests/api
agc run --label "larger API tests" --resource cpu=2 -- python -m pytest -q tests/api
```

The second command replaces only the CPU default. CLI resource values are integers;
write `--resource memory=4294967296` for 4 GiB.

Commit the configuration and other intended changes before an exact-head gate:

```bash
agc full --label "repository gate"
```

`full` requires a clean checkout and uses `[gate] command`. When ready to publish a
pull request through the configured forge adapter, `agc land PR_NUMBER --label
"gate and publish"` uses that same default in one gate-and-publication request; see
[atomic landing](coordinator.md#atomic-landing). A prior `full` is optional.

`docs_command` is recorded and validated for people or tools to select. No submission
selects it automatically. To run documentation checks, pass the command explicitly:

```bash
agc run --label "documentation build" -- sphinx-build -W -b html docs build/docs
```

## Add bounded scratch only when needed

For a host with the standard `memory`, `tmpfs`, and `tmpfs_inodes` bindings, add these
entries under each applicable resources table:

```toml
# Under [gate.resources] or [run.resources]:
tmpfs = { type = "bytes", requires = ["memory", "tmpfs_inodes"], max = "16G" }
tmpfs_inodes = { default = 524288, requires = ["tmpfs"] }
```

A run without scratch still claims only CPU and memory. Adding
`--resource tmpfs=1073741824` also adds the conditional inode default. Keep the
companion's `requires = ["tmpfs"]` so an inode-only default does not make ordinary
runs invalid. Set memory large enough for the host's
[tmpfs policy](coordinator.md#bounded-tmpfs-scratch), which requires the page-rounded scratch size not to exceed the hard memory claim.
Leave memory headroom for the processes too, and use the admitted scratch directory.

## Divide CPU among parallel tools

A local admitted job owns one CPU budget for all its descendants. Each tool that starts
workers must acquire a share of that budget, use the granted worker count, and release
it after the workers stop. Do not start a nested `agc run` from a gate.

For pytest-xdist, install the adapter in the environment that runs pytest:

```bash
python -m pip install 'agcoord[xdist]'
agc run --label "parallel tests" --resource cpu=4 -- python -m pytest -n auto
```

The adapter leases up to the parent claim and starts the granted number of workers.
If two controllers run together, cap each with `--maxprocesses=2` so one does not
reserve the entire four-CPU budget. The
[adapter contract](coordinator.md#optional-pytest-xdist-adapter) defines exact and
automatic worker modes. In an overflow job, `-n auto` starts
[as many workers as the job claims CPUs](coordinator.md#pytest-workers-in-an-overflow-job),
without the adapter.

For another local tool, use the public client inside its admitted wrapper:

```python
import os
import subprocess

from agcoord import CoordinatorClient

client = CoordinatorClient(state_dir=os.environ["AGCOORD_STATE_DIR"], autostart=False)
with client.acquire_child_cpu_lease(4, minimum=1, timeout=30) as lease:
    subprocess.run(["my-test-runner", f"--workers={lease.granted}"], check=True)
```

Replace `my-test-runner` with your tool. The context manager releases the lease on
normal or exceptional exit; `minimum=1` permits a smaller grant while siblings are
active. [Child CPU leases](coordinator.md#child-cpu-leases-for-parallel-tools) define
fairness, timeout, and process-identity rules. A remote container cannot call the local
broker: for overflow, size parallel tools explicitly within the remote claim instead.

## Keep bad combinations out of a batch

AGCoord lands several waiting pull requests with [one gate](coordinator.md#batching-and-bisecting-queued-lands).
Some of them may be fine alone and wrong together. If a fast script can tell, declare it, and
the land that leads the batch runs it before it adds anyone. A request that does not fit stays in
the queue, and the next one is tried in its place.

Add `.agcoord/batch-screen.json`:

```json
{
  "command": ["python3", "-I", "-B", "scripts/check_batch.py"],
  "max_runtime": 60
}
```

This example refuses a batch that would add two migrations with the same number:

```python
"""Refuse a batch that adds two migrations with one number."""

from collections import Counter
import os
from pathlib import Path
import sys
import traceback


def migrations(root: str) -> set[str]:
    return {path.name for path in Path(os.environ[root], "migrations").glob("*.sql")}


def main() -> int:
    candidate = migrations("AGCOORD_BATCH_SCREEN_CANDIDATE_ROOT")
    added = candidate - migrations("AGCOORD_BATCH_SCREEN_TARGET_ROOT")
    numbers = Counter(name.partition("_")[0] for name in added)
    repeated = sorted(number for number, count in numbers.items() if count > 1)
    print("migration numbers added twice:", ", ".join(repeated) or "none")
    return 1 if repeated else 0


try:
    status = main()
except Exception:
    # Python itself would exit with 1, which means "refused".
    traceback.print_exc()
    status = 2
sys.exit(status)
```

Exit status `0` accepts the combination and `1` refuses it. Anything else means that the check
could not decide, and then nobody more is added. The script runs from the target branch and only
reads the candidate. Never import or run a file from there: it has not passed any gate yet.

Validate the declaration with `agc repo-config`. Both files take effect once they are on the
target branch. The [contract](coordinator.md#fast-check-before-a-claim) lists everything the
script receives, and the [report](batch_screening.md#3-when-the-check-pays) helps to judge
whether a check is worth its time.

| | Fast check | [`host_preflight_command`](coordinator.md#host-side-land-preflight-hook) | Gate |
| --- | --- | --- | --- |
| Runs | Before a batch is claimed | Before every gate, on the exact tree | After the preflight |
| A refusal | Leaves one request out of this batch | Fails the land, or splits the batch | Fails the land, or splits the batch |
| Code comes from | The target branch | The merged tree | The merged tree |
| Good for | Rules about combinations | Pull-request metadata, Git state | Everything else |

## 3. Connect coding agents

Install the [native skill](skills.md), then add the [persistent agent trigger](agents.md)
to the repository's agent instructions. Ask agents to inspect `agc repo-config`, inherit
the defaults, and override only the claims a particular check needs. Keep enforcement
rules and wrapper contracts linked to the reference rather than copying them into every
prompt. Continue with [repository overflow preparation](overflow.md) when the local
workflow is stable.
