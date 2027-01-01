# Maintenance command reference

| Command | Effect |
| --- | --- |
| `agc drain [--reason REASON] [--no-wait]` | Close submissions and let accepted work finish. `--no-wait` returns once the guard commits. |
| `agc drain --cancel-queued [--reason REASON]` | Cancel the queued rows in the guard transaction and let running jobs finish. The default cancellation reason is `maintenance drain`. |
| `agc resume DRAIN_ID` | Reopen submissions using the exact drain ID. |
| `agc cancel RUN_ID [--reason REASON]` | Cancel a queued or cancellable running job. Supply a reason to record it in the run and its log. |
| `agc promote RUN_ID` | Move a queued job ahead of every queued job that was not promoted before it. It still waits for its lane, land barriers, and capacity. See [promoting a queued run](coordinator.md#promoting-a-queued-run). |
| `agc image prepare [--checkout PATH]` | Build or fetch the image that the repository declares for overflow, and unpack it on this machine unless a complete copy is there. |
| `agc image list` | Show each unpacked image with its size, last use, and whether a process uses it. |
| `agc image remove IMAGE` | Delete one unpacked image, given the start of its content ID. An image in use is refused. |
| `agc cache list` | Show each named repository cache with its repository key prefix, size, last use, and whether a process uses it. |
| `agc cache remove NAME [--checkout PATH \| --repo PREFIX]` | Delete one idle named cache for the selected checkout or repository key prefix. A cache in use is refused. |
| `agc host install --download [--enable-local-image-bwrap]` | Install the managed broker (and optionally enable static nested `/usr/bin/bwrap` for `--local-image` jobs requiring capability `bwrap`). |
| `agc host upgrade --download [--cancel-queued] [--enable-local-image-bwrap \| --disable-local-image-bwrap]` | Stage and activate the managed broker (preserving or toggling nested-`bwrap` opt-in state). Within a release line it drains the outgoing broker itself, and the optional queue cancellation requires support in that broker. Across release lines it continues from a drain completed before the client changed and refuses `--cancel-queued`; cancel queued work with `agc drain --cancel-queued` instead. |

Use `agc drain --cancel-queued --json` to read `cancelled_queued_ids` and
`cancelled_queued_count`, and `agc show --json RUN_ID` to read an individual run's
`cancellation_reason`. See the
[durable drain contract](coordinator.md#durable-maintenance-drain) and the
[host upgrade procedure](native_host.md#upgrade-recovery-and-rollback) for receipt and
ownership details, and [unpacked repository images](coordinator.md#unpacked-repository-images)
for what `agc image` keeps and deletes.

## Job logs

| Command | Effect |
| --- | --- |
| `agc log RUN_ID` | Print the copied log. A stale copy for a running Google Cloud job is reported on standard error. |
| `agc log RUN_ID --follow` | Stream the log until the run ends. A terminal stream requests live Google Cloud output. |
| `agc tui` then `l` | Open the selected log and append new output while it is open. |

`agc run`, `agc full`, and `agc land` also request live cloud output when streaming to a
terminal. See [live cloud logs](coordinator.md#live-cloud-logs).

## Allocation history

`agc allocation-history [--seconds N]` reads broker-recorded resource allocations without
starting the broker. `N` is 1–900 seconds, default 300. Plain output lists timestamp, runtime,
resource, and allocation/capacity; `--json` returns the [history response](native_broker.md#reading-recorded-allocations).
Records survive clients closing and broker restarts. The [utilization view](coordinator.md#utilization-view)
plots the same observations when you press `u` in `agc tui`.
