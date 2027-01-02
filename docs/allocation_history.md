# Recorded allocation history

The objective is to preserve recent **observed** allocation peaks independently of readers,
using at most one broker transaction per UTC second, 900 observations, and fifteen minutes
of history. The tradeoff is sampling: short jobs between observations can be missed. The
[utilization guide](coordinator.md#utilization-view) describes the controls; the
[read-only interface](native_broker.md#reading-recorded-allocations) describes the response.

Assumptions:

1. One serving broker owns the spool and records its configured capacities.
2. UTC normally advances; elapsed time between observations represents time, not work.
3. Allocated claims describe reservations, not measured CPU occupancy or resident memory.
4. Operators need a bounded recent history, not a complete accounting archive.

## Recording without clients

The broker's existing serving loop checks the integer UTC second after scheduling. On the
first pass in a new second it reads only running rows, live pool placements, and active batch
membership in one SQLite transaction. It computes the same allocations as the current snapshot:
local batch followers do not duplicate a shared claim, and overflow uses recorded execution
shape consumption. It writes allocations and capacities for every configured runtime,
including explicit zero for idle resources.

The owner writes through its existing anchor connection. SQLite's `data_version` is a
connection-local signal of **other connections'** commits. A write through the anchor leaves
its own value unchanged, while a second writer changes it; the native
`anchor_writes_do_not_invalidate_its_data_version` test verifies both cases with a real WAL
file and two connections. History therefore does not invalidate the scheduler's settled
admission result or force a scan of queued or terminal jobs.

The transaction also removes observations older than 900 seconds and retains only the latest
900 rows. Both limits matter: a restart can record again in the same second, so age alone is
not a row bound. Conversely, after a long idle shutdown even a single old row must expire.
For example, the retention test seeds 1024 recent rows to represent rapid restarts; the next
recording leaves 900. Advancing the controlled clock by 901 seconds leaves one fresh row.
These are exact tested outcomes, not estimates of performance.

The table is optional in protocol 5 and created only at serving-owner startup. Reading an
older spool returns `not-recorded`; a read never initializes or prunes history. Reading while
the broker is stopped does not start it. A restart records one current observation, never a
backfill for the shutdown interval. A backward UTC step removes future-dated observations
on the next successful recording so the graph cannot display them as future work.

## Retry, incident, and recovery

A failed recording rolls back its transaction. Its write attempt never waits for a busy
SQLite lock, so recording cannot spend the scheduler's configured lock-wait budget. The
recorder retries in the next second.
After three failed attempts it parks for 60 seconds, then makes one probe per 60 seconds
until a write succeeds. The failed timestamps have no fabricated zero observations. Admission,
job observation, and cleanup continue; a recorder error never terminates a worker or broker.

The owner writes a small incident to `allocation-history-incident.json` by atomic replacement
and also reports the error to standard error. Only this owner writes the sidecar. Readers
return it with history, and the TUI marks the recorder as retrying or parked. A successful
probe clears it. If the filesystem cannot even retain the incident, standard error remains
the report and missing observations remain gaps. A broker restart begins a fresh bounded
attempt sequence. There is no separate daemon or client-driven recovery loop.

## From a record to a graph column

A **capacity share** is allocated units divided by capacity, expressed as a percentage.
Four CPU units against eight capacity units are 50%; the same four against sixteen are 25%.
Each observation uses its own capacity, so changing capacity never rescales old observations.
Zero allocation against positive capacity is known zero; zero capacity has no defined
percentage and is missing.

The graph divides its five-minute window into equal **time sub-bins**, two horizontal 2×4
Unicode Braille sub-columns per terminal cell. Five cells provide ten 30-second sub-bins (and
each cell's own 60-second span is verified directly by `history_columns`). The left endpoint
is included; the right endpoint belongs to the next sub-bin, except that the newest observation
belongs to the final sub-bin. **Peak aggregation** keeps the largest observed share in each
sub-bin, preserving a short observed burst that an average could hide. A sub-bin with no
observations is missing. If a recorded sample omits the selected resource or runtime, that
sub-bin is unknown even if other samples contain it. Adjacent observed sub-bins connect as a
Braille curve (and on wide terminals whose sub-bins are narrower than the one-second recording
interval, consecutive one-second observations connect without aliasing gaps). Missing
observations break the curve as blank space: there is no `?` fill across empty intervals and no
interpolation or assumed hold between separated observations. A gap shorter than a sub-bin can
still share a known peak: the header says *observed peak*, not continuous coverage.

This sequence, rendered at time 300 seconds across five cells, is verified by
`test_capacity_shares_peak_bins_zero_missing_and_overflow`:

| Recording time (seconds) | Allocated / capacity | Share | Five-cell display |
| --- | --- | --- | --- |
| 0 | 0 / 8 | 0% | `⡀` on the `0% ┼` row |
| 60, 61 | 2 / 8, 4 / 8 | 25%, 50% | `⠁` on the `50% ┼` row |
| 120 | runtime absent | unknown | blank gap across all rows |
| 180 | 8 / 8 | 100% | `⠁` on the `100% ┼` row |
| 240, 300 | 10 / 8, 10 / 8 | 125%, 125% | `↑` on the `100% ┼` row |

Four vertical Braille rows (`100% ┼`, `│`, `50% ┼`, `0% ┼`) provide sixteen subpixel levels
above a `└─┴─` horizontal axis with non-colliding UTC time tick labels. Exact zero draws along
the bottom Braille dot row (`⣀` across paired sub-columns), positive values paint at least one
subpixel above zero, missing data leaves an empty gap, and values above 100% mark `↑` on the
top row. Color supplements these shapes (`#12437a` blue below 70%, yellow from 70%, red from
90%, and bold red for `↑` and recording incidents). The table retains current allocations and
capacity, and `Enter` opens exact unit counts.

## Worked boundaries and limits

| Scenario | Result and safeguard |
| --- | --- |
| Healthy idle broker, no clients | One observation per new second, including zero allocations. |
| Jobs start and end while the TUI is closed | The same broker loop records their allocations; later readers recover the stored observations. |
| Broker stops for a minute, then restarts | Prior records remain, the minute is unobserved, and one fresh record resumes history. |
| Three storage failures | Recording parks; jobs still run. A successful later probe clears the incident. |
| Pool disappears and returns | Its absent samples are unknown; later observations resume the named series. |
| Pool circuit breaker opens | Reported allocations remain known; unavailability does not imply idle. |
| Capacity doubles with the same claim | Historical 50% remains 50%; a new observation becomes 25%. |
| New or upgraded spool | No invented pre-install history. The first owner observation starts the record. |
| Resize, view switch, any number of readers | No observations or writes. Jobs view makes no history requests. |
| Budget row selected | The graph must not activate: daily budget counters are not allocations. |

A busy scheduler or slow storage can delay a recording; missed seconds are not filled later.
Correlated short bursts can all fall between samples. Variable job durations amplify that
limitation for short jobs. Peak aggregation exaggerates a burst's width by up to one time bin,
and vertical rounding sacrifices precision; the numeric table remains the current exact
reference. This is neither telemetry nor billing data.

Forward clock jumps expire history and backward jumps discard future-dated samples. Capacity
or pool-name reuse is interpreted as the same named series, with each observation's own
capacity. There is no cross-install identity model. Storage is bounded in **rows**, with each
row proportional to configured resources and pools; no additional byte quota is imposed here.
The same-UID spool trust model is unchanged. Slow history reads run separately from snapshot
refreshes, and failures do not become zero allocations or suppress the current table.

The persisted table replaces session-only observation: that simpler alternative would lose
all events with no TUI and could not recover a previous session. The write cost is one small
transaction per second regardless of the number of readers. It is not an event log and cannot
promise that every job transition was recorded.

## Verification

Run the native recorder scenarios and the numeric rendering examples in the repository's
test environment:

```bash
agc run --label "Broker allocation history" -- cargo test --locked -p agcoord-broker allocation_history -- --test-threads=1
agc run --label "History rendering" -- python -m pytest -q tests/test_tui_history.py tests/test_tui.py -k 'history or capacity'
```

The native tests use a debug-only controlled recorder clock. They start real test-owned
brokers, inspect recorded state without causing samples, restart owners, and stop all work.
The real TUI test closes the app before advancing the clock, then reads the new observation
with the broker stopped through both the Python API and `agc allocation-history --json`.
