# Cloud log subscriptions

Google Cloud overflow aims to reduce Cloud Logging read requests per minute while serving
live viewers. A watched log waits for the next state poll, normally up to five seconds.
An unwatched log can wait five minutes for a copy. State checks still run at every poll.

The read estimates below assume that each copy fits in one Logging request, polls are five
seconds apart, and the same jobs and readers stay active for the whole interval. Preparation
evidence and the final drain have their own reads.

## How an executor decides to copy

A **lease** is a file in the `log-readers` folder of the coordinator's state directory. Its
modification time records the last renewal. If a reader renews at second 15, the lease is fresh
through second 29 and expires at second 30. Every reader has a lease of its own and removes it
when it closes, so a view that closes changes nothing for the other readers of the same log.

At each state poll, the executor tries a copy if a lease is fresh, if the last copy finished
at least 300 seconds ago, or if the last copy left output behind because it reached its limit of
requests. The executor measures the interval with a **monotonic clock**, which measures elapsed
time. A copy at second 25 makes the next unattended copy due at second
325 even if the wall clock, which supplies the lease timestamp, changes. If a
five-minute copy fails, it remains due at the next poll. If the copy for a reader fails and the
reader then closes, the next copy is due on the five-minute schedule. A plain `agc log` uses the last successful copy time for its
freshness hint.

| Elapsed time | Example | Result |
| --- | --- | --- |
| 5 seconds | The default first poll. Nobody has opened the log. | Check job state. Skip the log read. |
| 10 seconds | A reader opened the log at second 6. | Copy the output at this poll. |
| 25 seconds | The last renewal was at second 15. | Copy the output. The lease is 10 seconds old. |
| 30 seconds | The lease is 15 seconds old. The last copy was at second 25. | Check job state. Skip the log read. |
| 325 seconds | The last copy was 300 seconds ago. | Try a copy even without a reader. |
| Job ends | The local log may still contain only part of the output. | Start the final drain regardless of the lease. |

## Estimate the read rate

One watched job can copy 60 ÷ 5 = 12 times a minute. One unwatched job can copy 60 ÷ 300 = 0.2
times a minute on average. For 24 unwatched jobs, that gives 24 × 0.2 = 4.8 reads a minute.
With one log open, 12 + 23 × 0.2 = 16.6. If every job is watched, 24 × 12 = 288, the same
estimate as copying at every poll before subscriptions.

Over 20 minutes an unwatched job can copy at minutes 5, 10, 15, and 20, plus its final drain
when it ends. With a successful copy every five minutes and ongoing output, the local log
stays younger than the ten-minute silence mark.

## Limits

- The next poll can be late if a provider call is slow. If the copy interval falls between
  polls, the executor waits for the first poll after it is due.
- While the job runs, one copy makes at most four requests. A request returns at most 500
  entries, unless more than that share one timestamp. If more output is waiting, the copy goes on
  at the next polls: 2,600 new lines at second 300 take four requests then and two at second 305.
  Unwatched jobs started together can poll
  together. The average read rate can hide these bursts, including at job start and end.
  There is no project-wide cap in the executor.
- Cloud Logging can index lines late or refuse reads. After reads recover, a watched job
  catches up at a poll and an unwatched job catches up when its next copy is due. The
  [final drain](coordinator.md#gcp-batch-executor) has its own time budget. It reports a read
  that failed, output of which no line arrived, and a missing sequence number. It cannot tell
  that the last lines are missing.
- A missing or unreadable lease file, an older client, or a non-terminal stream leaves the
  unattended schedule in effect. A closed or crashed reader stops renewing. A system clock
  adjustment can make the lease look old or future-dated until the reader renews it.
- If the executor stops before the job ends, unwatched output since the last copy can be
  missing locally. With successful copies at five-minute intervals, that gap is up to five
  minutes, and longer for a busy log that is still catching up. The lines remain in Cloud
  Logging.
- An executor that is killed outright leaves its small files in the state directory's `logs`
  folder. A reader that is killed leaves its lease, which expires. The executor of a cloud job
  removes such leases when it ends.

The controlled-clock test `test_running_log_reads_follow_the_lease_and_keep_unwatched_output_fresh`
in `tests/test_overflow_gcp_late_output.py` checks these example poll times for both executors.
