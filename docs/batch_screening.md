# Screening batch additions

Before an `agc land` leader claims other queued requests into its
[batch](adaptive_land_batching.md), it can run a fast check of the repository's own on each
tentative merge and leave out an addition that the check refuses. The
[coordinator guide](coordinator.md#fast-check-before-a-claim) is the contract: the file, the
variables, the exit statuses and the recorded reasons.

This report explains what the mechanism optimizes, when it pays, why it trusts only the target
branch, and where it falls short. It describes `ScreeningRound` in
`src/agcoord/batch_screen.py` and the selection loop in `src/agcoord/land.py`.

## 1. Objective, tradeoffs and assumptions

### Objective function

The mechanism minimizes the **expected gate runs per settled request**. A request is *settled*
once it has landed or its own gate has rejected it. In the example of
[section 4.1](#41-skip-one-request-and-fill-its-place), five requests wait and two of them
cannot go together. Settling all five takes `5` gate runs without the check, `1.0` per request,
and `2` with it, `0.4` per request.

### What it trades away

- **Lane time.** The checks run while the leader holds its repository's lane, so every other
  gate of that repository waits for them. Five checks of 2 s cost 10 s. A round may last
  `300` s, and a last look at the branches another `30` s.
- **The refused request's turn.** It is left for a later land. If the check was wrong about it,
  it lost its place in this batch for nothing.
- **The fullest batch.** Requests are taken in queue order, not in the order that packs best.
  [Section 6](#6-limits-and-safeguards) has an example.

### Assumptions

[Section 6](#6-limits-and-safeguards) says what happens when each one fails.

1. **A refusal predicts the gate.** The gate would also fail a tree that the check refuses.
2. **A check is cheap.** It takes much less time than a gate.
3. **A verdict is repeatable.** The same two trees always get the same exit status.
4. **More changes never repair a combination.** What was refused on top of A and B would also be
   refused on top of A, B and D.
5. **The target branch passes its own check.**

## 2. How a round decides

### 2.1 Terms

| Term | Meaning | In the example |
| --- | --- | --- |
| Leader | The land that is running and may take others along | A |
| Candidate | A queued request that passed the [cheap checks](coordinator.md#batching-and-bisecting-queued-lands): readiness, live head, clean merge | B, C, D and E |
| Claim | The one broker transaction that makes candidates members of the leader's batch. Before it, nobody else is involved | A, B, D and E |
| Capacity `B` | The most requests this batch may hold, always a power of two. The [estimator](adaptive_land_batching.md#3-recency-weighted-pure-laplace-failure-rate-estimator) sets it from past gates | `4` |
| Accepted tip | The merge commit of the target and everybody accepted so far. It exists only in Git's object store; no branch or worktree moves | A+B when C is tried |
| Refusal | Exit status `1`: the check ran and says no | C on A+B |
| No verdict | Any other failure: another status, a signal, a timeout, a missing program | none |
| Fail closed | Without a verdict, act as if the answer were no | nobody more is added |

### 2.2 The steps

1. Read the declaration from the target commit. If there is none, the mechanism is off.
2. Once a candidate exists, check the leader's own merge. If it is refused or gets no verdict,
   claim nobody.
3. Merge the next candidate onto the accepted tip and check the result.
   - Accepted: the candidate joins, and its merge becomes the accepted tip.
   - Refused: the candidate stays in the queue, and the tip stays where it was.
   - No verdict: the candidate stays in the queue, and nobody more is added.
4. Repeat until the batch is full or the [stop rule](#23-the-stop-rule) applies.
5. Ask the remote whether the target and every accepted branch still point where they did. Keep
   only those ahead of the first branch that moved.
6. Claim the largest power of two of what is left, in order.

Three of these rules carry the design:

- **The tip advances only on success.** If C stayed in the tip after its refusal, D and E would
  be refused because of C. One bad request would leave a claim of `2` where `4` fit.
- **The leader comes first.** A leader that breaks the rule by itself makes every combination
  fail. Without its own check, all seven candidates of a batch of eight would be refused one by
  one for the leader's fault: `7` checks and seven misleading reasons, against `1`.
- **Rounding down keeps a checked combination.** Each accepted tip was checked when it was made,
  so the first two, or the first four, of the accepted requests are a combination that passed.

### 2.3 The stop rule

Batches are powers of two, so one more accepted request often changes nothing. Let `t` be the
size of the batch so far with the leader, `w` the number of candidates not yet looked at, and
`pow2(x)` the largest power of two that is at most `x`. Checking goes on only while

```text
pow2(min(t + w, B)) > t
```

| Batch so far `t` | Not yet looked at `w` | Capacity `B` | Check the next one? | Reason |
| --- | --- | --- | --- | --- |
| `1` | `1` | `4` | yes | Two requests can go together |
| `2` | `1` | `4` | no | Three would be rounded down to two |
| `2` | `2` | `4` | yes | Four can still be reached |
| `3` | `1` | `4` | yes | This one would make it four |
| `4` | `3` | `8` | no | Seven would be rounded down to four |
| `4` | `4` | `8` | yes | Eight can still be reached |

The candidates left over are recorded as `batch size reached`, exactly as they are when no
check exists.

## 3. When the check pays

### 3.1 The smallest case

Take a capacity of two. A leads, B and C wait, and C goes with anybody. With probability `P`, B
cannot go beside A. One gate takes `T` seconds and one check takes `c` seconds.

| What happens | Probability | Gates without the check | Gates with the check | Checks |
| --- | --- | --- | --- | --- |
| B fits | `1 - P` | `2`: A+B, then C | `2`: A+B, then C | `2`: A, B |
| B does not fit | `P` | `3`: A+B fails, A passes, then C | `2`: A+C, then B fails | `3`: A, B, C |

B needs no gate of its own in the `3`. Once A has landed, B on top of it is the very tree that
already failed, so [deduction](adaptive_land_batching.md#21-the-smallest-case-two-pull-requests-b--2)
rejects it. This also shows where the saving comes from. With only A and B waiting, both columns
would read `2`: the check saves a gate only because C takes the free place.

The check pays when the gate time it saves on average exceeds the time it takes on average:

```text
P * T > (1 - P) * 2 * c + P * 3 * c      which is      P > 2 * c / (T - c)
```

With a ten-minute gate (`T = 600`) and a check of `c = 2` s, that is `P > 0.67%`: about one
round in 150. With `c = 20` s it is `6.90%`, about one round in 14.

### 3.2 Any capacity

A round without a refusal runs `B` checks: the leader and `B - 1` additions. A refused request
that is replaced costs one more. Let `X` be the number of gate runs that the check saves in a
round with a bad combination. Then the check pays when

```text
P > B * c / (X * T - c)
```

- **`P`** is the share of rounds that hold one bad combination. A repository where that happens
  in one batch out of 50 has `P = 2%`.
- **`X`** counts the gates of everybody who was waiting, without the check less with it. It is
  `3 - 2 = 1` in the smallest case and `5 - 2 = 3` in the example below. It grows with the batch,
  because bisection needs more gates to find one bad member among many.
- **`B`** must be there because every member is checked, not every batch. Without it, four slots
  with `c = 20` and `T = 600` would seem to break even at `1.12%`. The right value is `4.49%`.
- **`- c`** is the extra check that a refusal costs. It hardly matters while `c` is much less
  than `T`.

For four slots and `X = 3`, checking pays above these shares:

| One check `c` | Gate of 2 min | Gate of 10 min | Gate of 30 min |
| --- | --- | --- | --- |
| `1` s | `1.11%` | `0.22%` | `0.07%` |
| `5` s | `5.63%` | `1.11%` | `0.37%` |
| `20` s | `23.53%` | `4.49%` | `1.49%` |
| `60` s | `80.00%` | `13.79%` | `4.49%` |

The last row is the warning in this table: a one-minute check in front of a two-minute gate only
pays if four batches out of five are bad.

### 3.3 What one check costs

`c` is more than the command. Each check gets two fresh checkouts, one of the target and one of
the candidate, and they are deleted afterwards. That is how one check cannot leave anything for
the next.

For a tree of 20,000 files and 159 MiB, one checkout took 2.25 to 4.7 s on disk and removing it
0.5 to 1.0 s. One check needs both twice, so it took 5.5 to 11.4 s besides its command. In
memory-backed scratch the same steps took about 0.9 s and 0.14 s, about 2 s for one check. These
are single measurements on one busy development machine, and the tests in
[section 7](#7-recompute-the-numbers) do not repeat them. Measure your own tree before you
choose a check.

The whole round must fit into `300` s. That limits how large a batch it can fill:

| Time per check | Checks in one round | Largest batch without a refusal |
| --- | --- | --- |
| `2` s | `150` | `128` |
| `10` s | `30` | `16` |
| `20` s | `15` | `8` |
| `60` s | `5` | `4` |

## 4. Worked scenarios

### 4.1 Skip one request and fill its place

Capacity is four and A to E wait in this order. B and C each add a migration numbered `0001`.
Neither is wrong alone. The gate refuses a tree that holds both, and so does the check.

| Check | Tree | Verdict | Accepted tip afterwards |
| --- | --- | --- | --- |
| `1` | A | accepted | A |
| `2` | A+B | accepted | A+B |
| `3` | A+B+C | refused | A+B |
| `4` | A+B+D | accepted | A+B+D |
| `5` | A+B+D+E | accepted | A+B+D+E |

The leader claims B, D and E. C stays queued with the reason `fast check refused this
combination`, and leads the next land. These are the gates that ran, with the check and
without it:

| Gate | With the check | Without the check |
| --- | --- | --- |
| `1` | A+B+D+E passes | A+B+C+D fails |
| `2` | C fails | A+B passes |
| `3` | — | C fails |
| `4` | — | D passes |
| `5` | — | E passes |

C is rejected both times, and both times by the full gate on a tree that also holds B. The check
decided only who gates together.

It did not make the queue look healthier either. The
[estimator](adaptive_land_batching.md#42-early-failures-and-when-batching-must-not-activate)
that sets `B` counts gates, and a refusal is not a gate. Without the check, two passes follow C's
failure, as in the row `FPP`, and the next batch may hold two. With it, C's failure is the newest
gate, as in the row `PF`, and the next lands go alone until two have passed.

### 4.2 When it must not act

| Situation | Why checking would be wrong | What happens |
| --- | --- | --- |
| The target branch has no declaration | The repository did not ask for it | One `git ls-tree`, then batching as before |
| Only the leader's own branch has one | A request would choose what judges it | Off until that request has landed |
| Nobody else is waiting, or `B` is `1` | There is no combination to protect | No check; the gate alone decides |
| The stop rule applies | The result could not change the claim | No check; `batch size reached` |
| The gate failed and the batch is being bisected | The full gate is already looking for the bad member | No check; every slice gets the [host preflight](coordinator.md#host-side-land-preflight-hook) and the gate |

### 4.3 Start, trouble and recovery

| Situation | What the round does | How it ends |
| --- | --- | --- |
| **Cold start.** The repository has no gate history | `B` is `1`, so nothing is checked | One passed land allows batches of two, and checking starts |
| **Sudden onset.** The target branch itself starts to break the rule | The first leader is refused, and so is every later one: `1` check per land, and no batches | With the first land that repairs the target. No state has to decay |
| **A broken check.** It crashes or hangs | No verdict, so nobody more is added. A hanging check costs `max_runtime`, by default `60` s, once per land | With the land that repairs or removes it. Every land in between goes alone and still gets its gate |
| **Steady noise.** The check refuses good trees at random | A smaller claim in some rounds, as below | Nothing carries over from one round to the next, so it cannot build up or oscillate |
| **Several refusals of one request** | A refused request keeps its place in the queue | After at most one refusal for each land that starts ahead of it, it leads. Then its own gate decides |

For steady noise, let every check of a good tree be refused with probability `f`, independently
of the others. The expected claim at a capacity of four is:

| False refusals `f` | Claim with 3 candidates | Claim with 6 candidates |
| --- | --- | --- |
| `0%` | `4.00` | `4.00` |
| `1%` | `3.91` | `3.97` |
| `5%` | `3.58` | `3.85` |
| `20%` | `2.61` | `3.37` |
| `50%` | `1.56` | `2.15` |

A longer queue helps because later candidates fill the gaps. It cannot help when the leader
itself is refused, which is why the last column stays below four.

## 5. Why only the target branch is trusted

The check runs in the leader's worker, with the rights of the person who submitted the leader.
The tree it judges comes from other people's branches. If anything in that tree could decide
what runs, a queued request could use the leader's rights for itself. This is the **confused
deputy** problem: a program with rights is talked into using them for somebody without them.

The mechanism therefore splits the two. Everything that runs comes from one commit of the target
branch, which has already been gated and merged. The candidate is only ever data beside it.

| What a queued request might change | Why that has no effect |
| --- | --- |
| The declaration, the script, or a module that the script imports | All of them come from the target commit, whose checkout is also the working directory |
| A `git`, `python3` or `json.py` of its own in the tree | The command does not start in the candidate, and empty and relative `PATH` entries are removed, so a search never leads there |
| `.gitattributes` with filters or drivers, or a hooks directory | Such names do nothing without a configuration that gives them a command. Both checkouts have a private one that reads no user or system settings, and files are written with their exact stored bytes |
| A symbolic link to a file outside the tree | It is written as a small text file that holds the link's target. Links that stay inside the tree keep working |
| Its own submission's environment | It never reaches the leader's worker |

The leader's environment is trusted no further than needed. A variable such as `GIT_DIR` could
make the worker read the declaration from another repository, so AGCoord keeps only those Git
variables that help it reach the remote. The check itself gets only
[a short list of variables](coordinator.md#what-the-command-receives), so no token from the
submitter's shell.

What remains is the script. It must read the candidate and never run or import anything from it.

## 6. Limits and safeguards

| What can go wrong | Consequence | What bounds it |
| --- | --- | --- |
| **The check is stricter than the gate** (assumption 1) | A good request loses its place, and `X` is `0`: the round costs time and saves none | It keeps its place in the queue and later leads. A refusal never ends a land |
| **The check misses a bad combination** (assumption 1) | The batch gate fails and is bisected, as without the check | The host preflight and the full gate still judge the real tree |
| **The check is slow** (assumption 2) | The lane waits | `max_runtime` per check, `60` s by default and `300` s at most; `300` s for the round, counted from before the declaration is read |
| **The check is noisy** (assumption 3) | Smaller batches, as in [section 4.3](#43-start-trouble-and-recovery) | Nothing else. AGCoord does not measure or report noise |
| **A later change would repair the combination** (assumption 4): C exceeds a limit that D raises | C is not tried again in this round | C leads later, on a target that then holds D |
| **The target breaks its own rule** (assumption 5) | Every land goes alone until it is repaired | Nothing automatic. Write the check to compare the candidate with the target, so that it judges only what the lands add |
| **Queue order packs badly.** At most 10 may be added; A adds 1, B adds 9, and C, D and E add 3 each | A+B is `10`, so C, D and E are refused: a claim of `2`, although A+C+D+E is also `10` and would fill four places | Nothing. Order is kept on purpose, so that a large request is not passed over again and again |
| **A request leaves the queue between its check and the claim** | The broker claims the others, a combination that was not itself checked | The host preflight and the full gate |
| **A branch moves after the last look** | The claim holds an old head | The batch fetches every head again before each gate, and publication refuses a head that has changed |
| **The check leaves processes behind** | They would keep running beside the gate | The worker adopts and kills all that it can find. If one survives for `5` s, the land ends with `merge-error` before its gate. A program that changes its user, or work handed to a daemon such as a container service, is out of reach |
| **The script runs candidate code after all** | A queued request acts with the leader's rights. This is no sandbox: the leader's home directory is readable | Only the review of the script. Python started with `-I` at least imports nothing from the directories it works in |

## 7. Recompute the numbers

One command checks every number and table above, except the measurements in
[section 3.3](#33-what-one-check-costs):

```bash
agc run --label "batch screening report" -- \
  python -m pytest -q tests/test_batch_screening_report.py tests/test_batch_screen_check.py
```

`tests/test_batch_screening_report.py` recomputes the tables of sections 2.3, 3 and 4.3 from the
functions and limits in the code. The gate runs of sections 3.1 and 4.1 are counted by
`test_a_bad_combination_costs_fewer_gates_when_a_check_finds_it`, which queues the same requests
with and without a declaration and lets a real broker land them.
