# Adaptive land batching

When multiple `agc land` requests wait on the same repository and target branch, AGCoord can merge a power-of-two batch `B = 2^k` into a single gate tree, run the repository's full test suite once, and publish every member atomically—falling back to binary bisection when the combined gate fails. Operational rules, pre-claim screening, environment matching, and causal failure-attribution receipts are specified in [Batching and bisecting queued lands](coordinator.md#batching-and-bisecting-queued-lands). A repository can also keep known bad combinations out of a batch with a fast check; [Screening batch additions](batch_screening.md) covers that mechanism.

This technical report derives the mathematics and systems design behind the native broker's batch-sizing functions (`adaptive_batch_size_for_failure_rate`, `land_batch_failure_estimate`, and `compute_adaptive_land_batch_size` in `native/agcoord-broker/src/store.rs`): what quantity they optimize, why the golden ratio `phi` governs every doubling step, how the recency-weighted pure-Laplace estimator avoids both cold-start shortcuts and outage lock-in, and where real workloads depart from the model.

## 1. Objective function, tradeoffs, and assumptions

### Objective function

Adaptive land batching minimizes the **expected number of gate runs per landed pull request** (unit: `gate runs / PR`).

Here **expected** means the probability-weighted average over many repeated batches: if a 2-PR batch finishes in `1` gate run `81%` of the time, `2` runs `9%` of the time, and `3` runs `10%` of the time, its expected cost is `0.81 * 1 + 0.09 * 2 + 0.10 * 3 = 1.29` gate runs for two PRs, or `0.645` gate runs per PR (`1 / 0.645 = 1.55x` throughput compared with `1.000` run per PR one at a time).

In a repository lane, `land` is a serializing barrier: only one land or land batch gates and publishes at a time. When full-suite execution time `T` (typically minutes to hours) dominates local Git tree assembly (`git merge-tree` and `git merge --no-ff`, milliseconds) and atomic forge ref publication (seconds), expected wall-clock time to drain `N` queued pull requests is proportional to `N * (expected gate runs / PR) * T`. Minimizing expected gate runs per PR therefore directly minimizes **total queue drain time** and aggregate compute spent on gating.

### Tradeoffs

1. **Total queue drain time vs. time-to-first-merge (head-of-line tail latency):**
   When every member of a batch of size `B` is clean, batching improves both throughput and individual wait time: all `B` PRs publish together at `1 * T` instead of finishing sequentially at `1 * T, 2 * T, ..., B * T`. When **one bad PR** sits inside a batch of `B`, healthy peers merged alongside it wait through bisection before publishing. In a batch of `B = 8` where PR `#7` is broken and the other seven PRs are clean:
   - The combined `8`-PR gate fails at `1 * T`.
   - The left half (`#1..#4`) passes and publishes atomically at `2 * T` (PR `#1` waited `2 * T` instead of `1 * T` under solo gating, while `#3` and `#4` publish *sooner* than solo `3 * T` and `4 * T`).
   - The right half (`#5..#8`) is deduced to contain a failure without re-running all four together (`deduced-bisected`), so `#5..#6` runs immediately and publishes at `3 * T`.
   - The remaining pair (`#7..#8`) is likewise deduced to contain a failure without a 2-PR gate: `#7` runs solo and fails at `4 * T`, and `#8` runs solo and publishes at `5 * T` (`5` gates total for `8` PRs instead of `8` solo gates; if `#8` had been the sole bad PR instead, `#7` passing at `4 * T` would deductively reject `#8` in `4` gates total). Conversely, if PR `#1` was the broken PR, `#5..#8` wait while the left half bisects (`#1..#4`, `#1..#2`, `#1`, `#2`, `#3..#4` across `6 * T`) before passing together at `7 * T`. Batching optimizes aggregate queue drain rate, trading away single-PR latency isolation on failed batches.
2. **Throughput upside vs. over-batching waste (cost asymmetry):**
   At a `1%` per-PR failure rate, batching at `B = 64` reduces gate runs per PR from `1.0000` to `0.0990` (a **`10.10x`** speedup). Conversely, if a broken dependency pushes the failure rate to `50%` and the coordinator continued batching at `B = 8..64`, bisection overhead would spend `1.4136` to `1.5227` gate runs per PR—**`+41.4%` to `+52.3%` pure waste** compared with `B = 1` (`1.0000` run/PR), rising to `2 - 1 / B` (`1.8750` runs/PR, `+87.5%` waste at `B = 8`; `1.9844` runs/PR, `+98.4%` waste at `B = 64`) when `100%` of PRs fail. Because over-batching into an outage expands load right when the queue is unhealthy, the failure-rate estimator is deliberately asymmetric: **one** fresh gate failure collapses `B` to `1` immediately, whereas growing `B` back requires consecutive passes.

### Simplifying assumptions

The mathematical derivation rests on six simplifying assumptions. Section 5 examines how real repositories violate each one and which safeguards bound the resulting blast radius:

1. **Constant gate cost per slice (`T`):** every gate execution costs roughly the same runtime `T` regardless of how many PRs are merged into the slice (`1` vs. `B`) and regardless of whether the gate passes or fails, while Git merge and publication overhead are negligible (`<< T`).
2. **Independent identically distributed (i.i.d.) failures (`p`):** each screened PR independently fails the gate with probability `p` (`0 <= p <= 1`) and passes with probability `q = 1 - p`.
3. **Deterministic, monotone disjunctive attribution:** a merged slice fails if and only if at least one member fails individually (no transient test flakes and no semantic conflict where two PRs each pass alone on the same base but break together).
4. **Power-of-two batch sizes (`B = 2^k`):** batch claims and bisection splits use powers of two (`1, 2, 4, 8, ...`), dividing evenly down to singletons.
5. **Compatible queued demand (`Q >= B`):** at least `B` merge-clean, environment-compatible `land` requests are already queued when the leader starts (the broker never adds a hold delay to wait for future submissions).
6. **Configured host ceiling (`land_max_batch_size`):** `config.json` bounds the maximum batch size (`8` by default, clamped to the largest power of two `<= land_max_batch_size`; `1` disables batching; `null` removes the host ceiling so clean streaks grow `B` up to `2^23 = 8,388,608` within the `1 << 24` outcome scan limit).

## 2. Deductive binary splitting and the golden-ratio doubling curve

### 2.1 The smallest case: two pull requests (`B = 2`)

Write `p` for the probability that an individual PR fails its gate and `q = 1 - p` for the probability that it passes (`0 <= p <= 1`). Testing two queued PRs (`A` and `B`) one at a time always costs exactly **`2`** gate runs (`1.000` run/PR).

Suppose instead the leader merges `A` and `B` onto `main` (`M`) and runs one combined gate on `M + A + B`:

- If `M + A + B` passes, both PRs publish atomically in **`1`** run.
- If `M + A + B` fails, at least one of `A` or `B` is bad. The leader splits the pair and tests the left half (`M + A`) alone first:
  - If `M + A` passes, `A` publishes immediately, advancing `main` to `M' = M + A`. When `B` is re-merged onto `M'`, its root Git tree SHA is identical to the `M + A + B` tree that already failed. Under Assumption 3, `B` **must** be bad: there is no need to run `B`'s gate. Rejecting `B` by logical elimination without re-running its gate is **deductive binary splitting** (halving a failed group and inferring the second half's failure whenever the first half passes; on an `8`-PR batch with exactly `1` bad PR in the last slot, deductive splitting takes `1` root run plus `3` left-half runs = `4` runs total, i.e. `3` bisection runs after the initial failure, versus `1 + 6 = 7` runs if both halves were executed at every split).
  - If `M + A` fails, `A` is rejected, leaving `main` at `M`. Because `A` alone already explains why `M + A + B` failed, `B` is completely unconstrained—it passes with probability `q` and fails with probability `p`—so `B` must now run its own solo gate on `M`.

Enumerating all outcomes for `(A, B)`:

- **Both pass** (`A` good, `B` good), probability `q * q = q^2`: **`1`** gate run (`M + A + B` passes).
- **`A` passes, `B` fails**, probability `q * p`: **`2`** gate runs (`M + A + B` fails; `M + A` passes and publishes; `B` is deduced `gate-failed` with `0` extra runs).
- **`A` fails** (`A` bad and `B` good, probability `p * q`, plus both bad, probability `p^2`; combined probability `p * (q + p) = p`): **`3`** gate runs (`M + A + B` fails; `M + A` fails; `M + B` runs solo).

Check that the outcome probabilities sum to `1`:

```text
q^2 + q * p + p = q * (q + p) + p = q * 1 + p = 1
```

Multiply each outcome's gate count by its probability to obtain the expected runs `E_2(p)` for a 2-PR batch:

```text
E_2(p) = 1 * q^2 + 2 * q * p + 3 * p
       = q^2 + 2 * q * (1 - q) + 3 * (1 - q)
       = q^2 + 2 * q - 2 * q^2 + 3 - 3 * q
       = 3 - q - q^2
```

Batching two PRs beats one-at-a-time gating (`2` runs) if and only if `E_2(p) < 2`:

```text
3 - q - q^2 < 2   <=>   q^2 + q - 1 > 0
```

The quadratic `q^2 + q - 1 = 0` has one positive root:

```text
q > (-1 + sqrt(5)) / 2 = 1 / phi ≈ 0.618034
```

where `phi = (1 + sqrt(5)) / 2 ≈ 1.618034` is the **golden ratio** (defined by `phi^2 = phi + 1`). Writing `p = 1 - q` gives the **golden-ratio threshold**:

```text
p < 1 - 1 / phi = (3 - sqrt(5)) / 2 ≈ 0.381966   (38.20%)
```

**Why the golden ratio `phi` appears physically:** testing `(A, B)` together spends **`+1`** combined gate up front in exchange for two potential savings against the `2` solo gates:

- You skip `A`'s solo gate only when the combined batch passes (probability **`q^2`**).
- You skip `B`'s solo gate whenever `A` is clean—either because both passed at the root (`q^2`) or because the root failed and `A` passed solo so `B` is deduced bad (`q * p`), which sums to `q^2 + q * p =` **`q`**.

Break-even occurs when expected gates saved equal the `1` combined gate spent: `q^2 + q = 1`. Dividing `phi^2 = phi + 1` by `phi^2` gives `1 = 1 / phi + (1 / phi)^2`, so `q = 1 / phi` is the exact pass rate where those two savings pay for the combined root gate.

**What breaks without deductive inference (`--no-deductive-bisect`):** if an operator disables deduction so every rejected PR must fail its own solo gate, `A` passing after a root failure still runs `B` solo (`3` runs whenever `M + A + B` fails, probability `1 - q^2`). Expected cost rises to `E_2,run-both(p) = 1 * q^2 + 3 * (1 - q^2) = 3 - 2 * q^2`, which beats `2` runs only when `2 * q^2 > 1`, or `p < 1 - 1 / sqrt(2) ≈ 0.292893` (`29.29%`). At `p = 30%`, deductive batching saves runs (`1.8100 < 2`), whereas running both halves loses runs (`2.0200 > 2`):

| Per-PR failure rate `p` | `E_2(p)` with deduction | Runs / PR (deduction) | `E_2(p)` running both | Runs / PR (run both) | One at a time (`B = 1`) | Batch `B = 2` (with deduction)? |
| --- | --- | --- | --- | --- | --- | --- |
| `0.00%` | `1.0000` | `0.5000` | `1.0000` | `0.5000` | `1.0000` | yes |
| `5.00%` | `1.1475` | `0.5737` | `1.1950` | `0.5975` | `1.0000` | yes |
| `10.00%` | `1.2900` | `0.6450` | `1.3800` | `0.6900` | `1.0000` | yes |
| `20.00%` | `1.5600` | `0.7800` | `1.7200` | `0.8600` | `1.0000` | yes |
| `29.29%` | `1.7929` | `0.8965` | `2.0000` | `1.0000` | `1.0000` | yes (run-both break-even) |
| `30.00%` | `1.8100` | `0.9050` | `2.0200` | `1.0100` | `1.0000` | yes (run-both loses) |
| `38.20%` | `2.0001` | `1.0000` | `2.2362` | `1.1181` | `1.0000` | no (deductive break-even `38.1966%`) |
| `50.00%` | `2.2500` | `1.1250` | `2.5000` | `1.2500` | `1.0000` | no |
| `100.00%` | `3.0000` | `1.5000` | `3.0000` | `1.5000` | `1.0000` | no |

### 2.2 Generalizing to `B = 2^k`: Sobel-Groll, Hwang, and Ungar

Now compare running **one combined batch of size `B = 2^k`** against running **two separate batches of size `B / 2 = 2^(k - 1)`** (`Left` and `Right`).

Treat each half-batch of `B / 2` PRs as a single composite block. Because individual PR failures are independent (Assumption 2), a half-batch is completely clean if and only if all `B / 2` of its PRs pass:

```text
Q = q^(B / 2) = (1 - p)^(B / 2)
```

Notice what happens *inside* `Left` and *inside* `Right` below their half-batch root gates:

- Whenever `Left` contains at least one failure (probability `1 - Q`), the exact same sub-slices inside `Left` fail and bisect whether `Left` was started standalone or entered after `B` failed.
- Whenever `Right` contains at least one failure (probability `1 - Q`), the exact same sub-slices inside `Right` fail and bisect whether `Right` was started standalone, tested fresh after `Left` failed, or entered via `deduced-bisected` after `B` failed and `Left` passed (`land.py` splits a `known_bad` multi-PR `Right` slice into `B / 4 + B / 4` without running `Right`'s combined `B / 2` gate).

All internal bisection below size `B / 2` therefore cancels identically! The **only** difference in expected gate runs between one batch of size `B` (`E_B(p)`) and two separate batches of size `B / 2` (`2 * E_{B/2}(p)`) occurs at the top three nodes (`B`, `Left`, and `Right`):

1. **`+1` gate** spent to run the combined `B`-PR root gate.
2. **`-Q^2` gates** saved by skipping `Left`'s `B / 2`-PR gate when both `Left` and `Right` are clean (`Q * Q = Q^2`).
3. **`-Q` gates** saved by skipping `Right`'s `B / 2`-PR gate whenever `Left` is clean—either because the whole `B`-batch passed (`Q^2`) or because `B` failed and `Left` passed, making `Right` deductively known to contain a failure so `Right` skips its `B / 2` gate and splits straight into `B / 4 + B / 4` (`Q * (1 - Q)`, and `Q^2 + Q * (1 - Q) = Q`).

Adding those three terms gives the exact recurrence for every power of two `B = 2^k` (`k >= 1`, with `E_1(p) = 1`):

```text
E_B(p) = 2 * E_{B/2}(p) + (1 - Q - Q^2),   where Q = (1 - p)^(B / 2)
```

Unrolling the recurrence from `E_1(p) = 1` gives an exact closed-form sum for expected gate runs per PR at any `B = 2^k`:

```text
E_B(p) / B = 1 + sum_{j = 1..k} (1 - Q_j - Q_j^2) / 2^j,   where Q_j = (1 - p)^(2^(j - 1))
```

Doubling from `B / 2` to `B` reduces expected gate runs per PR (`E_B(p) / B < E_{B/2}(p) / (B / 2)`) if and only if `1 - Q - Q^2 < 0`, which is the **exact same quadratic** `Q^2 + Q - 1 > 0` as the 2-PR case:

```text
(1 - p)^(B / 2) > 1 / phi   <=>   p < 1 - phi^(-2 / B)
                            <=>   (B / 2) * (-ln(1 - p)) < ln(phi)
```

**Monotonicity across doubling steps and global optimality over `2^k`:** **monotonicity** means that moving an input in one direction never reverses the direction of the effect (for instance, `E_2(p) / 2` rises strictly from `0.6450` at `p = 0.10` to `0.9050` at `p = 0.30`). Here, for any fixed `p` in `(0, 1)`, as the doubling level `j` increases (`B = 2, 4, 8, ...`), the half-batch pass probability `Q_j = (1 - p)^(2^(j - 1))` strictly decreases toward `0`, so the marginal step delta `1 - Q_j - Q_j^2` strictly increases from negative (saving runs) to positive (wasting runs), crossing `0` at most once. Consequently:

- Every doubling step with `(1 - p)^(B / 2) > 1 / phi` strictly lowers `E_B(p) / B`.
- The first doubling step with `(1 - p)^(B / 2) <= 1 / phi`—and every larger power of two beyond it—strictly raises `E_B(p) / B`.

Thus the greedy loop in `adaptive_batch_size_for_failure_rate`—starting at `batch = 1` and shifting `batch <<= 1` while `(batch as f64) * (-ln(1 - p_hat)) < ln(phi)` (note that `batch` before the shift equals `B / 2`)—finds the unique global optimum over all powers of two. In IEEE-754 double precision, the broker evaluates `-ln(1 - p_hat)` via `-(-p_hat).ln_1p()` so tiny estimates (such as `p_hat = 10^-6`) do not suffer catastrophic cancellation in `1.0 - p_hat`, and caps `batch` at `MAX_SAFE_LAND_BATCH_POWER_OF_TWO = 2^62` (`4,611,686,018,427,387,904`) so the result always fits in a positive signed 64-bit SQLite `INTEGER`.

This doubling rule connects three foundational results in combinatorial and binomial **group testing**:

- **Sobel and Groll (1959)** formulated binomial group testing with recursive halving and deductive elimination of the complementary subset whenever the first tested subset passes inside a known-defective group.
- **Ungar (1960)** proved that `(3 - sqrt(5)) / 2 = 1 - 1 / phi ≈ 38.1966%` is the **universal group-testing cutoff**: when `p >= 1 - 1 / phi`, *no* binary testing tree of any shape—power-of-two or not—can achieve fewer than `1` expected test per item.
- **Hwang (1972)** introduced generalized binary splitting, choosing initial group sizes `2^k` so each group's clean probability stays near `1 / 2` to `1 / phi` before bisecting failed groups in `k` binary steps.

### 2.3 Asymptotic rule of thumb: `< 1` expected failure per batch

Taking natural logarithms of `(1 - p)^(B / 2) > 1 / phi` gives `(B / 2) * (-ln(1 - p)) < ln(phi)`. For small `p`, the first-order Taylor series `-ln(1 - p) = p + p^2 / 2 + p^3 / 3 + ...` is tightly approximated by `p` (at `p = 0.01`, `-ln(0.99) = 0.010050`, within `0.5%` of `p`):

```text
(B / 2) * p < ln(phi)   <=>   p < (2 * ln(phi)) / B ≈ 0.962424 / B
                        <=>   B * p < 2 * ln(phi) ≈ 0.962424
```

Because `B * p` is the expected number of bad PRs inside a batch of size `B`, the golden-ratio doubling curve has an immediate engineering interpretation: **keep doubling `B` as long as a full batch expects fewer than `~0.96` failed PRs (roughly `< 1` failure per batch)**. Because `B` steps by powers of two, at any small failure rate `p` the selected optimal batch `B*` carries between `0.481` and `0.962` expected failures per batch.

### 2.4 Verified speedup and cost-asymmetry table

Evaluating `E_B(p) / B` across `p` and `B` shows both the throughput gain at low failure rates and the penalty of over-batching when `p` rises:

| Per-PR failure `p` | Optimal `B*` | `E_{B*} / B*` (runs / PR) | Optimal speedup (`B* / E_{B*}`) | `B = 1` | `B = 2` | `B = 4` | `B = 8` | `B = 16` | `B = 32` | `B = 64` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `0.50%` | `128` | `0.0569` | `17.57x` | `1.0000` | `0.5075` | `0.2649` | `0.1473` | `0.0921` | `0.0679` | `0.0589` |
| `1.00%` | `64` | `0.0990` | `10.10x` | `1.0000` | `0.5150` | `0.2798` | `0.1694` | `0.1210` | `0.1030` | **`0.0990`** |
| `2.00%` | `32` | `0.1688` | `5.92x` | `1.0000` | `0.5298` | `0.3091` | `0.2125` | `0.1766` | **`0.1688`** | `0.1720` |
| `5.00%` | `16` | `0.3283` | `3.05x` | `1.0000` | `0.5737` | `0.3945` | `0.3348` | **`0.3283`** | `0.3397` | `0.3517` |
| `10.00%` | `8` | `0.5177` | `1.93x` | `1.0000` | `0.6450` | `0.5285` | **`0.5177`** | `0.5417` | `0.5661` | `0.5811` |
| `20.00%` | `4` | `0.7676` | `1.30x` | `1.0000` | `0.7800` | **`0.7676`** | `0.8204` | `0.8707` | `0.9010` | `0.9166` |
| `25.00%` | `2` | `0.8438` | `1.19x` | `1.0000` | **`0.8438`** | `0.8740` | `0.9470` | `1.0026` | `1.0335` | `1.0491` |
| `35.00%` | `2` | `0.9637` | `1.04x` | `1.0000` | **`0.9637`** | `1.0635` | `1.1622` | `1.2226` | `1.2539` | `1.2695` |
| `38.20%` | `1` | `1.0000` | `1.00x` | **`1.0000`** | `1.0000` | `1.1181` | `1.2222` | `1.2833` | `1.3146` | `1.3302` |
| `50.00%` | `1` | `1.0000` | `1.00x` | **`1.0000`** | `1.1250` | `1.2969` | `1.4136` | `1.4758` | `1.5071` | `1.5227` |
| `100.00%` | `1` | `1.0000` | `1.00x` | **`1.0000`** | `1.5000` | `1.7500` | `1.8750` | `1.9375` | `1.9688` | `1.9844` |

Three features of this surface drive the estimator design in Section 3:

- **Large gains on clean repositories:** `p = 1%` earns **`10.10x`** throughput at `B = 64` (`5.90x` under the default `land_max_batch_size = 8` cap), `p = 5%` earns **`3.05x`** at `B = 16` (`2.99x` at `B = 8`), `p = 10%` earns **`1.93x`** at `B = 8`, and `p = 25%` still earns **`1.19x`** at `B = 2`.
- **Flatness one step below the optimum:** at `p = 5%`, clamping `B` from `16` (`0.3283` runs/PR, `3.05x`) to `8` (`0.3348` runs/PR, `2.99x`) loses only `2.0%` of throughput; at `p = 10%`, choosing `B = 4` (`0.5285`, `1.89x`) instead of `8` (`0.5177`, `1.93x`) loses `2.1%`. Being slightly conservative on `B` costs very little.
- **Steep waste when batching through an outage:** at `p = 50%`, batching at `B = 8` costs `1.4136` runs/PR (**`+41.4%` extra gate runs**), rising to `1.5227` runs/PR (**`+52.3%` extra gate runs**) at `B = 64`. At `p = 100%`, every left half fails and cancels deduction on every right half, running every node of the binary tree (`2 * B - 1` gates for `B` PRs, up to **`+98.4%` waste** at `B = 64`).

## 3. Recency-weighted pure-Laplace failure-rate estimator

The true failure rate `p` of upcoming pull requests is unknown and non-stationary: repositories alternate between long clean stretches, occasional flaky tests, and sudden broken-`main` or environment outages. The broker estimates `p` as `p_hat` from past `land` outcomes on the same `repository_id`.

### 3.1 Gate-bearing outcome filtering and completion-time ordering

`compute_adaptive_land_batch_size` queries `runs` using:

```sql
SELECT status FROM runs
 WHERE kind = 'land'
   AND repository_id = ?1
   AND (
       status = 'passed'
       OR (
           status = 'failed'
           AND failure_reason IN (
               'gate-failed',
               'memory-oom',
               'runtime-exceeded',
               'overflow-runtime-exceeded'
           )
       )
   )
 ORDER BY COALESCE(finished_at, created_at) DESC, sequence DESC
 LIMIT ?2
```

**Why non-gate outcomes are filtered out:** `p` in Section 2 is the probability that a merge-screened candidate fails **its gate**. Including other terminal `land` rows would corrupt `p_hat` and displace real verdicts from the lookback window:

- *Pre-gate merge and preflight refusals* (`merge-error`, `stale-main`, `head-changed`, `pr-not-ready`, `avoided-commit`, `host-preflight-failed`) fail before the test suite runs; during batching, pre-claim screening skips them before assembling the merged tree, so they never cause a batch gate bisection.
- *Post-gate publication errors* (`publish-failed`) occur *after* the gate passed (for example, an unrecoverable forge error); they reflect remote ref state, not code health.
- *Coordinator and host infrastructure stops* (`resource-enforcement-failed`, `gate-tree-setup-failed`, `gate-tree-checkout-missing`, `gate-tree-head-missing`, `gate-tree-capacity`, `batch-leader-failed`, `cancelled`, and `interrupted` runs such as `broker-stopped`, `host-oom`, `overflow-not-started`, or `overflow-start-wait-exceeded`) produce no test verdict.
- Conversely, `memory-oom`, `runtime-exceeded`, and `overflow-runtime-exceeded` *are* included alongside `gate-failed`: a PR whose test run exhausts its declared memory cgroup or runtime budget during gating breaks any combined batch slice containing it and forces bisection just like a non-zero test exit.

**Why completion-time ordering (`COALESCE(finished_at, created_at) DESC, sequence DESC`) is required:** ordinarily, lands in one repository serialize in submission (`sequence`) order, so submission order and finish order agree. That invariant breaks when an operator runs `agc promote <run-id>`: promoted lands jump ahead of older queued lands, gate first, and record an earlier `finished_at` while carrying a *larger* `sequence` number. If the older unpromoted lands subsequently run and fail, ordering by `sequence DESC` would place the earlier promoted passes at ages `1..k` and push the brand-new failures back to ages `k + 1..`, hiding an active breakage! Ordering by `COALESCE(finished_at, created_at) DESC` (falling back to `created_at` only if a legacy row lacks `finished_at`, and breaking equal-timestamp ties—such as members published atomically in one batch commit—by `sequence DESC`) ensures age `1` is always the most recently completed verdict. Section 4.6 verifies this effect numerically.

**Window and clean-streak scan limit (`?2`):** the standard failure lookback window is `LAND_BATCH_HISTORY_WINDOW = 4096` outcomes. Because `4096` consecutive passes give `p_hat = 1 / (4096 + 2) ≈ 0.000244`, a 4096-row scan already suffices for every batch ceiling up to `B = 2048` (threshold `0.000470`). Only when `ceiling = min(cap_b, largest_power_of_two_le(demand)) > 2048`—meaning `land_max_batch_size` is `null` (or `>= 4096`) *and* at least `4096` lands are ready—does the broker raise `LIMIT ?2` to `land_batch_streak_scan_limit(ceiling) = min(ceiling + ceiling / 8 + 16, 2^24)` (`1.125 * ceiling + 16`, safely above `B / (2 * ln(phi)) ≈ 1.039 * B`, capped at `LAND_BATCH_MAX_STREAK_SCAN = 1 << 24 = 16,777,216`). If the loop encounters any failure within the first `4096` rows, it stops immediately at row `4096`: failures older than `4096` outcomes carry weight `< 0.5^512 ≈ 10^-154` and are omitted, whereas an unbroken clean streak continues past `4096` up to `1 << 24` outcomes, earning up to `B = 2^23 = 8,388,608` (reached at `s = 8,716,127 <= 2^24`; `2^24` would require `s = 17,432,256 > 2^24`) before any `land_max_batch_size` cap.

### 3.2 Laplace's Rule of Succession and shortcut-free cold start

Given `k` failures in `n` runs, the raw empirical failure ratio `k / n` fails at small sample sizes:

- At `n = 0` (a new repository with no history), `0 / 0` is undefined.
- After `1` pass (`k = 0, n = 1`), `0 / 1 = 0.0` would claim zero failure risk and jump straight to `B = 2^62`.
- After `1` failure (`k = 1, n = 1`), `1 / 1 = 1.0` claims certainty that no PR can pass.

Bayesian estimation starts from a **uniform `Beta(1, 1)` prior**: the baseline belief before observing any data that every failure rate `p` from `0%` to `100%` is equally dense (its prior average is `0.500`, equivalent to starting with `1` imaginary failure and `1` imaginary pass, or `2` imaginary runs). After observing `k` failures and `n - k` passes in `n` independent trials, the updated belief (`Beta(k + 1, n - k + 1)`) has **posterior mean** (the probability-weighted average of `p` after updating with the observed data) given by **Laplace's Rule of Succession**:

```text
p_hat_Laplace = (k + 1) / (n + 2)
```

Every constant in `(k + 1) / (n + 2)` guards a specific boundary:

- The **`+1`** in the numerator ensures `p_hat` is never `0` on finite data: after `s` consecutive passes (`k = 0, n = s`), residual sample-size uncertainty alone leaves `p_hat = 1 / (s + 2)` (for example, `0` failures in `8` runs gives `1 / 10 = 0.100`, not `0`).
- The **`+2`** in the denominator prevents `0 / 0` on empty history (`(0 + 1) / (0 + 2) = 1 / 2 = 0.500`) and moderates a single initial failure (`(1 + 1) / (1 + 2) = 2 / 3 ≈ 0.667`).

**Shortcut-free cold start:** AGCoord applies this exact `x + 2` denominator from `n = 0` with **no cold-start special case and no `max(4, x)` denominator floor**:

- At `s = 0` (empty history), `p_hat = 1 / (0 + 2) = 0.500000 >= 0.381966`, so a new repository starts safely at **`B = 1`**.
- After `1` pass (`s = 1`), `p_hat = 1 / (1 + 2) = 0.333333 < 0.381966`, earning **`B = 2`**.
- After `3` passes (`s = 3`), `p_hat = 1 / (3 + 2) = 0.200000 < 0.213849`, earning **`B = 4`**.
- After `7` passes (`s = 7`), `p_hat = 1 / (7 + 2) = 0.111111 < 0.113348`, earning **`B = 8`** (the default `land_max_batch_size`).

**What broke under `< 4` cold-start shortcuts or `max(4, d)` floors:** an earlier heuristic forced `B = 4` whenever total outcomes were `< 4` and clamped denominators to `max(4, d) + 2 = 6`. On a brand-new repository with a broken test command whose first three lands all failed (`F`, `FF`, `FFF`—a `100%` failure rate), having `< 4` outcomes still triggered `B = 4`, batching four broken PRs together into `7` wasted gate runs! Meanwhile, clamping `d = 1` to `max(4, 1) + 2 = 6` gave `(1 + 1) / 6 = 0.3333 < 0.3820` right after a fresh failure, continuing to batch at `B = 2` instead of dropping to `B = 1`. Pure `x + 2` eliminates both defects: batching is earned strictly by passing gates.

| Batch `B` | Exact threshold `1 - phi^(-2 / B)` | Asymptotic `0.962424 / B` | Minimum clean streak `s` | Clean-streak `p_hat = 1 / (s + 2)` |
| --- | --- | --- | --- | --- |
| `1` | — (`p_hat >= 0.381966`) | — | `0` | `0.500000` (`1 / 2`) |
| `2` | `0.381966` | `0.481212` | `1` | `0.333333` (`1 / 3`) |
| `4` | `0.213849` | `0.240606` | `3` | `0.200000` (`1 / 5`) |
| `8` | `0.113348` | `0.120303` | `7` | `0.111111` (`1 / 9`) |
| `16` | `0.058378` | `0.060151` | `16` | `0.055556` (`1 / 18`) |
| `32` | `0.029628` | `0.030076` | `32` | `0.029412` (`1 / 34`) |
| `64` | `0.014925` | `0.015038` | `66` | `0.014706` (`1 / 68`) |
| `128` | `0.007491` | `0.007519` | `132` | `0.007463` (`1 / 134`) |
| `256` | `0.003752` | `0.003759` | `265` | `0.003745` (`1 / 267`) |
| `512` | `0.001878` | `0.001880` | `531` | `0.001876` (`1 / 533`) |
| `1024` | `0.000939` | `0.000940` | `1063` | `0.000939` (`1 / 1065`) |
| `2048` | `0.000470` | `0.000470` | `2127` | `0.000470` (`1 / 2129`) |
| `4096` | `0.000235` | `0.000235` | `4255` | `0.000235` (`1 / 4257`) |
| `8192` | `0.000117` | `0.000117` | `8511` | `0.000117` (`1 / 8513`) |

*(Note on `B = 64` and `B = 4096`: at `s = 65`, `1 / 67 = 0.014925373` exceeds `1 - phi^(-1/32) = 0.014925365` by `7.9 * 10^-9`, so `s = 66` is the first integer streak earning `B = 64`; at `B = 4096`, `1 / (1 - phi^(-1/2048)) - 2 = 4254.422`, so `s = 4255` is the exact first streak earning `4096`, with `4256` and `8512` asserted as clean-streak checkpoints in the broker unit suite.)*

### 3.3 Exponential decay, effective sample size, and splitting uncertainty from failure rate

Undiscounted Laplace counts never forget within the 4096-run window: if a repository experienced `475` failures across `1,941` runs during a bad week, an undiscounted suffix ratio `(475 + 1) / (1941 + s + 2)` still reads `476 / 2075 = 0.2294` (`B = 2`) after `132` consecutive clean passes, and cannot reach `B = 8` (`< 0.113348`) until old failures begin aging past `4,096` outcomes over **two thousand** clean lands later!

To forget resolved outages on an engineering timescale, AGCoord applies **exponential decay**: numbering outcomes newest-first (`a = 1` is the latest completed gate-bearing land, `a = 2` the one before it), each step back in age multiplies an outcome's weight by `gamma`:

```text
gamma = 0.5^(1 / H),   where H = LAND_BATCH_FAILURE_HALF_LIFE = 8.0
gamma = 0.5^(1 / 8) ≈ 0.917004
```

Here `H = 8` is the **half-life**: the age (in gate-bearing lands) across which an observation's weight drops by half. An outcome at age `a` carries weight `gamma^(a - 1)`:

- Age `a = 1` (newest outcome): `gamma^0 = 1.000000` (full weight).
- Age `a = 9` (`8` outcomes older, `1` half-life): `gamma^8 = 0.500000`.
- Age `a = 17` (`16` outcomes older, `2` half-lives): `gamma^16 = 0.250000`.
- Age `a = 65` (`64` outcomes older, `8` half-lives): `gamma^64 = 0.003906`.

Across the `d` most recent outcomes (`a = 1, 2, ..., d`), let `c_d` be the summed weight of the failures in that span, and let `n_d` be the summed weight of *all* `d` outcomes in that span:

```text
c_d = sum_{1 <= a <= d, outcome a failed} gamma^(a - 1)
n_d = sum_{a = 1..d} gamma^(a - 1) = (1 - gamma^d) / (1 - gamma)
```

`n_d` is the **effective sample size** under the total-weight convention: how many fresh, age-`1` outcomes the `d` decayed outcomes equal in combined weight (for example, at `d = 8`, `n_8 ≈ 6.024390`; at `d = 16`, `n_16 ≈ 9.036585`). *(Statistics literature also defines Kish's effective sample size `(sum w_a)^2 / sum(w_a^2)` for variance inflation of weighted means, which approaches `(1 + gamma) / (1 - gamma) ≈ 23.098` here; throughout this report, effective sample size means the total-weight denominator `n_d` matching `c_d`.)*

As `d` grows without bound, `gamma^d -> 0`, so `n_d` approaches its **geometric-series asymptote** and never exceeds it:

```text
n_inf = lim_{d -> inf} (1 - gamma^d) / (1 - gamma) = 1 / (1 - gamma) ≈ 12.048780
```

**Why naive decayed Laplace `(c_d + 1) / (n_d + 2)` breaks (and caps clean repositories below `B = 16`):**
Suppose you substituted the decayed counts `c_d` and `n_d` directly into Laplace's Rule of Succession as `(c_d + 1) / (n_d + 2)`. Because `n_d < 12.048780` for *every* history length `d`, even an infinite streak of clean passes (`c_d = 0`) could never push the estimate below:

```text
(0 + 1) / (n_inf + 2) = 1 / (12.048780 + 2) = 1 / 14.048780 ≈ 0.071181   (7.12%)
```

Look up `0.071181` in the doubling table in Section 3.2: it clears `B = 8` (`< 0.113348`), **but exceeds the `B = 16` threshold (`0.058378`) forever**! Putting the `+1` prior inside the decayed denominator pretends that a repository with `1,000` consecutive clean runs has no more statistical certainty than `12.05` runs, permanently preventing `B = 16, 32, 64, ...` from ever activating.

**How AGCoord's split decomposition solves this:** rewrite undiscounted Laplace `(k_d + 1) / (d + 2)` (for `k_d` failures in `d` outcomes) as the sum of two distinct physical pieces:

```text
(k_d + 1) / (d + 2)  =  1 / (d + 2)           +   k_d / (d + 2)
                        \_________/               \___________/
                  undiscounted horizon      empirical failure rate
                  uncertainty (prior +1)    over the d outcomes
```

Now apply exponential forgetting **only** to the empirical failure-rate ratio (`k_d -> c_d` and `d -> n_d`, keeping the Laplace `+2` denominator offset `n_d + 2`), while leaving the `+1` sample-size uncertainty term undiscounted against the real number of observed outcomes `d` (`1 / (d + 2)`):

```text
horizon_estimate(d) = min(1,  1 / (d + 2) + c_d / (n_d + 2))
```

Check both extremes of this split formula:

1. **Exact pure-Laplace agreement at `d = 1` (and whenever `gamma -> 1`):** for a brand-new failure at age `d = 1`, `gamma^0 = 1`, so `c_1 = 1` and `n_1 = 1`, giving `1 / (1 + 2) + 1 / (1 + 2) = 1 / 3 + 1 / 3 = 2 / 3 ≈ 0.666667`—identical to `(1 + 1) / (1 + 2)`.
2. **Unbounded clean-streak scaling as failures decay (`c_d -> 0`):** after `s` clean passes following an old failure at age `d = s + 1`, `c_d = gamma^s` decays exponentially (`0.5` every `8` passes) against `n_d + 2 <= 14.048780`, while `1 / (d + 2)` shrinks as `O(1 / d)` with real observed runs. Neither term hits an artificial floor, so clean streaks scale smoothly past `B = 16, 64, 2048, ...`.
3. **Recent failures are never diluted by ancient passes:** because `n_d + 2` is bounded above by `14.048780`, a burst of recent failures weights `c_d` against at most `~14.05` effective runs rather than `1,000` historical passes.
4. **Probability bound `<= 1`:** because failures are a subset of outcomes in `1..=d`, `c_d <= n_d`. For `0 < gamma < 1` and `d >= 1`, `n_d <= d`, so `1 / (d + 2) + c_d / (n_d + 2) <= 1 / (d + 2) + 1 - 2 / (n_d + 2) <= 1 - 1 / (d + 2) < 1` in exact arithmetic; `min(1, ...)` (`suffix.min(1.0)` in Rust) guards floating-point rounding.

### 3.4 Multi-horizon suffix-max (`max_d`) and monotonicity proof

Let `s` be the leading clean streak (consecutive passes since the newest gate failure, or total passes if no failure exists in the window) and `failure_ages` (`d_1 < d_2 < ... < d_m <= 4096`) be the 1-indexed ages of all gate failures in the window. `land_batch_failure_estimate` computes:

```text
p_hat = max( 1 / (s + 2),  max_{d in failure_ages} min(1, 1 / (d + 2) + c_d / (n_d + 2)) )
```

When history is written oldest-to-newest (`[x_1, x_2, ..., x_N]`), the `d` newest outcomes (`[x_{N - d + 1}, ..., x_N]`) form a suffix of length `d`. Taking the maximum estimate across suffixes is a **multi-horizon suffix-max** (for example, the suffix-max of `[0.25, 0.38, 0.39]` from left to right—or here the maximum across all evaluated suffix lengths—retains the worst-case horizon `0.39`).

**What breaks without `max_d` (evaluating only the full window `d = N`):**
Suppose a repository passes `1,000` straight lands and then hits **one** fresh gate failure (`1000P + 1F`, `N = 1001`, failure at age `1`). If the estimator evaluated `1 / (N + 2) + c_N / (n_N + 2)` only at the full history `d = 1001`:

- `c_1001 = 1.0`, while `n_1001 ≈ 12.048780` (saturated by the `1,000` older passes!).
- The single-horizon estimate would be `1 / 1003 + 1.0 / 14.048780 = 0.000997 + 0.071181 = 0.072178 < 0.113348`, **continuing to batch `B = 8` right after a gate failure**!
- Even `2` consecutive failures (`1000P + 2F`) would give `0.137449` (`B = 4`), and `6` consecutive failures would give `0.348676` (`B = 2`); it would take **`7` consecutive failures** (`0.390999 >= 0.381966`) to finally stop batching at `B = 1`!

Evaluating **every** horizon `d` via `max_d` eliminates that blind spot:

- Short horizon `d = 1` evaluates `n_1 = 1.0` (only the `1` run that actually happened since the failure began!), giving `1 / 3 + 1 / 3 = 0.666667` and dropping `B` to **`1` on the very first failure**.
- Longer horizons `d_2, d_3, ...` accumulate `c_d` across multiple failures, catching recurring flakes (`1` failure every `10` or `20` lands) and multi-failure bursts even after `2` to `10` subsequent passes have shrunk the `d_1` single-failure horizon.

**Why checking only `d in failure_ages` equals checking all `d in 1..=4096`:**
Across the leading `s` clean passes before the newest failure (`d_1 = s + 1`), zero failures have occurred (`c_d = 0`), and the full observed clean streak of `s` runs yields Laplace uncertainty `1 / (s + 2)` (truncating to fewer than `s` runs would discard observed passes). Once at least one failure has entered the horizon (`a >= d_1`), any passing outcome at age `a` (`d_j < a < d_{j + 1}`, or `a > d_m`) adds `0` to `c_a` (`c_a = c_{d_j}`) while strictly increasing both denominators (`a + 2 > d_j + 2` and `n_a + 2 > n_{d_j} + 2`). Every passing horizon after `d_1` is therefore strictly smaller than the preceding failure horizon `d_j`, so evaluating `1 / (s + 2)` plus `d in failure_ages` checks every non-dominated horizon in `O(|failure_ages|)` time.

**Proof of pass monotonicity (a clean pass strictly lowers `p_hat` and never shrinks `B`):**
Suppose history currently has leading streak `s` and failure ages `d_1 < d_2 < ... < d_m <= 4096`, and one new gate-bearing `land` **passes**:

1. *Leading streak term:* `s` increments to `s' = s + 1`, so `1 / (s' + 2) = 1 / (s + 3) < 1 / (s + 2)`.
2. *Failure horizons:* no new failure occurs at age `1`, and each prior failure age `d_j` shifts older by one step to `d_j' = d_j + 1` (if `d_m = 4096`, that oldest failure exits the 4096-run window, removing a candidate from the `max`). For each retained `j`-th failure horizon `d' = d + 1`:
   - `1 / (d' + 2) = 1 / (d + 3) < 1 / (d + 2)` (undiscounted horizon uncertainty strictly shrinks).
   - Every failure in `1..=d'` is one step older, so `c'_{d + 1} = gamma * c_d < c_d` (since `0 < gamma < 1` and `c_d > 0`).
   - `n'_{d + 1} = 1 + gamma * n_d = n_d + gamma^d > n_d` (effective sample size strictly grows).
   - Combining numerator decrease and denominator increase gives `c'_{d + 1} / (n'_{d + 1} + 2) < (gamma * c_d) / (n_d + 2) < c_d / (n_d + 2)`.

Because the leading streak term and every surviving failure-horizon term strictly decrease (and all are `< 1`), their maximum `p_hat` strictly decreases on every passed gate. Since `adaptive_batch_size_for_failure_rate` is non-increasing in `p_hat`, a passed gate can only preserve or double `B`—it **never** causes `B` to drop or oscillate downward.

### 3.5 Recomputing a decision by hand (`FPFPP`)

To see every piece work together on pencil and paper, take the 5-land history `FPFPP` (oldest-to-newest: failure, pass, failure, pass, pass; `gamma = 0.5^(1/8) ≈ 0.917004`):

1. **Order newest-first and index ages `1..5`:** `[P (a=1), P (a=2), F (a=3), P (a=4), F (a=5)]`.
   - Leading clean streak: `s = 2` passes before the newest failure.
   - Failure ages: `failure_ages = [3, 5]`.
2. **Leading streak baseline:**
   ```text
   1 / (s + 2) = 1 / (2 + 2) = 0.250000
   ```
3. **First failure horizon (`d = 3`):**
   - Failure weight at `a = 3`: `c_3 = gamma^(3 - 1) = gamma^2 ≈ 0.840896`.
   - Effective sample size: `n_3 = (1 - gamma^3) / (1 - gamma) = 1 + 0.917004 + 0.840896 = 2.757900`.
   - Horizon estimate:
     ```text
     1 / (3 + 2) + 0.840896 / (2.757900 + 2) = 0.200000 + 0.176737 = 0.376737
     ```
   *(Notice that if `a = 3` had been the* only *failure—history `FPP`—`p_hat` would stop here at `0.376737 < 0.381966`, earning `B = 2`.)*
4. **Second failure horizon (`d = 5`):**
   - Add failure weight at `a = 5`: `gamma^(5 - 1) = gamma^4 = 0.5^(4/8) = 1 / sqrt(2) ≈ 0.707107`, so `c_5 = 0.840896 + 0.707107 = 1.548003`.
   - Effective sample size: `n_5 = (1 - gamma^5) / (1 - gamma) ≈ 4.236113`.
   - Horizon estimate:
     ```text
     1 / (5 + 2) + 1.548003 / (4.236113 + 2) = 0.142857 + 0.248232 = 0.391089
     ```
5. **Suffix-max and doubling lookup:**
   ```text
   p_hat = max(0.250000, 0.376737, 0.391089) = 0.391089
   ```
   Compare `0.391089` against the `B = 2` threshold `1 - 1 / phi = 0.381966`: because `0.391089 >= 0.381966`, the first doubling test fails and the broker selects **`B = 1`**. Horizon `d = 5` caught that two of the last five gates failed and prevented premature batching!

## 4. Worked scenarios and corner cases

In all tables below, `P` denotes a gate-bearing pass and `F` a gate-bearing failure, written **oldest-to-newest** (so `1000P + F + 2P` means `1,000` passes, then `1` failure, then `2` passes). Unbounded `B` shows the curve with `"land_max_batch_size": null`; default-capped `B` applies the default `"land_max_batch_size": 8`.

### 4.1 Cold start and unbounded clean-streak progression

| History (oldest -> newest) | Streak `s` | `p_hat = 1 / (s + 2)` | Unbounded `B` (`null`) | Default-capped `B` (`8`) |
| --- | --- | --- | --- | --- |
| `(empty)` | `0` | `0.500000` | `1` | `1` |
| `P` (`1P`) | `1` | `0.333333` | `2` | `2` |
| `PP` (`2P`) | `2` | `0.250000` | `2` | `2` |
| `PPP` (`3P`) | `3` | `0.200000` | `4` | `4` |
| `4P` | `4` | `0.166667` | `4` | `4` |
| `7P` | `7` | `0.111111` | `8` | `8` |
| `16P` | `16` | `0.055556` | `16` | `8` |
| `32P` | `32` | `0.029412` | `32` | `8` |
| `66P` | `66` | `0.014706` | `64` | `8` |
| `132P` | `132` | `0.007463` | `128` | `8` |
| `2127P` | `2127` | `0.000470` | `2048` | `8` |
| `4096P` (full standard window) | `4096` | `0.000244` | `2048` | `8` |
| `4255P` (`4256P` suite checkpoint) | `4255` | `0.000235` | `4096` | `8` |
| `8511P` (`8512P` suite checkpoint) | `8511` | `0.000117` | `8192` | `8` |

When `8,512` clean passes exist and `land_max_batch_size` is `null`, passing `demand = 2` limits `ceiling` to `2` (`<= 2048`), so the broker scans only `4,096` rows and computes `raw_b = 2048` (still far above the `2` ready lands); passing `demand = 5000` sets `ceiling = 4096 > 2048`, scanning `4096 + 512 + 16 = 4624` rows to return `4096`. Demand bounds database work without ever restricting the batch below what waiting lands can fill.

### 4.2 Early failures and when batching must not activate

| History (oldest -> newest) | Streak `s` | Failure ages (newest-first) | Winning horizon | `p_hat` | Batch `B` |
| --- | --- | --- | --- | --- | --- |
| `(empty)` | `0` | `[]` | streak `s = 0` | `0.500000` | `1` |
| `F` | `0` | `[1]` | `d = 1` | `0.666667` | `1` |
| `FF` | `0` | `[1, 2]` | `d = 2` | `0.739406` | `1` |
| `FFF` | `0` | `[1, 2, 3]` | `d = 3` | `0.779647` | `1` |
| `PF` | `0` | `[1]` | `d = 1` | `0.666667` | `1` |
| `FP` | `1` | `[2]` | `d = 2` | `0.484109` | `1` |
| `FPF` | `0` | `[1, 3]` | `d = 1` | `0.666667` | `1` |
| `FPP` | `2` | `[3]` | `d = 3` | `0.376737` | `2` |
| `FPPP` | `3` | `[4]` | `d = 4` | `0.306132` | `2` |
| `FFPPP` | `3` | `[4, 5]` | `d = 5` | `0.379898` | `2` |

Notice the recency asymmetry between `PF` (`0.666667`) and `FP` (`0.484109`): both have one pass and one failure, but `PF` ended on a failure whereas `FP` ended on a pass, and neither crosses `0.381966` until a second consecutive pass (`FPP`, `0.376737 -> B = 2`).

**Conditions under which batching must not activate (`claimed batch = 1`):**

- **Only one compatible land is ready (`Q = 1`):** `largest_power_of_two_le(min(1, B)) = 1`. AGCoord never delays an admitted leader waiting for a second PR.
- **Host batching disabled (`"land_max_batch_size": 1`):** `compute_adaptive_land_batch_size` returns `1` immediately before querying SQLite.
- **Empty history or `p_hat >= 0.381966`:** including every state whose newest gate-bearing outcome failed (`d_1 = 1` alone forces `p_hat >= 2 / 3 = 0.666667`).
- **Incompatible or unscreened peers:** queued lands targeting a different repository, branch, gate command, execution mode (`--local-image` vs. native), resource envelope, or effective `[gate] environment`, or failing pre-claim readiness, three-way `git merge-tree --write-tree` conflict checks, or the repository's own [fast check](batch_screening.md), remain queued rather than joining the batch.

### 4.3 Sudden failure onset after 1,000 passes and clean recovery

Start from `1,000` consecutive passes (`p_hat = 1 / 1002 = 0.000998`, unbounded `B = 512`), inject **one** gate failure (`1000P + F`), and follow consecutive clean passes (`+kP`):

| State after `1000P` | Streak `s` | Failure age `d` | Streak term `1 / (s + 2)` | Failure term at `d` | `p_hat` | Unbounded `B` | Default-capped `B` |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Before failure (`1000P`) | `1000` | — | `0.000998` | — | `0.000998` | `512` | `8` |
| `+1F` (`1000P + F`) | `0` | `1` | `0.500000` | `0.666667` | `0.666667` | `1` | `1` |
| `+1F + 1P` | `1` | `2` | `0.333333` | `0.484109` | `0.484109` | `1` | `1` |
| `+1F + 2P` (reaches `2`) | `2` | `3` | `0.250000` | `0.376737` | `0.376737` | `2` | `2` |
| `+1F + 5P` | `5` | `6` | `0.142857` | `0.219185` | `0.219185` | `2` | `2` |
| `+1F + 6P` (reaches `4`) | `6` | `7` | `0.125000` | `0.190613` | `0.190613` | `4` | `4` |
| `+1F + 10P` | `10` | `11` | `0.083333` | `0.121636` | `0.121636` | `4` | `4` |
| `+1F + 11P` (reaches `8`) | `11` | `12` | `0.076923` | `0.110815` | `0.110815` | `8` | `8` |
| `+1F + 13P` (suite checkpoint) | `13` | `14` | `0.066667` | `0.093475` | `0.093475` | `8` | `8` |
| `+1F + 20P` (reaches `16`) | `20` | `21` | `0.045455` | `0.058093` | `0.058093` | `16` | `8` |
| `+1F + 36P` (reaches `32`) | `36` | `37` | `0.026316` | `0.028900` | `0.028900` | `32` | `8` |
| `+1F + 66P` (reaches `64`) | `66` | `67` | `0.014706` | `0.014727` | `0.014727` | `64` | `8` |
| `+1F + 131P` | `131` | `132` | `0.007519` | `0.007464` | `0.007519` | `64` | `8` |
| `+1F + 132P` (reaches `128`) | `132` | `133` | `0.007463` | `0.007408` | `0.007463` | `128` | `8` |

Look at the handoff between `+66P` and `+131P`: up to `+66P`, the `d = 67` failure horizon (`0.014727`) still slightly exceeds the leading streak term (`0.014706`). By `+131P` (`> 16` half-lives), `gamma^131 ≈ 1.19 * 10^-5` has faded the single failure below the difference between `1 / 133` and `1 / 134`, so the leading streak term `1 / (s + 2)` takes over completely and recovery from `+132P` onward matches a repository that never failed at all.

### 4.4 Outage bursts, relapses, and severe historical outage recovery

**Relapses during recovery:** if a repository suffers an outage burst, begins recovering on clean passes, and hits another failure, `d = 1` immediately resets `B` to `1`:

| Burst / relapse history | `p_hat` | Unbounded `B` | What it demonstrates |
| --- | --- | --- | --- |
| `6F` (`FFFFFF`) | `0.834494` | `1` | 6-failure burst pushes `p_hat` to `83.45%` |
| `6F + 8P` | `0.295838` | `2` | 1 half-life of clean passes earns `B = 2` |
| `6F + 12P` | `0.199962` | `4` | 1.5 half-lives earn `B = 4` |
| `6F + 27P` | `0.063816` | `8` | ~3.4 half-lives earn `B = 8` |
| `6F + 32P` | `0.047446` | `16` | 4 half-lives earn `B = 16` |
| `6F + 42P` | `0.029261` | `32` | ~5.3 half-lives earn `B = 32` |
| `6F + 66P` | `0.014735` | `64` | Converges with clean-streak `s = 66` |
| `10F + 8P` | `0.353186` | `2` | Recovering after 10 straight failures |
| `10F + 8P + 1F` | `0.666667` | `1` | Single relapse drops `B` from `2` back to `1` |
| `10F + 3P + 1F` | `0.666667` | `1` | Early relapse keeps `B = 1` |
| `3F + 5P` (`FFFPPPPP`) | `0.322855` | `2` | Partial recovery after 3 failures |
| `3F + 5P + 3F` (`FFFPPPPPFFF`) | `0.779647` | `1` | Second burst collapses immediately to `B = 1` |

**Severe historical outage recovery (why recency decay matters):** match the broker test `adaptive_land_batch_size_recovers_from_old_outages_on_clean_passes`, which seeds `457` evenly spaced failures across `1,896` lands (`24.1%` baseline failure rate) followed immediately by an acute outage of `18` failures in `45` lands (`40.0%` failure rate; `475` total failures in `1,941` runs), then appends consecutive clean passes. Compare AGCoord's `H = 8` estimator against an undiscounted 4096-window suffix estimator `max_j (j + 1) / (d_j + 2)`:

| Clean passes after outage | AGCoord `H = 8` `p_hat` | AGCoord unbounded `B` | Undiscounted 4096-window `p_hat` | Undiscounted `B` |
| --- | --- | --- | --- | --- |
| `+0P` (end of outage) | `0.666667` | `1` | `0.666667` | `1` |
| `+3P` (first reaches `2`) | `0.331191` | `2` | `0.395833` | `1` |
| `+8P` (first reaches `4`) | `0.205614` | `4` | `0.358491` | `2` |
| `+16P` (first reaches `8`) | `0.109656` | `8` | `0.312500` | `2` |
| `+25P` (first reaches `16`) | `0.058338` | `16` | `0.273973` | `2` |
| `+38P` (first reaches `32`) | `0.029048` | `32` | `0.240779` | `2` |
| `+66P` (first reaches `64`) | `0.014727` | `64` | `0.237406` | `2` |
| `+132P` (first reaches `128`) | `0.007463` | `128` | `0.229841` | `2` |
| `+1000P` | `0.000998` | `512` | `0.161960` | `4` |
| `+2155P` (fills 4096 window) | `0.000464` | `2048` | `0.116268` | `4` |

With `H = 8`, the repository restores its default `B = 8` batch ceiling after **`16` clean lands** and converges to the pure clean-streak curve by **`66` clean lands**. Without decay, the `475` historical failures hold `B <= 4` past `2,155` consecutive clean lands until the oldest failures finally fall off the 4096-outcome cliff.

### 4.5 Stationary flake rates across all cycle phases (`50%` to `1%`)

Suppose a repository fails periodically once every `P` gate-bearing lands (`50` cycles seeded so weights reach steady state) and we sample `p_hat` and unbounded `B` at **every phase** `0, 1, ..., P - 1` of the cycle (from phase `0` immediately after a failure through phase `P - 1` after `P - 1` clean passes just before the next failure):

| Periodic failure rate (`1 / P`) | True oracle `B*(p)` | Cycle minimum `p_hat` (phase `P - 1`) | Cycle maximum `p_hat` (phase `0`) | Cycle `B` range `[min, max]` | Overshoots oracle `B*(p)`? |
| --- | --- | --- | --- | --- | --- |
| `1 / 2` (`50.00%`) | `1` | `0.484109` | `0.666667` | `[1, 1]` | never (`B = 1` at all phases) |
| `1 / 3` (`33.33%`) | `2` | `0.376737` | `0.666667` | `[1, 2]` | never (`max B = 2`) |
| `1 / 4` (`25.00%`) | `2` | `0.306132` | `0.666667` | `[1, 2]` | never (`max B = 2`) |
| `1 / 5` (`20.00%`) | `4` | `0.256246` | `0.666667` | `[1, 2]` | never (`max B = 2 < 4`) |
| `1 / 10` (`10.00%`) | `8` | `0.134375` | `0.666667` | `[1, 4]` | never (`max B = 4 < 8`) |
| `1 / 20` (`5.00%`) | `16` | `0.061629` | `0.666667` | `[1, 8]` | never (`max B = 8 < 16`) |
| `1 / 50` (`2.00%`) | `32` | `0.020262` | `0.666667` | `[1, 32]` | never (`max B = 32`) |
| `1 / 100` (`1.00%`) | `64` | `0.009901` | `0.666667` | `[1, 64]` | never (`max B = 64`) |

Two properties stand out:

- **Zero flapping at `50%`:** at `PF` alternation (`50%`), `p_hat` moves between `0.666667` (after `F`) and `0.484109` (after `P`), staying safely above `0.381966` so batching **never** activates.
- **Zero overshoot across all rates and phases:** at every periodic failure rate from `50%` down to `1%`, `max B` across the entire cycle never exceeds the oracle optimal `B*(p)`. At moderate flake rates (`5%`–`20%`), the Laplace `+1 / (d + 2)` uncertainty cushion holds peak `B` one step below the oracle (`4` vs. `8` at `10%`; `8` vs. `16` at `5%`). As shown in Section 2.4, stepping down one power of two near the optimum sacrifices only `~2%` of theoretical peak speedup while preventing over-batching.

### 4.6 Promoted-order inversion (`finished_at` vs. `sequence`)

Reproduce the broker test `adaptive_land_batch_size_orders_outcomes_by_completion_not_submission`:

1. Two unpromoted lands (`sequence` `1` and `2`) are submitted first and wait behind local resource contention.
2. Five later lands (`sequence` `3..7`) are submitted and promoted via `agc promote`, gate ahead of `1` and `2`, and **pass** earlier.
3. Lands `1` and `2` finally run and **fail** last at `finished_at = 2026-12-08T00:00:00.000Z`.

| SQL `ORDER BY` rule | Newest-first sequence seen by estimator | Streak `s` | Failure ages | `p_hat` | Selected `B` |
| --- | --- | --- | --- | --- | --- |
| Submission order (`sequence DESC`) | `[P, P, P, P, P, F, F]` | `5` | `[6, 7]` | `0.277310` | `2` (unsafe: batches right after 2 fresh failures) |
| Completion order (`COALESCE(finished_at, created_at) DESC, sequence DESC`) | `[F, F, P, P, P, P, P]` | `0` | `[1, 2]` | `0.739406` | `1` (safe: sees both fresh failures at ages `1` and `2`) |

## 5. Honest model limits and operational safeguards

Every simplifying assumption from Section 1 can fail on real engineering workloads. The table and notes below state what goes wrong when each assumption breaks and which AGCoord mechanism—with its setting, default, and residual worst case—bounds the impact.

| Reality gap | Broken assumption | What goes wrong | Safeguard, default, and residual worst case |
| --- | --- | --- | --- |
| **Fail-fast errors vs. hung-test timeouts** | Constant gate cost `T` (Assumption 1) | Fast compile/lint failures cost `<< T` (making batching *cheaper* than modeled), whereas one deadlocked PR hitting timeout `T_max >> T` can stall every slice on its bisection path instead of just its own solo run | Per-slice `max_runtime` (default `10800` s = 3 hours locally, or pool `max_runtime`) stops the hung gate and **aborts the remaining batch**: already-published left slices stay published and unpublished peers return to their original queue places for solo gates, bounding a hang to **1** `max_runtime` wait per batch instead of `log_2(B) + 1` timeouts. Causal attribution (`AGCOORD_BATCH_ATTRIBUTION_FILE`) also evicts uniquely blamed non-timeout failures in 1 gate. |
| **Power-of-two discrete rounding & tail stranding** | Unrestricted group sizes / `B = 2^k` (Assumption 4) | When `B = 8` and `Q = 7` compatible lands wait, the leader claims `4`, leaving `3` queued for subsequent batches of `2` and `1` (`3` clean gates instead of `1` gate of `7`) | Claimed batch `largest_power_of_two_le(min(Q, B))` guarantees balanced binary splits and drains `Q <= B` clean lands in at most `popcount(Q)` gates (worst case `Q = B - 1`: `log_2(B)` clean gates, e.g., `3` gates for `7` PRs under `B = 8`). Nothing combines non-power-of-two batch sizes. |
| **Correlated outages (`main` or shared dependency breaks)** | Independent failures `p` (Assumption 2) | All `B` members of the in-flight batch at outage onset fail together (`p = 100%`), cancelling every right-half deduction and executing all `2 * B - 1` tree nodes instead of `B` solo runs | Pre-gate setup/merge/overflow-start errors abort before bisecting and are excluded from `p_hat`. For genuine gate breakages, `land_max_batch_size` (default `8`) caps the single onset batch to `2 * 8 - 1 = 15` gates (`7` extra gates over solo; unbounded up to `2 * Q - 1` if `land_max_batch_size` is `null`), after which recorded failures force `p_hat >= 0.667` (`B = 1`) for the very next land. |
| **Transient test flakes & two-PR semantic conflicts** | Deterministic monotone attribution (Assumption 3) | (a) Two PRs that pass alone but conflict semantically fail `A + B`; `A` publishes (`M' = M + A`), and `B` is deduced `gate-failed` against `M'` without its own solo log. (b) If `A + B` fails on a *transient flake* and `A` passes, `B` on `M'` matches `known_bad_tree_sha` and is **falsely rejected** without a solo run, recording a failure in history | Deduction fires only when `combined_tree == known_bad_tree_sha` with zero dropped members. Repositories with flaky gates can pass `--no-deductive-bisect` on `agc land` so every rejected PR receives an explicit solo gate and log (lowering the 2-PR threshold from `38.20%` to `29.29%`). Without `--no-deductive-bisect`, one transient flake in a batch rejects at most one innocent PR (`Right` singleton). |
| **Sparse arrivals & heterogeneous environments** | Unlimited compatible demand `Q >= B` (Assumption 5) | Even when `B = 64`, low arrival rate (`Q = 1`) or mismatched target branches, gate commands, `--local-image` vs. native modes, declared `[gate] environment` values, or merge conflicts prevent batching | Zero batching hold timer (`0` ms artificial wait): `Q = 1` runs immediately as a solo land. Declaring `[gate] environment = [...]` in `agcoord.toml` prevents irrelevant shell variables from fragmenting batches, and failed pre-claim candidates stay queued while later compatible PRs fill their slots. |
| **Outcome-count clock, idle gaps, noisy peers, & heuristic `p_hat`** | Stationary `p` & calibrated probability (Assumption 2) | Decay counts gate-bearing lands (`H = 8`), not wall-clock hours: an external outage starting over an idle weekend still allows one pre-weekend-sized batch first. Also, `p_hat` is a conservative upper-envelope score, not an exact Bayesian posterior, and one contributor submitting repeated gate-failing PRs drops `B` to `1` for the whole repository | `land_max_batch_size` (default `8`) bounds the first post-idle batch. Preflight/merge refusals (`pr-not-ready`, `merge-error`, `stale-main`) are filtered out so unmergeable spam cannot move `p_hat`; genuine gate failures affect only their own `repository_id` lane (never sibling repositories on the broker) and recover to `B = 2` in `2` passes and `B = 8` in `11`–`16` passes. |

## 6. Verification

Every threshold, expected-run figure, and scenario row in this report is computed directly from the native broker's exact floating-point formulas rather than by hand:

1. **Native broker unit suite:** `native/agcoord-broker/src/store.rs` tests the doubling thresholds (`adaptive_batch_size_for_failure_rate`), clean-streak scaling and demand bounds (`adaptive_land_batch_size_follows_recency_weighted_suffix_max_estimator`), cold-start, onset, and relapse corners (`adaptive_land_batch_size_is_earned_by_passing_and_dropped_by_failing`), completion-time ordering under promotion (`adaptive_land_batch_size_orders_outcomes_by_completion_not_submission`), 1,941-run severe outage recovery (`adaptive_land_batch_size_recovers_from_old_outages_on_clean_passes`), and all phases of stationary flake cycles (`adaptive_land_batch_size_stays_conservative_at_stationary_flake_rates`). Run them with:

   ```bash
   cargo test --locked -p agcoord-broker adaptive_
   ```

2. **Documentation build check:** verify all links, anchors, tables, and MyST syntax with warnings treated as errors:

   ```bash
   python3 scripts/check-docs
   ```

3. **Standalone Python reference:** the snippet below mirrors `adaptive_batch_size_for_failure_rate` and `land_batch_failure_estimate` in IEEE-754 double precision together with the exact `E_B(p)` recurrence from Section 2.2 so any row in Sections 2–4 can be recomputed interactively:

   ```python
   import math

   HALF_LIFE = 8.0
   WINDOW = 4096
   MAX_SAFE_B = 1 << 62
   PHI = (1.0 + math.sqrt(5.0)) * 0.5
   GAMMA = 0.5 ** (1.0 / HALF_LIFE)


   def adaptive_batch_size_for_failure_rate(p_hat: float) -> int:
       if not math.isfinite(p_hat) or p_hat >= 1.0:
           return 1
       if p_hat <= 0.0:
           return MAX_SAFE_B
       ln_phi = math.log(PHI)
       neg_ln_one_minus_p = -math.log1p(-p_hat)
       batch = 1
       while batch < MAX_SAFE_B and float(batch) * neg_ln_one_minus_p < ln_phi:
           batch <<= 1
       return batch


   def land_batch_failure_estimate(outcomes_oldest_first: list[bool]) -> float:
       streak = 0
       failure_ages: list[int] = []
       for total, passed in enumerate(reversed(outcomes_oldest_first), start=1):
           if total > WINDOW and (not passed or failure_ages):
               break
           if passed and not failure_ages:
               streak += 1
           elif not passed:
               failure_ages.append(total)
       p_hat = 1.0 / (streak + 2.0)
       weighted_failures = 0.0
       for age in failure_ages:
           weighted_failures += GAMMA ** (age - 1)
           weighted_outcomes = (1.0 - GAMMA ** age) / (1.0 - GAMMA)
           suffix = 1.0 / (age + 2.0) + weighted_failures / (weighted_outcomes + 2.0)
           p_hat = max(p_hat, min(1.0, suffix))
       return p_hat


   def expected_runs(batch: int, p: float) -> float:
       if batch == 1:
           return 1.0
       q_half = (1.0 - p) ** (batch // 2)
       return 2.0 * expected_runs(batch // 2, p) + (1.0 - q_half - q_half * q_half)
   ```
