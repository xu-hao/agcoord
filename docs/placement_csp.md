# Constrained-placement CSP for local and overflow pools

This report explains the provider-neutral constrained-placement mechanism in
`agcoord-broker` (`native/agcoord-broker/src/placement.rs` and `overflow.rs`): what it
optimizes, what it trades away, how one mathematical model covers shared physical hosts and
discrete cloud machines alike, how to trace a placement decision by hand, and where the
model reaches its limits. For configuration syntax and operational procedures, see
[overflow pools in the coordinator contract](coordinator.md#overflow-pools).

## 1. Objective, tradeoffs, and assumptions

**Objective function** (the quantity to make as small as possible): for the first runnable
queued job `J` in queue order (`(promotion_tier, sequence)`), minimize the scalar selection
cost `cost(s)` (in configured cost units per placement, such as relative vCPU-hour price or
preference weight) across all currently feasible `(pool, shape)` pairs, while always
preferring `local` execution (`tier 0`) whenever `local` is allowed and can start `J` now,
and breaking ties deterministically by `(pool_priority, shape_order)`.

**What it trades away:**

1. **Online greedy head-of-line placement vs. multi-job batch lookahead:** `agcoord-broker`
   places each runnable job immediately onto its lowest-cost feasible `(pool, shape)` rather
   than holding jobs to solve a multi-job integer linear program. If a pool has one
   `c3d-standard-8` slot (`32 GiB` RAM, cost `8.0`) and one `n2d-highcpu-8` slot (`16 GiB`
   RAM, cost `8.2`) free, an arriving `(8 CPU, 12 GiB)` job takes `c3d-standard-8` to save
   `0.2` cost units, forcing a subsequent `(8 CPU, 28 GiB)` job to wait even though assigning
   the first job to `n2d-highcpu-8` would have run both concurrently for total cost `16.2`.
   Avoiding lookahead eliminates artificial holding latency on interactive agent checks and
   keeps every scheduling pass deterministic in `O(|queued| * |pools| * |shapes|)` time.
2. **Discrete shape rounding (internal slack) vs. shared-host fractional packing:** when an
   ephemeral VM pool offers only discrete machine sizes (for example `8` or `16` vCPUs), a
   job claiming `5` CPUs and `24 GiB` RAM is placed onto an `8`-vCPU shape and deducts all
   `8` provisioned vCPUs (`60%` more CPU quota and daily budget than the raw `5`-CPU claim).
   Charging the full `8` vCPUs trades away sub-VM packing in exchange for isolated per-VM
   memory (zero artificial cross-VM RAM ceiling) and exact alignment with what the cloud
   provider actually bills and counts against quota.

**Assumptions** (Section 5 returns to each one and names its safeguard):

1. **Additive independent bucket consumption:** active placements in pool `p` consume each
   named quota bucket `k` linearly without hidden cross-job interference below capacity `C_k`.
2. **Monotonic box supply per shape:** any job whose resource claims satisfy
   `r_d <= supply_d(s)` in every dimension `d` and whose required capabilities lie inside
   `capabilities(p, s)` can execute inside shape `s`.
3. **Exclusive known pool capacities between broker starts:** configured bucket limits `C_k`
   reflect capacity available to this broker rather than a quota silently drained by external
   workloads in the same cloud project or remote host.
4. **Bounded stage durations:** every placed job either enters `running` within
   `max_start_wait` (`S` seconds) and finishes within `max_runtime` (`R` seconds) or is
   stopped by the broker at that bound, so `u_cpu(s, r) * (S + R)` upper-bounds worst-case
   CPU-seconds consumed.
5. **Runtime-invariant shape cost ordering:** `cost(s)` ranks candidate shapes for a job
   without needing a per-shape runtime duration forecast (valid when candidate shapes run the
   job at similar wall-clock speed, or when the operator scales `cost(s)` by expected speed).

## 2. Terminology and notation

Every specialist term used in the placement engine is defined below with its plain
engineering meaning and a concrete numeric example.

| Term | Plain meaning | Concrete number |
| --- | --- | --- |
| Constraint satisfaction problem (CSP) | Choose values from a finite candidate domain that satisfy every hard rule before optimizing cost | Domain of `5` VM shapes pruned to `4` fitting shapes, then ranked by `cost` |
| Demand vector (`r`) and required capabilities (`Q_req`) | The minimum resources and capabilities one job needs simultaneously | `r = (cpu: 8, memory: 24 GiB, jobs: 1)`, `Q_req = {userns}` |
| Shape supply (`supply(s)`) | Per-job resource ceiling inside one execution shape instance | `c3d-standard-8` supplies `(cpu: 8, memory: 32 GiB, jobs: 1)` |
| Pool consumption (`u(s, r)`) | What placing `r` on shape `s` deducts from the pool's shared quota buckets | `u = {cpu: 8, family:c3d:cpu: 8, jobs: 1}` (`memory` deduction is `0`) |
| Linear capacity constraints (`C`) | Named scalar pool buckets whose summed active deductions cannot exceed `C_k` | Two `8`-vCPU `c3d` VMs use `8 + 8 = 16 <= C["family:c3d:cpu"] = 16` |
| Continuous vector packing | Pass-through consumption `u(r) = r` on one shared machine | Two `(4 CPU, 12 GiB)` jobs on a `(16 CPU, 64 GiB)` SSH host use `(8 CPU, 24 GiB)` |
| Discrete shape packing | Fixed-bucket consumption where each job occupies one whole shape from a catalog | A `(5 CPU, 24 GiB)` job occupies `c3d-standard-8` and consumes `8` vCPUs |
| Internal fragmentation (shape upsizing) | Provisioned units inside a discrete shape beyond what the job requested (`u_k(s, r) - r_k`) | `8` provisioned vCPUs minus `5` claimed CPUs = `3` unrequested vCPUs (`+60%`) |
| Filter/Score placement | Two-stage scheduler pass (as in Borg and Kubernetes): `Filter` removes infeasible `(pool, shape)` pairs; `Score` orders survivors | `Filter` drops `16 GiB` `c3d-highcpu-8`; `Score` picks `c3d-standard-8` (`8.0`) over `c3d-highcpu-16` (`12.0`) |
| Static unsatisfiability vs. dynamic blocking | No configured `(pool, shape)` can *ever* hold `(r, Q_req)` (refuse at once) vs. an eligible shape is temporarily full (wait in queue) | `memory = 128 GiB` > max `64 GiB` refuses immediately; `family:c3d:cpu` at `16/16` queues or falls back |

Keep one symbol per quantity throughout:

```text
p          An execution pool: "local" or an entry in config.json overflow_pools
C_p[k]     Total positive integer capacity of named bucket k in pool p
U_p[k]     Units of bucket k currently held by active placements in pool p
S_p        Ordered list of execution shapes configured (or synthesized) for pool p
s          One execution shape in S_p, with fields (name, supply, capabilities, consume, cost)
r[d]       Positive integer units of resource d demanded by job J
Q_req      Set of capability names required by job J
Q(p, s)    Effective capabilities of (p, s): capabilities(p) union capabilities(s) (with userns => bwrap)
u(s, r)[k] Units of pool bucket k consumed when job demand r is placed on shape s
S_wait     Pool max_start_wait in whole seconds (placement until running stage)
R_max      Pool max_runtime in whole seconds (running stage until completion)
B_p        Pool daily budget in CPU-seconds (3600 * budget.cpu_hours_per_day)
B_used     CPU-seconds already settled or reserved in pool p's current budget day
```

## 3. Step-by-step derivation

### Smallest case where a single-host continuous model fails

Consider one cloud VM-per-job pool (`cloud-batch`) where the cloud project grants up to `32`
total vCPUs (`16` in the `c3d` family and `16` in the `n2d` family) and up to `4` concurrent
VMs, and each `8`-vCPU standard VM (`c3d-standard-8`) comes with its own independent `32 GiB`
of RAM.

Under a naive single-host continuous model, the operator must write flat pool capacities
`capacities = {cpu: 32, memory: 32 GiB, jobs: 4}` (setting `memory: 32 GiB` so no single job
asks for a `64 GiB` VM that `8`-vCPU shapes cannot provide) and deduct raw `r` from
`capacities`. Two distinct defects appear immediately with just two jobs:

1. **False cross-VM memory exhaustion:** Job 1 and Job 2 each claim `(cpu: 8, memory: 24 GiB)`.
   Job 1 starts and leaves `32 - 24 = 8 GiB` in the fake shared `memory` counter. Job 2 checks
   `24 + 24 = 48 GiB > 32 GiB` and stalls in the queue, leaving `24` of `32` cloud vCPUs idle
   even though Job 2 would boot an independent VM with its own `32 GiB` of physical RAM. If
   the operator instead raises `capacities.memory` to `128 GiB` (`4 * 32 GiB`) and adds
   `max_claim.memory = 32 GiB`, a single `(cpu: 8, memory: 24 GiB)` job could still land on an
   `8`-vCPU high-CPU VM with only `16 GiB` RAM unless CPU and RAM are paired per shape.
2. **Quota and budget under-accounting on discrete rounding:** Suppose Job 1 and Job 2 each
   claim `(cpu: 5, memory: 24 GiB)` and the cloud provider has no `5`-vCPU machine, so each
   job boots an `8`-vCPU `c3d-standard-8` VM. Two active VMs consume `8 + 8 = 16` `c3d`
   vCPUs in the cloud provider, exhausting the `16`-vCPU `c3d` family quota. Naive raw-claim
   accounting deducts only `5 + 5 = 10` CPUs—thinking `6` CPUs remain—and places a third
   `5`-CPU job onto `c3d`, which hits provider quota exhaustion (`24 > 16`). Over a `1`-hour
   run, naive budget accounting also charges `5.0` CPU-hours instead of the `8.0` vCPU-hours
   actually billed (`37.5%` of real cloud spend goes uncounted).

### Separating per-job supply from pool bucket consumption

Both defects disappear as soon as we separate **what fits inside one execution unit**
(`supply(s)`) from **what one execution unit deducts from shared pool quotas** (`u(s, r)`).

First, a job with demand `(r, Q_req)` fits inside shape `s` of pool `p` if and only if every
demanded resource and capability is covered by that shape's envelope:

```text
fits_shape(p, s, r, Q_req)  <=>
    (for all (d, v) in r:  v <= effective_supply(s, d))
    AND (Q_req subseteq Q(p, s))
```

where `effective_supply(s, "jobs")` defaults to `1` on discrete fixed-consumption shapes
when `"jobs"` is omitted from `s.supply` (because one discrete VM or container task runs one
job).

Second, placing `r` on shape `s` produces a bucket consumption vector `u(s, r)` in one of two
modes:

```text
Pass-through mode (continuous shared host):
    u(s, r)[d]      = r[d]   for every resource d in r
    u(s, r)["jobs"] = r.get("jobs", 1)   (when "jobs" is a bucket in C_p)

Fixed mode (discrete machine or container tier):
    u(s, r)[k]      = s.consume[k]   for every bucket k in s.consume
    u(s, r)[k]      = 0              for every bucket k omitted from s.consume
```

**Why omitting a resource from `s.consume` must mean `0` pool deduction:** on an ephemeral
VM pool, `memory` and `tmpfs` exist inside `s.supply` (`32 GiB` and `16 GiB`) to bound a
single job's container, while `C_p` has no cross-VM `memory` bucket at all. Setting
`u(s, r)["memory"] = 0` lets four `24 GiB` jobs run concurrently on four `32 GiB` VMs while
still refusing a single `48 GiB` job that exceeds `32 GiB`.

### Static feasibility and linear bucket constraints

Shape `s` in pool `p` is **statically eligible** for `(r, Q_req)` when the job fits inside
`s` *and* `s`'s own consumption fits within an empty pool `C_p`:

```text
eligible(p, s, r, Q_req)  <=>
    fits_shape(p, s, r, Q_req)
    AND (for all (k, amount) in u(s, r):  amount <= C_p[k])
```

**What breaks without `amount <= C_p[k]` in static eligibility:** suppose an operator keeps a
shared shape catalog containing `c3d-standard-16` (`u["family:c3d:cpu"] = 16`) on a project
whose `C_p["family:c3d:cpu"]` was granted only `8` vCPUs (with no `16`-vCPU fallback family).
A `16`-CPU job satisfies `r["cpu"] = 16 <= supply["cpu"] = 16`, so without checking
`u <= C_p` at submission the broker would accept the job and hold it in `queued` forever
because `U_p["family:c3d:cpu"] + 16 <= 8` can never become true.

At runtime, given active placements `active(p)` holding summed bucket allocations

```text
U_p[k] = sum_{j in active(p)} u_j[k]
```

shape `s` is **bucket-feasible right now** when adding `u(s, r)` respects every linear
capacity constraint of pool `p`:

```text
bucket_feasible(p, s, r, Q_req, U_p)  <=>
    eligible(p, s, r, Q_req)
    AND (for all (k, amount) in u(s, r):  U_p[k] + amount <= C_p[k])
```

### Real-shape daily budget constraint and stage reconciliation

When pool `p` configures `budget.cpu_hours_per_day` (`B_p` CPU-seconds), CPU-time charges use
the chosen shape's **provisioned CPUs** `v(s, r) = u(s, r).get("cpu", 0)`, never raw
`r["cpu"]`:

```text
1. At placement (t = t_placed):
   reserve_placed(p, s, r) = v(s, r) * (S_wait + R_max)
   Budget admission requires:  B_used + reserve_placed(p, s, r) <= B_p

2. At executor "running" report (t = t_running):
   held_startup = floor((t_running - t_placed) in seconds) + 1
   reserve_running = min(reserve_placed, v(s, r) * (held_startup + R_max))

3. At terminal settlement (t = t_settled):
   held_total = floor((t_settled - t_placed) in seconds) + 1
   settled_charge = min(current_reservation, v(s, r) * held_total)
   (or 0 CPU-seconds when requeued / settled after an unstarted pre-start exit 123)
```

**Why each term in the budget lifecycle is required:**

- **Why `v(s, r)` instead of `r["cpu"]`:** for `r["cpu"] = 5` on `c3d-standard-8` (`v = 8`)
  with `S_wait = 900` s and `R_max = 3600` s, real worst-case usage is
  `8 * 4500 = 36,000` CPU-seconds (`10.0` CPU-hours). Using `r["cpu"] = 5` reserves only
  `22,500` CPU-seconds (`6.25` CPU-hours), allowing two concurrent placements (`20.0` real
  CPU-hours) to breach a `15.0` CPU-hour daily cap by `5.0` CPU-hours.
- **Why `S_wait` is included at placement and tightened at `running`:** image push and VM
  provisioning hold the placement before user code starts. Omitting `S_wait = 900` s on a
  `16`-vCPU VM under-reserves by `16 * 900 = 14,400` CPU-seconds (`4.0` CPU-hours); lowering
  the reservation once `running` arrives after `120` s returns `16 * (900 - 121) = 12,464`
  CPU-seconds (`3.462` CPU-hours) immediately to other waiting jobs.
- **Why `+ 1` second in `floor(...) + 1`:** SQLite timestamp subtraction truncates fractional
  seconds on integer conversion; adding `1` whole second guarantees the settled integer
  charge is a sound upper bound on sub-second elapsed time and never exceeds the reservation.

### Filter/Score selection and backward-compatible host synthesis

Putting the pieces together, placement runs as an exact two-phase **Filter/Score** pass:

1. **Local tier (`tier 0`):** `local` is modeled as a `PlacementPool` with `C_local` equal to
   machine `capacities` and one synthesized `"host"` pass-through shape (`cost = 0.0`). If
   `local` is allowed for `J` and feasible now (with no lane, gate-tree, local-image, or
   preemption blocker), `J` starts locally at once.
2. **Overflow tier (`tier 1`):** when `J` is blocked locally only by machine capacity,
   runtime selector, capability, local-image preparation, or an active preemption hold, the
   broker filters all `(p, s)` across non-excluded allowed `overflow_pools` where `J` has
   waited `p.wait_threshold`, `p` is neither unavailable nor in capacity backoff,
   `bucket_feasible(p, s, r_p, Q_req, U_p)` holds, and `s` fits remaining budget `B_p - B_used`.
   Among all surviving `(p, s)` pairs, `Score` selects the minimum under the strict total
   order:

```text
rank(p, s) = (s.cost, pool_priority(p), shape_order(p, s))
```

where `pool_priority(p)` is `p`'s `0`-based index in `overflow_pools` and `shape_order(p, s)`
is `s`'s `0`-based index in `p.shapes`.

**Exact backward compatibility:** when an entry in `overflow_pools` (or `local`) omits
`shapes`, `agcoord-broker` synthesizes a single `"host"` shape:

```text
name         = "host"
supply[k]    = min(C_p[k], max_claim.get(k, C_p[k]))   for every k in C_p
capabilities = {}
consume      = "pass-through"   (u("host", r) = r with jobs defaulted to 1)
cost         = 0.0
```

Because every synthesized `"host"` shape has `cost = 0.0` and `shape_order = 0`,
`rank(p, "host") = (0.0, pool_priority(p), 0)`, which reduces identically to first-fit
selection in configured `overflow_pools` order with raw-claim deductions.

### Specializations across execution backends

One provider-neutral solver in `placement.rs` expresses every target without cloud-specific
code inside the broker:

| Target | Pool buckets `C_p` | Shapes `S_p` | `supply(s)` | `u(s, r)` |
| --- | --- | --- | --- | --- |
| `local` | `{cpu, memory, tmpfs, tmpfs_inodes, jobs}` | Synthesized `["host"]` | `C_local` | Pass-through `r` (`jobs=1`) |
| `overflow-ssh` (single remote host) | `{cpu, memory, tmpfs, tmpfs_inodes, jobs}` | Synthesized `["host"]` | `min(C_p, max_claim)` | Pass-through `r` (`jobs=1`) |
| `overflow-gcp-batch` (ephemeral VM per job) | `{cpu, jobs, family:<series>:cpu}` + `budget` | Discrete VM catalog (`c3d-standard-8`, `n2d-standard-8`, ...) | `(s.vcpus, s.memory, s.disk, ...)` | `{cpu: s.vcpus, family:<series>:cpu: s.vcpus, jobs: 1}` (`memory: 0`) |
| `overflow-gcp-run` (discrete container tiers) | `{cpu, memory, jobs}` + optional `budget` | Valid `(cpu, memory)` tiers (`tier-2c-4g`, `tier-4c-16g`, ...) | `(s.cpu, s.memory)` | `{cpu: s.cpu, memory: s.memory, jobs: 1}` |
| Multi-node shared fleet (`M` hosts) | `{node:m:cpu, node:m:memory, node:m:jobs, jobs}` | One shape `"node-m"` per host `m` | Host `m`'s limits | Fixed or per-node buckets without cross-node sum errors |

## 4. Worked scenarios and corner cases

All scenarios below use the `cloud-batch` pool catalog verified by
`placement::tests` and `scheduler.rs`:

- **Buckets `C`:** `cpu = 32`, `jobs = 4`, `family:c3d:cpu = 16`, `family:n2d:cpu = 16`
  (no shared `memory` bucket).
- **Bounds and budget:** `max_start_wait = 900` s, `max_runtime = 3600` s,
  `budget.cpu_hours_per_day = 15.0` (`54,000` CPU-seconds) in budget scenarios and `100.0`
  (`360,000` CPU-seconds) in multi-VM throughput scenarios.
- **Shapes `S` (in order):**
  1. `c3d-highcpu-8`: `supply = (8 CPU, 16 GiB)`, `consume = {cpu: 8, family:c3d:cpu: 8, jobs: 1}`, `cost = 6.0`
  2. `c3d-standard-8`: `supply = (8 CPU, 32 GiB)`, `consume = {cpu: 8, family:c3d:cpu: 8, jobs: 1}`, `cost = 8.0`
  3. `n2d-standard-8`: `supply = (8 CPU, 32 GiB)`, `consume = {cpu: 8, family:n2d:cpu: 8, jobs: 1}`, `cost = 8.5`
  4. `c3d-highcpu-16`: `supply = (16 CPU, 32 GiB)`, `consume = {cpu: 16, family:c3d:cpu: 16, jobs: 1}`, `cost = 12.0`
  5. `c3d-standard-16`: `supply = (16 CPU, 64 GiB)`, `consume = {cpu: 16, family:c3d:cpu: 16, jobs: 1}`, `cost = 16.0`

### Cold start and backward-compatible continuous host

With no history and `shapes` omitted on an SSH pool (`capacities = {cpu: 32, memory: 64 GiB, jobs: 4}`,
`max_claim = {cpu: 16}`), the broker synthesizes `"host"` at startup (`supply = {cpu: 16, memory: 64 GiB, jobs: 4}`,
`cost = 0.0`). No warm-up samples are needed: the first overflow job claiming `(12 CPU, 24 GiB)`
places immediately with `placement_shape = "host"` and `AGCOORD_PLACEMENT_SHAPE=host`,
leaving `(20 CPU, 40 GiB, 3 jobs)` free.

### Healthy steady operation and zero shared RAM deduction

Two jobs `J1` and `J2`, each claiming `r = (cpu: 8, memory: 24 GiB, jobs: 1)`, arrive while
`local` (`2` CPUs) cannot hold them:

| Step | Candidate shapes passing `r <= supply(s)` | Shapes passing `U + u <= C` | Chosen shape (`min cost`) | Pool `allocations` after step |
| --- | --- | --- | --- | --- |
| `J1` arrives (`U = 0`) | `c3d-standard-8` (`8.0`), `n2d-standard-8` (`8.5`), `c3d-highcpu-16` (`12.0`), `c3d-standard-16` (`16.0`) (`c3d-highcpu-8` filtered out: `24 > 16 GiB`) | All `4` eligible shapes | `c3d-standard-8` (`cost = 8.0`) | `cpu: 8, family:c3d:cpu: 8, family:n2d:cpu: 0, jobs: 1` |
| `J2` arrives (`J1` active) | Same `4` shapes | `c3d-standard-8` (`8+8 <= 16`) and `n2d-standard-8` (`0+8 <= 16`); `16`-vCPU `c3d` shapes filtered out (`8+16 > 16`) | `c3d-standard-8` (`cost = 8.0`) | `cpu: 16, family:c3d:cpu: 16, family:n2d:cpu: 0, jobs: 2` |

Both `24 GiB` jobs run simultaneously (`48 GiB` total container memory across two isolated
`32 GiB` VMs) because `consume` omits `memory`.

### Shape upsizing and real-shape budget lifecycle (`15.0` CPU-hour daily budget)

Now set `budget.cpu_hours_per_day = 15.0` (`54,000` CPU-seconds). `J1` and `J2` each claim
`r = (cpu: 5, memory: 24 GiB, jobs: 1)`:

| Event | Clock `t` | Provisioned `v` | `J1` budget charge / reservation | Remaining budget | Effect on `J2` (`5 CPU, 24 GiB`) |
| --- | --- | --- | --- | --- | --- |
| `J1` placed on `c3d-standard-8` | `0` s | `8` vCPUs (upsized from `5`) | `8 * (900 + 3600) = 36,000` CPU-s (`10.0` CPU-h) | `18,000` CPU-s (`5.0` CPU-h) | Blocked with `budget:cloud-batch` (`10.0 > 5.0` CPU-h); naive `5`-CPU accounting (`6.25 + 6.25 = 12.5 <= 15.0`) would have over-admitted `20.0` real CPU-h |
| `J1` reports `running` | `120` s | `8` vCPUs | `8 * (121 + 3600) = 29,768` CPU-s (`8.269` CPU-h) | `24,232` CPU-s (`6.731` CPU-h) | Still waits (`10.0 > 6.731` CPU-h) |
| `J1` finishes (`passed`) | `1800` s | `8` vCPUs | Settled at `8 * 1801 = 14,408` CPU-s (`4.002` CPU-h) | `39,592` CPU-s (`10.998` CPU-h) | Immediately placed on `c3d-standard-8` (`10.0 <= 10.998` CPU-h) |

### Family exhaustion (sudden onset) and recovery

On the `100.0` CPU-hour pool, observe how the decision flips when `family:c3d:cpu` saturates
and recovers when a `c3d` VM exits:

| Event | Active `c3d` vCPUs | Active `n2d` vCPUs | Total `cpu` | Decision for next `(8 CPU, 24 GiB)` job |
| --- | --- | --- | --- | --- |
| Start (`0` running) | `0 / 16` | `0 / 16` | `0 / 32` | Places on `c3d-standard-8` (`cost = 8.0`) |
| `1` running (`J1` on `c3d`) | `8 / 16` | `0 / 16` | `8 / 32` | Places on `c3d-standard-8` (`cost = 8.0`) |
| `2` running (`J1, J2` on `c3d`) — **family full** | `16 / 16` | `0 / 16` | `16 / 32` | **Flips** to `n2d-standard-8` (`cost = 8.5`) |
| `3` running (`J1, J2` on `c3d`; `J3` on `n2d`) | `16 / 16` | `8 / 16` | `24 / 32` | Places on `n2d-standard-8` (`cost = 8.5`) |
| `J1` finishes — **recovery** (`1` good completion frees `8` `c3d` vCPUs) | `8 / 16` | `8 / 16` | `16 / 32` | **Recovers** immediately to `c3d-standard-8` (`cost = 8.0`) |

### Serverless discrete container tiers (`overflow-gcp-run`)

On a serverless container pool with regional buckets `C = {cpu: 16, memory: 64 GiB, jobs: 8}`
and discrete valid `(cpu, memory)` shapes `tier-2c-4g` (`cost = 2.0`), `tier-4c-8g` (`4.0`),
`tier-4c-16g` (`4.5`), and `tier-8c-32g` (`9.0`), a job claiming `(2 CPU, 12 GiB)` cannot run
on a `2`-vCPU container (whose tier caps memory at `4 GiB`). `Filter` eliminates `tier-2c-4g`
and `tier-4c-8g`; `Score` selects `tier-4c-16g` (`cost = 4.5`) and deducts
`{cpu: 4, memory: 16 GiB, jobs: 1}` from the shared regional quota.

### Repeated stockout noise, executor fallback reconciliation, and non-flapping stability

Because `cost(s)`, `pool_priority`, and `shape_order` are static configuration constants and
bucket counts change only on discrete placement, pre-`running` fallback reconciliation, and
completion commits, `Score` never oscillates or flaps on steady workloads.

Operators generate discrete GCP Batch shape catalogs without hand-typing machine sizes via
`agc overflow-gcp-batch shapes`, which reads `overflow_gcp_machines.py` and emits provider-neutral
`{"name", "supply", "consume", "cost"}` objects while keeping `agcoord-broker` free of
cloud-specific logic:

```bash
agc overflow-gcp-batch shapes \
  --machine-family c3d-standard \
  --machine-family n2d-standard \
  --spot \
  --max-cpu 16 \
  --max-memory 64G
```

For example, the `8`-vCPU and `16`-vCPU Spot shapes emitted by that command are:

```json
[
  {
    "name": "c3d-standard-8",
    "supply": {"cpu": 8, "memory": 34359738368},
    "consume": {"cpu": 8, "family:c3d:cpu": 8, "jobs": 1},
    "cost": 3.2
  },
  {
    "name": "c3d-standard-16",
    "supply": {"cpu": 16, "memory": 68719476736},
    "consume": {"cpu": 16, "family:c3d:cpu": 16, "jobs": 1},
    "cost": 6.4
  },
  {
    "name": "n2d-standard-8",
    "supply": {"cpu": 8, "memory": 34359738368},
    "consume": {"cpu": 8, "family:n2d:cpu": 8, "jobs": 1},
    "cost": 2.72
  },
  {
    "name": "n2d-standard-16",
    "supply": {"cpu": 16, "memory": 68719476736},
    "consume": {"cpu": 16, "family:n2d:cpu": 16, "jobs": 1},
    "cost": 5.44
  }
]
```

When the broker places a `(5 CPU, 24 GiB)` job onto `c3d-standard-8` (`max_start_wait = 900` s,
`max_runtime = 3600` s, `budget.cpu_hours_per_day = 30.0`), it passes
`AGCOORD_PLACEMENT_SHAPE=c3d-standard-8` to `agc overflow-gcp-batch`, which tries
`c3d-standard-8` first ahead of any configured `--machine-family` / `--machine-type` fallbacks.
If an external zone stockout prevents `c3d-standard-8` (and `n2d-standard-8`) from starting and
the executor cancels the unstarted job and launches `n2d-standard-16` instead, the executor
reports `--stage submitted --shape n2d-standard-16`, and the broker reconciles buckets and
budget by opaque shape name against the pool's declared `shapes` catalog:

| Lifecycle step | Recorded `placement_shape` | Pool `allocations` | Provisioned `v` | Budget reservation / settled charge |
| --- | --- | --- | --- | --- |
| Initial placement (`t = 0` s) | `c3d-standard-8` | `cpu: 8, family:c3d:cpu: 8, family:n2d:cpu: 0, jobs: 1` | `8` vCPUs | `8 * (900 + 3600) = 36,000` CPU-s (`10.0` CPU-h reserved) |
| Fallback `submitted --shape n2d-standard-16` | `n2d-standard-16` | `cpu: 16, family:c3d:cpu: 0, family:n2d:cpu: 16, jobs: 1` | `16` vCPUs | `16 * (900 + 3600) = 72,000` CPU-s (`20.0` CPU-h reserved) |
| `running` report (`t = 120` s) | `n2d-standard-16` | `cpu: 16, family:c3d:cpu: 0, family:n2d:cpu: 16, jobs: 1` | `16` vCPUs | `16 * (121 + 3600) = 59,536` CPU-s (`16.538` CPU-h reserved) |
| Terminal settlement (`t = 1800` s) | `n2d-standard-16` | `cpu: 0, family:c3d:cpu: 0, family:n2d:cpu: 0, jobs: 0` | `16` vCPUs | `16 * 1801 = 28,816` CPU-s (`8.004` CPU-h settled) |

Once `running` has been recorded, the placement shape is frozen (`broker-overflow-stage-invalid`
on any post-`running` shape change). When a cloud zone suffers complete stockouts across every
configured candidate (the provider accepts `submitted` jobs, then fails to supply a VM within
`max_start_wait`), the broker requeues the job at its original sequence without charging
CPU-seconds or burning its `3` pre-start returns, and places the pool into exponential
`capacity_backoff` (`300` s, `600` s, `1200` s, capped at `1800` s), routing waiting jobs to
the next feasible pool until a placement reports `running`.

### When the mechanism must NOT place or queue

| Input case | Why acting or queueing would be wrong | Broker behavior |
| --- | --- | --- |
| Single resource exceeds every shape: `(cpu: 4, memory: 128 GiB)` (`max supply = 64 GiB`) | No shape can ever satisfy `128 GiB`; queueing would hang forever | Refuses at submission (`broker-resource-unavailable`) naming `memory=137438953472` and ceiling `68719476736` |
| Split vector mismatch: `(16 CPU, 64 GiB)` across shapes `(16 CPU, 16 GiB)` and `(8 CPU, 64 GiB)` | Each dimension fits *some* shape, yet no *single* shape supplies both together | Refuses at submission naming the combined demand vector `(cpu=16, jobs=1, memory=68719476736)` |
| Upsized shape exceeds whole daily budget: `(12 CPU, 48 GiB)` on `15.0` CPU-h pool | Only `c3d-standard-16` fits, reserving `16 * 4500 s = 20.0` CPU-h `> 15.0` CPU-h (even though raw `12 * 1.25 = 15.0` CPU-h looks sufficient) | Refuses at submission naming `shape c3d-standard-16 reserves 20 CPU-hours` |
| `local` is idle and satisfies `(r, Q_req)` | Sending the job to an overflow pool would pay remote startup latency and cloud budget needlessly | Runs on `local` (`pool = null`, `placement_shape = null`, `AGCOORD_PLACEMENT_SHAPE` unset) |
| Active repository `land` barrier or unelapsed `wait_threshold` | Overflowing around a same-worktree `land` barrier would violate repository isolation | Keeps the job queued locally; `overflow_constraints` returns `None` until non-capacity blockers clear |
| Incompatible `land` batch follower requiring capability `gpu` when leader was placed on `c3d-standard-8` (no `gpu`) | Running the follower's gate inside the leader's already-placed `c3d-standard-8` shape would violate `Q_req` | `Pool::runtime_for_shape` scopes batching to `c3d-standard-8` and excludes the follower (`resource envelope differs`) |

### Comparison with the single-host continuous alternative

| Workload on `cloud-batch` (`32` CPU, `16` `c3d` + `16` `n2d`, `15` CPU-h budget) | Single-host continuous model (`capacities.memory = 32 GiB`, raw `claim.cpu`) | Unified CSP placement (`placement.rs`) |
| --- | --- | --- |
| Two concurrent `(8 CPU, 24 GiB)` jobs (with `100` CPU-h budget) | `1` runs, `1` stalls falsely (`48 > 32 GiB` fake shared RAM) | Both run concurrently on two `c3d-standard-8` VMs (`0` shared RAM deducted) |
| Three concurrent `(8 CPU, 24 GiB)` jobs across `c3d` (`16` cap) + `n2d` (`16` cap) | Cannot express per-family `16`-CPU caps; `3rd` job hits `c3d` provider error | `2` run on `c3d-standard-8`, `3rd` automatically falls back to `n2d-standard-8` |
| Two `(5 CPU, 24 GiB)` jobs under `15.0` CPU-h daily budget | Over-admits both (`6.25 + 6.25 = 12.5 <= 15.0`), actually reserving `20.0` vCPU-h | Admits first (`10.0` CPU-h reserved for `8` vCPUs), holds second until settlement frees budget |
| One `(12 CPU, 48 GiB)` job under `15.0` CPU-h daily budget | Accepts (`12 * 1.25 = 15.0 <= 15.0`) and overruns `16`-vCPU VM budget (`20.0` CPU-h) | Refuses immediately at submission (`20 > 15` CPU-h) |

## 5. Model limits and safeguards

Every assumption in Section 1 can be violated in production. The table below states what goes
wrong when reality breaks each assumption and which mechanism bounds the blast radius.

| Broken assumption | What goes wrong | Safeguard, default, and worst-case bound |
| --- | --- | --- |
| 1. Shared buckets have non-linear contention (for example host page-cache or I/O thrash on `local` / SSH below nominal `C_k`) | Admitted jobs slow down or hit host-wide memory pressure even though `sum u_k <= C_k` | Local cgroup-v2 hard enforcement (`memory.max`, `cpu.max`, `io.max`), `OOMScoreAdjust` separation (`host-oom` vs `memory-oom`), and per-run `max_runtime` (default `3600` s check, `10800` s gate) |
| 2. A job fits `r <= supply(s)` on paper, yet learned claims underestimated its true memory peak | Job hits container OOM inside the chosen smaller shape | `claims::retry` records the peak, discards the reduced learned envelope, and requeues the job at most **once** at its full submitted ceiling (selecting a larger shape on retry) |
| 3. External cloud workloads or zone stockouts drain provider quota not visible in `C_p` | Placed executor submits a VM shape that stays `QUEUED` or is rejected before start | `max_start_wait` (default `900` s) stops unstarted placements; post-`submitted` timeouts trigger pool `capacity_backoff` (`probe_after = 300` s doubling to `1800` s max); pre-`submitted` exit `123` excludes that pool for the run (`MAX_UNSTARTED_RETURNS = 3`) and trips the pool breaker after `failure_threshold = 3` failures |
| 4. Greedy online selection lets small jobs ahead or behind delay a wide job, or claim an asymmetric shape slot | A wide job can wait while smaller backfilling jobs cycle through shared buckets | Local starving rows preempt younger checks after `preempt_after` (default `300` s, or `0` s when promoted via `agc promote <run-id>` or `land`). Cross-pool single-target anti-starvation reservations are tracked separately so head jobs never freeze unrelated pools |
| 5. Candidate VM families run at different clock speeds while `cost(s)` reflects only hourly price | A shape with `5%` lower hourly price that runs `25%` slower costs `19%` more total dollars and wall time | Nothing inside `placement.rs` measures per-family speed automatically; operators can set `cost(s) = hourly_price / relative_speed`, and `max_runtime` bounds total wall time on any slow family |

## 6. Verification

Every table, shape selection, bucket deduction, fallback reconciliation, catalog generation,
and budget reservation/settlement figure in this report is exercised against the Rust and Python
implementations by `native/agcoord-broker/src/placement.rs`,
`native/agcoord-broker/src/overflow.rs`, `native/agcoord-broker/tests/scheduler.rs`, and
`tests/test_overflow_gcp_batch.py`. Recompute and verify them through the coordinator with:

```bash
agc run \
  --label "verify CSP placement unit, scheduler, and GCP Batch shape tests" \
  --resource cpu=4 \
  --resource memory=8589934592 \
  -- sh -c 'cargo test --locked -p agcoord-broker --bin agcoord-broker placement::tests -- --test-threads=1 \
    && cargo test --locked -p agcoord-broker --bin agcoord-broker fallback_shape_report_reconciles -- --test-threads=1 \
    && cargo test --locked -p agcoord-broker --test scheduler csp_placement_ -- --test-threads=1 \
    && cargo test --locked -p agcoord-broker --test scheduler omitted_shapes_pass_host_placement_shape -- --test-threads=1 \
    && python -m pytest -q tests/test_overflow_gcp_batch.py -k "placement_shape or shapes_subcommand"'
```

And build the documentation site with warnings treated as errors:

```bash
python scripts/check-docs
```
