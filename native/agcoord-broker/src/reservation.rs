//! The single anti-starvation reservation of overflow-pool capacity.
//!
//! Placement is first fit, so smaller jobs could keep a wide job out of every pool for ever.
//! Once a queued row was promoted, or has waited `reserve_after`, the scheduler pins one
//! reservation for the first such row on one `(pool, shape)`: rows behind it may not take
//! what it needs there, while every other pool stays open to them.  There is never more than
//! one reservation, so a waiting row can never freeze several pools at once.
//!
//! The pin is kept in the spool.  The scheduler alone writes it, it survives an owner
//! replacement, and the processes that report queued rows read the very pin placement uses.
//! This machine's own capacity is never reserved; preemption serves starving rows there.

use crate::error::Result;
use crate::overflow::{Pool, PoolState};
use crate::placement::{ExecutionShape, compare_shape_rank};
use crate::store::{RunRecord, map_database_error, metadata, set_metadata};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

const METADATA_KEY: &str = "placement_reservation";

/// How long a row that was not promoted waits by default before it may hold a reservation.
/// Three times the default `preempt_after`, so preemption and other pools go first.
pub const DEFAULT_AFTER: Duration = Duration::from_secs(900);

/// What one waiting row holds on one pool.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Reservation {
    pub run_id: String,
    pub pool: String,
    pub shape: String,
    /// What the row will deduct from the pool's buckets on that shape.
    consume: BTreeMap<String, u64>,
    /// What it will reserve of the pool's daily budget; zero on a pool without one.
    cpu_seconds: u64,
    /// The row's place in the queue, always taken from the live row.
    order: (i64, i64),
}

impl Reservation {
    fn new(
        run: &RunRecord,
        pool: &Pool,
        shape: &ExecutionShape,
        demand: &BTreeMap<String, u64>,
    ) -> Self {
        Self {
            run_id: run.run_id.clone(),
            pool: pool.name.clone(),
            shape: shape.name.clone(),
            consume: shape.consume_for(demand, &pool.capacities),
            cpu_seconds: if pool.budget.is_some() {
                pool.shape_reservation(shape, demand)
            } else {
                0
            },
            order: run.queue_order(),
        }
    }

    /// Whether this reservation restricts `run` on `pool` at all: only rows behind its holder
    /// are restricted, and only on the pinned pool.
    pub fn restricts(&self, run: &RunRecord, pool: &Pool) -> bool {
        self.pool == pool.name && run.queue_order() > self.order
    }

    /// Whether deducting `consume` would leave the holder unable to fit: for some bucket both
    /// use, what is held now plus both deductions exceeds the capacity.
    pub fn conflicts(
        &self,
        consume: &BTreeMap<String, u64>,
        used: &BTreeMap<String, u64>,
        capacities: &BTreeMap<String, u64>,
    ) -> bool {
        self.consume.iter().any(|(bucket, reserved)| {
            let later = consume.get(bucket).copied().unwrap_or(0);
            *reserved > 0
                && later > 0
                && used
                    .get(bucket)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(*reserved)
                    .saturating_add(later)
                    > capacities.get(bucket).copied().unwrap_or(0)
        })
    }

    /// Whether charging `cpu_seconds` would leave the holder without the budget it needs.
    pub fn conflicts_with_budget(&self, cpu_seconds: u64, used: u64, budget: u64) -> bool {
        used.saturating_add(self.cpu_seconds)
            .saturating_add(cpu_seconds)
            > budget
    }

    fn to_value(&self) -> Value {
        json!({
            "run_id": self.run_id,
            "pool": self.pool,
            "shape": self.shape,
            "consume": self.consume,
            "cpu_seconds": self.cpu_seconds,
        })
    }

    /// The recorded pin of `value`, still without its holder's place in the queue.
    fn from_value(value: &Value) -> Option<Self> {
        let text = |name: &str| value.get(name)?.as_str().map(str::to_owned);
        Some(Self {
            run_id: text("run_id")?,
            pool: text("pool")?,
            shape: text("shape")?,
            consume: value
                .get("consume")?
                .as_object()?
                .iter()
                .map(|(bucket, units)| Some((bucket.clone(), units.as_u64()?)))
                .collect::<Option<_>>()?,
            cpu_seconds: value.get("cpu_seconds")?.as_u64()?,
            order: (0, 0),
        })
    }

    pub fn public(&self) -> Value {
        json!({"pool": self.pool, "shape": self.shape})
    }
}

/// The pinned reservation, while the row it was pinned for is still queued.
pub fn load(connection: &Connection, queued: &[RunRecord]) -> Result<Option<Reservation>> {
    let Some(mut pinned) = metadata(connection, METADATA_KEY)?
        .and_then(|text| serde_json::from_str(&text).ok())
        .and_then(|value| Reservation::from_value(&value))
    else {
        return Ok(None);
    };
    Ok(queued
        .iter()
        .find(|run| run.run_id == pinned.run_id)
        .map(|run| {
            pinned.order = run.queue_order();
            pinned
        }))
}

/// Record the reservation, or that there is none.  An unchanged pin writes nothing, so an
/// idle scheduler does not wake itself.
pub fn store(connection: &Connection, selected: Option<&Reservation>) -> Result<()> {
    let recorded = metadata(connection, METADATA_KEY)?;
    let wanted = selected.map(|reservation| reservation.to_value().to_string());
    if recorded == wanted {
        return Ok(());
    }
    match wanted {
        Some(text) => set_metadata(connection, METADATA_KEY, &text),
        None => connection
            .execute(
                "DELETE FROM coordinator_meta WHERE key = ?1",
                params![METADATA_KEY],
            )
            .map(|_| ())
            .map_err(map_database_error),
    }
}

/// One pool a row may use, with the row's claim there.
pub struct Candidate<'a> {
    pub pool: &'a Pool,
    pub state: &'a PoolState,
    pub demand: BTreeMap<String, u64>,
}

/// Where a waiting row's reservation goes.
#[derive(Debug, PartialEq)]
pub enum Target {
    /// The row can be placed now, so it needs no reservation.
    PlacesNow,
    /// No pool that is open to the row now could take it once running work drains.
    Nowhere,
    Pin(Reservation),
}

/// Choose the one `(pool, shape)` to reserve for `run`.
///
/// Every running placement ends by a known bound, so each shape has a worst-case time at
/// which its buckets are free.  The shape with the earliest such time wins, tie-broken by the
/// Score order `(cost, pool priority, shape order)`.  A pin that is still open to the row is
/// kept, because moving it would give away what has already drained for it.
pub fn choose(
    run: &RunRecord,
    candidates: &[Candidate<'_>],
    required_capabilities: &BTreeSet<String>,
    pinned: Option<&Reservation>,
) -> Target {
    let mut best: Option<(f64, usize, usize, &ExecutionShape, Reservation)> = None;
    let mut kept = None;
    for (priority, candidate) in candidates.iter().enumerate() {
        let Candidate {
            pool,
            state,
            demand,
        } = candidate;
        if !state.open() {
            continue;
        }
        for (order, shape) in pool.eligible_shapes(demand, required_capabilities) {
            if !state.budget_covers(pool, shape, demand) {
                continue;
            }
            let consume = shape.consume_for(demand, &pool.capacities);
            let Some(drained) = state.drains_in(&consume, &pool.capacities) else {
                continue;
            };
            if shape.fits_available(demand, &pool.capacities, &state.used) {
                return Target::PlacesNow;
            }
            let reservation = Reservation::new(run, pool, shape, demand);
            if pinned.is_some_and(|pinned| {
                pinned.run_id == run.run_id
                    && pinned.pool == pool.name
                    && pinned.shape == shape.name
            }) {
                kept = Some(reservation.clone());
            }
            let earlier = best.as_ref().is_none_or(
                |(best_drained, best_priority, best_order, best_shape, _)| {
                    drained
                        .total_cmp(best_drained)
                        .then_with(|| {
                            compare_shape_rank(
                                shape.cost,
                                priority,
                                order,
                                best_shape.cost,
                                *best_priority,
                                *best_order,
                            )
                        })
                        .is_lt()
                },
            );
            if earlier {
                best = Some((drained, priority, order, shape, reservation));
            }
        }
    }
    match kept.or(best.map(|(.., reservation)| reservation)) {
        Some(reservation) => Target::Pin(reservation),
        None => Target::Nowhere,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resources::initial_receipt;
    use std::path::PathBuf;

    fn units(entries: &[(&str, u64)]) -> BTreeMap<String, u64> {
        entries
            .iter()
            .map(|(name, units)| ((*name).to_owned(), *units))
            .collect()
    }

    fn queued(run_id: &str, sequence: i64) -> RunRecord {
        let resources = units(&[("cpu", 8), ("jobs", 1)]);
        RunRecord {
            sequence,
            run_id: run_id.to_owned(),
            status: "queued".to_owned(),
            kind: "check".to_owned(),
            phase: "queued".to_owned(),
            label: run_id.to_owned(),
            agent: "unnamed".to_owned(),
            repository_id: "repository".to_owned(),
            repository: "repository".to_owned(),
            worktree_id: "worktree".to_owned(),
            checkout: PathBuf::from("/"),
            branch: "branch".to_owned(),
            head_sha: None,
            barrier: false,
            resource_contract: json!({}),
            resource_receipt: initial_receipt(&resources),
            resource_state: BTreeMap::new(),
            resources,
            gate_run_id: None,
            publication_adapter: None,
            publication_request: None,
            failure_reason: None,
            gate_exit_status: None,
            reported_exit_status: None,
            caller_pid: 1,
            command: vec!["true".to_owned()],
            environment: BTreeMap::new(),
            created_at: "2026-01-01T00:00:00.000Z".to_owned(),
            started_at: None,
            finished_at: None,
            exit_status: None,
            worker_pid: None,
            worker_start_token: None,
            cancel_requested: false,
            cancellation_reason: None,
            promoted_at: None,
            promoted_seq: None,
            max_runtime: None,
        }
    }

    /// The catalog of docs/placement_csp.md: two CPU families, each with an 8-vCPU shape.
    fn pool(name: &str) -> Pool {
        let shape = |family: &str, cost: f64| {
            json!({
                "name": format!("{family}-standard-8"),
                "supply": {"cpu": 8, "memory": 32},
                "consume": {"cpu": 8, "jobs": 1, format!("family:{family}:cpu"): 8},
                "cost": cost,
            })
        };
        let pools = json!([{
            "name": name,
            "capacities": {
                "cpu": 32, "jobs": 4, "family:c3d:cpu": 16, "family:n2d:cpu": 8,
            },
            "shapes": [shape("c3d", 8.0), shape("n2d", 8.5)],
            "executor": ["executor"],
            "max_runtime": 3600,
        }]);
        crate::overflow::parse_pools(Some(&pools))
            .unwrap()
            .remove(0)
    }

    fn vm(family: &str, cpu: u64) -> BTreeMap<String, u64> {
        BTreeMap::from([
            ("cpu".to_owned(), cpu),
            ("jobs".to_owned(), 1),
            (format!("family:{family}:cpu"), cpu),
        ])
    }

    fn pin(run: &RunRecord, pools: &[(&Pool, &PoolState)], pinned: Option<&Reservation>) -> Target {
        let candidates: Vec<_> = pools
            .iter()
            .map(|(pool, state)| Candidate {
                pool,
                state,
                demand: units(&[("cpu", 8), ("memory", 24), ("jobs", 1)]),
            })
            .collect();
        choose(run, &candidates, &BTreeSet::new(), pinned)
    }

    fn at(target: &Target) -> (&str, &str) {
        match target {
            Target::Pin(reservation) => (&reservation.pool, &reservation.shape),
            other => panic!("expected a pin, got {other:?}"),
        }
    }

    #[test]
    fn the_shape_that_drains_first_is_pinned_and_the_pin_stays() {
        let run = queued("wide", 1);
        let (east, west) = (pool("east"), pool("west"));
        // `east` frees c3d after 1800 s and n2d after 2400 s; `west` frees n2d after 600 s.
        let slow = PoolState::with_releases(&[
            (1800.0, vm("c3d", 8)),
            (2000.0, vm("c3d", 8)),
            (2400.0, vm("n2d", 8)),
        ]);
        let fast = PoolState::with_releases(&[(600.0, vm("n2d", 8)), (3000.0, vm("c3d", 16))]);
        let first = pin(&run, &[(&east, &slow), (&west, &fast)], None);
        assert_eq!(at(&first), ("west", "n2d-standard-8"));

        // Later estimates favour `east`, but moving would give away what has drained.
        let Target::Pin(pinned) = first else {
            unreachable!()
        };
        let sooner = PoolState::with_releases(&[(10.0, vm("c3d", 16)), (2400.0, vm("n2d", 8))]);
        assert_eq!(
            at(&pin(
                &run,
                &[(&east, &sooner), (&west, &fast)],
                Some(&pinned)
            )),
            ("west", "n2d-standard-8")
        );
        // Another row does not inherit the pin, and a pool that closes loses it.
        assert_eq!(
            at(&pin(
                &queued("other", 2),
                &[(&east, &sooner), (&west, &fast)],
                Some(&pinned)
            )),
            ("east", "c3d-standard-8")
        );
        let closed = PoolState::with_releases(&[(600.0, vm("n2d", 8)), (3000.0, vm("c3d", 16))])
            .backing_off();
        assert_eq!(
            at(&pin(
                &run,
                &[(&east, &sooner), (&west, &closed)],
                Some(&pinned)
            )),
            ("east", "c3d-standard-8")
        );
        assert_eq!(pin(&run, &[(&west, &closed)], None), Target::Nowhere);
    }

    #[test]
    fn equal_drain_times_follow_score_order_and_a_row_that_fits_pins_nothing() {
        let run = queued("wide", 1);
        let (east, west) = (pool("east"), pool("west"));
        let full = PoolState::with_releases(&[(600.0, vm("c3d", 16)), (600.0, vm("n2d", 8))]);
        assert_eq!(
            at(&pin(&run, &[(&east, &full), (&west, &full)], None)),
            ("east", "c3d-standard-8")
        );
        let roomy = PoolState::with_releases(&[(600.0, vm("c3d", 16))]);
        assert_eq!(
            pin(&run, &[(&east, &full), (&west, &roomy)], None),
            Target::PlacesNow
        );
    }

    #[test]
    fn a_reservation_restricts_only_later_rows_in_its_buckets() {
        let east = pool("east");
        let full = PoolState::with_releases(&[(600.0, vm("c3d", 16))]);
        let holder = queued("wide", 5);
        let reservation = Reservation::new(&holder, &east, &east.shapes[0], &holder.resources);
        assert!(!reservation.restricts(&queued("earlier", 4), &east));
        assert!(!reservation.restricts(&holder, &east));
        assert!(reservation.restricts(&queued("later", 6), &east));
        assert!(!reservation.restricts(&queued("later", 6), &pool("west")));

        // c3d holds 16 of 16, so nothing more of it may go; 16 + 8 + 8 = 32 total CPUs still
        // fit, so the other family stays open.
        let conflicts = |used: &BTreeMap<String, u64>, consume: &BTreeMap<String, u64>| {
            reservation.conflicts(consume, used, &east.capacities)
        };
        assert!(conflicts(&full.used, &vm("c3d", 8)));
        assert!(!conflicts(&full.used, &vm("n2d", 8)));
        // Once one VM ends, the freed 8 vCPUs still belong to the holder.
        assert!(conflicts(&vm("c3d", 8), &vm("c3d", 8)));
        assert!(!conflicts(&BTreeMap::new(), &vm("c3d", 8)));

        assert!(!reservation.conflicts_with_budget(10, 0, 10));
        let reservation = Reservation {
            cpu_seconds: 36_000,
            ..reservation
        };
        assert!(reservation.conflicts_with_budget(18_001, 0, 54_000));
        assert!(!reservation.conflicts_with_budget(18_000, 0, 54_000));
    }

    #[test]
    fn a_recorded_pin_lasts_exactly_while_its_row_is_queued() {
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch("CREATE TABLE coordinator_meta (key TEXT PRIMARY KEY, value TEXT)")
            .unwrap();
        let east = pool("east");
        let holder = queued("wide", 5);
        let reservation = Reservation::new(&holder, &east, &east.shapes[0], &holder.resources);
        store(&connection, Some(&reservation)).unwrap();
        let changes = connection.total_changes();
        store(&connection, Some(&reservation)).unwrap();
        assert_eq!(connection.total_changes(), changes);
        assert_eq!(
            load(&connection, &[queued("other", 1), holder]).unwrap(),
            Some(reservation)
        );
        assert_eq!(load(&connection, &[queued("other", 1)]).unwrap(), None);
        store(&connection, None).unwrap();
        assert_eq!(metadata(&connection, METADATA_KEY).unwrap(), None);
        set_metadata(&connection, METADATA_KEY, "{not json").unwrap();
        assert_eq!(load(&connection, &[queued("wide", 5)]).unwrap(), None);
    }
}
