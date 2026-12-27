//! Provider-neutral constrained-placement CSP for local and overflow execution pools.
//!
//! Every execution target—`local`, a shared SSH host, an ephemeral VM-per-job pool, a
//! discrete serverless container tier, or a multi-node fleet—is represented by the same
//! structure:
//!
//! - Named scalar quota buckets `C` (`bucket -> positive capacity`), representing linear
//!   pool-wide capacity constraints `sum_{j in active} u_k(j) <= C_k`.
//! - Base pool capabilities (`userns`, `bwrap`, `kvm`, ...).
//! - An ordered list of execution shapes `S`, where each shape `s` defines:
//!   - `name`: stable identifier (`"host"` for synthesized continuous pass-through shapes).
//!   - `supply`: per-job maximum resource envelope (`r <= supply(s)`).
//!   - `capabilities`: optional extra capabilities supplied specifically by shape `s`.
//!   - `consume`: what placing demand `r` on shape `s` deducts from pool buckets `C`
//!     (either fixed discrete bucket amounts or continuous pass-through `r` + `jobs = 1`).
//!   - `cost`: non-negative numeric selection cost, tie-broken deterministically by
//!     `(pool_priority, shape_order)`.

use crate::error::{AppError, Result};
use crate::overflow::{BWRAP_CAPABILITY, USERNS_CAPABILITY, parse_capabilities_field};
use crate::resources::name_valid;
use serde_json::{Map, Value, json};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

/// Identifier of the synthesized continuous pass-through shape when `shapes` is omitted.
pub const HOST_SHAPE: &str = "host";

/// Environment variable passed to placed overflow executors naming the chosen shape.
pub const PLACEMENT_SHAPE_ENV: &str = "AGCOORD_PLACEMENT_SHAPE";

/// Standard concurrency bucket counting active admitted jobs.
pub const JOBS_BUCKET: &str = "jobs";

/// Keyword selecting continuous pass-through consumption in explicit shape declarations.
pub const PASS_THROUGH_CONSUME: &str = "pass-through";

fn config_error(message: impl Into<String>) -> AppError {
    AppError::new("broker-config-invalid", message)
}

/// How placing a job with demand vector `r` on an execution shape deducts from pool buckets `C`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConsumeMode {
    /// Continuous shared-host pass-through: deducts `r` directly (defaulting `jobs` to `1`
    /// whenever the pool tracks a `jobs` bucket and `r` omitted `jobs`).
    PassThrough,
    /// Discrete shape consumption: deducts fixed bucket quantities regardless of how much
    /// slack remains inside the shape; buckets omitted from the map have zero deduction.
    Fixed(BTreeMap<String, u64>),
}

/// One feasible execution envelope offered by a pool.
#[derive(Clone, Debug, PartialEq)]
pub struct ExecutionShape {
    pub name: String,
    pub supply: BTreeMap<String, u64>,
    pub capabilities: BTreeSet<String>,
    pub consume: ConsumeMode,
    pub cost: f64,
}

impl ExecutionShape {
    /// Synthesize the single continuous pass-through `"host"` shape for a pool (or `local`)
    /// that omits explicit `shapes`: `supply` is `capacities` bounded by `max_claim`,
    /// `consume` is pass-through (`r` + `jobs = 1`), and `cost` is `0.0`.
    pub fn host(capacities: &BTreeMap<String, u64>, max_claim: &BTreeMap<String, u64>) -> Self {
        let supply = capacities
            .iter()
            .map(|(resource, &capacity)| {
                let bound = max_claim
                    .get(resource)
                    .copied()
                    .map_or(capacity, |limit| limit.min(capacity));
                (resource.clone(), bound)
            })
            .collect();
        Self {
            name: HOST_SHAPE.to_owned(),
            supply,
            capabilities: BTreeSet::new(),
            consume: ConsumeMode::PassThrough,
            cost: 0.0,
        }
    }

    pub fn parse(
        value: &Value,
        pool_name: &str,
        capacities: &BTreeMap<String, u64>,
    ) -> Result<Self> {
        let object = value.as_object().ok_or_else(|| {
            config_error(format!(
                "overflow pool {pool_name} shape entry must be an object"
            ))
        })?;
        let allowed = ["name", "supply", "consume", "cost", "capabilities"];
        if let Some(unknown) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
            return Err(config_error(format!(
                "overflow pool {pool_name} shape has unknown key {unknown}"
            )));
        }
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| name_valid(name))
            .ok_or_else(|| {
                config_error(format!(
                    "overflow pool {pool_name} shape name is missing or invalid"
                ))
            })?
            .to_owned();
        let supply = object
            .get("supply")
            .and_then(Value::as_object)
            .filter(|supply| !supply.is_empty())
            .ok_or_else(|| {
                config_error(format!(
                    "overflow pool {pool_name} shape {name} requires a non-empty supply object"
                ))
            })?
            .iter()
            .map(|(resource, units)| {
                let units = units
                    .as_u64()
                    .filter(|units| *units > 0 && *units <= i64::MAX as u64)
                    .filter(|_| name_valid(resource))
                    .ok_or_else(|| {
                        config_error(format!(
                            "overflow pool {pool_name} shape {name} supply {resource} must be a \
                             positive integer"
                        ))
                    })?;
                Ok((resource.clone(), units))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let consume_raw = object.get("consume").ok_or_else(|| {
            config_error(format!(
                "overflow pool {pool_name} shape {name} requires consume"
            ))
        })?;
        let consume = if consume_raw.as_str() == Some(PASS_THROUGH_CONSUME) {
            if let Some(unbacked) = supply
                .keys()
                .find(|resource| !capacities.contains_key(*resource))
            {
                return Err(config_error(format!(
                    "overflow pool {pool_name} shape {name} pass-through supply {unbacked} \
                     references unknown capacity bucket"
                )));
            }
            ConsumeMode::PassThrough
        } else if let Some(mapping) = consume_raw.as_object() {
            if mapping.is_empty() {
                return Err(config_error(format!(
                    "overflow pool {pool_name} shape {name} consume must not be empty"
                )));
            }
            let mut fixed = BTreeMap::new();
            for (bucket, units) in mapping {
                if !name_valid(bucket) {
                    return Err(config_error(format!(
                        "overflow pool {pool_name} shape {name} consume bucket {bucket} is invalid"
                    )));
                }
                if !capacities.contains_key(bucket) {
                    return Err(config_error(format!(
                        "overflow pool {pool_name} shape {name} consume references unknown \
                         capacity bucket {bucket}"
                    )));
                }
                let units = units
                    .as_u64()
                    .filter(|units| *units > 0 && *units <= i64::MAX as u64)
                    .ok_or_else(|| {
                        config_error(format!(
                            "overflow pool {pool_name} shape {name} consume {bucket} must be a \
                             positive integer"
                        ))
                    })?;
                fixed.insert(bucket.clone(), units);
            }
            ConsumeMode::Fixed(fixed)
        } else {
            return Err(config_error(format!(
                "overflow pool {pool_name} shape {name} consume must be a bucket object or \
                 \"{PASS_THROUGH_CONSUME}\""
            )));
        };
        let cost = object
            .get("cost")
            .and_then(Value::as_f64)
            .filter(|cost| cost.is_finite() && *cost >= 0.0)
            .map(|cost| if cost == 0.0 { 0.0 } else { cost })
            .ok_or_else(|| {
                config_error(format!(
                    "overflow pool {pool_name} shape {name} cost must be a finite non-negative \
                     number"
                ))
            })?;
        let capabilities = parse_capabilities_field(
            object.get("capabilities"),
            &format!("overflow pool {pool_name} shape {name}"),
        )?;
        Ok(Self {
            name,
            supply,
            capabilities,
            consume,
            cost,
        })
    }

    pub fn to_value(&self) -> Value {
        let mut object = Map::new();
        object.insert("name".to_owned(), json!(self.name));
        object.insert("supply".to_owned(), json!(self.supply));
        object.insert(
            "consume".to_owned(),
            match &self.consume {
                ConsumeMode::PassThrough => json!(PASS_THROUGH_CONSUME),
                ConsumeMode::Fixed(mapping) => json!(mapping),
            },
        );
        object.insert("cost".to_owned(), json!(self.cost));
        if !self.capabilities.is_empty() {
            object.insert("capabilities".to_owned(), json!(self.capabilities));
        }
        Value::Object(object)
    }

    /// Maximum units of `resource` one job placed on this shape may demand.
    ///
    /// Discrete (`Fixed`) shapes execute one job per shape instance, so `jobs` defaults to `1`
    /// when omitted from `supply`.
    pub fn effective_supply(&self, resource: &str) -> Option<u64> {
        self.supply.get(resource).copied().or_else(|| {
            (resource == JOBS_BUCKET && matches!(self.consume, ConsumeMode::Fixed(_))).then_some(1)
        })
    }

    /// Capabilities available on this shape, combining pool-level and shape-level declarations
    /// with standard `userns -> bwrap` implication.
    pub fn effective_capabilities(&self, pool_capabilities: &BTreeSet<String>) -> BTreeSet<String> {
        let mut combined: BTreeSet<String> = pool_capabilities
            .union(&self.capabilities)
            .cloned()
            .collect();
        if combined.contains(USERNS_CAPABILITY) {
            combined.insert(BWRAP_CAPABILITY.to_owned());
        }
        combined
    }

    /// Whether demand `r` and `required_capabilities` fit inside this shape's per-job supply.
    pub fn supplies(
        &self,
        demand: &BTreeMap<String, u64>,
        pool_capabilities: &BTreeSet<String>,
        required_capabilities: &BTreeSet<String>,
    ) -> bool {
        demand
            .iter()
            .all(|(name, units)| self.effective_supply(name).is_some_and(|cap| *units <= cap))
            && required_capabilities.is_subset(&self.effective_capabilities(pool_capabilities))
    }

    /// Bucket deduction vector `u(s, r)` against the owning pool's `capacities`.
    pub fn consume_for(
        &self,
        demand: &BTreeMap<String, u64>,
        capacities: &BTreeMap<String, u64>,
    ) -> BTreeMap<String, u64> {
        match &self.consume {
            ConsumeMode::Fixed(fixed) => fixed.clone(),
            ConsumeMode::PassThrough => {
                let mut consumed = demand.clone();
                if capacities.contains_key(JOBS_BUCKET) {
                    consumed.entry(JOBS_BUCKET.to_owned()).or_insert(1);
                }
                consumed
            }
        }
    }

    /// Provisioned CPUs charged by placing `demand` on this shape (`consume.cpu`).
    pub fn provisioned_cpus(
        &self,
        demand: &BTreeMap<String, u64>,
        capacities: &BTreeMap<String, u64>,
    ) -> u64 {
        self.consume_for(demand, capacities)
            .get(crate::overflow::BUDGET_RESOURCE)
            .copied()
            .unwrap_or(0)
    }

    /// Whether `u(s, r) <= C` when the pool is completely idle.
    pub fn fits_capacities(
        &self,
        demand: &BTreeMap<String, u64>,
        capacities: &BTreeMap<String, u64>,
    ) -> bool {
        self.consume_for(demand, capacities)
            .iter()
            .all(|(bucket, units)| capacities.get(bucket).is_some_and(|cap| *units <= *cap))
    }

    /// Whether `used + u(s, r) <= C` against currently allocated pool buckets `used`.
    pub fn fits_available(
        &self,
        demand: &BTreeMap<String, u64>,
        capacities: &BTreeMap<String, u64>,
        used: &BTreeMap<String, u64>,
    ) -> bool {
        self.consume_for(demand, capacities)
            .iter()
            .all(|(bucket, units)| {
                capacities.get(bucket).is_some_and(|capacity| {
                    used.get(bucket)
                        .copied()
                        .unwrap_or(0)
                        .saturating_add(*units)
                        <= *capacity
                })
            })
    }
}

pub fn parse_shapes(
    value: Option<&Value>,
    pool_name: &str,
    capacities: &BTreeMap<String, u64>,
    max_claim: &BTreeMap<String, u64>,
) -> Result<Option<Vec<ExecutionShape>>> {
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_null() {
        return Ok(None);
    }
    if !max_claim.is_empty() {
        return Err(config_error(format!(
            "overflow pool {pool_name} cannot combine max_claim with shapes; declare per-job \
             limits in each shape's supply"
        )));
    }
    let entries = value
        .as_array()
        .filter(|entries| !entries.is_empty())
        .ok_or_else(|| {
            config_error(format!(
                "overflow pool {pool_name} shapes must be a non-empty array"
            ))
        })?;
    let mut shapes = Vec::with_capacity(entries.len());
    let mut seen_names = BTreeSet::new();
    for entry in entries {
        let shape = ExecutionShape::parse(entry, pool_name, capacities)?;
        if !seen_names.insert(shape.name.clone()) {
            return Err(config_error(format!(
                "overflow pool {pool_name} shape {} is configured twice",
                shape.name
            )));
        }
        shapes.push(shape);
    }
    Ok(Some(shapes))
}

/// Unified CSP model of an execution pool (`local` or an overflow pool).
#[derive(Clone, Debug, PartialEq)]
pub struct PlacementPool {
    pub name: String,
    pub capacities: BTreeMap<String, u64>,
    pub capabilities: BTreeSet<String>,
    pub shapes: Vec<ExecutionShape>,
}

/// One candidate shape selected by Filter/Score placement.
#[cfg(test)]
#[derive(Clone, Debug, PartialEq)]
pub struct CandidateChoice<'a> {
    pub pool_priority: usize,
    pub pool_name: &'a str,
    pub shape_order: usize,
    pub shape: &'a ExecutionShape,
    pub consume: BTreeMap<String, u64>,
}

pub fn compare_shape_rank(
    left_cost: f64,
    left_pool_priority: usize,
    left_shape_order: usize,
    right_cost: f64,
    right_pool_priority: usize,
    right_shape_order: usize,
) -> Ordering {
    left_cost
        .total_cmp(&right_cost)
        .then_with(|| left_pool_priority.cmp(&right_pool_priority))
        .then_with(|| left_shape_order.cmp(&right_shape_order))
}

impl PlacementPool {
    #[cfg(test)]
    pub fn continuous_host(
        name: impl Into<String>,
        capacities: BTreeMap<String, u64>,
        max_claim: &BTreeMap<String, u64>,
        capabilities: BTreeSet<String>,
    ) -> Self {
        let host = ExecutionShape::host(&capacities, max_claim);
        Self {
            name: name.into(),
            capacities,
            capabilities,
            shapes: vec![host],
        }
    }

    /// Filter phase (static): all shapes `(shape_order, shape)` in this pool whose per-job
    /// supply and capabilities cover `(demand, required_capabilities)` and whose consumption
    /// `u(s, demand)` fits the pool's total bucket capacities `C`.
    pub fn eligible_shapes(
        &self,
        demand: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
    ) -> Vec<(usize, &ExecutionShape)> {
        self.shapes
            .iter()
            .enumerate()
            .filter(|(_, shape)| {
                shape.supplies(demand, &self.capabilities, required_capabilities)
                    && shape.fits_capacities(demand, &self.capacities)
            })
            .collect()
    }

    /// Whether at least one shape in this pool can ever run `(demand, required_capabilities)`.
    pub fn satisfies(
        &self,
        demand: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
    ) -> bool {
        !self
            .eligible_shapes(demand, required_capabilities)
            .is_empty()
    }

    /// Filter phase (dynamic): all statically eligible shapes `(shape_order, shape)` whose
    /// bucket consumption `u(s, demand)` fits beside `used` right now (`used + u <= C`),
    /// sorted in Score order `(shape.cost, shape_order)`.
    pub fn feasible_shapes(
        &self,
        demand: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
        used: &BTreeMap<String, u64>,
    ) -> Vec<(usize, &ExecutionShape)> {
        let mut feasible: Vec<(usize, &ExecutionShape)> = self
            .eligible_shapes(demand, required_capabilities)
            .into_iter()
            .filter(|(_, shape)| shape.fits_available(demand, &self.capacities, used))
            .collect();
        feasible.sort_by(|(left_idx, left_shape), (right_idx, right_shape)| {
            compare_shape_rank(
                left_shape.cost,
                0,
                *left_idx,
                right_shape.cost,
                0,
                *right_idx,
            )
        });
        feasible
    }

    /// Select the lowest-cost feasible shape in this pool right now, tie-broken by shape order.
    #[cfg(test)]
    pub fn select_shape(
        &self,
        demand: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
        used: &BTreeMap<String, u64>,
    ) -> Option<(usize, &ExecutionShape)> {
        self.feasible_shapes(demand, required_capabilities, used)
            .into_iter()
            .next()
    }

    /// Statically eligible shapes sorted in Score order `(shape.cost, shape_order)`.
    pub fn ranked_eligible_shapes(
        &self,
        demand: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
    ) -> Vec<(usize, &ExecutionShape)> {
        let mut eligible = self.eligible_shapes(demand, required_capabilities);
        eligible.sort_by(|(left_idx, left_shape), (right_idx, right_shape)| {
            compare_shape_rank(
                left_shape.cost,
                0,
                *left_idx,
                right_shape.cost,
                0,
                *right_idx,
            )
        });
        eligible
    }
}

#[cfg(test)]
pub type PoolSelectionInput = (PlacementPool, BTreeMap<String, u64>, BTreeMap<String, u64>);

/// Score and select the best currently feasible `(pool, shape)` across an ordered list of
/// `(PlacementPool, demand_for_pool, current_used_buckets)` candidates.
#[cfg(test)]
pub fn select_across_pools<'a>(
    candidates: &'a [PoolSelectionInput],
    required_capabilities: &BTreeSet<String>,
) -> Option<CandidateChoice<'a>> {
    let mut best: Option<CandidateChoice<'a>> = None;
    for (pool_priority, (pool, demand, used)) in candidates.iter().enumerate() {
        if let Some((shape_order, shape)) = pool.select_shape(demand, required_capabilities, used) {
            let candidate = CandidateChoice {
                pool_priority,
                pool_name: &pool.name,
                shape_order,
                shape,
                consume: shape.consume_for(demand, &pool.capacities),
            };
            let replace = match &best {
                None => true,
                Some(current) => {
                    compare_shape_rank(
                        candidate.shape.cost,
                        candidate.pool_priority,
                        candidate.shape_order,
                        current.shape.cost,
                        current.pool_priority,
                        current.shape_order,
                    ) == Ordering::Less
                }
            };
            if replace {
                best = Some(candidate);
            }
        }
    }
    best
}

/// Produce an actionable `broker-resource-unavailable` refusal when no allowed `(pool, shape)`
/// satisfies `demand` and `required_capabilities`.
pub fn diagnose_unsatisfiable(
    allowed_pools: &[(PlacementPool, BTreeMap<String, u64>)],
    reference_demand: &BTreeMap<String, u64>,
    required_capabilities: &BTreeSet<String>,
    local_image: bool,
) -> AppError {
    for name in reference_demand.keys() {
        let mut max_supply: Option<u64> = None;
        let mut bucket_bottleneck: Option<(String, String, u64, u64)> = None;
        let mut resource_fits_any = false;
        for (pool, pool_demand) in allowed_pools {
            let requested = pool_demand
                .get(name)
                .copied()
                .unwrap_or(reference_demand[name]);
            let single_dim = BTreeMap::from([(name.clone(), requested)]);
            for shape in &pool.shapes {
                if let Some(limit) = shape.effective_supply(name) {
                    if shape.fits_capacities(&single_dim, &pool.capacities) {
                        max_supply = Some(max_supply.map_or(limit, |prev| prev.max(limit)));
                        if requested <= limit {
                            resource_fits_any = true;
                            break;
                        }
                    } else if requested <= limit && bucket_bottleneck.is_none() {
                        let consumed = shape.consume_for(&single_dim, &pool.capacities);
                        if let Some((bucket, &need)) = consumed.iter().find(|(bucket, need)| {
                            pool.capacities.get(*bucket).is_none_or(|cap| **need > *cap)
                        }) {
                            let cap = pool.capacities.get(bucket).copied().unwrap_or(0);
                            bucket_bottleneck =
                                Some((pool.name.clone(), bucket.clone(), need, cap));
                        }
                    }
                }
            }
            if resource_fits_any {
                break;
            }
        }
        if !resource_fits_any {
            let requested = reference_demand[name];
            let message = if let Some((pool_name, bucket, need, cap)) = bucket_bottleneck {
                format!(
                    "unsatisfiable placement claim: resource {name}={requested} requires shape \
                     consumption {bucket}={need}, which exceeds pool {pool_name} capacity ({cap})"
                )
            } else if let Some(limit) = max_supply {
                format!(
                    "unsatisfiable placement claim: resource {name}={requested} exceeds the \
                     maximum configured shape supply and live broker capacity ({limit})"
                )
            } else {
                format!(
                    "unsatisfiable placement claim: resource {name}={requested} is not supplied \
                     by any allowed execution shape or live broker capacity"
                )
            };
            return AppError::new("broker-resource-unavailable", message);
        }
    }

    for capability in required_capabilities {
        let cap_fits_any = allowed_pools.iter().any(|(pool, _)| {
            pool.shapes.iter().any(|shape| {
                shape
                    .effective_capabilities(&pool.capabilities)
                    .contains(capability)
            })
        });
        if !cap_fits_any {
            if local_image && capability == BWRAP_CAPABILITY {
                return AppError::new(
                    "broker-resource-unavailable",
                    "capability bwrap is unavailable for --local-image on the local runtime (enable host opt-in with 'agc host install --enable-local-image-bwrap' or 'agc host upgrade --enable-local-image-bwrap')",
                );
            }
            if local_image && capability == USERNS_CAPABILITY {
                return AppError::new(
                    "broker-resource-unavailable",
                    "capability userns is unavailable for --local-image on the local runtime (--local-image never exposes raw userns)",
                );
            }
            return AppError::new(
                "broker-resource-unavailable",
                format!("capability {capability} is unavailable on every allowed runtime"),
            );
        }
    }

    let demand_parts: Vec<String> = reference_demand
        .iter()
        .map(|(name, units)| format!("{name}={units}"))
        .collect();
    let summary = if required_capabilities.is_empty() {
        demand_parts.join(", ")
    } else {
        let caps: Vec<&str> = required_capabilities.iter().map(String::as_str).collect();
        format!(
            "{}; capabilities={}",
            demand_parts.join(", "),
            caps.join(",")
        )
    };
    AppError::new(
        "broker-resource-unavailable",
        format!(
            "unsatisfiable placement claim: no single allowed runtime or execution shape has \
             capacity to satisfy the requested demand ({summary}) together"
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1024 * 1024 * 1024;

    fn discrete_vm_pool() -> PlacementPool {
        let capacities = BTreeMap::from([
            ("cpu".to_owned(), 32),
            ("jobs".to_owned(), 8),
            ("family:c3d:cpu".to_owned(), 16),
            ("family:n2d:cpu".to_owned(), 16),
        ]);
        let shapes = parse_shapes(
            Some(&json!([
                {
                    "name": "c3d-highcpu-8",
                    "supply": {"cpu": 8, "memory": 16 * GIB},
                    "consume": {"cpu": 8, "jobs": 1, "family:c3d:cpu": 8},
                    "cost": 6.0,
                },
                {
                    "name": "c3d-highcpu-16",
                    "supply": {"cpu": 16, "memory": 32 * GIB},
                    "consume": {"cpu": 16, "jobs": 1, "family:c3d:cpu": 16},
                    "cost": 12.0,
                },
                {
                    "name": "c3d-standard-8",
                    "supply": {"cpu": 8, "memory": 32 * GIB},
                    "consume": {"cpu": 8, "jobs": 1, "family:c3d:cpu": 8},
                    "cost": 8.0,
                },
                {
                    "name": "n2d-standard-8",
                    "supply": {"cpu": 8, "memory": 32 * GIB},
                    "consume": {"cpu": 8, "jobs": 1, "family:n2d:cpu": 8},
                    "cost": 8.5,
                },
            ])),
            "cloud-batch",
            &capacities,
            &BTreeMap::new(),
        )
        .unwrap()
        .unwrap();
        PlacementPool {
            name: "cloud-batch".to_owned(),
            capacities,
            capabilities: BTreeSet::from(["bwrap".to_owned(), "userns".to_owned()]),
            shapes,
        }
    }

    #[test]
    fn omitted_shapes_synthesize_continuous_host_equivalent_to_capacities_and_max_claim() {
        let capacities = BTreeMap::from([
            ("cpu".to_owned(), 32),
            ("memory".to_owned(), 64 * GIB),
            ("jobs".to_owned(), 4),
        ]);
        let max_claim = BTreeMap::from([("cpu".to_owned(), 16)]);
        assert!(
            parse_shapes(None, "ssh", &capacities, &max_claim)
                .unwrap()
                .is_none()
        );

        let pool = PlacementPool::continuous_host(
            "ssh",
            capacities.clone(),
            &max_claim,
            BTreeSet::from(["kvm".to_owned()]),
        );
        assert_eq!(pool.shapes.len(), 1);
        assert_eq!(pool.shapes[0].name, HOST_SHAPE);
        assert_eq!(pool.shapes[0].cost, 0.0);
        assert_eq!(
            pool.shapes[0].supply,
            BTreeMap::from([
                ("cpu".to_owned(), 16),
                ("memory".to_owned(), 64 * GIB),
                ("jobs".to_owned(), 4),
            ])
        );

        let claim = BTreeMap::from([
            ("cpu".to_owned(), 12),
            ("memory".to_owned(), 24 * GIB),
            ("jobs".to_owned(), 1),
        ]);
        let required = BTreeSet::from(["kvm".to_owned()]);
        assert!(pool.satisfies(&claim, &required));
        let (_, chosen) = pool
            .select_shape(&claim, &required, &BTreeMap::new())
            .expect("host shape fits");
        assert_eq!(chosen.name, HOST_SHAPE);
        assert_eq!(chosen.consume_for(&claim, &capacities), claim);

        // Exceeding max_claim is statically ineligible even when capacities are larger.
        let above_max_claim = BTreeMap::from([
            ("cpu".to_owned(), 20),
            ("memory".to_owned(), 24 * GIB),
            ("jobs".to_owned(), 1),
        ]);
        assert!(!pool.satisfies(&above_max_claim, &BTreeSet::new()));
    }

    #[test]
    fn discrete_selection_picks_cheapest_fitting_shape_and_omits_shared_ram_deduction() {
        let pool = discrete_vm_pool();
        let demand = BTreeMap::from([
            ("cpu".to_owned(), 8),
            ("memory".to_owned(), 24 * GIB),
            ("jobs".to_owned(), 1),
        ]);
        // `c3d-highcpu-8` (16 GiB, cost 6.0) is filtered out by memory supply;
        // `c3d-standard-8` (32 GiB, cost 8.0) beats `n2d-standard-8` (cost 8.5) and
        // `c3d-highcpu-16` (32 GiB, cost 12.0).
        let (_, first) = pool
            .select_shape(&demand, &BTreeSet::new(), &BTreeMap::new())
            .expect("c3d-standard-8 fits");
        assert_eq!(first.name, "c3d-standard-8");

        let consumed = first.consume_for(&demand, &pool.capacities);
        assert_eq!(
            consumed,
            BTreeMap::from([
                ("cpu".to_owned(), 8),
                ("family:c3d:cpu".to_owned(), 8),
                ("jobs".to_owned(), 1),
            ])
        );
        // Zero fake shared RAM deduction!
        assert!(!consumed.contains_key("memory"));

        // A second 8 CPU / 24 GiB job still fits `c3d-standard-8` (`family:c3d:cpu` 8 + 8 <= 16)
        // even though the two VMs provide 64 GiB of per-VM RAM combined.
        let (_, second) = pool
            .select_shape(&demand, &BTreeSet::new(), &consumed)
            .expect("second c3d-standard-8 fits");
        assert_eq!(second.name, "c3d-standard-8");
    }

    #[test]
    fn upsized_shape_charges_full_provisioned_vcpus_and_falls_back_across_families() {
        let pool = discrete_vm_pool();
        // 5 CPU / 24 GiB claim rounds up to 8-vCPU `c3d-standard-8` and charges 8 vCPUs.
        let odd_claim = BTreeMap::from([
            ("cpu".to_owned(), 5),
            ("memory".to_owned(), 24 * GIB),
            ("jobs".to_owned(), 1),
        ]);
        let (_, chosen) = pool
            .select_shape(&odd_claim, &BTreeSet::new(), &BTreeMap::new())
            .unwrap();
        assert_eq!(chosen.name, "c3d-standard-8");
        assert_eq!(chosen.provisioned_cpus(&odd_claim, &pool.capacities), 8);

        // Once `family:c3d:cpu` reaches 16/16 (while pool `cpu` is 16/32), the next job
        // automatically falls back to `n2d-standard-8` (`family:n2d:cpu`).
        let c3d_full = BTreeMap::from([
            ("cpu".to_owned(), 16),
            ("family:c3d:cpu".to_owned(), 16),
            ("jobs".to_owned(), 2),
        ]);
        let (_, fallback) = pool
            .select_shape(&odd_claim, &BTreeSet::new(), &c3d_full)
            .expect("falls back to n2d family");
        assert_eq!(fallback.name, "n2d-standard-8");
        assert_eq!(
            fallback.consume_for(&odd_claim, &pool.capacities),
            BTreeMap::from([
                ("cpu".to_owned(), 8),
                ("family:n2d:cpu".to_owned(), 8),
                ("jobs".to_owned(), 1),
            ])
        );
    }

    #[test]
    fn tie_breaking_is_deterministic_by_cost_then_pool_priority_then_shape_order() {
        let make_pool = |name: &str, shapes_json: Value| {
            let capacities = BTreeMap::from([("cpu".to_owned(), 16), ("jobs".to_owned(), 4)]);
            let shapes = parse_shapes(Some(&shapes_json), name, &capacities, &BTreeMap::new())
                .unwrap()
                .unwrap();
            PlacementPool {
                name: name.to_owned(),
                capacities,
                capabilities: BTreeSet::new(),
                shapes,
            }
        };
        let first_pool = make_pool(
            "pool-a",
            json!([
                {"name": "s-expensive", "supply": {"cpu": 8}, "consume": {"cpu": 8, "jobs": 1}, "cost": 10.0},
                {"name": "s-tie-first", "supply": {"cpu": 8}, "consume": {"cpu": 8, "jobs": 1}, "cost": 5.0},
                {"name": "s-tie-second", "supply": {"cpu": 8}, "consume": {"cpu": 8, "jobs": 1}, "cost": 5.0},
            ]),
        );
        let second_pool = make_pool(
            "pool-b",
            json!([
                {"name": "s-peer-tie", "supply": {"cpu": 8}, "consume": {"cpu": 8, "jobs": 1}, "cost": 5.0},
            ]),
        );
        let demand = BTreeMap::from([("cpu".to_owned(), 4), ("jobs".to_owned(), 1)]);
        let candidates = vec![
            (first_pool.clone(), demand.clone(), BTreeMap::new()),
            (second_pool.clone(), demand.clone(), BTreeMap::new()),
        ];
        let winner = select_across_pools(&candidates, &BTreeSet::new()).unwrap();
        assert_eq!(winner.pool_name, "pool-a");
        assert_eq!(winner.shape.name, "s-tie-first");

        // When pool-a's cheap shapes are full ( say pool-a only has expensive pool or pool-b is cheaper):
        let cheaper_second = make_pool(
            "pool-b",
            json!([
                {"name": "s-cheaper", "supply": {"cpu": 8}, "consume": {"cpu": 8, "jobs": 1}, "cost": 4.0},
            ]),
        );
        let candidates = vec![
            (first_pool, demand.clone(), BTreeMap::new()),
            (cheaper_second, demand, BTreeMap::new()),
        ];
        let winner = select_across_pools(&candidates, &BTreeSet::new()).unwrap();
        assert_eq!(winner.pool_name, "pool-b");
        assert_eq!(winner.shape.name, "s-cheaper");
    }

    #[test]
    fn shape_extra_capabilities_and_unsatisfiable_diagnostics_are_strict() {
        let capacities = BTreeMap::from([("cpu".to_owned(), 16), ("jobs".to_owned(), 2)]);
        let shapes = parse_shapes(
            Some(&json!([
                {
                    "name": "cpu-wide",
                    "supply": {"cpu": 16, "memory": 16 * GIB},
                    "consume": {"cpu": 16, "jobs": 1},
                    "cost": 10.0,
                },
                {
                    "name": "mem-wide-gpu",
                    "supply": {"cpu": 8, "memory": 64 * GIB},
                    "capabilities": ["gpu"],
                    "consume": {"cpu": 8, "jobs": 1},
                    "cost": 14.0,
                },
            ])),
            "heterogeneous",
            &capacities,
            &BTreeMap::new(),
        )
        .unwrap()
        .unwrap();
        let pool = PlacementPool {
            name: "heterogeneous".to_owned(),
            capacities,
            capabilities: BTreeSet::new(),
            shapes,
        };
        assert_eq!(
            parse_shapes(
                Some(&Value::Array(
                    pool.shapes.iter().map(ExecutionShape::to_value).collect()
                )),
                "heterogeneous",
                &pool.capacities,
                &BTreeMap::new(),
            )
            .unwrap()
            .unwrap(),
            pool.shapes
        );

        let gpu_claim = BTreeMap::from([
            ("cpu".to_owned(), 8),
            ("memory".to_owned(), 32 * GIB),
            ("jobs".to_owned(), 1),
        ]);
        let gpu_req = BTreeSet::from(["gpu".to_owned()]);
        let (_, selected) = pool
            .select_shape(&gpu_claim, &gpu_req, &BTreeMap::new())
            .unwrap();
        assert_eq!(selected.name, "mem-wide-gpu");

        // 1. Single resource exceeding every shape's supply.
        let huge_mem = BTreeMap::from([
            ("cpu".to_owned(), 4),
            ("memory".to_owned(), 128 * GIB),
            ("jobs".to_owned(), 1),
        ]);
        let err = diagnose_unsatisfiable(
            &[(pool.clone(), huge_mem.clone())],
            &huge_mem,
            &BTreeSet::new(),
            false,
        );
        assert_eq!(err.code, "broker-resource-unavailable");
        assert!(err.message.contains("memory="), "{}", err.message);

        // 2. Combined demand vector fits no single shape (`cpu=16` only on `cpu-wide`,
        // `memory=64 GiB` only on `mem-wide-gpu`).
        let split_claim = BTreeMap::from([
            ("cpu".to_owned(), 16),
            ("memory".to_owned(), 64 * GIB),
            ("jobs".to_owned(), 1),
        ]);
        assert!(!pool.satisfies(&split_claim, &BTreeSet::new()));
        let err = diagnose_unsatisfiable(
            &[(pool.clone(), split_claim.clone())],
            &split_claim,
            &BTreeSet::new(),
            false,
        );
        assert_eq!(err.code, "broker-resource-unavailable");
        assert!(
            err.message.contains("cpu=16") && err.message.contains(&format!("memory={}", 64 * GIB)),
            "{}",
            err.message
        );

        // 3. Missing capability across all shapes.
        let small = BTreeMap::from([("cpu".to_owned(), 2), ("jobs".to_owned(), 1)]);
        let err = diagnose_unsatisfiable(
            &[(pool, small.clone())],
            &small,
            &BTreeSet::from(["sev".to_owned()]),
            false,
        );
        assert_eq!(err.code, "broker-resource-unavailable");
        assert!(err.message.contains("capability sev"), "{}", err.message);
    }

    #[test]
    fn invalid_shape_configurations_are_rejected_with_clear_errors() {
        let capacities = BTreeMap::from([
            ("cpu".to_owned(), 16),
            ("jobs".to_owned(), 2),
            ("family:c3d:cpu".to_owned(), 16),
        ]);
        let bad_cases = [
            // Empty shapes array
            (json!([]), BTreeMap::new()),
            // Combining max_claim with shapes
            (
                json!([{"name": "s1", "supply": {"cpu": 4}, "consume": {"cpu": 4, "jobs": 1}, "cost": 1.0}]),
                BTreeMap::from([("cpu".to_owned(), 8)]),
            ),
            // Duplicate shape names
            (
                json!([
                    {"name": "dup", "supply": {"cpu": 4}, "consume": {"cpu": 4, "jobs": 1}, "cost": 1.0},
                    {"name": "dup", "supply": {"cpu": 8}, "consume": {"cpu": 8, "jobs": 1}, "cost": 2.0},
                ]),
                BTreeMap::new(),
            ),
            // Unknown bucket in consume
            (
                json!([{"name": "s1", "supply": {"cpu": 4}, "consume": {"cpu": 4, "family:unknown:cpu": 4}, "cost": 1.0}]),
                BTreeMap::new(),
            ),
            // Zero supply
            (
                json!([{"name": "s1", "supply": {"cpu": 0}, "consume": {"cpu": 4, "jobs": 1}, "cost": 1.0}]),
                BTreeMap::new(),
            ),
            // Zero consume
            (
                json!([{"name": "s1", "supply": {"cpu": 4}, "consume": {"cpu": 0, "jobs": 1}, "cost": 1.0}]),
                BTreeMap::new(),
            ),
            // Negative cost
            (
                json!([{"name": "s1", "supply": {"cpu": 4}, "consume": {"cpu": 4, "jobs": 1}, "cost": -0.5}]),
                BTreeMap::new(),
            ),
            // Pass-through shape whose supply names an unbacked bucket
            (
                json!([{"name": "s1", "supply": {"cpu": 4, "memory": 1024}, "consume": "pass-through", "cost": 0.0}]),
                BTreeMap::new(),
            ),
            // Unknown key on shape
            (
                json!([{"name": "s1", "supply": {"cpu": 4}, "consume": {"cpu": 4, "jobs": 1}, "cost": 1.0, "extra": true}]),
                BTreeMap::new(),
            ),
        ];
        for (shapes, max_claim) in bad_cases {
            let err = parse_shapes(Some(&shapes), "cloud", &capacities, &max_claim).unwrap_err();
            assert_eq!(err.code, "broker-config-invalid", "{shapes}");
        }
    }
}
