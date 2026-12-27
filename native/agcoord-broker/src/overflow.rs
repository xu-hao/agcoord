//! Overflow pools: named capacities on another machine, reached through an executor.
//!
//! A pool is provider-neutral.  The broker only knows its capacities, how long an eligible
//! row waits before it may be placed there, the hard runtime of a placed run, an optional
//! daily CPU-hour budget, and the executor command that carries the row's command to the
//! other machine.  The executor runs as the row's ordinary local worker, so supervision,
//! cancellation, logs, and the exit status keep their existing contracts.

use crate::error::{AppError, Result};
use crate::placement::{ExecutionShape, HOST_SHAPE, PlacementPool, compare_shape_rank};
use crate::reservation::Reservation;
use crate::resources::{initial_receipt, name_valid};
use crate::store::{RunRecord, map_database_error, now};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

/// The reserved submission entry that marks a row as allowed to leave this machine.
pub const ELIGIBLE: &str = "_AGCOORD_OVERFLOW";
/// The reserved submission entry carrying required runtime capabilities as a JSON array.
pub const CAPABILITIES_ENV: &str = "_AGCOORD_CAPABILITIES";
/// The reserved submission entry carrying allowed runtime names as a JSON array.
pub const RUNTIMES_ENV: &str = "_AGCOORD_RUNTIMES";
/// The reserved submission entry carrying, as a JSON object of names to values, variables
/// that only a run admitted on this machine receives, such as a workstation credential that
/// must never reach another machine through a pool's executor.
pub const LOCAL_ENVIRONMENT_ENV: &str = "_AGCOORD_LOCAL_ENVIRONMENT";
/// Executor placement variable set to `"1"` on privileged pools and `"0"` on unprivileged pools.
pub const OVERFLOW_PRIVILEGED_ENV: &str = "AGCOORD_OVERFLOW_PRIVILEGED";
/// Executor placement variable carrying the run's exact 40-character head SHA when bound to one.
pub const OVERFLOW_HEAD_ENV: &str = "AGCOORD_OVERFLOW_HEAD";
/// Reserved runtime name for the native host execution target.
pub const LOCAL_RUNTIME: &str = "local";
/// Standard capability indicating user-namespace / unprivileged sandbox creation support.
pub const USERNS_CAPABILITY: &str = "userns";
/// Capability indicating Bubblewrap (`/usr/bin/bwrap`) execution support.
pub const BWRAP_CAPABILITY: &str = "bwrap";
/// The resource whose claim a budget counts.
pub const BUDGET_RESOURCE: &str = "cpu";
pub const RUNTIME_EXCEEDED: &str = "overflow-runtime-exceeded";
pub const COLLECTION_EXCEEDED: &str = "overflow-collection-exceeded";
/// Milliseconds a placed run may keep its executor after the executor reported
/// `command-finished`, whatever the pool's runtime bound: room for the executor's
/// three-minute drain of the job's remaining output plus optional telemetry.
pub const COLLECTION_GRACE_MS: i64 = 240_000;
pub const RUNTIME_EXCEEDED_EXIT: i64 = 124;
/// The stop reason of a placed run whose command was not reported running within the pool's
/// start wait.  An executor that then confirms nothing started requeues the run (with a
/// capacity backoff instead of a pre-start failure when the provider had accepted it); any
/// other exit ends it without a verdict under this reason.
pub const START_WAIT_EXCEEDED: &str = "overflow-start-wait-exceeded";
/// The stages an executor may report, in order, with the placement column each one fills.
/// Two decide what the broker does: `running` starts the runtime bound, and `submitted` or
/// `scheduled` says the provider accepted the job, so a start-wait timeout after either is a
/// capacity shortage rather than a pre-start failure.  An executor therefore reports
/// `submitted` only once its provider has accepted the job.
pub const STAGES: [(&str, &str); 4] = [
    ("image-pushed", "image_pushed_at"),
    ("submitted", "submitted_at"),
    ("scheduled", "scheduled_at"),
    ("running", "running_at"),
];
/// A debug build reads an offset in whole seconds from this file in the state directory and
/// adds it to every instant overflow timing measures, so tests control the clock of the
/// start wait, the runtime bound, and budget charges without waiting.
const TEST_CLOCK_FILE: &str = "test-clock-offset";
pub const DELEGATED_CODE: &str = "overflow-delegated";
/// The exit status with which an executor reports that nothing started remotely, so the
/// run can keep its queue position and count toward the pool's pre-start circuit breaker.
pub const EXECUTOR_NOT_STARTED_EXIT: i64 = 123;
pub const EXECUTOR_NOT_STARTED: &str = "overflow-not-started";
/// Default consecutive pre-start failures before a pool becomes unavailable.
pub const DEFAULT_FAILURE_THRESHOLD: u64 = 3;
/// The longest default start wait, in whole seconds.  Several times what a spot machine
/// takes to be provisioned and to pull a job image (three to five minutes measured on
/// Google Cloud Batch), and a run that exceeds it is requeued rather than failed.
pub const DEFAULT_START_ALLOWANCE: u64 = 900;
/// Default cooldown in whole seconds before an unavailable pool admits one probe job.
pub const DEFAULT_PROBE_AFTER: u64 = 300;
/// The longest capacity backoff, in whole seconds, unless the pool's `probe_after` is
/// longer.  A pool's first start-wait timeout after its provider accepted a job backs it off
/// for `probe_after`, and each consecutive one doubles that up to this bound, as the
/// Kubernetes cluster autoscaler backs off a node group whose nodes do not arrive.
pub const MAX_CAPACITY_BACKOFF: u64 = 1800;
/// Maximum pre-start returns per run before it ends interrupted instead of looping.
pub const MAX_UNSTARTED_RETURNS: u64 = 3;
/// The exit status with which an executor reports that writing the working tree's build
/// context failed before anything started remotely, so the row ends interrupted under its
/// own reason rather than as a failed test or a broken pool.
pub const BUILD_CONTEXT_FAILED_EXIT: i64 = 122;
pub const BUILD_CONTEXT_FAILED: &str = "overflow-build-context-failed";
/// The exit status with which an executor reports that it could not obtain a verdict,
/// such as a lost connection or a preempted machine.
pub const EXECUTOR_FAILED_EXIT: i64 = 125;
pub const EXECUTOR_FAILED: &str = "overflow-executor-failed";

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS overflow_placements (
    run_id TEXT PRIMARY KEY,
    pool TEXT NOT NULL,
    budget_day TEXT NOT NULL,
    cpu_seconds INTEGER NOT NULL CHECK (cpu_seconds >= 0),
    settled INTEGER NOT NULL DEFAULT 0 CHECK (settled IN (0, 1)),
    placed_at TEXT NOT NULL,
    image_pushed_at TEXT,
    submitted_at TEXT,
    scheduled_at TEXT,
    running_at TEXT,
    command_finished_at TEXT,
    command_exit_status INTEGER,
    collector_pid INTEGER,
    collector_token TEXT,
    shape TEXT,
    consume_json TEXT
);
CREATE INDEX IF NOT EXISTS overflow_placements_budget
    ON overflow_placements(pool, budget_day);
CREATE INDEX IF NOT EXISTS overflow_placements_live
    ON overflow_placements(settled);
CREATE TABLE IF NOT EXISTS overflow_charge_history (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    pool TEXT NOT NULL,
    budget_day TEXT NOT NULL,
    cpu_seconds INTEGER NOT NULL CHECK (cpu_seconds >= 0),
    placed_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS overflow_charge_history_budget
    ON overflow_charge_history(pool,budget_day);
CREATE TABLE IF NOT EXISTS overflow_memory_backoff (
    destination TEXT PRIMARY KEY, pool TEXT NOT NULL, identity TEXT NOT NULL,
    failures INTEGER NOT NULL CHECK(failures BETWEEN 0 AND 2), reason TEXT NOT NULL,
    retry_at TEXT, probe_run_id TEXT
);
CREATE TABLE IF NOT EXISTS overflow_memory_attempts (
    run_id TEXT PRIMARY KEY, token TEXT NOT NULL, destination TEXT NOT NULL, identity TEXT NOT NULL,
    measured INTEGER NOT NULL CHECK(measured IN (0,1)),
    finished_at TEXT, exit_status INTEGER CHECK(exit_status BETWEEN 0 AND 255),
    collector_pid INTEGER CHECK(collector_pid > 0), collector_token TEXT,
    CHECK((finished_at IS NULL) = (exit_status IS NULL)),
    CHECK((finished_at IS NULL) = (collector_pid IS NULL)),
    CHECK((finished_at IS NULL) = (collector_token IS NULL))
);
CREATE TABLE IF NOT EXISTS overflow_attempts (
    run_id TEXT PRIMARY KEY,
    returns INTEGER NOT NULL DEFAULT 0 CHECK (returns >= 0),
    original_checkout TEXT,
    environment_json TEXT,
    log_offset INTEGER NOT NULL DEFAULT 0 CHECK (log_offset >= 0)
);
CREATE TABLE IF NOT EXISTS overflow_pool_state (
    pool TEXT PRIMARY KEY,
    consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    unavailable_since TEXT,
    last_failure_at TEXT,
    last_error TEXT,
    probe_run_id TEXT,
    start_wait_timeouts INTEGER NOT NULL DEFAULT 0 CHECK (start_wait_timeouts >= 0),
    backoff_until TEXT
);
CREATE TABLE IF NOT EXISTS overflow_exclusions (
    run_id TEXT NOT NULL,
    pool TEXT NOT NULL,
    excluded_at TEXT NOT NULL,
    PRIMARY KEY (run_id, pool)
);
CREATE TABLE IF NOT EXISTS run_placement_scopes (
    run_id TEXT PRIMARY KEY,
    allowed_runtimes_json TEXT,
    required_capabilities_json TEXT NOT NULL
);
";

/// Columns added after their table was first released, with their definitions, so that a
/// spool an earlier broker wrote gains them when it is next opened.
const ADDED_COLUMNS: [(&str, &str, &str); 12] = [
    ("overflow_placements", "image_pushed_at", "TEXT"),
    ("overflow_placements", "submitted_at", "TEXT"),
    ("overflow_placements", "scheduled_at", "TEXT"),
    ("overflow_placements", "running_at", "TEXT"),
    // The command verdict an executor reported once its provider finished the job, and the
    // executor process that is still collecting the job's output and telemetry.
    ("overflow_placements", "command_finished_at", "TEXT"),
    ("overflow_placements", "command_exit_status", "INTEGER"),
    ("overflow_placements", "collector_pid", "INTEGER"),
    ("overflow_placements", "collector_token", "TEXT"),
    ("overflow_placements", "shape", "TEXT"),
    ("overflow_placements", "consume_json", "TEXT"),
    (
        "overflow_pool_state",
        "start_wait_timeouts",
        "INTEGER NOT NULL DEFAULT 0 CHECK (start_wait_timeouts >= 0)",
    ),
    ("overflow_pool_state", "backoff_until", "TEXT"),
];

/// How many budget days of settled placements are kept as accounting history.
const RETAINED_DAYS: i64 = 3;

#[derive(Clone, Debug, PartialEq)]
pub struct Budget {
    /// The daily allowance in CPU-seconds.
    pub cpu_seconds: u64,
    /// Minutes after 00:00 UTC at which a new budget day begins.
    pub rollover_minutes: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Runtime {
    pub name: String,
    pub capacities: BTreeMap<String, u64>,
    pub max_claim: BTreeMap<String, u64>,
    pub privileged: bool,
    pub capabilities: BTreeSet<String>,
    pub shapes: Vec<ExecutionShape>,
}

impl Runtime {
    pub fn local(capacities: BTreeMap<String, u64>, capabilities: BTreeSet<String>) -> Self {
        let shapes = vec![ExecutionShape::host(&capacities, &BTreeMap::new())];
        Self {
            name: LOCAL_RUNTIME.to_owned(),
            capacities,
            max_claim: BTreeMap::new(),
            privileged: false,
            capabilities,
            shapes,
        }
    }

    pub fn placement_pool(&self) -> PlacementPool {
        PlacementPool {
            name: self.name.clone(),
            capacities: self.capacities.clone(),
            capabilities: self.capabilities.clone(),
            shapes: self.shapes.clone(),
        }
    }

    pub fn satisfies(
        &self,
        resources: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
    ) -> bool {
        self.placement_pool()
            .satisfies(resources, required_capabilities)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Pool {
    pub name: String,
    pub capacities: BTreeMap<String, u64>,
    /// The largest single claim the pool's target can run, per resource (when `shapes` is omitted).
    pub max_claim: BTreeMap<String, u64>,
    pub configured_shapes: Option<Vec<ExecutionShape>>,
    pub shapes: Vec<ExecutionShape>,
    pub executor: Vec<String>,
    pub wait_threshold: u64,
    /// Whole seconds from placement until the command must be reported running.
    pub max_start_wait: u64,
    /// Whole seconds the command may run once it is reported running.
    pub max_runtime: u64,
    pub budget: Option<Budget>,
    pub cpu_hour_price: Option<f64>,
    pub privileged: bool,
    pub capabilities: BTreeSet<String>,
    pub failure_threshold: u64,
    pub probe_after: u64,
}

fn config_error(message: impl Into<String>) -> AppError {
    AppError::new("broker-config-invalid", message)
}

pub fn parse_capabilities_field(value: Option<&Value>, subject: &str) -> Result<BTreeSet<String>> {
    let Some(value) = value else {
        return Ok(BTreeSet::new());
    };
    let entries = value
        .as_array()
        .ok_or_else(|| config_error(format!("{subject} capabilities must be an array")))?;
    let mut selected = BTreeSet::new();
    for entry in entries {
        let capability = entry
            .as_str()
            .filter(|capability| name_valid(capability))
            .ok_or_else(|| {
                config_error(format!("{subject} contains an invalid capability name"))
            })?;
        if !selected.insert(capability.to_owned()) {
            return Err(config_error(format!(
                "{subject} capability {capability} is configured twice"
            )));
        }
    }
    Ok(selected)
}

pub fn load_local_capabilities(state_dir: &Path) -> Result<BTreeSet<String>> {
    let text = match fs::read_to_string(state_dir.join("config.json")) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(BTreeSet::new());
        }
        Err(error) => {
            return Err(config_error(format!(
                "cannot read broker configuration: {error}"
            )));
        }
    };
    let document: Value = serde_json::from_str(&text)
        .map_err(|_| config_error("broker configuration is not valid JSON"))?;
    parse_capabilities_field(document.get("capabilities"), "broker configuration")
}

pub fn local_runtime_json(runtime: &Runtime) -> String {
    json!({
        "privileged": runtime.privileged,
        "capabilities": runtime.capabilities,
    })
    .to_string()
}

pub fn local_image_capabilities_json(capabilities: &BTreeSet<String>) -> String {
    json!(capabilities).to_string()
}

pub fn parse_local_image_capabilities_json(value: &str) -> Result<BTreeSet<String>> {
    let invalid = || {
        AppError::new(
            "broker-owner-metadata-invalid",
            "live owner local image capabilities metadata is invalid",
        )
    };
    let parsed: Value = serde_json::from_str(value).map_err(|_| invalid())?;
    parse_capabilities_field(Some(&parsed), "local image").map_err(|_| invalid())
}

pub fn parse_local_runtime_json(
    value: &str,
    capacities: &BTreeMap<String, u64>,
) -> Result<Runtime> {
    let invalid = || {
        AppError::new(
            "broker-owner-metadata-invalid",
            "live owner local runtime metadata is invalid",
        )
    };
    let parsed: Value = serde_json::from_str(value).map_err(|_| invalid())?;
    let object = parsed.as_object().ok_or_else(invalid)?;
    if object
        .keys()
        .any(|key| !matches!(key.as_str(), "privileged" | "capabilities"))
    {
        return Err(invalid());
    }
    let privileged = object
        .get("privileged")
        .and_then(Value::as_bool)
        .ok_or_else(invalid)?;
    if privileged {
        return Err(invalid());
    }
    let capabilities = parse_capabilities_field(object.get("capabilities"), "local runtime")
        .map_err(|_| invalid())?;
    Ok(Runtime::local(capacities.clone(), capabilities))
}

pub fn parse_placement_constraints(
    environment: &BTreeMap<String, String>,
) -> Result<(Option<BTreeSet<String>>, BTreeSet<String>)> {
    let submission_error =
        |message: &str| AppError::new("broker-submission-invalid", message.to_owned());
    let parse_name_list = |raw: &str,
                           subject: &str,
                           allow_empty: bool|
     -> Result<BTreeSet<String>> {
        let value: Value = serde_json::from_str(raw)
            .map_err(|_| submission_error(&format!("{subject} must be valid JSON")))?;
        let entries = value
            .as_array()
            .ok_or_else(|| submission_error(&format!("{subject} must be a JSON array")))?;
        if !allow_empty && entries.is_empty() {
            return Err(submission_error(&format!("{subject} cannot be empty")));
        }
        let mut selected = BTreeSet::new();
        for entry in entries {
            let name = entry
                .as_str()
                .filter(|name| name_valid(name))
                .ok_or_else(|| submission_error(&format!("{subject} contains an invalid name")))?;
            selected.insert(name.to_owned());
        }
        Ok(selected)
    };
    let allowed_runtimes = environment
        .get(RUNTIMES_ENV)
        .map(|raw| parse_name_list(raw, "runtime selector", false))
        .transpose()?;
    let required_capabilities = environment
        .get(CAPABILITIES_ENV)
        .map(|raw| parse_name_list(raw, "capability selector", true))
        .transpose()?
        .unwrap_or_default();
    Ok((allowed_runtimes, required_capabilities))
}

/// Where a row may run, as its submission resolved it.  A row's environment is dropped once
/// it starts, so the scope is recorded when the row is accepted and read from that record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementScope {
    /// The runtimes the row may use, this machine first and then the pools by name; `None`
    /// when any runtime that fits will do.
    pub allowed_runtimes: Option<Vec<String>>,
    /// The capabilities the row requires, sorted.
    pub required_capabilities: Vec<String>,
}

impl PlacementScope {
    /// Resolve a submission: a row that did not allow overflow, and a `merge`, runs only on
    /// this machine; otherwise the runtime selector, if any, bounds it.
    pub fn resolve(kind: &str, environment: &BTreeMap<String, String>) -> Result<Self> {
        let (selected, required) = parse_placement_constraints(environment)?;
        let allowed_runtimes = if crate::store::overflow_candidate(kind, environment) {
            selected.map(|names| {
                let mut ordered = Vec::with_capacity(names.len());
                if names.contains(LOCAL_RUNTIME) {
                    ordered.push(LOCAL_RUNTIME.to_owned());
                }
                ordered.extend(names.into_iter().filter(|name| name != LOCAL_RUNTIME));
                ordered
            })
        } else {
            Some(vec![LOCAL_RUNTIME.to_owned()])
        };
        Ok(Self {
            allowed_runtimes,
            required_capabilities: required.into_iter().collect(),
        })
    }

    /// Whether this scope permits execution on `runtime_name`.
    pub fn allows_runtime(&self, runtime_name: &str) -> bool {
        self.allowed_runtimes
            .as_ref()
            .is_none_or(|allowed| allowed.iter().any(|name| name == runtime_name))
    }

    /// Whether this scope requires `capability`.
    pub fn requires_capability(&self, capability: &str) -> bool {
        self.required_capabilities
            .iter()
            .any(|required| required == capability)
    }

    /// Whether this scope requires [`BWRAP_CAPABILITY`].
    pub fn requires_bwrap(&self) -> bool {
        self.requires_capability(BWRAP_CAPABILITY)
    }

    /// Required capabilities as a set for runtime satisfaction checks.
    pub fn required_capability_set(&self) -> BTreeSet<String> {
        self.required_capabilities.iter().cloned().collect()
    }

    fn record(&self, connection: &Connection, run_id: &str) -> Result<()> {
        connection
            .execute(
                "INSERT INTO run_placement_scopes
                     (run_id, allowed_runtimes_json, required_capabilities_json)
                 VALUES (?1, ?2, ?3)",
                params![
                    run_id,
                    self.allowed_runtimes
                        .as_ref()
                        .map(|names| serde_json::to_string(names).unwrap()),
                    serde_json::to_string(&self.required_capabilities).unwrap(),
                ],
            )
            .map(|_| ())
            .map_err(map_database_error)
    }
}

/// Record where an accepted row may run, in the transaction that inserts the row.
pub fn record_placement_scope(
    connection: &Connection,
    run_id: &str,
    kind: &str,
    environment: &BTreeMap<String, String>,
) -> Result<()> {
    PlacementScope::resolve(kind, environment)?.record(connection, run_id)
}

/// The recorded scope of each requested row, by run ID, read with one indexed lookup per row.
/// Every row has one: a submission records it, and a starting owner records the rows an
/// earlier broker accepted before it serves.
pub fn placement_scopes<'a>(
    connection: &Connection,
    run_ids: impl IntoIterator<Item = &'a str>,
) -> Result<BTreeMap<String, PlacementScope>> {
    let mut statement = connection
        .prepare(
            "SELECT allowed_runtimes_json, required_capabilities_json
             FROM run_placement_scopes WHERE run_id = ?1",
        )
        .map_err(map_database_error)?;
    let mut selected = BTreeMap::new();
    for run_id in run_ids {
        let invalid = || {
            AppError::new(
                "broker-state-invalid",
                format!("run {run_id} has no valid placement scope record"),
            )
        };
        let (allowed, required): (Option<String>, String) = statement
            .query_row(params![run_id], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()
            .map_err(map_database_error)?
            .ok_or_else(invalid)?;
        selected.insert(
            run_id.to_owned(),
            PlacementScope {
                allowed_runtimes: allowed
                    .map(|raw| serde_json::from_str(&raw).map_err(|_| invalid()))
                    .transpose()?,
                required_capabilities: serde_json::from_str(&required).map_err(|_| invalid())?,
            },
        );
    }
    Ok(selected)
}

/// Record a scope for each row an earlier broker accepted without one.  A queued row still
/// holds its submitted environment (a batched land's is kept with its batch membership), so
/// its scope is resolved as a new submission's would be.  A row that already started has
/// dropped its environment; what remains known is the runtime it ran on, so that is its scope.
pub fn record_missing_placement_scopes(connection: &Connection) -> Result<()> {
    let has_missing: bool = connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM runs
                 WHERE run_id NOT IN (SELECT run_id FROM run_placement_scopes)
             )",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    if !has_missing {
        return Ok(());
    }
    // One migration, one durable commit under the write lock. Rolling back on any refusal
    // undoes earlier rows, so a retry starts from the same spool.
    crate::store::with_immediate_transaction(connection, "placement_scopes_upgrade", |connection| {
        let missing: Vec<(String, String, String, String)> = {
            let mut statement = connection
                .prepare(
                    "SELECT run_id, status, kind, environment_json FROM runs
                         WHERE run_id NOT IN (SELECT run_id FROM run_placement_scopes)
                         ORDER BY sequence",
                )
                .map_err(map_database_error)?;
            statement
                .query_map([], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
                })
                .map_err(map_database_error)?
                .collect::<std::result::Result<_, _>>()
                .map_err(map_database_error)?
        };
        if missing.is_empty() {
            return Ok(());
        }
        let batched = table_present(connection, "land_batch_members")?;
        for (run_id, status, kind, environment_json) in missing {
            let scope = if status == "queued" {
                let kept: Option<String> = if batched {
                    connection
                        .query_row(
                            "SELECT original_environment_json FROM land_batch_members
                                 WHERE member_run_id = ?1 AND active = 1",
                            params![run_id],
                            |row| row.get(0),
                        )
                        .optional()
                        .map_err(map_database_error)?
                } else {
                    None
                };
                let environment: BTreeMap<String, String> = serde_json::from_str(
                    kept.as_deref().unwrap_or(&environment_json),
                )
                .map_err(|_| {
                    AppError::new(
                        "broker-state-invalid",
                        format!("run {run_id} has an invalid environment"),
                    )
                })?;
                PlacementScope::resolve(&kind, &environment)?
            } else {
                let pool = placements_for(connection, [run_id.as_str()])?.remove(&run_id);
                PlacementScope {
                    allowed_runtimes: Some(vec![pool.unwrap_or_else(|| LOCAL_RUNTIME.to_owned())]),
                    required_capabilities: Vec::new(),
                }
            };
            scope.record(connection, &run_id)?;
        }
        Ok(())
    })
}

/// Read the variables a submission gives only to a run admitted on this machine.
///
/// Each name must be an ordinary environment name outside AGCoord's own namespaces, so the
/// entry can neither forge admission context nor carry another reserved entry.
pub fn parse_local_environment(
    environment: &BTreeMap<String, String>,
) -> Result<BTreeMap<String, String>> {
    let Some(raw) = environment.get(LOCAL_ENVIRONMENT_ENV) else {
        return Ok(BTreeMap::new());
    };
    let invalid = || {
        AppError::new(
            "broker-submission-invalid",
            "local-only environment must be a JSON object of ordinary variable names to strings",
        )
    };
    let value: Value = serde_json::from_str(raw).map_err(|_| invalid())?;
    let mut selected = BTreeMap::new();
    for (name, value) in value.as_object().ok_or_else(invalid)? {
        let value = value.as_str().ok_or_else(invalid)?;
        if name.is_empty()
            || name.contains('=')
            || name.contains('\0')
            || value.contains('\0')
            || name.starts_with("AGCOORD_")
            || name.starts_with("_AGCOORD_")
        {
            return Err(invalid());
        }
        selected.insert(name.clone(), value.to_owned());
    }
    Ok(selected)
}

/// The variable through which a job finds the workstation's result-cache client key.
pub const RESULT_CACHE_CREDENTIALS_ENV: &str = "GOOGLE_APPLICATION_CREDENTIALS";

/// The host key file a local-image job receives as a read-only mount, if any.
///
/// It is the path the client resolved for jobs on this machine, and only while the submitter
/// left the variable unset, as for a native job. A value the submitter set names a path the
/// client never checked, so it is never mounted.
pub fn local_image_result_cache_credentials(
    environment: &BTreeMap<String, String>,
) -> Result<Option<String>> {
    if environment.contains_key(RESULT_CACHE_CREDENTIALS_ENV) {
        return Ok(None);
    }
    Ok(parse_local_environment(environment)?.remove(RESULT_CACHE_CREDENTIALS_ENV))
}

/// Probe whether admitted local jobs on this host can create an unprivileged user namespace
/// (either via `/usr/bin/bwrap` under the admitted AppArmor stack or direct `CLONE_NEWUSER`).
pub fn probe_local_userns() -> bool {
    static PROBED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *PROBED.get_or_init(|| run_admitted_probe(LocalProbeKind::Userns))
}

/// Probe whether admitted native local jobs can execute `/usr/bin/bwrap --unshare-user`.
pub fn probe_local_bwrap() -> bool {
    static PROBED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *PROBED.get_or_init(|| run_admitted_probe(LocalProbeKind::NativeBwrap))
}

/// Probe whether the managed host's `/usr/libexec/agcoord/agcoord-image` enters user/mount
/// namespaces with memory-accounted overlayfs cleanly.
pub fn probe_local_image_enter() -> bool {
    static PROBED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *PROBED.get_or_init(run_local_image_enter_probe)
}

/// Probe whether the managed host has opted in and `/usr/libexec/agcoord/agcoord-image-bwrap`
/// + root-owned static `/usr/libexec/agcoord/nested-bwrap/usr/bin/bwrap` pass end-to-end.
pub fn probe_local_image_bwrap() -> bool {
    static PROBED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *PROBED.get_or_init(run_local_image_bwrap_probe)
}

#[derive(Clone, Copy)]
enum LocalProbeKind {
    Userns,
    NativeBwrap,
}

fn prepare_admitted_probe_child() -> Option<bool> {
    prepare_admitted_probe_child_with_stderr(None)
}

fn prepare_admitted_probe_child_with_stderr(
    stderr_fd: Option<std::os::unix::io::RawFd>,
) -> Option<bool> {
    const APPARMOR_CURRENT: &str = "/proc/self/attr/current";
    const APPARMOR_BROKER: &str = "agcoord-broker (enforce)";
    const APPARMOR_ADMITTED: &str = "agcoord-admitted (enforce)";
    const APPARMOR_CHANGE_ADMITTED: &[u8] = b"changeprofile agcoord-admitted";
    const LINUX_CAPABILITY_VERSION_3: u32 = 0x2008_0522;
    const PR_SET_NO_NEW_PRIVS: libc::c_int = 38;
    const PR_CAP_AMBIENT: libc::c_int = 47;
    const PR_CAP_AMBIENT_CLEAR_ALL: libc::c_ulong = 4;

    #[repr(C)]
    struct CapabilityHeader {
        version: u32,
        pid: i32,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct CapabilityData {
        effective: u32,
        permitted: u32,
        inheritable: u32,
    }

    // SAFETY: `/dev/null` is a static C string and `dup2`/`close`/`syscall`
    // operate only on this forked child's file descriptor table.
    unsafe {
        let devnull = libc::open(c"/dev/null".as_ptr(), libc::O_RDWR | libc::O_CLOEXEC);
        if devnull >= 0 {
            let null_targets: &[libc::c_int] = if stderr_fd.is_some() {
                &[0, 1]
            } else {
                &[0, 1, 2]
            };
            for &target in null_targets {
                let _ = libc::dup2(devnull, target);
            }
            if let Some(err_fd) = stderr_fd {
                let _ = libc::dup2(err_fd, 2);
            }
            if devnull > 2 {
                let _ = libc::close(devnull);
            }
        } else if let Some(err_fd) = stderr_fd {
            let _ = libc::dup2(err_fd, 2);
        }
        let _ = libc::syscall(libc::SYS_close_range, 3_u32, u32::MAX, 0);
    }

    let was_broker_profile =
        fs::read_to_string(APPARMOR_CURRENT).is_ok_and(|current| current.trim() == APPARMOR_BROKER);
    if was_broker_profile {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let changed = fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_CLOEXEC | libc::O_NOFOLLOW)
            .open(APPARMOR_CURRENT)
            .and_then(|mut file| file.write_all(APPARMOR_CHANGE_ADMITTED));
        if changed.is_err() {
            return None;
        }
        let verified = fs::read_to_string(APPARMOR_CURRENT)
            .is_ok_and(|current| current.trim() == APPARMOR_ADMITTED);
        if !verified {
            return None;
        }
    }

    let header = CapabilityHeader {
        version: LINUX_CAPABILITY_VERSION_3,
        pid: 0,
    };
    let data = [CapabilityData {
        effective: 0,
        permitted: 0,
        inheritable: 0,
    }; 2];
    // SAFETY: `prctl` and `capset` receive valid scalar arguments and stack-allocated
    // version-3 capability structures matching admitted worker privilege drop.
    let dropped = unsafe {
        libc::prctl(
            PR_CAP_AMBIENT,
            PR_CAP_AMBIENT_CLEAR_ALL,
            0_u64,
            0_u64,
            0_u64,
        ) == 0
            && libc::syscall(
                libc::SYS_capset,
                &header as *const CapabilityHeader,
                data.as_ptr(),
            ) == 0
            && libc::prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0
    };
    if !dropped {
        return None;
    }
    Some(was_broker_profile)
}

fn wait_probe_child(pid: libc::pid_t) -> bool {
    wait_probe_child_outcome(pid, None).0
}

fn drain_nonblocking_stderr(pipe: &mut Option<std::os::unix::io::OwnedFd>, captured: &mut Vec<u8>) {
    const MAX_CAPTURE_BYTES: usize = 4096;
    let Some(file) = pipe.as_mut() else {
        return;
    };
    let fd = std::os::unix::io::AsRawFd::as_raw_fd(file);
    let mut chunk = [0u8; 512];
    loop {
        // SAFETY: `fd` is a valid open pipe read descriptor with `O_NONBLOCK`.
        let n = unsafe { libc::read(fd, chunk.as_mut_ptr().cast(), chunk.len()) };
        if n > 0 {
            let take = (n as usize).min(MAX_CAPTURE_BYTES.saturating_sub(captured.len()));
            captured.extend_from_slice(&chunk[..take]);
            continue;
        }
        if n == 0 {
            *pipe = None;
            break;
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        if err.kind() != std::io::ErrorKind::WouldBlock {
            *pipe = None;
        }
        break;
    }
}

fn format_probe_failure(reason: String, captured: &[u8]) -> String {
    let text = String::from_utf8_lossy(captured);
    let trimmed = text.trim();
    if trimmed.is_empty() {
        reason
    } else {
        format!("{reason}: {trimmed}")
    }
}

fn wait_probe_child_outcome(
    pid: libc::pid_t,
    mut stderr_pipe: Option<std::os::unix::io::OwnedFd>,
) -> (bool, Option<String>) {
    if let Some(fd) = stderr_pipe
        .as_ref()
        .map(std::os::unix::io::AsRawFd::as_raw_fd)
    {
        // SAFETY: `fd` is our valid open read end of the probe pipe.
        unsafe {
            let flags = libc::fcntl(fd, libc::F_GETFL);
            if flags >= 0 {
                let _ = libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK);
            }
        }
    }
    let mut captured = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    let mut status: libc::c_int = 0;
    loop {
        drain_nonblocking_stderr(&mut stderr_pipe, &mut captured);
        // SAFETY: `status` is a valid out-pointer for `waitpid` on our child `pid`.
        let waited = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
        if waited == pid {
            drain_nonblocking_stderr(&mut stderr_pipe, &mut captured);
            if libc::WIFEXITED(status) && libc::WEXITSTATUS(status) == 0 {
                return (true, None);
            }
            let reason = if libc::WIFEXITED(status) {
                format!("exit status {}", libc::WEXITSTATUS(status))
            } else if libc::WIFSIGNALED(status) {
                format!("signal {}", libc::WTERMSIG(status))
            } else {
                format!("raw status {status}")
            };
            return (false, Some(format_probe_failure(reason, &captured)));
        }
        if waited < 0 {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            drain_nonblocking_stderr(&mut stderr_pipe, &mut captured);
            return (
                false,
                Some(format_probe_failure(
                    format!("waitpid failed: {err}"),
                    &captured,
                )),
            );
        }
        if std::time::Instant::now() >= deadline {
            // SAFETY: `pid` is our still-unreaped child process.
            unsafe {
                let _ = libc::kill(pid, libc::SIGKILL);
                let _ = libc::waitpid(pid, &mut status, 0);
            }
            drain_nonblocking_stderr(&mut stderr_pipe, &mut captured);
            return (
                false,
                Some(format_probe_failure(
                    "timed out after 5s".to_owned(),
                    &captured,
                )),
            );
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

fn run_admitted_probe(kind: LocalProbeKind) -> bool {
    // SAFETY: `fork` runs during single-threaded broker startup; the child performs only
    // bounded kernel probes and terminates via `_exit`.
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        return false;
    }
    if pid == 0 {
        let code = (|| -> i32 {
            let Some(was_broker_profile) = prepare_admitted_probe_child() else {
                return 1;
            };

            // SAFETY: `access` inspects static NUL-terminated paths.
            let bwrap_available =
                unsafe { libc::access(c"/usr/bin/bwrap".as_ptr(), libc::X_OK) == 0 };
            if bwrap_available {
                // SAFETY: `access` inspects static NUL-terminated candidate paths.
                let true_bin =
                    if unsafe { libc::access(c"/usr/bin/true".as_ptr(), libc::X_OK) } == 0 {
                        c"/usr/bin/true"
                    } else {
                        c"/bin/true"
                    };
                let args = [
                    c"/usr/bin/bwrap".as_ptr(),
                    c"--unshare-user".as_ptr(),
                    c"--ro-bind".as_ptr(),
                    c"/".as_ptr(),
                    c"/".as_ptr(),
                    true_bin.as_ptr(),
                    std::ptr::null(),
                ];
                // SAFETY: `args` is a NUL-terminated array of valid C string pointers.
                unsafe {
                    libc::execv(c"/usr/bin/bwrap".as_ptr(), args.as_ptr());
                }
                return 1;
            }

            if matches!(kind, LocalProbeKind::NativeBwrap) || was_broker_profile {
                return 1;
            }

            // SAFETY: `geteuid`, `getegid`, and `unshare(CLONE_NEWUSER)` take no pointers.
            let (uid, gid, unshared) = unsafe {
                (
                    libc::geteuid(),
                    libc::getegid(),
                    libc::unshare(libc::CLONE_NEWUSER),
                )
            };
            if unshared != 0 {
                return 1;
            }
            let _ = fs::write("/proc/self/setgroups", b"deny");
            if fs::write("/proc/self/uid_map", format!("0 {uid} 1\n")).is_err()
                || fs::write("/proc/self/gid_map", format!("0 {gid} 1\n")).is_err()
            {
                return 1;
            }
            0
        })();
        // SAFETY: `_exit` terminates the forked probe child immediately.
        unsafe { libc::_exit(code) };
    }
    wait_probe_child(pid)
}

fn is_root_owned_executable_file(path: &Path) -> bool {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    !meta.file_type().is_symlink()
        && meta.is_file()
        && meta.uid() == 0
        && meta.gid() == 0
        && (meta.permissions().mode() & 0o022 == 0)
        && (meta.permissions().mode() & 0o111 != 0)
}

fn is_root_owned_dir(path: &Path) -> bool {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    !meta.file_type().is_symlink()
        && meta.is_dir()
        && meta.uid() == 0
        && meta.gid() == 0
        && (meta.permissions().mode() & 0o022 == 0)
}

fn create_image_probe_dir(
    prefix: &str,
) -> Option<(
    std::path::PathBuf,
    std::path::PathBuf,
    std::path::PathBuf,
    std::path::PathBuf,
)> {
    let base = std::env::temp_dir().join(format!("{prefix}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    let rootfs = base.join("rootfs");
    let workspace = base.join("workspace");
    let scratch = base.join("scratch");
    for sub in ["dev", "etc", "proc", "sys", "tmp", "usr/bin", "workspace"] {
        fs::create_dir_all(rootfs.join(sub)).ok()?;
    }
    fs::create_dir_all(&workspace).ok()?;
    fs::create_dir_all(&scratch).ok()?;
    Some((base, rootfs, workspace, scratch))
}

fn run_local_image_enter_probe() -> bool {
    let exe = Path::new("/usr/libexec/agcoord/agcoord-image");
    if !is_root_owned_executable_file(exe) {
        return false;
    }
    let Some((base, rootfs, workspace, scratch)) = create_image_probe_dir("agcoord-img-probe")
    else {
        return false;
    };
    let ok = run_probe_exec(
        exe,
        &[
            "--rootfs".to_owned(),
            rootfs.display().to_string(),
            "--workspace".to_owned(),
            workspace.display().to_string(),
            "--scratch".to_owned(),
            scratch.display().to_string(),
            "--uid".to_owned(),
            "0".to_owned(),
            "--gid".to_owned(),
            "0".to_owned(),
            "--chdir".to_owned(),
            "/workspace".to_owned(),
            "--probe".to_owned(),
        ],
    );
    let _ = fs::remove_dir_all(&base);
    ok
}

fn run_local_image_bwrap_probe() -> bool {
    let exe = Path::new("/usr/libexec/agcoord/agcoord-image-bwrap");
    let nested = Path::new("/usr/libexec/agcoord/nested-bwrap");
    if !is_root_owned_executable_file(exe)
        || !is_root_owned_dir(nested)
        || !is_root_owned_dir(&nested.join("usr"))
        || !is_root_owned_dir(&nested.join("usr/bin"))
        || !is_root_owned_executable_file(&nested.join("usr/bin/bwrap"))
    {
        return false;
    }
    let Some((base, rootfs, workspace, scratch)) =
        create_image_probe_dir("agcoord-img-bwrap-probe")
    else {
        return false;
    };
    let ok = run_probe_exec(
        exe,
        &[
            "--rootfs".to_owned(),
            rootfs.display().to_string(),
            "--workspace".to_owned(),
            workspace.display().to_string(),
            "--scratch".to_owned(),
            scratch.display().to_string(),
            "--uid".to_owned(),
            "0".to_owned(),
            "--gid".to_owned(),
            "0".to_owned(),
            "--chdir".to_owned(),
            "/workspace".to_owned(),
            "--bwrap".to_owned(),
            "--".to_owned(),
            "/usr/bin/bwrap".to_owned(),
            "--unshare-user".to_owned(),
            "--ro-bind".to_owned(),
            "/".to_owned(),
            "/".to_owned(),
            "/usr/bin/bwrap".to_owned(),
            "--version".to_owned(),
        ],
    );
    let _ = fs::remove_dir_all(&base);
    ok
}

fn run_probe_exec(executable: &Path, args: &[String]) -> bool {
    let (ok, diagnostic) = run_probe_exec_with_diagnostic(executable, args);
    if !ok && let Some(diag) = diagnostic {
        eprintln!(
            "agcoord-broker: startup probe {} failed: {diag}",
            executable.display()
        );
    }
    ok
}

fn run_probe_exec_with_diagnostic(executable: &Path, args: &[String]) -> (bool, Option<String>) {
    use std::os::unix::io::FromRawFd;
    let Ok(c_exe) = std::ffi::CString::new(executable.as_os_str().as_encoded_bytes()) else {
        return (false, Some("executable path contains NUL".to_owned()));
    };
    let Ok(c_args) = args
        .iter()
        .map(|arg| std::ffi::CString::new(arg.as_str()))
        .collect::<std::result::Result<Vec<_>, _>>()
    else {
        return (false, Some("probe argument contains NUL".to_owned()));
    };
    let mut pipe_fds = [-1 as libc::c_int; 2];
    // SAFETY: `pipe_fds` is a valid two-element buffer.
    let has_pipe = unsafe { libc::pipe2(pipe_fds.as_mut_ptr(), libc::O_CLOEXEC) } == 0;
    // SAFETY: `fork` runs during single-threaded broker startup; child closes fds, drops privs
    // matching admitted jobs, and execs `executable`.
    let pid = unsafe { libc::fork() };
    if pid < 0 {
        let err = std::io::Error::last_os_error();
        if has_pipe {
            unsafe {
                let _ = libc::close(pipe_fds[0]);
                let _ = libc::close(pipe_fds[1]);
            }
        }
        return (false, Some(format!("fork failed: {err}")));
    }
    if pid == 0 {
        let code = (|| -> i32 {
            let err_fd = has_pipe.then_some(pipe_fds[1]);
            if prepare_admitted_probe_child_with_stderr(err_fd).is_none() {
                eprintln!("probe child could not drop privileges or transition AppArmor profile");
                return 1;
            }
            let mut argv_ptrs = Vec::with_capacity(c_args.len() + 2);
            argv_ptrs.push(c_exe.as_ptr());
            for arg in &c_args {
                argv_ptrs.push(arg.as_ptr());
            }
            argv_ptrs.push(std::ptr::null());
            // SAFETY: pointers remain valid until execv replaces the image.
            unsafe {
                libc::execv(c_exe.as_ptr(), argv_ptrs.as_ptr());
            }
            let err = std::io::Error::last_os_error();
            eprintln!("execv({}) failed: {err}", executable.display());
            1
        })();
        // SAFETY: `_exit` terminates forked child on failure.
        unsafe { libc::_exit(code) };
    }
    let read_fd = if has_pipe {
        // SAFETY: parent closes write end and owns read end via `OwnedFd`.
        unsafe {
            let _ = libc::close(pipe_fds[1]);
            Some(std::os::unix::io::OwnedFd::from_raw_fd(pipe_fds[0]))
        }
    } else {
        None
    };
    wait_probe_child_outcome(pid, read_fd)
}

fn rollover_text(minutes: u32) -> String {
    format!("{:02}:{:02}", minutes / 60, minutes % 60)
}

fn parse_rollover(value: &str) -> Option<u32> {
    let (hours, minutes) = value.split_once(':')?;
    if hours.len() != 2 || minutes.len() != 2 {
        return None;
    }
    let hours: u32 = hours.parse().ok()?;
    let minutes: u32 = minutes.parse().ok()?;
    (hours < 24 && minutes < 60).then_some(hours * 60 + minutes)
}

impl Pool {
    fn parse(value: &Value) -> Result<Self> {
        let object = value
            .as_object()
            .ok_or_else(|| config_error("an overflow pool must be an object"))?;
        let allowed = [
            "name",
            "capacities",
            "max_claim",
            "shapes",
            "executor",
            "wait_threshold",
            "max_start_wait",
            "max_runtime",
            "budget",
            "cpu_hour_price",
            "privileged",
            "capabilities",
            "failure_threshold",
            "probe_after",
        ];
        if let Some(unknown) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
            return Err(config_error(format!(
                "overflow pool has unknown key {unknown}"
            )));
        }
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| name_valid(name))
            .ok_or_else(|| config_error("overflow pool name is missing or invalid"))?
            .to_owned();
        if name == LOCAL_RUNTIME {
            return Err(config_error(
                "overflow pool name local is reserved for the native host runtime",
            ));
        }
        let capacities = object
            .get("capacities")
            .and_then(Value::as_object)
            .filter(|capacities| !capacities.is_empty())
            .ok_or_else(|| {
                config_error(format!("overflow pool {name} requires a capacities object"))
            })?
            .iter()
            .map(|(resource, units)| {
                let units = units
                    .as_u64()
                    .filter(|units| *units > 0 && *units <= i64::MAX as u64)
                    .filter(|_| name_valid(resource))
                    .ok_or_else(|| {
                        config_error(format!(
                            "overflow pool {name} capacity {resource} is invalid"
                        ))
                    })?;
                Ok((resource.clone(), units))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let max_claim = match object.get("max_claim") {
            None | Some(Value::Null) => BTreeMap::new(),
            Some(value) => value
                .as_object()
                .ok_or_else(|| {
                    config_error(format!("overflow pool {name} max_claim must be an object"))
                })?
                .iter()
                .map(|(resource, units)| {
                    let units = units
                        .as_u64()
                        .filter(|units| *units > 0)
                        .filter(|units| capacities.get(resource).is_some_and(|cap| units <= cap))
                        .ok_or_else(|| {
                            config_error(format!(
                                "overflow pool {name} max_claim {resource} must be a positive \
                                 amount no larger than the pool's capacity"
                            ))
                        })?;
                    Ok((resource.clone(), units))
                })
                .collect::<Result<BTreeMap<_, _>>>()?,
        };
        let configured_shapes =
            crate::placement::parse_shapes(object.get("shapes"), &name, &capacities, &max_claim)?;
        let shapes = configured_shapes
            .clone()
            .unwrap_or_else(|| vec![ExecutionShape::host(&capacities, &max_claim)]);
        let executor = object
            .get("executor")
            .and_then(Value::as_array)
            .filter(|executor| !executor.is_empty())
            .and_then(|executor| {
                executor
                    .iter()
                    .map(|argument| {
                        argument
                            .as_str()
                            .filter(|argument| !argument.contains('\0'))
                            .map(str::to_owned)
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .filter(|executor| !executor[0].is_empty())
            .ok_or_else(|| {
                config_error(format!(
                    "overflow pool {name} requires a non-empty executor command"
                ))
            })?;
        let wait_threshold = match object.get("wait_threshold") {
            None => 0,
            Some(value) => value
                .as_u64()
                .filter(|seconds| *seconds <= i64::MAX as u64)
                .ok_or_else(|| {
                    config_error(format!(
                        "overflow pool {name} wait_threshold must be whole seconds"
                    ))
                })?,
        };
        let max_runtime = object
            .get("max_runtime")
            .and_then(Value::as_u64)
            .filter(|seconds| *seconds > 0 && *seconds <= u64::from(u32::MAX))
            .ok_or_else(|| {
                config_error(format!(
                    "overflow pool {name} requires max_runtime in positive whole seconds"
                ))
            })?;
        let max_start_wait = match object.get("max_start_wait") {
            None => max_runtime.min(DEFAULT_START_ALLOWANCE),
            Some(value) => value
                .as_u64()
                .filter(|seconds| *seconds > 0 && *seconds <= u64::from(u32::MAX))
                .ok_or_else(|| {
                    config_error(format!(
                        "overflow pool {name} max_start_wait must be positive whole seconds"
                    ))
                })?,
        };
        let budget = match object.get("budget") {
            None | Some(Value::Null) => None,
            Some(value) => {
                let section = value.as_object().ok_or_else(|| {
                    config_error(format!("overflow pool {name} budget must be an object"))
                })?;
                if let Some(unknown) = section
                    .keys()
                    .find(|key| !["cpu_hours_per_day", "rollover_utc"].contains(&key.as_str()))
                {
                    return Err(config_error(format!(
                        "overflow pool {name} budget has unknown key {unknown}"
                    )));
                }
                let hours = section
                    .get("cpu_hours_per_day")
                    .and_then(Value::as_f64)
                    .filter(|hours| hours.is_finite() && *hours > 0.0 && *hours <= 1.0e9)
                    .ok_or_else(|| {
                        config_error(format!(
                            "overflow pool {name} budget requires positive cpu_hours_per_day"
                        ))
                    })?;
                let rollover_minutes = match section.get("rollover_utc") {
                    None => 0,
                    Some(value) => value.as_str().and_then(parse_rollover).ok_or_else(|| {
                        config_error(format!(
                            "overflow pool {name} rollover_utc must be HH:MM in UTC"
                        ))
                    })?,
                };
                Some(Budget {
                    cpu_seconds: (hours * 3600.0).round() as u64,
                    rollover_minutes,
                })
            }
        };
        let cpu_hour_price = match object.get("cpu_hour_price") {
            None | Some(Value::Null) => None,
            Some(value) => Some(
                value
                    .as_f64()
                    .filter(|price| price.is_finite() && *price >= 0.0)
                    .ok_or_else(|| {
                        config_error(format!(
                            "overflow pool {name} cpu_hour_price must be a non-negative number"
                        ))
                    })?,
            ),
        };
        let privileged = match object.get("privileged") {
            None => false,
            Some(value) => value.as_bool().ok_or_else(|| {
                config_error(format!(
                    "overflow pool {name} privileged must be true or false"
                ))
            })?,
        };
        let mut capabilities =
            parse_capabilities_field(object.get("capabilities"), &format!("overflow pool {name}"))?;
        if privileged {
            capabilities.insert(USERNS_CAPABILITY.to_owned());
        }
        if capabilities.contains(USERNS_CAPABILITY) {
            capabilities.insert(BWRAP_CAPABILITY.to_owned());
        }
        let failure_threshold = match object.get("failure_threshold") {
            None => DEFAULT_FAILURE_THRESHOLD,
            Some(value) => value
                .as_u64()
                .filter(|count| *count >= 1 && *count <= u64::from(u32::MAX))
                .ok_or_else(|| {
                    config_error(format!(
                        "overflow pool {name} failure_threshold must be a positive integer"
                    ))
                })?,
        };
        let probe_after = match object.get("probe_after") {
            None => DEFAULT_PROBE_AFTER,
            Some(value) => value
                .as_u64()
                .filter(|seconds| *seconds >= 1 && *seconds <= u64::from(u32::MAX))
                .ok_or_else(|| {
                    config_error(format!(
                        "overflow pool {name} probe_after must be positive whole seconds"
                    ))
                })?,
        };
        Ok(Self {
            name,
            capacities,
            max_claim,
            configured_shapes,
            shapes,
            executor,
            wait_threshold,
            max_start_wait,
            max_runtime,
            budget,
            cpu_hour_price,
            privileged,
            capabilities,
            failure_threshold,
            probe_after,
        })
    }

    pub fn placement_pool(&self) -> PlacementPool {
        PlacementPool {
            name: self.name.clone(),
            capacities: self.capacities.clone(),
            capabilities: self.capabilities.clone(),
            shapes: self.shapes.clone(),
        }
    }

    /// The runtime view of one specific placed execution shape, so land batching onto a
    /// placed leader checks compatibility against the concrete shape already chosen.
    pub fn runtime_for_shape(&self, shape_name: Option<&str>) -> Runtime {
        let shapes = shape_name
            .and_then(|target| self.shapes.iter().find(|shape| shape.name == target))
            .map(|shape| vec![shape.clone()])
            .unwrap_or_else(|| self.shapes.clone());
        Runtime {
            name: self.name.clone(),
            capacities: self.capacities.clone(),
            max_claim: self.max_claim.clone(),
            privileged: self.privileged,
            capabilities: self.capabilities.clone(),
            shapes,
        }
    }

    /// The configuration form, which is also what the owner publishes for clients.
    pub fn to_value(&self) -> Value {
        let mut value = Map::new();
        value.insert("name".to_owned(), json!(self.name));
        value.insert("capacities".to_owned(), json!(self.capacities));
        value.insert("max_claim".to_owned(), json!(self.max_claim));
        if let Some(shapes) = &self.configured_shapes {
            value.insert(
                "shapes".to_owned(),
                Value::Array(shapes.iter().map(ExecutionShape::to_value).collect()),
            );
        }
        value.insert("executor".to_owned(), json!(self.executor));
        value.insert("wait_threshold".to_owned(), json!(self.wait_threshold));
        value.insert("max_start_wait".to_owned(), json!(self.max_start_wait));
        value.insert("max_runtime".to_owned(), json!(self.max_runtime));
        value.insert(
            "budget".to_owned(),
            self.budget.as_ref().map_or(Value::Null, |budget| {
                json!({
                    "cpu_hours_per_day": budget.cpu_seconds as f64 / 3600.0,
                    "rollover_utc": rollover_text(budget.rollover_minutes),
                })
            }),
        );
        value.insert("cpu_hour_price".to_owned(), json!(self.cpu_hour_price));
        value.insert("privileged".to_owned(), json!(self.privileged));
        value.insert("capabilities".to_owned(), json!(self.capabilities));
        value.insert(
            "failure_threshold".to_owned(),
            json!(self.failure_threshold),
        );
        value.insert("probe_after".to_owned(), json!(self.probe_after));
        Value::Object(value)
    }

    /// Whether at least one execution shape in this pool supplies `(resources, required_capabilities)`
    /// and fits the pool's total bucket capacities `C`.
    pub fn satisfies(
        &self,
        resources: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
    ) -> bool {
        self.placement_pool()
            .satisfies(resources, required_capabilities)
    }

    /// Whether at least one execution shape in this pool can ever place `(resources, required_capabilities)`
    /// including the pool's full daily CPU-hour budget.
    pub fn can_ever_place(
        &self,
        resources: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
    ) -> bool {
        self.preferred_eligible_shape(resources, required_capabilities)
            .is_some()
    }

    /// Every shape, by its configured order, that could take `(resources,
    /// required_capabilities)` on an idle pool with a whole budget day left.
    pub fn eligible_shapes(
        &self,
        resources: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
    ) -> Vec<(usize, &ExecutionShape)> {
        self.placement_pool()
            .eligible_shapes(resources, required_capabilities)
            .into_iter()
            .map(|(order, _)| (order, &self.shapes[order]))
            .filter(|(_, shape)| {
                self.budget.as_ref().is_none_or(|budget| {
                    self.shape_reservation(shape, resources) <= budget.cpu_seconds
                })
            })
            .collect()
    }

    /// The lowest-cost statically eligible shape whose worst-case reservation fits a whole
    /// budget day on this pool, if any.
    pub fn preferred_eligible_shape(
        &self,
        resources: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
    ) -> Option<&ExecutionShape> {
        let ranked_indices: Vec<usize> = self
            .placement_pool()
            .ranked_eligible_shapes(resources, required_capabilities)
            .into_iter()
            .map(|(idx, _)| idx)
            .collect();
        ranked_indices
            .into_iter()
            .map(|idx| &self.shapes[idx])
            .find(|shape| {
                self.budget.as_ref().is_none_or(|budget| {
                    self.shape_reservation(shape, resources) <= budget.cpu_seconds
                })
            })
    }

    /// Worst-case CPU-seconds reserved when placing `resources` on `shape`: actual provisioned
    /// vCPUs (`consume.cpu`) across the whole start wait and whole runtime.
    pub fn shape_reservation(
        &self,
        shape: &ExecutionShape,
        resources: &BTreeMap<String, u64>,
    ) -> u64 {
        shape
            .provisioned_cpus(resources, &self.capacities)
            .saturating_mul(self.max_start_wait.saturating_add(self.max_runtime))
    }

    /// Worst-case CPU-seconds reserved by the lowest-cost eligible shape for `resources`
    /// (or the pool's first shape when called with partial test claims).
    #[cfg(test)]
    pub fn reservation(&self, resources: &BTreeMap<String, u64>) -> u64 {
        let first_ranked = self
            .placement_pool()
            .ranked_eligible_shapes(resources, &BTreeSet::new())
            .into_iter()
            .map(|(idx, _)| idx)
            .next();
        if let Some(idx) = first_ranked {
            self.shape_reservation(&self.shapes[idx], resources)
        } else if let Some(first) = self.shapes.first() {
            self.shape_reservation(first, resources)
        } else {
            0
        }
    }
}

pub fn parse_pools(value: Option<&Value>) -> Result<Vec<Pool>> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let entries = value
        .as_array()
        .ok_or_else(|| config_error("broker configuration overflow_pools must be an array"))?;
    let mut pools = Vec::new();
    let mut names = BTreeSet::new();
    for entry in entries {
        let pool = Pool::parse(entry)?;
        if !names.insert(pool.name.clone()) {
            return Err(config_error(format!(
                "overflow pool {} is configured twice",
                pool.name
            )));
        }
        pools.push(pool);
    }
    Ok(pools)
}

pub fn load_pools(state_dir: &Path) -> Result<Vec<Pool>> {
    let text = match fs::read_to_string(state_dir.join("config.json")) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(config_error(format!(
                "cannot read broker configuration: {error}"
            )));
        }
    };
    let document: Value = serde_json::from_str(&text)
        .map_err(|_| config_error("broker configuration is not valid JSON"))?;
    parse_pools(document.get("overflow_pools"))
}

pub fn pools_json(pools: &[Pool]) -> String {
    Value::Array(pools.iter().map(Pool::to_value).collect()).to_string()
}

pub fn parse_pools_json(value: &str) -> Result<Vec<Pool>> {
    let invalid = || {
        AppError::new(
            "broker-owner-metadata-invalid",
            "live owner overflow pools are invalid",
        )
    };
    let value: Value = serde_json::from_str(value).map_err(|_| invalid())?;
    parse_pools(Some(&value)).map_err(|_| invalid())
}

/// Whether a placed run's executor reported that nothing started remotely.  A land reports
/// its gate's status (or exits directly with `EXECUTOR_NOT_STARTED_EXIT` if stopped before
/// its phase callback could commit); every other kind reports the executor's exit status.
pub fn executor_not_started(run: &RunRecord, exit_status: i64) -> bool {
    if run.kind == "land" {
        run.gate_exit_status == Some(EXECUTOR_NOT_STARTED_EXIT)
            || (run.gate_exit_status.is_none() && exit_status == EXECUTOR_NOT_STARTED_EXIT)
    } else {
        exit_status == EXECUTOR_NOT_STARTED_EXIT
    }
}

/// Whether the broker stopped a placed run at its start wait after the provider accepted it
/// (`submitted` or `scheduled` reported) and before any `running` report.  No verdict can come
/// from that attempt: a late `running` report is refused and the executor deletes the remote
/// job, so the run is requeued with a capacity backoff whatever the executor's exit.
pub fn stopped_waiting_for_capacity(
    connection: &Connection,
    run: &RunRecord,
    logs: &Path,
) -> Result<bool> {
    if crate::overflow_memory::requires_refusal(connection, run)?
        && !crate::overflow_memory::refusal_evidence(connection, run, logs)?
    {
        return Ok(false);
    }
    if !run.cancel_requested
        || run.failure_reason.as_deref() != Some(START_WAIT_EXCEEDED)
        || !schema_present(connection)?
    {
        return Ok(false);
    }
    Ok(connection
        .query_row(
            "SELECT (submitted_at IS NOT NULL OR scheduled_at IS NOT NULL) AND running_at IS NULL
               FROM overflow_placements WHERE run_id = ?1 AND settled = 0",
            params![run.run_id],
            |row| row.get::<_, bool>(0),
        )
        .optional()
        .map_err(map_database_error)?
        .unwrap_or(false))
}

/// Whether a placed run's executor reported that writing the build context failed before
/// the remote command started.  A command that already reported `running` and then exited
/// with `BUILD_CONTEXT_FAILED_EXIT` keeps its own failed verdict.
pub fn executor_build_context_failed(
    connection: &Connection,
    run: &RunRecord,
    exit_status: i64,
) -> Result<bool> {
    if run.kind == "land" {
        return Ok(run.gate_exit_status == Some(BUILD_CONTEXT_FAILED_EXIT)
            || (run.gate_exit_status.is_none() && exit_status == BUILD_CONTEXT_FAILED_EXIT));
    }
    if exit_status != BUILD_CONTEXT_FAILED_EXIT {
        return Ok(false);
    }
    if !schema_present(connection)? {
        return Ok(true);
    }
    let started: bool = connection
        .query_row(
            "SELECT running_at IS NOT NULL
               FROM overflow_placements WHERE run_id = ?1 AND settled = 0",
            params![run.run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?
        .unwrap_or(false);
    Ok(!started)
}

/// Whether a placed run's executor reported that it could not obtain a verdict.  A land
/// reports its gate's status; every other kind reports the executor's own exit status.
pub fn executor_failed(run: &RunRecord, exit_status: i64) -> bool {
    if run.kind == "land" {
        run.gate_exit_status == Some(EXECUTOR_FAILED_EXIT)
    } else {
        exit_status == EXECUTOR_FAILED_EXIT
    }
}

/// Whether the submitter allowed this row to run on another machine.
pub fn requested(environment: &BTreeMap<String, String>) -> bool {
    environment.get(ELIGIBLE).is_some_and(|value| value == "1")
}

const BACKOFF_COLUMNS: [&str; 7] = [
    "destination",
    "pool",
    "identity",
    "failures",
    "reason",
    "retry_at",
    "probe_run_id",
];
const MEMORY_ATTEMPTS_COLUMNS: [&str; 9] = [
    "run_id",
    "token",
    "destination",
    "identity",
    "measured",
    "finished_at",
    "exit_status",
    "collector_pid",
    "collector_token",
];
const CHARGE_HISTORY_COLUMNS: [&str; 6] = [
    "sequence",
    "run_id",
    "pool",
    "budget_day",
    "cpu_seconds",
    "placed_at",
];

fn optional_table_shapes_match(connection: &Connection) -> Result<bool> {
    Ok(
        crate::store::table_columns(connection, "overflow_memory_backoff")? == BACKOFF_COLUMNS
            && crate::store::table_columns(connection, "overflow_memory_attempts")?
                == MEMORY_ATTEMPTS_COLUMNS
            && crate::store::table_columns(connection, "overflow_charge_history")?
                == CHARGE_HISTORY_COLUMNS,
    )
}

fn validate_optional_table_shapes(connection: &Connection) -> Result<()> {
    let columns = crate::store::table_columns(connection, "overflow_memory_backoff")?;
    if !columns.is_empty() && columns != BACKOFF_COLUMNS {
        return Err(AppError::new(
            "broker-schema-invalid",
            "overflow memory destination cache has an unsupported shape",
        ));
    }

    let columns = crate::store::table_columns(connection, "overflow_memory_attempts")?;
    if !columns.is_empty() && columns != MEMORY_ATTEMPTS_COLUMNS {
        return Err(AppError::new(
            "broker-schema-invalid",
            "overflow memory attempts have an unsupported shape",
        ));
    }
    let columns = crate::store::table_columns(connection, "overflow_charge_history")?;
    if !columns.is_empty() && columns != CHARGE_HISTORY_COLUMNS {
        return Err(AppError::new(
            "broker-schema-invalid",
            "overflow charge history has an unsupported shape",
        ));
    }
    Ok(())
}

fn overflow_objects_present(connection: &Connection) -> Result<bool> {
    let count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE (type = 'table'
                    AND name IN (
                        'overflow_placements',
                        'overflow_charge_history',
                        'overflow_memory_backoff',
                        'overflow_memory_attempts',
                        'overflow_attempts',
                        'overflow_pool_state',
                        'overflow_exclusions',
                        'run_placement_scopes'
                    ))
                OR (type = 'index'
                    AND name IN (
                        'overflow_placements_budget',
                        'overflow_placements_live',
                        'overflow_charge_history_budget'
                    ))",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(count == 11)
}

/// Create the overflow tables, and add the stage columns to a placements table written
/// before they existed.  Its placements keep a null time for every stage.
pub fn ensure_schema(connection: &Connection) -> Result<()> {
    if optional_table_shapes_match(connection)?
        && overflow_objects_present(connection)?
        && missing_stage_columns(connection)?.is_empty()
    {
        return Ok(());
    }
    crate::store::with_immediate_transaction(connection, "overflow_schema_upgrade", |connection| {
        validate_optional_table_shapes(connection)?;
        if !overflow_objects_present(connection)? {
            connection
                .execute_batch(SCHEMA)
                .map_err(map_database_error)?;
        }
        for (table, column, definition) in missing_stage_columns(connection)? {
            connection
                .execute_batch(&format!(
                    "ALTER TABLE {table} ADD COLUMN {column} {definition};"
                ))
                .map_err(map_database_error)?;
        }
        Ok(())
    })
}

/// Add the stage columns to a placements table written before they existed, so that any
/// reader of a spool, not only a serving owner, can read stage times.  A spool without
/// overflow tables is left as it is.
pub fn ensure_stage_columns(connection: &Connection) -> Result<()> {
    if !schema_present(connection)? || missing_stage_columns(connection)?.is_empty() {
        return Ok(());
    }
    add_missing_stage_columns(connection)
}

fn missing_stage_columns(
    connection: &Connection,
) -> Result<Vec<(&'static str, &'static str, &'static str)>> {
    let mut missing = Vec::new();
    for (table, column, definition) in ADDED_COLUMNS {
        if !table_present(connection, table)? {
            continue;
        }
        let present: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info(?2) WHERE name = ?1",
                params![column, table],
                |row| row.get(0),
            )
            .map_err(map_database_error)?;
        if present == 0 {
            missing.push((table, column, definition));
        }
    }
    Ok(missing)
}

/// Add whatever stage columns are still missing.  Two first readers of an old spool may
/// both have seen them missing, so the columns are checked again under the write lock,
/// which a caller's own transaction already holds when there is one.
fn add_missing_stage_columns(connection: &Connection) -> Result<()> {
    crate::store::with_immediate_transaction(
        connection,
        "overflow_stage_columns_upgrade",
        |connection| {
            for (table, column, definition) in missing_stage_columns(connection)? {
                connection
                    .execute_batch(&format!(
                        "ALTER TABLE {table} ADD COLUMN {column} {definition};"
                    ))
                    .map_err(map_database_error)?;
            }
            Ok(())
        },
    )
}

/// The instant overflow timing measures against, as a stored UTC timestamp.
pub fn clock(connection: &Connection, state_dir: &Path) -> Result<String> {
    let offset = if cfg!(debug_assertions) {
        fs::read_to_string(state_dir.join(TEST_CLOCK_FILE))
            .ok()
            .and_then(|text| text.trim().parse::<i64>().ok())
            .unwrap_or(0)
    } else {
        0
    };
    connection
        .query_row(
            "SELECT strftime('%Y-%m-%dT%H:%M:%fZ', 'now', ?1)",
            params![format!("{offset:+} seconds")],
            |row| row.get(0),
        )
        .map_err(map_database_error)
}

pub(crate) fn table_present(connection: &Connection, table: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1",
            params![table],
            |_| Ok(()),
        )
        .optional()
        .map(|found| found.is_some())
        .map_err(map_database_error)
}

fn schema_present(connection: &Connection) -> Result<bool> {
    table_present(connection, "overflow_placements")
}

/// The pools each live row may no longer be placed on, because a placement there failed
/// before start.  Empty for a spool written before exclusions existed.
pub fn exclusions(connection: &Connection) -> Result<BTreeMap<String, BTreeSet<String>>> {
    let mut selected: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    if !table_present(connection, "overflow_exclusions")? {
        return Ok(selected);
    }
    let mut statement = connection
        .prepare("SELECT run_id, pool FROM overflow_exclusions")
        .map_err(map_database_error)?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(map_database_error)?;
    for row in rows {
        let (run_id, pool) = row.map_err(map_database_error)?;
        selected.entry(run_id).or_default().insert(pool);
    }
    Ok(selected)
}

/// The pools one row may no longer be placed on.
pub fn excluded_pools(connection: &Connection, run_id: &str) -> Result<BTreeSet<String>> {
    Ok(exclusions(connection)?.remove(run_id).unwrap_or_default())
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlacementRecord {
    pub pool: String,
    pub shape: Option<String>,
    pub consume: Option<BTreeMap<String, u64>>,
}

fn has_shape_columns(connection: &Connection) -> Result<bool> {
    if !schema_present(connection)? {
        return Ok(false);
    }
    let count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('overflow_placements')
             WHERE name IN ('shape', 'consume_json')",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(count == 2)
}

fn parse_stored_consume(raw: Option<String>) -> Option<BTreeMap<String, u64>> {
    raw.and_then(|text| serde_json::from_str::<BTreeMap<String, u64>>(&text).ok())
}

/// Live placement records (`settled = 0`) keyed by run ID, including recorded shape and
/// bucket consumption vector.
pub fn live_placement_records(
    connection: &Connection,
) -> Result<BTreeMap<String, PlacementRecord>> {
    if !schema_present(connection)? {
        return Ok(BTreeMap::new());
    }
    let mut records = BTreeMap::new();
    if has_shape_columns(connection)? {
        let mut statement = connection
            .prepare(
                "SELECT run_id, pool, shape, consume_json
                 FROM overflow_placements WHERE settled = 0",
            )
            .map_err(map_database_error)?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })
            .map_err(map_database_error)?;
        for row in rows {
            let (run_id, pool, shape, consume_raw) = row.map_err(map_database_error)?;
            records.insert(
                run_id,
                PlacementRecord {
                    pool,
                    shape,
                    consume: parse_stored_consume(consume_raw),
                },
            );
        }
    } else {
        for (run_id, pool) in placements(connection, true)? {
            records.insert(
                run_id,
                PlacementRecord {
                    pool,
                    shape: None,
                    consume: None,
                },
            );
        }
    }
    Ok(records)
}

/// The recorded placement shape of each requested run ID that has one.
pub fn shapes_for<'a>(
    connection: &Connection,
    run_ids: impl IntoIterator<Item = &'a str>,
) -> Result<BTreeMap<String, String>> {
    if !has_shape_columns(connection)? {
        return Ok(BTreeMap::new());
    }
    let mut statement = connection
        .prepare("SELECT shape FROM overflow_placements WHERE run_id = ?1")
        .map_err(map_database_error)?;
    let mut selected = BTreeMap::new();
    for run_id in run_ids {
        let shape = statement
            .query_row(params![run_id], |row| row.get::<_, Option<String>>(0))
            .optional()
            .map_err(map_database_error)?
            .flatten();
        if let Some(shape) = shape {
            selected.insert(run_id.to_owned(), shape);
        }
    }
    Ok(selected)
}

fn placements(connection: &Connection, live_only: bool) -> Result<BTreeMap<String, String>> {
    if !schema_present(connection)? {
        return Ok(BTreeMap::new());
    }
    let query = if live_only {
        "SELECT run_id, pool FROM overflow_placements WHERE settled = 0"
    } else {
        "SELECT run_id, pool FROM overflow_placements"
    };
    let mut statement = connection.prepare(query).map_err(map_database_error)?;
    let rows = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(map_database_error)?;
    rows.collect::<std::result::Result<BTreeMap<_, _>, _>>()
        .map_err(map_database_error)
}

/// The pool of every run that still holds pool capacity, by run ID.
pub fn live_placements(connection: &Connection) -> Result<BTreeMap<String, String>> {
    placements(connection, true)
}

/// The pool of each requested run ID that has a recorded placement.
pub fn placements_for<'a>(
    connection: &Connection,
    run_ids: impl IntoIterator<Item = &'a str>,
) -> Result<BTreeMap<String, String>> {
    if !schema_present(connection)? {
        return Ok(BTreeMap::new());
    }
    let mut statement = connection
        .prepare("SELECT pool FROM overflow_placements WHERE run_id = ?1")
        .map_err(map_database_error)?;
    let mut selected = BTreeMap::new();
    for run_id in run_ids {
        let pool = statement
            .query_row(params![run_id], |row| row.get::<_, String>(0))
            .optional()
            .map_err(map_database_error)?;
        if let Some(pool) = pool {
            selected.insert(run_id.to_owned(), pool);
        }
    }
    Ok(selected)
}

/// All pool names (including `local`) represented across durable runs in the spool.
pub fn known_pools(connection: &Connection) -> Result<BTreeSet<String>> {
    if !schema_present(connection)? {
        let any_run: bool = connection
            .query_row("SELECT EXISTS(SELECT 1 FROM runs)", [], |row| row.get(0))
            .map_err(map_database_error)?;
        return Ok(if any_run {
            BTreeSet::from([LOCAL_RUNTIME.to_owned()])
        } else {
            BTreeSet::new()
        });
    }
    let mut pools = BTreeSet::new();
    let mut statement = connection
        .prepare(
            "SELECT DISTINCT p.pool
             FROM overflow_placements p
             WHERE EXISTS (SELECT 1 FROM runs r WHERE r.run_id = p.run_id)",
        )
        .map_err(map_database_error)?;
    let rows = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(map_database_error)?;
    for row in rows {
        pools.insert(row.map_err(map_database_error)?);
    }
    let any_local: bool = connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM runs r
                 WHERE NOT EXISTS (
                     SELECT 1 FROM overflow_placements p WHERE p.run_id = r.run_id
                 )
             )",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    if any_local {
        pools.insert(LOCAL_RUNTIME.to_owned());
    }
    Ok(pools)
}

/// Whether the placements table exists in this spool.
pub fn has_placements_table(connection: &Connection) -> Result<bool> {
    schema_present(connection)
}

/// The summed bucket deductions of the running rows placed in one pool: each placement's
/// recorded `consume` vector, falling back to `run.resources` only for pre-shape spool rows.
pub fn pool_allocations_from_records(
    active: &[RunRecord],
    live_records: &BTreeMap<String, PlacementRecord>,
    pool: &str,
) -> BTreeMap<String, u64> {
    let mut used = BTreeMap::new();
    for run in active {
        let Some(record) = live_records.get(&run.run_id) else {
            continue;
        };
        if record.pool != pool {
            continue;
        }
        let source = record.consume.as_ref().unwrap_or(&run.resources);
        for (name, units) in source {
            if *units == 0 {
                continue;
            }
            let entry = used.entry(name.clone()).or_insert(0_u64);
            *entry = entry.saturating_add(*units);
        }
    }
    used
}

fn budget_day(connection: &Connection, budget: Option<&Budget>) -> Result<String> {
    let minutes = budget.map_or(0, |budget| budget.rollover_minutes);
    connection
        .query_row(
            "SELECT strftime('%Y-%m-%d', 'now', ?1)",
            params![format!("-{minutes} minutes")],
            |row| row.get(0),
        )
        .map_err(map_database_error)
}

/// The CPU-seconds charged to the pool's current budget day: reservations of running
/// rows plus the settled use of finished ones.
pub fn budget_used(connection: &Connection, pool: &Pool) -> Result<u64> {
    if !schema_present(connection)? {
        return Ok(0);
    }
    let day = budget_day(connection, pool.budget.as_ref())?;
    let used: i64 = connection
        .query_row(
            "SELECT COALESCE(SUM(cpu_seconds), 0) FROM overflow_placements
             WHERE pool = ?1 AND budget_day = ?2",
            params![pool.name, day],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    let previous: i64 = if table_present(connection, "overflow_charge_history")? {
        connection.query_row("SELECT COALESCE(SUM(cpu_seconds),0) FROM overflow_charge_history WHERE pool=?1 AND budget_day=?2",params![pool.name,day],|row| row.get(0)).map_err(map_database_error)?
    } else {
        0
    };
    Ok((used.max(0) as u64).saturating_add(previous.max(0) as u64))
}

pub struct PoolOfferSelection {
    pub offer: PoolOffer,
    pub shape: Option<(usize, ExecutionShape)>,
    pub retry_in: Option<f64>,
}

impl PoolOfferSelection {
    fn unavailable(retry_in: Option<f64>) -> Self {
        Self {
            offer: PoolOffer::Unavailable,
            shape: None,
            retry_in,
        }
    }
}

/// Decide what `pool` can do now for a row whose local blockers allow it to overflow,
/// measured against the overflow clock `now`, returning the offer, the chosen
/// `(shape_order, ExecutionShape)` when `PoolOffer::Places`, and the earliest time threshold
/// (in seconds) that could change the answer without a spool change.
#[allow(clippy::too_many_arguments)]
pub fn pool_offer_selection(
    connection: &Connection,
    pool: &Pool,
    resources: &BTreeMap<String, u64>,
    allowed_runtimes: Option<&BTreeSet<String>>,
    required_capabilities: &BTreeSet<String>,
    excluded: &BTreeSet<String>,
    waited: f64,
    active: &[RunRecord],
    _placed: &BTreeMap<String, String>,
    now: &str,
    reservation: Option<&Reservation>,
) -> Result<PoolOfferSelection> {
    if allowed_runtimes.is_some_and(|allowed| !allowed.contains(&pool.name))
        || !pool.satisfies(resources, required_capabilities)
    {
        return Ok(PoolOfferSelection::unavailable(None));
    }
    if excluded.contains(&pool.name) {
        return Ok(PoolOfferSelection {
            offer: PoolOffer::Excluded,
            shape: None,
            retry_in: None,
        });
    }
    let threshold = pool.wait_threshold as f64;
    if waited < threshold {
        return Ok(PoolOfferSelection::unavailable(Some(threshold - waited)));
    }
    let live_records = live_placement_records(connection)?;
    let pool_used = pool_allocations_from_records(active, &live_records, &pool.name);
    let placement_pool = pool.placement_pool();
    let feasible = placement_pool.feasible_shapes(resources, required_capabilities, &pool_used);
    if feasible.is_empty() {
        return Ok(PoolOfferSelection::unavailable(None));
    }
    if let Some(remaining) = capacity_backoff_remaining(connection, &pool.name, now)? {
        return Ok(PoolOfferSelection {
            offer: PoolOffer::BackingOff,
            shape: None,
            retry_in: Some(remaining),
        });
    }
    let Some(opens_in) = unavailable_wait(connection, pool, &pool_used)? else {
        return Ok(PoolOfferSelection::unavailable(None));
    };
    if opens_in > 0.0 {
        return Ok(PoolOfferSelection::unavailable(Some(opens_in)));
    }
    let budget_used = match &pool.budget {
        Some(_) => budget_used(connection, pool)?,
        None => 0,
    };
    let affordable: Vec<_> = feasible
        .into_iter()
        .filter(|(_, shape)| {
            pool.budget.as_ref().is_none_or(|budget| {
                budget_used.saturating_add(pool.shape_reservation(shape, resources))
                    <= budget.cpu_seconds
            })
        })
        .collect();
    if affordable.is_empty() {
        return Ok(PoolOfferSelection {
            offer: PoolOffer::BudgetShort,
            shape: None,
            retry_in: Some(budget_rollover_in(connection, pool)?),
        });
    }
    let unreserved = affordable.into_iter().find(|(_, shape)| {
        !reserved_against(reservation, pool, shape, resources, &pool_used, budget_used)
    });
    Ok(match unreserved {
        Some((order, shape)) => PoolOfferSelection {
            offer: PoolOffer::Places,
            shape: Some((order, shape.clone())),
            retry_in: None,
        },
        None => PoolOfferSelection {
            offer: PoolOffer::Reserved,
            shape: None,
            retry_in: None,
        },
    })
}

/// Whether placing `resources` on `shape` would take what `reservation` holds on `pool`.
/// The caller passes only a reservation that restricts the row there.
fn reserved_against(
    reservation: Option<&Reservation>,
    pool: &Pool,
    shape: &ExecutionShape,
    resources: &BTreeMap<String, u64>,
    used: &BTreeMap<String, u64>,
    budget_used: u64,
) -> bool {
    reservation.is_some_and(|reservation| {
        reservation.conflicts(
            &shape.consume_for(resources, &pool.capacities),
            used,
            &pool.capacities,
        ) || pool.budget.as_ref().is_some_and(|budget| {
            reservation.conflicts_with_budget(
                pool.shape_reservation(shape, resources),
                budget_used,
                budget.cpu_seconds,
            )
        })
    })
}

/// What decides placement on one pool at one instant, read once for all queued rows.
pub struct PoolState {
    pub used: BTreeMap<String, u64>,
    budget_used: u64,
    /// Seconds left of a capacity backoff in force.
    backing_off: Option<f64>,
    /// As `unavailable_wait`: zero when the pool accepts work.
    opens_in: Option<f64>,
    /// Seconds until the budget day rolls over, on a pool with a budget.
    rollover_in: Option<f64>,
    /// Each running placement's worst-case remaining seconds and bucket deductions, the
    /// first to end first.
    releases: Vec<(f64, BTreeMap<String, u64>)>,
}

impl PoolState {
    pub fn load(
        connection: &Connection,
        pool: &Pool,
        active: &[RunRecord],
        records: &BTreeMap<String, PlacementRecord>,
        now: &str,
    ) -> Result<Self> {
        let used = pool_allocations_from_records(active, records, &pool.name);
        let mut releases = Vec::new();
        for run in active {
            let Some(record) = records
                .get(&run.run_id)
                .filter(|record| record.pool == pool.name)
            else {
                continue;
            };
            // Until the command is reported running, its start wait may still pass in full.
            let remaining: f64 = connection
                .query_row(
                    "SELECT CASE WHEN running_at IS NULL
                                 THEN ?3 + ?4 - (julianday(?2) - julianday(placed_at)) * 86400.0
                                 ELSE ?4 - (julianday(?2) - julianday(running_at)) * 86400.0
                            END
                     FROM overflow_placements WHERE run_id = ?1",
                    params![
                        run.run_id,
                        now,
                        pool.max_start_wait as f64,
                        pool.max_runtime as f64
                    ],
                    |row| row.get(0),
                )
                .map_err(map_database_error)?;
            let consume = record.consume.as_ref().unwrap_or(&run.resources).clone();
            releases.push((remaining.max(0.0), consume));
        }
        releases.sort_by(|(left, _), (right, _)| left.total_cmp(right));
        Ok(Self {
            budget_used: match &pool.budget {
                Some(_) => budget_used(connection, pool)?,
                None => 0,
            },
            backing_off: capacity_backoff_remaining(connection, &pool.name, now)?,
            opens_in: unavailable_wait(connection, pool, &used)?,
            rollover_in: match &pool.budget {
                Some(_) => Some(budget_rollover_in(connection, pool)?),
                None => None,
            },
            releases,
            used,
        })
    }

    /// An open pool without a budget whose running placements end as `releases` says.
    #[cfg(test)]
    pub fn with_releases(releases: &[(f64, BTreeMap<String, u64>)]) -> Self {
        let mut used = BTreeMap::new();
        for (bucket, units) in releases.iter().flat_map(|(_, released)| released) {
            *used.entry(bucket.clone()).or_insert(0) += units;
        }
        Self {
            used,
            budget_used: 0,
            backing_off: None,
            opens_in: Some(0.0),
            rollover_in: None,
            releases: releases.to_vec(),
        }
    }

    #[cfg(test)]
    pub fn backing_off(mut self) -> Self {
        self.backing_off = Some(60.0);
        self
    }

    /// The states of `pools`, by pool name.
    pub fn load_all(
        connection: &Connection,
        pools: &[Pool],
        active: &[RunRecord],
        now: &str,
    ) -> Result<BTreeMap<String, Self>> {
        if pools.is_empty() {
            return Ok(BTreeMap::new());
        }
        let records = live_placement_records(connection)?;
        pools
            .iter()
            .map(|pool| {
                Ok((
                    pool.name.clone(),
                    Self::load(connection, pool, active, &records, now)?,
                ))
            })
            .collect()
    }

    /// Whether the pool accepts new placements, capacity aside.
    pub fn open(&self) -> bool {
        self.backing_off.is_none() && self.opens_in == Some(0.0)
    }

    /// The earliest moment, in seconds, at which time alone could open the pool or renew its
    /// budget.
    pub fn changes_in(&self) -> Option<f64> {
        [
            self.backing_off,
            self.opens_in.filter(|seconds| *seconds > 0.0),
            self.rollover_in,
        ]
        .into_iter()
        .flatten()
        .min_by(f64::total_cmp)
    }

    /// Whether what is left of today's budget covers the worst case of `shape`.
    pub fn budget_covers(
        &self,
        pool: &Pool,
        shape: &ExecutionShape,
        resources: &BTreeMap<String, u64>,
    ) -> bool {
        pool.budget.as_ref().is_none_or(|budget| {
            self.budget_used
                .saturating_add(pool.shape_reservation(shape, resources))
                <= budget.cpu_seconds
        })
    }

    /// Worst-case seconds until `consume` fits, when running placements end at their bounds
    /// and nothing new is placed; `None` when it does not fit even then.
    pub fn drains_in(
        &self,
        consume: &BTreeMap<String, u64>,
        capacities: &BTreeMap<String, u64>,
    ) -> Option<f64> {
        let mut used = self.used.clone();
        let fits = |used: &BTreeMap<String, u64>| {
            consume.iter().all(|(bucket, units)| {
                used.get(bucket)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(*units)
                    <= capacities.get(bucket).copied().unwrap_or(0)
            })
        };
        if fits(&used) {
            return Some(0.0);
        }
        for (seconds, released) in &self.releases {
            for (bucket, units) in released {
                if let Some(held) = used.get_mut(bucket) {
                    *held = held.saturating_sub(*units);
                }
            }
            if fits(&used) {
                return Some(*seconds);
            }
        }
        None
    }

    /// The shape of `pool` closest to taking this row, with everything that must clear
    /// before it can: bucket names, then `budget`, `reservation:<run>`, `wait-threshold`,
    /// `capacity-backoff`, and `pool-unavailable`.  Closest means the fewest of these, then
    /// the smallest total shortage relative to capacity, then Score order.  `None` when no
    /// shape could ever take the row.
    pub fn closest_shape<'a>(
        &self,
        pool: &'a Pool,
        resources: &BTreeMap<String, u64>,
        required_capabilities: &BTreeSet<String>,
        waited: f64,
        reservation: Option<&Reservation>,
    ) -> Option<(&'a ExecutionShape, Vec<String>)> {
        let excess = |used: u64, units: u64, capacity: u64| {
            used.saturating_add(units).saturating_sub(capacity) as f64 / capacity.max(1) as f64
        };
        let mut best: Option<(usize, f64, usize, &ExecutionShape, Vec<String>)> = None;
        for (order, shape) in pool.eligible_shapes(resources, required_capabilities) {
            let mut missing = Vec::new();
            let mut shortage = 0.0;
            for (bucket, units) in shape.consume_for(resources, &pool.capacities) {
                let used = self.used.get(&bucket).copied().unwrap_or(0);
                let short = excess(used, units, pool.capacities[&bucket]);
                if short > 0.0 {
                    shortage += short;
                    missing.push(bucket);
                }
            }
            if let Some(budget) = &pool.budget {
                let short = excess(
                    self.budget_used,
                    pool.shape_reservation(shape, resources),
                    budget.cpu_seconds,
                );
                if short > 0.0 {
                    shortage += short;
                    missing.push("budget".to_owned());
                }
            }
            if let Some(reservation) = reservation
                && reserved_against(
                    Some(reservation),
                    pool,
                    shape,
                    resources,
                    &self.used,
                    self.budget_used,
                )
            {
                missing.push(format!("reservation:{}", reservation.run_id));
            }
            let closer =
                best.as_ref()
                    .is_none_or(|(count, best_shortage, best_order, best_shape, _)| {
                        missing
                            .len()
                            .cmp(count)
                            .then_with(|| shortage.total_cmp(best_shortage))
                            .then_with(|| {
                                compare_shape_rank(
                                    shape.cost,
                                    0,
                                    order,
                                    best_shape.cost,
                                    0,
                                    *best_order,
                                )
                            })
                            .is_lt()
                    });
            if closer {
                best = Some((missing.len(), shortage, order, shape, missing));
            }
        }
        best.map(|(_, _, _, shape, mut missing)| {
            if waited < pool.wait_threshold as f64 {
                missing.push("wait-threshold".to_owned());
            }
            if self.backing_off.is_some() {
                missing.push("capacity-backoff".to_owned());
            }
            if self.opens_in != Some(0.0) {
                missing.push("pool-unavailable".to_owned());
            }
            (shape, missing)
        })
    }
}

/// Decide what `pool` can do now for a row whose local blockers allow it to overflow,
/// measured against the overflow clock `now`, together with the earliest time threshold
/// (in seconds) that could change the answer without a spool change.
/// The scheduler places by this answer and a queued row reports `budget:<pool>` and
/// `backoff:<pool>` by it, so the two never disagree.
#[allow(clippy::too_many_arguments)]
pub fn pool_offer_wait(
    connection: &Connection,
    pool: &Pool,
    resources: &BTreeMap<String, u64>,
    allowed_runtimes: Option<&BTreeSet<String>>,
    required_capabilities: &BTreeSet<String>,
    excluded: &BTreeSet<String>,
    waited: f64,
    active: &[RunRecord],
    placed: &BTreeMap<String, String>,
    now: &str,
    reservation: Option<&Reservation>,
) -> Result<(PoolOffer, Option<f64>)> {
    let selection = pool_offer_selection(
        connection,
        pool,
        resources,
        allowed_runtimes,
        required_capabilities,
        excluded,
        waited,
        active,
        placed,
        now,
        reservation,
    )?;
    Ok((selection.offer, selection.retry_in))
}

/// What one pool can do now for a queued row that is eligible to leave this machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolOffer {
    /// The row may run on the pool by its constraints, but an earlier placement of this
    /// row there failed before start, so it is never placed there again.
    Excluded,
    /// The pool cannot take the row now for a reason other than its budget or capacity
    /// backoff: the row may not run there, has not waited the pool's threshold, does not
    /// fit beside the pool's running rows, or the pool is unavailable.
    Unavailable,
    /// The pool has room for the row, but is in capacity backoff after a start-wait timeout
    /// and accepts no new placements until that backoff ends.
    BackingOff,
    /// The pool would place the row now but for its remaining daily budget.
    BudgetShort,
    /// The pool would place the row now, but for what a row ahead of it has reserved there.
    Reserved,
    /// The pool places the row now.
    Places,
}

/// Decide what `pool` can do now for a row whose local blockers allow it to overflow,
/// measured against the overflow clock `now`.
#[allow(clippy::too_many_arguments)]
pub fn pool_offer(
    connection: &Connection,
    pool: &Pool,
    resources: &BTreeMap<String, u64>,
    allowed_runtimes: Option<&BTreeSet<String>>,
    required_capabilities: &BTreeSet<String>,
    excluded: &BTreeSet<String>,
    waited: f64,
    active: &[RunRecord],
    placed: &BTreeMap<String, String>,
    now: &str,
    reservation: Option<&Reservation>,
) -> Result<PoolOffer> {
    Ok(pool_offer_wait(
        connection,
        pool,
        resources,
        allowed_runtimes,
        required_capabilities,
        excluded,
        waited,
        active,
        placed,
        now,
        reservation,
    )?
    .0)
}

/// The refusal for a claim whose eligible shapes on `pool` all reserve more CPU-seconds
/// than the pool's whole daily budget, so that no budget day can ever place it there;
/// `None` when the pool is ineligible by supply/capabilities/buckets or when at least one
/// eligible shape fits a fresh budget day.
pub fn budget_never_covers_for(
    pool: &Pool,
    resources: &BTreeMap<String, u64>,
    required_capabilities: &BTreeSet<String>,
) -> Option<String> {
    let budget = pool.budget.as_ref()?;
    let placement_pool = pool.placement_pool();
    let eligible = placement_pool.ranked_eligible_shapes(resources, required_capabilities);
    if eligible.is_empty() {
        return None;
    }
    if eligible
        .iter()
        .any(|(_, shape)| pool.shape_reservation(shape, resources) <= budget.cpu_seconds)
    {
        return None;
    }
    let (_, min_shape) = eligible
        .into_iter()
        .min_by(|(l_idx, l_shape), (r_idx, r_shape)| {
            pool.shape_reservation(l_shape, resources)
                .cmp(&pool.shape_reservation(r_shape, resources))
                .then_with(|| compare_shape_rank(l_shape.cost, 0, *l_idx, r_shape.cost, 0, *r_idx))
        })?;
    let reservation = pool.shape_reservation(min_shape, resources);
    let provisioned_cpus = min_shape.provisioned_cpus(resources, &pool.capacities);
    if pool.configured_shapes.is_none() && min_shape.name == HOST_SHAPE {
        Some(format!(
            "overflow pool {} can never hold this claim: it reserves {} CPU-hours \
             ({} CPUs for the {}-second start wait plus the {}-second runtime), more than \
             the pool's daily budget of {} CPU-hours",
            pool.name,
            hours_text(reservation),
            provisioned_cpus,
            pool.max_start_wait,
            pool.max_runtime,
            hours_text(budget.cpu_seconds),
        ))
    } else {
        Some(format!(
            "overflow pool {} can never hold this claim: shape {} reserves {} CPU-hours \
             ({} CPUs for the {}-second start wait plus the {}-second runtime), more than \
             the pool's daily budget of {} CPU-hours",
            pool.name,
            min_shape.name,
            hours_text(reservation),
            provisioned_cpus,
            pool.max_start_wait,
            pool.max_runtime,
            hours_text(budget.cpu_seconds),
        ))
    }
}

/// CPU-seconds as hours with at most two decimals and no trailing zeros.
fn hours_text(seconds: u64) -> String {
    let text = format!("{:.2}", seconds as f64 / 3600.0);
    text.trim_end_matches('0').trim_end_matches('.').to_owned()
}

/// Seconds until the pool's budget day rolls over and its allowance is whole again.
pub fn budget_rollover_in(connection: &Connection, pool: &Pool) -> Result<f64> {
    let minutes = pool
        .budget
        .as_ref()
        .map_or(0, |budget| budget.rollover_minutes);
    let shift = format!("-{minutes} minutes");
    let seconds: f64 = connection
        .query_row(
            "SELECT (julianday(date('now', ?1, '+1 day')) - julianday('now', ?1)) * 86400.0",
            params![shift],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(seconds.max(0.0))
}

/// Seconds, with their fraction, a row has waited since the stored instant `since`: its
/// submission, or the moment it last entered the queue.
pub fn waited(connection: &Connection, since: &str) -> Result<f64> {
    let waited: Option<f64> = connection
        .query_row(
            "SELECT (julianday('now') - julianday(?1)) * 86400.0",
            params![since],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(waited.unwrap_or(0.0).max(0.0))
}

/// Record a placement, its chosen execution shape, bucket consumption vector, worst-case
/// provisioned-CPU budget reservation, and the pre-placement row state needed if the executor
/// fails before starting the job.  The caller holds the admission transaction, so the
/// reservation commits with the row's transition to running.
pub fn place(
    connection: &Connection,
    run: &RunRecord,
    pool: &Pool,
    shape: &ExecutionShape,
    log_offset: u64,
    now: &str,
) -> Result<()> {
    ensure_schema(connection)?;
    archive_settled_attempt(connection, &run.run_id)?;
    let day = budget_day(connection, pool.budget.as_ref())?;
    let consume = shape.consume_for(&run.resources, &pool.capacities);
    let consume_json = serde_json::to_string(&consume).map_err(|error| {
        AppError::new(
            "broker-row-invalid",
            format!("cannot encode placement consumption vector: {error}"),
        )
    })?;
    let reservation = pool.shape_reservation(shape, &run.resources);
    connection
        .execute(
            "DELETE FROM overflow_charge_history WHERE julianday(placed_at)<julianday('now')-?1",
            params![RETAINED_DAYS],
        )
        .map_err(map_database_error)?;
    connection
        .execute(
            "DELETE FROM overflow_placements
             WHERE settled = 1 AND julianday(placed_at) < julianday('now') - ?1",
            params![RETAINED_DAYS],
        )
        .map_err(map_database_error)?;
    connection
        .execute(
            "INSERT INTO overflow_placements
                 (run_id, pool, budget_day, cpu_seconds, placed_at, shape, consume_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                run.run_id,
                pool.name,
                day,
                reservation.min(i64::MAX as u64) as i64,
                now,
                shape.name,
                consume_json,
            ],
        )
        .map_err(map_database_error)?;
    let environment_json = serde_json::to_string(&run.environment).map_err(|error| {
        AppError::new(
            "broker-row-invalid",
            format!("cannot retain overflow environment: {error}"),
        )
    })?;
    connection
        .execute(
            "INSERT INTO overflow_attempts (run_id, returns, original_checkout, environment_json, log_offset)
             VALUES (?1, 0, ?2, ?3, ?4)
             ON CONFLICT(run_id) DO UPDATE SET
                 original_checkout = excluded.original_checkout,
                 environment_json = excluded.environment_json,
                 log_offset = excluded.log_offset",
            params![
                run.run_id,
                run.checkout.to_string_lossy(),
                environment_json,
                log_offset.min(i64::MAX as u64) as i64,
            ],
        )
        .map_err(map_database_error)?;
    connection
        .execute(
            "UPDATE overflow_pool_state
                SET probe_run_id = ?1
              WHERE pool = ?2 AND unavailable_since IS NOT NULL",
            params![run.run_id, pool.name],
        )
        .map_err(map_database_error)?;
    Ok(())
}

/// Keep each attempt's settled charge independently of the current placement.
/// The caller's admission/finish transaction makes archive-and-delete atomic.
pub fn archive_settled_attempt(connection: &Connection, run_id: &str) -> Result<()> {
    connection.execute("INSERT INTO overflow_charge_history(run_id,pool,budget_day,cpu_seconds,placed_at)
        SELECT run_id,pool,budget_day,cpu_seconds,placed_at FROM overflow_placements WHERE run_id=?1 AND settled=1",params![run_id]).map_err(map_database_error)?;
    connection
        .execute(
            "DELETE FROM overflow_placements WHERE run_id=?1 AND settled=1",
            params![run_id],
        )
        .map_err(map_database_error)?;
    Ok(())
}

/// Reconcile durable overflow attempt and probe pointers left by an interrupted owner.
pub fn recover(connection: &Connection) -> Result<()> {
    if !table_present(connection, "overflow_attempts")?
        && !table_present(connection, "overflow_pool_state")?
    {
        return Ok(());
    }
    ensure_schema(connection)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let recovered = connection
        .execute_batch(
            "DELETE FROM overflow_attempts WHERE run_id NOT IN (SELECT run_id FROM runs);
             DELETE FROM overflow_exclusions WHERE run_id NOT IN (
                 SELECT run_id FROM runs WHERE status IN ('queued', 'running')
             );
             UPDATE overflow_attempts
                SET original_checkout = NULL, environment_json = NULL, log_offset = 0
              WHERE run_id NOT IN (SELECT run_id FROM runs WHERE status = 'running');
             UPDATE overflow_pool_state
                SET probe_run_id = NULL
              WHERE probe_run_id IS NOT NULL
                AND probe_run_id NOT IN (
                    SELECT p.run_id
                      FROM overflow_placements p
                      JOIN runs r ON r.run_id = p.run_id
                     WHERE p.settled = 0 AND r.status = 'running'
                );",
        )
        .map_err(map_database_error);
    match recovered {
        Ok(()) => connection
            .execute_batch("COMMIT")
            .map_err(map_database_error),
        Err(error) => {
            let _ = connection.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

pub fn forget_cleared(connection: &Connection) -> Result<()> {
    if table_present(connection, "run_placement_scopes")? {
        connection
            .execute(
                "DELETE FROM run_placement_scopes WHERE run_id NOT IN (SELECT run_id FROM runs)",
                [],
            )
            .map_err(map_database_error)?;
    }
    if !table_present(connection, "overflow_attempts")? {
        return Ok(());
    }
    connection
        .execute(
            "DELETE FROM overflow_attempts WHERE run_id NOT IN (SELECT run_id FROM runs)",
            [],
        )
        .map_err(map_database_error)?;
    if table_present(connection, "overflow_exclusions")? {
        connection
            .execute(
                "DELETE FROM overflow_exclusions WHERE run_id NOT IN (
                     SELECT run_id FROM runs WHERE status IN ('queued', 'running')
                 )",
                [],
            )
            .map_err(map_database_error)?;
    }
    Ok(())
}

/// Remaining seconds of a pool's active capacity backoff, measured on the overflow clock
/// `now`, or `None` when no capacity backoff is in force.
fn capacity_backoff_remaining(
    connection: &Connection,
    pool_name: &str,
    now: &str,
) -> Result<Option<f64>> {
    if !table_present(connection, "overflow_pool_state")? {
        return Ok(None);
    }
    let Some(until) = backoff_until(connection, pool_name, now)? else {
        return Ok(None);
    };
    let remaining: f64 = connection
        .query_row(
            "SELECT (julianday(?1) - julianday(?2)) * 86400.0",
            params![until, now],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(Some(remaining.max(0.0)))
}

/// Seconds until an unavailable pool may accept a probe if nothing else changes: zero when
/// it is available or its cooldown has expired, the rest of its `probe_after` cooldown when
/// only that keeps it closed, and `None` while a probe or a running placement on an
/// unavailable pool does.
fn unavailable_wait(
    connection: &Connection,
    pool: &Pool,
    pool_used: &BTreeMap<String, u64>,
) -> Result<Option<f64>> {
    if !table_present(connection, "overflow_pool_state")? {
        return Ok(Some(0.0));
    }
    let state: Option<(Option<String>, Option<String>, Option<String>)> = connection
        .query_row(
            "SELECT unavailable_since, last_failure_at, probe_run_id
               FROM overflow_pool_state WHERE pool = ?1",
            params![pool.name],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(map_database_error)?;
    let Some((Some(since), last_failure_at, probe_run_id)) = state else {
        return Ok(Some(0.0));
    };
    if probe_run_id.is_some() || !pool_used.is_empty() {
        return Ok(None);
    }
    let anchor = last_failure_at.as_deref().unwrap_or(since.as_str());
    Ok(Some(
        (pool.probe_after as f64 - waited(connection, anchor)?).max(0.0),
    ))
}

/// The end of a pool's capacity backoff, while it is in force at the overflow clock `now`.
fn backoff_until(connection: &Connection, pool_name: &str, now: &str) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT backoff_until FROM overflow_pool_state
              WHERE pool = ?1 AND julianday(backoff_until) > julianday(?2)",
            params![pool_name, now],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)
}

/// Extract the last non-empty diagnostic line emitted by a placed attempt's executor.
pub fn last_executor_error_line(log_path: &Path, log_offset: u64) -> Option<String> {
    let mut file = File::open(log_path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = log_offset.min(len).max(len.saturating_sub(256 * 1024));
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut bytes = Vec::new();
    file.take(256 * 1024).read_to_end(&mut bytes).ok()?;
    let text = String::from_utf8_lossy(&bytes);
    text.lines()
        .rev()
        .map(str::trim)
        .find(|line| {
            !line.is_empty()
                && !line.starts_with("Land coordinator:")
                && !line.starts_with("AGCoord:")
                && !line.starts_with("Gate queue:")
        })
        .map(str::to_owned)
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UnstartedOutcome {
    Requeued {
        pool: String,
        returns: u64,
    },
    Exhausted {
        pool: String,
        returns: u64,
    },
    /// The failure excluded the row from its last pool and this machine cannot run it, so
    /// no runtime the row may use remains.  `excluded` names every pool it is excluded from.
    NoRuntimeLeft {
        pool: String,
        excluded: Vec<String>,
    },
    /// The start wait ran out after the provider accepted the job: the pool is short of
    /// machines, not broken.  The run is requeued with nothing charged and the pool backs
    /// off until `until`.
    BackedOff {
        pool: String,
        timeouts: u64,
        until: String,
    },
}

/// Record a pre-start executor failure against its pool and either return the run to its
/// original queue position or indicate that the per-run return bound is exhausted.  A run
/// stopped at the start wait after its provider accepted it (`submitted` or a later stage)
/// did not fail: it is requeued without using a return, and the pool backs off instead of
/// counting a failure.  `now` is the overflow clock.
pub fn handle_unstarted_exit(
    connection: &Connection,
    run: &RunRecord,
    pools: &[Pool],
    local_runtime: &Runtime,
    log_dir: &Path,
    now: &str,
) -> Result<Option<UnstartedOutcome>> {
    ensure_schema(connection)?;
    let Some(pool_name) = connection
        .query_row(
            "SELECT pool FROM overflow_placements WHERE run_id = ?1 AND settled = 0",
            params![run.run_id],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(map_database_error)?
    else {
        return Ok(None);
    };
    let configured = pools.iter().find(|pool| pool.name == pool_name);
    let measurement_refused = match configured {
        Some(pool) => crate::overflow_memory::refusal(connection, run, pool, log_dir)?,
        None => false,
    };
    let threshold = configured.map_or(DEFAULT_FAILURE_THRESHOLD, |pool| pool.failure_threshold);
    let accepted: bool = connection
        .query_row(
            "SELECT submitted_at IS NOT NULL OR scheduled_at IS NOT NULL
               FROM overflow_placements WHERE run_id = ?1 AND settled = 0",
            params![run.run_id],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    let capacity_timeout = accepted && run.failure_reason.as_deref() == Some(START_WAIT_EXCEEDED);
    let attempt: Option<(i64, Option<String>, Option<String>, i64)> = connection
        .query_row(
            "SELECT returns, original_checkout, environment_json, log_offset
               FROM overflow_attempts WHERE run_id = ?1",
            params![run.run_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(map_database_error)?;
    let (returns_raw, original_checkout, environment_json, log_offset_raw) =
        attempt.unwrap_or((0, None, None, 0));
    let returns = returns_raw.max(0) as u64;
    let log_offset = log_offset_raw.max(0) as u64;
    let backoff = if measurement_refused {
        None
    } else if capacity_timeout {
        let probe_after = configured.map_or(DEFAULT_PROBE_AFTER, |pool| pool.probe_after);
        Some(record_capacity_timeout(
            connection,
            &pool_name,
            probe_after,
            &run.run_id,
            now,
        )?)
    } else {
        let error_line =
            last_executor_error_line(&log_dir.join(format!("{}.log", run.run_id)), log_offset);
        record_pool_prestart_failure(
            connection,
            &pool_name,
            threshold,
            &run.run_id,
            error_line.as_deref(),
        )?;
        connection
            .execute(
                "INSERT OR IGNORE INTO overflow_exclusions (run_id, pool, excluded_at)
                 VALUES (?1, ?2, ?3)",
                params![run.run_id, pool_name, now],
            )
            .map_err(map_database_error)?;
        None
    };
    let excluded = excluded_pools(connection, &run.run_id)?;
    let local_resources = crate::claims::local_resources(connection, run)?;
    let mut local_run = run.clone();
    local_run.resources = local_resources.clone();
    if let Some(raw) = &environment_json {
        local_run.environment = serde_json::from_str(raw).unwrap_or_default();
    }
    let pool_envelopes = pools
        .iter()
        .map(|pool| {
            Ok((
                pool.name.clone(),
                crate::overflow_memory::for_pool(connection, &local_run, pool)?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>>>()?;
    let runtime_left = backoff.is_some()
        || environment_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<BTreeMap<String, String>>(raw).ok())
            .is_none_or(|environment| {
                runtime_remains(
                    &environment,
                    &local_resources,
                    &pool_envelopes,
                    pools,
                    local_runtime,
                    &excluded,
                )
            });

    if runtime_left
        && (measurement_refused || backoff.is_some() || returns < MAX_UNSTARTED_RETURNS)
        && let (Some(orig_checkout), Some(orig_env)) = (original_checkout, environment_json)
    {
        let next_returns = if measurement_refused || backoff.is_some() {
            returns
        } else {
            returns + 1
        };
        connection
            .execute(
                "DELETE FROM overflow_placements WHERE run_id = ?1",
                params![run.run_id],
            )
            .map_err(map_database_error)?;
        connection
            .execute(
                "UPDATE overflow_attempts
                    SET returns = ?2, original_checkout = NULL, environment_json = NULL,
                        log_offset = 0
                  WHERE run_id = ?1",
                params![run.run_id, next_returns as i64],
            )
            .map_err(map_database_error)?;
        let fresh_receipt = serde_json::to_string(&initial_receipt(&local_resources)).unwrap();
        connection
            .execute(
                "UPDATE runs
                    SET status = 'queued',
                        phase = 'queued',
                        started_at = NULL,
                        finished_at = NULL,
                        exit_status = NULL,
                        reported_exit_status = NULL,
                        failure_reason = NULL,
                        gate_exit_status = NULL,
                        gate_run_id = NULL,
                        worker_pid = NULL,
                        worker_start_token = NULL,
                        cancel_requested = 0,
                        cancel_requested_at = NULL,
                        checkout = ?1,
                        resource_receipt_json = ?2,
                        resource_state_json = '{}',
                        environment_json = ?3,
                        resources_json = ?5
                  WHERE run_id = ?4",
                params![
                    orig_checkout,
                    fresh_receipt,
                    orig_env,
                    run.run_id,
                    serde_json::to_string(&local_resources).unwrap()
                ],
            )
            .map_err(map_database_error)?;
        return Ok(Some(match backoff {
            Some((timeouts, until)) => UnstartedOutcome::BackedOff {
                pool: pool_name,
                timeouts,
                until,
            },
            None => UnstartedOutcome::Requeued {
                pool: pool_name,
                returns: next_returns,
            },
        }));
    }

    connection
        .execute(
            "UPDATE overflow_placements
                SET settled = 1, cpu_seconds = 0
              WHERE run_id = ?1 AND settled = 0",
            params![run.run_id],
        )
        .map_err(map_database_error)?;
    connection
        .execute(
            "DELETE FROM overflow_attempts WHERE run_id = ?1",
            params![run.run_id],
        )
        .map_err(map_database_error)?;
    connection
        .execute(
            "DELETE FROM overflow_exclusions WHERE run_id = ?1",
            params![run.run_id],
        )
        .map_err(map_database_error)?;
    if returns < MAX_UNSTARTED_RETURNS && !runtime_left {
        return Ok(Some(UnstartedOutcome::NoRuntimeLeft {
            pool: pool_name,
            excluded: excluded.into_iter().collect(),
        }));
    }
    Ok(Some(UnstartedOutcome::Exhausted {
        pool: pool_name,
        returns,
    }))
}

/// Whether a row submitted with `environment` may still run somewhere: on this machine
/// when it may use `local` and the machine can hold it, or on an allowed pool that can
/// hold it, offers its capabilities, whose daily budget could cover it, and that it is not
/// excluded from.
pub fn runtime_remains(
    environment: &BTreeMap<String, String>,
    local_resources: &BTreeMap<String, u64>,
    envelopes: &BTreeMap<String, BTreeMap<String, u64>>,
    pools: &[Pool],
    local_runtime: &Runtime,
    excluded: &BTreeSet<String>,
) -> bool {
    let Ok((allowed, required)) = parse_placement_constraints(environment) else {
        return true;
    };
    let may = |name: &str| {
        allowed
            .as_ref()
            .is_none_or(|allowed| allowed.contains(name))
    };
    (may(LOCAL_RUNTIME) && local_runtime.satisfies(local_resources, &required))
        || pools.iter().any(|pool| {
            let resources = &envelopes[&pool.name];
            may(&pool.name)
                && !excluded.contains(&pool.name)
                && pool.can_ever_place(resources, &required)
        })
}

/// Record a start-wait timeout on a pool whose provider accepted the job, leaving the
/// pre-start failure count and availability alone, and return the consecutive timeouts and
/// the end of the pool's backoff.  A timeout of a job placed after the previous backoff
/// ended (or with none since the last `running` report) is a new round of the shortage: it
/// counts one more timeout and backs the pool off from `now` for `probe_after` doubled once
/// per earlier one, at most `MAX_CAPACITY_BACKOFF` (or `probe_after` when that is longer).
/// A job placed before or during the current backoff belongs to the same shortage and
/// changes nothing, so jobs that time out together grow the backoff once.
fn record_capacity_timeout(
    connection: &Connection,
    pool_name: &str,
    probe_after: u64,
    run_id: &str,
    now: &str,
) -> Result<(u64, String)> {
    let previous: Option<(i64, Option<String>, bool)> = connection
        .query_row(
            "SELECT s.start_wait_timeouts, s.backoff_until,
                    s.backoff_until IS NOT NULL
                      AND julianday(p.placed_at) < julianday(s.backoff_until)
               FROM overflow_pool_state s
               JOIN overflow_placements p ON p.run_id = ?2 AND p.settled = 0
              WHERE s.pool = ?1",
            params![pool_name, run_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .map_err(map_database_error)?;
    if let Some((timeouts, Some(until), true)) = &previous {
        connection
            .execute(
                "UPDATE overflow_pool_state SET probe_run_id = NULL
                  WHERE pool = ?1 AND probe_run_id = ?2",
                params![pool_name, run_id],
            )
            .map_err(map_database_error)?;
        return Ok(((*timeouts).max(0) as u64, until.clone()));
    }
    let previous = previous.map_or(0, |(timeouts, _, _)| timeouts);
    let timeouts = (previous.max(0) as u64).saturating_add(1);
    let delay = capacity_backoff(probe_after, timeouts);
    let until: String = connection
        .query_row(
            "SELECT strftime('%Y-%m-%dT%H:%M:%fZ', ?1, ?2)",
            params![now, format!("+{delay} seconds")],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    connection
        .execute(
            "INSERT INTO overflow_pool_state (pool, start_wait_timeouts, backoff_until)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(pool) DO UPDATE SET
                 start_wait_timeouts = excluded.start_wait_timeouts,
                 backoff_until = excluded.backoff_until,
                 probe_run_id = CASE WHEN probe_run_id = ?4 THEN NULL ELSE probe_run_id END",
            params![
                pool_name,
                timeouts.min(i64::MAX as u64) as i64,
                until,
                run_id
            ],
        )
        .map_err(map_database_error)?;
    Ok((timeouts, until))
}

/// The backoff, in whole seconds, after a pool's `timeouts`-th consecutive start-wait
/// timeout.
pub fn capacity_backoff(probe_after: u64, timeouts: u64) -> u64 {
    let cap = MAX_CAPACITY_BACKOFF.max(probe_after);
    let doublings = u32::try_from(timeouts.saturating_sub(1))
        .unwrap_or(u32::MAX)
        .min(63);
    probe_after.saturating_mul(1_u64 << doublings).min(cap)
}

#[derive(Default)]
struct PoolFailureRow {
    consecutive_failures: i64,
    unavailable_since: Option<String>,
    last_error: Option<String>,
    probe_run_id: Option<String>,
}

fn record_pool_prestart_failure(
    connection: &Connection,
    pool_name: &str,
    threshold: u64,
    run_id: &str,
    error_line: Option<&str>,
) -> Result<()> {
    let timestamp = now(connection)?;
    let existing = connection
        .query_row(
            "SELECT consecutive_failures, unavailable_since, last_error, probe_run_id
               FROM overflow_pool_state WHERE pool = ?1",
            params![pool_name],
            |row| {
                Ok(PoolFailureRow {
                    consecutive_failures: row.get(0)?,
                    unavailable_since: row.get(1)?,
                    last_error: row.get(2)?,
                    probe_run_id: row.get(3)?,
                })
            },
        )
        .optional()
        .map_err(map_database_error)?
        .unwrap_or_default();
    let prev_failures = existing.consecutive_failures;
    let prev_since = existing.unavailable_since;
    let prev_error = existing.last_error;
    let probe_run_id = existing.probe_run_id;
    let next_failures = (prev_failures.max(0) as u64).saturating_add(1);
    let was_probe = probe_run_id.as_deref() == Some(run_id);
    let unavailable_since = match prev_since {
        Some(_) if was_probe => Some(timestamp.clone()),
        Some(since) => Some(since),
        None if next_failures >= threshold => Some(timestamp.clone()),
        None => None,
    };
    let selected_error = error_line.map(str::to_owned).or(prev_error);
    let next_probe = if was_probe || unavailable_since.is_some() {
        probe_run_id.filter(|active_probe| active_probe != run_id)
    } else {
        None
    };
    connection
        .execute(
            "INSERT INTO overflow_pool_state (
                 pool, consecutive_failures, unavailable_since, last_failure_at, last_error, probe_run_id
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(pool) DO UPDATE SET
                 consecutive_failures = excluded.consecutive_failures,
                 unavailable_since = excluded.unavailable_since,
                 last_failure_at = excluded.last_failure_at,
                 last_error = excluded.last_error,
                 probe_run_id = excluded.probe_run_id",
            params![
                pool_name,
                next_failures.min(i64::MAX as u64) as i64,
                unavailable_since,
                timestamp,
                selected_error,
                next_probe,
            ],
        )
        .map_err(map_database_error)?;
    Ok(())
}

fn provisioned_cpus_of_live_placement(connection: &Connection, run: &RunRecord) -> Result<u64> {
    if has_shape_columns(connection)? {
        let consume_raw: Option<String> = connection
            .query_row(
                "SELECT consume_json FROM overflow_placements WHERE run_id = ?1 AND settled = 0",
                params![run.run_id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map_err(map_database_error)?
            .flatten();
        if let Some(consume) = parse_stored_consume(consume_raw) {
            return Ok(consume.get(BUDGET_RESOURCE).copied().unwrap_or(0));
        }
    }
    Ok(run.resources.get(BUDGET_RESOURCE).copied().unwrap_or(0))
}

/// Release a finished run's pool capacity and return the unused part of its reservation:
/// the charge becomes the chosen shape's provisioned CPUs (`consume.cpu`) times the seconds
/// the run actually held them.
/// Also updates pool health: a placed run that started clears consecutive pre-start
/// failures (and restores an unavailable pool on a successful probe); an aborted run clears
/// any probe lock without altering pool availability.
pub fn settle(
    connection: &Connection,
    run: &RunRecord,
    started_remotely: bool,
    now: &str,
) -> Result<()> {
    let placed_pool: Option<String> = if schema_present(connection)? {
        connection
            .query_row(
                "SELECT pool FROM overflow_placements WHERE run_id = ?1 AND settled = 0",
                params![run.run_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(map_database_error)?
    } else {
        None
    };
    let cpus = provisioned_cpus_of_live_placement(connection, run)?;
    if schema_present(connection)? {
        connection
            .execute(
                "UPDATE overflow_placements
                 SET settled = 1,
                     cpu_seconds = MIN(
                         cpu_seconds,
                         ?2 * (CAST((julianday(?3) - julianday(placed_at)) * 86400.0 AS INTEGER) + 1)
                     )
                 WHERE run_id = ?1 AND settled = 0",
                params![run.run_id, cpus.min(i64::MAX as u64) as i64, now],
            )
            .map_err(map_database_error)?;
    }
    if table_present(connection, "overflow_attempts")? {
        connection
            .execute(
                "DELETE FROM overflow_attempts WHERE run_id = ?1",
                params![run.run_id],
            )
            .map_err(map_database_error)?;
    }
    if table_present(connection, "overflow_exclusions")? {
        connection
            .execute(
                "DELETE FROM overflow_exclusions WHERE run_id = ?1",
                params![run.run_id],
            )
            .map_err(map_database_error)?;
    }
    if let Some(pool_name) = placed_pool
        && table_present(connection, "overflow_pool_state")?
    {
        if started_remotely {
            connection
                .execute(
                    "DELETE FROM overflow_pool_state WHERE pool = ?1",
                    params![pool_name],
                )
                .map_err(map_database_error)?;
        } else {
            connection
                .execute(
                    "UPDATE overflow_pool_state SET probe_run_id = NULL
                      WHERE pool = ?1 AND probe_run_id = ?2",
                    params![pool_name, run.run_id],
                )
                .map_err(map_database_error)?;
        }
    }
    Ok(())
}

/// Clear pre-start failure and capacity backoff state for a configured pool and return
/// whether it was unavailable or backing off at the overflow clock `now`.
pub fn reset_pool_state(connection: &Connection, pool_name: &str, now: &str) -> Result<bool> {
    if !table_present(connection, "overflow_pool_state")? {
        return Ok(false);
    }
    ensure_stage_columns(connection)?;
    let was_unavailable: bool = connection
        .query_row(
            "SELECT unavailable_since IS NOT NULL
                    OR COALESCE(julianday(backoff_until) > julianday(?2), 0)
               FROM overflow_pool_state WHERE pool = ?1",
            params![pool_name, now],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?
        .unwrap_or(false);
    connection
        .execute(
            "DELETE FROM overflow_pool_state WHERE pool = ?1",
            params![pool_name],
        )
        .map_err(map_database_error)?;
    if table_present(connection, "overflow_exclusions")? {
        connection
            .execute(
                "DELETE FROM overflow_exclusions WHERE pool = ?1",
                params![pool_name],
            )
            .map_err(map_database_error)?;
    }
    Ok(was_unavailable)
}

/// Whether a stop was requested because a placed run ran past one of its pool's bounds,
/// so that an executor which then confirms nothing started may still requeue the run.
pub fn stopped_at_bound(failure_reason: Option<&str>) -> bool {
    matches!(failure_reason, Some(RUNTIME_EXCEEDED | START_WAIT_EXCEEDED))
}

/// The bound a placed run has run past at `now`, as its stop reason: the runtime once its
/// command was reported running, counted from that report, and otherwise the start wait,
/// counted from placement.
pub fn bound_exceeded(
    connection: &Connection,
    run_id: &str,
    pool: &Pool,
    now: &str,
) -> Result<Option<&'static str>> {
    crate::overflow_memory::clear_finished_land_collector(connection, run_id)?;
    // Once any executor has reported the provider's command verdict, its drain of the
    // job's output and optional telemetry get their own grace bound instead of the runtime.
    // A missing sample or late output cannot erase the verdict.
    let collection: Option<i64> = connection.query_row(
        "SELECT CAST(round((julianday(?2)-julianday(command_finished_at))*86400000.0) AS INTEGER) FROM overflow_placements WHERE run_id=?1 AND settled=0 AND command_finished_at IS NOT NULL",
        params![run_id, now], |r| r.get(0)).optional().map_err(map_database_error)?;
    if let Some(elapsed) = collection {
        return Ok((elapsed >= COLLECTION_GRACE_MS).then_some(COLLECTION_EXCEEDED));
    }
    // Whole milliseconds, so a bound is reached exactly at its second.
    let placement: Option<(i64, Option<i64>)> = connection
        .query_row(
            "SELECT CAST(round((julianday(?2) - julianday(placed_at)) * 86400000.0) AS INTEGER),
                    CAST(round((julianday(?2) - julianday(running_at)) * 86400000.0) AS INTEGER)
             FROM overflow_placements WHERE run_id = ?1 AND settled = 0",
            params![run_id, now],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(map_database_error)?;
    let reached = |elapsed: i64, bound: u64| elapsed >= (bound as i64).saturating_mul(1000);
    Ok(match placement {
        Some((_, Some(running))) if reached(running, pool.max_runtime) => Some(RUNTIME_EXCEEDED),
        Some((placed, None)) if reached(placed, pool.max_start_wait) => Some(START_WAIT_EXCEEDED),
        _ => None,
    })
}

/// Ask a placed run to stop at the bound it ran past, and say whether it was asked.  The
/// start wait applies only while no `running` report is recorded, checked in the same
/// statement, so a report committed after the bound was read keeps the run going.
pub fn request_bound_stop(
    connection: &Connection,
    run_id: &str,
    reason: &str,
    requested_at: &str,
) -> Result<bool> {
    let changed = connection
        .execute(
            "UPDATE runs SET cancel_requested = 1, cancel_requested_at = ?1,
                 failure_reason = ?2
             WHERE run_id = ?3
               AND status = 'running'
               AND cancel_requested = 0
               AND NOT (kind = 'land' AND phase = 'publishing')
               AND (?2 NOT IN ('overflow-runtime-exceeded','overflow-start-wait-exceeded') OR NOT EXISTS (
                   SELECT 1 FROM overflow_placements
                    WHERE run_id=?3 AND settled=0 AND command_finished_at IS NOT NULL
               ))
               AND (?2 != 'overflow-collection-exceeded' OR EXISTS (
                   SELECT 1 FROM overflow_placements
                    WHERE run_id=?3 AND settled=0 AND command_finished_at IS NOT NULL
               ))
               AND (?2 != ?4 OR NOT EXISTS (
                   SELECT 1 FROM overflow_placements
                    WHERE run_id = ?3 AND settled = 0 AND running_at IS NOT NULL
               ))",
            params![requested_at, reason, run_id, START_WAIT_EXCEEDED],
        )
        .map_err(map_database_error)?;
    Ok(changed > 0)
}

/// Reconcile a live placement's execution shape when the executor falls back to another
/// machine shape before the command starts.
///
/// The broker remains completely provider-neutral: `shape_name` is an opaque identifier
/// matched against `pool.configured_shapes`.  When the pool declares `shapes` and
/// `shape_name` names an entry there, the placement's recorded `shape`, `consume_json`
/// (from `shape.consume_for`), and worst-case `cpu_seconds` budget reservation
/// (`pool.shape_reservation`, since the previous unstarted candidate never ran) are
/// updated in place.  When `pool.configured_shapes` is `None` (a pool that omitted
/// `shapes` and uses synthesized `"host"`), reconciliation is a no-op; on a discrete pool,
/// an unlisted fallback shape name updates `shape` for visibility while keeping the
/// already-reserved `consume_json` and `cpu_seconds` so accounting never drops to zero.
fn reconcile_live_placement_shape(
    connection: &Connection,
    run: &RunRecord,
    pool: &Pool,
    shape_name: &str,
) -> Result<()> {
    if !name_valid(shape_name) {
        return Err(AppError::new(
            "broker-overflow-stage-invalid",
            format!("overflow placement shape {shape_name} is invalid"),
        ));
    }
    if !has_shape_columns(connection)? {
        return Ok(());
    }
    let live_state: Option<(Option<String>, bool)> = connection
        .query_row(
            "SELECT shape, running_at IS NOT NULL
               FROM overflow_placements WHERE run_id = ?1 AND settled = 0",
            params![run.run_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(map_database_error)?;
    let Some((current_shape, already_running)) = live_state else {
        return Ok(());
    };
    if current_shape.as_deref() == Some(shape_name) {
        return Ok(());
    }
    if already_running {
        return Err(AppError::new(
            "broker-overflow-stage-invalid",
            format!(
                "cannot change placement shape of {} after running was recorded",
                run.run_id
            ),
        ));
    }
    if let Some(configured) = &pool.configured_shapes {
        if let Some(catalog_shape) = configured.iter().find(|entry| entry.name == shape_name) {
            let consume = catalog_shape.consume_for(&run.resources, &pool.capacities);
            let consume_json = serde_json::to_string(&consume).map_err(|error| {
                AppError::new(
                    "broker-row-invalid",
                    format!("cannot encode reconciled placement consumption vector: {error}"),
                )
            })?;
            let new_reservation = pool
                .shape_reservation(catalog_shape, &run.resources)
                .min(i64::MAX as u64) as i64;
            connection
                .execute(
                    "UPDATE overflow_placements
                        SET shape = ?2,
                            consume_json = ?3,
                            cpu_seconds = ?4
                      WHERE run_id = ?1 AND settled = 0 AND running_at IS NULL",
                    params![
                        run.run_id,
                        catalog_shape.name,
                        consume_json,
                        new_reservation
                    ],
                )
                .map_err(map_database_error)?;
        } else {
            // An unlisted fallback shape (for example `--machine-type` or `--fallback-auto`
            // outside the pool's declared `shapes` catalog) updates the visible shape name
            // while preserving the placed shape's bucket and budget reservation.
            connection
                .execute(
                    "UPDATE overflow_placements
                        SET shape = ?2
                      WHERE run_id = ?1 AND settled = 0 AND running_at IS NULL",
                    params![run.run_id, shape_name],
                )
                .map_err(map_database_error)?;
        }
    }
    Ok(())
}

/// Record that a placed run's executor reached `stage`, at `now` unless an earlier report
/// of that stage was recorded, optionally reconciling the launched `shape` against the
/// pool's declared `shapes` catalog before `running` is recorded, and return the recorded
/// time.  The caller has proven that the report comes from the run's admitted worker tree
/// while the run is running.
///
/// A report that arrives after the bound then in force (the start wait before `running`,
/// the runtime after it) is refused, so a late report never extends a run.  Recording
/// `running` also recalculates the run's budget reservation from the reconciled shape's
/// provisioned CPUs (`consume.cpu`) for the time from placement to `running` plus
/// `max_runtime`.
pub fn record_stage_with_shape(
    connection: &Connection,
    run: &RunRecord,
    pool: &Pool,
    stage: &str,
    shape: Option<&str>,
    now: &str,
) -> Result<Option<String>> {
    let Some((_, column)) = STAGES.iter().find(|(name, _)| *name == stage) else {
        return Err(AppError::new(
            "broker-overflow-stage-invalid",
            format!(
                "overflow stage must be one of {}",
                STAGES.map(|(name, _)| name).join(", ")
            ),
        ));
    };
    if stage == "image-pushed" && shape.is_some() {
        return Err(AppError::new(
            "broker-overflow-stage-invalid",
            "shape cannot be reported on image-pushed before submission",
        ));
    }
    if let Some(bound) = bound_exceeded(connection, &run.run_id, pool, now)? {
        return Err(AppError::new(
            "broker-overflow-stage-late",
            format!(
                "overflow stage {stage} of {} arrived after its bound ({bound})",
                run.run_id
            ),
        ));
    }
    let reconciled_shape = if let Some(shape_name) = shape {
        reconcile_live_placement_shape(connection, run, pool, shape_name)?;
        true
    } else {
        false
    };
    connection
        .execute(
            &format!(
                "UPDATE overflow_placements SET {column} = COALESCE({column}, ?2)
                 WHERE run_id = ?1 AND settled = 0"
            ),
            params![run.run_id, now],
        )
        .map_err(map_database_error)?;
    if stage == "running" {
        let cpus = provisioned_cpus_of_live_placement(connection, run)?;
        let update_sql = if reconciled_shape {
            // When `running` itself reconciles to a larger fallback shape, recompute the
            // running-stage reservation directly from the reconciled shape's `cpus` instead
            // of clamping against an earlier smaller shape's initial `cpu_seconds`.
            "UPDATE overflow_placements
             SET cpu_seconds = ?2 * (CAST((julianday(running_at) - julianday(placed_at)) * 86400.0
                                          AS INTEGER) + 1 + ?3)
             WHERE run_id = ?1 AND settled = 0 AND running_at IS NOT NULL"
        } else {
            "UPDATE overflow_placements
             SET cpu_seconds = MIN(
                 cpu_seconds,
                 ?2 * (CAST((julianday(running_at) - julianday(placed_at)) * 86400.0
                            AS INTEGER) + 1 + ?3)
             )
             WHERE run_id = ?1 AND settled = 0 AND running_at IS NOT NULL"
        };
        connection
            .execute(
                update_sql,
                params![
                    run.run_id,
                    cpus.min(i64::MAX as u64) as i64,
                    pool.max_runtime.min(i64::MAX as u64) as i64,
                ],
            )
            .map_err(map_database_error)?;
        // A machine arrived: the pool is no longer short of capacity.
        connection
            .execute(
                "UPDATE overflow_pool_state SET start_wait_timeouts = 0, backoff_until = NULL
                  WHERE pool = ?1",
                params![pool.name],
            )
            .map_err(map_database_error)?;
    }
    connection
        .query_row(
            &format!("SELECT {column} FROM overflow_placements WHERE run_id = ?1 AND settled = 0"),
            params![run.run_id],
            |row| row.get(0),
        )
        .optional()
        .map(Option::flatten)
        .map_err(map_database_error)
}

#[cfg(test)]
pub fn record_stage(
    connection: &Connection,
    run: &RunRecord,
    pool: &Pool,
    stage: &str,
    now: &str,
) -> Result<Option<String>> {
    record_stage_with_shape(connection, run, pool, stage, None, now)
}

/// The stage times of a run's current or latest placement, or null when it was never
/// placed.  `finished` is the run's own end; a stage no one observed is null.  Status and
/// every list snapshot row report this same value.
pub fn stages_of(connection: &Connection, run: &RunRecord) -> Result<Value> {
    if !schema_present(connection)? {
        return Ok(Value::Null);
    }
    let stages = connection
        .query_row(
            "SELECT placed_at, image_pushed_at, submitted_at, scheduled_at, running_at
             FROM overflow_placements WHERE run_id = ?1",
            params![run.run_id],
            |row| {
                Ok(json!({
                    "placed": row.get::<_, String>(0)?,
                    "image_pushed": row.get::<_, Option<String>>(1)?,
                    "submitted": row.get::<_, Option<String>>(2)?,
                    "scheduled": row.get::<_, Option<String>>(3)?,
                    "running": row.get::<_, Option<String>>(4)?,
                    "finished": run.finished_at,
                }))
            },
        )
        .optional()
        .map_err(map_database_error)?;
    Ok(stages.unwrap_or(Value::Null))
}

/// The claims of queued rows a runtime could hold, summed for each resource it offers.
/// `could_hold` decides whether the runtime could ever run a row, whatever is running now.
pub fn waiting_claims(
    capacities: &BTreeMap<String, u64>,
    queued: &[RunRecord],
    could_hold: impl Fn(&RunRecord) -> bool,
) -> BTreeMap<String, u64> {
    let mut waiting: BTreeMap<String, u64> =
        capacities.keys().map(|name| (name.clone(), 0)).collect();
    for run in queued.iter().filter(|run| could_hold(run)) {
        for (name, units) in &run.resources {
            if let Some(entry) = waiting.get_mut(name) {
                *entry = entry.saturating_add(*units);
            }
        }
    }
    waiting
}

/// The part of the pool's current budget day that live placements still reserve.
fn budget_reserved(connection: &Connection, pool: &Pool) -> Result<u64> {
    if !schema_present(connection)? {
        return Ok(0);
    }
    let day = budget_day(connection, pool.budget.as_ref())?;
    let reserved: i64 = connection
        .query_row(
            "SELECT COALESCE(SUM(cpu_seconds), 0) FROM overflow_placements
             WHERE pool = ?1 AND budget_day = ?2 AND settled = 0",
            params![pool.name, day],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(reserved.max(0) as u64)
}

/// When an unavailable pool's cooldown ends, and the probe placement that is out, if any.
fn probe_state(connection: &Connection, pool: &Pool) -> Result<(Option<String>, Option<String>)> {
    Ok(connection
        .query_row(
            "SELECT strftime('%Y-%m-%dT%H:%M:%fZ',
                             COALESCE(last_failure_at, unavailable_since), ?2),
                    probe_run_id
               FROM overflow_pool_state
              WHERE pool = ?1 AND unavailable_since IS NOT NULL",
            params![pool.name, format!("+{} seconds", pool.probe_after)],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(map_database_error)?
        .unwrap_or((None, None)))
}

/// The public record of each pool: its configuration, what its running rows hold, what
/// queued rows it could hold, its availability state, and the state of its budget day.
pub fn public_pools(
    connection: &Connection,
    pools: &[Pool],
    active: &[RunRecord],
    queued: &[RunRecord],
    placed: &BTreeMap<String, String>,
    now: &str,
) -> Result<Value> {
    let has_state_table = table_present(connection, "overflow_pool_state")?;
    let exclusions = exclusions(connection)?;
    let live_records = live_placement_records(connection)?;
    let mut selected = Vec::new();
    for pool in pools {
        let used = pool_allocations_from_records(active, &live_records, &pool.name);
        let allocations: BTreeMap<_, _> = pool
            .capacities
            .keys()
            .map(|name| (name.clone(), used.get(name).copied().unwrap_or(0)))
            .collect();
        let state_row: Option<(i64, Option<String>, Option<String>)> = if has_state_table {
            connection
                .query_row(
                    "SELECT consecutive_failures, unavailable_since, last_error
                       FROM overflow_pool_state WHERE pool = ?1",
                    params![pool.name],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .map_err(map_database_error)?
        } else {
            None
        };
        let (consecutive_failures, unavailable_since, last_error) = match state_row {
            Some((failures, Some(since), last_error)) => {
                (failures.max(0) as u64, Some(since), last_error)
            }
            Some((failures, None, _)) => (failures.max(0) as u64, None, None),
            None => (0_u64, None, None),
        };
        let (start_wait_timeouts, backoff) = if has_state_table {
            let timeouts: i64 = connection
                .query_row(
                    "SELECT start_wait_timeouts FROM overflow_pool_state WHERE pool = ?1",
                    params![pool.name],
                    |row| row.get(0),
                )
                .optional()
                .map_err(map_database_error)?
                .unwrap_or(0);
            (
                timeouts.max(0) as u64,
                backoff_until(connection, &pool.name, now)?,
            )
        } else {
            (0, None)
        };
        let mut value = pool.to_value();
        value["memory_learning"] = crate::overflow_memory::state(connection, pool)?;
        let object = value.as_object_mut().unwrap();
        object.insert(
            "capacity_backoff".to_owned(),
            backoff.map_or(
                Value::Null,
                |until| json!({"reason": START_WAIT_EXCEEDED, "until": until}),
            ),
        );
        object.insert(
            "consecutive_start_wait_timeouts".to_owned(),
            json!(start_wait_timeouts),
        );
        object.insert("allocations".to_owned(), json!(allocations));
        let mut pool_waiting: BTreeMap<String, u64> = pool
            .capacities
            .keys()
            .map(|name| (name.clone(), 0))
            .collect();
        for run in queued {
            if !crate::store::overflow_candidate(&run.kind, &run.environment)
                || exclusions
                    .get(&run.run_id)
                    .is_some_and(|excluded| excluded.contains(&pool.name))
            {
                continue;
            }
            let Ok((allowed, required)) = parse_placement_constraints(&run.environment) else {
                continue;
            };
            if allowed
                .as_ref()
                .is_some_and(|allowed| !allowed.contains(&pool.name))
            {
                continue;
            }
            let resources = crate::overflow_memory::for_pool(connection, run, pool)?;
            if let Some(shape) = pool.preferred_eligible_shape(&resources, &required) {
                for (bucket, units) in shape.consume_for(&resources, &pool.capacities) {
                    if let Some(entry) = pool_waiting.get_mut(&bucket) {
                        *entry = entry.saturating_add(units);
                    }
                }
            }
        }
        let _ = placed;
        object.insert("waiting".to_owned(), json!(pool_waiting));
        let (probe_at, probe_run_id) = if has_state_table && unavailable_since.is_some() {
            // As in `unavailable_wait`: no probe is let through while one is out or while
            // jobs still run in the pool, so no time can be promised then.
            let (cooldown_ends, probe_run_id) = probe_state(connection, pool)?;
            let probe_at = cooldown_ends.filter(|_| probe_run_id.is_none() && used.is_empty());
            (probe_at, probe_run_id)
        } else {
            (None, None)
        };
        object.insert("probe_at".to_owned(), json!(probe_at));
        object.insert("probe_run_id".to_owned(), json!(probe_run_id));
        object.insert("available".to_owned(), json!(unavailable_since.is_none()));
        object.insert("unavailable_since".to_owned(), json!(unavailable_since));
        object.insert("last_error".to_owned(), json!(last_error));
        object.insert(
            "consecutive_prestart_failures".to_owned(),
            json!(consecutive_failures),
        );
        if let Some(budget) = &pool.budget {
            let used_seconds = budget_used(connection, pool)?;
            let section = object
                .get_mut("budget")
                .and_then(Value::as_object_mut)
                .unwrap();
            section.insert(
                "used_cpu_hours".to_owned(),
                json!(used_seconds as f64 / 3600.0),
            );
            section.insert(
                "remaining_cpu_hours".to_owned(),
                json!(budget.cpu_seconds.saturating_sub(used_seconds) as f64 / 3600.0),
            );
            section.insert(
                "reserved_cpu_hours".to_owned(),
                json!(budget_reserved(connection, pool)? as f64 / 3600.0),
            );
        }
        selected.push(value);
    }
    Ok(Value::Array(selected))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scope_less_runs() -> Connection {
        let connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(SCHEMA).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE runs (run_id TEXT PRIMARY KEY, sequence INTEGER, status TEXT,
                                kind TEXT, environment_json TEXT);
             WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<128)
             INSERT INTO runs SELECT printf('check-%03d', x), x, 'queued', 'check', '{}' FROM n;
             INSERT INTO run_placement_scopes VALUES ('kept', '[\"local\"]', '[]');",
            )
            .unwrap();
        connection
    }

    #[test]
    fn placement_scope_backfill_failure_rolls_back_every_row() {
        let connection = scope_less_runs();
        connection
            .execute_batch(
                "CREATE TRIGGER fail_scope BEFORE INSERT ON run_placement_scopes
             WHEN NEW.run_id = 'check-064'
             BEGIN SELECT RAISE(ABORT, 'injected backfill failure'); END;",
            )
            .unwrap();
        let error = record_missing_placement_scopes(&connection).unwrap_err();
        assert!(error.message.contains("injected backfill failure"));
        let ids: Vec<String> = connection
            .prepare("SELECT run_id FROM run_placement_scopes ORDER BY run_id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        assert_eq!(ids, vec!["kept"]);
        assert!(connection.is_autocommit());
        connection.execute_batch("DROP TRIGGER fail_scope").unwrap();
        record_missing_placement_scopes(&connection).unwrap();
        assert_eq!(
            placement_scopes(&connection, ["check-064"]).unwrap()["check-064"].allowed_runtimes,
            Some(vec!["local".to_owned()])
        );
    }

    #[test]
    fn placement_scope_backfill_commits_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        unsafe extern "C" fn committed(context: *mut std::ffi::c_void) -> std::ffi::c_int {
            // SAFETY: the hook is removed before the counter leaves scope; SQLite calls it
            // synchronously on this thread, and the context points to that counter.
            unsafe { &*context.cast::<AtomicUsize>() }.fetch_add(1, Ordering::SeqCst);
            0
        }
        let connection = scope_less_runs();
        let commits = AtomicUsize::new(0);
        // SAFETY: the connection stays live, the context stays at this address, and no
        // other hook uses it until it is removed below.
        unsafe {
            rusqlite::ffi::sqlite3_commit_hook(
                connection.handle(),
                Some(committed),
                (&commits as *const AtomicUsize).cast_mut().cast(),
            );
        }
        let backfilled = record_missing_placement_scopes(&connection);
        // SAFETY: removing the hook ends SQLite's access to the borrowed counter.
        unsafe {
            rusqlite::ffi::sqlite3_commit_hook(connection.handle(), None, std::ptr::null_mut());
        }
        backfilled.unwrap();
        assert_eq!(
            connection
                .query_row("SELECT COUNT(*) FROM run_placement_scopes", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            129
        );
        assert_eq!(commits.load(Ordering::SeqCst), 1);
        assert!(connection.is_autocommit());
    }

    #[test]
    fn rollover_accepts_only_utc_clock_times() {
        assert_eq!(parse_rollover("00:00"), Some(0));
        assert_eq!(parse_rollover("23:59"), Some(23 * 60 + 59));
        assert_eq!(parse_rollover("24:00"), None);
        assert_eq!(parse_rollover("7:30"), None);
        assert_eq!(parse_rollover("07:60"), None);
    }

    #[test]
    fn published_pools_parse_back_to_the_same_configuration() {
        let pools = parse_pools(Some(&json!([{
            "name": "cloud",
            "capacities": {"jobs": 4, "cpu": 64},
            "max_claim": {"cpu": 32},
            "executor": ["run-elsewhere", "--zone", "a"],
            "wait_threshold": 300,
            "max_runtime": 3600,
            "budget": {"cpu_hours_per_day": 100, "rollover_utc": "08:30"},
            "cpu_hour_price": 0.034,
        }])))
        .unwrap();
        assert_eq!(parse_pools_json(&pools_json(&pools)).unwrap(), pools);
        assert_eq!(pools[0].budget.as_ref().unwrap().cpu_seconds, 360_000);
        // Sixteen CPUs through the default 900-second start wait and the hour of runtime.
        assert_eq!(
            pools[0].reservation(&BTreeMap::from([("cpu".to_owned(), 16)])),
            72_000
        );
        assert!(!pools[0].privileged);
        assert!(pools[0].capabilities.is_empty());
    }

    #[test]
    fn the_start_wait_defaults_to_the_start_allowance_and_accepts_only_positive_whole_seconds() {
        let pool = |extra: Value| {
            let mut value = json!({
                "name": "cloud",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": ["run-elsewhere"],
                "max_runtime": 3600,
            });
            for (key, item) in extra.as_object().unwrap() {
                value[key] = item.clone();
            }
            parse_pools(Some(&json!([value])))
        };
        // Without the key, the start wait is the start allowance, or the runtime when that
        // is shorter.
        assert_eq!(pool(json!({})).unwrap()[0].max_start_wait, 900);
        assert_eq!(
            pool(json!({"max_runtime": 600})).unwrap()[0].max_start_wait,
            600
        );
        let explicit = pool(json!({"max_start_wait": 900})).unwrap();
        assert_eq!(explicit[0].max_start_wait, 900);
        assert_eq!(parse_pools_json(&pools_json(&explicit)).unwrap(), explicit);
        // The reservation covers the claimed CPUs through the start wait and the runtime.
        assert_eq!(
            explicit[0].reservation(&BTreeMap::from([("cpu".to_owned(), 2)])),
            2 * (900 + 3600)
        );
        for invalid in [json!(0), json!(-1), json!(1.5), json!("900"), json!(null)] {
            assert_eq!(
                pool(json!({"max_start_wait": invalid})).unwrap_err().code,
                "broker-config-invalid",
                "{invalid}"
            );
        }
        assert_eq!(
            pool(json!({"max_start_wait": u64::from(u32::MAX) + 1}))
                .unwrap_err()
                .code,
            "broker-config-invalid"
        );
    }

    fn placed_run(run_id: &str, cpus: u64) -> RunRecord {
        let resources = BTreeMap::from([("cpu".to_owned(), cpus)]);
        RunRecord {
            sequence: 1,
            run_id: run_id.to_owned(),
            status: "running".to_owned(),
            kind: "check".to_owned(),
            phase: "running".to_owned(),
            label: run_id.to_owned(),
            agent: "unnamed".to_owned(),
            repository_id: "repository".to_owned(),
            repository: "repository".to_owned(),
            worktree_id: "worktree".to_owned(),
            checkout: std::path::PathBuf::from("/"),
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
            created_at: "2026-12-01T09:59:00.000Z".to_owned(),
            started_at: Some("2026-12-01T10:00:00.000Z".to_owned()),
            finished_at: None,
            exit_status: None,
            worker_pid: Some(1),
            worker_start_token: Some("token".to_owned()),
            cancel_requested: false,
            cancellation_reason: None,
            promoted_at: None,
            promoted_seq: None,
            max_runtime: None,
        }
    }

    fn cloud_pool(extra: Value) -> Pool {
        let mut value = json!({
            "name": "cloud",
            "capacities": {"jobs": 1, "cpu": 16},
            "executor": ["run-elsewhere"],
            "max_runtime": 3600,
        });
        for (key, item) in extra.as_object().unwrap() {
            value[key] = item.clone();
        }
        parse_pools(Some(&json!([value]))).unwrap().remove(0)
    }

    /// A placements table as a broker before the stage columns wrote it, holding one
    /// placement made at 10:00 with the given reservation.
    fn pre_stage_store(reservation: i64) -> Connection {
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch(&format!(
                "CREATE TABLE overflow_placements (
                     run_id TEXT PRIMARY KEY,
                     pool TEXT NOT NULL,
                     budget_day TEXT NOT NULL,
                     cpu_seconds INTEGER NOT NULL CHECK (cpu_seconds >= 0),
                     settled INTEGER NOT NULL DEFAULT 0 CHECK (settled IN (0, 1)),
                     placed_at TEXT NOT NULL
                 );
                 INSERT INTO overflow_placements (run_id, pool, budget_day, cpu_seconds, placed_at)
                 VALUES ('check-old', 'cloud', '2026-12-01', {reservation},
                         '2026-12-01T10:00:00.000Z');"
            ))
            .unwrap();
        connection
    }

    fn reserved(connection: &Connection) -> i64 {
        connection
            .query_row(
                "SELECT cpu_seconds FROM overflow_placements WHERE run_id = 'check-old'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    }

    #[test]
    fn a_placement_from_before_the_stage_columns_counts_its_start_wait_from_placement() {
        let connection = pre_stage_store(2 * 3600);
        ensure_stage_columns(&connection).unwrap();
        ensure_schema(&connection).unwrap();
        let pool = cloud_pool(json!({"max_start_wait": 3600}));
        let run = placed_run("check-old", 2);
        let at = |instant: &str| bound_exceeded(&connection, "check-old", &pool, instant).unwrap();
        assert_eq!(at("2026-12-01T10:59:59.000Z"), None);
        assert_eq!(at("2026-12-01T11:00:00.000Z"), Some(START_WAIT_EXCEEDED));
        let report = |instant: &str| record_stage(&connection, &run, &pool, "running", instant);
        assert_eq!(
            report("2026-12-01T10:30:00.000Z").unwrap(),
            Some("2026-12-01T10:30:00.000Z".to_owned())
        );
        // A repeated report keeps the first time.
        assert_eq!(
            report("2026-12-01T10:40:00.000Z").unwrap(),
            Some("2026-12-01T10:30:00.000Z".to_owned())
        );
        assert_eq!(at("2026-12-01T11:29:59.000Z"), None);
        assert_eq!(at("2026-12-01T11:30:00.000Z"), Some(RUNTIME_EXCEEDED));
        assert_eq!(
            record_stage(
                &connection,
                &run,
                &pool,
                "landed",
                "2026-12-01T10:30:00.000Z"
            )
            .unwrap_err()
            .code,
            "broker-overflow-stage-invalid"
        );
    }

    #[test]
    fn any_placed_attempt_that_reports_its_command_finished_drains_under_the_collection_grace() {
        // No memory attempt row: a Cloud Run job, or a Batch job that measures nothing.
        let connection = pre_stage_store(0);
        ensure_schema(&connection).unwrap();
        let pool = cloud_pool(json!({"max_start_wait": 900, "max_runtime": 600}));
        let run = placed_run("check-old", 2);
        let pid = std::process::id();
        let request = crate::store::OverflowStageRequest {
            run_id: "check-old".to_owned(),
            stage: "command-finished".to_owned(),
            shape: None,
            exit_status: Some(7),
            owner_pid: pid,
            owner_start_token: crate::platform::process_start_token(pid).unwrap(),
        };
        let finish = |instant: &str| {
            crate::overflow_memory::record_finished(&connection, &run, &pool, &request, instant)
        };
        let at = |instant: &str| bound_exceeded(&connection, "check-old", &pool, instant).unwrap();
        // A command that was never reported running has no verdict to keep.
        assert_eq!(
            finish("2026-12-01T10:00:30.000Z").unwrap_err().code,
            "broker-overflow-stage-invalid"
        );
        record_stage(
            &connection,
            &run,
            &pool,
            "running",
            "2026-12-01T10:01:00.000Z",
        )
        .unwrap();
        assert_eq!(
            finish("2026-12-01T10:10:30.000Z").unwrap(),
            Some("2026-12-01T10:10:30.000Z".to_owned())
        );
        // The runtime bound (10:11:00) no longer stops the executor's drain ...
        assert_eq!(at("2026-12-01T10:11:00.000Z"), None);
        assert_eq!(at("2026-12-01T10:14:29.999Z"), None);
        // ... the collection grace, counted from the verdict, does.
        assert_eq!(at("2026-12-01T10:14:30.000Z"), Some(COLLECTION_EXCEEDED));
        // A second verdict is refused while the first stands.
        assert_eq!(
            finish("2026-12-01T10:12:00.000Z").unwrap_err().code,
            "broker-overflow-stage-invalid"
        );
        let kept: (i64, String) = connection
            .query_row(
                "SELECT command_exit_status, command_finished_at FROM overflow_placements
                  WHERE run_id = 'check-old' AND settled = 0",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(kept, (7, "2026-12-01T10:10:30.000Z".to_owned()));
    }

    #[test]
    fn a_report_after_its_bound_is_refused_and_never_extends_the_run() {
        let connection = pre_stage_store(16 * (900 + 3600));
        ensure_schema(&connection).unwrap();
        let pool = cloud_pool(json!({"max_start_wait": 900}));
        let run = placed_run("check-old", 16);
        // The start wait ran out at 10:15; the broker has not stopped the run yet.
        let late = record_stage(
            &connection,
            &run,
            &pool,
            "running",
            "2026-12-01T10:15:00.000Z",
        )
        .unwrap_err();
        assert_eq!(late.code, "broker-overflow-stage-late");
        assert_eq!(
            bound_exceeded(&connection, "check-old", &pool, "2026-12-01T10:15:00.000Z").unwrap(),
            Some(START_WAIT_EXCEEDED)
        );
        // Any stage, not only running, is refused once the bound has passed.
        assert_eq!(
            record_stage(
                &connection,
                &run,
                &pool,
                "scheduled",
                "2026-12-01T10:20:00.000Z"
            )
            .unwrap_err()
            .code,
            "broker-overflow-stage-late"
        );
        record_stage(
            &connection,
            &run,
            &pool,
            "running",
            "2026-12-01T10:14:59.000Z",
        )
        .unwrap();
        assert_eq!(
            record_stage(
                &connection,
                &run,
                &pool,
                "scheduled",
                "2026-12-01T11:14:58.000Z"
            )
            .unwrap(),
            Some("2026-12-01T11:14:58.000Z".to_owned())
        );
        assert_eq!(
            record_stage(
                &connection,
                &run,
                &pool,
                "submitted",
                "2026-12-01T11:14:59.000Z"
            )
            .unwrap_err()
            .code,
            "broker-overflow-stage-late"
        );
    }

    #[test]
    fn the_running_report_lowers_the_reservation_to_what_the_run_can_still_use() {
        let pool = cloud_pool(json!({}));
        let run = placed_run("check-old", 16);
        let placed = pool.reservation(&run.resources) as i64;
        assert_eq!(placed, 16 * (900 + 3600));
        let connection = pre_stage_store(placed);
        ensure_schema(&connection).unwrap();
        // Two minutes from placement to running: 16 CPUs for those seconds, converted to
        // whole seconds exactly as a settlement converts them (cut to the second, plus one),
        // plus the runtime.
        record_stage(
            &connection,
            &run,
            &pool,
            "running",
            "2026-12-01T10:02:00.000Z",
        )
        .unwrap();
        let held: i64 = connection
            .query_row(
                "SELECT CAST((julianday('2026-12-01T10:02:00.000Z')
                              - julianday('2026-12-01T10:00:00.000Z')) * 86400 AS INTEGER) + 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert!(held == 120 || held == 121);
        assert_eq!(reserved(&connection), 16 * (held + 3600));
        // Other stages, and a repeated running report, leave it alone.
        record_stage(
            &connection,
            &run,
            &pool,
            "scheduled",
            "2026-12-01T10:03:00.000Z",
        )
        .unwrap();
        record_stage(
            &connection,
            &run,
            &pool,
            "running",
            "2026-12-01T10:04:00.000Z",
        )
        .unwrap();
        assert_eq!(reserved(&connection), 16 * (held + 3600));
    }

    #[test]
    fn a_running_report_committed_after_the_start_wait_was_read_keeps_the_run_going() {
        let connection = pre_stage_store(16 * (900 + 3600));
        ensure_schema(&connection).unwrap();
        connection
            .execute_batch(
                "CREATE TABLE runs (
                     run_id TEXT PRIMARY KEY, status TEXT, kind TEXT, phase TEXT,
                     cancel_requested INTEGER, cancel_requested_at TEXT, failure_reason TEXT
                 );
                 INSERT INTO runs VALUES
                     ('check-old', 'running', 'check', 'running', 0, NULL, NULL);",
            )
            .unwrap();
        let pool = cloud_pool(json!({"max_start_wait": 900}));
        let run = placed_run("check-old", 16);
        // The broker reads the start wait as passed ...
        let reason = bound_exceeded(&connection, "check-old", &pool, "2026-12-01T10:15:00.500Z")
            .unwrap()
            .unwrap();
        assert_eq!(reason, START_WAIT_EXCEEDED);
        // ... a running report made before the bound commits before the stop is written ...
        record_stage(
            &connection,
            &run,
            &pool,
            "running",
            "2026-12-01T10:14:59.000Z",
        )
        .unwrap();
        // ... so the stop is not written and the run keeps running.
        assert!(
            !request_bound_stop(&connection, "check-old", reason, "2026-12-01T10:15:00.600Z")
                .unwrap()
        );
        let cancel: i64 = connection
            .query_row("SELECT cancel_requested FROM runs", [], |row| row.get(0))
            .unwrap();
        assert_eq!(cancel, 0);
        // Its runtime bound still stops it.
        assert!(
            request_bound_stop(
                &connection,
                "check-old",
                RUNTIME_EXCEEDED,
                "2026-12-01T11:14:59.000Z"
            )
            .unwrap()
        );
    }

    #[test]
    fn two_first_readers_of_an_old_spool_both_add_the_stage_columns_without_conflict() {
        let directory = std::env::temp_dir().join(format!(
            "agcoord-stage-columns-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&directory).unwrap();
        let database = directory.join("queue.sqlite3");
        pre_stage_store(0)
            .execute("VACUUM INTO ?1", params![database.to_str().unwrap()])
            .unwrap();
        let first = Connection::open(&database).unwrap();
        let second = Connection::open(&database).unwrap();
        // Both openers see the columns missing before either adds them ...
        let placement_columns = ADDED_COLUMNS
            .iter()
            .filter(|(table, _, _)| *table == "overflow_placements")
            .count();
        assert_eq!(
            missing_stage_columns(&first).unwrap().len(),
            placement_columns
        );
        assert_eq!(
            missing_stage_columns(&second).unwrap().len(),
            placement_columns
        );
        // ... the second adds them, and the first, checking again under the lock, adds none.
        ensure_stage_columns(&second).unwrap();
        add_missing_stage_columns(&first).unwrap();
        assert!(missing_stage_columns(&first).unwrap().is_empty());
        drop((first, second));
        fs::remove_dir_all(&directory).unwrap();
    }

    #[test]
    fn privileged_pools_imply_userns_and_local_name_is_reserved() {
        let pools = parse_pools(Some(&json!([
            {
                "name": "batch-priv",
                "capacities": {"jobs": 2, "cpu": 16},
                "executor": ["agc", "overflow-gcp-batch"],
                "max_runtime": 1800,
                "privileged": true,
                "capabilities": ["ssd", "userns"],
            },
            {
                "name": "userns-explicit",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": ["agc", "overflow-ssh"],
                "max_runtime": 1800,
                "privileged": false,
                "capabilities": ["userns"],
            }
        ])))
        .unwrap();
        assert!(pools[0].privileged);
        assert_eq!(
            pools[0].capabilities,
            BTreeSet::from(["bwrap".to_owned(), "ssd".to_owned(), "userns".to_owned()])
        );
        assert!(!pools[1].privileged);
        assert_eq!(
            pools[1].capabilities,
            BTreeSet::from(["bwrap".to_owned(), "userns".to_owned()])
        );
        assert_eq!(parse_pools_json(&pools_json(&pools)).unwrap(), pools);

        let reserved = parse_pools(Some(&json!([{
            "name": "local",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": ["true"],
            "max_runtime": 60,
        }])))
        .unwrap_err();
        assert_eq!(reserved.code, "broker-config-invalid");

        for bad in [
            json!({
                "name": "bad-priv",
                "capacities": {"jobs": 1},
                "executor": ["true"],
                "max_runtime": 60,
                "privileged": 1,
            }),
            json!({
                "name": "bad-caps",
                "capacities": {"jobs": 1},
                "executor": ["true"],
                "max_runtime": 60,
                "capabilities": ["dup", "dup"],
            }),
            json!({
                "name": "bad-cap-name",
                "capacities": {"jobs": 1},
                "executor": ["true"],
                "max_runtime": 60,
                "capabilities": ["not valid"],
            }),
        ] {
            assert_eq!(
                parse_pools(Some(&json!([bad]))).unwrap_err().code,
                "broker-config-invalid"
            );
        }
    }

    #[test]
    fn local_only_environment_accepts_only_ordinary_names_and_string_values() {
        let submitted = |raw: &str| {
            BTreeMap::from([
                ("PATH".to_owned(), "/usr/bin".to_owned()),
                (LOCAL_ENVIRONMENT_ENV.to_owned(), raw.to_owned()),
            ])
        };
        assert!(
            parse_local_environment(&BTreeMap::new())
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            parse_local_environment(&submitted(
                r#"{"GOOGLE_APPLICATION_CREDENTIALS":"/home/a/key.json"}"#
            ))
            .unwrap(),
            BTreeMap::from([(
                "GOOGLE_APPLICATION_CREDENTIALS".to_owned(),
                "/home/a/key.json".to_owned()
            )])
        );
        for invalid in [
            "not json",
            r#"["GOOGLE_APPLICATION_CREDENTIALS"]"#,
            r#"{"GOOGLE_APPLICATION_CREDENTIALS":1}"#,
            r#"{"":"x"}"#,
            r#"{"A=B":"x"}"#,
            r#"{"AGCOORD_RUN_ID":"forged"}"#,
            r#"{"_AGCOORD_OVERFLOW":"1"}"#,
            "{\"NAME\":\"nul\\u0000value\"}",
        ] {
            assert_eq!(
                parse_local_environment(&submitted(invalid))
                    .unwrap_err()
                    .code,
                "broker-submission-invalid",
                "{invalid}"
            );
        }
    }

    #[test]
    fn local_image_mounts_only_the_client_resolved_key_the_submitter_left_unset() {
        let key = "/home/operator/.config/agcoord/result-cache-client.json";
        let local = format!(r#"{{"GOOGLE_APPLICATION_CREDENTIALS":"{key}"}}"#);
        let resolved = BTreeMap::from([(LOCAL_ENVIRONMENT_ENV.to_owned(), local.clone())]);
        assert_eq!(
            local_image_result_cache_credentials(&resolved).unwrap(),
            Some(key.to_owned())
        );
        // No Google Cloud pool or no key: the client resolved nothing, so nothing is mounted.
        assert_eq!(
            local_image_result_cache_credentials(&BTreeMap::new()).unwrap(),
            None
        );
        assert_eq!(
            local_image_result_cache_credentials(&BTreeMap::from([(
                LOCAL_ENVIRONMENT_ENV.to_owned(),
                r#"{"OTHER":"/srv/other.json"}"#.to_owned()
            )]))
            .unwrap(),
            None
        );
        // A path the submitter names itself was never checked, so it is never mounted.
        for submitted in ["/srv/elsewhere/key.json", ""] {
            let mut environment = resolved.clone();
            environment.insert(
                RESULT_CACHE_CREDENTIALS_ENV.to_owned(),
                submitted.to_owned(),
            );
            assert_eq!(
                local_image_result_cache_credentials(&environment).unwrap(),
                None,
                "{submitted:?}"
            );
        }
        assert_eq!(
            local_image_result_cache_credentials(&BTreeMap::from([(
                LOCAL_ENVIRONMENT_ENV.to_owned(),
                "not json".to_owned()
            )]))
            .unwrap_err()
            .code,
            "broker-submission-invalid"
        );
    }

    #[test]
    fn run_probe_exec_captures_stderr_and_exit_code_on_failure() {
        let (ok, diag) = run_probe_exec_with_diagnostic(
            Path::new("/bin/sh"),
            &["-c".to_owned(), "exit 0".to_owned()],
        );
        assert!(ok, "unexpected failure: {diag:?}");
        assert!(diag.is_none());

        let (ok, diag) = run_probe_exec_with_diagnostic(
            Path::new("/bin/sh"),
            &[
                "-c".to_owned(),
                "echo probe-diag-marker >&2; exit 7".to_owned(),
            ],
        );
        assert!(!ok);
        let msg = diag.expect("failure should return stderr diagnostic");
        assert!(msg.contains("exit status 7"), "unexpected msg: {msg}");
        assert!(msg.contains("probe-diag-marker"), "unexpected msg: {msg}");
    }

    #[test]
    fn executor_build_context_failed_distinguishes_prestart_from_running_command_exit() {
        let connection = pre_stage_store(16 * (900 + 3600));
        ensure_schema(&connection).unwrap();
        let pool = cloud_pool(json!({}));
        let run = placed_run("check-old", 16);

        assert!(
            executor_build_context_failed(&connection, &run, BUILD_CONTEXT_FAILED_EXIT).unwrap()
        );
        assert!(!executor_build_context_failed(&connection, &run, 1).unwrap());

        record_stage(
            &connection,
            &run,
            &pool,
            "running",
            "2026-12-01T10:01:00.000Z",
        )
        .unwrap();
        assert!(
            !executor_build_context_failed(&connection, &run, BUILD_CONTEXT_FAILED_EXIT).unwrap()
        );

        let mut land = placed_run("land-ctx", 16);
        land.kind = "land".to_owned();
        land.gate_exit_status = Some(BUILD_CONTEXT_FAILED_EXIT);
        assert!(executor_build_context_failed(&connection, &land, -1).unwrap());
    }

    #[test]
    fn fallback_shape_report_reconciles_catalog_buckets_and_budget_and_rejects_post_running_change()
    {
        const GIB: u64 = 1024 * 1024 * 1024;
        let connection = Connection::open_in_memory().unwrap();
        ensure_schema(&connection).unwrap();
        let pool = parse_pools(Some(&json!([
            {
                "name": "batch",
                "capacities": {
                    "cpu": 32,
                    "jobs": 4,
                    "family:c3d:cpu": 16,
                    "family:n2d:cpu": 16,
                },
                "shapes": [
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
                    {
                        "name": "n2d-standard-16",
                        "supply": {"cpu": 16, "memory": 64 * GIB},
                        "consume": {"cpu": 16, "jobs": 1, "family:n2d:cpu": 16},
                        "cost": 17.0,
                    },
                ],
                "executor": ["agc", "overflow-gcp-batch"],
                "max_start_wait": 900,
                "max_runtime": 3600,
                "budget": {"cpu_hours_per_day": 100.0},
            }
        ])))
        .unwrap()
        .remove(0);

        let mut run = placed_run("check-fb", 5);
        run.resources.insert("memory".to_owned(), 24 * GIB);
        place(
            &connection,
            &run,
            &pool,
            &pool.shapes[0],
            0,
            "2026-12-01T10:00:00.000Z",
        )
        .unwrap();

        // Shape cannot be reported on `image-pushed` before submission.
        assert_eq!(
            record_stage_with_shape(
                &connection,
                &run,
                &pool,
                "image-pushed",
                Some("n2d-standard-8"),
                "2026-12-01T10:00:10.000Z",
            )
            .unwrap_err()
            .code,
            "broker-overflow-stage-invalid"
        );

        // Executor falls back from `c3d-standard-8` to `n2d-standard-16` on `submitted`.
        record_stage_with_shape(
            &connection,
            &run,
            &pool,
            "submitted",
            Some("n2d-standard-16"),
            "2026-12-01T10:00:20.000Z",
        )
        .unwrap();

        let records = live_placement_records(&connection).unwrap();
        assert_eq!(
            records["check-fb"].shape.as_deref(),
            Some("n2d-standard-16")
        );
        assert_eq!(
            records["check-fb"].consume,
            Some(BTreeMap::from([
                ("cpu".to_owned(), 16),
                ("family:n2d:cpu".to_owned(), 16),
                ("jobs".to_owned(), 1),
            ]))
        );
        let reserved_after_fb: i64 = connection
            .query_row(
                "SELECT cpu_seconds FROM overflow_placements WHERE run_id = 'check-fb'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(reserved_after_fb, 16 * (900 + 3600));

        // Recording `running` at +120 s lowers reservation using the reconciled 16 vCPUs.
        record_stage_with_shape(
            &connection,
            &run,
            &pool,
            "running",
            None,
            "2026-12-01T10:02:00.000Z",
        )
        .unwrap();
        let reserved_running: i64 = connection
            .query_row(
                "SELECT cpu_seconds FROM overflow_placements WHERE run_id = 'check-fb'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            (16 * (120 + 3600)..=16 * (121 + 3600)).contains(&reserved_running),
            "{reserved_running}"
        );

        // Once `running` is recorded, attempting to switch shape to another shape fails closed.
        assert_eq!(
            record_stage_with_shape(
                &connection,
                &run,
                &pool,
                "scheduled",
                Some("n2d-standard-8"),
                "2026-12-01T10:02:10.000Z",
            )
            .unwrap_err()
            .code,
            "broker-overflow-stage-invalid"
        );

        // Settling at +1800 s charges 16 * (~1801 s) CPU-seconds.
        settle(&connection, &run, true, "2026-12-01T10:30:00.000Z").unwrap();
        let settled_charge: i64 = connection
            .query_row(
                "SELECT cpu_seconds FROM overflow_placements WHERE run_id = 'check-fb' AND settled = 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(
            (16 * 1800..=16 * 1801).contains(&settled_charge),
            "{settled_charge}"
        );
    }
}
