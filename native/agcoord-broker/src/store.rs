use crate::batch_wait;
use crate::error::{AppError, Result};
use crate::overflow::Pool;
use crate::platform::{
    OWNER_LOCK_RETRY, OwnerLock, direct_child_of, is_descendant_process, live_owner_metadata,
    prepare_private_directory, same_process, same_worker_process, sync_file,
};
use crate::resources::{
    BackendState, Binding, initial_receipt, parse_backend_state, parse_bindings,
    parse_bindings_json, parse_capabilities_json, receipt_valid, resource_contract,
};
use rusqlite::{
    Connection, ErrorCode, OpenFlags, OptionalExtension, Row, TransactionBehavior, params,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

pub const PROTOCOL: u64 = 5;
pub const SCHEMA_FINGERPRINT: &str = "agcoord-spool-v5";
pub const MAINTENANCE_REFUSAL: &str = "agcoord-maintenance-draining";
const DATABASE_TIMEOUT: Duration = Duration::from_secs(10);
/// Pause between attempts of a step that SQLite refused as busy without waiting.
const BUSY_RETRY_INTERVAL: Duration = Duration::from_millis(25);
const LAND_GATE_REUSE_MAX_AGE: Duration = Duration::from_secs(3600);
pub const DEFAULT_GATE_PATH: &str = "/usr/bin:/bin";
const DEFAULT_LAND_MAX_BATCH_SIZE: u64 = 8;
/// Largest power of two representable as a positive SQLite `INTEGER` (`i64`).
const MAX_SAFE_LAND_BATCH_POWER_OF_TWO: u64 = 1_u64 << 62;
const LAND_BATCH_HISTORY_WINDOW: usize = 4096;
/// Most gate-bearing outcomes one estimate reads while counting a clean streak past the window.
const LAND_BATCH_MAX_STREAK_SCAN: u64 = 1 << 24;
/// Gate-bearing outcomes after which a failure carries half its weight in the batch estimate.
const LAND_BATCH_FAILURE_HALF_LIFE: f64 = 8.0;
const BATCH_LOG_UNAVAILABLE: &str = "broker-batch-log-unavailable";
const STOP_GRACE: Duration = Duration::from_secs(600);
const RECENT_LIMIT: usize = 50;

#[derive(Debug, Default, Clone)]
pub struct SnapshotFilter {
    pub repository: Option<String>,
    pub agent: Option<String>,
    pub kind: Option<String>,
    pub pool: Option<String>,
    pub limit: Option<usize>,
}

fn repository_matches(repository_id: &str, repository: &str, expected: &str) -> bool {
    repository == expected
        || repository_id == expected
        || repository.trim_end_matches("/.git") == expected.trim_end_matches("/.git")
}

fn matches_snapshot_filter(
    run: &RunRecord,
    filter: &SnapshotFilter,
    placed: &BTreeMap<String, String>,
) -> bool {
    if let Some(expected_repo) = &filter.repository
        && !repository_matches(&run.repository_id, &run.repository, expected_repo)
    {
        return false;
    }
    if let Some(expected_agent) = &filter.agent
        && run.agent != *expected_agent
    {
        return false;
    }
    if let Some(expected_kind) = &filter.kind
        && run.kind != *expected_kind
    {
        return false;
    }
    if let Some(expected_pool) = &filter.pool
        && placed
            .get(&run.run_id)
            .map(String::as_str)
            .unwrap_or("local")
            != expected_pool
    {
        return false;
    }
    true
}
const MAX_LOG_BYTES: usize = 64 * 1024;
const MAX_MAINTENANCE_REASON: usize = 256;
const MAINTENANCE_TRIGGERS: [&str; 3] = [
    "agcoord_maintenance_reject_runs",
    "agcoord_maintenance_reject_activity_insert",
    "agcoord_maintenance_reject_activity_update",
];
const MAINTENANCE_KEYS: [&str; 4] = [
    "maintenance_state",
    "maintenance_id",
    "maintenance_reason",
    "maintenance_started_at",
];

const REQUIRED_RUN_COLUMNS: &[&str] = &[
    "sequence",
    "run_id",
    "status",
    "kind",
    "phase",
    "label",
    "agent",
    "repository_id",
    "repository",
    "worktree_id",
    "checkout",
    "branch",
    "head_sha",
    "barrier",
    "resources_json",
    "resource_contract_json",
    "resource_receipt_json",
    "resource_state_json",
    "gate_run_id",
    "publication_adapter",
    "publication_request",
    "failure_reason",
    "gate_exit_status",
    "reported_exit_status",
    "caller_pid",
    "command_json",
    "environment_json",
    "created_at",
    "started_at",
    "finished_at",
    "exit_status",
    "worker_pid",
    "worker_start_token",
    "cancel_requested",
    "cancel_requested_at",
];

const RUNS_SCHEMA: &str = r#"
CREATE TABLE runs (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK (
        status IN ('queued', 'running', 'passed', 'failed', 'cancelled', 'interrupted')
    ),
    kind TEXT NOT NULL CHECK (kind IN ('check', 'full', 'merge', 'land')),
    phase TEXT NOT NULL CHECK (
        phase IN ('queued', 'running', 'preflight', 'gating', 'publishing', 'complete')
    ),
    label TEXT NOT NULL,
    agent TEXT NOT NULL,
    repository_id TEXT NOT NULL,
    repository TEXT NOT NULL,
    worktree_id TEXT NOT NULL,
    checkout TEXT NOT NULL,
    branch TEXT NOT NULL,
    head_sha TEXT,
    barrier INTEGER NOT NULL CHECK (barrier IN (0, 1)),
    resources_json TEXT NOT NULL,
    resource_contract_json TEXT NOT NULL,
    resource_receipt_json TEXT NOT NULL,
    resource_state_json TEXT NOT NULL,
    gate_run_id TEXT,
    publication_adapter TEXT,
    publication_request TEXT,
    failure_reason TEXT,
    gate_exit_status INTEGER,
    reported_exit_status INTEGER,
    caller_pid INTEGER NOT NULL,
    command_json TEXT NOT NULL,
    environment_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    exit_status INTEGER,
    worker_pid INTEGER,
    worker_start_token TEXT,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    cancel_requested_at TEXT,
    cancellation_reason TEXT,
    promoted_at TEXT,
    promoted_seq INTEGER,
    max_runtime INTEGER
);
CREATE INDEX runs_status_sequence ON runs(status, sequence);
CREATE INDEX runs_repository_sequence ON runs(repository_id, sequence);
CREATE INDEX runs_terminal_snapshot
    ON runs(
        COALESCE(finished_at, created_at) DESC,
        sequence DESC,
        repository_id,
        repository,
        agent,
        kind,
        run_id
    )
    WHERE status IN ('passed', 'failed', 'cancelled', 'interrupted');
CREATE INDEX runs_filter_agent ON runs(agent) WHERE agent != '';
CREATE INDEX runs_filter_kind ON runs(kind) WHERE kind != '';
CREATE INDEX runs_promoted ON runs(status, promoted_seq) WHERE promoted_seq IS NOT NULL;
CREATE TABLE coordinator_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
"#;

const SNAPSHOT_INDEXES_SCHEMA: &str = r#"
CREATE INDEX IF NOT EXISTS runs_terminal_snapshot
    ON runs(
        COALESCE(finished_at, created_at) DESC,
        sequence DESC,
        repository_id,
        repository,
        agent,
        kind,
        run_id
    )
    WHERE status IN ('passed', 'failed', 'cancelled', 'interrupted');
CREATE INDEX IF NOT EXISTS runs_filter_agent ON runs(agent) WHERE agent != '';
CREATE INDEX IF NOT EXISTS runs_filter_kind ON runs(kind) WHERE kind != '';
"#;

const LEASE_SCHEMA: &str = r#"
CREATE TABLE child_cpu_leases (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    lease_id TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
    status TEXT NOT NULL CHECK (status IN ('waiting', 'active', 'released', 'cancelled')),
    requested INTEGER NOT NULL CHECK (requested > 0),
    minimum INTEGER NOT NULL CHECK (minimum > 0 AND minimum <= requested),
    granted INTEGER NOT NULL DEFAULT 0 CHECK (granted >= 0 AND granted <= requested),
    owner_pid INTEGER NOT NULL CHECK (owner_pid > 0),
    owner_start_token TEXT NOT NULL,
    bypass_count INTEGER NOT NULL DEFAULT 0 CHECK (bypass_count >= 0),
    created_at TEXT NOT NULL,
    acquired_at TEXT,
    finished_at TEXT
);
CREATE INDEX child_cpu_leases_run_sequence ON child_cpu_leases(run_id, sequence);
CREATE INDEX child_cpu_leases_status_sequence ON child_cpu_leases(status, sequence);
"#;

const RUNS_V2_SCHEMA: &str = r#"
CREATE TABLE runs_v2 (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK (
        status IN ('queued', 'running', 'passed', 'failed', 'cancelled', 'interrupted')
    ),
    kind TEXT NOT NULL CHECK (kind IN ('check', 'full', 'merge', 'land')),
    phase TEXT NOT NULL CHECK (
        phase IN ('queued', 'running', 'preflight', 'gating', 'publishing', 'complete')
    ),
    label TEXT NOT NULL,
    agent TEXT NOT NULL,
    repository_id TEXT NOT NULL,
    repository TEXT NOT NULL,
    worktree_id TEXT NOT NULL,
    checkout TEXT NOT NULL,
    branch TEXT NOT NULL,
    head_sha TEXT,
    barrier INTEGER NOT NULL CHECK (barrier IN (0, 1)),
    resources_json TEXT NOT NULL,
    gate_run_id TEXT,
    publication_adapter TEXT,
    publication_request TEXT,
    failure_reason TEXT,
    gate_exit_status INTEGER,
    reported_exit_status INTEGER,
    caller_pid INTEGER NOT NULL,
    command_json TEXT NOT NULL,
    environment_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    exit_status INTEGER,
    worker_pid INTEGER,
    worker_start_token TEXT,
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    cancel_requested_at TEXT
);
"#;

#[derive(Clone, Debug)]
pub struct Paths {
    pub state_dir: PathBuf,
    pub database: PathBuf,
    pub logs: PathBuf,
    pub gate_path: String,
    database_timeout: Duration,
}

impl Paths {
    pub fn new(state_dir: &Path) -> Self {
        Self {
            state_dir: state_dir.to_owned(),
            database: state_dir.join("queue.sqlite3"),
            logs: state_dir.join("logs"),
            gate_path: DEFAULT_GATE_PATH.to_owned(),
            database_timeout: DATABASE_TIMEOUT,
        }
    }

    pub fn configured(mut self) -> Result<Self> {
        self.database_timeout = database_timeout(&self)?;
        Ok(self)
    }

    pub fn prepare(&self) -> Result<()> {
        prepare_private_directory(&self.state_dir)?;
        prepare_private_directory(&self.logs)
    }

    /// How long a connection waits for a spool lock before refusing with
    /// `broker-database-busy`: the configured `database_timeout`.
    pub fn busy_bound(&self) -> Duration {
        self.database_timeout
    }
}

/// Run `step` until it no longer meets a busy spool or the busy bound is spent.
///
/// The busy timeout of a connection does not cover every lock wait: SQLite answers some with
/// `SQLITE_BUSY` at once, among them a journal-mode change, a read transaction that must
/// become a write, and a write from a stale WAL snapshot.  A step that can meet one is
/// therefore retried whole, on its own connections, until it succeeds or the bound measured
/// from its first attempt is spent.  Each attempt connects with only what remains of the
/// bound as its busy timeout, so a step refuses with `broker-database-busy` once one bound
/// has passed, as a single write would, and never sooner.  `step` must leave the spool
/// valid when it fails part way, and must connect only through the paths it is given.
pub fn within_busy_bound<T>(paths: &Paths, mut step: impl FnMut(&Paths) -> Result<T>) -> Result<T> {
    let deadline = Instant::now() + paths.database_timeout;
    loop {
        let attempt = Paths {
            database_timeout: deadline.saturating_duration_since(Instant::now()),
            ..paths.clone()
        };
        match step(&attempt) {
            Err(error) if error.code == "broker-database-busy" => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(error);
                }
                thread::sleep(BUSY_RETRY_INTERVAL.min(remaining));
            }
            outcome => return outcome,
        }
    }
}

#[derive(Clone, Debug)]
pub struct OwnerInfo {
    pub pid: u32,
    pub implementation: String,
    pub version: String,
    pub build: String,
    pub phase: String,
    pub capacities: BTreeMap<String, u64>,
    pub resource_bindings: BTreeMap<String, Binding>,
    pub resource_capabilities: Value,
    pub local_runtime: crate::overflow::Runtime,
    pub local_image: bool,
    pub local_image_enter: bool,
    pub local_image_capabilities: BTreeSet<String>,
    pub overflow_pools: Vec<Pool>,
    /// Whether the owner schedules by promotion; one that predates it publishes nothing.
    pub queue_promotion: bool,
    /// Whether the owner supports `[gate] host_preflight_command` on land runs.
    pub host_preflight: bool,
}

#[derive(Clone, Debug)]
pub struct SubmitRequest {
    pub run_id: String,
    pub kind: String,
    pub label: String,
    pub agent: String,
    pub repository_id: String,
    pub repository: String,
    pub worktree_id: String,
    pub checkout: PathBuf,
    pub branch: String,
    pub head_sha: Option<String>,
    pub resources: BTreeMap<String, u64>,
    pub gate_run_id: Option<String>,
    pub publication_adapter: Option<String>,
    pub publication_request: Option<Value>,
    pub caller_pid: u32,
    pub command: Vec<String>,
    pub environment: BTreeMap<String, String>,
    pub local_image: bool,
    /// How long the job may run on this machine, in seconds; `None` only for a merge.
    pub max_runtime: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct PhaseRequest {
    pub run_id: String,
    pub worker_pid: u32,
    pub worker_start_token: String,
    pub checkout: PathBuf,
    pub head_sha: String,
    pub new_head_sha: Option<String>,
    pub phase: String,
    pub gate_exit_status: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct ReuseRequest {
    pub run_id: String,
    pub worker_pid: u32,
    pub worker_start_token: String,
    pub checkout: PathBuf,
    pub head_sha: String,
    pub image_id: Option<String>,
}

#[derive(Clone, Debug)]
pub struct AdmissionRequest {
    pub run_id: String,
    pub kind: String,
    pub worker_pid: u32,
    pub worker_start_token: String,
    pub checkout: PathBuf,
    pub head_sha: String,
}

#[derive(Clone, Debug)]
pub struct LandResultRequest {
    pub run_id: String,
    pub worker_pid: u32,
    pub worker_start_token: String,
    pub exit_status: i64,
    pub failure_reason: Option<String>,
}

#[derive(Clone, Debug)]
pub struct BatchClaimRequest {
    pub run_id: String,
    pub worker_pid: u32,
    pub worker_start_token: String,
    pub checkout: PathBuf,
    pub head_sha: String,
    pub member_run_ids: Vec<String>,
    pub screened: BTreeMap<String, Option<&'static str>>,
    pub target_branch: Option<String>,
    pub max_batch_size: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct BatchStatusRequest {
    pub run_id: String,
    pub worker_pid: u32,
    pub worker_start_token: String,
    pub checkout: PathBuf,
    pub head_sha: String,
}

#[derive(Clone, Debug)]
pub struct BatchSliceRequest {
    pub identity: BatchStatusRequest,
    pub gating_head_sha: String,
    pub member_run_ids: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DroppedBatchMember {
    pub run_id: String,
    pub reason: String,
}

impl DroppedBatchMember {
    pub fn to_json_value(&self) -> Value {
        json!({
            "run_id": self.run_id,
            "reason": self.reason,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttributedBatchFailure {
    pub run_id: String,
    pub units: Vec<String>,
}

impl AttributedBatchFailure {
    pub fn to_json_value(&self) -> Value {
        json!({
            "run_id": self.run_id,
            "units": self.units,
        })
    }
}

#[derive(Clone, Debug)]
pub struct BatchStepPayload {
    pub step: Option<u64>,
    pub member_run_ids: Option<Vec<String>>,
    pub gated_member_run_ids: Option<Vec<String>>,
    pub dropped: Option<Vec<DroppedBatchMember>>,
    pub attributed: Option<Vec<AttributedBatchFailure>>,
    pub base_sha: Option<String>,
    pub gating_head_sha: Option<String>,
    pub gate_reused_from: Option<String>,
    pub gate_exit_status: Option<i64>,
    pub outcome: String,
    pub split: Option<[u64; 2]>,
    pub published_sha: Option<String>,
}

impl BatchStepPayload {
    pub fn from_json_str(raw: &str) -> Result<Self> {
        let value: Value = serde_json::from_str(raw)
            .map_err(|error| AppError::usage(format!("--step-json is invalid: {error}")))?;
        let Some(object) = value.as_object() else {
            return Err(AppError::usage("--step-json must be a JSON object"));
        };
        const ALLOWED: &[&str] = &[
            "step",
            "member_run_ids",
            "gated_member_run_ids",
            "dropped",
            "attributed",
            "base_sha",
            "gating_head_sha",
            "gate_reused_from",
            "gate_exit_status",
            "outcome",
            "split",
            "published_sha",
        ];
        for key in object.keys() {
            if !ALLOWED.contains(&key.as_str()) {
                return Err(AppError::usage(format!(
                    "--step-json contains unknown field {key}"
                )));
            }
        }
        let parse_opt_str = |field: &str| -> Result<Option<String>> {
            match object.get(field) {
                None | Some(Value::Null) => Ok(None),
                Some(Value::String(s)) => Ok(Some(s.clone())),
                _ => Err(AppError::usage(format!(
                    "--step-json field {field} must be a string or null"
                ))),
            }
        };
        let parse_opt_str_list = |field: &str| -> Result<Option<Vec<String>>> {
            match object.get(field) {
                None | Some(Value::Null) => Ok(None),
                Some(Value::Array(items)) => {
                    let mut out = Vec::with_capacity(items.len());
                    for item in items {
                        let Some(s) = item.as_str() else {
                            return Err(AppError::usage(format!(
                                "--step-json field {field} must contain only strings"
                            )));
                        };
                        out.push(s.to_owned());
                    }
                    Ok(Some(out))
                }
                _ => Err(AppError::usage(format!(
                    "--step-json field {field} must be a string array or null"
                ))),
            }
        };
        let step = match object.get("step") {
            None | Some(Value::Null) => None,
            Some(v) => Some(
                v.as_u64()
                    .ok_or_else(|| AppError::usage("--step-json field step must be a u64"))?,
            ),
        };
        let dropped = match object.get("dropped") {
            None | Some(Value::Null) => None,
            Some(Value::Array(items)) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    let Some(obj) = item.as_object() else {
                        return Err(AppError::usage(
                            "--step-json field dropped must contain objects",
                        ));
                    };
                    if obj.len() != 2 || !obj.contains_key("run_id") || !obj.contains_key("reason")
                    {
                        return Err(AppError::usage(
                            "--step-json dropped items must have exact keys run_id and reason",
                        ));
                    }
                    let Some(run_id) = obj.get("run_id").and_then(Value::as_str) else {
                        return Err(AppError::usage(
                            "--step-json dropped.run_id must be a string",
                        ));
                    };
                    let Some(reason) = obj.get("reason").and_then(Value::as_str) else {
                        return Err(AppError::usage(
                            "--step-json dropped.reason must be a string",
                        ));
                    };
                    out.push(DroppedBatchMember {
                        run_id: run_id.to_owned(),
                        reason: reason.to_owned(),
                    });
                }
                Some(out)
            }
            _ => {
                return Err(AppError::usage(
                    "--step-json field dropped must be an array or null",
                ));
            }
        };
        let gate_exit_status = match object.get("gate_exit_status") {
            None | Some(Value::Null) => None,
            Some(v) => Some(v.as_i64().ok_or_else(|| {
                AppError::usage("--step-json field gate_exit_status must be an integer")
            })?),
        };
        let outcome = object
            .get("outcome")
            .and_then(Value::as_str)
            .ok_or_else(|| AppError::usage("--step-json field outcome is required"))?
            .to_owned();
        let split = match object.get("split") {
            None | Some(Value::Null) => None,
            Some(Value::Array(items)) if items.len() == 2 => {
                let l = items[0]
                    .as_u64()
                    .ok_or_else(|| AppError::usage("--step-json split[0] must be a u64"))?;
                let r = items[1]
                    .as_u64()
                    .ok_or_else(|| AppError::usage("--step-json split[1] must be a u64"))?;
                Some([l, r])
            }
            _ => {
                return Err(AppError::usage(
                    "--step-json field split must be a 2-element u64 array or null",
                ));
            }
        };
        let attributed = match object.get("attributed") {
            None | Some(Value::Null) => None,
            Some(Value::Array(items)) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    let Some(obj) = item.as_object() else {
                        return Err(AppError::usage(
                            "--step-json field attributed must contain objects",
                        ));
                    };
                    if obj.len() != 2 || !obj.contains_key("run_id") || !obj.contains_key("units") {
                        return Err(AppError::usage(
                            "--step-json attributed items must have exact keys run_id and units",
                        ));
                    }
                    let Some(run_id) = obj.get("run_id").and_then(Value::as_str) else {
                        return Err(AppError::usage(
                            "--step-json attributed.run_id must be a string",
                        ));
                    };
                    let Some(raw_units) = obj.get("units").and_then(Value::as_array) else {
                        return Err(AppError::usage(
                            "--step-json attributed.units must be a string array",
                        ));
                    };
                    let mut units = Vec::with_capacity(raw_units.len());
                    for unit_val in raw_units {
                        let Some(unit) = unit_val.as_str() else {
                            return Err(AppError::usage(
                                "--step-json attributed.units must contain only strings",
                            ));
                        };
                        units.push(unit.to_owned());
                    }
                    out.push(AttributedBatchFailure {
                        run_id: run_id.to_owned(),
                        units,
                    });
                }
                Some(out)
            }
            _ => {
                return Err(AppError::usage(
                    "--step-json field attributed must be an array or null",
                ));
            }
        };
        Ok(Self {
            step,
            member_run_ids: parse_opt_str_list("member_run_ids")?,
            gated_member_run_ids: parse_opt_str_list("gated_member_run_ids")?,
            dropped,
            attributed,
            base_sha: parse_opt_str("base_sha")?,
            gating_head_sha: parse_opt_str("gating_head_sha")?,
            gate_reused_from: parse_opt_str("gate_reused_from")?,
            gate_exit_status,
            outcome,
            split,
            published_sha: parse_opt_str("published_sha")?,
        })
    }
}

#[derive(Clone, Debug)]
pub struct BatchStepRequest {
    pub identity: BatchStatusRequest,
    pub payload: BatchStepPayload,
}

#[derive(Clone, Debug)]
pub struct BatchMemberPhaseRequest {
    pub run_id: String,
    pub worker_pid: u32,
    pub worker_start_token: String,
    pub checkout: PathBuf,
    pub head_sha: String,
    pub member_run_id: String,
    pub phase: String,
    pub new_head_sha: Option<String>,
    pub gate_exit_status: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct BatchMemberFinishRequest {
    pub run_id: String,
    pub worker_pid: u32,
    pub worker_start_token: String,
    pub checkout: PathBuf,
    pub head_sha: String,
    pub member_run_id: String,
    pub exit_status: i64,
    pub failure_reason: Option<String>,
    pub gate_exit_status: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct BatchMemberReuseRequest {
    pub run_id: String,
    pub worker_pid: u32,
    pub worker_start_token: String,
    pub checkout: PathBuf,
    pub head_sha: String,
    pub member_run_id: String,
    pub image_id: Option<String>,
}

#[derive(Clone, Debug)]
pub struct ChildLeaseRequest {
    pub lease_id: String,
    pub run_id: String,
    pub requested: u64,
    pub minimum: u64,
    pub owner_pid: u32,
    pub owner_start_token: String,
}

/// An overflow executor's report that the placed run it carries reached one stage.
#[derive(Clone, Debug)]
pub struct OverflowStageRequest {
    pub run_id: String,
    pub stage: String,
    pub shape: Option<String>,
    pub exit_status: Option<i64>,
    pub owner_pid: u32,
    pub owner_start_token: String,
}

#[derive(Clone, Debug)]
pub struct ChildLeaseOwnerRequest {
    pub lease_id: String,
    pub owner_pid: u32,
    pub owner_start_token: String,
}

#[derive(Clone, Debug)]
pub struct MaintenanceRecord {
    pub state: String,
    pub drain_id: String,
    pub reason: String,
    pub started_at: String,
}

#[derive(Clone, Debug)]
struct ChildLeaseRecord {
    sequence: i64,
    lease_id: String,
    run_id: String,
    status: String,
    requested: u64,
    minimum: u64,
    granted: u64,
    owner_pid: u32,
    owner_start_token: String,
    bypass_count: u64,
    created_at: String,
    acquired_at: Option<String>,
    finished_at: Option<String>,
}

#[derive(Clone, Debug)]
pub struct RunRecord {
    pub sequence: i64,
    pub run_id: String,
    pub status: String,
    pub kind: String,
    pub phase: String,
    pub label: String,
    pub agent: String,
    pub repository_id: String,
    pub repository: String,
    pub worktree_id: String,
    pub checkout: PathBuf,
    pub branch: String,
    pub head_sha: Option<String>,
    pub barrier: bool,
    pub resources: BTreeMap<String, u64>,
    pub resource_contract: Value,
    pub resource_receipt: Value,
    pub resource_state: BTreeMap<String, BackendState>,
    pub gate_run_id: Option<String>,
    pub publication_adapter: Option<String>,
    pub publication_request: Option<Value>,
    pub failure_reason: Option<String>,
    pub gate_exit_status: Option<i64>,
    pub reported_exit_status: Option<i64>,
    pub caller_pid: i64,
    pub command: Vec<String>,
    pub environment: BTreeMap<String, String>,
    pub created_at: String,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    pub exit_status: Option<i64>,
    pub worker_pid: Option<u32>,
    pub worker_start_token: Option<String>,
    pub cancel_requested: bool,
    pub cancellation_reason: Option<String>,
    /// When an operator promoted this row, kept for the rest of its life as an audit record.
    pub promoted_at: Option<String>,
    /// The rank among promoted rows, in the order they were promoted.
    pub promoted_seq: Option<i64>,
    /// How long the job may run on this machine, in seconds.  A merge has no limit, nor does
    /// a finished row that an earlier release wrote.
    pub max_runtime: Option<u64>,
}

impl RunRecord {
    /// Where this row stands in the queue: promoted rows first, in the order they were
    /// promoted, then every other row in submission order.  Everything that asks which of two
    /// queued rows goes first compares this key; `sequence` alone is only submission order.
    pub fn queue_order(&self) -> (i64, i64) {
        (self.promoted_seq.unwrap_or(i64::MAX), self.sequence)
    }
}

pub fn map_database_error(error: rusqlite::Error) -> AppError {
    if error.to_string().contains(MAINTENANCE_REFUSAL) {
        return AppError::new(
            "broker-draining",
            "coordinator is draining; new submissions are refused",
        );
    }
    let code = error.sqlite_error_code();
    if matches!(
        code,
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    ) {
        AppError::new(
            "broker-database-busy",
            "coordinator database is busy; retry the operation",
        )
    } else {
        AppError::new(
            "broker-database-error",
            format!("coordinator database operation failed: {error}"),
        )
    }
}

pub fn connect(paths: &Paths) -> Result<Connection> {
    let connection = Connection::open(&paths.database).map_err(map_database_error)?;
    connection
        .busy_timeout(paths.database_timeout)
        .map_err(map_database_error)?;
    connection
        .pragma_update(None, "foreign_keys", "ON")
        .map_err(map_database_error)?;
    Ok(connection)
}

pub(crate) fn table_columns(connection: &Connection, table: &str) -> Result<Vec<String>> {
    let mut statement = connection
        .prepare("SELECT name FROM pragma_table_info(?1) ORDER BY cid")
        .map_err(map_database_error)?;
    let rows = statement
        .query_map(params![table], |row| row.get::<_, String>(0))
        .map_err(map_database_error)?;
    rows.collect::<std::result::Result<Vec<_>, _>>()
        .map_err(map_database_error)
}

/// Execute `step` while holding SQLite's write lock (`BEGIN IMMEDIATE`).
///
/// Schema migrations and backfills follow a two-phase discipline in WAL mode:
/// callers first check read-only whether the target schema is already in place (taking
/// no write lock on steady-state opens), and when work remains, enter this helper and
/// re-check inside the write lock before executing DDL or backfill writes.
///
/// When `connection` is in autocommit mode, `BEGIN IMMEDIATE` waits up to the connection's
/// `busy_timeout` for any concurrent writer to commit and then acquires the write lock on
/// the latest committed WAL state. When the caller already holds an open write transaction,
/// a named savepoint isolates partial changes on error without ending the outer transaction.
pub(crate) fn with_immediate_transaction<T>(
    connection: &Connection,
    savepoint: &str,
    step: impl FnOnce(&Connection) -> Result<T>,
) -> Result<T> {
    debug_assert!(
        !savepoint.is_empty()
            && savepoint
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    );
    let own_transaction = connection.is_autocommit();
    if own_transaction {
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(map_database_error)?;
    } else {
        connection
            .execute_batch(&format!("SAVEPOINT {savepoint}"))
            .map_err(map_database_error)?;
    }
    match step(connection) {
        Ok(value) => {
            if own_transaction {
                if let Err(error) = connection.execute_batch("COMMIT") {
                    let _ = connection.execute_batch("ROLLBACK");
                    return Err(map_database_error(error));
                }
            } else if let Err(error) =
                connection.execute_batch(&format!("RELEASE SAVEPOINT {savepoint}"))
            {
                let _ = connection.execute_batch(&format!(
                    "ROLLBACK TO SAVEPOINT {savepoint}; RELEASE SAVEPOINT {savepoint}"
                ));
                return Err(map_database_error(error));
            }
            Ok(value)
        }
        Err(error) => {
            if own_transaction {
                let _ = connection.execute_batch("ROLLBACK");
            } else {
                let _ = connection.execute_batch(&format!(
                    "ROLLBACK TO SAVEPOINT {savepoint}; RELEASE SAVEPOINT {savepoint}"
                ));
            }
            Err(error)
        }
    }
}

fn snapshot_indexes_present(connection: &Connection) -> Result<bool> {
    let count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE type = 'index'
               AND name IN (
                   'runs_terminal_snapshot',
                   'runs_filter_agent',
                   'runs_filter_kind'
               )",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(count == 3)
}

fn ensure_snapshot_indexes(connection: &Connection) -> Result<()> {
    if snapshot_indexes_present(connection)? {
        return Ok(());
    }
    with_immediate_transaction(connection, "snapshot_indexes_upgrade", |connection| {
        if !snapshot_indexes_present(connection)? {
            connection
                .execute_batch(SNAPSHOT_INDEXES_SCHEMA)
                .map_err(map_database_error)?;
        }
        Ok(())
    })
}

const PROMOTION_COLUMNS: [(&str, &str); 2] = [("promoted_at", "TEXT"), ("promoted_seq", "INTEGER")];

fn promotion_columns_present(connection: &Connection, schema: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT COUNT(*) = 2 FROM pragma_table_info('runs', ?1)
             WHERE name IN ('promoted_at', 'promoted_seq')",
            params![schema],
            |row| row.get(0),
        )
        .map_err(map_database_error)
}

fn promotion_schema_present(connection: &Connection) -> Result<bool> {
    let indexed: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master
                           WHERE type = 'index' AND name = 'runs_promoted')",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(indexed && promotion_columns_present(connection, "main")?)
}

/// Add the nullable promotion columns, and the index over the few rows that use them, to a
/// spool an earlier release wrote.  Its rows keep submission order.
fn ensure_promotion_schema(connection: &Connection) -> Result<()> {
    if promotion_schema_present(connection)? {
        return Ok(());
    }
    with_immediate_transaction(connection, "promotion_upgrade", |connection| {
        let present = table_columns(connection, "runs")?;
        for (name, definition) in PROMOTION_COLUMNS {
            if !present.iter().any(|column| column == name) {
                connection
                    .execute_batch(&format!("ALTER TABLE runs ADD COLUMN {name} {definition}"))
                    .map_err(map_database_error)?;
            }
        }
        connection
            .execute_batch(
                "CREATE INDEX IF NOT EXISTS runs_promoted
                     ON runs(status, promoted_seq) WHERE promoted_seq IS NOT NULL",
            )
            .map_err(map_database_error)
    })
}

fn database_timeout(paths: &Paths) -> Result<Duration> {
    let path = paths.state_dir.join("config.json");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(DATABASE_TIMEOUT),
        Err(error) => {
            return Err(AppError::new(
                "broker-config-invalid",
                format!("cannot read broker configuration: {error}"),
            ));
        }
    };
    let document: Value = serde_json::from_str(&text).map_err(|_| {
        AppError::new(
            "broker-config-invalid",
            "broker configuration is not valid JSON",
        )
    })?;
    let object = document.as_object().ok_or_else(|| {
        AppError::new(
            "broker-config-invalid",
            "broker configuration must be one JSON object",
        )
    })?;
    let allowed = [
        "capacities",
        "capabilities",
        "bindings",
        "cgroup_root",
        "cgroup_io",
        "database_timeout",
        "land_gate_reuse_max_age",
        "land_max_batch_size",
        "stop_grace",
        "preempt_after",
        "reserve_after",
        "max_runtime",
        "native_broker",
        "overflow_pools",
    ];
    if let Some(unknown) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(AppError::new(
            "broker-config-invalid",
            format!("broker configuration has unknown key {unknown}"),
        ));
    }
    for section in ["capacities", "bindings"] {
        if object
            .get(section)
            .is_some_and(|value| !value.is_object() && !value.is_null())
        {
            return Err(AppError::new(
                "broker-config-invalid",
                format!("broker configuration section {section} must be a JSON object"),
            ));
        }
    }
    if let Some(root) = object.get("cgroup_root")
        && !root.is_null()
        && root.as_str().is_none_or(|value| value.trim().is_empty())
    {
        return Err(AppError::new(
            "broker-config-invalid",
            "broker configuration cgroup_root must be a non-empty string",
        ));
    }
    if let Some(native) = object.get("native_broker") {
        let native = native.as_object().ok_or_else(|| {
            AppError::new(
                "broker-config-invalid",
                "broker configuration native_broker must be a JSON object",
            )
        })?;
        if native.keys().any(|key| {
            !matches!(
                key.as_str(),
                "path" | "allow_development" | "managed_service"
            )
        }) {
            return Err(AppError::new(
                "broker-config-invalid",
                "broker configuration native_broker has an unknown key",
            ));
        }
        let selected = native
            .get("path")
            .and_then(Value::as_str)
            .filter(|path| !path.is_empty() && !path.contains('\0'))
            .map(Path::new)
            .filter(|path| path.is_absolute());
        if selected.is_none() {
            return Err(AppError::new(
                "broker-config-invalid",
                "broker configuration native_broker path must be absolute",
            ));
        }
        if native
            .get("allow_development")
            .is_some_and(|value| !value.is_boolean())
        {
            return Err(AppError::new(
                "broker-config-invalid",
                "broker configuration native_broker allow_development must be boolean",
            ));
        }
        if native
            .get("managed_service")
            .is_some_and(|value| !value.is_boolean())
        {
            return Err(AppError::new(
                "broker-config-invalid",
                "broker configuration native_broker managed_service must be boolean",
            ));
        }
    }
    if let Some(io) = object.get("cgroup_io")
        && !io.is_null()
    {
        let io = io.as_object().ok_or_else(|| {
            AppError::new(
                "broker-config-invalid",
                "broker configuration cgroup_io must contain exactly paths",
            )
        })?;
        if io.len() != 1 || !io.contains_key("paths") {
            return Err(AppError::new(
                "broker-config-invalid",
                "broker configuration cgroup_io must contain exactly paths",
            ));
        }
        let paths = io["paths"]
            .as_array()
            .filter(|paths| !paths.is_empty())
            .ok_or_else(|| {
                AppError::new(
                    "broker-config-invalid",
                    "broker configuration cgroup_io paths must be a non-empty list",
                )
            })?;
        let mut identities = BTreeSet::new();
        for path in paths {
            let path = path
                .as_str()
                .filter(|path| !path.is_empty() && !path.contains('\0'))
                .map(Path::new)
                .filter(|path| path.is_absolute())
                .ok_or_else(|| {
                    AppError::new(
                        "broker-config-invalid",
                        "broker configuration cgroup_io paths must be absolute strings",
                    )
                })?;
            if !identities.insert(path.to_owned()) {
                return Err(AppError::new(
                    "broker-config-invalid",
                    "broker configuration cgroup_io paths must be unique",
                ));
            }
        }
    }
    if let Some(value) = object.get("land_gate_reuse_max_age")
        && value
            .as_f64()
            .filter(|seconds| seconds.is_finite() && *seconds >= 0.0 && *seconds <= 2_147_483.647)
            .is_none()
    {
        return Err(AppError::new(
            "broker-config-invalid",
            "land_gate_reuse_max_age must be a finite number of seconds from 0 to 2147483.647",
        ));
    }
    if let Some(value) = object.get("land_max_batch_size") {
        parse_land_max_batch_size(value)?;
    }
    if let Some(value) = object.get("stop_grace")
        && value
            .as_f64()
            .filter(|seconds| seconds.is_finite() && *seconds >= 0.0 && *seconds <= 2_147_483.647)
            .is_none()
    {
        return Err(AppError::new(
            "broker-config-invalid",
            "stop_grace must be a finite number of seconds from 0 to 2147483.647",
        ));
    }
    for name in ["preempt_after", "reserve_after"] {
        if let Some(value) = object.get(name) {
            parse_wait_seconds(name, value)?;
        }
    }
    crate::runtime_limit::parse_defaults(object.get(crate::runtime_limit::COLUMN))?;
    crate::overflow::parse_capabilities_field(object.get("capabilities"), "broker configuration")?;
    let Some(value) = object.get("database_timeout") else {
        return Ok(DATABASE_TIMEOUT);
    };
    let seconds = value
        .as_f64()
        .filter(|seconds| seconds.is_finite() && *seconds > 0.0 && *seconds <= 2_147_483.647)
        .ok_or_else(|| {
            AppError::new(
                "broker-config-invalid",
                "database_timeout must be a positive finite number no greater than 2147483.647",
            )
        })?;
    Ok(Duration::from_secs_f64(seconds))
}

/// Read only on broker startup. Released clients strictly validate config.json.
pub fn configured_gate_path(paths: &Paths) -> Result<String> {
    let path = paths.state_dir.join("gate.json");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(DEFAULT_GATE_PATH.to_owned());
        }
        Err(error) => {
            return Err(AppError::new(
                "broker-config-invalid",
                format!("cannot read gate configuration: {error}"),
            ));
        }
    };
    let document: Value = serde_json::from_str(&text).map_err(|_| {
        AppError::new(
            "broker-config-invalid",
            "gate configuration is not valid JSON",
        )
    })?;
    let object = document.as_object().ok_or_else(|| {
        AppError::new(
            "broker-config-invalid",
            "gate configuration must be one JSON object",
        )
    })?;
    if object.keys().any(|key| key != "gate_path") {
        return Err(AppError::new(
            "broker-config-invalid",
            "gate.json accepts only gate_path",
        ));
    }
    Ok(match object.get("gate_path") {
        None => DEFAULT_GATE_PATH,
        Some(value) => value
            .as_str()
            .filter(|path| {
                path.split(':').all(|part| part.starts_with('/'))
                    && !path.bytes().any(|byte| byte.is_ascii_control())
            })
            .ok_or_else(|| {
                AppError::new(
                    "broker-config-invalid",
                    "gate_path must be colon-separated absolute paths without control characters",
                )
            })?,
    }
    .to_owned())
}

/// How long a gracefully stopping broker lets running jobs finish; zero interrupts them at once.
pub fn configured_stop_grace(paths: &Paths) -> Result<Duration> {
    let path = paths.state_dir.join("config.json");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(STOP_GRACE),
        Err(error) => {
            return Err(AppError::new(
                "broker-config-invalid",
                format!("cannot read broker configuration: {error}"),
            ));
        }
    };
    let document: Value = serde_json::from_str(&text).map_err(|_| {
        AppError::new(
            "broker-config-invalid",
            "broker configuration is not valid JSON",
        )
    })?;
    let Some(value) = document.get("stop_grace") else {
        return Ok(STOP_GRACE);
    };
    let seconds = value
        .as_f64()
        .filter(|seconds| seconds.is_finite() && *seconds >= 0.0 && *seconds <= 2_147_483.647)
        .ok_or_else(|| {
            AppError::new(
                "broker-config-invalid",
                "stop_grace must be a finite number of seconds from 0 to 2147483.647",
            )
        })?;
    Ok(Duration::from_secs_f64(seconds))
}

/// How long the oldest queued row that lacks only local capacity waits, counted from when
/// it last entered the queue, before it may preempt later checks. Defaults to 300 seconds,
/// independent of overflow pool `wait_threshold`.
pub fn configured_preempt_after(paths: &Paths) -> Result<Duration> {
    configured_wait(paths, "preempt_after", crate::preempt::default_after())
}

/// How long a queued row that may overflow waits, counted from when it last entered the
/// queue, before it may reserve capacity in one pool.  Defaults to 900 seconds.
pub fn configured_reserve_after(paths: &Paths) -> Result<Duration> {
    configured_wait(paths, "reserve_after", crate::reservation::DEFAULT_AFTER)
}

fn parse_wait_seconds(name: &str, value: &Value) -> Result<Duration> {
    value
        .as_f64()
        .filter(|seconds| seconds.is_finite() && *seconds >= 0.0 && *seconds <= 2_147_483.647)
        .map(Duration::from_secs_f64)
        .ok_or_else(|| {
            AppError::new(
                "broker-config-invalid",
                format!("{name} must be a finite number of seconds from 0 to 2147483.647"),
            )
        })
}

fn configured_wait(paths: &Paths, name: &str, default: Duration) -> Result<Duration> {
    let path = paths.state_dir.join("config.json");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(default),
        Err(error) => {
            return Err(AppError::new(
                "broker-config-invalid",
                format!("cannot read broker configuration: {error}"),
            ));
        }
    };
    let document: Value = serde_json::from_str(&text).map_err(|_| {
        AppError::new(
            "broker-config-invalid",
            "broker configuration is not valid JSON",
        )
    })?;
    document
        .get(name)
        .map_or(Ok(default), |value| parse_wait_seconds(name, value))
}

/// How long a passed `full` receipt may authorize a land gate; zero disables reuse.
fn land_gate_reuse_max_age(paths: &Paths) -> Result<Duration> {
    let path = paths.state_dir.join("config.json");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(LAND_GATE_REUSE_MAX_AGE);
        }
        Err(error) => {
            return Err(AppError::new(
                "broker-config-invalid",
                format!("cannot read broker configuration: {error}"),
            ));
        }
    };
    let document: Value = serde_json::from_str(&text).map_err(|_| {
        AppError::new(
            "broker-config-invalid",
            "broker configuration is not valid JSON",
        )
    })?;
    let Some(value) = document.get("land_gate_reuse_max_age") else {
        return Ok(LAND_GATE_REUSE_MAX_AGE);
    };
    let seconds = value
        .as_f64()
        .filter(|seconds| seconds.is_finite() && *seconds >= 0.0 && *seconds <= 2_147_483.647)
        .ok_or_else(|| {
            AppError::new(
                "broker-config-invalid",
                "land_gate_reuse_max_age must be a finite number of seconds from 0 to 2147483.647",
            )
        })?;
    Ok(Duration::from_secs_f64(seconds))
}

pub fn largest_power_of_two_le(value: u64) -> u64 {
    if value <= 1 {
        1
    } else {
        1_u64 << (63 - value.leading_zeros())
    }
}

fn parse_land_max_batch_size(value: &Value) -> Result<Option<u64>> {
    if value.is_null() {
        return Ok(None);
    }
    let limit = value.as_i64().filter(|limit| *limit >= 1).ok_or_else(|| {
        AppError::new(
            "broker-config-invalid",
            "land_max_batch_size must be a positive signed 64-bit integer or null",
        )
    })?;
    Ok(Some(limit as u64))
}

pub fn configured_land_max_batch_size(paths: &Paths) -> Result<Option<u64>> {
    let path = paths.state_dir.join("config.json");
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Some(DEFAULT_LAND_MAX_BATCH_SIZE));
        }
        Err(error) => {
            return Err(AppError::new(
                "broker-config-invalid",
                format!("cannot read broker configuration: {error}"),
            ));
        }
    };
    let document: Value = serde_json::from_str(&text).map_err(|_| {
        AppError::new(
            "broker-config-invalid",
            "broker configuration is not valid JSON",
        )
    })?;
    let Some(value) = document.get("land_max_batch_size") else {
        return Ok(Some(DEFAULT_LAND_MAX_BATCH_SIZE));
    };
    parse_land_max_batch_size(value)
}

/// Exact deductive binary-splitting golden-ratio doubling curve (Sobel-Groll / Hwang / Ungar).
///
/// Doubling from `B/2` to `B = 2^k` reduces expected gate runs per PR iff
/// `(1 - p)^(B/2) > 1 / phi` (`phi = (1 + sqrt(5)) / 2`), i.e., `p < 1 - phi^(-2/B)`
/// (equivalently `(B/2) * (-ln(1 - p)) < ln(phi)`).
pub fn adaptive_batch_size_for_failure_rate(p_hat: f64) -> u64 {
    if !p_hat.is_finite() || p_hat >= 1.0 {
        return 1;
    }
    if p_hat <= 0.0 {
        return MAX_SAFE_LAND_BATCH_POWER_OF_TWO;
    }
    let phi = (1.0_f64 + 5.0_f64.sqrt()) * 0.5;
    let ln_phi = phi.ln();
    let neg_ln_one_minus_p = -(-p_hat).ln_1p();
    let mut batch = 1_u64;
    while batch < MAX_SAFE_LAND_BATCH_POWER_OF_TWO {
        if (batch as f64) * neg_ln_one_minus_p < ln_phi {
            batch <<= 1;
        } else {
            break;
        }
    }
    batch
}

/// Leading clean gate-bearing outcomes needed before the estimator can reach `ceiling`, with
/// margin: a clean streak `s` earns `B` once `1 / (s + 2) < 1 - phi^(-2/B)`, i.e. near
/// `s = B / (2 ln phi) ~= 1.04 B`.
fn land_batch_streak_scan_limit(ceiling: u64) -> u64 {
    ceiling
        .saturating_add(ceiling / 8)
        .saturating_add(16)
        .min(LAND_BATCH_MAX_STREAK_SCAN)
}

/// Recency-weighted suffix-max failure-rate estimate over gate-bearing outcomes.
///
/// Every history, including an empty one, uses this one formula with a Laplace `x + 2`
/// denominator: a repository earns batching only by passing gates.
///
/// `streak` is the count of leading passes and `failure_ages` the 1-indexed ages (newest first)
/// of the failures within the lookback window, ascending. A failure of age `a` weighs
/// `gamma^(a - 1)`, where `gamma = 0.5^(1 / H)` and `H` is the half-life. With `cf(d)` the total
/// weight of the failures no older than `d` and `nd(d) = (1 - gamma^d) / (1 - gamma)` the
/// discounted number of outcomes in that suffix:
/// `p_hat = max(1 / (s + 2), max_d min(1, 1 / (d + 2) + cf(d) / (nd(d) + 2)))`
/// over the failure ages `d`.
///
/// A further pass never raises the estimate: it shrinks every failure's weight while the streak,
/// the ages, and the discounted counts only grow.
fn land_batch_failure_estimate(streak: u64, failure_ages: &[u64]) -> f64 {
    let gamma = 0.5_f64.powf(1.0 / LAND_BATCH_FAILURE_HALF_LIFE);
    let mut p_hat = 1.0 / (streak as f64 + 2.0);
    let mut weighted_failures = 0.0;
    for &age in failure_ages {
        weighted_failures += gamma.powf((age - 1) as f64);
        let weighted_outcomes = (1.0 - gamma.powf(age as f64)) / (1.0 - gamma);
        let suffix = 1.0 / (age as f64 + 2.0) + weighted_failures / (weighted_outcomes + 2.0);
        p_hat = p_hat.max(suffix.min(1.0));
    }
    p_hat
}

/// The adaptive power-of-two batch ceiling for one repository's next land batch.
///
/// `demand` is how many lands the caller could batch at most (the leader plus its candidates);
/// it only bounds how far a clean streak is counted beyond the lookback window, so it never
/// lowers the result below what that many lands could use.
pub fn compute_adaptive_land_batch_size(
    paths: &Paths,
    connection: &Connection,
    repository_id: &str,
    demand: Option<u64>,
) -> Result<u64> {
    let cap_b = configured_land_max_batch_size(paths)?.map(largest_power_of_two_le);
    if cap_b == Some(1) {
        return Ok(1);
    }
    let ceiling = cap_b
        .unwrap_or(MAX_SAFE_LAND_BATCH_POWER_OF_TWO)
        .min(demand.map_or(MAX_SAFE_LAND_BATCH_POWER_OF_TWO, largest_power_of_two_le));
    let window = LAND_BATCH_HISTORY_WINDOW as u64;
    // A window of clean outcomes already earns 2048; count further only when more could be used.
    let scan_limit = if ceiling > 2048 {
        window.max(land_batch_streak_scan_limit(ceiling))
    } else {
        window
    };
    // Count only genuine gate outcomes so pre-gate merge/preflight refusals,
    // post-gate publication failures, and infrastructure/host failures do not
    // distort the group-testing failure rate or displace real gate runs.
    // Newest means last finished: a promoted land that finishes first must not
    // bury the later failure of a land submitted before it.
    let mut statement = connection
        .prepare(
            "SELECT status FROM runs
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
             LIMIT ?2",
        )
        .map_err(map_database_error)?;
    let scan_limit_i64 = i64::try_from(scan_limit).unwrap_or(i64::MAX);
    let mut rows = statement
        .query(params![repository_id, scan_limit_i64])
        .map_err(map_database_error)?;
    let mut total = 0_u64;
    let mut streak = 0_u64;
    let mut failure_ages = Vec::new();
    while let Some(row) = rows.next().map_err(map_database_error)? {
        let status: String = row.get(0).map_err(map_database_error)?;
        let passed = status == "passed";
        if total >= window && (!passed || !failure_ages.is_empty()) {
            // Beyond the window only the leading clean streak matters, and it has ended.
            break;
        }
        total += 1;
        if passed {
            if failure_ages.is_empty() {
                streak += 1;
            }
        } else {
            failure_ages.push(total);
        }
    }
    let raw_b =
        adaptive_batch_size_for_failure_rate(land_batch_failure_estimate(streak, &failure_ages));
    let bounded = match cap_b {
        Some(cap) => raw_b.min(cap),
        None => raw_b,
    };
    Ok(bounded.max(1))
}

pub fn now(connection: &Connection) -> Result<String> {
    connection
        .query_row("SELECT strftime('%Y-%m-%dT%H:%M:%fZ', 'now')", [], |row| {
            row.get(0)
        })
        .map_err(map_database_error)
}

fn protocol(connection: &Connection) -> Result<u64> {
    let value: Option<String> = connection
        .query_row(
            "SELECT value FROM coordinator_meta WHERE key = 'protocol'",
            [],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| {
            // Contention is transient and retryable; only an unreadable table is a schema fault.
            if matches!(
                error.sqlite_error_code(),
                Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
            ) {
                map_database_error(error)
            } else {
                AppError::new(
                    "broker-schema-invalid",
                    "coordinator database has no readable protocol metadata",
                )
            }
        })?;
    value
        .ok_or_else(|| {
            AppError::new(
                "broker-schema-invalid",
                "coordinator database has no protocol value",
            )
        })?
        .parse()
        .map_err(|_| {
            AppError::new(
                "broker-schema-invalid",
                "coordinator database protocol is not an integer",
            )
        })
}

pub(crate) fn metadata(connection: &Connection, key: &str) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT value FROM coordinator_meta WHERE key = ?1",
            params![key],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)
}

pub(crate) fn set_metadata(connection: &Connection, key: &str, value: &str) -> Result<()> {
    connection
        .execute(
            "INSERT INTO coordinator_meta(key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )
        .map_err(map_database_error)?;
    Ok(())
}

pub(crate) fn drain_id_valid(value: &str) -> bool {
    value.len() == 18
        && value.starts_with("drain-")
        && value[6..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(crate) fn maintenance_time_valid(value: &str) -> bool {
    let bytes = value.as_bytes();
    let zone_start = if bytes.ends_with(b"Z") {
        bytes.len().checked_sub(1)
    } else if bytes.ends_with(b"+00:00") {
        bytes.len().checked_sub(6)
    } else {
        None
    };
    let Some(zone_start) = zone_start else {
        return false;
    };
    if zone_start < 19
        || bytes.get(4) != Some(&b'-')
        || bytes.get(7) != Some(&b'-')
        || bytes.get(10) != Some(&b'T')
        || bytes.get(13) != Some(&b':')
        || bytes.get(16) != Some(&b':')
    {
        return false;
    }
    let digits = [0..4, 5..7, 8..10, 11..13, 14..16, 17..19];
    if digits.iter().any(|range| {
        bytes
            .get(range.clone())
            .is_none_or(|part| !part.iter().all(u8::is_ascii_digit))
    }) {
        return false;
    }
    let fraction = &bytes[19..zone_start];
    if !fraction.is_empty()
        && (fraction.len() < 2
            || fraction.len() > 7
            || fraction[0] != b'.'
            || !fraction[1..].iter().all(u8::is_ascii_digit))
    {
        return false;
    }
    let parse = |range: std::ops::Range<usize>| {
        std::str::from_utf8(&bytes[range]).ok()?.parse::<u32>().ok()
    };
    let (Some(year), Some(month), Some(day), Some(hour), Some(minute), Some(second)) = (
        parse(0..4),
        parse(5..7),
        parse(8..10),
        parse(11..13),
        parse(14..16),
        parse(17..19),
    ) else {
        return false;
    };
    let leap = year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
    let days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    year > 0 && day > 0 && day <= days && hour < 24 && minute < 60 && second < 60
}

pub fn maintenance_record(connection: &Connection) -> Result<Option<MaintenanceRecord>> {
    let mut values = BTreeMap::new();
    let mut guards = BTreeSet::new();
    let mut statement = connection
        .prepare(
            "SELECT 'metadata', key, value FROM coordinator_meta
             WHERE key IN (
                'maintenance_state', 'maintenance_id',
                'maintenance_reason', 'maintenance_started_at'
             )
             UNION ALL
             SELECT 'trigger', name, NULL FROM sqlite_master
             WHERE type = 'trigger'
               AND name IN (
                  'agcoord_maintenance_reject_runs',
                  'agcoord_maintenance_reject_activity_insert',
                  'agcoord_maintenance_reject_activity_update'
               )",
        )
        .map_err(map_database_error)?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })
        .map_err(map_database_error)?;
    for row in rows {
        let (kind, name, value) = row.map_err(map_database_error)?;
        match (kind.as_str(), value) {
            ("metadata", Some(value)) => {
                values.insert(name, value);
            }
            ("trigger", None) => {
                guards.insert(name);
            }
            _ => {
                return Err(AppError::new(
                    "broker-maintenance-invalid",
                    "coordinator maintenance query returned an invalid row",
                ));
            }
        }
    }
    if values.is_empty() {
        if !guards.is_empty() {
            return Err(AppError::new(
                "broker-maintenance-invalid",
                "coordinator maintenance submission guards have no marker",
            ));
        }
        return Ok(None);
    }
    if values.len() != MAINTENANCE_KEYS.len()
        || MAINTENANCE_KEYS
            .iter()
            .any(|key| !values.contains_key(*key))
    {
        return Err(AppError::new(
            "broker-maintenance-invalid",
            "coordinator maintenance metadata is incomplete",
        ));
    }
    let state = values.remove("maintenance_state").unwrap();
    let drain_id = values.remove("maintenance_id").unwrap();
    let reason = values.remove("maintenance_reason").unwrap();
    let started_at = values.remove("maintenance_started_at").unwrap();
    if !matches!(state.as_str(), "draining" | "drained" | "recovering")
        || !(if state == "recovering" {
            crate::recovery::valid_id(&drain_id)
        } else {
            drain_id_valid(&drain_id)
        })
        || reason.is_empty()
        || reason.chars().count() > MAX_MAINTENANCE_REASON
        || reason.contains('\0')
        || !maintenance_time_valid(&started_at)
    {
        return Err(AppError::new(
            "broker-maintenance-invalid",
            "coordinator maintenance metadata is invalid",
        ));
    }
    if guards
        != MAINTENANCE_TRIGGERS
            .into_iter()
            .map(str::to_owned)
            .collect()
    {
        return Err(AppError::new(
            "broker-maintenance-invalid",
            "coordinator maintenance submission guards are missing",
        ));
    }
    Ok(Some(MaintenanceRecord {
        state,
        drain_id,
        reason,
        started_at,
    }))
}

pub fn mark_maintenance_drained(connection: &Connection) -> Result<()> {
    let record = maintenance_record(connection)?
        .ok_or_else(|| AppError::new("broker-not-draining", "coordinator is not draining"))?;
    if record.state == "recovering" {
        return Err(AppError::new(
            "host-recovery-required",
            "guarded host recovery cannot drain or resume",
        ));
    }
    if record.state != "drained" {
        set_metadata(connection, "maintenance_state", "drained")?;
    }
    Ok(())
}

pub(crate) fn install_maintenance_guards(connection: &Connection) -> Result<()> {
    connection
        .execute_batch(&format!(
            r#"
            CREATE TRIGGER {}
            BEFORE INSERT ON runs
            WHEN EXISTS (
                SELECT 1 FROM coordinator_meta
                WHERE key = 'maintenance_state'
                  AND value IN ('draining', 'drained', 'recovering')
            )
            BEGIN
                SELECT RAISE(ABORT, '{}');
            END;
            CREATE TRIGGER {}
            BEFORE INSERT ON coordinator_meta
            WHEN NEW.key = 'last_activity'
              AND EXISTS (
                  SELECT 1 FROM coordinator_meta
                  WHERE key = 'maintenance_state'
                    AND value = 'drained'
              )
            BEGIN
                SELECT RAISE(ABORT, '{}');
            END;
            CREATE TRIGGER {}
            BEFORE UPDATE OF value ON coordinator_meta
            WHEN OLD.key = 'last_activity'
              AND EXISTS (
                  SELECT 1 FROM coordinator_meta
                  WHERE key = 'maintenance_state'
                    AND value = 'drained'
              )
            BEGIN
                SELECT RAISE(ABORT, '{}');
            END;
            "#,
            MAINTENANCE_TRIGGERS[0],
            MAINTENANCE_REFUSAL,
            MAINTENANCE_TRIGGERS[1],
            MAINTENANCE_REFUSAL,
            MAINTENANCE_TRIGGERS[2],
            MAINTENANCE_REFUSAL,
        ))
        .map_err(map_database_error)
}

pub(crate) fn remove_maintenance_guards(connection: &Connection) -> Result<()> {
    for name in MAINTENANCE_TRIGGERS {
        connection
            .execute_batch(&format!("DROP TRIGGER IF EXISTS {name}"))
            .map_err(map_database_error)?;
    }
    Ok(())
}

fn maintenance_owner_pid(state_dir: &Path) -> Result<Option<u32>> {
    let Some(raw) = live_owner_metadata(state_dir)? else {
        return Ok(None);
    };
    raw.get("pid")
        .and_then(|value| value.parse::<u32>().ok())
        .filter(|pid| *pid > 0)
        .map(Some)
        .ok_or_else(|| {
            AppError::new(
                "broker-owner-metadata-invalid",
                "live coordinator owner has no valid PID",
            )
        })
}

fn maintenance_value(
    record: &MaintenanceRecord,
    protocol: u64,
    live: i64,
    broker_pid: Option<u32>,
) -> Value {
    json!({
        "state": record.state,
        "drain_id": record.drain_id,
        "reason": record.reason,
        "started_at": record.started_at,
        "protocol": protocol,
        "live": live,
        "broker_pid": broker_pid,
    })
}

pub fn begin_drain(
    state_dir: &Path,
    drain_id: &str,
    reason: Option<&str>,
    cancel_queued: bool,
) -> Result<Value> {
    if !drain_id_valid(drain_id) {
        return Err(AppError::new(
            "broker-drain-id-invalid",
            "maintenance drain ID is invalid",
        ));
    }
    let reason = reason
        .unwrap_or(if cancel_queued {
            "maintenance drain"
        } else {
            "maintenance"
        })
        .trim();
    if reason.is_empty() || reason.chars().count() > MAX_MAINTENANCE_REASON || reason.contains('\0')
    {
        return Err(AppError::new(
            "broker-drain-reason-invalid",
            format!("maintenance reason must be 1 to {MAX_MAINTENANCE_REASON} characters"),
        ));
    }
    let paths = Paths::new(state_dir).configured()?;
    if !paths.database.is_file() {
        return Err(AppError::new(
            "broker-state-missing",
            "coordinator database does not exist",
        ));
    }
    let connection = connect(&paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let selected = drain_protocol(&connection)?;
    if cancel_queued && selected != PROTOCOL {
        return Err(AppError::new(
            "broker-protocol-unsupported",
            "cancelling queued work during drain requires a protocol-5 spool",
        ));
    }
    let existing = maintenance_record(&connection)?;
    if existing.as_ref().is_some_and(|m| m.state == "recovering") {
        return Err(AppError::new(
            "host-recovery-required",
            "guarded recovery cannot be replaced by a normal drain",
        ));
    }
    if existing.is_none() {
        connection
            .execute(
                "INSERT INTO coordinator_meta(key, value)
                 VALUES ('last_activity', CAST(strftime('%s', 'now') AS TEXT))
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                [],
            )
            .map_err(map_database_error)?;
        install_maintenance_guards(&connection)?;
        let started_at = now(&connection)?;
        for (key, value) in [
            ("maintenance_state", "draining"),
            ("maintenance_id", drain_id),
            ("maintenance_reason", reason),
            ("maintenance_started_at", started_at.as_str()),
        ] {
            set_metadata(&connection, key, value)?;
        }
    }
    let cancelled = if cancel_queued {
        Some(cancel_queued_for_drain(&paths, &connection, reason)?)
    } else {
        None
    };
    let mut receipt = maintenance_status(&paths, &connection, selected)?;
    if let Some(ids) = cancelled {
        receipt["cancelled_queued_count"] = json!(ids.len());
        receipt["cancelled_queued_ids"] = json!(ids);
    }
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(receipt)
}

pub fn drain_status(state_dir: &Path) -> Result<Value> {
    let paths = Paths::new(state_dir).configured()?;
    if !paths.database.is_file() {
        return Err(AppError::new(
            "broker-state-missing",
            "coordinator database does not exist",
        ));
    }
    let connection = connect(&paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let selected = drain_protocol(&connection)?;
    let receipt = maintenance_status(&paths, &connection, selected)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(receipt)
}

fn drain_protocol(connection: &Connection) -> Result<u64> {
    let selected = protocol(connection)?;
    if !matches!(selected, 4 | PROTOCOL) {
        return Err(AppError::new(
            "broker-protocol-unsupported",
            format!("durable draining does not support protocol {selected}"),
        ));
    }
    Ok(selected)
}

fn maintenance_status(paths: &Paths, connection: &Connection, selected: u64) -> Result<Value> {
    let mut record = maintenance_record(connection)?
        .ok_or_else(|| AppError::new("broker-not-draining", "coordinator is not draining"))?;
    let live: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM runs WHERE status IN ('queued', 'running')",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    let broker_pid = maintenance_owner_pid(&paths.state_dir)?;
    if record.state == "draining" && live == 0 && broker_pid.is_none() {
        set_metadata(connection, "maintenance_state", "drained")?;
        record.state = "drained".to_owned();
    }
    Ok(maintenance_value(&record, selected, live, broker_pid))
}

pub fn resume(state_dir: &Path, drain_id: &str) -> Result<Value> {
    if crate::recovery::valid_id(drain_id) {
        return Err(AppError::new(
            "host-recovery-required",
            "complete verified host recovery instead of resume",
        ));
    }
    if !drain_id_valid(drain_id) {
        return Err(AppError::new(
            "broker-drain-id-invalid",
            "maintenance drain ID is invalid",
        ));
    }
    let mut owner = match OwnerLock::acquire(state_dir) {
        Ok(owner) => Some(owner),
        Err(error) if error.code == "broker-already-owned" => None,
        Err(error) => return Err(error),
    };
    if owner.is_none() && live_owner_metadata(state_dir)?.is_none() {
        owner = match OwnerLock::acquire_with_retry(state_dir, OWNER_LOCK_RETRY, None) {
            Ok(owner) => Some(owner),
            Err(error) if error.code == "broker-already-owned" => None,
            Err(error) => return Err(error),
        };
    }
    let paths = Paths::new(state_dir).configured()?;
    let connection = connect(&paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let record = maintenance_record(&connection)?
        .ok_or_else(|| AppError::new("broker-not-draining", "coordinator is not draining"))?;
    if record.state == "recovering" {
        return Err(AppError::new(
            "host-recovery-required",
            "complete verified host recovery instead of resume",
        ));
    }
    if record.drain_id != drain_id {
        return Err(AppError::new(
            "broker-drain-id-mismatch",
            "maintenance drain ID does not match",
        ));
    }
    if record.state != "draining" {
        if owner.is_none() {
            return Err(AppError::new(
                "broker-resume-owner-live",
                "cannot resume while a broker or maintenance operation owns the queue",
            ));
        }
        let live: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM runs WHERE status IN ('queued', 'running')",
                [],
                |row| row.get(0),
            )
            .map_err(map_database_error)?;
        if live != 0 {
            return Err(AppError::new(
                "broker-drain-live-work",
                format!("cannot resume while {live} queued or running row(s) remain"),
            ));
        }
    }
    remove_maintenance_guards(&connection)?;
    connection
        .execute(
            "DELETE FROM coordinator_meta WHERE key IN (
                'maintenance_state', 'maintenance_id',
                'maintenance_reason', 'maintenance_started_at'
             )",
            [],
        )
        .map_err(map_database_error)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    drop(owner);
    Ok(json!({"state": "open", "drain_id": drain_id, "resumed": true}))
}

fn table_names(connection: &Connection) -> Result<BTreeSet<String>> {
    let mut statement = connection
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table'
             AND name IN ('runs', 'coordinator_meta', 'child_cpu_leases')",
        )
        .map_err(map_database_error)?;
    let rows = statement
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(map_database_error)?;
    rows.collect::<std::result::Result<BTreeSet<_>, _>>()
        .map_err(map_database_error)
}

fn validate_schema(connection: &Connection) -> Result<()> {
    if table_names(connection)?
        != BTreeSet::from([
            "child_cpu_leases".to_owned(),
            "coordinator_meta".to_owned(),
            "runs".to_owned(),
        ])
    {
        return Err(AppError::new(
            "broker-schema-invalid",
            "coordinator database is partial or missing required tables",
        ));
    }
    let mut statement = connection
        .prepare("PRAGMA table_info(runs)")
        .map_err(map_database_error)?;
    let columns = statement
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(map_database_error)?
        .collect::<std::result::Result<BTreeSet<_>, _>>()
        .map_err(map_database_error)?;
    let required: BTreeSet<String> = REQUIRED_RUN_COLUMNS
        .iter()
        .map(|&name| name.to_owned())
        .collect();
    let missing: Vec<_> = required.difference(&columns).cloned().collect();
    if !missing.is_empty() {
        return Err(AppError::new(
            "broker-schema-invalid",
            format!(
                "coordinator database is missing columns: {}",
                missing.join(", ")
            ),
        ));
    }
    Ok(())
}

fn validate_existing_protocol5(connection: &Connection) -> Result<()> {
    let selected_protocol = protocol(connection)?;
    if selected_protocol != PROTOCOL {
        return Err(AppError::new(
            "broker-protocol-unsupported",
            format!("native broker requires protocol {PROTOCOL}; state uses {selected_protocol}"),
        ));
    }
    validate_schema(connection)?;
    if metadata(connection, "owner_implementation")?.as_deref() != Some("rust-native")
        || metadata(connection, "schema_fingerprint")?.as_deref() != Some(SCHEMA_FINGERPRINT)
    {
        return Err(AppError::new(
            "broker-schema-invalid",
            "protocol-5 owner metadata or schema fingerprint is invalid",
        ));
    }
    // Validate all client-authored rows before journal or activity metadata can change.
    load_runs(connection)?;
    Ok(())
}

pub fn initialize_native(paths: &Paths, capacities: &BTreeMap<String, u64>) -> Result<Connection> {
    paths.prepare()?;
    let mut connection = connect(paths)?;
    let prevalidated = {
        let snapshot = connection
            .unchecked_transaction()
            .map_err(map_database_error)?;
        let tables = table_names(&snapshot)?;
        if !tables.is_empty() {
            validate_existing_protocol5(&snapshot)?;
            true
        } else {
            false
        }
    };
    let transaction = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(map_database_error)?;
    let current_tables = table_names(&transaction)?;
    if current_tables.is_empty() {
        transaction
            .execute_batch(RUNS_SCHEMA)
            .map_err(map_database_error)?;
        transaction
            .execute_batch(LEASE_SCHEMA)
            .map_err(map_database_error)?;
        set_metadata(&transaction, "protocol", &PROTOCOL.to_string())?;
        set_metadata(&transaction, "owner_implementation", "rust-native")?;
        set_metadata(&transaction, "schema_fingerprint", SCHEMA_FINGERPRINT)?;
        set_metadata(&transaction, "native_gate_floor", "1")?;
    } else if !prevalidated {
        validate_existing_protocol5(&transaction)?;
    }
    batch_wait::ensure_schema(&transaction, &paths.gate_path)?;
    transaction.commit().map_err(map_database_error)?;
    crate::overflow::ensure_schema(&connection)?;
    crate::preempt::ensure_schema(&connection)?;
    crate::claims::ensure_schema(&connection)?;
    ensure_land_batch_schema(&connection)?;
    crate::overflow::record_missing_placement_scopes(&connection)?;
    ensure_snapshot_indexes(&connection)?;
    crate::allocation_history::ensure_schema(&connection)?;
    ensure_promotion_schema(&connection)?;
    crate::runtime_limit::ensure_schema(&connection)?;
    crate::runtime_limit::adopt_unlimited(
        &connection,
        crate::runtime_limit::configured_defaults(paths)?,
    )?;
    connection
        .pragma_update(None, "journal_mode", "WAL")
        .map_err(map_database_error)?;
    let selected: String = connection
        .pragma_query_value(None, "journal_mode", |row| row.get(0))
        .map_err(map_database_error)?;
    if !selected.eq_ignore_ascii_case("wal") {
        return Err(AppError::new(
            "broker-wal-unavailable",
            "coordinator database refused WAL journal mode",
        ));
    }
    set_metadata(
        &connection,
        "capacities_json",
        &serde_json::to_string(capacities).map_err(|error| {
            AppError::new(
                "broker-config-invalid",
                format!("invalid capacities: {error}"),
            )
        })?,
    )?;
    if maintenance_record(&connection)?.is_none() {
        set_metadata(&connection, "last_activity", &now(&connection)?)?;
    }
    fs::set_permissions(&paths.database, fs::Permissions::from_mode(0o600)).map_err(|error| {
        AppError::new(
            "broker-state-invalid",
            format!("cannot protect coordinator database: {error}"),
        )
    })?;
    Ok(connection)
}

/// History readers validate the spool without creating files or running migrations.
pub fn open_protocol5_readonly(paths: &Paths) -> Result<Connection> {
    if !paths.database.is_file() {
        return Err(AppError::new(
            "broker-state-missing",
            "coordinator database does not exist",
        ));
    }
    let connection = Connection::open_with_flags(&paths.database, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(map_database_error)?;
    connection
        .busy_timeout(paths.database_timeout)
        .map_err(map_database_error)?;
    if protocol(&connection)? != PROTOCOL {
        return Err(AppError::new(
            "broker-protocol-unsupported",
            "history requires a protocol-5 spool",
        ));
    }
    validate_schema(&connection)?;
    Ok(connection)
}

pub fn open_protocol5(paths: &Paths) -> Result<Connection> {
    if !paths.database.is_file() {
        return Err(AppError::new(
            "broker-state-missing",
            "coordinator database does not exist",
        ));
    }
    let connection = connect(paths)?;
    {
        let snapshot = connection
            .unchecked_transaction()
            .map_err(map_database_error)?;
        let selected = protocol(&snapshot)?;
        if selected != PROTOCOL {
            return Err(AppError::new(
                "broker-protocol-unsupported",
                format!("native client requires protocol {PROTOCOL}; state uses {selected}"),
            ));
        }
        validate_schema(&snapshot)?;
        if batch_wait::has_diagnostics(&snapshot)? {
            batch_wait::validate_schema(&snapshot)?;
        }
    }
    ensure_land_batch_schema(&connection)?;
    crate::preempt::ensure_schema(&connection)?;
    crate::claims::ensure_schema(&connection)?;
    crate::overflow::ensure_stage_columns(&connection)?;
    ensure_promotion_schema(&connection)?;
    crate::runtime_limit::ensure_schema(&connection)?;
    maintenance_record(&connection)?;
    Ok(connection)
}

fn parse_capacities(value: &str) -> Result<BTreeMap<String, u64>> {
    let capacities: BTreeMap<String, u64> = serde_json::from_str(value).map_err(|_| {
        AppError::new(
            "broker-owner-metadata-invalid",
            "live owner capacities are not valid JSON",
        )
    })?;
    if capacities.is_empty()
        || capacities
            .iter()
            .any(|(name, units)| !identifier_valid(name) || *units == 0 || *units > i64::MAX as u64)
    {
        return Err(AppError::new(
            "broker-owner-metadata-invalid",
            "live owner capacities are empty or non-positive",
        ));
    }
    Ok(capacities)
}

pub fn owner_info(paths: &Paths) -> Result<OwnerInfo> {
    owner_info_with_phase(paths, false)
}

fn owner_info_with_phase(paths: &Paths, include_starting: bool) -> Result<OwnerInfo> {
    let fields = live_owner_metadata(&paths.state_dir)?.ok_or_else(|| {
        AppError::new(
            "broker-not-running",
            "no native broker owns this state directory",
        )
    })?;
    let pid = fields
        .get("pid")
        .and_then(|value| value.parse::<u32>().ok())
        .filter(|pid| *pid > 0)
        .ok_or_else(|| {
            AppError::new("broker-owner-metadata-invalid", "live owner PID is invalid")
        })?;
    let phase = fields.get("phase").map(String::as_str).ok_or_else(|| {
        AppError::new(
            "broker-owner-metadata-invalid",
            "live owner phase is missing",
        )
    })?;
    if !matches!(phase, "starting" | "serving") {
        return Err(AppError::new(
            "broker-owner-metadata-invalid",
            "live owner phase is invalid",
        ));
    }
    let protocol = fields.get("protocol").ok_or_else(|| {
        AppError::new(
            "broker-owner-metadata-invalid",
            "live owner protocol is missing",
        )
    })?;
    let implementation = fields.get("implementation").ok_or_else(|| {
        AppError::new(
            "broker-owner-metadata-invalid",
            "live owner implementation is missing",
        )
    })?;
    if *protocol != "5" || *implementation != "rust-native" {
        return Err(AppError::new(
            "broker-protocol-mismatch",
            "live owner is not the protocol-5 native broker",
        ));
    }
    let capacities = parse_capacities(fields.get("capacities").ok_or_else(|| {
        AppError::new(
            "broker-owner-metadata-invalid",
            "live owner capacities are missing",
        )
    })?)?;
    let resource_bindings =
        parse_bindings_json(fields.get("resource_bindings").ok_or_else(|| {
            AppError::new(
                "broker-owner-metadata-invalid",
                "live owner resource bindings are missing",
            )
        })?)?;
    let resource_capabilities =
        parse_capabilities_json(fields.get("resource_capabilities").ok_or_else(|| {
            AppError::new(
                "broker-owner-metadata-invalid",
                "live owner resource capabilities are missing",
            )
        })?)?;
    let local_runtime = match fields.get("local_runtime") {
        Some(value) => crate::overflow::parse_local_runtime_json(value, &capacities)?,
        None => crate::overflow::Runtime::local(capacities.clone(), BTreeSet::new()),
    };
    let local_image = fields.get("local_image").is_some_and(|value| *value == "1");
    let local_image_capabilities = fields
        .get("local_image_capabilities")
        .map(|value| crate::overflow::parse_local_image_capabilities_json(value))
        .transpose()?
        .unwrap_or_default();
    let local_image_enter = fields
        .get("local_image_enter")
        .map(|value| *value == "1")
        .unwrap_or_else(|| {
            local_runtime
                .capabilities
                .contains(crate::overflow::USERNS_CAPABILITY)
        });
    // An owner without overflow pools, or one that predates them, publishes none.
    let overflow_pools = fields
        .get("overflow_pools")
        .map(|value| crate::overflow::parse_pools_json(value))
        .transpose()?
        .unwrap_or_default();
    let queue_promotion = fields
        .get("queue_promotion")
        .is_some_and(|value| *value == "1");
    let host_preflight = fields
        .get("host_preflight")
        .is_some_and(|value| *value == "1");
    let identity = |key: &str| -> Result<String> {
        fields
            .get(key)
            .map(|value| (*value).to_owned())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                AppError::new(
                    "broker-owner-metadata-invalid",
                    format!("live owner {key} is missing"),
                )
            })
    };
    let owner = OwnerInfo {
        pid,
        implementation: identity("implementation")?,
        version: identity("version")?,
        build: identity("build")?,
        phase: phase.to_owned(),
        capacities,
        resource_bindings,
        resource_capabilities,
        local_runtime,
        local_image,
        local_image_enter,
        local_image_capabilities,
        overflow_pools,
        queue_promotion,
        host_preflight,
    };
    if owner.phase == "starting" && !include_starting {
        return Err(AppError::new(
            "broker-starting",
            format!(
                "native broker {} ({}) is starting; phase=starting; retry shortly",
                owner.version, owner.build
            ),
        ));
    }
    Ok(owner)
}

/// Answer what a client needs to know about a spool without letting it read the spool.
///
/// Unlike `snapshot`, this succeeds when nothing owns the state directory, because "no owner"
/// is one of the answers a client asks for. The generation is reported by refusing a spool
/// this broker does not own, with the same codes every other command uses.
pub fn inspect(paths: &Paths, include_starting: bool) -> Result<Value> {
    // Inspect the owner first: startup may be migrating a large spool, or may not
    // even have created it yet. Its identity and phase do not require opening SQLite.
    let owner = match owner_info_with_phase(paths, include_starting) {
        Ok(owner) => Some(owner),
        Err(error) if error.code == "broker-not-running" => None,
        Err(error) => return Err(error),
    };
    let owner_value = owner.as_ref().map(|owner| {
        json!({
            "pid": owner.pid,
            "protocol": PROTOCOL,
            "implementation": owner.implementation,
            "version": owner.version,
            "build": owner.build,
            "phase": owner.phase,
            "capacities": owner.capacities,
            "resource_bindings": crate::resources::bindings_value(&owner.resource_bindings),
            "resource_capabilities": owner.resource_capabilities,
            "local_runtime": {
                "privileged": owner.local_runtime.privileged,
                "capabilities": owner.local_runtime.capabilities,
            },
            "local_image": owner.local_image,
            "local_image_enter": owner.local_image_enter,
            "local_image_capabilities": owner.local_image_capabilities,
            "host_preflight": owner.host_preflight,
            "overflow_pools": owner.overflow_pools.iter().map(Pool::to_value).collect::<Vec<_>>(),
        })
    });
    if owner
        .as_ref()
        .is_some_and(|owner| owner.phase == "starting")
    {
        return Ok(
            json!({"protocol": PROTOCOL, "owner": owner_value, "maintenance": null, "live": null}),
        );
    }
    let connection = open_protocol5(paths)?;
    let maintenance = maintenance_record(&connection)?;
    let live: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM runs WHERE status IN ('queued', 'running')",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(json!({
        "protocol": PROTOCOL,
        "owner": owner_value,
        "maintenance": maintenance.as_ref().map(|record| maintenance_value(
            record,
            PROTOCOL,
            live,
            owner.as_ref().map(|owner| owner.pid),
        )),
        "live": live,
    }))
}

fn parse_json<T: serde::de::DeserializeOwned>(
    value: String,
    run_id: &str,
    subject: &str,
) -> Result<T> {
    serde_json::from_str(&value).map_err(|_| {
        AppError::new(
            "broker-row-invalid",
            format!("run {run_id} has invalid stored {subject}"),
        )
    })
}

fn run_from_row(row: &Row<'_>) -> Result<RunRecord> {
    let run_id: String = row.get("run_id").map_err(map_database_error)?;
    let resources: BTreeMap<String, u64> = parse_json(
        row.get("resources_json").map_err(map_database_error)?,
        &run_id,
        "resources",
    )?;
    if resources.is_empty()
        || resources
            .iter()
            .any(|(name, units)| !identifier_valid(name) || *units == 0 || *units > i64::MAX as u64)
    {
        return Err(AppError::new(
            "broker-row-invalid",
            format!("run {run_id} has empty or non-positive resources"),
        ));
    }
    let command: Vec<String> = parse_json(
        row.get("command_json").map_err(map_database_error)?,
        &run_id,
        "command",
    )?;
    if command.is_empty()
        || command[0].is_empty()
        || command.iter().any(|argument| argument.contains('\0'))
    {
        return Err(AppError::new(
            "broker-row-invalid",
            format!("run {run_id} has an empty or invalid command"),
        ));
    }
    let environment: BTreeMap<String, String> = parse_json(
        row.get("environment_json").map_err(map_database_error)?,
        &run_id,
        "environment",
    )?;
    if environment.iter().any(|(name, value)| {
        name.is_empty()
            || name.contains('=')
            || name.contains('\0')
            || value.contains('\0')
            || name == "AGCOORD_RUN_ID"
    }) {
        return Err(AppError::new(
            "broker-row-invalid",
            format!("run {run_id} has an invalid stored environment"),
        ));
    }
    let publication_request = row
        .get::<_, Option<String>>("publication_request")
        .map_err(map_database_error)?
        .map(|value| parse_json(value, &run_id, "publication request"))
        .transpose()?;
    let worker_pid = row
        .get::<_, Option<i64>>("worker_pid")
        .map_err(map_database_error)?
        .map(|pid| {
            u32::try_from(pid).map_err(|_| {
                AppError::new(
                    "broker-row-invalid",
                    format!("run {run_id} has an invalid worker PID"),
                )
            })
        })
        .transpose()?;
    let resource_receipt: Value = parse_json(
        row.get("resource_receipt_json")
            .map_err(map_database_error)?,
        &run_id,
        "resource receipt",
    )?;
    if !receipt_valid(&resource_receipt, &resources) {
        return Err(AppError::new(
            "broker-row-invalid",
            format!("run {run_id} has invalid stored resource receipt"),
        ));
    }
    let resource_contract: Value = parse_json(
        row.get("resource_contract_json")
            .map_err(map_database_error)?,
        &run_id,
        "resource contract",
    )?;
    let contract_bindings = parse_bindings(Some(&resource_contract)).map_err(|_| {
        AppError::new(
            "broker-row-invalid",
            format!("run {run_id} has invalid stored resource contract"),
        )
    })?;
    if contract_bindings.keys().collect::<BTreeSet<_>>()
        != resources.keys().collect::<BTreeSet<_>>()
    {
        return Err(AppError::new(
            "broker-row-invalid",
            format!("run {run_id} resource contract does not match its request"),
        ));
    }
    let resource_state = {
        let value: Value = parse_json(
            row.get("resource_state_json").map_err(map_database_error)?,
            &run_id,
            "resource state",
        )?;
        parse_backend_state(&value).ok_or_else(|| {
            AppError::new(
                "broker-row-invalid",
                format!("run {run_id} has invalid stored resource state"),
            )
        })?
    };
    if resource_state.iter().any(|(backend, state)| {
        state.resources.iter().any(|name| {
            contract_bindings
                .get(name)
                .and_then(|binding| binding.backend.as_deref())
                != Some(backend)
        })
    }) {
        return Err(AppError::new(
            "broker-row-invalid",
            format!("run {run_id} resource state does not match its contract"),
        ));
    }
    let receipt_resources_match = |section: &str| {
        resource_receipt
            .get(section)
            .and_then(Value::as_object)
            .is_some_and(|values| {
                values
                    .keys()
                    .all(|name| contract_bindings.get(name).is_some_and(Binding::enforced))
            })
    };
    let receipt_events_match = resource_receipt
        .get("events")
        .and_then(Value::as_array)
        .is_some_and(|events| {
            events.iter().all(|event| {
                event
                    .get("resource")
                    .and_then(Value::as_str)
                    .and_then(|name| contract_bindings.get(name))
                    .and_then(|binding| binding.backend.as_deref())
                    == event.get("backend").and_then(Value::as_str)
            })
        });
    if !receipt_resources_match("applied")
        || !receipt_resources_match("peak")
        || !receipt_events_match
    {
        return Err(AppError::new(
            "broker-row-invalid",
            format!("run {run_id} resource receipt does not match its contract"),
        ));
    }
    Ok(RunRecord {
        sequence: row.get("sequence").map_err(map_database_error)?,
        run_id: run_id.clone(),
        status: row.get("status").map_err(map_database_error)?,
        kind: row.get("kind").map_err(map_database_error)?,
        phase: row.get("phase").map_err(map_database_error)?,
        label: row.get("label").map_err(map_database_error)?,
        agent: row.get("agent").map_err(map_database_error)?,
        repository_id: row.get("repository_id").map_err(map_database_error)?,
        repository: row.get("repository").map_err(map_database_error)?,
        worktree_id: row.get("worktree_id").map_err(map_database_error)?,
        checkout: PathBuf::from(
            row.get::<_, String>("checkout")
                .map_err(map_database_error)?,
        ),
        branch: row.get("branch").map_err(map_database_error)?,
        head_sha: row.get("head_sha").map_err(map_database_error)?,
        barrier: row.get::<_, i64>("barrier").map_err(map_database_error)? != 0,
        resources,
        resource_contract,
        resource_receipt,
        resource_state,
        gate_run_id: row.get("gate_run_id").map_err(map_database_error)?,
        publication_adapter: row.get("publication_adapter").map_err(map_database_error)?,
        publication_request,
        failure_reason: row.get("failure_reason").map_err(map_database_error)?,
        gate_exit_status: row.get("gate_exit_status").map_err(map_database_error)?,
        reported_exit_status: row
            .get("reported_exit_status")
            .map_err(map_database_error)?,
        caller_pid: row.get("caller_pid").map_err(map_database_error)?,
        command,
        environment,
        created_at: row.get("created_at").map_err(map_database_error)?,
        started_at: row.get("started_at").map_err(map_database_error)?,
        finished_at: row.get("finished_at").map_err(map_database_error)?,
        exit_status: row.get("exit_status").map_err(map_database_error)?,
        worker_pid,
        worker_start_token: row.get("worker_start_token").map_err(map_database_error)?,
        cancel_requested: row
            .get::<_, i64>("cancel_requested")
            .map_err(map_database_error)?
            != 0,
        // Protocol-5 spools from older brokers add this column on the first reasoned cancel.
        cancellation_reason: match row.get("cancellation_reason") {
            Err(rusqlite::Error::InvalidColumnName(_)) => None,
            result => result.map_err(map_database_error)?,
        },
        // A spool is read once, to validate it, before its upgrade adds these columns.
        promoted_at: match row.get("promoted_at") {
            Err(rusqlite::Error::InvalidColumnName(_)) => None,
            result => result.map_err(map_database_error)?,
        },
        promoted_seq: match row.get("promoted_seq") {
            Err(rusqlite::Error::InvalidColumnName(_)) => None,
            result => result.map_err(map_database_error)?,
        },
        max_runtime: match row.get::<_, Option<i64>>(crate::runtime_limit::COLUMN) {
            Err(rusqlite::Error::InvalidColumnName(_)) => None,
            result => result
                .map_err(map_database_error)?
                .and_then(|seconds| u64::try_from(seconds).ok()),
        },
    })
}

pub fn load_runs(connection: &Connection) -> Result<Vec<RunRecord>> {
    let mut statement = connection
        .prepare("SELECT * FROM runs ORDER BY sequence")
        .map_err(map_database_error)?;
    let mut rows = statement.query([]).map_err(map_database_error)?;
    let mut selected = Vec::new();
    while let Some(row) = rows.next().map_err(map_database_error)? {
        selected.push(run_from_row(row)?);
    }
    crate::claims::validate_runs(connection, &selected)?;
    Ok(selected)
}

pub struct LiveSchedulerState {
    pub active: Vec<RunRecord>,
    pub queued: Vec<RunRecord>,
    pub placed: BTreeMap<String, String>,
    pub batch_followers: BTreeMap<String, String>,
    pub batch_owners: BTreeMap<String, String>,
    pub local_images: LocalImageState,
    pub preemption: crate::preempt::Live,
    /// What the preemption that is still stopping its victims holds back.
    pub hold: Option<crate::preempt::Hold>,
    /// The overflow capacity the previous pass reserved for a row that is still queued.
    pub reservation: Option<crate::reservation::Reservation>,
    /// Whether a guarded recovery limits which queued rows may start.
    pub recovery: bool,
}

/// Live local-image preparation state for one scheduler or snapshot instant.
#[derive(Clone, Debug, Default)]
pub struct LocalImageState {
    pub records: BTreeMap<String, crate::local_image::RunLocalImage>,
    /// Active land-batch leader run IDs (`land_batch_members WHERE active = 1`).
    pub batch_leaders: BTreeSet<String>,
    /// Active land-batch gating slice members keyed by `leader_run_id`.
    pub batch_slices: BTreeMap<String, Vec<String>>,
    /// Capabilities available locally inside `--local-image` jobs (never raw `userns`;
    /// includes `bwrap` only when host opt-in and startup probe pass).
    pub capabilities: BTreeSet<String>,
}

impl LocalImageState {
    pub fn with_capabilities(mut self, capabilities: BTreeSet<String>) -> Self {
        self.capabilities = capabilities;
        self
    }

    pub fn load<'a>(
        connection: &Connection,
        run_ids: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self> {
        let (batch_leaders, batch_slices) = load_active_batch_slices(connection)?;
        let mut all_ids: BTreeSet<String> = run_ids.into_iter().map(str::to_owned).collect();
        for members in batch_slices.values() {
            for member in members {
                all_ids.insert(member.clone());
            }
        }
        let records =
            crate::local_image::load_many(connection, all_ids.iter().map(String::as_str))?;
        Ok(Self {
            records,
            batch_leaders,
            batch_slices,
            capabilities: BTreeSet::new(),
        })
    }

    pub fn is_local_image(&self, run_id: &str) -> bool {
        self.records.contains_key(run_id)
    }

    /// True while `candidate` is actively preparing a local image on this machine.
    ///
    /// For `check` and `full` runs, preparation runs from admission until the executor
    /// reports `prepared`, `enter`, or `unavailable`.  For a single `land`, the worker runs
    /// native preflight/publication and only prepares an image during `phase == "gating"`
    /// when not reusing a full receipt.  For a batched `land`, preparation is active iff its
    /// current gating slice in `land_batch_slices` has any member whose stage is still unset
    /// (covering both leader-dropped batches and follower-only bisection slices).
    pub fn is_actively_preparing(
        &self,
        candidate: &RunRecord,
        placed: &BTreeMap<String, String>,
        batch_followers: &BTreeMap<String, String>,
    ) -> bool {
        if placed.contains_key(&candidate.run_id) || batch_followers.contains_key(&candidate.run_id)
        {
            return false;
        }
        if candidate.kind != "land" {
            return self
                .records
                .get(&candidate.run_id)
                .is_some_and(crate::local_image::RunLocalImage::is_preparing);
        }
        if self.batch_leaders.contains(&candidate.run_id) {
            return self
                .batch_slices
                .get(&candidate.run_id)
                .is_some_and(|members| {
                    members.iter().any(|member_id| {
                        self.records
                            .get(member_id)
                            .is_some_and(crate::local_image::RunLocalImage::is_preparing)
                    })
                });
        }
        candidate.phase == "gating"
            && candidate.gate_run_id.is_none()
            && self
                .records
                .get(&candidate.run_id)
                .is_some_and(crate::local_image::RunLocalImage::is_preparing)
    }
}

type ActiveBatchSlices = (BTreeSet<String>, BTreeMap<String, Vec<String>>);

fn load_active_batch_slices(connection: &Connection) -> Result<ActiveBatchSlices> {
    if !land_batch_schema_present(connection)? {
        return Ok((BTreeSet::new(), BTreeMap::new()));
    }
    let mut leaders = BTreeSet::new();
    let mut leader_stmt = connection
        .prepare("SELECT DISTINCT leader_run_id FROM land_batch_members WHERE active = 1")
        .map_err(map_database_error)?;
    let mut leader_rows = leader_stmt.query([]).map_err(map_database_error)?;
    while let Some(row) = leader_rows.next().map_err(map_database_error)? {
        leaders.insert(row.get::<_, String>(0).map_err(map_database_error)?);
    }

    let mut slices = BTreeMap::new();
    let mut slice_stmt = connection
        .prepare("SELECT leader_run_id, slice_member_ids_json FROM land_batch_slices")
        .map_err(map_database_error)?;
    let mut slice_rows = slice_stmt.query([]).map_err(map_database_error)?;
    while let Some(row) = slice_rows.next().map_err(map_database_error)? {
        let leader_id: String = row.get(0).map_err(map_database_error)?;
        let raw: String = row.get(1).map_err(map_database_error)?;
        if let Ok(members) = serde_json::from_str::<Vec<String>>(&raw)
            && !members.is_empty()
        {
            slices.insert(leader_id, members);
        }
    }
    Ok((leaders, slices))
}

/// The running rows and what each one holds, without the queue behind them.
pub struct RunningState {
    pub active: Vec<RunRecord>,
    pub placed: BTreeMap<String, String>,
    pub batch_followers: BTreeMap<String, String>,
    pub batch_owners: BTreeMap<String, String>,
}

/// Load running rows, their pool placements, and active land-batch membership from one
/// snapshot.  Observing running work reads none of the queue, so it costs the same however
/// many rows wait.
pub fn load_running_state(connection: &Connection) -> Result<RunningState> {
    ensure_land_batch_schema(connection)?;
    connection
        .execute_batch("BEGIN DEFERRED")
        .map_err(map_database_error)?;
    let loaded = (|| {
        Ok(RunningState {
            active: load_runs_with_status(connection, "running")?,
            placed: crate::overflow::live_placements(connection)?,
            batch_followers: active_batch_followers(connection)?,
            batch_owners: active_batch_owners(connection)?,
        })
    })();
    match loaded {
        Ok(state) => {
            connection
                .execute_batch("COMMIT")
                .map_err(map_database_error)?;
            Ok(state)
        }
        Err(error) => {
            let _ = connection.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

pub(crate) fn load_runs_with_status(
    connection: &Connection,
    status: &str,
) -> Result<Vec<RunRecord>> {
    let mut statement = connection
        .prepare("SELECT * FROM runs WHERE status = ?1 ORDER BY sequence")
        .map_err(map_database_error)?;
    let mut rows = statement
        .query(params![status])
        .map_err(map_database_error)?;
    let mut selected = Vec::new();
    while let Some(row) = rows.next().map_err(map_database_error)? {
        selected.push(run_from_row(row)?);
    }
    crate::claims::validate_runs(connection, &selected)?;
    Ok(selected)
}

/// Load live runs, pool placements, active land-batch membership, and preemption state from
/// one snapshot.
pub fn load_live_scheduler_state(connection: &Connection) -> Result<LiveSchedulerState> {
    ensure_land_batch_schema(connection)?;
    crate::preempt::ensure_schema(connection)?;
    connection
        .execute_batch("BEGIN DEFERRED")
        .map_err(map_database_error)?;
    let loaded = (|| {
        let runs = load_live_runs(connection)?;
        let active: Vec<_> = runs
            .iter()
            .filter(|run| run.status == "running")
            .cloned()
            .collect();
        let mut queued: Vec<_> = runs
            .iter()
            .filter(|run| run.status == "queued")
            .cloned()
            .collect();
        let recovery = crate::recovery::filter_queued(connection, &mut queued)?;
        let placed = crate::overflow::live_placements(connection)?;
        let batch_followers = active_batch_followers(connection)?;
        let batch_owners = active_batch_owners(connection)?;
        let local_images = LocalImageState::load(
            connection,
            active.iter().chain(&queued).map(|run| run.run_id.as_str()),
        )?;
        let preemption = crate::preempt::live(connection)?;
        let hold = preemption.hold(&queued);
        let reservation = crate::reservation::load(connection, &queued)?;
        Ok(LiveSchedulerState {
            active,
            queued,
            placed,
            batch_followers,
            batch_owners,
            local_images,
            preemption,
            hold,
            reservation,
            recovery,
        })
    })();
    match loaded {
        Ok(state) => {
            connection
                .execute_batch("COMMIT")
                .map_err(map_database_error)?;
            Ok(state)
        }
        Err(error) => {
            let _ = connection.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

/// Load running rows in submission order, then queued rows in queue order.
///
/// Scheduling, observation, and a queued row's position depend only on live work, so these
/// paths read it through the status index instead of decoding terminal history.
pub fn load_live_runs(connection: &Connection) -> Result<Vec<RunRecord>> {
    let mut statement = connection
        .prepare("SELECT * FROM runs WHERE status IN ('queued', 'running') ORDER BY sequence")
        .map_err(map_database_error)?;
    let mut rows = statement.query([]).map_err(map_database_error)?;
    let mut selected = Vec::new();
    while let Some(row) = rows.next().map_err(map_database_error)? {
        selected.push(run_from_row(row)?);
    }
    // A promotion orders only what still waits; running rows keep submission order.
    selected.sort_by_key(|run| match run.status.as_str() {
        "queued" => (true, run.queue_order()),
        _ => (false, (0, run.sequence)),
    });
    crate::claims::validate_runs(connection, &selected)?;
    Ok(selected)
}

pub fn load_run(connection: &Connection, run_id: &str) -> Result<RunRecord> {
    let mut statement = connection
        .prepare("SELECT * FROM runs WHERE run_id = ?1")
        .map_err(map_database_error)?;
    let mut rows = statement
        .query(params![run_id])
        .map_err(map_database_error)?;
    let row = rows.next().map_err(map_database_error)?.ok_or_else(|| {
        AppError::new(
            "broker-run-unknown",
            format!("unknown coordinator run {run_id}"),
        )
    })?;
    let run = run_from_row(row)?;
    crate::claims::validate_runs(connection, std::slice::from_ref(&run))?;
    Ok(run)
}

pub fn allocations(active: &[RunRecord]) -> BTreeMap<String, u64> {
    let mut selected = BTreeMap::new();
    for run in active {
        for (name, units) in &run.resources {
            let allocated = selected.entry(name.clone()).or_insert(0_u64);
            *allocated = allocated.saturating_add(*units);
        }
    }
    selected
}

/// The summed claims of the running rows that hold this machine's own capacity.
pub fn local_allocations(
    active: &[RunRecord],
    placed: &BTreeMap<String, String>,
    batch_followers: &BTreeMap<String, String>,
) -> BTreeMap<String, u64> {
    let local: Vec<_> = active
        .iter()
        .filter(|run| {
            !placed.contains_key(&run.run_id) && !batch_followers.contains_key(&run.run_id)
        })
        .cloned()
        .collect();
    allocations(&local)
}

/// The placement constraints of a queued row that may leave this machine now: its submitter
/// allowed overflow and nothing but this machine's capacity, runtime, capabilities, local
/// image preparation, or an in-flight preemption keeps it here.  `None` for any other row.
pub(crate) fn overflow_constraints(
    run: &RunRecord,
    local_reasons: &[String],
) -> Option<(Option<BTreeSet<String>>, BTreeSet<String>)> {
    if !overflow_candidate(&run.kind, &run.environment)
        || local_reasons.is_empty()
        || local_reasons.iter().any(|reason| {
            !reason.starts_with("resource:")
                && !reason.starts_with("preemption:")
                && !reason.starts_with("runtime:")
                && !reason.starts_with("capability:")
                && !reason.starts_with("local-image-prepare:")
        })
    {
        return None;
    }
    crate::overflow::parse_placement_constraints(&run.environment).ok()
}

/// `backoff:<pool>`, `budget:<pool>`, and `reservation:<pool>:<run>` for each pool that has
/// room for this row now but keeps it out due to an active capacity backoff, its remaining
/// daily budget, or what it reserves for a row ahead, given the row's local blockers.
#[allow(clippy::too_many_arguments)]
pub fn overflow_blockers(
    connection: &Connection,
    run: &RunRecord,
    local_reasons: &[String],
    pools: &[Pool],
    active: &[RunRecord],
    placed: &BTreeMap<String, String>,
    excluded: &BTreeSet<String>,
    now: &str,
    reservation: Option<&crate::reservation::Reservation>,
) -> Result<Vec<String>> {
    let Some((allowed_runtimes, required_capabilities)) = overflow_constraints(run, local_reasons)
    else {
        return Ok(Vec::new());
    };
    let waited = crate::overflow::waited(connection, &run.created_at)?;
    let mut reasons = Vec::new();
    for pool in pools {
        let resources = crate::overflow_memory::for_pool(connection, run, pool)?;
        let reservation = reservation.filter(|reservation| reservation.restricts(run, pool));
        match crate::overflow::pool_offer(
            connection,
            pool,
            &resources,
            allowed_runtimes.as_ref(),
            &required_capabilities,
            excluded,
            waited,
            active,
            placed,
            now,
            reservation,
        )? {
            crate::overflow::PoolOffer::Excluded => {
                reasons.push(format!("excluded-pool:{}", pool.name))
            }
            crate::overflow::PoolOffer::BackingOff => {
                reasons.push(format!("backoff:{}", pool.name))
            }
            crate::overflow::PoolOffer::BudgetShort => {
                reasons.push(format!("budget:{}", pool.name))
            }
            crate::overflow::PoolOffer::Reserved => {
                if let Some(reservation) = reservation {
                    reasons.push(format!("reservation:{}:{}", pool.name, reservation.run_id));
                }
            }
            crate::overflow::PoolOffer::Unavailable | crate::overflow::PoolOffer::Places => {}
        }
    }
    Ok(reasons)
}

/// What a queued row reports about its wait.
struct Waiting {
    blocked_by: Vec<String>,
    options: Vec<Value>,
    reservation: Value,
}

impl Waiting {
    fn record(self, row: &mut Value) {
        row["blocked_by_options"] = json!(self.options);
        row["reservation"] = self.reservation;
    }
}

/// The ways a queued row could start, an OR of ANDs: one entry for each runtime that could
/// ever run it, naming the closest shape there and everything that must clear first.  The
/// row may start as soon as one entry misses nothing.  A repository or gate-tree blocker
/// holds everywhere, so every entry repeats it.
#[allow(clippy::too_many_arguments)]
fn blocked_options(
    connection: &Connection,
    run: &RunRecord,
    local_reasons: &[String],
    local_runtime: &crate::overflow::Runtime,
    local_images: &LocalImageState,
    pools: &[Pool],
    pool_states: &BTreeMap<String, crate::overflow::PoolState>,
    excluded: &BTreeSet<String>,
    reservation: Option<&crate::reservation::Reservation>,
) -> Result<Vec<Value>> {
    let Ok((allowed_runtimes, required_capabilities)) =
        crate::overflow::parse_placement_constraints(&run.environment)
    else {
        return Ok(Vec::new());
    };
    let allowed = |name: &str| {
        allowed_runtimes
            .as_ref()
            .is_none_or(|allowed| allowed.contains(name))
    };
    let option = |pool: &str, shape: &str, missing: Vec<String>| json!({"pool": pool, "shape": shape, "missing": missing});
    let mut options = Vec::new();
    let local_capabilities = if local_images.is_local_image(&run.run_id) {
        &local_images.capabilities
    } else {
        &local_runtime.capabilities
    };
    if allowed(crate::overflow::LOCAL_RUNTIME)
        && local_runtime.satisfies(&run.resources, &BTreeSet::new())
        && required_capabilities.is_subset(local_capabilities)
    {
        options.push(option(
            crate::overflow::LOCAL_RUNTIME,
            crate::placement::HOST_SHAPE,
            local_reasons
                .iter()
                .map(|reason| {
                    reason
                        .strip_prefix("resource:")
                        .unwrap_or(reason)
                        .to_owned()
                })
                .collect(),
        ));
    }
    if pools.is_empty() || !overflow_candidate(&run.kind, &run.environment) {
        return Ok(options);
    }
    let lane: Vec<String> = local_reasons
        .iter()
        .filter(|reason| reason.starts_with("repository:") || reason.starts_with("gate-tree:"))
        .cloned()
        .collect();
    let waited = crate::overflow::waited(connection, &run.created_at)?;
    for pool in pools {
        if !allowed(&pool.name) || excluded.contains(&pool.name) {
            continue;
        }
        let resources = crate::overflow_memory::for_pool(connection, run, pool)?;
        if let Some((shape, missing)) = pool_states[&pool.name].closest_shape(
            pool,
            &resources,
            &required_capabilities,
            waited,
            reservation.filter(|reservation| reservation.restricts(run, pool)),
        ) {
            let missing = lane.iter().cloned().chain(missing).collect();
            options.push(option(&pool.name, &shape.name, missing));
        }
    }
    Ok(options)
}

/// Everything that keeps a queued row from starting now, here or in a pool: its local
/// blockers and, when it may overflow, each pool whose capacity backoff, remaining daily
/// budget, or reservation for an earlier row keeps it from being placed there; and the same
/// wait as one option for each runtime.
#[allow(clippy::too_many_arguments)]
fn reported_blockers(
    connection: &Connection,
    run: &RunRecord,
    active: &[RunRecord],
    queued: &[RunRecord],
    local_runtime: &crate::overflow::Runtime,
    pools: &[Pool],
    used: &BTreeMap<String, u64>,
    placed: &BTreeMap<String, String>,
    batch_followers: &BTreeMap<String, String>,
    local_images: &LocalImageState,
    hold: Option<&crate::preempt::Hold>,
    exclusions: &BTreeMap<String, BTreeSet<String>>,
    now: &str,
    pool_states: &BTreeMap<String, crate::overflow::PoolState>,
    reservation: Option<&crate::reservation::Reservation>,
) -> Result<Waiting> {
    let mut reasons = local_blockers(
        run,
        active,
        queued,
        local_runtime,
        used,
        placed,
        batch_followers,
        local_images,
        hold,
    );
    let none = BTreeSet::new();
    let excluded = exclusions.get(&run.run_id).unwrap_or(&none);
    let options = blocked_options(
        connection,
        run,
        &reasons,
        local_runtime,
        local_images,
        pools,
        pool_states,
        excluded,
        reservation,
    )?;
    let overflow = overflow_blockers(
        connection,
        run,
        &reasons,
        pools,
        active,
        placed,
        excluded,
        now,
        reservation,
    )?;
    reasons.extend(overflow);
    Ok(Waiting {
        blocked_by: reasons,
        options,
        reservation: reservation
            .filter(|reservation| reservation.run_id == run.run_id)
            .map_or(Value::Null, crate::reservation::Reservation::public),
    })
}

/// Everything that keeps a queued row from starting on this machine right now, against local
/// allocations the caller summed once for all its rows.  Pool placements keep their repository
/// exclusions but consume no local capacity.
///
/// Admission is first fit: a row is blocked by its repository, by an active local-image
/// preparation for its repository, by a runtime or capability this machine lacks, or by a
/// shortage of a resource it claims.  While a preemption is stopping its victims, a row
/// queued behind the row it serves also waits if admitting it would leave that row unable
/// to fit once the victims are gone, so the capacity they release reaches that row instead
/// of a later one.
///
/// Barriers of one repository start in queue order, with one exception: a barrier does not
/// wait for an earlier one that waits only for running jobs of its own worktree.  The earlier
/// one keeps its place, so it goes next once those jobs end.
#[allow(clippy::too_many_arguments)]
pub fn local_blockers(
    run: &RunRecord,
    active: &[RunRecord],
    queued: &[RunRecord],
    local_runtime: &crate::overflow::Runtime,
    used: &BTreeMap<String, u64>,
    placed: &BTreeMap<String, String>,
    batch_followers: &BTreeMap<String, String>,
    local_images: &LocalImageState,
    hold: Option<&crate::preempt::Hold>,
) -> Vec<String> {
    if run.status != "queued" {
        return Vec::new();
    }
    let same_active: Vec<_> = active
        .iter()
        .filter(|candidate| candidate.repository_id == run.repository_id)
        .collect();
    let mut earlier: Vec<_> = queued
        .iter()
        .filter(|candidate| {
            candidate.repository_id == run.repository_id
                && candidate.queue_order() < run.queue_order()
        })
        .collect();
    let blockers = |run: &RunRecord,
                    same_active: &[&RunRecord],
                    earlier: &[&RunRecord],
                    used: &BTreeMap<String, u64>| {
        row_blockers(
            run,
            same_active,
            earlier,
            local_runtime,
            used,
            placed,
            batch_followers,
            local_images,
            hold,
        )
    };
    if run.barrier {
        // Whether `barrier` could start now if the running jobs of its worktree were gone.
        // `ahead` holds the rows before it, without the barriers already passed.
        let waits_only_for_its_worktree = |barrier: &RunRecord, ahead: &[&RunRecord]| {
            let (own, others): (Vec<&RunRecord>, Vec<&RunRecord>) = same_active
                .iter()
                .partition(|candidate| candidate.worktree_id == barrier.worktree_id);
            if own.is_empty() || own.iter().any(|candidate| candidate.barrier) {
                return false;
            }
            let mut left = used.clone();
            for candidate in own {
                if placed.contains_key(&candidate.run_id) {
                    continue;
                }
                for (name, units) in &candidate.resources {
                    if let Some(held) = left.get_mut(name) {
                        *held = held.saturating_sub(*units);
                    }
                }
            }
            blockers(barrier, &others, ahead, &left).is_empty()
        };
        // Passing one barrier never frees this row from another that does hold the lane, so
        // the first one that is not passed ends the search.
        let mut ahead = Vec::with_capacity(earlier.len());
        let mut passing = true;
        for candidate in earlier {
            if passing && candidate.barrier {
                passing = candidate.worktree_id != run.worktree_id
                    && candidate.branch != run.branch
                    && waits_only_for_its_worktree(candidate, &ahead);
                if passing {
                    continue;
                }
            }
            ahead.push(candidate);
        }
        earlier = ahead;
    }
    blockers(run, &same_active, &earlier, used)
}

/// The first queued row that fits this machine when idle and lacks only local capacity:
/// the one row that may preempt later checks.
pub fn starving_row<'a>(
    active: &[RunRecord],
    queued: &'a [RunRecord],
    local_runtime: &crate::overflow::Runtime,
    used: &BTreeMap<String, u64>,
    placed: &BTreeMap<String, String>,
    batch_followers: &BTreeMap<String, String>,
    local_images: &LocalImageState,
) -> Option<&'a RunRecord> {
    queued
        .iter()
        .filter(|candidate| {
            // A claim accepted only for overflow never starves for this machine.
            let Ok((allowed_runtimes, required_capabilities)) =
                crate::overflow::parse_placement_constraints(&candidate.environment)
            else {
                return false;
            };
            let caps = if local_images.is_local_image(&candidate.run_id) {
                &local_images.capabilities
            } else {
                &local_runtime.capabilities
            };
            allowed_runtimes
                .as_ref()
                .is_none_or(|allowed| allowed.contains(crate::overflow::LOCAL_RUNTIME))
                && local_runtime.satisfies(&candidate.resources, &BTreeSet::new())
                && required_capabilities
                    .iter()
                    .all(|capability| caps.contains(capability))
        })
        .filter(|candidate| {
            // A row that also waits on its repository, barrier, worktree, or local-image
            // preparation could not start even with the capacity, so it preempts nothing.
            let reasons = local_blockers(
                candidate,
                active,
                queued,
                local_runtime,
                used,
                placed,
                batch_followers,
                local_images,
                None,
            );
            !reasons.is_empty() && reasons.iter().all(|reason| reason.starts_with("resource:"))
        })
        .min_by_key(|candidate| candidate.queue_order())
}

/// The repository, local-image preparation, runtime, capability, local-resource, and
/// preemption blockers of one queued row, given its repository's running rows and the queued
/// rows of that repository it stands behind.
#[allow(clippy::too_many_arguments)]
fn row_blockers(
    run: &RunRecord,
    same_active: &[&RunRecord],
    earlier: &[&RunRecord],
    local_runtime: &crate::overflow::Runtime,
    used: &BTreeMap<String, u64>,
    placed: &BTreeMap<String, String>,
    batch_followers: &BTreeMap<String, String>,
    local_images: &LocalImageState,
    hold: Option<&crate::preempt::Hold>,
) -> Vec<String> {
    let mut reasons = Vec::new();
    // Exact-head gates for a branch share a coordinator-owned checkout.  Reserve it
    // from admission through completion, including while the launcher prepares it.
    if matches!(run.kind.as_str(), "full" | "land") {
        let same_gate_tree = |candidate: &&RunRecord| {
            matches!(candidate.kind.as_str(), "full" | "land") && candidate.branch == run.branch
        };
        if let Some(candidate) = same_active.iter().copied().find(same_gate_tree) {
            reasons.push(format!("gate-tree:active:{}", candidate.run_id));
        }
        if let Some(candidate) = earlier.iter().copied().find(same_gate_tree) {
            reasons.push(format!("gate-tree:fifo:{}", candidate.run_id));
        }
    }
    // A barrier (land or retained merge) excludes every other barrier in its lane and
    // every job that shares its worktree.  Ordinary work in another worktree of the same
    // repository only competes for capacity.
    let conflicts_with_barrier =
        |candidate: &RunRecord| candidate.barrier || candidate.worktree_id == run.worktree_id;
    if run.barrier {
        reasons.extend(
            same_active
                .iter()
                .filter(|candidate| conflicts_with_barrier(candidate))
                .map(|candidate| {
                    format!(
                        "repository:{}:active:{}",
                        run.repository_id, candidate.run_id
                    )
                }),
        );
        if let Some(candidate) = earlier
            .iter()
            .find(|candidate| conflicts_with_barrier(candidate))
        {
            reasons.push(format!(
                "repository:{}:fifo:{}",
                run.repository_id, candidate.run_id
            ));
        }
    } else if let Some(candidate) = same_active
        .iter()
        .copied()
        .chain(earlier.iter().copied())
        .find(|candidate| candidate.barrier && candidate.worktree_id == run.worktree_id)
    {
        reasons.push(format!(
            "repository:{}:barrier:{}",
            run.repository_id, candidate.run_id
        ));
    }
    // While an admitted local-image job for this repository is still preparing its image,
    // keep subsequent local-image jobs for the same repository queued without holding local
    // claims.  Native jobs and other repositories are unaffected.
    if local_images.is_local_image(&run.run_id)
        && let Some(preparer) = same_active.iter().copied().find(|candidate| {
            local_images.is_actively_preparing(candidate, placed, batch_followers)
        })
    {
        reasons.push(format!("local-image-prepare:{}", preparer.run_id));
    }
    if let Ok((allowed_runtimes, required_capabilities)) =
        crate::overflow::parse_placement_constraints(&run.environment)
    {
        if allowed_runtimes
            .as_ref()
            .is_some_and(|allowed| !allowed.contains(crate::overflow::LOCAL_RUNTIME))
        {
            reasons.push("runtime:local".to_owned());
        }
        let available_capabilities = if local_images.is_local_image(&run.run_id) {
            &local_images.capabilities
        } else {
            &local_runtime.capabilities
        };
        for capability in &required_capabilities {
            if !available_capabilities.contains(capability) {
                reasons.push(format!("capability:{capability}"));
            }
        }
    }
    let capacities = &local_runtime.capacities;
    for (name, units) in &run.resources {
        if used.get(name).copied().unwrap_or(0).saturating_add(*units)
            > capacities.get(name).copied().unwrap_or(0)
        {
            reasons.push(format!("resource:{name}"));
        }
    }
    if let Some(hold) = hold
        && hold.holds(run, used, capacities)
    {
        reasons.push(format!("preemption:{}", hold.run_id));
    }
    reasons
}

#[allow(clippy::too_many_arguments)]
pub fn public_run(
    paths: &Paths,
    run: &RunRecord,
    position: Option<usize>,
    blockers: Vec<String>,
    placed: &BTreeMap<String, String>,
    placement_shapes: &BTreeMap<String, String>,
    batch: Value,
    attempts: Option<&crate::preempt::Attempts>,
    scope: &crate::overflow::PlacementScope,
    claims: Value,
    local_image: Option<&crate::local_image::RunLocalImage>,
) -> Value {
    let publication = run.publication_adapter.as_ref().map(|adapter| {
        json!({
            "adapter": adapter,
            "request": run.publication_request.clone().unwrap_or(Value::Null),
        })
    });
    let mut result = json!({
        "run_id": run.run_id,
        "sequence": run.sequence,
        "status": run.status,
        "kind": run.kind,
        "phase": run.phase,
        "label": run.label,
        "agent": run.agent,
        "repository_id": run.repository_id,
        "repository": run.repository,
        "worktree_id": run.worktree_id,
        "checkout": run.checkout,
        "branch": run.branch,
        "head_sha": run.head_sha,
        "barrier": run.barrier,
        "resources": run.resources,
        "resource_contract": run.resource_contract,
        "resource_receipt": run.resource_receipt,
        "blocked_by": blockers,
        "not_batched": null,
        "allowed_runtimes": scope.allowed_runtimes,
        "required_capabilities": scope.required_capabilities,
        "pool": placed.get(&run.run_id),
        "attempts": attempts.map_or(1, |record| record.attempts),
        "preempted_by": attempts.and_then(|record| record.preempted_by.as_deref()),
        "gate_run_id": run.gate_run_id,
        "publication": publication,
        "batch": batch,
        "failure_reason": run.failure_reason,
        "gate_exit_status": run.gate_exit_status,
        "caller_pid": run.caller_pid,
        "command": run.command,
        "created_at": run.created_at,
        "started_at": run.started_at,
        "finished_at": run.finished_at,
        "exit_status": run.exit_status,
        "worker_pid": run.worker_pid,
        "cancel_requested": run.cancel_requested,
        "cancellation_reason": run.cancellation_reason,
        "promoted_at": run.promoted_at,
        "log_bytes": log_bytes(paths, &run.run_id),
        "position": position,
    });
    result["blocked_by_options"] = json!([]);
    result["reservation"] = Value::Null;
    result["max_runtime"] = json!(run.max_runtime);
    result["placement_shape"] = json!(placement_shapes.get(&run.run_id));
    result["output_age_seconds"] = Value::Null;
    result["claim_identity"] = claims["identity"].clone();
    result["submitted_resources"] = claims["submitted"].clone();
    result["learned_resources"] = claims["learned"].clone();
    result["claim_basis"] = claims["basis"].clone();
    result["claim_learning"] = claims["enabled"].clone();
    result["memory_retry"] = claims["retried"].clone();
    result["memory_retry_receipt"] = claims["retry_receipt"].clone();
    let placed_in_pool = placed.contains_key(&run.run_id);
    result["local_image"] = json!(!placed_in_pool && local_image.is_some());
    result["local_image_id"] = json!(if placed_in_pool {
        None
    } else {
        local_image.and_then(|record| record.image_id.as_deref())
    });
    result
}

fn snapshot_available_filters(connection: &Connection) -> Result<Value> {
    let mut known_repositories = BTreeMap::new();
    let mut repo_stmt = connection
        .prepare(
            "WITH RECURSIVE repos(repo_id) AS (
                 SELECT MIN(repository_id) FROM runs
                 UNION ALL
                 SELECT (SELECT MIN(repository_id) FROM runs WHERE repository_id > repos.repo_id)
                 FROM repos WHERE repos.repo_id IS NOT NULL
             )
             SELECT r.repository_id, r.repository
             FROM repos
             JOIN runs r ON r.sequence = (
                 SELECT MAX(sequence) FROM runs WHERE repository_id = repos.repo_id
             )
             WHERE repos.repo_id IS NOT NULL",
        )
        .map_err(map_database_error)?;
    let repo_rows = repo_stmt
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(map_database_error)?;
    for row in repo_rows {
        let (repo_id, repo_name) = row.map_err(map_database_error)?;
        known_repositories.insert(repo_id, repo_name);
    }

    let mut known_agents = BTreeSet::new();
    let mut agent_stmt = connection
        .prepare(
            "WITH RECURSIVE agents(agent) AS (
                 SELECT MIN(agent) FROM runs WHERE agent != ''
                 UNION ALL
                 SELECT (SELECT MIN(agent) FROM runs WHERE agent != '' AND agent > agents.agent)
                 FROM agents WHERE agents.agent IS NOT NULL
             )
             SELECT agent FROM agents WHERE agent IS NOT NULL",
        )
        .map_err(map_database_error)?;
    let agent_rows = agent_stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(map_database_error)?;
    for row in agent_rows {
        known_agents.insert(row.map_err(map_database_error)?);
    }

    let mut known_kinds = BTreeSet::new();
    let mut kind_stmt = connection
        .prepare(
            "WITH RECURSIVE kinds(kind) AS (
                 SELECT MIN(kind) FROM runs WHERE kind != ''
                 UNION ALL
                 SELECT (SELECT MIN(kind) FROM runs WHERE kind != '' AND kind > kinds.kind)
                 FROM kinds WHERE kinds.kind IS NOT NULL
             )
             SELECT kind FROM kinds WHERE kind IS NOT NULL",
        )
        .map_err(map_database_error)?;
    let kind_rows = kind_stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(map_database_error)?;
    for row in kind_rows {
        known_kinds.insert(row.map_err(map_database_error)?);
    }

    let known_pools = crate::overflow::known_pools(connection)?;
    Ok(json!({
        "repositories": known_repositories,
        "agents": known_agents,
        "kinds": known_kinds,
        "pools": known_pools,
    }))
}

fn load_recent_terminal_runs(
    connection: &Connection,
    filter: &SnapshotFilter,
    limit: usize,
) -> Result<Vec<RunRecord>> {
    if limit == 0 {
        return Ok(Vec::new());
    }
    let has_placements = crate::overflow::has_placements_table(connection)?;
    if let Some(expected_pool) = &filter.pool
        && expected_pool != crate::overflow::LOCAL_RUNTIME
        && !has_placements
    {
        return Ok(Vec::new());
    }
    let mut pool_stmt = if filter.pool.is_some() && has_placements {
        Some(
            connection
                .prepare("SELECT pool FROM overflow_placements WHERE run_id = ?1")
                .map_err(map_database_error)?,
        )
    } else {
        None
    };
    let mut index_stmt = connection
        .prepare(
            "SELECT sequence, run_id, repository_id, repository, agent, kind
             FROM runs
             WHERE status IN ('passed', 'failed', 'cancelled', 'interrupted')
             ORDER BY COALESCE(finished_at, created_at) DESC, sequence DESC",
        )
        .map_err(map_database_error)?;
    let mut cursor = index_stmt.query([]).map_err(map_database_error)?;
    let mut matched_sequences = Vec::with_capacity(limit);
    while let Some(row) = cursor.next().map_err(map_database_error)? {
        let sequence: i64 = row.get(0).map_err(map_database_error)?;
        let run_id: String = row.get(1).map_err(map_database_error)?;
        let repository_id: String = row.get(2).map_err(map_database_error)?;
        let repository: String = row.get(3).map_err(map_database_error)?;
        let agent: String = row.get(4).map_err(map_database_error)?;
        let kind: String = row.get(5).map_err(map_database_error)?;

        if let Some(expected_repo) = &filter.repository
            && !repository_matches(&repository_id, &repository, expected_repo)
        {
            continue;
        }
        if let Some(expected_agent) = &filter.agent
            && agent != *expected_agent
        {
            continue;
        }
        if let Some(expected_kind) = &filter.kind
            && kind != *expected_kind
        {
            continue;
        }
        if let Some(expected_pool) = &filter.pool {
            let actual_pool = match &mut pool_stmt {
                Some(stmt) => stmt
                    .query_row(params![run_id], |r| r.get::<_, String>(0))
                    .optional()
                    .map_err(map_database_error)?,
                None => None,
            };
            if actual_pool
                .as_deref()
                .unwrap_or(crate::overflow::LOCAL_RUNTIME)
                != expected_pool
            {
                continue;
            }
        }
        matched_sequences.push(sequence);
        if matched_sequences.len() >= limit {
            break;
        }
    }
    drop(cursor);
    drop(index_stmt);

    let mut row_stmt = connection
        .prepare("SELECT * FROM runs WHERE sequence = ?1")
        .map_err(map_database_error)?;
    let mut selected = Vec::with_capacity(matched_sequences.len());
    for sequence in matched_sequences {
        let mut rows = row_stmt
            .query(params![sequence])
            .map_err(map_database_error)?;
        if let Some(row) = rows.next().map_err(map_database_error)? {
            selected.push(run_from_row(row)?);
        }
    }
    Ok(selected)
}

pub fn snapshot(paths: &Paths, filter: &SnapshotFilter) -> Result<Value> {
    // Refuse a starting or malformed live owner before opening SQLite, so snapshot polls
    // neither contend with startup migrations nor report a starting broker as serving.
    match owner_info(paths) {
        Ok(_) => {}
        Err(error) if error.code == "broker-not-running" => {}
        Err(error) => return Err(error),
    }
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN")
        .map_err(map_database_error)?;
    let maintenance = maintenance_record(&connection)?;
    let owner = match owner_info(paths) {
        Ok(owner) => Some(owner),
        Err(error) if error.code == "broker-not-running" => None,
        Err(error) => return Err(error),
    };
    if owner.is_none() && maintenance.is_none() {
        return Err(AppError::new(
            "broker-not-running",
            "no native broker owns this state directory",
        ));
    }
    let available_filters = snapshot_available_filters(&connection)?;
    let live_runs = load_live_runs(&connection)?;
    // A live row carries its whole environment, so rows move and are borrowed, never copied.
    let (all_active, all_queued): (Vec<_>, Vec<_>) = live_runs
        .into_iter()
        .partition(|run| run.status == "running");
    let limit = filter.limit.unwrap_or(RECENT_LIMIT);
    let recent_owned = load_recent_terminal_runs(&connection, filter, limit)?;
    let placed = crate::overflow::placements_for(
        &connection,
        all_active
            .iter()
            .chain(&all_queued)
            .chain(&recent_owned)
            .map(|run| run.run_id.as_str()),
    )?;
    let placement_shapes = crate::overflow::shapes_for(
        &connection,
        all_active
            .iter()
            .chain(&all_queued)
            .chain(&recent_owned)
            .map(|run| run.run_id.as_str()),
    )?;
    let active: Vec<_> = all_active
        .iter()
        .filter(|run| matches_snapshot_filter(run, filter, &placed))
        .collect();
    let queued: Vec<_> = all_queued
        .iter()
        .filter(|run| matches_snapshot_filter(run, filter, &placed))
        .collect();
    let capacities = if let Some(owner) = &owner {
        owner.capacities.clone()
    } else {
        match metadata(&connection, "capacities_json")? {
            Some(value) => parse_capacities(&value).map_err(|_| {
                AppError::new(
                    "broker-schema-invalid",
                    "drained coordinator capacities are invalid",
                )
            })?,
            None => crate::resources::load_configuration(&paths.state_dir)?.capacities,
        }
    };
    let resource_bindings = if let Some(owner) = &owner {
        crate::resources::bindings_value(&owner.resource_bindings)
    } else {
        let configuration = crate::resources::load_configuration(&paths.state_dir)?;
        crate::resources::bindings_value(&configuration.bindings)
    };
    let resource_capabilities = owner
        .as_ref()
        .map(|owner| owner.resource_capabilities.clone())
        .unwrap_or_else(|| json!({}));
    let local_runtime = match &owner {
        Some(owner) => owner.local_runtime.clone(),
        None => crate::overflow::Runtime::local(
            capacities.clone(),
            crate::overflow::load_local_capabilities(&paths.state_dir)?,
        ),
    };
    let local_image_capabilities = owner
        .as_ref()
        .map(|owner| owner.local_image_capabilities.clone())
        .unwrap_or_default();
    let overflow_pools = match &owner {
        Some(owner) => owner.overflow_pools.clone(),
        None => crate::overflow::load_pools(&paths.state_dir)?,
    };
    let live_placed = crate::overflow::live_placements(&connection)?;
    let batch_followers = active_batch_followers(&connection)?;
    let hold = crate::preempt::live(&connection)?.hold(&all_queued);
    let mut selected_allocations = BTreeMap::new();
    let used = local_allocations(&all_active, &live_placed, &batch_followers);
    for name in capacities.keys() {
        selected_allocations.insert(name.clone(), used.get(name).copied().unwrap_or(0));
    }
    let recent_runs: Vec<_> = recent_owned.iter().collect();
    // Only the rows this snapshot reports are looked up, not every record history retains.
    let attempts = crate::preempt::attempts(
        &connection,
        active
            .iter()
            .chain(&queued)
            .copied()
            .chain(recent_runs.iter().copied()),
    )?;
    let scopes = crate::overflow::placement_scopes(
        &connection,
        active
            .iter()
            .chain(&queued)
            .copied()
            .chain(recent_runs.iter().copied())
            .map(|run| run.run_id.as_str()),
    )?;
    let local_images = LocalImageState::load(
        &connection,
        all_active
            .iter()
            .chain(&all_queued)
            .chain(recent_runs.iter().copied())
            .map(|run| run.run_id.as_str()),
    )?
    .with_capabilities(local_image_capabilities.clone());
    let mut batch_cache: BTreeMap<i64, (String, Value)> = BTreeMap::new();
    let overflow_clock = crate::overflow::clock(&connection, &paths.state_dir)?;
    let mut active_public = Vec::with_capacity(active.len());
    for run in &active {
        let batch = batch_for_run_cached(&connection, run, &mut batch_cache)?;
        let mut row = public_run(
            paths,
            run,
            None,
            Vec::new(),
            &placed,
            &placement_shapes,
            batch,
            attempts.get(&run.run_id),
            &scopes[&run.run_id],
            crate::claims::decision(&connection, run)?,
            local_images.records.get(&run.run_id),
        );
        row["memory_learning"] =
            crate::overflow_memory::row_state(&connection, &row, &overflow_pools)?;
        row["overflow_stages"] = crate::overflow::stages_of(&connection, run)?;
        row["output_age_seconds"] = json!(output_age(
            &connection,
            paths,
            run,
            &batch_followers,
            &overflow_clock
        )?);
        active_public.push(row);
    }
    let local_used = local_allocations(&all_active, &live_placed, &batch_followers);
    let exclusions = crate::overflow::exclusions(&connection)?;
    let pool_states = crate::overflow::PoolState::load_all(
        &connection,
        &overflow_pools,
        &all_active,
        &overflow_clock,
    )?;
    let reservation = crate::reservation::load(&connection, &all_queued)?;
    let mut queued_public = Vec::with_capacity(queued.len());
    for (index, run) in queued.iter().enumerate() {
        let batch = batch_for_run_cached(&connection, run, &mut batch_cache)?;
        let mut waiting = reported_blockers(
            &connection,
            run,
            &all_active,
            &all_queued,
            &local_runtime,
            &overflow_pools,
            &local_used,
            &live_placed,
            &batch_followers,
            &local_images,
            hold.as_ref(),
            &exclusions,
            &overflow_clock,
            &pool_states,
            reservation.as_ref(),
        )?;
        let mut row = public_run(
            paths,
            run,
            Some(index + 1),
            std::mem::take(&mut waiting.blocked_by),
            &placed,
            &placement_shapes,
            batch,
            attempts.get(&run.run_id),
            &scopes[&run.run_id],
            crate::claims::decision(&connection, run)?,
            local_images.records.get(&run.run_id),
        );
        waiting.record(&mut row);
        row["memory_learning"] =
            crate::overflow_memory::row_state(&connection, &row, &overflow_pools)?;
        row["overflow_stages"] = crate::overflow::stages_of(&connection, run)?;
        row["not_batched"] = batch_wait::reason(&connection, run)?;
        queued_public.push(row);
    }
    let mut recent = Vec::with_capacity(recent_runs.len());
    for run in recent_runs {
        let batch = batch_for_run_cached(&connection, run, &mut batch_cache)?;
        let mut row = public_run(
            paths,
            run,
            None,
            Vec::new(),
            &placed,
            &placement_shapes,
            batch,
            attempts.get(&run.run_id),
            &scopes[&run.run_id],
            crate::claims::decision(&connection, run)?,
            local_images.records.get(&run.run_id),
        );
        row["memory_learning"] =
            crate::overflow_memory::row_state(&connection, &row, &overflow_pools)?;
        row["overflow_stages"] = crate::overflow::stages_of(&connection, run)?;
        recent.push(row);
    }
    Ok(json!({
        "protocol": PROTOCOL,
        "broker_pid": owner.as_ref().map(|owner| owner.pid),
        "captured_at": now(&connection)?,
        "capacities": capacities,
        "gate_path": metadata(&connection, "gate_path")?.as_deref().unwrap_or(DEFAULT_GATE_PATH),
        "allocations": selected_allocations,
        "resource_bindings": resource_bindings,
        "resource_capabilities": resource_capabilities,
        "waiting": crate::overflow::waiting_claims(&capacities, &all_queued, |run| {
            crate::overflow::parse_placement_constraints(&run.environment).is_ok_and(
                |(allowed, required)| {
                    let caps = if local_images.is_local_image(&run.run_id) {
                        &local_image_capabilities
                    } else {
                        &local_runtime.capabilities
                    };
                    allowed
                        .as_ref()
                        .is_none_or(|allowed| allowed.contains(crate::overflow::LOCAL_RUNTIME))
                        && local_runtime.satisfies(&run.resources, &BTreeSet::new())
                        && required.iter().all(|capability| caps.contains(capability))
                },
            )
        }),
        "local_runtime": {
            "privileged": local_runtime.privileged,
            "capabilities": local_runtime.capabilities,
        },
        "local_image_capabilities": local_image_capabilities,
        "overflow_pools": crate::overflow::public_pools(
            &connection,
            &overflow_pools,
            &all_active,
            &all_queued,
            &live_placed,
            &overflow_clock,
        )?,
        "maintenance": maintenance.as_ref().map(|record| maintenance_value(
            record,
            PROTOCOL,
            (all_active.len() + all_queued.len()) as i64,
            owner.as_ref().map(|owner| owner.pid),
        )),
        "available_filters": available_filters,
        "active": active_public,
        "queued": queued_public,
        "recent": recent,
    }))
}

pub fn status(paths: &Paths, run_id: &str) -> Result<Value> {
    let connection = open_protocol5(paths)?;
    // One read transaction ranks the row against the live work of the same instant.
    connection
        .execute_batch("BEGIN")
        .map_err(map_database_error)?;
    status_in_transaction(paths, &connection, run_id)
}

fn status_in_transaction(paths: &Paths, connection: &Connection, run_id: &str) -> Result<Value> {
    let runs = load_live_runs(connection)?;
    let run = match runs.iter().find(|run| run.run_id == run_id) {
        Some(run) => run.clone(),
        None => load_run(connection, run_id)?,
    };
    let active: Vec<_> = runs
        .iter()
        .filter(|candidate| candidate.status == "running")
        .cloned()
        .collect();
    let queued: Vec<_> = runs
        .iter()
        .filter(|candidate| candidate.status == "queued")
        .cloned()
        .collect();
    let position = queued
        .iter()
        .position(|candidate| candidate.run_id == run.run_id)
        .map(|index| index + 1);
    let live_owner = match owner_info_with_phase(paths, true) {
        Ok(owner) => Some(owner),
        Err(error) if error.code == "broker-not-running" => None,
        Err(error) => return Err(error),
    };
    let overflow_pools = match &live_owner {
        Some(owner) => owner.overflow_pools.clone(),
        None => crate::overflow::load_pools(&paths.state_dir)?,
    };
    let local_image_capabilities = live_owner
        .as_ref()
        .map(|owner| owner.local_image_capabilities.clone())
        .unwrap_or_default();
    let local_runtime = match live_owner {
        Some(owner) => owner.local_runtime,
        None => {
            let capacities = metadata(connection, "capacities_json")
                .ok()
                .flatten()
                .and_then(|value| serde_json::from_str(&value).ok())
                .unwrap_or_default();
            let capabilities =
                crate::overflow::load_local_capabilities(&paths.state_dir).unwrap_or_default();
            crate::overflow::Runtime::local(capacities, capabilities)
        }
    };
    let live_placed = crate::overflow::live_placements(connection)?;
    let placed = crate::overflow::placements_for(connection, [run.run_id.as_str()])?;
    let placement_shapes = crate::overflow::shapes_for(connection, [run.run_id.as_str()])?;
    let batch_followers = active_batch_followers(connection)?;
    let attempts = crate::preempt::attempts_of(connection, &run.run_id)?;
    let hold = crate::preempt::live(connection)?.hold(&queued);
    let mut batch_cache = BTreeMap::new();
    let batch = batch_for_run_cached(connection, &run, &mut batch_cache)?;
    let overflow_clock = crate::overflow::clock(connection, &paths.state_dir)?;
    let local_images = LocalImageState::load(
        connection,
        active
            .iter()
            .map(|candidate| candidate.run_id.as_str())
            .chain(std::iter::once(run.run_id.as_str())),
    )?
    .with_capabilities(local_image_capabilities);
    let pool_states = crate::overflow::PoolState::load_all(
        connection,
        &overflow_pools,
        &active,
        &overflow_clock,
    )?;
    let reservation = crate::reservation::load(connection, &queued)?;
    let mut waiting = reported_blockers(
        connection,
        &run,
        &active,
        &queued,
        &local_runtime,
        &overflow_pools,
        &local_allocations(&active, &live_placed, &batch_followers),
        &live_placed,
        &batch_followers,
        &local_images,
        hold.as_ref(),
        &crate::overflow::exclusions(connection)?,
        &overflow_clock,
        &pool_states,
        reservation.as_ref(),
    )?;
    let mut result = public_run(
        paths,
        &run,
        position,
        std::mem::take(&mut waiting.blocked_by),
        &placed,
        &placement_shapes,
        batch,
        Some(&attempts),
        &crate::overflow::placement_scopes(connection, [run.run_id.as_str()])?[&run.run_id],
        crate::claims::decision(connection, &run)?,
        local_images.records.get(&run.run_id),
    );
    if run.status == "queued" {
        waiting.record(&mut result);
    }
    result["memory_learning"] =
        crate::overflow_memory::row_state(connection, &result, &overflow_pools)?;
    result["not_batched"] = batch_wait::reason(connection, &run)?;
    result["batch_slice"] = batch_slice(connection, &run.run_id)?;
    result["overflow_stages"] = crate::overflow::stages_of(connection, &run)?;
    result["output_age_seconds"] = json!(output_age(
        connection,
        paths,
        &run,
        &batch_followers,
        &overflow_clock
    )?);
    Ok(result)
}

/// How often a blocking `wait` reads its run's row and probes the owner lock while the run is
/// near the front of the queue or running.
const WAIT_READ_INTERVAL: Duration = Duration::from_millis(250);
/// Queue positions that keep the shortest interval.
const WAIT_FRONT_POSITIONS: u32 = 8;
/// The longest interval, for a run far back in the queue.
const WAIT_READ_INTERVAL_MAX: Duration = Duration::from_secs(2);

/// The run's status, attempt count, and queue position, counted no further than `?2` rows:
/// every position past the one where the interval reaches its cap reads alike.  A promoted row
/// counts the promoted rows up to its own rank; any other row counts every promoted row, then
/// the unpromoted rows up to its own sequence.
const WAIT_READ: &str = "SELECT r.status,
        COALESCE((SELECT attempts FROM run_preemptions WHERE run_id = r.run_id), 1),
        CASE WHEN r.status = 'queued' THEN (
            SELECT COUNT(*) FROM (
                SELECT 1 FROM runs p
                WHERE p.status = 'queued'
                  AND p.promoted_seq <= COALESCE(r.promoted_seq, 9223372036854775807)
                LIMIT ?2
            )
        ) + (
            SELECT COUNT(*) FROM (
                SELECT 1 FROM runs q
                WHERE r.promoted_seq IS NULL AND q.status = 'queued'
                  AND q.sequence <= r.sequence AND q.promoted_seq IS NULL
                LIMIT ?2
            )
        ) END
     FROM runs r WHERE r.run_id = ?1";

/// The interval between reads for a run at `position` in the queue (`None` once it is not
/// queued). It grows with the position, so the many runs far back read rarely, and shrinks
/// again as a run moves forward.
fn wait_read_interval(position: Option<u32>) -> Duration {
    match position {
        Some(position) if position > WAIT_FRONT_POSITIONS => {
            (WAIT_READ_INTERVAL * position / WAIT_FRONT_POSITIONS).min(WAIT_READ_INTERVAL_MAX)
        }
        _ => WAIT_READ_INTERVAL,
    }
}

/// The size of a run's combined log, which its status object reports as `log_bytes`; a run that
/// has written nothing has no log file yet.
fn log_bytes(paths: &Paths, run_id: &str) -> u64 {
    fs::metadata(paths.logs.join(format!("{run_id}.log")))
        .map(|metadata| metadata.len())
        .unwrap_or(0)
}

/// How many whole seconds a running job has written no output, or `None` for any other row.
///
/// The log's modification time says when output last arrived.  An attempt that has written
/// nothing yet counts from its start, because the log may hold an earlier attempt's output.
/// The leader of a land batch runs the gate for every follower, so a follower reports the
/// leader's log.
fn output_age(
    connection: &Connection,
    paths: &Paths,
    run: &RunRecord,
    batch_followers: &BTreeMap<String, String>,
    at: &str,
) -> Result<Option<u64>> {
    if run.status != "running" {
        return Ok(None);
    }
    let writer = batch_followers.get(&run.run_id).unwrap_or(&run.run_id);
    let written = fs::metadata(paths.logs.join(format!("{writer}.log")))
        .ok()
        .filter(|metadata| metadata.len() > 0)
        .and_then(|metadata| metadata.modified().ok())
        .and_then(|modified| modified.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|since| since.as_secs_f64());
    // 2440587.5 is the Julian day of the Unix epoch.
    let age: Option<i64> = connection
        .query_row(
            "SELECT CAST((julianday(?1) - MAX(
                 julianday(?2), COALESCE(?3 / 86400.0 + 2440587.5, 0)
             )) * 86400.0 AS INTEGER)",
            params![at, run.started_at, written],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(age.map(|age| age.max(0) as u64))
}

/// What a blocking `wait` waits for, from the run's last `status` object its caller saw.
pub struct WaitRequest {
    pub run_id: String,
    pub seen_status: String,
    pub seen_attempts: u64,
    /// The log size the caller has read up to; when given, the wait also ends once the log is
    /// larger.
    pub log_offset: Option<u64>,
}

/// Block until the run's status or attempt count differs from what the caller last saw, until
/// its log grows past the caller's `log_offset` when one is given, or until no broker owns the
/// spool, then return the run's ordinary `status` object.
///
/// Each read is a few indexed lookups outside any held transaction, and a run far back in the
/// queue reads less often, so the waiters together cost little however long the queue is. The
/// log size is compared from the second read on, so a wait that ends for new output has lasted
/// at least one read interval, and a caller streaming a run that prints continuously starts at
/// most one wait per interval instead of one per line.
/// The wait ends early, as `broker-wait-abandoned`, when its standard input reaches end of
/// file: the caller that holds it open has gone.
pub fn wait(paths: &Paths, request: &WaitRequest) -> Result<Value> {
    let run_id = request.run_id.as_str();
    let connection = open_protocol5(paths)?;
    let mut read = connection.prepare(WAIT_READ).map_err(map_database_error)?;
    let mut first_read = true;
    loop {
        // One statement, so one read transaction, per poll.
        let current: Option<(String, i64, Option<i64>)> = read
            .query_row(params![run_id, WAIT_FRONT_POSITIONS * 8 + 1], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .optional()
            .map_err(map_database_error)?;
        let (position, changed) = match current {
            None => (None, true),
            Some((current, attempts, position)) => (
                position.map(|position| u32::try_from(position).unwrap_or(u32::MAX)),
                current != request.seen_status || attempts.max(1) as u64 != request.seen_attempts,
            ),
        };
        let printed = !first_read
            && request
                .log_offset
                .is_some_and(|offset| log_bytes(paths, run_id) > offset);
        if changed || printed || live_owner_metadata(&paths.state_dir)?.is_none() {
            drop(read);
            drop(connection);
            return status(paths, run_id);
        }
        first_read = false;
        if caller_closed_input(wait_read_interval(position))? {
            return Err(AppError::new(
                "broker-wait-abandoned",
                "the waiting caller closed standard input",
            ));
        }
    }
}

/// Sleep up to `timeout` on standard input and report whether it reached end of file.
fn caller_closed_input(timeout: Duration) -> Result<bool> {
    let mut descriptor = libc::pollfd {
        fd: libc::STDIN_FILENO,
        events: libc::POLLIN,
        revents: 0,
    };
    let timeout_ms = i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX);
    // SAFETY: `descriptor` is one valid `pollfd` for the duration of the call.
    let ready = unsafe { libc::poll(&raw mut descriptor, 1, timeout_ms) };
    if ready <= 0 {
        // A timeout, or a signal that interrupted the sleep: read the row again.
        return Ok(false);
    }
    if descriptor.revents & libc::POLLNVAL != 0 {
        return Ok(true);
    }
    let mut buffer = [0_u8; 512];
    // SAFETY: the buffer is valid for writes of its whole length.
    let read = unsafe { libc::read(libc::STDIN_FILENO, buffer.as_mut_ptr().cast(), buffer.len()) };
    if read < 0 {
        let error = std::io::Error::last_os_error();
        return Ok(!matches!(
            error.kind(),
            std::io::ErrorKind::Interrupted | std::io::ErrorKind::WouldBlock
        ));
    }
    // Bytes the caller writes are ignored; only end of file ends the wait.
    Ok(read == 0)
}

pub fn log(paths: &Paths, run_id: &str, offset: u64, limit: usize) -> Result<Value> {
    if limit == 0 || limit > MAX_LOG_BYTES {
        return Err(AppError::new(
            "broker-log-range-invalid",
            format!("gate log limit must be between 1 and {MAX_LOG_BYTES}"),
        ));
    }
    let connection = open_protocol5(paths)?;
    load_run(&connection, run_id)?;
    let path = paths.logs.join(format!("{run_id}.log"));
    let size = match fs::metadata(&path) {
        Ok(metadata) => metadata.len(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => {
            return Err(AppError::new(
                "broker-log-read-failed",
                format!("cannot inspect gate log for {run_id}: {error}"),
            ));
        }
    };
    if offset > size {
        return Err(AppError::new(
            "broker-log-range-invalid",
            format!("gate log offset {offset} is past its {size}-byte end"),
        ));
    }
    let mut data = Vec::new();
    if size > 0 {
        let mut file = File::open(&path).map_err(|error| {
            AppError::new(
                "broker-log-read-failed",
                format!("cannot open gate log for {run_id}: {error}"),
            )
        })?;
        file.seek(SeekFrom::Start(offset)).map_err(|error| {
            AppError::new(
                "broker-log-read-failed",
                format!("cannot seek gate log for {run_id}: {error}"),
            )
        })?;
        file.take(limit as u64)
            .read_to_end(&mut data)
            .map_err(|error| {
                AppError::new(
                    "broker-log-read-failed",
                    format!("cannot read gate log for {run_id}: {error}"),
                )
            })?;
    }
    let next_offset = offset + data.len() as u64;
    // A page can end inside a multi-byte character, so `data` carries the page's exact bytes for
    // a reader that joins pages; `text` is this page decoded on its own.
    Ok(json!({
        "run_id": run_id,
        "offset": offset,
        "next_offset": next_offset,
        "data": base64(&data),
        "text": String::from_utf8_lossy(&data),
        "eof": next_offset >= size,
    }))
}

/// Standard base64 with padding (RFC 4648, section 4).
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut encoded = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let group = chunk
            .iter()
            .enumerate()
            .fold(0_u32, |group, (index, byte)| {
                group | (u32::from(*byte) << (16 - 8 * index))
            });
        for index in 0..4 {
            encoded.push(if index <= chunk.len() {
                char::from(ALPHABET[((group >> (18 - 6 * index)) & 0x3f) as usize])
            } else {
                '='
            });
        }
    }
    encoded
}

fn child_lease_from_row(row: &Row<'_>) -> Result<ChildLeaseRecord> {
    let lease_id: String = row.get("lease_id").map_err(map_database_error)?;
    let positive = |value: i64, subject: &str| {
        u64::try_from(value)
            .ok()
            .filter(|selected| *selected > 0)
            .ok_or_else(|| {
                AppError::new(
                    "broker-lease-row-invalid",
                    format!("child CPU lease {lease_id} has invalid {subject}"),
                )
            })
    };
    let non_negative = |value: i64, subject: &str| {
        u64::try_from(value).map_err(|_| {
            AppError::new(
                "broker-lease-row-invalid",
                format!("child CPU lease {lease_id} has invalid {subject}"),
            )
        })
    };
    let owner_pid_value: i64 = row.get("owner_pid").map_err(map_database_error)?;
    let owner_pid = u32::try_from(owner_pid_value)
        .ok()
        .filter(|pid| *pid > 0)
        .ok_or_else(|| {
            AppError::new(
                "broker-lease-row-invalid",
                format!("child CPU lease {lease_id} has invalid owner PID"),
            )
        })?;
    let record = ChildLeaseRecord {
        sequence: row.get("sequence").map_err(map_database_error)?,
        lease_id: lease_id.clone(),
        run_id: row.get("run_id").map_err(map_database_error)?,
        status: row.get("status").map_err(map_database_error)?,
        requested: positive(row.get("requested").map_err(map_database_error)?, "request")?,
        minimum: positive(row.get("minimum").map_err(map_database_error)?, "minimum")?,
        granted: non_negative(row.get("granted").map_err(map_database_error)?, "grant")?,
        owner_pid,
        owner_start_token: row.get("owner_start_token").map_err(map_database_error)?,
        bypass_count: non_negative(
            row.get("bypass_count").map_err(map_database_error)?,
            "bypass count",
        )?,
        created_at: row.get("created_at").map_err(map_database_error)?,
        acquired_at: row.get("acquired_at").map_err(map_database_error)?,
        finished_at: row.get("finished_at").map_err(map_database_error)?,
    };
    let coherent = record.sequence > 0
        && identifier_valid(&record.lease_id)
        && identifier_valid(&record.run_id)
        && !record.owner_start_token.is_empty()
        && record.minimum <= record.requested
        && record.granted <= record.requested
        && record.bypass_count <= 1
        && match record.status.as_str() {
            "waiting" => {
                record.granted == 0 && record.acquired_at.is_none() && record.finished_at.is_none()
            }
            "active" => {
                record.granted >= record.minimum
                    && record.acquired_at.is_some()
                    && record.finished_at.is_none()
            }
            "released" => record.finished_at.is_some(),
            "cancelled" => record.finished_at.is_some(),
            _ => false,
        };
    if !coherent {
        return Err(AppError::new(
            "broker-lease-row-invalid",
            format!(
                "child CPU lease {} is structurally invalid",
                record.lease_id
            ),
        ));
    }
    Ok(record)
}

fn load_child_leases(connection: &Connection) -> Result<Vec<ChildLeaseRecord>> {
    let mut statement = connection
        .prepare("SELECT * FROM child_cpu_leases ORDER BY sequence")
        .map_err(map_database_error)?;
    let mut rows = statement.query([]).map_err(map_database_error)?;
    let mut selected = Vec::new();
    while let Some(row) = rows.next().map_err(map_database_error)? {
        selected.push(child_lease_from_row(row)?);
    }
    Ok(selected)
}

fn load_live_child_leases(connection: &Connection) -> Result<Vec<ChildLeaseRecord>> {
    let mut statement = connection
        .prepare(
            "SELECT * FROM child_cpu_leases
             WHERE status IN ('waiting', 'active') ORDER BY sequence",
        )
        .map_err(map_database_error)?;
    let mut rows = statement.query([]).map_err(map_database_error)?;
    let mut selected = Vec::new();
    while let Some(row) = rows.next().map_err(map_database_error)? {
        selected.push(child_lease_from_row(row)?);
    }
    Ok(selected)
}

fn load_child_lease(connection: &Connection, lease_id: &str) -> Result<ChildLeaseRecord> {
    let mut statement = connection
        .prepare("SELECT * FROM child_cpu_leases WHERE lease_id = ?1")
        .map_err(map_database_error)?;
    let mut rows = statement
        .query(params![lease_id])
        .map_err(map_database_error)?;
    let row = rows.next().map_err(map_database_error)?.ok_or_else(|| {
        AppError::new(
            "broker-lease-unknown",
            format!("unknown child CPU lease {lease_id:?}"),
        )
    })?;
    child_lease_from_row(row)
}

fn child_lease_position(connection: &Connection, lease: &ChildLeaseRecord) -> Result<Option<u64>> {
    if lease.status != "waiting" {
        return Ok(None);
    }
    let count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM child_cpu_leases
             WHERE run_id = ?1 AND status = 'waiting' AND sequence <= ?2",
            params![lease.run_id, lease.sequence],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    u64::try_from(count).map(Some).map_err(|_| {
        AppError::new(
            "broker-lease-row-invalid",
            "child CPU lease queue position is invalid",
        )
    })
}

fn public_child_lease(lease: &ChildLeaseRecord, position: Option<u64>) -> Value {
    json!({
        "lease_id": lease.lease_id,
        "run_id": lease.run_id,
        "status": lease.status,
        "requested": lease.requested,
        "minimum": lease.minimum,
        "granted": lease.granted,
        "full": lease.granted > 0 && lease.granted == lease.requested,
        "owner_pid": lease.owner_pid,
        "created_at": lease.created_at,
        "acquired_at": lease.acquired_at,
        "finished_at": lease.finished_at,
        "position": position,
    })
}

pub fn validate_child_cpu_leases(connection: &Connection) -> Result<()> {
    let leases = load_child_leases(connection)?;
    let mut active_by_run: BTreeMap<String, u64> = BTreeMap::new();
    for lease in &leases {
        let parent = load_run(connection, &lease.run_id)?;
        let budget = parent.resources.get("cpu").copied().ok_or_else(|| {
            AppError::new(
                "broker-lease-row-invalid",
                format!(
                    "child CPU lease {} has a parent without a CPU budget",
                    lease.lease_id
                ),
            )
        })?;
        if lease.minimum > budget {
            return Err(AppError::new(
                "broker-lease-row-invalid",
                format!(
                    "child CPU lease {} exceeds its parent budget",
                    lease.lease_id
                ),
            ));
        }
        if lease.status == "active" {
            let used = active_by_run.entry(lease.run_id.clone()).or_default();
            *used = used.checked_add(lease.granted).ok_or_else(|| {
                AppError::new(
                    "broker-lease-row-invalid",
                    "child CPU lease allocation overflowed",
                )
            })?;
            if *used > budget {
                return Err(AppError::new(
                    "broker-lease-row-invalid",
                    format!(
                        "active child CPU leases exceed parent {} budget",
                        lease.run_id
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Record an overflow executor's stage report for the placed run it carries.
///
/// Only a live descendant of the run's admitted worker may report, and only while the run
/// is running, placed, and not being stopped: a report then cannot outlive the attempt it
/// describes.  The first report of each stage wins.
pub fn report_overflow_stage(paths: &Paths, request: &OverflowStageRequest) -> Result<Value> {
    let owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let run = load_run(&connection, &request.run_id)?;
    let pool = verified_overflow_executor(&connection, &owner, &run, request)?;
    let now = crate::overflow::clock(&connection, &paths.state_dir)?;
    let at = if request.stage == "command-finished" {
        if request.shape.is_some() {
            return Err(AppError::new(
                "broker-overflow-stage-invalid",
                "shape cannot be changed on command-finished",
            ));
        }
        crate::overflow_memory::record_finished(&connection, &run, &pool, request, &now)?
    } else {
        if request.exit_status.is_some() {
            return Err(AppError::new(
                "broker-overflow-stage-invalid",
                "exit status requires command-finished",
            ));
        }
        crate::overflow::record_stage_with_shape(
            &connection,
            &run,
            &pool,
            &request.stage,
            request.shape.as_deref(),
            &now,
        )?
    };
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(json!({"run_id": run.run_id, "stage": request.stage, "at": at}))
}

fn verified_overflow_executor(
    connection: &Connection,
    owner: &OwnerInfo,
    run: &RunRecord,
    request: &OverflowStageRequest,
) -> Result<Pool> {
    let pool = crate::overflow::live_placements(connection)?
        .get(&run.run_id)
        .and_then(|name| owner.overflow_pools.iter().find(|pool| pool.name == *name))
        .cloned();
    let admitted = run.status == "running"
        && !run.cancel_requested
        && pool.is_some()
        && run.worker_pid.is_some()
        && run.worker_start_token.is_some()
        && same_worker_process(run.worker_pid, run.worker_start_token.as_deref())
        && same_process(request.owner_pid, &request.owner_start_token)
        && is_descendant_process(
            request.owner_pid,
            &request.owner_start_token,
            run.worker_pid.unwrap(),
            run.worker_start_token.as_deref().unwrap(),
        );
    if !admitted {
        return Err(AppError::new(
            "broker-overflow-stage-refused",
            format!(
                "caller is not a live descendant of placed run {} while it runs",
                request.run_id
            ),
        ));
    }
    Ok(pool.unwrap())
}

/// Record a local-image executor's stage report (`prepared`, `enter`, or `unavailable`) for the run it carries.
pub fn report_local_image_stage(
    paths: &Paths,
    request: &crate::local_image::LocalImageStageRequest,
) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let run = load_run(&connection, &request.run_id)?;
    let local_image = crate::local_image::load(&connection, &run.run_id)?;
    let admitted = run.status == "running"
        && !run.cancel_requested
        && local_image.is_some()
        && run.worker_pid.is_some()
        && run.worker_start_token.is_some()
        && same_worker_process(run.worker_pid, run.worker_start_token.as_deref())
        && same_process(request.owner_pid, &request.owner_start_token)
        && is_descendant_process(
            request.owner_pid,
            &request.owner_start_token,
            run.worker_pid.unwrap(),
            run.worker_start_token.as_deref().unwrap(),
        );
    if !admitted {
        return Err(AppError::new(
            "broker-local-image-stage-refused",
            format!(
                "caller is not a live descendant of local-image run {} while it runs",
                request.run_id
            ),
        ));
    }
    let target_run_ids: Vec<String> =
        if run.kind == "land" && land_batch_schema_present(&connection)? {
            connection
                .query_row(
                    "SELECT slice_member_ids_json FROM land_batch_slices WHERE leader_run_id = ?1",
                    params![run.run_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(map_database_error)?
                .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
                .filter(|ids| !ids.is_empty())
                .unwrap_or_else(|| vec![run.run_id.clone()])
        } else {
            vec![run.run_id.clone()]
        };
    let timestamp = now(&connection)?;
    let mut at = timestamp.clone();
    for target_id in &target_run_ids {
        at = crate::local_image::record_stage(&connection, target_id, request, &timestamp)?;
    }
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(json!({"run_id": run.run_id, "stage": request.stage, "at": at}))
}

pub fn request_child_cpu_lease(paths: &Paths, request: &ChildLeaseRequest) -> Result<Value> {
    let _owner = owner_info(paths)?;
    if !identifier_valid(&request.lease_id)
        || !identifier_valid(&request.run_id)
        || request.requested == 0
        || request.requested > i64::MAX as u64
        || request.minimum == 0
        || request.minimum > request.requested
        || request.owner_start_token.is_empty()
    {
        return Err(AppError::new(
            "broker-lease-request-invalid",
            "child CPU lease request is invalid",
        ));
    }
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let parent = load_run(&connection, &request.run_id)?;
    let admitted = parent.status == "running"
        && !parent.cancel_requested
        && parent.worker_pid.is_some()
        && parent.worker_start_token.is_some()
        && same_worker_process(parent.worker_pid, parent.worker_start_token.as_deref())
        && same_process(request.owner_pid, &request.owner_start_token)
        && is_descendant_process(
            request.owner_pid,
            &request.owner_start_token,
            parent.worker_pid.unwrap(),
            parent.worker_start_token.as_deref().unwrap(),
        );
    if !admitted {
        return Err(AppError::new(
            "broker-lease-parent-invalid",
            format!(
                "caller is not a live descendant of admitted run {}",
                request.run_id
            ),
        ));
    }
    let budget = parent.resources.get("cpu").copied().ok_or_else(|| {
        AppError::new(
            "broker-lease-budget-missing",
            format!("parent run {} has no 'cpu' resource budget", request.run_id),
        )
    })?;
    if request.minimum > budget {
        return Err(AppError::new(
            "broker-lease-budget-exceeded",
            format!(
                "child CPU lease minimum {} exceeds parent budget {budget}",
                request.minimum
            ),
        ));
    }
    connection
        .execute(
            "INSERT INTO child_cpu_leases (
                lease_id, run_id, status, requested, minimum, owner_pid,
                owner_start_token, created_at
             ) VALUES (?1, ?2, 'waiting', ?3, ?4, ?5, ?6, ?7)",
            params![
                request.lease_id,
                request.run_id,
                request.requested as i64,
                request.minimum as i64,
                i64::from(request.owner_pid),
                request.owner_start_token,
                now(&connection)?,
            ],
        )
        .map_err(|error| {
            if matches!(error, rusqlite::Error::SqliteFailure(_, _)) {
                AppError::new(
                    "broker-lease-exists",
                    format!("child CPU lease {} already exists", request.lease_id),
                )
            } else {
                map_database_error(error)
            }
        })?;
    set_metadata(&connection, "last_activity", &now(&connection)?)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    let lease = load_child_lease(&connection, &request.lease_id)?;
    let position = child_lease_position(&connection, &lease)?;
    Ok(public_child_lease(&lease, position))
}

pub fn child_cpu_lease_status(paths: &Paths, lease_id: &str) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    let lease = load_child_lease(&connection, lease_id)?;
    let position = child_lease_position(&connection, &lease)?;
    Ok(public_child_lease(&lease, position))
}

pub fn child_cpu_leases(
    paths: &Paths,
    run_id: Option<&str>,
    include_terminal: bool,
) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    if let Some(run_id) = run_id {
        load_run(&connection, run_id)?;
    }
    let leases = load_child_leases(&connection)?;
    let mut waiting_positions: BTreeMap<String, u64> = BTreeMap::new();
    let selected = leases
        .iter()
        .filter(|lease| run_id.is_none_or(|selected| lease.run_id == selected))
        .filter(|lease| include_terminal || matches!(lease.status.as_str(), "waiting" | "active"))
        .map(|lease| {
            let position = if lease.status == "waiting" {
                let value = waiting_positions.entry(lease.run_id.clone()).or_default();
                *value += 1;
                Some(*value)
            } else {
                None
            };
            public_child_lease(lease, position)
        })
        .collect::<Vec<_>>();
    Ok(Value::Array(selected))
}

pub fn finish_child_cpu_lease(
    paths: &Paths,
    request: &ChildLeaseOwnerRequest,
    status: &str,
) -> Result<Value> {
    if !matches!(status, "released" | "cancelled") {
        return Err(AppError::new(
            "broker-lease-request-invalid",
            "child CPU lease terminal status is invalid",
        ));
    }
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let lease = load_child_lease(&connection, &request.lease_id)?;
    if lease.owner_pid != request.owner_pid
        || lease.owner_start_token != request.owner_start_token
        || !same_process(request.owner_pid, &request.owner_start_token)
    {
        return Err(AppError::new(
            "broker-lease-owner-mismatch",
            format!("caller does not own child CPU lease {}", request.lease_id),
        ));
    }
    if matches!(lease.status.as_str(), "waiting" | "active") {
        connection
            .execute(
                "UPDATE child_cpu_leases SET status = ?1, finished_at = ?2
                 WHERE lease_id = ?3 AND status IN ('waiting', 'active')",
                params![status, now(&connection)?, request.lease_id],
            )
            .map_err(map_database_error)?;
    }
    set_metadata(&connection, "last_activity", &now(&connection)?)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    let lease = load_child_lease(&connection, &request.lease_id)?;
    Ok(public_child_lease(&lease, None))
}

pub fn maintain_child_cpu_leases(connection: &Connection) -> Result<()> {
    // Every step below acts on a waiting or active lease. Without one, skip the write lock
    // instead of taking it on every scheduling tick; a lease requested after this check is
    // maintained on the next tick.
    let live: bool = connection
        .query_row(
            "SELECT EXISTS(
                SELECT 1 FROM child_cpu_leases WHERE status IN ('waiting', 'active')
            )",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    if !live {
        return Ok(());
    }
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let result = (|| {
        let timestamp = now(connection)?;
        let leases = load_live_child_leases(connection)?;
        for lease in &leases {
            let parent = load_run(connection, &lease.run_id)?;
            let valid = parent.status == "running"
                && !parent.cancel_requested
                && parent.worker_pid.is_some()
                && parent.worker_start_token.is_some()
                && same_worker_process(parent.worker_pid, parent.worker_start_token.as_deref())
                && same_process(lease.owner_pid, &lease.owner_start_token)
                && is_descendant_process(
                    lease.owner_pid,
                    &lease.owner_start_token,
                    parent.worker_pid.unwrap(),
                    parent.worker_start_token.as_deref().unwrap(),
                );
            if !valid {
                connection
                    .execute(
                        "UPDATE child_cpu_leases SET status = 'cancelled', finished_at = ?1
                         WHERE lease_id = ?2 AND status IN ('waiting', 'active')",
                        params![timestamp, lease.lease_id],
                    )
                    .map_err(map_database_error)?;
            }
        }

        let leases = load_live_child_leases(connection)?;
        let run_ids = leases
            .iter()
            .filter(|lease| matches!(lease.status.as_str(), "waiting" | "active"))
            .map(|lease| lease.run_id.clone())
            .collect::<BTreeSet<_>>();
        for run_id in run_ids {
            let parent = load_run(connection, &run_id)?;
            if parent.status != "running" || parent.cancel_requested {
                continue;
            }
            let budget = parent.resources.get("cpu").copied().ok_or_else(|| {
                AppError::new(
                    "broker-lease-row-invalid",
                    format!("parent run {run_id} has live child leases without a CPU budget"),
                )
            })?;
            let active = load_live_child_leases(connection)?
                .into_iter()
                .filter(|lease| lease.run_id == run_id && lease.status == "active")
                .collect::<Vec<_>>();
            let used = active.iter().try_fold(0_u64, |total, lease| {
                total.checked_add(lease.granted).ok_or_else(|| {
                    AppError::new(
                        "broker-lease-row-invalid",
                        "child CPU lease allocation overflowed",
                    )
                })
            })?;
            if used > budget {
                return Err(AppError::new(
                    "broker-lease-row-invalid",
                    format!("child CPU leases for {run_id} exceed the parent budget"),
                ));
            }
            let mut available = budget - used;
            let mut waiting = load_live_child_leases(connection)?
                .into_iter()
                .filter(|lease| lease.run_id == run_id && lease.status == "waiting")
                .collect::<Vec<_>>();
            while available > 0 && !waiting.is_empty() {
                let selected_index = if waiting[0].minimum <= available {
                    Some(0)
                } else if waiting[0].bypass_count >= 1 {
                    None
                } else {
                    waiting
                        .iter()
                        .enumerate()
                        .skip(1)
                        .find(|(_index, lease)| lease.minimum <= available)
                        .map(|(index, _lease)| index)
                };
                let Some(selected_index) = selected_index else {
                    break;
                };
                if selected_index > 0 {
                    connection
                        .execute(
                            "UPDATE child_cpu_leases SET bypass_count = bypass_count + 1
                             WHERE lease_id = ?1",
                            params![waiting[0].lease_id],
                        )
                        .map_err(map_database_error)?;
                    waiting[0].bypass_count += 1;
                }
                let selected = waiting.remove(selected_index);
                let granted = selected.requested.min(available);
                if granted < selected.minimum {
                    return Err(AppError::new(
                        "broker-lease-row-invalid",
                        "child CPU lease scheduler selected an impossible grant",
                    ));
                }
                connection
                    .execute(
                        "UPDATE child_cpu_leases SET status = 'active', granted = ?1,
                         acquired_at = ?2 WHERE lease_id = ?3 AND status = 'waiting'",
                        params![granted as i64, timestamp, selected.lease_id],
                    )
                    .map_err(map_database_error)?;
                available -= granted;
            }
        }
        Ok(())
    })();
    match result {
        Ok(()) => connection
            .execute_batch("COMMIT")
            .map_err(map_database_error),
        Err(error) => {
            let _ = connection.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

pub(crate) fn commit_sha_valid(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn identifier_valid(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_.:".contains(&byte))
}

fn validate_identifier(value: &str, subject: &str) -> Result<()> {
    if !identifier_valid(value) {
        return Err(AppError::new(
            "broker-submission-invalid",
            format!("{subject} has an invalid value"),
        ));
    }
    Ok(())
}

/// Whether a row may ever be placed in an overflow pool: the submitter allowed it, it is
/// not a retained merge.  Enforcing its claims becomes the pool executor's duty.
pub(crate) fn overflow_candidate(kind: &str, environment: &BTreeMap<String, String>) -> bool {
    crate::overflow::requested(environment) && kind != "merge"
}

pub(crate) fn validate_submit(request: &SubmitRequest, owner: &OwnerInfo) -> Result<()> {
    validate_submit_shape(request, owner)?;
    validate_placement(request, owner)
}

fn validate_submit_shape(request: &SubmitRequest, owner: &OwnerInfo) -> Result<()> {
    validate_identifier(&request.run_id, "run ID")?;
    validate_identifier(&request.repository_id, "repository ID")?;
    validate_identifier(&request.worktree_id, "worktree ID")?;
    if !matches!(request.kind.as_str(), "check" | "full" | "merge" | "land") {
        return Err(AppError::new(
            "broker-submission-invalid",
            "run kind is invalid",
        ));
    }
    if request.label.trim().is_empty()
        || request.repository.trim().is_empty()
        || request.branch.trim().is_empty()
        || request.command.is_empty()
        || request.resources.is_empty()
    {
        return Err(AppError::new(
            "broker-submission-invalid",
            "submission has an empty required field",
        ));
    }
    if request.command[0].is_empty()
        || request
            .command
            .iter()
            .any(|argument| argument.contains('\0'))
        || request.environment.iter().any(|(name, value)| {
            name.is_empty()
                || name.contains('=')
                || name.contains('\0')
                || value.contains('\0')
                || name == "AGCOORD_RUN_ID"
        })
    {
        return Err(AppError::new(
            "broker-submission-invalid",
            "submission command or environment is invalid",
        ));
    }
    let publication_valid = match request.kind.as_str() {
        "merge" | "land" => {
            request.publication_adapter.as_deref() == Some("github")
                && request
                    .publication_request
                    .as_ref()
                    .and_then(Value::as_u64)
                    .is_some_and(|number| number > 0 && number <= i64::MAX as u64)
        }
        _ => request.publication_adapter.is_none() && request.publication_request.is_none(),
    };
    if !publication_valid {
        return Err(AppError::new(
            "broker-submission-invalid",
            "publication metadata does not match the run kind",
        ));
    }
    if request.max_runtime.is_some() == (request.kind == "merge") {
        return Err(AppError::new(
            "broker-submission-invalid",
            "a check, a full gate, and a land have a maximum runtime, and a merge has none",
        ));
    }
    if request.kind != "merge" && request.gate_run_id.is_some() {
        return Err(AppError::new(
            "broker-submission-invalid",
            "only a merge submission may name a full-gate receipt",
        ));
    }
    if request.kind == "land" {
        let worker = request.environment.get("_AGCOORD_LAND_PYTHON");
        if worker.is_none_or(|path| !Path::new(path).is_absolute() || !Path::new(path).is_file()) {
            return Err(AppError::new(
                "broker-submission-invalid",
                "land submission requires an absolute existing Python worker",
            ));
        }
        if request
            .environment
            .get("_AGCOORD_LAND_TARGET_SYNC")
            .is_some_and(|value| !matches!(value.as_str(), "0" | "1"))
        {
            return Err(AppError::new(
                "broker-submission-invalid",
                "land target-sync setting must be 0 or 1",
            ));
        }
        if request
            .environment
            .get("_AGCOORD_LAND_REUSE_FULL")
            .is_some_and(|value| !matches!(value.as_str(), "0" | "1"))
        {
            return Err(AppError::new(
                "broker-submission-invalid",
                "land gate-reuse setting must be 0 or 1",
            ));
        }
        if request
            .environment
            .get("_AGCOORD_LAND_DEDUCTIVE_BISECT")
            .is_some_and(|value| !matches!(value.as_str(), "0" | "1"))
        {
            return Err(AppError::new(
                "broker-submission-invalid",
                "land deductive-bisect setting must be 0 or 1",
            ));
        }
        if request
            .environment
            .get("_AGCOORD_LAND_AVOID")
            .is_some_and(|value| !value.split(',').all(commit_sha_valid))
        {
            return Err(AppError::new(
                "broker-submission-invalid",
                "land avoided commits must be full lowercase hexadecimal SHAs",
            ));
        }
    }
    if let Some(raw_preflight) = request.environment.get(LAND_HOST_PREFLIGHT_COMMAND_ENV) {
        if request.kind != "land" {
            return Err(AppError::new(
                "broker-submission-invalid",
                "host preflight command is only supported for land submissions",
            ));
        }
        parse_host_preflight_command(raw_preflight, "broker-submission-invalid")?;
    }
    if request.local_image {
        if !matches!(request.kind.as_str(), "check" | "full" | "land") {
            return Err(AppError::new(
                "broker-submission-invalid",
                "--local-image is supported only for check, full, and land submissions",
            ));
        }
        // `owner_info` already maps an owner that predates `local_image_enter` to its userns
        // capability; a current owner's `local_image_enter` alone decides, so a host-managed
        // broker without a working installed `agcoord-image` refuses here.
        if !owner.local_image_enter {
            return Err(AppError::new(
                "local-image-userns-unavailable",
                "--local-image requires unprivileged user namespaces (capability 'userns') on the local runtime",
            ));
        }
        let executor_python = request.environment.get(crate::local_image::PYTHON_ENV);
        if executor_python
            .is_none_or(|path| !Path::new(path).is_absolute() || !Path::new(path).is_file())
        {
            return Err(AppError::new(
                "broker-submission-invalid",
                "local-image submission requires an absolute existing Python executor",
            ));
        }
        let contract = resource_contract(&request.resources, &owner.resource_bindings)?;
        if !contract_has_scratch(&contract) {
            return Err(AppError::new(
                "local-image-scratch-required",
                "--local-image requires a bounded scratch claim (tmpfs or project-quota) for /tmp",
            ));
        }
    }
    if !request.checkout.is_absolute() || !request.checkout.is_dir() {
        return Err(AppError::new(
            "broker-submission-invalid",
            "checkout must be an existing absolute directory",
        ));
    }
    if request.kind != "check"
        && !request.head_sha.as_ref().is_some_and(|head| {
            head.len() == 40
                && head
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        })
    {
        return Err(AppError::new(
            "broker-submission-invalid",
            "full, merge, and land submissions require a lowercase 40-character head",
        ));
    }
    if request
        .environment
        .get(crate::overflow::ELIGIBLE)
        .is_some_and(|value| value != "1")
    {
        return Err(AppError::new(
            "broker-submission-invalid",
            "overflow eligibility must be 1 when present",
        ));
    }
    if request
        .environment
        .get(crate::preempt::NO_PREEMPT_ENV)
        .is_some_and(|value| value != "1" || request.kind != "check")
    {
        return Err(AppError::new(
            "broker-submission-invalid",
            "only a check may opt out of preemption, and the setting must be 1",
        ));
    }
    crate::overflow::parse_local_environment(&request.environment)?;
    if parse_gate_environment(&request.environment)?.is_some()
        && !matches!(request.kind.as_str(), "full" | "land")
    {
        return Err(AppError::new(
            "broker-submission-invalid",
            "only a full or land gate takes a gate environment",
        ));
    }
    if parse_local_image_environment(&request.environment)?.is_some()
        && (!request.local_image || request.kind != "check")
    {
        return Err(AppError::new(
            "broker-submission-invalid",
            "local-image check environment is only valid for local-image check submissions",
        ));
    }
    let (allowed_runtimes, _) = crate::overflow::parse_placement_constraints(&request.environment)?;
    if let Some(allowed) = &allowed_runtimes {
        for runtime_name in allowed {
            let known = runtime_name == crate::overflow::LOCAL_RUNTIME
                || owner
                    .overflow_pools
                    .iter()
                    .any(|pool| &pool.name == runtime_name);
            if !known {
                return Err(AppError::new(
                    "broker-submission-invalid",
                    format!("unknown runtime {runtime_name}"),
                ));
            }
        }
        if !allowed.contains(crate::overflow::LOCAL_RUNTIME) {
            if request.local_image {
                return Err(AppError::new(
                    "local-image-placement-conflict",
                    "--local-image applies to local placement and conflicts with selecting only overflow runtimes",
                ));
            }
            if !overflow_candidate(&request.kind, &request.environment) {
                return Err(AppError::new(
                    "broker-submission-invalid",
                    "selecting only overflow runtimes requires overflow eligibility",
                ));
            }
        }
    }
    for (name, units) in &request.resources {
        validate_identifier(name, "resource name")?;
        if *units == 0 || *units > i64::MAX as u64 {
            return Err(AppError::new(
                "broker-resource-unavailable",
                format!("resource {name} exceeds the live broker capacity"),
            ));
        }
    }
    crate::cgroup::CgroupBackend::validate_tmpfs_claims(&crate::cgroup::CgroupRequest::new(
        &request.run_id,
        &request.resources,
        &owner.resource_bindings,
    ))?;
    Ok(())
}

fn validate_placement(request: &SubmitRequest, owner: &OwnerInfo) -> Result<()> {
    validate_claim_placement(
        &request.resources,
        &request.kind,
        &request.environment,
        request.local_image,
        owner,
    )
}

pub(crate) fn validate_claim_placement(
    resources: &BTreeMap<String, u64>,
    kind: &str,
    environment: &BTreeMap<String, String>,
    local_image: bool,
    owner: &OwnerInfo,
) -> Result<()> {
    validate_placement_claims(resources, resources, kind, environment, local_image, owner)
}

fn validate_placement_claims(
    resources: &BTreeMap<String, u64>,
    submitted: &BTreeMap<String, u64>,
    kind: &str,
    environment: &BTreeMap<String, String>,
    local_image: bool,
    owner: &OwnerInfo,
) -> Result<()> {
    let (allowed_runtimes, required_capabilities) =
        crate::overflow::parse_placement_constraints(environment)?;
    let mut allowed_candidates = Vec::new();
    let mut satisfiable = false;
    if allowed_runtimes
        .as_ref()
        .is_none_or(|allowed| allowed.contains(crate::overflow::LOCAL_RUNTIME))
    {
        let local_runtime = if local_image {
            crate::overflow::Runtime::local(
                owner.local_runtime.capacities.clone(),
                owner.local_image_capabilities.clone(),
            )
        } else {
            owner.local_runtime.clone()
        };
        if local_runtime.satisfies(resources, &required_capabilities) {
            satisfiable = true;
        }
        allowed_candidates.push((local_runtime.placement_pool(), resources.clone()));
    }
    // A pool whose whole daily budget is smaller than every eligible shape's worst-case
    // reservation can never place the claim, so it does not count as a runtime that may
    // hold it.
    let mut budget_refusals = Vec::new();
    if overflow_candidate(kind, environment) {
        for pool in &owner.overflow_pools {
            if allowed_runtimes
                .as_ref()
                .is_none_or(|allowed| allowed.contains(&pool.name))
            {
                let pool_resources = crate::overflow_memory::envelope(
                    resources,
                    submitted,
                    pool,
                    environment,
                    |name| {
                        owner
                            .resource_bindings
                            .get(name)
                            .map_or("generic", |b| b.kind.as_str())
                            .to_owned()
                    },
                );
                let placement_pool = pool.placement_pool();
                if placement_pool.satisfies(&pool_resources, &required_capabilities) {
                    match crate::overflow::budget_never_covers_for(
                        pool,
                        &pool_resources,
                        &required_capabilities,
                    ) {
                        Some(refusal) => budget_refusals.push(refusal),
                        None => satisfiable = true,
                    }
                }
                allowed_candidates.push((placement_pool, pool_resources));
            }
        }
    }
    if !satisfiable {
        if !budget_refusals.is_empty() {
            return Err(AppError::new(
                "broker-resource-unavailable",
                budget_refusals.join("; "),
            ));
        }
        return Err(crate::placement::diagnose_unsatisfiable(
            &allowed_candidates,
            resources,
            &required_capabilities,
            local_image,
        ));
    }
    Ok(())
}

fn insert_request(
    connection: &Connection,
    request: &SubmitRequest,
    owner: &OwnerInfo,
    gate_run_id: Option<String>,
) -> Result<()> {
    let timestamp = now(connection)?;
    let contract = resource_contract(&request.resources, &owner.resource_bindings)?;
    let receipt = initial_receipt(&request.resources);
    connection
        .execute(
            "INSERT INTO runs (
                run_id, status, kind, phase, label, agent, repository_id, repository,
                worktree_id, checkout, branch, head_sha, barrier, resources_json,
                resource_contract_json, resource_receipt_json, resource_state_json,
                gate_run_id, publication_adapter, publication_request, caller_pid,
                command_json, environment_json, created_at, max_runtime
             ) VALUES (
                ?1, 'queued', ?2, 'queued', ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10,
                ?11, ?12, ?13, ?14, '{}', ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22
             )",
            params![
                request.run_id,
                request.kind,
                request.label.trim(),
                request.agent,
                request.repository_id,
                request.repository,
                request.worktree_id,
                request.checkout.to_string_lossy(),
                request.branch,
                request.head_sha,
                i64::from(matches!(request.kind.as_str(), "merge" | "land")),
                serde_json::to_string(&request.resources).unwrap(),
                serde_json::to_string(&contract).unwrap(),
                serde_json::to_string(&receipt).unwrap(),
                gate_run_id,
                request.publication_adapter,
                request
                    .publication_request
                    .as_ref()
                    .map(|value| serde_json::to_string(value).unwrap()),
                i64::from(request.caller_pid),
                serde_json::to_string(&request.command).unwrap(),
                serde_json::to_string(&request.environment).unwrap(),
                timestamp,
                request.max_runtime.map(|seconds| seconds as i64),
            ],
        )
        .map_err(map_database_error)?;
    if request.local_image {
        crate::local_image::record_requested(connection, &request.run_id)?;
    }
    crate::overflow::record_placement_scope(
        connection,
        &request.run_id,
        &request.kind,
        &request.environment,
    )
}

pub(crate) fn insert_check(
    connection: &Connection,
    request: &SubmitRequest,
    owner: &OwnerInfo,
) -> Result<()> {
    if request.kind != "check" {
        return Err(AppError::new(
            "broker-submission-invalid",
            "recovery proof must be a check",
        ));
    }
    let (effective, decision) =
        crate::claims::recommend(connection, request, &owner.resource_bindings)?;
    insert_request(connection, &effective, owner, None)?;
    crate::claims::insert(connection, &request.run_id, &decision)
}

pub fn submit(paths: &Paths, request: &SubmitRequest) -> Result<Value> {
    let owner = owner_info(paths)?;
    validate_submit_shape(request, &owner)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    if maintenance_record(&connection)?.is_some() {
        return Err(AppError::new(
            "broker-draining",
            "coordinator is draining; new submissions are refused",
        ));
    }
    if connection
        .query_row(
            "SELECT 1 FROM runs WHERE run_id = ?1",
            params![request.run_id],
            |_| Ok(()),
        )
        .optional()
        .map_err(map_database_error)?
        .is_some()
    {
        return Err(AppError::new(
            "broker-run-exists",
            format!("run {} already exists", request.run_id),
        ));
    }
    let (effective_request, decision) =
        crate::claims::recommend(&connection, request, &owner.resource_bindings)?;
    validate_placement_claims(
        &effective_request.resources,
        &request.resources,
        &request.kind,
        &request.environment,
        request.local_image,
        &owner,
    )?;
    let request = &effective_request;
    let mut selected_gate_run_id = request.gate_run_id.clone();
    if request.kind == "merge" {
        let floor: i64 = metadata(&connection, "native_gate_floor")?
            .ok_or_else(|| {
                AppError::new(
                    "broker-schema-invalid",
                    "native gate generation metadata is missing",
                )
            })?
            .parse()
            .map_err(|_| {
                AppError::new(
                    "broker-schema-invalid",
                    "native gate generation metadata is invalid",
                )
            })?;
        if selected_gate_run_id.is_none() {
            selected_gate_run_id = connection
                .query_row(
                    "SELECT run_id FROM runs
                     WHERE kind = 'full' AND status = 'passed' AND exit_status = 0
                       AND repository_id = ?1 AND branch = ?2 AND head_sha = ?3
                       AND sequence >= ?4
                     ORDER BY sequence DESC LIMIT 1",
                    params![
                        request.repository_id,
                        request.branch,
                        request.head_sha,
                        floor,
                    ],
                    |row| row.get(0),
                )
                .optional()
                .map_err(map_database_error)?;
        }
        let gate_run_id = selected_gate_run_id.as_deref().ok_or_else(|| {
            AppError::new(
                "broker-gate-required",
                "no passed full-gate receipt matches this repository, branch, and head",
            )
        })?;
        let gate = load_run(&connection, gate_run_id)?;
        if gate.sequence < floor {
            return Err(AppError::new(
                "stale-gate-verdict",
                "gate verdict predates the active native protocol generation",
            ));
        }
        if gate.kind != "full"
            || gate.status != "passed"
            || gate.exit_status != Some(0)
            || gate.repository_id != request.repository_id
            || gate.branch != request.branch
            || gate.head_sha != request.head_sha
        {
            return Err(AppError::new(
                "broker-gate-mismatch",
                "gate receipt does not match this repository, branch, and head",
            ));
        }
    }
    insert_request(&connection, request, &owner, selected_gate_run_id)?;
    crate::claims::insert(&connection, &request.run_id, &decision)?;
    set_metadata(&connection, "last_activity", &now(&connection)?)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(json!({"run_id": request.run_id}))
}

/// Append coordinator lines on their own line, reusing an identical tail after a retry.
pub fn append_run_log(paths: &Paths, run_id: &str, block: &str) -> Result<()> {
    append_log_block(paths, run_id, block, true)
}

fn append_log_block(
    paths: &Paths,
    run_id: &str,
    block: &str,
    report_tail_error: bool,
) -> Result<()> {
    let path = paths.logs.join(format!("{run_id}.log"));
    let mut log = OpenOptions::new()
        .create(true)
        .read(true)
        .append(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path)
        .map_err(|error| {
            AppError::new(
                "broker-log-open-failed",
                format!(
                    "cannot open the log of {run_id} at {}: {error}; its coordinator lines are not in it",
                    path.display()
                ),
            )
        })?;
    let tail = log.seek(SeekFrom::End(0)).and_then(|size| {
        let mut tail = vec![0_u8; (block.len() as u64 + 1).min(size) as usize];
        log.seek(SeekFrom::Start(size - tail.len() as u64))?;
        log.read_exact(&mut tail)?;
        Ok(tail)
    });
    let unterminated = match &tail {
        Ok(tail)
            if tail.ends_with(block.as_bytes())
                && (tail.len() == block.len() || tail[0] == b'\n') =>
        {
            return Ok(());
        }
        Ok(tail) => tail.last().is_some_and(|last| *last != b'\n'),
        Err(error) => {
            if report_tail_error {
                eprintln!(
                    "AGCoord: incident: cannot read the end of the log of {run_id} at {}: \
                     {error}; appending without checking for an earlier copy",
                    path.display()
                );
            }
            false
        }
    };
    // One append keeps coordinator lines together even while a worker is writing.
    let prefixed;
    let text = if unterminated {
        prefixed = format!("\n{block}");
        prefixed.as_str()
    } else {
        block
    };
    log.write_all(text.as_bytes()).map_err(|error| {
        AppError::new(
            "broker-log-write-failed",
            format!(
                "cannot append the coordinator lines of {run_id} to its log at {}: {error}",
                path.display()
            ),
        )
    })
}

fn cancellation_reason_line(reason: &str) -> String {
    format!(
        "AGCoord: cancellation requested: {}\n",
        reason.escape_debug()
    )
}

fn append_cancellation_reason(paths: &Paths, run_id: &str, reason: &str) -> Result<()> {
    validate_identifier(run_id, "run ID")?;
    append_run_log(paths, run_id, &cancellation_reason_line(reason))
        .map_err(|error| AppError::new("broker-cancellation-log-unavailable", error.message))
}

fn cancellation_reason_column_present(connection: &Connection, schema: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runs', ?1) WHERE name = 'cancellation_reason')",
            params![schema],
            |row| row.get(0),
        )
        .map_err(map_database_error)
}

/// Add the nullable field lazily under an immediate writer lock.
fn ensure_cancellation_reason_column(connection: &Connection) -> Result<()> {
    if cancellation_reason_column_present(connection, "main")? {
        return Ok(());
    }
    with_immediate_transaction(connection, "cancellation_reason_upgrade", |connection| {
        if !cancellation_reason_column_present(connection, "main")? {
            connection
                .execute_batch("ALTER TABLE runs ADD COLUMN cancellation_reason TEXT")
                .map_err(map_database_error)?;
        }
        Ok(())
    })
}

fn record_cancellation_reason(connection: &Connection, run_id: &str, reason: &str) -> Result<()> {
    connection
        .execute(
            "UPDATE runs SET cancellation_reason = ?1 WHERE run_id = ?2",
            params![reason, run_id],
        )
        .map_err(map_database_error)?;
    Ok(())
}

fn cancel_queued_run(connection: &Connection, run_id: &str, timestamp: &str) -> Result<()> {
    connection
        .execute(
            "UPDATE runs SET status = 'cancelled', phase = 'complete', finished_at = ?1,
             exit_status = 130, cancel_requested = 1, cancel_requested_at = ?1,
             environment_json = '{}' WHERE run_id = ?2 AND status = 'queued'",
            params![timestamp, run_id],
        )
        .map_err(map_database_error)?;
    Ok(())
}

fn cancel_queued_for_drain(
    paths: &Paths,
    connection: &Connection,
    reason: &str,
) -> Result<Vec<String>> {
    // Admission and batch enrollment also take the immediate writer lock and recheck status.
    let ids = connection
        .prepare("SELECT run_id FROM runs WHERE status = 'queued' ORDER BY sequence")
        .map_err(map_database_error)?
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(map_database_error)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(map_database_error)?;
    if !ids.is_empty() {
        ensure_cancellation_reason_column(connection)?;
        let timestamp = now(connection)?;
        for run_id in &ids {
            cancel_queued_run(connection, run_id, &timestamp)?;
            record_cancellation_reason(connection, run_id, reason)?;
            append_cancellation_reason(paths, run_id, reason)?;
        }
    }
    Ok(ids)
}

pub fn cancel(
    paths: &Paths,
    run_id: &str,
    reason: Option<&str>,
    crash_after_commit: bool,
) -> Result<Value> {
    let reason = reason.map(str::trim);
    if reason.is_some_and(|reason| {
        reason.is_empty()
            || reason.chars().count() > MAX_MAINTENANCE_REASON
            || reason.contains('\0')
    }) {
        return Err(AppError::new(
            "broker-cancellation-reason-invalid",
            format!("cancellation reason must be 1 to {MAX_MAINTENANCE_REASON} characters"),
        ));
    }
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let run = load_run(&connection, run_id)?;
    if is_terminal(&run.status) {
        return Err(AppError::new(
            "broker-run-terminal",
            format!("run {run_id} is already {}", run.status),
        ));
    }
    if run.status == "running"
        && (run.kind == "merge" || (run.kind == "land" && run.phase == "publishing"))
    {
        return Err(AppError::new(
            "broker-publication-authoritative",
            "publication is authoritative and cannot be cancelled",
        ));
    }
    let timestamp = now(&connection)?;
    if run.status == "queued" {
        cancel_queued_run(&connection, run_id, &timestamp)?;
    } else {
        // A preemption, a runtime limit, or a pre-start overflow timeout may already be
        // stopping this row.
        // Its caller's cancellation wins: the row ends cancelled instead of returning to
        // the queue.
        connection
            .execute(
                "UPDATE runs SET cancel_requested = 1, cancel_requested_at = ?1,
                     failure_reason = CASE WHEN failure_reason IN (?2, ?3, ?4, ?5) THEN NULL
                                           ELSE failure_reason END
                 WHERE run_id = ?6",
                params![
                    timestamp,
                    crate::preempt::PREEMPTED,
                    crate::overflow::RUNTIME_EXCEEDED,
                    crate::overflow::START_WAIT_EXCEEDED,
                    crate::runtime_limit::RUNTIME_EXCEEDED,
                    run_id,
                ],
            )
            .map_err(map_database_error)?;
        crate::preempt::caller_cancelled(&connection, run_id)?;
    }
    if let Some(reason) = reason {
        ensure_cancellation_reason_column(&connection)?;
        record_cancellation_reason(&connection, run_id, reason)?;
        // A batch member writes its notice after the leader's log has been copied.
        // Writing it now would expose an offset that the final copy could invalidate.
        if run.kind != "land" || !is_active_batch_follower(&connection, run_id)? {
            append_cancellation_reason(paths, run_id, reason)?;
        }
    }
    // The receipt describes this cancellation even if a second operator cancels the running row.
    let receipt = status_in_transaction(paths, &connection, run_id)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    if crash_after_commit {
        std::process::exit(86);
    }
    Ok(receipt)
}

/// Move one queued run ahead of every queued run that was not promoted before it.
///
/// Only the order in which waiting rows are considered changes.  Nothing running is touched,
/// and a promoted row still waits for its lane, its worktree, active barriers, and capacity.
/// Promoting a row that is already promoted changes nothing, so a repeated request never
/// moves a row behind or ahead of other promoted rows.
pub fn promote(paths: &Paths, run_id: &str) -> Result<Value> {
    if !owner_info(paths)?.queue_promotion {
        // An older owner would keep scheduling by submission order and never say so.
        return Err(AppError::new(
            "broker-promotion-unsupported",
            "the running broker does not support queue promotion; upgrade it first",
        ));
    }
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let run = load_run(&connection, run_id)?;
    if run.status != "queued" {
        return Err(AppError::new(
            "broker-run-not-queued",
            format!(
                "run {run_id} is {}; only a queued run can be promoted",
                run.status
            ),
        ));
    }
    if run.promoted_seq.is_none() {
        connection
            .execute(
                "UPDATE runs SET promoted_at = ?1,
                     promoted_seq = (SELECT COALESCE(MAX(promoted_seq), 0) + 1 FROM runs
                                     WHERE promoted_seq IS NOT NULL)
                 WHERE run_id = ?2",
                params![now(&connection)?, run_id],
            )
            .map_err(map_database_error)?;
    }
    let receipt = status_in_transaction(paths, &connection, run_id)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(receipt)
}

pub fn clear(paths: &Paths) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    if maintenance_record(&connection)?.is_some() {
        return Err(AppError::new(
            "broker-draining",
            "cannot clear history while the coordinator is draining",
        ));
    }
    let live: Vec<String> = {
        let mut statement = connection
            .prepare(
                "SELECT run_id FROM runs WHERE status IN ('queued', 'running') ORDER BY sequence",
            )
            .map_err(map_database_error)?;
        statement
            .query_map([], |row| row.get(0))
            .map_err(map_database_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(map_database_error)?
    };
    if !live.is_empty() {
        return Err(AppError::new(
            "broker-clear-live-work",
            format!(
                "cannot clear history while work is queued or running: {}",
                live.join(", ")
            ),
        ));
    }
    let terminal: Vec<String> = {
        let mut statement = connection
            .prepare(
                "SELECT run_id FROM runs WHERE status IN
                 ('passed', 'failed', 'cancelled', 'interrupted') ORDER BY sequence",
            )
            .map_err(map_database_error)?;
        statement
            .query_map([], |row| row.get(0))
            .map_err(map_database_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(map_database_error)?
    };
    for run_id in &terminal {
        let path = paths.logs.join(format!("{run_id}.log"));
        if let Err(error) = fs::remove_file(&path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            return Err(AppError::new(
                "broker-clear-failed",
                format!("cannot remove gate log for {run_id}: {error}"),
            ));
        }
    }
    connection
        .execute(
            "DELETE FROM runs WHERE status IN
             ('passed', 'failed', 'cancelled', 'interrupted')",
            [],
        )
        .map_err(map_database_error)?;
    crate::preempt::forget_cleared(&connection)?;
    crate::overflow::forget_cleared(&connection)?;
    crate::local_image::forget_cleared(&connection)?;
    forget_cleared_land_host_preflight(&connection)?;
    set_metadata(&connection, "last_activity", &now(&connection)?)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(json!({"cleared": terminal.len()}))
}

pub fn reset_pool(paths: &Paths, pool_name: &str) -> Result<Value> {
    let selected = pool_name.trim();
    validate_identifier(selected, "overflow pool name")?;
    match owner_info(paths) {
        Ok(_) => {}
        Err(error) if error.code == "broker-not-running" => {}
        Err(error) => return Err(error),
    }
    let connection = open_protocol5(paths)?;
    let maintenance = maintenance_record(&connection)?;
    let owner = match owner_info(paths) {
        Ok(owner) => Some(owner),
        Err(error) if error.code == "broker-not-running" => None,
        Err(error) => return Err(error),
    };
    if owner.is_none() && maintenance.is_none() {
        return Err(AppError::new(
            "broker-not-running",
            "no native broker owns this state directory",
        ));
    }
    let configured = match &owner {
        Some(owner) => owner.overflow_pools.clone(),
        None => crate::overflow::load_pools(&paths.state_dir)?,
    };
    if !configured.iter().any(|pool| pool.name == selected) {
        return Err(AppError::new(
            "broker-pool-unknown",
            format!("unknown overflow pool {selected}"),
        ));
    }
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let reset = (|| -> Result<bool> {
        let was_unavailable = crate::overflow::reset_pool_state(
            &connection,
            selected,
            &crate::overflow::clock(&connection, &paths.state_dir)?,
        )?;
        set_metadata(&connection, "last_activity", &now(&connection)?)?;
        Ok(was_unavailable)
    })();
    match reset {
        Ok(was_unavailable) => {
            connection
                .execute_batch("COMMIT")
                .map_err(map_database_error)?;
            Ok(json!({
                "pool": selected,
                "available": true,
                "reset": was_unavailable,
            }))
        }
        Err(error) => {
            let _ = connection.execute_batch("ROLLBACK");
            Err(error)
        }
    }
}

/// Whether a resource contract declares a bounded tmpfs or project-quota scratch provider.
fn contract_has_scratch(contract: &Value) -> bool {
    contract.as_object().is_some_and(|entries| {
        entries.values().any(|entry| {
            entry.get("mode").and_then(Value::as_str) != Some("admission-only")
                && (entry.get("kind").and_then(Value::as_str) == Some("tmpfs")
                    || entry.get("backend").and_then(Value::as_str)
                        == Some(crate::project_quota::PROJECT_QUOTA_BACKEND))
        })
    })
}

/// Whether the run declared a tmpfs or project-quota scratch provider, in which case the
/// recorded worker is the coordinator's launcher and the command is its direct child.
fn scratch_policy_declared(run: &RunRecord) -> bool {
    contract_has_scratch(&run.resource_contract)
}

/// Whether `pid`, proven by `token`, is this run's admitted worker as the command sees it:
/// the recorded worker itself, or — under a scratch policy — the live direct child of the
/// live recorded launcher.
fn admitted_worker_presents(run: &RunRecord, pid: u32, token: &str) -> bool {
    if run.worker_pid == Some(pid) {
        return run.worker_start_token.as_deref() == Some(token)
            && same_worker_process(Some(pid), Some(token));
    }
    let (Some(recorded), Some(recorded_token)) =
        (run.worker_pid, run.worker_start_token.as_deref())
    else {
        return false;
    };
    scratch_policy_declared(run) && direct_child_of(pid, token, recorded, recorded_token)
}

pub fn verify_admission(paths: &Paths, request: &AdmissionRequest) -> Result<Value> {
    let _owner = owner_info(paths)?;
    if !matches!(request.kind.as_str(), "full" | "merge" | "land") {
        return Err(AppError::new(
            "broker-admission-invalid",
            "broker admission kind must be full, merge, or land",
        ));
    }
    let connection = open_protocol5(paths)?;
    let run = load_run(&connection, &request.run_id)?;
    let slice_head: Option<String> = if run.kind == "land" {
        connection
            .query_row(
                "SELECT gating_head_sha FROM land_batch_slices WHERE leader_run_id = ?1",
                params![run.run_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(map_database_error)?
    } else {
        None
    };
    let matches = run.status == "running"
        && run.kind == request.kind
        && run.checkout == request.checkout
        && slice_head.as_deref().or(run.head_sha.as_deref()) == Some(&request.head_sha)
        && admitted_worker_presents(&run, request.worker_pid, &request.worker_start_token);
    if !matches {
        return Err(AppError::new(
            "broker-admission-mismatch",
            format!("run {:?} has no exact broker admission", request.run_id),
        ));
    }
    Ok(json!({"verified": true}))
}

pub fn advance_land_phase(paths: &Paths, request: &PhaseRequest) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let run = load_run(&connection, &request.run_id)?;
    if run.kind != "land" || run.status != "running" {
        return Err(AppError::new(
            "broker-land-phase-invalid",
            "only a running land may report a publication phase",
        ));
    }
    if !admitted_worker_presents(&run, request.worker_pid, &request.worker_start_token)
        || run.checkout != request.checkout
        || run.head_sha.as_deref() != Some(&request.head_sha)
    {
        return Err(AppError::new(
            "broker-land-identity-mismatch",
            "land phase reporter does not match the admitted worker, checkout, and head",
        ));
    }
    if run.cancel_requested {
        return Err(AppError::new(
            "broker-land-cancelled",
            "land cancellation committed before publication became authoritative",
        ));
    }
    apply_land_phase_update(
        &connection,
        &run,
        &request.phase,
        &request.head_sha,
        request.new_head_sha.as_ref(),
        request.gate_exit_status,
    )?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    status(paths, &request.run_id)
}

/// Authorize one land gate from a passed `full` receipt for the very same exact head.
///
/// The broker, not the worker, decides whether a receipt exists and records it, so a gate can
/// never be skipped on a claim the durable record does not support.  A candidate must be a
/// passed `full` for the same repository, the same exact head the land reached after preflight,
/// and the same gate command; `check` rows are never eligible because they assert no clean head.
/// On a hit the row moves to `gating` with a zero gate status and names its source in
/// `gate_run_id`; on a miss nothing changes and the worker runs the gate.
pub fn reuse_gate(paths: &Paths, request: &ReuseRequest) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let run = load_run(&connection, &request.run_id)?;
    if !admitted_worker_presents(&run, request.worker_pid, &request.worker_start_token)
        || run.checkout != request.checkout
        || run.head_sha.as_deref() != Some(&request.head_sha)
    {
        return Err(AppError::new(
            "broker-land-identity-mismatch",
            "gate reuse requester does not match the admitted worker, checkout, and head",
        ));
    }
    let in_active_batch = land_batch_schema_present(&connection)?
        && connection
            .query_row(
                "SELECT 1 FROM land_batch_members WHERE member_run_id = ?1 AND active = 1",
                params![run.run_id],
                |_| Ok(()),
            )
            .optional()
            .map_err(map_database_error)?
            .is_some();
    let outcome = try_reuse_gate_for_run(
        paths,
        &connection,
        &run,
        in_active_batch,
        request.image_id.as_deref(),
    )?;
    if outcome["reused"] == true {
        connection
            .execute_batch("COMMIT")
            .map_err(map_database_error)?;
    }
    Ok(outcome)
}

pub fn report_land_result(paths: &Paths, request: &LandResultRequest) -> Result<Value> {
    if !(0..=255).contains(&request.exit_status) {
        return Err(AppError::new(
            "broker-land-result-invalid",
            "land result must be an exit status from 0 to 255",
        ));
    }
    if let Some(reason) = request.failure_reason.as_deref()
        && (reason != HOST_PREFLIGHT_FAILED || request.exit_status == 0)
    {
        return Err(AppError::new(
            "broker-land-result-invalid",
            "land result failure_reason may only be host-preflight-failed on a non-zero exit",
        ));
    }
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let run = load_run(&connection, &request.run_id)?;
    let identity_matches =
        admitted_worker_presents(&run, request.worker_pid, &request.worker_start_token);
    let phase_valid = (run.phase == "gating" && run.gate_exit_status.is_some())
        || (run.phase == "publishing" && run.gate_exit_status == Some(0))
        || run.phase == "preflight"
        || (run.phase == "gating"
            && request.failure_reason.as_deref() == Some(HOST_PREFLIGHT_FAILED));
    if run.kind != "land"
        || run.status != "running"
        || !identity_matches
        || run.reported_exit_status.is_some()
        || !phase_valid
    {
        return Err(AppError::new(
            "broker-land-result-invalid",
            "land result does not match one unreported admitted worker",
        ));
    }
    connection
        .execute(
            "UPDATE runs
             SET reported_exit_status = ?1,
                 failure_reason = COALESCE(failure_reason, ?2)
             WHERE run_id = ?3",
            params![request.exit_status, request.failure_reason, request.run_id],
        )
        .map_err(map_database_error)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(json!({"reported": true}))
}

fn land_batch_schema_present(connection: &Connection) -> Result<bool> {
    let count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master
             WHERE (type = 'table'
                    AND name IN (
                        'land_batch_members',
                        'land_batch_slices',
                        'land_batches',
                        'land_batch_entries',
                        'land_batch_steps'
                    ))
                OR (type = 'index'
                    AND name IN (
                        'land_batches_leader',
                        'land_batch_entries_member'
                    ))",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    if count != 7 {
        return Ok(false);
    }
    let has_max_size: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('land_batches') WHERE name = 'max_batch_size'",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    let has_attributed: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('land_batch_steps') WHERE name = 'attributed_json'",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    Ok(has_max_size == 1 && has_attributed == 1)
}

/// Clear any follower environment kept for a membership that can no longer be requeued.
///
/// An owner that ends a follower or its membership clears the copy in the same transaction;
/// one that predates that rule left it behind in an inactive row.
pub fn recover_land_batch_environments(connection: &Connection) -> Result<()> {
    if !land_batch_schema_present(connection)? {
        return Ok(());
    }
    connection
        .execute(
            "UPDATE land_batch_members SET original_environment_json = '{}'
             WHERE original_environment_json != '{}'
               AND (active = 0 OR member_run_id NOT IN
                    (SELECT run_id FROM runs WHERE status = 'running'))",
            [],
        )
        .map_err(map_database_error)?;
    Ok(())
}

/// Ensure the coordinator-private tables tracking active and historical land batches exist.
pub fn ensure_land_batch_schema(connection: &Connection) -> Result<()> {
    if land_batch_schema_present(connection)? {
        return Ok(());
    }
    with_immediate_transaction(connection, "land_batch_upgrade", |connection| {
        if land_batch_schema_present(connection)? {
            return Ok(());
        }
        connection
            .execute_batch(
                "CREATE TABLE IF NOT EXISTS land_batch_members (
                    leader_run_id TEXT NOT NULL,
                    member_run_id TEXT NOT NULL PRIMARY KEY,
                    position INTEGER NOT NULL,
                    active INTEGER NOT NULL DEFAULT 1,
                    original_checkout TEXT NOT NULL,
                    original_environment_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS land_batch_slices (
                    leader_run_id TEXT PRIMARY KEY,
                    gating_head_sha TEXT NOT NULL,
                    slice_member_ids_json TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS land_batches (
                    batch_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    leader_run_id TEXT NOT NULL,
                    target_branch TEXT,
                    max_batch_size INTEGER,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS land_batches_leader
                    ON land_batches(leader_run_id, batch_id);
                CREATE TABLE IF NOT EXISTS land_batch_entries (
                    batch_id INTEGER NOT NULL REFERENCES land_batches(batch_id) ON DELETE CASCADE,
                    position INTEGER NOT NULL,
                    member_run_id TEXT NOT NULL,
                    branch TEXT NOT NULL,
                    head_sha TEXT NOT NULL,
                    publication_adapter TEXT,
                    publication_request TEXT,
                    requeued INTEGER NOT NULL DEFAULT 0,
                    final_status TEXT,
                    final_failure_reason TEXT,
                    PRIMARY KEY (batch_id, position),
                    UNIQUE (batch_id, member_run_id)
                );
                CREATE INDEX IF NOT EXISTS land_batch_entries_member
                    ON land_batch_entries(member_run_id, batch_id);
                CREATE TABLE IF NOT EXISTS land_batch_steps (
                    batch_id INTEGER NOT NULL REFERENCES land_batches(batch_id) ON DELETE CASCADE,
                    step INTEGER NOT NULL,
                    member_run_ids_json TEXT NOT NULL,
                    gated_member_ids_json TEXT NOT NULL,
                    dropped_json TEXT NOT NULL DEFAULT '[]',
                    attributed_json TEXT NOT NULL DEFAULT '[]',
                    base_sha TEXT,
                    gating_head_sha TEXT,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    gate_reused_from TEXT,
                    gate_exit_status INTEGER,
                    outcome TEXT NOT NULL,
                    split_left_count INTEGER,
                    split_right_count INTEGER,
                    published_sha TEXT,
                    PRIMARY KEY (batch_id, step)
                );",
            )
            .map_err(map_database_error)?;
        let has_max_size: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('land_batches') WHERE name = 'max_batch_size'",
                [],
                |row| row.get(0),
            )
            .map_err(map_database_error)?;
        if has_max_size == 0 {
            connection
                .execute_batch("ALTER TABLE land_batches ADD COLUMN max_batch_size INTEGER;")
                .map_err(map_database_error)?;
        }
        let has_attributed: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('land_batch_steps') WHERE name = 'attributed_json'",
                [],
                |row| row.get(0),
            )
            .map_err(map_database_error)?;
        if has_attributed == 0 {
            connection
                .execute_batch(
                    "ALTER TABLE land_batch_steps ADD COLUMN attributed_json TEXT NOT NULL DEFAULT '[]';",
                )
                .map_err(map_database_error)?;
        }
        Ok(())
    })
}

fn load_batch_view(connection: &Connection, batch_id: i64) -> Result<(String, Value)> {
    let (leader_run_id, target_branch, max_batch_size): (String, Option<String>, Option<i64>) =
        connection
            .query_row(
                "SELECT leader_run_id, target_branch, max_batch_size
                 FROM land_batches WHERE batch_id = ?1",
                params![batch_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(map_database_error)?;
    let mut member_stmt = connection
        .prepare(
            "SELECT e.position, e.member_run_id, e.branch, e.head_sha,
                    e.publication_adapter, e.publication_request,
                    e.requeued, e.final_status, e.final_failure_reason,
                    r.status, r.failure_reason
             FROM land_batch_entries e
             LEFT JOIN runs r ON r.run_id = e.member_run_id
             WHERE e.batch_id = ?1
             ORDER BY e.position",
        )
        .map_err(map_database_error)?;
    let mut member_rows = member_stmt
        .query(params![batch_id])
        .map_err(map_database_error)?;
    let mut members = Vec::new();
    while let Some(row) = member_rows.next().map_err(map_database_error)? {
        let position: i64 = row.get(0).map_err(map_database_error)?;
        let member_run_id: String = row.get(1).map_err(map_database_error)?;
        let branch: String = row.get(2).map_err(map_database_error)?;
        let head_sha: String = row.get(3).map_err(map_database_error)?;
        let pub_adapter: Option<String> = row.get(4).map_err(map_database_error)?;
        let pub_request_raw: Option<String> = row.get(5).map_err(map_database_error)?;
        let requeued: i64 = row.get(6).map_err(map_database_error)?;
        let final_status: Option<String> = row.get(7).map_err(map_database_error)?;
        let final_failure: Option<String> = row.get(8).map_err(map_database_error)?;
        let live_status: Option<String> = row.get(9).map_err(map_database_error)?;
        let live_failure: Option<String> = row.get(10).map_err(map_database_error)?;
        let pub_request: Value = match pub_request_raw {
            Some(raw) => parse_json(raw, &member_run_id, "batch publication request")?,
            None => Value::Null,
        };
        let publication = pub_adapter.map(|adapter| {
            json!({
                "adapter": adapter,
                "request": pub_request,
            })
        });
        let (status, failure_reason) = if requeued != 0 {
            ("requeued".to_owned(), None)
        } else if let Some(status) = final_status {
            (status, final_failure)
        } else {
            (
                live_status.unwrap_or_else(|| "unknown".to_owned()),
                live_failure,
            )
        };
        members.push(json!({
            "position": position,
            "run_id": member_run_id,
            "branch": branch,
            "head_sha": head_sha,
            "publication": publication,
            "status": status,
            "failure_reason": failure_reason,
        }));
    }

    let mut step_stmt = connection
        .prepare(
            "SELECT step, member_run_ids_json, gated_member_ids_json, dropped_json,
                    attributed_json, base_sha, gating_head_sha, started_at, finished_at,
                    gate_reused_from, gate_exit_status, outcome,
                    split_left_count, split_right_count, published_sha
             FROM land_batch_steps
             WHERE batch_id = ?1
             ORDER BY step",
        )
        .map_err(map_database_error)?;
    let mut step_rows = step_stmt
        .query(params![batch_id])
        .map_err(map_database_error)?;
    let mut steps = Vec::new();
    while let Some(row) = step_rows.next().map_err(map_database_error)? {
        let step: i64 = row.get(0).map_err(map_database_error)?;
        let member_ids_raw: String = row.get(1).map_err(map_database_error)?;
        let gated_ids_raw: String = row.get(2).map_err(map_database_error)?;
        let dropped_raw: String = row.get(3).map_err(map_database_error)?;
        let attributed_raw: String = row.get(4).map_err(map_database_error)?;
        let base_sha: Option<String> = row.get(5).map_err(map_database_error)?;
        let gating_head_sha: Option<String> = row.get(6).map_err(map_database_error)?;
        let started_at: String = row.get(7).map_err(map_database_error)?;
        let finished_at: Option<String> = row.get(8).map_err(map_database_error)?;
        let gate_reused_from: Option<String> = row.get(9).map_err(map_database_error)?;
        let gate_exit_status: Option<i64> = row.get(10).map_err(map_database_error)?;
        let outcome: String = row.get(11).map_err(map_database_error)?;
        let split_left: Option<i64> = row.get(12).map_err(map_database_error)?;
        let split_right: Option<i64> = row.get(13).map_err(map_database_error)?;
        let published_sha: Option<String> = row.get(14).map_err(map_database_error)?;
        let member_run_ids: Vec<String> =
            parse_json(member_ids_raw, &leader_run_id, "batch step members")?;
        let gated_member_run_ids: Vec<String> =
            parse_json(gated_ids_raw, &leader_run_id, "batch step gated members")?;
        let dropped: Vec<Value> =
            parse_json(dropped_raw, &leader_run_id, "batch step dropped members")?;
        let attributed: Vec<Value> = parse_json(
            attributed_raw,
            &leader_run_id,
            "batch step attributed failures",
        )?;
        let split = match (split_left, split_right) {
            (Some(l), Some(r)) => json!([l, r]),
            _ => Value::Null,
        };
        steps.push(json!({
            "step": step,
            "member_run_ids": member_run_ids,
            "gated_member_run_ids": gated_member_run_ids,
            "dropped": dropped,
            "attributed": attributed,
            "base_sha": base_sha,
            "gating_head_sha": gating_head_sha,
            "started_at": started_at,
            "finished_at": finished_at,
            "gate_reused_from": gate_reused_from,
            "gate_exit_status": gate_exit_status,
            "outcome": outcome,
            "split": split,
            "published_sha": published_sha,
        }));
    }

    let base = json!({
        "leader_run_id": leader_run_id,
        "target_branch": target_branch,
        "max_batch_size": max_batch_size,
        "members": members,
        "steps": steps,
    });
    Ok((leader_run_id, base))
}

fn batch_for_run_cached(
    connection: &Connection,
    run: &RunRecord,
    cache: &mut BTreeMap<i64, (String, Value)>,
) -> Result<Value> {
    if run.kind != "land" {
        return Ok(Value::Null);
    }
    let batch_id: Option<i64> = connection
        .query_row(
            "SELECT batch_id FROM land_batch_entries
             WHERE member_run_id = ?1 AND requeued = 0
             ORDER BY batch_id DESC LIMIT 1",
            params![run.run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?;
    let Some(batch_id) = batch_id else {
        return Ok(Value::Null);
    };
    let (leader_run_id, base) = match cache.entry(batch_id) {
        std::collections::btree_map::Entry::Vacant(entry) => {
            entry.insert(load_batch_view(connection, batch_id)?)
        }
        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
    };
    let mut payload = base.clone();
    payload["role"] = json!(if run.run_id == *leader_run_id {
        "leader"
    } else {
        "follower"
    });
    Ok(payload)
}

fn batch_slice(connection: &Connection, run_id: &str) -> Result<Value> {
    let slice: Option<(String, String)> = connection.query_row(
        "SELECT gating_head_sha, slice_member_ids_json FROM land_batch_slices WHERE leader_run_id = ?1",
        params![run_id], |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional().map_err(map_database_error)?;
    let Some((head, raw)) = slice else {
        return Ok(Value::Null);
    };
    let ids: Vec<String> = serde_json::from_str(&raw)
        .map_err(|_| AppError::new("broker-row-invalid", "invalid batch slice members"))?;
    let mut members = Vec::new();
    for id in ids {
        let run = load_run(connection, &id)?;
        let original_checkout: String = connection.query_row(
            "SELECT original_checkout FROM land_batch_members WHERE leader_run_id = ?1 AND member_run_id = ?2",
            params![run_id, id], |row| row.get(0),
        ).map_err(map_database_error)?;
        let publication = run
            .publication_adapter
            .as_ref()
            .map(|adapter| json!({"adapter": adapter, "request": run.publication_request}));
        members.push(
            json!({"run_id": run.run_id, "branch": run.branch, "head_sha": run.head_sha,
            "original_checkout": original_checkout, "publication": publication}),
        );
    }
    Ok(json!({"gating_head_sha": head, "members": members}))
}

/// Active follower -> leader mapping for claimed land-batch members (excludes the leader).
pub fn active_batch_followers(connection: &Connection) -> Result<BTreeMap<String, String>> {
    if !land_batch_schema_present(connection)? {
        return Ok(BTreeMap::new());
    }
    let mut statement = connection
        .prepare(
            "SELECT member_run_id, leader_run_id
             FROM land_batch_members
             WHERE active = 1 AND member_run_id != leader_run_id",
        )
        .map_err(map_database_error)?;
    let mut rows = statement.query([]).map_err(map_database_error)?;
    let mut selected = BTreeMap::new();
    while let Some(row) = rows.next().map_err(map_database_error)? {
        selected.insert(
            row.get::<_, String>(0).map_err(map_database_error)?,
            row.get::<_, String>(1).map_err(map_database_error)?,
        );
    }
    Ok(selected)
}

fn is_active_batch_follower(connection: &Connection, run_id: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM land_batch_members
                           WHERE member_run_id = ?1 AND active = 1 AND member_run_id != leader_run_id)",
            params![run_id],
            |row| row.get(0),
        )
        .map_err(map_database_error)
}

/// Active member -> leader mapping for all active members of any running land batch.
pub fn active_batch_owners(connection: &Connection) -> Result<BTreeMap<String, String>> {
    if !land_batch_schema_present(connection)? {
        return Ok(BTreeMap::new());
    }
    let mut statement = connection
        .prepare(
            "SELECT member_run_id, leader_run_id
             FROM land_batch_members
             WHERE active = 1",
        )
        .map_err(map_database_error)?;
    let mut rows = statement.query([]).map_err(map_database_error)?;
    let mut selected = BTreeMap::new();
    while let Some(row) = rows.next().map_err(map_database_error)? {
        selected.insert(
            row.get::<_, String>(0).map_err(map_database_error)?,
            row.get::<_, String>(1).map_err(map_database_error)?,
        );
    }
    Ok(selected)
}

pub const HOST_PREFLIGHT_FAILED: &str = "host-preflight-failed";
pub const LAND_HOST_PREFLIGHT_COMMAND_ENV: &str = "_AGCOORD_LAND_HOST_PREFLIGHT_COMMAND";

pub fn publication_failure_reason(run: &RunRecord, exit_status: i64) -> Option<&'static str> {
    if run.failure_reason.as_deref() == Some("learned-limit-hit") {
        return Some("memory-oom");
    }
    if run.kind == "land" && run.failure_reason.as_deref() == Some(HOST_PREFLIGHT_FAILED) {
        return Some(HOST_PREFLIGHT_FAILED);
    }
    if !matches!(run.kind.as_str(), "merge" | "land") {
        return None;
    }
    if run.kind == "land"
        && run.phase == "gating"
        && run.gate_exit_status.is_some_and(|status| status != 0)
    {
        return Some("gate-failed");
    }
    Some(publication_exit_reason(exit_status))
}

fn publication_exit_reason(exit_status: i64) -> &'static str {
    match exit_status {
        75 => "stale-main",
        76 => "head-changed",
        77 => "pr-not-ready",
        78 => "publish-failed",
        80 => "avoided-commit",
        _ => "merge-error",
    }
}

fn parse_host_preflight_command(raw: &str, code: &'static str) -> Result<Vec<String>> {
    let invalid = || {
        AppError::new(
            code,
            "land host preflight command must be a non-empty JSON list of NUL-free strings naming an executable",
        )
    };
    let command: Vec<String> = serde_json::from_str(raw).map_err(|_| invalid())?;
    if command.is_empty() || command[0].is_empty() || command.iter().any(|arg| arg.contains('\0')) {
        return Err(invalid());
    }
    Ok(command)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedLandOptions {
    pub target_sync: bool,
    pub reuse_full: bool,
    pub deductive_bisect: bool,
    pub avoid: Vec<String>,
    pub host_preflight_command: Option<Vec<String>>,
}

pub fn parse_land_options(environment: &BTreeMap<String, String>) -> Result<ParsedLandOptions> {
    let target_sync = match environment
        .get("_AGCOORD_LAND_TARGET_SYNC")
        .map(String::as_str)
    {
        None | Some("1") => true,
        Some("0") => false,
        Some(_) => {
            return Err(AppError::new(
                "broker-row-invalid",
                "land run has an invalid target-sync setting",
            ));
        }
    };
    let reuse_full = match environment
        .get("_AGCOORD_LAND_REUSE_FULL")
        .map(String::as_str)
    {
        None | Some("0") => false,
        Some("1") => true,
        Some(_) => {
            return Err(AppError::new(
                "broker-row-invalid",
                "land run has an invalid gate-reuse setting",
            ));
        }
    };
    let deductive_bisect = match environment
        .get("_AGCOORD_LAND_DEDUCTIVE_BISECT")
        .map(String::as_str)
    {
        None | Some("1") => true,
        Some("0") => false,
        Some(_) => {
            return Err(AppError::new(
                "broker-row-invalid",
                "land run has an invalid deductive-bisect setting",
            ));
        }
    };
    let mut avoid = Vec::new();
    if let Some(avoided) = environment.get("_AGCOORD_LAND_AVOID") {
        for sha in avoided.split(',') {
            if !commit_sha_valid(sha) {
                return Err(AppError::new(
                    "broker-row-invalid",
                    "land run names an invalid avoided commit",
                ));
            }
            avoid.push(sha.to_owned());
        }
    }
    let host_preflight_command = match environment.get(LAND_HOST_PREFLIGHT_COMMAND_ENV) {
        Some(raw) => Some(parse_host_preflight_command(raw, "broker-row-invalid")?),
        None => None,
    };
    Ok(ParsedLandOptions {
        target_sync,
        reuse_full,
        deductive_bisect,
        avoid,
        host_preflight_command,
    })
}

/// The names a repository declares as its gate environment, as the client submits them.
pub const GATE_ENVIRONMENT_ENV: &str = "_AGCOORD_GATE_ENVIRONMENT";
/// The declared names, which the executor of a gate placed in an overflow pool receives.
pub const OVERFLOW_GATE_ENVIRONMENT_ENV: &str = "AGCOORD_OVERFLOW_GATE_ENVIRONMENT";
/// The complete environment of a declared gate, which only a land worker receives.
pub const LAND_GATE_ENVIRONMENT_ENV: &str = "AGCOORD_LAND_GATE_ENVIRONMENT";

/// Whether the coordinator sets or consumes this variable itself, so that a submitter's
/// value for it never reaches a gate.
pub fn coordinator_sets(name: &str) -> bool {
    name.starts_with("_AGCOORD_")
        || name.starts_with("AGCOORD_OVERFLOW_")
        || matches!(
            name,
            "AGCOORD_RUN_ID"
                | "AGCOORD_RUN_KIND"
                | "AGCOORD_STATE_DIR"
                | "AGCOORD_BATCH_ATTRIBUTION_FILE"
                | crate::placement::PLACEMENT_SHAPE_ENV
                | LAND_GATE_ENVIRONMENT_ENV
                | "TMPDIR"
                | "TMP"
                | "TEMP"
        )
}

fn parse_declared_environment_list(
    environment: &BTreeMap<String, String>,
    key: &str,
    subject: &str,
) -> Result<Option<BTreeSet<String>>> {
    let Some(raw) = environment.get(key) else {
        return Ok(None);
    };
    let invalid = || {
        AppError::new(
            "broker-submission-invalid",
            format!(
                "{subject} must be a sorted JSON list of distinct variable names that \
                 the coordinator does not set"
            ),
        )
    };
    let names: Vec<String> = serde_json::from_str(raw).map_err(|_| invalid())?;
    let name_valid = |name: &String| {
        name.bytes().enumerate().all(|(index, byte)| {
            byte == b'_' || byte.is_ascii_alphabetic() || (index > 0 && byte.is_ascii_digit())
        }) && !name.is_empty()
            && !coordinator_sets(name)
    };
    if !names.iter().all(name_valid) || !names.windows(2).all(|pair| pair[0] < pair[1]) {
        return Err(invalid());
    }
    Ok(Some(names.into_iter().collect()))
}

/// Read the gate environment a submission declares: `None` when it declares none.
pub fn parse_gate_environment(
    environment: &BTreeMap<String, String>,
) -> Result<Option<BTreeSet<String>>> {
    parse_declared_environment_list(environment, GATE_ENVIRONMENT_ENV, "gate environment")
}

/// Read the local-image check environment a submission declares: `None` when undeclared.
pub fn parse_local_image_environment(
    environment: &BTreeMap<String, String>,
) -> Result<Option<BTreeSet<String>>> {
    parse_declared_environment_list(
        environment,
        crate::local_image::ENVIRONMENT_ENV,
        "local-image environment",
    )
}

/// Execution mode deciding how a gate's submitter environment is narrowed and compared.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GateEnvironmentMode<'a> {
    NativeLocal(&'a str),
    LocalImage,
    OverflowPool,
}

/// Apply the declaration, using the host search path only for a local gate that omits PATH.
pub fn narrow_gate_environment(
    environment: &BTreeMap<String, String>,
    declared: &BTreeSet<String>,
    local_gate_path: Option<&str>,
) -> BTreeMap<String, String> {
    let mut received: BTreeMap<_, _> = environment
        .iter()
        .filter(|(name, _value)| declared.contains(*name))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect();
    if let Some(path) = local_gate_path
        && !declared.contains("PATH")
    {
        received.insert("PATH".to_owned(), path.to_owned());
    }
    received
}

/// The input to both the gate verdict digest and the names-only comparison.
pub struct GateEnvironmentKey {
    pub local_image: bool,
    pub declared: Option<BTreeSet<String>>,
    pub environment: BTreeMap<String, String>,
}

/// Filter declared names to the variables a local-image sandbox may receive from the submitter.
pub fn local_image_declared_names(names: &BTreeSet<String>) -> BTreeSet<String> {
    names
        .iter()
        .filter(|name| {
            !matches!(name.as_str(), "PATH" | "HOME" | "TMPDIR" | "TMP" | "TEMP")
                && !name.starts_with("AGCOORD_")
                && !name.starts_with("_AGCOORD_")
        })
        .cloned()
        .collect()
}

/// In an overflow pool the executor passes on a subset of these variables.
/// Locally in an image, only declared names (without `PATH`, `HOME`, or `AGCOORD_*`) enter.
/// Locally native, include what the client resolved for jobs on this machine.
fn gate_environment_key(
    environment: &BTreeMap<String, String>,
    mode: GateEnvironmentMode<'_>,
) -> Result<GateEnvironmentKey> {
    let declared = parse_gate_environment(environment)?;
    if matches!(mode, GateEnvironmentMode::LocalImage) {
        let effective = local_image_declared_names(&declared.unwrap_or_default());
        let received = environment
            .iter()
            .filter(|(name, _value)| effective.contains(*name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        return Ok(GateEnvironmentKey {
            local_image: true,
            declared: Some(effective),
            environment: received,
        });
    }
    let local_gate_path = match mode {
        GateEnvironmentMode::NativeLocal(path) => Some(path),
        GateEnvironmentMode::OverflowPool | GateEnvironmentMode::LocalImage => None,
    };
    let mut received: BTreeMap<String, String> = match &declared {
        Some(names) => narrow_gate_environment(environment, names, local_gate_path),
        None => environment
            .iter()
            // An undeclared gate outside a multi-request slice keeps the submitter's
            // attribution file, so that one is compared.
            .filter(|(name, _value)| {
                !coordinator_sets(name) || name.as_str() == "AGCOORD_BATCH_ATTRIBUTION_FILE"
            })
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect(),
    };
    if local_gate_path.is_some() {
        // What the client resolved for jobs on this machine depends on the submitter too.
        for (name, value) in crate::overflow::parse_local_environment(environment)? {
            received.entry(name).or_insert(value);
        }
    }
    Ok(GateEnvironmentKey {
        local_image: false,
        declared,
        environment: received,
    })
}

/// A digest of [`gate_environment_key`], so that no variable outlives its row's environment.
fn gate_environment_digest(key: &GateEnvironmentKey) -> String {
    let encoded = if key.local_image {
        json!({"local_image": true, "declared": key.declared, "environment": key.environment})
    } else {
        json!({"declared": key.declared, "environment": key.environment})
    };
    crate::cgroup::sha256_prefix(encoded.to_string().as_bytes(), 32)
}

fn gate_environment_schema_present(connection: &Connection) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM sqlite_master
                 WHERE type = 'table' AND name = 'gate_environment_digests'
             )",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)
}

fn ensure_gate_environment_schema(connection: &Connection) -> Result<()> {
    if gate_environment_schema_present(connection)? {
        return Ok(());
    }
    with_immediate_transaction(connection, "gate_environment_upgrade", |connection| {
        if !gate_environment_schema_present(connection)? {
            connection
                .execute_batch(
                    "CREATE TABLE IF NOT EXISTS gate_environment_digests (
                        run_id TEXT PRIMARY KEY,
                        digest TEXT NOT NULL
                    )",
                )
                .map_err(map_database_error)?;
        }
        Ok(())
    })
}

/// Record a starting gate's digest, because its row drops the environment once its worker
/// exists. A later batch claim or gate reuse compares against it.
pub fn record_gate_environment(
    connection: &Connection,
    run: &RunRecord,
    mode: GateEnvironmentMode<'_>,
) -> Result<()> {
    ensure_gate_environment_schema(connection)?;
    if run.kind == "land"
        && let GateEnvironmentMode::NativeLocal(path) = mode
    {
        connection
            .execute(
                "INSERT OR REPLACE INTO land_gate_paths(run_id, gate_path) VALUES (?1, ?2)",
                params![run.run_id, path],
            )
            .map_err(map_database_error)?;
    }
    connection
        .execute(
            "INSERT OR REPLACE INTO gate_environment_digests (run_id, digest) VALUES (?1, ?2)",
            params![
                run.run_id,
                gate_environment_digest(&gate_environment_key(&run.environment, mode)?)
            ],
        )
        .map_err(map_database_error)?;
    Ok(())
}

fn recorded_gate_environment(connection: &Connection, run_id: &str) -> Result<Option<String>> {
    if !gate_environment_schema_present(connection)? {
        return Ok(None);
    }
    connection
        .query_row(
            "SELECT digest FROM gate_environment_digests WHERE run_id = ?1",
            params![run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)
}

fn land_host_preflight_schema_present(connection: &Connection) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM sqlite_master
                 WHERE type = 'table' AND name = 'land_host_preflight_commands'
             )",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)
}

fn ensure_land_host_preflight_schema(connection: &Connection) -> Result<()> {
    if land_host_preflight_schema_present(connection)? {
        return Ok(());
    }
    with_immediate_transaction(connection, "land_host_preflight_upgrade", |connection| {
        if !land_host_preflight_schema_present(connection)? {
            connection
                .execute_batch(
                    "CREATE TABLE IF NOT EXISTS land_host_preflight_commands (
                        run_id TEXT PRIMARY KEY,
                        command_json TEXT NOT NULL
                    )",
                )
                .map_err(map_database_error)?;
        }
        Ok(())
    })
}

/// Record a starting land's normalized host preflight command before its row drops
/// `environment_json`, so `claim_batch` enforces exact compatibility even after launch.
pub fn record_land_host_preflight_command(
    connection: &Connection,
    run_id: &str,
    command: &[String],
) -> Result<()> {
    ensure_land_host_preflight_schema(connection)?;
    let encoded = serde_json::to_string(&normalize_gate_command(command)).map_err(|error| {
        AppError::new(
            "broker-row-invalid",
            format!("cannot encode land host preflight command: {error}"),
        )
    })?;
    connection
        .execute(
            "INSERT OR REPLACE INTO land_host_preflight_commands (run_id, command_json)
             VALUES (?1, ?2)",
            params![run_id, encoded],
        )
        .map_err(map_database_error)?;
    Ok(())
}

fn recorded_land_host_preflight_command(
    connection: &Connection,
    run_id: &str,
) -> Result<Option<Vec<String>>> {
    if !land_host_preflight_schema_present(connection)? {
        return Ok(None);
    }
    let raw: Option<String> = connection
        .query_row(
            "SELECT command_json FROM land_host_preflight_commands WHERE run_id = ?1",
            params![run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?;
    raw.as_deref()
        .map(|value| parse_host_preflight_command(value, "broker-row-invalid"))
        .transpose()
}

fn forget_cleared_land_host_preflight(connection: &Connection) -> Result<()> {
    if !land_host_preflight_schema_present(connection)? {
        return Ok(());
    }
    connection
        .execute(
            "DELETE FROM land_host_preflight_commands
             WHERE run_id NOT IN (SELECT run_id FROM runs)",
            [],
        )
        .map_err(map_database_error)?;
    Ok(())
}

pub fn normalize_gate_command(command: &[String]) -> Vec<String> {
    command
        .iter()
        .map(|arg| {
            let mut value = arg.as_str();
            while let Some(rest) = value.strip_prefix("./") {
                if rest.is_empty() {
                    break;
                }
                value = rest;
            }
            value.to_owned()
        })
        .collect()
}

fn resource_envelope_compatible(candidate: &RunRecord, leader: &RunRecord) -> bool {
    if !candidate
        .resources
        .iter()
        .all(|(name, units)| leader.resources.get(name).is_some_and(|cap| units <= cap))
    {
        return false;
    }
    let Some(candidate_contract) = candidate.resource_contract.as_object() else {
        return false;
    };
    let Some(leader_contract) = leader.resource_contract.as_object() else {
        return false;
    };
    candidate_contract
        .iter()
        .all(|(name, value)| leader_contract.get(name) == Some(value))
}

struct BatchSelectionContext<'a> {
    leader: &'a RunRecord,
    /// `None` when the leader's digest is unknown, which makes no candidate eligible.
    leader_gate_environment: Option<String>,
    leader_host_preflight: Option<Vec<String>>,
    mode: GateEnvironmentMode<'a>,
    local_images: BTreeSet<String>,
    leader_requires_bwrap: bool,
    scopes: BTreeMap<String, crate::overflow::PlacementScope>,
    leader_command: Vec<String>,
    same_active: Vec<&'a RunRecord>,
    repo_queued: Vec<&'a RunRecord>,
    target_runtime: &'a crate::overflow::Runtime,
}

impl<'a> BatchSelectionContext<'a> {
    #[allow(clippy::too_many_arguments)]
    fn from_live(
        leader: &'a RunRecord,
        live: &'a [RunRecord],
        target_runtime: &'a crate::overflow::Runtime,
        leader_gate_environment: Option<String>,
        leader_host_preflight: Option<Vec<String>>,
        leader_requires_bwrap: bool,
        scopes: BTreeMap<String, crate::overflow::PlacementScope>,
        mode: GateEnvironmentMode<'a>,
        local_images: BTreeSet<String>,
    ) -> Self {
        Self {
            leader,
            leader_gate_environment,
            leader_host_preflight,
            mode,
            local_images,
            leader_requires_bwrap,
            scopes,
            leader_command: normalize_gate_command(&leader.command),
            same_active: live
                .iter()
                .filter(|run| run.status == "running" && run.repository_id == leader.repository_id)
                .collect(),
            repo_queued: live
                .iter()
                .filter(|run| run.status == "queued" && run.repository_id == leader.repository_id)
                .collect(),
            target_runtime,
        }
    }

    fn rejection(
        &self,
        candidate: &RunRecord,
        seen_branches: &BTreeSet<String>,
        seen_requests: &[Option<Value>],
        leader_key: Option<&GateEnvironmentKey>,
    ) -> Option<String> {
        let on_overflow_pool = matches!(self.mode, GateEnvironmentMode::OverflowPool);
        let leader_local_image = matches!(self.mode, GateEnvironmentMode::LocalImage);
        let Some(candidate_scope) = self.scopes.get(&candidate.run_id) else {
            return Some(batch_wait::RESOURCES.to_owned());
        };
        if candidate.run_id == self.leader.run_id
            || candidate.kind != "land"
            || candidate.status != "queued"
            || candidate.cancel_requested
            || candidate.repository_id != self.leader.repository_id
            || candidate.publication_adapter != self.leader.publication_adapter
            || seen_branches.contains(&candidate.branch)
            || seen_requests.contains(&candidate.publication_request)
        {
            return Some(batch_wait::READINESS.to_owned());
        }
        if !on_overflow_pool && self.local_images.contains(&candidate.run_id) != leader_local_image
        {
            return Some("execution mode differs (local image vs native)".to_owned());
        }
        if leader_local_image && candidate_scope.requires_bwrap() != self.leader_requires_bwrap {
            return Some("execution mode differs (local-image bwrap)".to_owned());
        }
        if normalize_gate_command(&candidate.command) != self.leader_command {
            return Some("gate command differs".to_owned());
        }
        let Ok(candidate_options) = parse_land_options(&candidate.environment) else {
            return Some(batch_wait::READINESS.to_owned());
        };
        let candidate_host_preflight = candidate_options
            .host_preflight_command
            .as_deref()
            .map(normalize_gate_command);
        if candidate_host_preflight != self.leader_host_preflight {
            return Some("host preflight command differs".to_owned());
        }
        let required_capabilities = candidate_scope.required_capability_set();
        if !resource_envelope_compatible(candidate, self.leader)
            || !candidate_scope.allows_runtime(&self.target_runtime.name)
            || !self
                .target_runtime
                .satisfies(&candidate.resources, &required_capabilities)
        {
            return Some(batch_wait::RESOURCES.to_owned());
        }
        let Ok(key) = gate_environment_key(&candidate.environment, self.mode) else {
            return Some(batch_wait::READINESS.to_owned());
        };
        if Some(gate_environment_digest(&key)) != self.leader_gate_environment {
            return Some(match leader_key {
                Some(leader) => batch_wait::environment_difference(leader, &key),
                // At claim the leader's environment is gone. An incompatible offer
                // already has the names staged, and cannot be claimed.
                None => "gate environment differs".to_owned(),
            });
        }
        let active_conflict = self.same_active.iter().any(|run| {
            run.run_id != self.leader.run_id
                && (run.barrier
                    || run.worktree_id == candidate.worktree_id
                    || (matches!(run.kind.as_str(), "full" | "land")
                        && run.branch == candidate.branch))
        });
        if active_conflict {
            return Some(batch_wait::READINESS.to_owned());
        }
        let earlier_blocker = self.repo_queued.iter().any(|run| {
            run.queue_order() < candidate.queue_order()
                && run.run_id != self.leader.run_id
                && !seen_branches.contains(&run.branch)
                && (run.worktree_id == candidate.worktree_id
                    || (matches!(run.kind.as_str(), "full" | "land")
                        && run.branch == candidate.branch))
        });
        earlier_blocker.then(|| batch_wait::READINESS.to_owned())
    }
}

fn leader_member_descriptor(leader: &RunRecord) -> Value {
    json!({
        "run_id": leader.run_id,
        "sequence": leader.sequence,
        "branch": leader.branch,
        "head_sha": leader.head_sha,
        "worktree_id": leader.worktree_id,
        "publication_adapter": leader.publication_adapter,
        "publication_request": leader.publication_request,
        "gate_run_id": leader.gate_run_id,
        "is_leader": true,
        "environment_options": Value::Null,
    })
}

fn follower_member_descriptor(candidate: &RunRecord) -> Result<Value> {
    let options = parse_land_options(&candidate.environment)?;
    Ok(json!({
        "run_id": candidate.run_id,
        "sequence": candidate.sequence,
        "branch": candidate.branch,
        "head_sha": candidate.head_sha,
        "worktree_id": candidate.worktree_id,
        "publication_adapter": candidate.publication_adapter,
        "publication_request": candidate.publication_request,
        "gate_run_id": candidate.gate_run_id,
        "is_leader": false,
        "environment_options": {
            "target_sync": options.target_sync,
            "reuse_full": options.reuse_full,
            "deductive_bisect": options.deductive_bisect,
            "avoid": options.avoid,
        },
    }))
}

pub fn select_land_batch_candidates(
    paths: &Paths,
    connection: &Connection,
    leader: &RunRecord,
    target_runtime: &crate::overflow::Runtime,
) -> Result<(u64, Vec<Value>, bool)> {
    let live = load_live_runs(connection)?;
    let local_images: BTreeSet<String> = crate::local_image::load_many(
        connection,
        live.iter()
            .map(|run| run.run_id.as_str())
            .chain(std::iter::once(leader.run_id.as_str())),
    )?
    .into_keys()
    .collect();
    let scopes = crate::overflow::placement_scopes(
        connection,
        live.iter()
            .map(|run| run.run_id.as_str())
            .chain(std::iter::once(leader.run_id.as_str())),
    )?;
    let leader_requires_bwrap = scopes[&leader.run_id].requires_bwrap();
    let mode = if target_runtime.name != crate::overflow::LOCAL_RUNTIME {
        GateEnvironmentMode::OverflowPool
    } else if local_images.contains(&leader.run_id) {
        GateEnvironmentMode::LocalImage
    } else {
        GateEnvironmentMode::NativeLocal(paths.gate_path.as_str())
    };
    let leader_key = gate_environment_key(&leader.environment, mode)?;
    let leader_host_preflight = parse_land_options(&leader.environment)?
        .host_preflight_command
        .as_deref()
        .map(normalize_gate_command);
    let context = BatchSelectionContext::from_live(
        leader,
        &live,
        target_runtime,
        Some(gate_environment_digest(&leader_key)),
        leader_host_preflight,
        leader_requires_bwrap,
        scopes,
        mode,
        local_images,
    );
    let mut seen_branches = BTreeSet::new();
    seen_branches.insert(leader.branch.clone());
    let mut seen_requests = vec![leader.publication_request.clone()];
    let mut selected = Vec::new();
    let mut screened = false;
    for candidate in &context.repo_queued {
        if candidate.kind != "land"
            || candidate.run_id == leader.run_id
            || candidate.cancel_requested
        {
            continue;
        }
        screened = true;
        let rejection =
            context.rejection(candidate, &seen_branches, &seen_requests, Some(&leader_key));
        batch_wait::stage(
            connection,
            &leader.run_id,
            &candidate.run_id,
            rejection.as_deref(),
        )?;
        if rejection.is_none() {
            seen_branches.insert(candidate.branch.clone());
            seen_requests.push(candidate.publication_request.clone());
            selected.push(follower_member_descriptor(candidate)?);
        }
    }
    let demand = u64::try_from(selected.len()).map_or(u64::MAX, |count| count.saturating_add(1));
    let max_batch_size =
        compute_adaptive_land_batch_size(paths, connection, &leader.repository_id, Some(demand))?;
    Ok((max_batch_size, selected, screened))
}

fn load_verified_batch_leader(
    connection: &Connection,
    run_id: &str,
    worker_pid: u32,
    worker_start_token: &str,
    checkout: &Path,
    head_sha: &str,
    require_not_cancelled: bool,
) -> Result<RunRecord> {
    let leader = load_run(connection, run_id)?;
    if leader.kind != "land" || leader.status != "running" {
        return Err(AppError::new(
            "broker-land-phase-invalid",
            "only a running land worker may coordinate a land batch",
        ));
    }
    if !admitted_worker_presents(&leader, worker_pid, worker_start_token)
        || leader.checkout != checkout
        || leader.head_sha.as_deref() != Some(head_sha)
    {
        return Err(AppError::new(
            "broker-land-identity-mismatch",
            "batch caller does not match the admitted land worker, checkout, and head",
        ));
    }
    if require_not_cancelled && leader.cancel_requested {
        return Err(AppError::new(
            "broker-land-cancelled",
            "land cancellation committed",
        ));
    }
    Ok(leader)
}

pub fn set_batch_slice(paths: &Paths, request: &BatchSliceRequest) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let identity = &request.identity;
    load_verified_batch_leader(
        &connection,
        &identity.run_id,
        identity.worker_pid,
        &identity.worker_start_token,
        &identity.checkout,
        &identity.head_sha,
        true,
    )?;
    let sha = &request.gating_head_sha;
    if sha.len() != 40
        || !sha
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(AppError::new(
            "broker-batch-slice-invalid",
            "batch slice head must be 40 lowercase hexadecimal characters",
        ));
    }
    let mut seen = BTreeSet::new();
    if request.member_run_ids.is_empty() {
        return Err(AppError::new(
            "broker-batch-slice-invalid",
            "batch slice must contain members",
        ));
    }
    for id in &request.member_run_ids {
        let active: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM land_batch_members JOIN runs ON runs.run_id = land_batch_members.member_run_id WHERE leader_run_id = ?1 AND member_run_id = ?2 AND active = 1 AND runs.status = 'running')",
            params![identity.run_id, id], |row| row.get(0),
        ).map_err(map_database_error)?;
        if !active || !seen.insert(id) {
            return Err(AppError::new(
                "broker-batch-slice-invalid",
                "batch slice members must be distinct running batch members",
            ));
        }
    }
    let raw = serde_json::to_string(&request.member_run_ids)
        .map_err(|_| AppError::new("broker-batch-slice-invalid", "invalid members"))?;
    connection.execute("INSERT OR REPLACE INTO land_batch_slices (leader_run_id, gating_head_sha, slice_member_ids_json) VALUES (?1, ?2, ?3)", params![identity.run_id, sha, raw]).map_err(map_database_error)?;
    // Each batch or bisection slice starts a fresh gate invocation for its members,
    // potentially against a different merged tree and Dockerfile, without touching
    // already-resolved batch members outside this slice.
    for id in &request.member_run_ids {
        crate::local_image::reset_attempt(&connection, id)?;
    }
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(json!({"leader_run_id": identity.run_id}))
}

pub fn clear_batch_slice(paths: &Paths, request: &BatchStatusRequest) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    load_verified_batch_leader(
        &connection,
        &request.run_id,
        request.worker_pid,
        &request.worker_start_token,
        &request.checkout,
        &request.head_sha,
        false,
    )?;
    connection
        .execute(
            "DELETE FROM land_batch_slices WHERE leader_run_id = ?1",
            params![request.run_id],
        )
        .map_err(map_database_error)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(json!({"leader_run_id": request.run_id}))
}

fn batch_step_outcome_valid(value: &str) -> bool {
    matches!(
        value,
        "running"
            | "published"
            | "bisected"
            | "deduced-bisected"
            | "gate-failed"
            | "host-preflight-failed"
            | "deduced-gate-failed"
            | "attributed-gate-failed"
            | "publish-failed"
            | "merge-conflict"
            | "merge-error"
            | "stale-main"
            | "head-changed"
            | "pr-not-ready"
            | "avoided-commit"
            | "preflight-failed"
            | "cancelled"
            | "interrupted"
    )
}

pub fn record_batch_step(paths: &Paths, request: &BatchStepRequest) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    ensure_land_batch_schema(&connection)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let identity = &request.identity;
    let payload = &request.payload;
    load_verified_batch_leader(
        &connection,
        &identity.run_id,
        identity.worker_pid,
        &identity.worker_start_token,
        &identity.checkout,
        &identity.head_sha,
        payload.outcome == "running",
    )?;
    if !batch_step_outcome_valid(&payload.outcome) {
        return Err(AppError::new(
            "broker-batch-step-invalid",
            format!("invalid batch step outcome {:?}", payload.outcome),
        ));
    }
    for sha in [
        payload.base_sha.as_deref(),
        payload.gating_head_sha.as_deref(),
        payload.published_sha.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        if !commit_sha_valid(sha) {
            return Err(AppError::new(
                "broker-batch-step-invalid",
                "batch step commit SHA must be 40 lowercase hexadecimal characters",
            ));
        }
    }
    if let Some(reused) = &payload.gate_reused_from
        && !identifier_valid(reused)
    {
        return Err(AppError::new(
            "broker-batch-step-invalid",
            "batch step gate_reused_from has an invalid run identifier",
        ));
    }
    if payload
        .gate_exit_status
        .is_some_and(|code| !(0..=255).contains(&code))
    {
        return Err(AppError::new(
            "broker-batch-step-invalid",
            "batch step gate_exit_status must be from 0 to 255",
        ));
    }
    if let Some([left, right]) = payload.split
        && (left == 0
            || right == 0
            || !matches!(payload.outcome.as_str(), "bisected" | "deduced-bisected"))
    {
        return Err(AppError::new(
            "broker-batch-step-invalid",
            "batch step split counts require a bisected outcome and positive halves",
        ));
    }
    if (payload.outcome == "published") != payload.published_sha.is_some() {
        return Err(AppError::new(
            "broker-batch-step-invalid",
            "published batch steps must carry published_sha and non-published steps must omit it",
        ));
    }
    let batch_id: i64 = connection
        .query_row(
            "SELECT batch_id FROM land_batches WHERE leader_run_id = ?1 ORDER BY batch_id DESC LIMIT 1",
            params![identity.run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?
        .ok_or_else(|| {
            AppError::new(
                "broker-batch-step-invalid",
                "leader has no recorded land batch",
            )
        })?;
    let batch_members: BTreeSet<String> = {
        let mut stmt = connection
            .prepare("SELECT member_run_id FROM land_batch_entries WHERE batch_id = ?1")
            .map_err(map_database_error)?;
        stmt.query_map(params![batch_id], |row| row.get::<_, String>(0))
            .map_err(map_database_error)?
            .collect::<std::result::Result<BTreeSet<_>, _>>()
            .map_err(map_database_error)?
    };
    if let Some(dropped) = &payload.dropped {
        for item in dropped {
            if !batch_members.contains(&item.run_id)
                || item.reason.trim().is_empty()
                || item.reason.contains('\0')
            {
                return Err(AppError::new(
                    "broker-batch-step-invalid",
                    "dropped batch member must belong to the batch and carry a non-empty reason",
                ));
            }
        }
    }
    if payload.outcome == "attributed-gate-failed"
        && payload.attributed.as_ref().is_none_or(Vec::is_empty)
    {
        return Err(AppError::new(
            "broker-batch-step-invalid",
            "attributed-gate-failed batch step requires non-empty attributed culprit entries",
        ));
    }
    if let Some(attributed) = &payload.attributed {
        let mut seen_culprits = BTreeSet::new();
        for item in attributed {
            if !batch_members.contains(&item.run_id)
                || !seen_culprits.insert(item.run_id.clone())
                || item.units.is_empty()
                || item
                    .units
                    .iter()
                    .any(|unit| unit.trim().is_empty() || unit.contains('\0'))
            {
                return Err(AppError::new(
                    "broker-batch-step-invalid",
                    "attributed batch member must belong to the batch with non-empty blaming units",
                ));
            }
        }
    }

    let recorded_step = match payload.step {
        None => {
            let member_ids = payload.member_run_ids.as_ref().ok_or_else(|| {
                AppError::new(
                    "broker-batch-step-invalid",
                    "starting a batch step requires member_run_ids",
                )
            })?;
            if member_ids.is_empty() {
                return Err(AppError::new(
                    "broker-batch-step-invalid",
                    "batch step member_run_ids cannot be empty",
                ));
            }
            let mut seen_attempted = BTreeSet::new();
            for id in member_ids {
                if !batch_members.contains(id) || !seen_attempted.insert(id.clone()) {
                    return Err(AppError::new(
                        "broker-batch-step-invalid",
                        "batch step member_run_ids must be distinct members of the batch",
                    ));
                }
            }
            let gated_ids = payload
                .gated_member_run_ids
                .clone()
                .unwrap_or_else(|| member_ids.clone());
            let mut seen_gated = BTreeSet::new();
            for id in &gated_ids {
                if !seen_attempted.contains(id) || !seen_gated.insert(id.clone()) {
                    return Err(AppError::new(
                        "broker-batch-step-invalid",
                        "batch step gated_member_run_ids must be distinct members of member_run_ids",
                    ));
                }
            }
            let dropped_values: Vec<Value> = payload
                .dropped
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .map(DroppedBatchMember::to_json_value)
                .collect();
            let attributed_values: Vec<Value> = payload
                .attributed
                .as_deref()
                .unwrap_or(&[])
                .iter()
                .map(AttributedBatchFailure::to_json_value)
                .collect();
            let next_step: i64 = connection
                .query_row(
                    "SELECT COALESCE(MAX(step), 0) + 1 FROM land_batch_steps WHERE batch_id = ?1",
                    params![batch_id],
                    |row| row.get(0),
                )
                .map_err(map_database_error)?;
            let started_at = now(&connection)?;
            let finished_at = (payload.outcome != "running").then(|| started_at.clone());
            let (split_left, split_right) = match payload.split {
                Some([l, r]) => (Some(l as i64), Some(r as i64)),
                None => (None, None),
            };
            connection
                .execute(
                    "INSERT INTO land_batch_steps (
                        batch_id, step, member_run_ids_json, gated_member_ids_json, dropped_json,
                        attributed_json, base_sha, gating_head_sha, started_at, finished_at,
                        gate_reused_from, gate_exit_status, outcome,
                        split_left_count, split_right_count, published_sha
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
                    params![
                        batch_id,
                        next_step,
                        serde_json::to_string(member_ids).unwrap(),
                        serde_json::to_string(&gated_ids).unwrap(),
                        serde_json::to_string(&dropped_values).unwrap(),
                        serde_json::to_string(&attributed_values).unwrap(),
                        payload.base_sha,
                        payload.gating_head_sha,
                        started_at,
                        finished_at,
                        payload.gate_reused_from,
                        payload.gate_exit_status,
                        payload.outcome,
                        split_left,
                        split_right,
                        payload.published_sha,
                    ],
                )
                .map_err(map_database_error)?;
            next_step as u64
        }
        Some(step_num) => {
            if step_num == 0 || payload.outcome == "running" {
                return Err(AppError::new(
                    "broker-batch-step-invalid",
                    "updating an existing batch step requires a positive step and terminal outcome",
                ));
            }
            let current_outcome: Option<String> = connection
                .query_row(
                    "SELECT outcome FROM land_batch_steps WHERE batch_id = ?1 AND step = ?2",
                    params![batch_id, step_num as i64],
                    |row| row.get(0),
                )
                .optional()
                .map_err(map_database_error)?;
            if current_outcome.as_deref() != Some("running") {
                return Err(AppError::new(
                    "broker-batch-step-invalid",
                    format!("batch step {step_num} is not currently running"),
                ));
            }
            let finished_at = now(&connection)?;
            let (split_left, split_right) = match payload.split {
                Some([l, r]) => (Some(l as i64), Some(r as i64)),
                None => (None, None),
            };
            let dropped_update = payload.dropped.as_ref().map(|items| {
                let values: Vec<Value> = items
                    .iter()
                    .map(DroppedBatchMember::to_json_value)
                    .collect();
                serde_json::to_string(&values).unwrap()
            });
            let attributed_update = payload.attributed.as_ref().map(|items| {
                let values: Vec<Value> = items
                    .iter()
                    .map(AttributedBatchFailure::to_json_value)
                    .collect();
                serde_json::to_string(&values).unwrap()
            });
            connection
                .execute(
                    "UPDATE land_batch_steps
                     SET finished_at = ?1,
                         gate_reused_from = COALESCE(?2, gate_reused_from),
                         gate_exit_status = COALESCE(?3, gate_exit_status),
                         outcome = ?4,
                         split_left_count = ?5,
                         split_right_count = ?6,
                         published_sha = ?7,
                         dropped_json = COALESCE(?8, dropped_json),
                         attributed_json = COALESCE(?9, attributed_json)
                     WHERE batch_id = ?10 AND step = ?11",
                    params![
                        finished_at,
                        payload.gate_reused_from,
                        payload.gate_exit_status,
                        payload.outcome,
                        split_left,
                        split_right,
                        payload.published_sha,
                        dropped_update,
                        attributed_update,
                        batch_id,
                        step_num as i64,
                    ],
                )
                .map_err(map_database_error)?;
            step_num
        }
    };
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(json!({
        "leader_run_id": identity.run_id,
        "step": recorded_step,
    }))
}

fn apply_land_phase_update(
    connection: &Connection,
    run: &RunRecord,
    phase: &str,
    head_sha: &str,
    new_head_sha: Option<&String>,
    gate_exit_status: Option<i64>,
) -> Result<()> {
    let order = |value: &str| match value {
        "preflight" => Some(0),
        "gating" => Some(1),
        "publishing" => Some(2),
        _ => None,
    };
    let selected_gate_status = gate_exit_status.or(run.gate_exit_status);
    let new_head_valid = new_head_sha.is_none_or(|head| {
        head.len() == 40
            && head
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            && head != head_sha
            && run.phase == "preflight"
            && phase == "preflight"
            && selected_gate_status.is_none()
    });
    let valid = order(&run.phase)
        .is_some_and(|current| order(phase).is_some_and(|next| next >= current))
        && gate_exit_status.is_none_or(|status| (0..=255).contains(&status))
        && !(run.gate_exit_status.is_some()
            && gate_exit_status.is_some()
            && run.gate_exit_status != gate_exit_status)
        && !(phase == "preflight" && selected_gate_status.is_some())
        && !(phase == "publishing" && selected_gate_status != Some(0))
        && new_head_valid;
    if !valid {
        return Err(AppError::new(
            "broker-land-phase-invalid",
            "land phase transition or gate exit status is invalid",
        ));
    }
    if phase == "publishing" || (phase == "gating" && gate_exit_status.is_some()) {
        let owners = active_batch_owners(connection)?;
        let measured = match owners.get(&run.run_id) {
            Some(id) if id != &run.run_id => load_run(connection, id)?,
            _ => run.clone(),
        };
        crate::claims::gate_checkpoint(connection, &measured)?;
    }
    if phase == "publishing" {
        crate::claims::mark_publication(connection, run)?;
    }
    connection
        .execute(
            "UPDATE runs SET phase = ?1, gate_exit_status = ?2, head_sha = ?3
             WHERE run_id = ?4",
            params![
                phase,
                selected_gate_status,
                new_head_sha.map(String::as_str).unwrap_or(head_sha),
                run.run_id,
            ],
        )
        .map_err(map_database_error)?;
    Ok(())
}

pub fn claim_batch(paths: &Paths, request: &BatchClaimRequest) -> Result<Value> {
    let owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    ensure_land_batch_schema(&connection)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let leader = load_verified_batch_leader(
        &connection,
        &request.run_id,
        request.worker_pid,
        &request.worker_start_token,
        &request.checkout,
        &request.head_sha,
        true,
    )?;
    let live = load_live_runs(&connection)?;
    let placements = crate::overflow::live_placement_records(&connection)?;
    let local_images: BTreeSet<String> = crate::local_image::load_many(
        &connection,
        live.iter()
            .map(|run| run.run_id.as_str())
            .chain(std::iter::once(leader.run_id.as_str())),
    )?
    .into_keys()
    .collect();
    let leader_local_image =
        !placements.contains_key(&leader.run_id) && local_images.contains(&leader.run_id);
    let target_runtime = match placements.get(&leader.run_id) {
        Some(record) => owner
            .overflow_pools
            .iter()
            .find(|pool| pool.name == record.pool)
            .map(|pool| pool.runtime_for_shape(record.shape.as_deref()))
            .ok_or_else(|| {
                AppError::new(
                    "broker-row-invalid",
                    format!(
                        "running land leader {} is placed on unknown pool {}",
                        leader.run_id, record.pool
                    ),
                )
            })?,
        None if leader_local_image => crate::overflow::Runtime::local(
            owner.local_runtime.capacities.clone(),
            owner.local_image_capabilities.clone(),
        ),
        None => owner.local_runtime.clone(),
    };
    if let Some(target) = &request.target_branch
        && (target.trim().is_empty() || target.contains('\0'))
    {
        return Err(AppError::new(
            "broker-submission-invalid",
            "batch target branch must be non-empty without NUL",
        ));
    }
    let demand = u64::try_from(request.member_run_ids.len())
        .map_or(u64::MAX, |count| count.saturating_add(1));
    let adaptive_max =
        compute_adaptive_land_batch_size(paths, &connection, &leader.repository_id, Some(demand))?;
    let effective_max_batch_size = match request.max_batch_size {
        Some(explicit) => {
            if !(1..=MAX_SAFE_LAND_BATCH_POWER_OF_TWO).contains(&explicit)
                || !explicit.is_power_of_two()
            {
                return Err(AppError::new(
                    "broker-submission-invalid",
                    "batch max_batch_size must be a positive power of two fitting in a signed 64-bit integer",
                ));
            }
            explicit.min(adaptive_max)
        }
        None => adaptive_max,
    };
    let gate_path: Option<String> =
        if target_runtime.name == crate::overflow::LOCAL_RUNTIME && !leader_local_image {
            Some(
                connection
                    .query_row(
                        "SELECT gate_path FROM land_gate_paths WHERE run_id = ?1",
                        [&leader.run_id],
                        |row| row.get(0),
                    )
                    .map_err(map_database_error)?,
            )
        } else {
            None
        };
    let mode = if target_runtime.name != crate::overflow::LOCAL_RUNTIME {
        GateEnvironmentMode::OverflowPool
    } else if leader_local_image {
        GateEnvironmentMode::LocalImage
    } else {
        GateEnvironmentMode::NativeLocal(gate_path.as_deref().unwrap())
    };
    let scopes = crate::overflow::placement_scopes(
        &connection,
        live.iter()
            .map(|run| run.run_id.as_str())
            .chain(std::iter::once(leader.run_id.as_str())),
    )?;
    let leader_requires_bwrap = scopes[&leader.run_id].requires_bwrap();
    let context = BatchSelectionContext::from_live(
        &leader,
        &live,
        &target_runtime,
        recorded_gate_environment(&connection, &leader.run_id)?,
        recorded_land_host_preflight_command(&connection, &leader.run_id)?,
        leader_requires_bwrap,
        scopes,
        mode,
        local_images,
    );
    for (id, reason) in &request.screened {
        if !identifier_valid(id)
            || request.member_run_ids.contains(id)
            || request.target_branch.is_none()
        {
            return Err(AppError::new(
                "broker-submission-invalid",
                "screened requests require a batch target and distinct non-member run IDs",
            ));
        }
        batch_wait::record(&connection, &leader.run_id, id, *reason)?;
    }
    let started_at = now(&connection)?;
    let leader_env_json: String = connection
        .query_row(
            "SELECT environment_json FROM runs WHERE run_id = ?1",
            params![leader.run_id],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;

    let mut seen_branches = BTreeSet::new();
    seen_branches.insert(leader.branch.clone());
    let mut seen_requests = vec![leader.publication_request.clone()];
    let mut members = vec![leader_member_descriptor(&leader)];
    let mut eligible_candidates = Vec::new();
    let leader_checkout_str = leader.checkout.to_string_lossy().into_owned();
    let max_followers =
        usize::try_from(effective_max_batch_size.saturating_sub(1)).unwrap_or(usize::MAX);

    for member_id in &request.member_run_ids {
        let Some(candidate) = context
            .repo_queued
            .iter()
            .copied()
            .find(|run| run.run_id == *member_id)
        else {
            continue;
        };
        if let Some(reason) = context.rejection(candidate, &seen_branches, &seen_requests, None) {
            batch_wait::record(&connection, &leader.run_id, member_id, Some(&reason))?;
            continue;
        }
        if eligible_candidates.len() >= max_followers {
            batch_wait::record(
                &connection,
                &leader.run_id,
                member_id,
                Some(batch_wait::SIZE),
            )?;
            continue;
        }
        let (orig_checkout, orig_env): (String, String) = connection
            .query_row(
                "SELECT checkout, environment_json FROM runs WHERE run_id = ?1",
                params![candidate.run_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(map_database_error)?;
        seen_branches.insert(candidate.branch.clone());
        seen_requests.push(candidate.publication_request.clone());
        members.push(follower_member_descriptor(candidate)?);
        eligible_candidates.push((candidate, orig_checkout, orig_env));
    }

    if !eligible_candidates.is_empty() {
        connection
            .execute(
                "INSERT INTO land_batch_members
                 (leader_run_id, member_run_id, position, active, original_checkout, original_environment_json)
                 VALUES (?1, ?2, 0, 1, ?3, ?4)
                 ON CONFLICT(member_run_id) DO UPDATE SET active = 1",
                params![
                    leader.run_id,
                    leader.run_id,
                    &leader_checkout_str,
                    leader_env_json,
                ],
            )
            .map_err(map_database_error)?;
        let effective_max_batch_size_i64 =
            i64::try_from(effective_max_batch_size).map_err(|_| {
                AppError::new(
                    "broker-row-invalid",
                    "batch max_batch_size exceeds signed 64-bit integer range",
                )
            })?;
        connection
            .execute(
                "INSERT INTO land_batches (leader_run_id, target_branch, max_batch_size, created_at)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    leader.run_id,
                    request.target_branch,
                    effective_max_batch_size_i64,
                    started_at,
                ],
            )
            .map_err(map_database_error)?;
        let batch_id = connection.last_insert_rowid();
        let insert_entry = |position: i64, run: &RunRecord| -> Result<()> {
            let head_sha = run.head_sha.as_deref().ok_or_else(|| {
                AppError::new(
                    "broker-row-invalid",
                    format!("land batch member {} has no head SHA", run.run_id),
                )
            })?;
            let pub_req = run
                .publication_request
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|error| {
                    AppError::new(
                        "broker-row-invalid",
                        format!("cannot encode batch publication request: {error}"),
                    )
                })?;
            connection
                .execute(
                    "INSERT INTO land_batch_entries (
                        batch_id, position, member_run_id, branch, head_sha,
                        publication_adapter, publication_request
                     ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        batch_id,
                        position,
                        run.run_id,
                        run.branch,
                        head_sha,
                        run.publication_adapter,
                        pub_req,
                    ],
                )
                .map_err(map_database_error)?;
            Ok(())
        };
        insert_entry(0, &leader)?;
        for (idx, (candidate, orig_checkout, orig_env)) in
            eligible_candidates.into_iter().enumerate()
        {
            let position = (idx + 1) as i64;
            connection
                .execute(
                    "UPDATE runs
                     SET status = 'running', phase = 'preflight', started_at = ?1,
                         environment_json = '{}', checkout = ?2
                     WHERE run_id = ?3 AND status = 'queued'",
                    params![started_at, &leader_checkout_str, candidate.run_id],
                )
                .map_err(map_database_error)?;
            connection
                .execute(
                    "INSERT OR REPLACE INTO land_batch_members
                     (leader_run_id, member_run_id, position, active, original_checkout, original_environment_json)
                     VALUES (?1, ?2, ?3, 1, ?4, ?5)",
                    params![
                        leader.run_id,
                        candidate.run_id,
                        position,
                        orig_checkout,
                        orig_env,
                    ],
                )
                .map_err(map_database_error)?;
            insert_entry(position, candidate)?;
        }
    }
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(json!({
        "leader_run_id": leader.run_id,
        "members": members,
    }))
}

pub fn batch_status(paths: &Paths, request: &BatchStatusRequest) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    ensure_land_batch_schema(&connection)?;
    let leader = load_verified_batch_leader(
        &connection,
        &request.run_id,
        request.worker_pid,
        &request.worker_start_token,
        &request.checkout,
        &request.head_sha,
        false,
    )?;
    let mut statement = connection
        .prepare(
            "SELECT runs.run_id, runs.status, runs.phase, runs.cancel_requested, land_batch_members.active
             FROM land_batch_members
             JOIN runs ON runs.run_id = land_batch_members.member_run_id
             WHERE land_batch_members.leader_run_id = ?1
             ORDER BY land_batch_members.position",
        )
        .map_err(map_database_error)?;
    let mut rows = statement
        .query(params![leader.run_id])
        .map_err(map_database_error)?;
    let mut member_rows: Vec<(String, String, String, bool, bool)> = Vec::new();
    while let Some(row) = rows.next().map_err(map_database_error)? {
        member_rows.push((
            row.get::<_, String>(0).map_err(map_database_error)?,
            row.get::<_, String>(1).map_err(map_database_error)?,
            row.get::<_, String>(2).map_err(map_database_error)?,
            row.get::<_, i64>(3).map_err(map_database_error)? != 0,
            row.get::<_, i64>(4).map_err(map_database_error)? != 0,
        ));
    }
    let local_images = crate::local_image::load_many(
        &connection,
        member_rows.iter().map(|(run_id, ..)| run_id.as_str()),
    )?;
    let members: Vec<Value> = member_rows
        .into_iter()
        .map(|(run_id, status, phase, cancel_requested, active)| {
            let stage = local_images
                .get(&run_id)
                .and_then(|record| record.stage.as_deref());
            json!({
                "run_id": run_id,
                "status": status,
                "phase": phase,
                "cancel_requested": cancel_requested,
                "active": active,
                "local_image_stage": stage,
            })
        })
        .collect();
    Ok(json!({
        "leader_run_id": leader.run_id,
        "cancel_requested": leader.cancel_requested,
        "excluded": batch_wait::exclusions(&connection, &leader.run_id)?,
        "screened_outcomes": batch_wait::outcomes(),
        "members": members,
    }))
}

fn verify_active_batch_member(
    connection: &Connection,
    leader_run_id: &str,
    member_run_id: &str,
) -> Result<RunRecord> {
    let active_for_leader: Option<i64> = connection
        .query_row(
            "SELECT active FROM land_batch_members
             WHERE leader_run_id = ?1 AND member_run_id = ?2",
            params![leader_run_id, member_run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?;
    if active_for_leader != Some(1) {
        return Err(AppError::new(
            "broker-land-phase-invalid",
            format!("run {member_run_id} is not an active member of batch {leader_run_id}"),
        ));
    }
    let member = load_run(connection, member_run_id)?;
    if member.kind != "land" || member.status != "running" {
        return Err(AppError::new(
            "broker-land-phase-invalid",
            format!("batch member {member_run_id} is not running"),
        ));
    }
    Ok(member)
}

pub fn advance_batch_member_phase(
    paths: &Paths,
    request: &BatchMemberPhaseRequest,
) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    ensure_land_batch_schema(&connection)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let _leader = load_verified_batch_leader(
        &connection,
        &request.run_id,
        request.worker_pid,
        &request.worker_start_token,
        &request.checkout,
        &request.head_sha,
        true,
    )?;
    let member = verify_active_batch_member(&connection, &request.run_id, &request.member_run_id)?;
    if member.cancel_requested {
        return Err(AppError::new(
            "broker-land-cancelled",
            "batch member cancellation committed before publication became authoritative",
        ));
    }
    let member_head = member.head_sha.clone().ok_or_else(|| {
        AppError::new(
            "broker-row-invalid",
            format!("batch member {} has no head SHA", member.run_id),
        )
    })?;
    apply_land_phase_update(
        &connection,
        &member,
        &request.phase,
        &member_head,
        request.new_head_sha.as_ref(),
        request.gate_exit_status,
    )?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    status(paths, &request.member_run_id)
}

fn try_reuse_gate_for_run(
    paths: &Paths,
    connection: &Connection,
    run: &RunRecord,
    allow_batch_gating: bool,
    image_id: Option<&str>,
) -> Result<Value> {
    let max_age = land_gate_reuse_max_age(paths)?;
    let phase_ok = run.phase == "preflight" || (allow_batch_gating && run.phase == "gating");
    if run.kind != "land" || run.status != "running" || !phase_ok {
        return Err(AppError::new(
            "broker-gate-reuse-invalid",
            "only a running land still in preflight may reuse a gate",
        ));
    }
    if run.cancel_requested {
        return Err(AppError::new(
            "broker-land-cancelled",
            "land cancellation committed before a gate could be reused",
        ));
    }
    if run.gate_exit_status.is_some() || run.gate_run_id.is_some() {
        return Err(AppError::new(
            "broker-gate-reuse-invalid",
            "land already carries a gate verdict",
        ));
    }
    if max_age.is_zero() {
        return Ok(json!({"reused": false, "run_id": Value::Null, "reason": "disabled"}));
    }
    let Some(head_sha) = run.head_sha.as_deref() else {
        return Ok(json!({"reused": false, "run_id": Value::Null, "reason": "no-receipt"}));
    };
    let command_json = serde_json::to_string(&run.command).map_err(|error| {
        AppError::new(
            "broker-row-invalid",
            format!("cannot encode land gate command: {error}"),
        )
    })?;
    let horizon = format!("-{} seconds", max_age.as_secs_f64());
    // A batch member is gated in its leader's worker, under the environment they share.
    let gating_run_id: String = if land_batch_schema_present(connection)? {
        connection
            .query_row(
                "SELECT leader_run_id FROM land_batch_members
                 WHERE member_run_id = ?1 AND active = 1",
                params![run.run_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(map_database_error)?
    } else {
        None
    }
    .unwrap_or_else(|| run.run_id.clone());
    let gating_placed = crate::overflow::live_placements(connection)?.contains_key(&gating_run_id);
    let gating_local_image =
        !gating_placed && crate::local_image::load(connection, &gating_run_id)?.is_some();
    if gating_local_image {
        if let Some(id) = image_id
            && !crate::local_image::is_image_id(id)
        {
            return Err(AppError::new(
                "broker-gate-reuse-invalid",
                "reuse --image-id must be a 64-character lowercase hex digest",
            ));
        }
        if image_id.is_none() {
            return Ok(json!({"reused": false, "run_id": Value::Null, "reason": "no-receipt"}));
        }
    } else if image_id.is_some() {
        return Err(AppError::new(
            "broker-gate-reuse-invalid",
            "reuse --image-id is only valid for local-image lands",
        ));
    }
    let Some(gate_environment) = recorded_gate_environment(connection, &gating_run_id)? else {
        return Ok(json!({"reused": false, "run_id": Value::Null, "reason": "no-receipt"}));
    };
    let mut statement = connection
        .prepare(
            "SELECT run_id, finished_at FROM runs
             WHERE kind = 'full' AND status = 'passed'
               AND repository_id = ?1 AND worktree_id = ?2
               AND head_sha = ?3 AND command_json = ?4
               AND finished_at IS NOT NULL
               AND finished_at >= strftime('%Y-%m-%dT%H:%M:%fZ', 'now', ?5)
               AND EXISTS (SELECT 1 FROM gate_environment_digests
                           WHERE gate_environment_digests.run_id = runs.run_id
                             AND gate_environment_digests.digest = ?6)
             ORDER BY sequence DESC",
        )
        .map_err(map_database_error)?;
    let candidates: Vec<(String, String)> = statement
        .query_map(
            params![
                run.repository_id,
                run.worktree_id,
                head_sha,
                command_json,
                horizon,
                gate_environment
            ],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .map_err(map_database_error)?
        .collect::<std::result::Result<_, _>>()
        .map_err(map_database_error)?;
    let gating_requires_bwrap = if gating_local_image {
        let scopes = crate::overflow::placement_scopes(
            connection,
            [gating_run_id.as_str(), run.run_id.as_str()],
        )?;
        let gating_bwrap = scopes[&gating_run_id].requires_bwrap();
        if gating_bwrap != scopes[&run.run_id].requires_bwrap() {
            return Ok(json!({"reused": false, "run_id": Value::Null, "reason": "no-receipt"}));
        }
        gating_bwrap
    } else {
        false
    };
    let candidate_scopes = if gating_local_image {
        crate::overflow::placement_scopes(
            connection,
            candidates.iter().map(|(cand_id, _)| cand_id.as_str()),
        )?
    } else {
        BTreeMap::new()
    };
    let mut matched = None;
    for (cand_id, finished_at) in candidates {
        let cand_placed =
            crate::overflow::placements_for(connection, [cand_id.as_str()])?.contains_key(&cand_id);
        let cand_local = crate::local_image::load(connection, &cand_id)?;
        let ok = if gating_local_image {
            !cand_placed
                && cand_local.is_some_and(|record| {
                    record.stage.as_deref() == Some("enter")
                        && record.image_id.as_deref() == image_id
                })
                && candidate_scopes[&cand_id].requires_bwrap() == gating_requires_bwrap
        } else {
            cand_placed || cand_local.is_none()
        };
        if ok {
            matched = Some((cand_id, finished_at));
            break;
        }
    }
    let Some((source, finished_at)) = matched else {
        return Ok(json!({"reused": false, "run_id": Value::Null, "reason": "no-receipt"}));
    };
    connection
        .execute(
            "UPDATE runs SET phase = 'gating', gate_exit_status = 0, gate_run_id = ?1
             WHERE run_id = ?2",
            params![source, run.run_id],
        )
        .map_err(map_database_error)?;
    if gating_local_image && let Some(expected_image_id) = image_id {
        let timestamp = now(connection)?;
        crate::local_image::record_reused(connection, &run.run_id, expected_image_id, &timestamp)?;
    }
    Ok(json!({
        "reused": true,
        "run_id": source,
        "finished_at": finished_at,
    }))
}

pub fn reuse_batch_member_gate(paths: &Paths, request: &BatchMemberReuseRequest) -> Result<Value> {
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    ensure_land_batch_schema(&connection)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let _leader = load_verified_batch_leader(
        &connection,
        &request.run_id,
        request.worker_pid,
        &request.worker_start_token,
        &request.checkout,
        &request.head_sha,
        true,
    )?;
    let member = verify_active_batch_member(&connection, &request.run_id, &request.member_run_id)?;
    let outcome = try_reuse_gate_for_run(
        paths,
        &connection,
        &member,
        true,
        request.image_id.as_deref(),
    )?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    Ok(outcome)
}

/// Make a batch member's log a copy of its leader's, before the transaction that ends the member
/// commits: a client following the member prints its log once it sees the row has ended.
///
/// The caller holds the database write lock. A reasoned cancellation requires the finished log
/// before its terminal state can commit. Other members retain best-effort copying.
fn copy_leader_log_to_member(paths: &Paths, leader_run_id: &str, member: &RunRecord) -> Result<()> {
    let member_run_id = member.run_id.as_str();
    if leader_run_id == member_run_id {
        return Ok(());
    }
    if let Some(reason) = &member.cancellation_reason {
        validate_identifier(leader_run_id, "run ID")?;
        validate_identifier(member_run_id, "run ID")?;
        return write_batch_cancellation_log(paths, leader_run_id, member_run_id, reason);
    }
    let source = paths.logs.join(format!("{leader_run_id}.log"));
    let target = paths.logs.join(format!("{member_run_id}.log"));
    match fs::copy(&source, &target) {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && !source.exists() => {}
        Err(error) => eprintln!(
            "AGCoord: incident: cannot copy the log of batch leader {leader_run_id} at {} to \
             member {member_run_id} at {}: {error}; the member's log does not hold the batch log",
            source.display(),
            target.display()
        ),
    }
    Ok(())
}

fn write_batch_cancellation_log(
    paths: &Paths,
    leader_run_id: &str,
    member_run_id: &str,
    reason: &str,
) -> Result<()> {
    let source = paths.logs.join(format!("{leader_run_id}.log"));
    let target = paths.logs.join(format!("{member_run_id}.log"));
    let staging = target.with_extension("tmp");
    let write = || -> std::io::Result<()> {
        // The database writer lock makes this member's staging path exclusive. A
        // retry can discard the incomplete file left by a process that crashed.
        match fs::remove_file(&staging) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let mut log = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(&staging)?;
        match OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&source)
        {
            Ok(mut leader_log) => {
                if std::io::copy(&mut leader_log, &mut log)? > 0 {
                    log.seek(SeekFrom::End(-1))?;
                    let mut last = [0];
                    log.read_exact(&mut last)?;
                    if last[0] != b'\n' {
                        log.write_all(b"\n")?;
                    }
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        log.write_all(cancellation_reason_line(reason).as_bytes())?;
        log.sync_all()?;
        fs::rename(&staging, &target)?;
        File::open(&paths.logs)?.sync_all()
    };
    write().map_err(|error| {
        let _ = fs::remove_file(&staging);
        AppError::new(
            BATCH_LOG_UNAVAILABLE,
            format!("cannot finish the cancellation log of {member_run_id}: {error}"),
        )
    })
}

fn batch_log_retry_notice(error: &AppError) -> String {
    format!(
        "AGCoord: incident ({}): {}. Will retry the member's log.",
        error.code, error
    )
}

pub fn finish_batch_member(
    paths: &Paths,
    request: &BatchMemberFinishRequest,
    crash_after_commit: bool,
    report_incident: bool,
) -> Result<Value> {
    if !(0..=255).contains(&request.exit_status) {
        return Err(AppError::new(
            "broker-land-result-invalid",
            "batch member exit status must be from 0 to 255",
        ));
    }
    if request.member_run_id == request.run_id {
        return Err(AppError::new(
            "broker-land-result-invalid",
            "batch leader reports its own result via report",
        ));
    }
    let _owner = owner_info(paths)?;
    let connection = open_protocol5(paths)?;
    ensure_land_batch_schema(&connection)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    let _leader = load_verified_batch_leader(
        &connection,
        &request.run_id,
        request.worker_pid,
        &request.worker_start_token,
        &request.checkout,
        &request.head_sha,
        false,
    )?;
    let member = verify_active_batch_member(&connection, &request.run_id, &request.member_run_id)?;
    match copy_leader_log_to_member(paths, &request.run_id, &member) {
        Err(error) if error.code == BATCH_LOG_UNAVAILABLE => {
            // Keep the active member and its cancellation request for reconciliation.
            // A native subprocess receipt must keep stderr empty, even when the leader's
            // log is also unwritable.
            let _ = append_log_block(
                paths,
                &request.run_id,
                &format!("{}\n", batch_log_retry_notice(&error)),
                false,
            );
            return status_in_transaction(paths, &connection, &member.run_id);
        }
        result => result?,
    }
    let effective_gate = request.gate_exit_status.or(member.gate_exit_status);
    let (member_status, exit_status, failure_reason): (&str, i64, Option<String>) =
        if member.cancel_requested {
            ("cancelled", 130, None)
        } else if request.exit_status == 0 {
            ("passed", 0, None)
        } else {
            let inferred = if let Some(explicit) = &request.failure_reason {
                explicit.clone()
            } else if effective_gate.is_some_and(|code| code != 0) && member.phase == "gating" {
                "gate-failed".to_owned()
            } else {
                publication_exit_reason(request.exit_status).to_owned()
            };
            ("failed", request.exit_status, Some(inferred))
        };
    let finished_at = now(&connection)?;
    connection
        .execute(
            "UPDATE runs
             SET status = ?1, phase = 'complete', finished_at = ?2,
                 exit_status = ?3, reported_exit_status = ?3,
                 failure_reason = ?4, gate_exit_status = COALESCE(?5, gate_exit_status),
                 environment_json = '{}'
             WHERE run_id = ?6",
            params![
                member_status,
                finished_at,
                exit_status,
                failure_reason,
                request.gate_exit_status,
                member.run_id,
            ],
        )
        .map_err(map_database_error)?;
    if report_incident && failure_reason.as_deref() == Some(crate::local_image::FAILURE_REASON) {
        let record = crate::local_image::load(&connection, &member.run_id)?;
        let step = record
            .as_ref()
            .and_then(|r| r.failed_step.as_deref())
            .unwrap_or("enter");
        let detail = record
            .as_ref()
            .and_then(|r| r.failed_detail.as_deref())
            .unwrap_or("executor exited before entering the image");
        eprintln!(
            "AGCoord: incident: run {} did not start, because its image is not usable (step {step}): {detail}",
            member.run_id
        );
    }
    connection
        .execute(
            "UPDATE land_batch_members SET active = 0, original_environment_json = '{}'
             WHERE member_run_id = ?1",
            params![member.run_id],
        )
        .map_err(map_database_error)?;
    connection
        .execute(
            "UPDATE land_batch_entries
             SET final_status = ?1, final_failure_reason = ?2
             WHERE batch_id = (
                 SELECT batch_id FROM land_batches
                 WHERE leader_run_id = ?3
                 ORDER BY batch_id DESC LIMIT 1
             ) AND member_run_id = ?4",
            params![member_status, failure_reason, request.run_id, member.run_id],
        )
        .map_err(map_database_error)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    if crash_after_commit {
        std::process::exit(86);
    }
    status(paths, &request.member_run_id)
}

/// Finalize or re-queue any still-active batch followers inside the leader's finish transaction.
///
/// A follower that ends with its leader gets a copy of the leader's log before that transaction
/// commits, so the caller writes the leader's own last lines first.
pub fn reconcile_batch_on_leader_exit(
    paths: &Paths,
    connection: &Connection,
    leader: &RunRecord,
    leader_status: &str,
    leader_exit_status: i64,
    leader_failure_reason: Option<&str>,
) -> Result<()> {
    ensure_land_batch_schema(connection)?;
    let finished_at = now(connection)?;
    let active_batch_id: Option<i64> = connection
        .query_row(
            "SELECT batch_id FROM land_batches
             WHERE leader_run_id = ?1
             ORDER BY batch_id DESC LIMIT 1",
            params![leader.run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?;
    if let Some(batch_id) = active_batch_id {
        if leader_status == "requeued" {
            connection
                .execute(
                    "UPDATE land_batch_entries
                     SET requeued = 1, final_status = 'requeued', final_failure_reason = NULL
                     WHERE batch_id = ?1 AND member_run_id = ?2",
                    params![batch_id, leader.run_id],
                )
                .map_err(map_database_error)?;
        } else {
            connection
                .execute(
                    "UPDATE land_batch_entries
                     SET final_status = ?1, final_failure_reason = ?2
                     WHERE batch_id = ?3 AND member_run_id = ?4",
                    params![
                        leader_status,
                        // A leader that already published passes, whatever ended its batch.
                        leader_failure_reason.filter(|_| leader_status != "passed"),
                        batch_id,
                        leader.run_id
                    ],
                )
                .map_err(map_database_error)?;
        }
        let aborted_step_outcome = if leader.cancel_requested || leader_status == "cancelled" {
            "cancelled"
        } else if matches!(leader_status, "interrupted" | "requeued") {
            "interrupted"
        } else {
            leader_failure_reason.unwrap_or("merge-error")
        };
        connection
            .execute(
                "UPDATE land_batch_steps
                 SET finished_at = ?1, outcome = ?2
                 WHERE batch_id = ?3 AND outcome = 'running'",
                params![finished_at, aborted_step_outcome, batch_id],
            )
            .map_err(map_database_error)?;
    }
    connection
        .execute(
            "DELETE FROM land_batch_slices WHERE leader_run_id = ?1",
            params![leader.run_id],
        )
        .map_err(map_database_error)?;
    let mut statement = connection
        .prepare(
            "SELECT member_run_id, original_checkout, original_environment_json
             FROM land_batch_members
             WHERE leader_run_id = ?1 AND active = 1",
        )
        .map_err(map_database_error)?;
    let rows = statement
        .query_map(params![leader.run_id], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(map_database_error)?;
    let entries: Vec<(String, String, String)> = rows
        .collect::<std::result::Result<_, _>>()
        .map_err(map_database_error)?;
    connection
        .execute(
            "DELETE FROM land_batch_members WHERE leader_run_id = ?1 AND member_run_id = ?1",
            params![leader.run_id],
        )
        .map_err(map_database_error)?;
    let leader_requeue = (leader.cancel_requested
        || matches!(leader_status, "cancelled" | "interrupted" | "requeued"))
        && !crate::claims::publication_authority(connection, leader)?;
    // The hook's rejection is the leader's own. A follower still active behind it was never
    // judged, even when an earlier member of the batch already published.
    let leader_rejected = leader_failure_reason == Some(HOST_PREFLIGHT_FAILED);
    for (member_id, orig_checkout, orig_env) in entries {
        if member_id == leader.run_id {
            continue;
        }
        let Ok(member) = load_run(connection, &member_id) else {
            continue;
        };
        if member.status != "running" {
            connection
                .execute(
                    "UPDATE land_batch_members SET active = 0, original_environment_json = '{}'
             WHERE member_run_id = ?1",
                    params![member_id],
                )
                .map_err(map_database_error)?;
            if let Some(batch_id) = active_batch_id {
                connection
                    .execute(
                        "UPDATE land_batch_entries
                         SET final_status = COALESCE(final_status, ?1),
                             final_failure_reason = COALESCE(final_failure_reason, ?2)
                         WHERE batch_id = ?3 AND member_run_id = ?4",
                        params![member.status, member.failure_reason, batch_id, member_id],
                    )
                    .map_err(map_database_error)?;
            }
            continue;
        }
        if (leader_requeue || (leader_rejected && member.phase != "publishing"))
            && !member.cancel_requested
        {
            connection
                .execute(
                    "UPDATE runs
                     SET status = 'queued', phase = 'queued', started_at = NULL,
                         finished_at = NULL, exit_status = NULL, reported_exit_status = NULL,
                         failure_reason = NULL, gate_exit_status = NULL, gate_run_id = NULL,
                         checkout = ?1, environment_json = ?2
                     WHERE run_id = ?3",
                    params![orig_checkout, orig_env, member_id],
                )
                .map_err(map_database_error)?;
            connection
                .execute(
                    "DELETE FROM land_batch_members WHERE member_run_id = ?1",
                    params![member_id],
                )
                .map_err(map_database_error)?;
            crate::local_image::reset_attempt(connection, &member_id)?;
            if let Some(batch_id) = active_batch_id {
                connection
                    .execute(
                        "UPDATE land_batch_entries
                         SET requeued = 1, final_status = 'requeued', final_failure_reason = NULL
                         WHERE batch_id = ?1 AND member_run_id = ?2",
                        params![batch_id, member_id],
                    )
                    .map_err(map_database_error)?;
            }
        } else {
            let (status, exit_status, failure_reason) = if member.cancel_requested {
                ("cancelled", 130, None)
            } else {
                (
                    "failed",
                    leader_exit_status,
                    Some(
                        leader_failure_reason
                            .filter(|_| !leader_rejected)
                            .unwrap_or("batch-leader-failed"),
                    ),
                )
            };
            match copy_leader_log_to_member(paths, &leader.run_id, &member) {
                Err(error) if error.code == BATCH_LOG_UNAVAILABLE => {
                    // This active follower already shares the leader's allocation. Leaving
                    // the membership live lets the leader release its slot while the
                    // member retains its cancellation request and the source of its log.
                    eprintln!("{}", batch_log_retry_notice(&error));
                    continue;
                }
                result => result?,
            }
            record_reconciled_batch_member(
                connection,
                &member_id,
                active_batch_id,
                &finished_at,
                (status, exit_status, failure_reason),
            )?;
        }
    }
    Ok(())
}

fn record_reconciled_batch_member(
    connection: &Connection,
    member_id: &str,
    batch_id: Option<i64>,
    finished_at: &str,
    (status, exit_status, failure_reason): (&str, i64, Option<&str>),
) -> Result<()> {
    connection
        .execute(
            "UPDATE runs SET status = ?1, phase = 'complete', finished_at = ?2,
                 exit_status = ?3, failure_reason = ?4, environment_json = '{}'
             WHERE run_id = ?5",
            params![status, finished_at, exit_status, failure_reason, member_id],
        )
        .map_err(map_database_error)?;
    connection
        .execute(
            "UPDATE land_batch_members SET active = 0, original_environment_json = '{}'
             WHERE member_run_id = ?1",
            params![member_id],
        )
        .map_err(map_database_error)?;
    if let Some(batch_id) = batch_id {
        connection
            .execute(
                "UPDATE land_batch_entries SET final_status = ?1, final_failure_reason = ?2
                 WHERE batch_id = ?3 AND member_run_id = ?4",
                params![status, failure_reason, batch_id, member_id],
            )
            .map_err(map_database_error)?;
    }
    Ok(())
}

// A cancelled follower left active after its leader releases the batch is waiting for its
// log. The relationship and cancellation request survive a broker restart. The follower's
// repository barrier prevents a requeued leader from starting another batch in the meantime.
const PENDING_BATCH_LOGS: &str = "SELECT m.member_run_id, m.leader_run_id
    FROM land_batch_members m
    JOIN runs member ON member.run_id = m.member_run_id
    JOIN runs leader ON leader.run_id = m.leader_run_id
    WHERE m.active = 1 AND m.member_run_id != m.leader_run_id
      AND member.status = 'running' AND member.cancel_requested = 1
      AND member.worker_pid IS NULL AND leader.status != 'running'";

/// Deferred logs are durable and own no worker. A stopping broker leaves them for its successor.
pub fn has_running_work_to_stop(connection: &Connection) -> Result<bool> {
    connection
        .query_row(
            &format!(
                "WITH pending AS ({PENDING_BATCH_LOGS})
                 SELECT EXISTS(
                     SELECT 1 FROM runs WHERE status = 'running'
                       AND run_id NOT IN (SELECT member_run_id FROM pending)
                 )"
            ),
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)
}

pub fn retry_pending_batch_logs(paths: &Paths, connection: &mut Connection) -> Result<()> {
    let pending = {
        let mut statement = connection
            .prepare(&format!("{PENDING_BATCH_LOGS} ORDER BY member.sequence"))
            .map_err(map_database_error)?;
        statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(map_database_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(map_database_error)?
    };
    if pending.is_empty() {
        return Ok(());
    }
    let transaction = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(map_database_error)?;
    for (member_id, leader_id) in pending {
        // Reload the member under the write lock to use the latest operator reason.
        let member = load_run(&transaction, &member_id)?;
        match copy_leader_log_to_member(paths, &leader_id, &member) {
            Err(error) if error.code == BATCH_LOG_UNAVAILABLE => continue,
            result => result?,
        }
        let batch_id = transaction
            .query_row(
                "SELECT MAX(entries.batch_id)
                 FROM land_batch_entries entries JOIN land_batches batches USING (batch_id)
                 WHERE entries.member_run_id = ?1 AND batches.leader_run_id = ?2",
                params![member_id, leader_id],
                |row| row.get::<_, Option<i64>>(0),
            )
            .map_err(map_database_error)?;
        record_reconciled_batch_member(
            &transaction,
            &member_id,
            batch_id,
            &now(&transaction)?,
            ("cancelled", 130, None),
        )?;
    }
    transaction.commit().map_err(map_database_error)
}

pub fn is_terminal(status: &str) -> bool {
    matches!(status, "passed" | "failed" | "cancelled" | "interrupted")
}

fn live_run_ids(connection: &Connection) -> Result<Vec<String>> {
    let mut statement = connection
        .prepare("SELECT run_id FROM runs WHERE status IN ('queued', 'running') ORDER BY sequence")
        .map_err(map_database_error)?;
    statement
        .query_map([], |row| row.get(0))
        .map_err(map_database_error)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(map_database_error)
}

fn backup_database(paths: &Paths, connection: &Connection, from_protocol: u64) -> Result<PathBuf> {
    let (busy, log_frames, checkpointed): (i64, i64, i64) = connection
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .map_err(|error| {
            AppError::new(
                "broker-migration-backup-failed",
                format!("cannot checkpoint migration source: {error}"),
            )
        })?;
    if busy != 0 || (log_frames >= 0 && checkpointed != log_frames) {
        return Err(AppError::new(
            "broker-migration-backup-failed",
            "cannot checkpoint every migration source WAL frame",
        ));
    }
    let mut backup = paths
        .state_dir
        .join(format!("queue.sqlite3.protocol{from_protocol}.bak"));
    for generation in 0..10_000_u64 {
        if !backup.exists() {
            break;
        }
        verify_migration_backup(&backup, from_protocol)?;
        backup = paths.state_dir.join(format!(
            "queue.sqlite3.protocol{from_protocol}.{}.bak",
            generation + 1
        ));
    }
    if backup.exists() {
        return Err(AppError::new(
            "broker-migration-backup-failed",
            "cannot allocate a fresh migration backup name",
        ));
    }
    connection
        .execute("VACUUM INTO ?1", params![backup.to_string_lossy()])
        .map_err(|error| {
            AppError::new(
                "broker-migration-backup-failed",
                format!("cannot create migration backup: {error}"),
            )
        })?;
    fs::set_permissions(&backup, fs::Permissions::from_mode(0o600)).map_err(|error| {
        AppError::new(
            "broker-migration-backup-failed",
            format!("cannot protect migration backup: {error}"),
        )
    })?;
    sync_file(&backup)?;
    sync_file(&paths.state_dir)?;
    verify_migration_backup(&backup, from_protocol)?;
    Ok(backup)
}

fn verify_migration_backup(path: &Path, expected_protocol: u64) -> Result<()> {
    let invalid = || {
        AppError::new(
            "broker-migration-backup-invalid",
            "migration backup is missing, public, corrupt, or has the wrong protocol",
        )
    };
    let details = fs::symlink_metadata(path).map_err(|_| invalid())?;
    // SAFETY: geteuid takes no arguments and has no preconditions.
    if details.file_type().is_symlink()
        || !details.is_file()
        || details.uid() != unsafe { libc::geteuid() }
        || details.mode() & 0o777 != 0o600
    {
        return Err(invalid());
    }
    let backup = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|_| invalid())?;
    if protocol(&backup).map_err(|_| invalid())? != expected_protocol {
        return Err(invalid());
    }
    let integrity: String = backup
        .query_row("PRAGMA quick_check", [], |row| row.get(0))
        .map_err(|_| invalid())?;
    if integrity != "ok" {
        return Err(invalid());
    }
    if expected_protocol == 4 {
        validate_schema(&backup).map_err(|_| invalid())?;
        load_runs(&backup).map_err(|_| invalid())?;
        if !live_run_ids(&backup).map_err(|_| invalid())?.is_empty() {
            return Err(invalid());
        }
    }
    Ok(())
}

fn migrate_protocol_1_to_2(connection: &Connection) -> Result<()> {
    connection
        .execute_batch(RUNS_V2_SCHEMA)
        .map_err(map_database_error)?;
    connection
        .execute_batch(
            "INSERT INTO runs_v2 (
                sequence, run_id, status, kind, phase, label, agent,
                repository_id, repository, worktree_id, checkout, branch,
                head_sha, barrier, resources_json, gate_run_id,
                publication_adapter, publication_request, failure_reason,
                gate_exit_status, reported_exit_status, caller_pid,
                command_json, environment_json, created_at, started_at,
                finished_at, exit_status, worker_pid, worker_start_token,
                cancel_requested, cancel_requested_at
             )
             SELECT sequence, run_id, status, kind, 'complete', label, agent,
                    repository_id, repository, worktree_id, checkout, branch,
                    head_sha, barrier, resources_json, gate_run_id,
                    publication_adapter, publication_request, failure_reason,
                    NULL, NULL, caller_pid, command_json, environment_json,
                    created_at, started_at, finished_at, exit_status, worker_pid,
                    worker_start_token, cancel_requested, cancel_requested_at
             FROM runs ORDER BY sequence;
             DROP TABLE runs;
             ALTER TABLE runs_v2 RENAME TO runs;
             CREATE INDEX runs_status_sequence ON runs(status, sequence);
             CREATE INDEX runs_repository_sequence ON runs(repository_id, sequence);",
        )
        .map_err(map_database_error)?;
    set_metadata(connection, "protocol", "2")
}

fn migrate_protocol_2_to_3(connection: &Connection) -> Result<()> {
    connection
        .execute_batch(
            "ALTER TABLE runs ADD COLUMN resource_contract_json
                 TEXT NOT NULL DEFAULT '{}';
             ALTER TABLE runs ADD COLUMN resource_receipt_json
                 TEXT NOT NULL DEFAULT '{}';
             ALTER TABLE runs ADD COLUMN resource_state_json
                 TEXT NOT NULL DEFAULT '{}';",
        )
        .map_err(map_database_error)?;
    let rows = {
        let mut statement = connection
            .prepare("SELECT run_id, resources_json FROM runs ORDER BY sequence")
            .map_err(map_database_error)?;
        statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(map_database_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(map_database_error)?
    };
    for (run_id, encoded) in rows {
        let resources: BTreeMap<String, u64> = serde_json::from_str(&encoded).map_err(|_| {
            AppError::new(
                "broker-migration-row-invalid",
                format!("cannot migrate run {run_id}: invalid stored resources"),
            )
        })?;
        if resources.is_empty()
            || resources.iter().any(|(name, units)| {
                !identifier_valid(name) || *units == 0 || *units > i64::MAX as u64
            })
        {
            return Err(AppError::new(
                "broker-migration-row-invalid",
                format!("cannot migrate run {run_id}: invalid stored resources"),
            ));
        }
        let receipt = json!({
            "requested": resources,
            "applied": {},
            "peak": {},
            "events": [],
        });
        connection
            .execute(
                "UPDATE runs SET resource_contract_json = ?1,
                    resource_receipt_json = ?2, resource_state_json = '{}'
                 WHERE run_id = ?3",
                params![
                    serde_json::to_string(
                        &resource_contract(&resources, &BTreeMap::new()).unwrap(),
                    )
                    .unwrap(),
                    serde_json::to_string(&receipt).unwrap(),
                    run_id,
                ],
            )
            .map_err(map_database_error)?;
    }
    set_metadata(connection, "protocol", "3")
}

fn migrate_protocol_3_to_4(connection: &Connection) -> Result<()> {
    connection
        .execute_batch(LEASE_SCHEMA)
        .map_err(map_database_error)?;
    set_metadata(connection, "protocol", "4")
}

pub fn migrate(state_dir: &Path) -> Result<Value> {
    prepare_private_directory(state_dir)?;
    let paths = Paths::new(state_dir).configured()?;
    if !paths.database.is_file() {
        return Err(AppError::new(
            "broker-state-missing",
            "no coordinator database exists to migrate",
        ));
    }
    let _owner = OwnerLock::acquire_with_retry(state_dir, OWNER_LOCK_RETRY, None)?;
    let connection = connect(&paths)?;
    let from_protocol = protocol(&connection)?;
    let source_maintenance = maintenance_record(&connection)?;
    if from_protocol < 4 && source_maintenance.is_some() {
        return Err(AppError::new(
            "broker-maintenance-invalid",
            "durable maintenance metadata requires protocol 4 or 5",
        ));
    }
    if from_protocol == PROTOCOL {
        validate_schema(&connection)?;
        load_runs(&connection)?;
        if metadata(&connection, "owner_implementation")?.as_deref() != Some("rust-native")
            || metadata(&connection, "schema_fingerprint")?.as_deref() != Some(SCHEMA_FINGERPRINT)
        {
            return Err(AppError::new(
                "broker-schema-invalid",
                "protocol-5 owner metadata or schema fingerprint is invalid",
            ));
        }
        return Ok(json!({
            "changed": false,
            "from_protocol": PROTOCOL,
            "to_protocol": PROTOCOL,
        }));
    }
    if !(1..=4).contains(&from_protocol) {
        return Err(AppError::new(
            "broker-protocol-unsupported",
            format!("no migration from protocol {from_protocol} to {PROTOCOL} is defined"),
        ));
    }
    let live = live_run_ids(&connection)?;
    if !live.is_empty() {
        return Err(AppError::new(
            "broker-migration-live-runs",
            format!("cannot migrate with live runs: {}", live.join(", ")),
        ));
    }
    let source_backup = backup_database(&paths, &connection, from_protocol)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    if protocol(&connection)? != from_protocol || !live_run_ids(&connection)?.is_empty() {
        return Err(AppError::new(
            "broker-migration-state-changed",
            "coordinator state changed while its migration backup was created",
        ));
    }
    let mut current_protocol = from_protocol;
    if current_protocol == 1 {
        migrate_protocol_1_to_2(&connection)?;
        current_protocol = 2;
    }
    if current_protocol == 2 {
        migrate_protocol_2_to_3(&connection)?;
        current_protocol = 3;
    }
    if current_protocol == 3 {
        migrate_protocol_3_to_4(&connection)?;
        current_protocol = 4;
    }
    debug_assert_eq!(current_protocol, 4);
    validate_schema(&connection)?;
    load_runs(&connection)?;
    maintenance_record(&connection)?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;

    let backup = if from_protocol == 4 {
        source_backup
    } else {
        backup_database(&paths, &connection, 4)?
    };
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    if protocol(&connection)? != 4 || !live_run_ids(&connection)?.is_empty() {
        return Err(AppError::new(
            "broker-migration-state-changed",
            "coordinator state changed before native ownership was committed",
        ));
    }
    validate_schema(&connection)?;
    load_runs(&connection)?;
    let gate_floor: i64 = connection
        .query_row(
            "SELECT COALESCE(MAX(sequence), 0) + 1 FROM runs",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    set_metadata(&connection, "owner_implementation", "rust-native")?;
    set_metadata(&connection, "schema_fingerprint", SCHEMA_FINGERPRINT)?;
    set_metadata(&connection, "native_gate_floor", &gate_floor.to_string())?;
    set_metadata(&connection, "migration_from", &from_protocol.to_string())?;
    set_metadata(
        &connection,
        "migration_backup",
        backup.file_name().unwrap().to_string_lossy().as_ref(),
    )?;
    set_metadata(&connection, "protocol", &PROTOCOL.to_string())?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    connection
        .pragma_update(None, "journal_mode", "WAL")
        .map_err(map_database_error)?;
    ensure_snapshot_indexes(&connection)?;
    let verified = open_protocol5(&paths)?;
    load_runs(&verified)?;
    Ok(json!({
        "changed": true,
        "from_protocol": from_protocol,
        "to_protocol": PROTOCOL,
    }))
}

pub fn rollback(state_dir: &Path) -> Result<Value> {
    prepare_private_directory(state_dir)?;
    let paths = Paths::new(state_dir).configured()?;
    let _owner = OwnerLock::acquire_with_retry(state_dir, OWNER_LOCK_RETRY, None)?;
    let connection = connect(&paths)?;
    let from_protocol = protocol(&connection)?;
    if from_protocol == 4 {
        validate_schema(&connection)?;
        load_runs(&connection)?;
        return Ok(json!({"changed": false, "from_protocol": 4, "to_protocol": 4}));
    }
    if from_protocol != PROTOCOL {
        return Err(AppError::new(
            "broker-protocol-unsupported",
            "rollback requires protocol 5",
        ));
    }
    let maintenance = maintenance_record(&connection)?;
    let live = live_run_ids(&connection)?;
    if !live.is_empty() {
        return Err(AppError::new(
            "broker-migration-live-runs",
            format!("cannot roll back with live runs: {}", live.join(", ")),
        ));
    }
    let backup_name = metadata(&connection, "migration_backup")?.ok_or_else(|| {
        AppError::new(
            "broker-migration-backup-invalid",
            "protocol-5 state has no migration backup record",
        )
    })?;
    let backup = paths.state_dir.join(backup_name);
    if !backup.is_file() {
        return Err(AppError::new(
            "broker-migration-backup-invalid",
            "protocol-4 migration backup is missing or invalid",
        ));
    }
    let backup_connection = Connection::open(&backup).map_err(map_database_error)?;
    if protocol(&backup_connection)? != 4 {
        return Err(AppError::new(
            "broker-migration-backup-invalid",
            "protocol-4 migration backup is missing or invalid",
        ));
    }
    validate_schema(&backup_connection).map_err(|_| {
        AppError::new(
            "broker-migration-backup-invalid",
            "protocol-4 migration backup has an invalid schema",
        )
    })?;
    load_runs(&backup_connection).map_err(|_| {
        AppError::new(
            "broker-migration-backup-invalid",
            "protocol-4 migration backup has invalid history",
        )
    })?;
    if !live_run_ids(&backup_connection)?.is_empty() {
        return Err(AppError::new(
            "broker-migration-backup-invalid",
            "protocol-4 migration backup contains live runs",
        ));
    }
    drop(backup_connection);
    validate_schema(&connection)?;
    load_runs(&connection)?;
    connection
        .execute(
            "ATTACH DATABASE ?1 AS rollback_backup",
            params![backup.to_string_lossy()],
        )
        .map_err(map_database_error)?;
    connection
        .execute_batch("BEGIN IMMEDIATE")
        .map_err(map_database_error)?;
    if protocol(&connection)? != PROTOCOL || !live_run_ids(&connection)?.is_empty() {
        return Err(AppError::new(
            "broker-migration-state-changed",
            "coordinator state changed before rollback acquired the database",
        ));
    }
    remove_maintenance_guards(&connection)?;
    let cutoff: i64 = connection
        .query_row("SELECT COALESCE(MAX(sequence), 0) FROM runs", [], |row| {
            row.get(0)
        })
        .map_err(map_database_error)?;
    // A legacy backup may lack the reason column, while a backup made after a
    // previous rollback can already contain reasoned native history.
    let backup_has_reason = cancellation_reason_column_present(&connection, "rollback_backup")?;
    if backup_has_reason {
        ensure_cancellation_reason_column(&connection)?;
    }
    let backup_has_promotion = promotion_columns_present(&connection, "rollback_backup")?;
    if backup_has_promotion {
        ensure_promotion_schema(&connection)?;
    }
    let backup_has_limit = crate::runtime_limit::column_present(&connection, "rollback_backup")?;
    if backup_has_limit {
        crate::runtime_limit::ensure_schema(&connection)?;
    }
    let columns = |reason: bool, promotion: bool, limit: bool| {
        let mut names = REQUIRED_RUN_COLUMNS.to_vec();
        if reason {
            names.push("cancellation_reason");
        }
        if promotion {
            names.extend(PROMOTION_COLUMNS.map(|(name, _)| name));
        }
        if limit {
            names.push(crate::runtime_limit::COLUMN);
        }
        names.join(", ")
    };
    let native_columns = columns(
        cancellation_reason_column_present(&connection, "main")?,
        promotion_columns_present(&connection, "main")?,
        crate::runtime_limit::column_present(&connection, "main")?,
    );
    let backup_columns = columns(backup_has_reason, backup_has_promotion, backup_has_limit);
    connection
        .execute_batch(&format!(
            "CREATE TEMP TABLE native_terminal_runs AS
                 SELECT {native_columns} FROM runs
                 WHERE status IN ('passed', 'failed', 'cancelled', 'interrupted');
             CREATE TEMP TABLE native_terminal_leases AS
                 SELECT child_cpu_leases.* FROM child_cpu_leases
                 JOIN runs USING (run_id)
                 WHERE runs.status IN ('passed', 'failed', 'cancelled', 'interrupted');
             DROP TABLE IF EXISTS claim_samples;
             DROP TABLE IF EXISTS run_claims;
             DELETE FROM child_cpu_leases;
             DELETE FROM runs;
             DELETE FROM coordinator_meta;
             INSERT INTO coordinator_meta SELECT * FROM rollback_backup.coordinator_meta;
             INSERT INTO runs ({backup_columns})
                 SELECT {backup_columns} FROM rollback_backup.runs ORDER BY sequence;
             INSERT OR IGNORE INTO runs ({native_columns})
                 SELECT {native_columns} FROM native_terminal_runs ORDER BY sequence;
             INSERT INTO child_cpu_leases
                 SELECT * FROM rollback_backup.child_cpu_leases ORDER BY sequence;
             INSERT OR IGNORE INTO child_cpu_leases
                 SELECT * FROM native_terminal_leases ORDER BY sequence;
             DELETE FROM coordinator_meta WHERE key = 'claim_learning_floor';",
        ))
        .map_err(map_database_error)?;
    connection
        .execute(
            "DELETE FROM coordinator_meta WHERE key IN (
                'maintenance_state', 'maintenance_id',
                'maintenance_reason', 'maintenance_started_at'
             )",
            [],
        )
        .map_err(map_database_error)?;
    if let Some(maintenance) = &maintenance {
        for (key, value) in [
            ("maintenance_state", maintenance.state.as_str()),
            ("maintenance_id", maintenance.drain_id.as_str()),
            ("maintenance_reason", maintenance.reason.as_str()),
            ("maintenance_started_at", maintenance.started_at.as_str()),
        ] {
            set_metadata(&connection, key, value)?;
        }
        install_maintenance_guards(&connection)?;
    }
    set_metadata(
        &connection,
        "invalid_gate_through_sequence",
        &cutoff.to_string(),
    )?;
    set_metadata(&connection, "protocol", "4")?;
    connection
        .execute_batch("COMMIT")
        .map_err(map_database_error)?;
    connection
        .execute_batch("DETACH DATABASE rollback_backup")
        .map_err(map_database_error)?;
    validate_schema(&connection)?;
    load_runs(&connection)?;
    maintenance_record(&connection)?;
    Ok(json!({"changed": true, "from_protocol": PROTOCOL, "to_protocol": 4}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_image_gate_digest_ignores_the_workstation_key_a_native_gate_compares() {
        let submitted = |local: Option<&str>| {
            let mut environment = BTreeMap::from([
                ("GATE_MODE".to_owned(), "shared".to_owned()),
                (
                    GATE_ENVIRONMENT_ENV.to_owned(),
                    r#"["GATE_MODE","GOOGLE_APPLICATION_CREDENTIALS"]"#.to_owned(),
                ),
            ]);
            if let Some(key) = local {
                environment.insert(
                    crate::overflow::LOCAL_ENVIRONMENT_ENV.to_owned(),
                    format!(r#"{{"GOOGLE_APPLICATION_CREDENTIALS":"{key}"}}"#),
                );
            }
            environment
        };
        let digest = |environment: &BTreeMap<String, String>, mode| {
            gate_environment_digest(&gate_environment_key(environment, mode).unwrap())
        };
        let first = submitted(Some("/home/first/.config/agcoord/result-cache-client.json"));
        let second = submitted(Some(
            "/home/second/.config/agcoord/result-cache-client.json",
        ));
        let without = submitted(None);
        // In an image the key is always at one sandbox path, so where a submitter keeps it,
        // or whether it has one, never splits a batch.
        let image = digest(&first, GateEnvironmentMode::LocalImage);
        assert_eq!(image, digest(&second, GateEnvironmentMode::LocalImage));
        assert_eq!(image, digest(&without, GateEnvironmentMode::LocalImage));
        // A native gate receives the host path itself, which is compared.
        let native = GateEnvironmentMode::NativeLocal("/usr/bin:/bin");
        assert_ne!(digest(&first, native), digest(&second, native));
        assert_ne!(digest(&first, native), digest(&without, native));
        // A value the submitter sets and declares enters the image, so it is compared there.
        let mut own = without.clone();
        own.insert(
            "GOOGLE_APPLICATION_CREDENTIALS".to_owned(),
            "/srv/own-key.json".to_owned(),
        );
        assert_ne!(image, digest(&own, GateEnvironmentMode::LocalImage));
    }
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn a_wait_reads_less_often_the_further_back_its_run_is_queued() {
        let ms = |position| wait_read_interval(position).as_millis();
        assert_eq!(ms(None), 250);
        assert_eq!(ms(Some(1)), 250);
        assert_eq!(ms(Some(8)), 250);
        assert_eq!(ms(Some(9)), 281);
        assert_eq!(ms(Some(16)), 500);
        assert_eq!(ms(Some(32)), 1000);
        assert_eq!(ms(Some(64)), 2000);
        assert_eq!(ms(Some(65)), 2000);
        assert_eq!(ms(Some(1000)), 2000);
    }

    #[test]
    fn configured_preempt_after_defaults_to_300_independent_of_overflow_wait_threshold() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let state_dir = std::env::temp_dir().join(format!(
            "agcoord-store-preempt-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir_all(&state_dir).unwrap();
        let paths = Paths::new(&state_dir);

        fs::write(
            state_dir.join("config.json"),
            serde_json::to_string(&json!({
                "overflow_pools": [{
                    "name": "slow",
                    "capacities": {"jobs": 1, "cpu": 4},
                    "executor": ["/bin/true"],
                    "wait_threshold": 900,
                    "max_runtime": 60,
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            configured_preempt_after(&paths).unwrap(),
            Duration::from_secs(300)
        );

        fs::write(
            state_dir.join("config.json"),
            serde_json::to_string(&json!({
                "preempt_after": 45,
                "overflow_pools": [{
                    "name": "slow",
                    "capacities": {"jobs": 1, "cpu": 4},
                    "executor": ["/bin/true"],
                    "wait_threshold": 900,
                    "max_runtime": 60,
                }]
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            configured_preempt_after(&paths).unwrap(),
            Duration::from_secs(45)
        );

        let _ = fs::remove_dir_all(&state_dir);
    }

    fn insert_land_outcome(
        connection: &Connection,
        repo_id: &str,
        run_id: &str,
        status: &str,
        failure_reason: Option<&str>,
    ) {
        connection
            .execute(
                "INSERT INTO runs (
                    run_id, status, kind, phase, label, agent, repository_id, repository,
                    worktree_id, checkout, branch, head_sha, barrier, resources_json,
                    resource_contract_json, resource_receipt_json, resource_state_json,
                    failure_reason, caller_pid, command_json, environment_json,
                    created_at, finished_at
                 ) VALUES (
                    ?1, ?2, 'land', 'complete', 'test-land', 'test', ?3, 'repo',
                    'wt', '/tmp/wt', 'feat/test', '0000000000000000000000000000000000000000',
                    1, '{\"jobs\":1}', '{}', '{}', '{}',
                    ?4, 1, '[\"true\"]', '{}',
                    '2026-12-07T00:00:00.000Z',
                    strftime('%Y-%m-%dT%H:%M:%fZ', '2026-12-07',
                             (SELECT COUNT(*) + 1 FROM runs) || ' seconds')
                 )",
                params![run_id, status, repo_id, failure_reason],
            )
            .unwrap();
    }

    fn adaptive_test_store(label: &str, config: Option<&str>) -> (PathBuf, Paths, Connection) {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let state_dir = std::env::temp_dir().join(format!(
            "agcoord-store-{label}-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir_all(&state_dir).unwrap();
        if let Some(config) = config {
            fs::write(state_dir.join("config.json"), config).unwrap();
        }
        let paths = Paths::new(&state_dir);
        let connection =
            initialize_native(&paths, &BTreeMap::from([("jobs".to_owned(), 4)])).unwrap();
        (state_dir, paths, connection)
    }

    /// Record gate-bearing outcomes oldest first: `true` passed, `false` failed its gate.
    fn seed_gate_outcomes(connection: &Connection, repo: &str, outcomes: &[bool]) {
        let start: i64 = connection
            .query_row("SELECT COUNT(*) FROM runs", [], |row| row.get(0))
            .unwrap();
        connection.execute_batch("BEGIN IMMEDIATE").unwrap();
        for (index, passed) in outcomes.iter().enumerate() {
            let run_id = format!("{repo}-{}", start + index as i64);
            if *passed {
                insert_land_outcome(connection, repo, &run_id, "passed", None);
            } else {
                insert_land_outcome(connection, repo, &run_id, "failed", Some("gate-failed"));
            }
        }
        connection.execute_batch("COMMIT").unwrap();
    }

    #[test]
    fn adaptive_land_batch_size_excludes_pre_gate_publication_and_infra_failures() {
        let (state_dir, paths, connection) = adaptive_test_store("adaptive-batch", None);

        // 1. Pre-gate and infrastructure failures neither shrink nor grow a short history.
        let repo_cold = "repo-short-history";
        insert_land_outcome(&connection, repo_cold, "cold-p1", "passed", None);
        insert_land_outcome(&connection, repo_cold, "cold-p2", "passed", None);
        for idx in 0..10 {
            insert_land_outcome(
                &connection,
                repo_cold,
                &format!("cold-merge-{idx}"),
                "failed",
                Some("merge-error"),
            );
        }
        assert_eq!(
            compute_adaptive_land_batch_size(&paths, &connection, repo_cold, None).unwrap(),
            2
        );

        // 2. Non-gate failures (pre-gate refusals, publish-failed, infra failures) neither count
        // as gate failures nor break the clean streak.
        let repo_clean = "repo-non-gate-excluded";
        seed_gate_outcomes(&connection, repo_clean, &[true; 4]);
        let non_gate_failures = [
            ("failed", Some("merge-error")),
            ("failed", Some("merge-error")),
            ("failed", Some("stale-main")),
            ("failed", Some("head-changed")),
            ("failed", Some("pr-not-ready")),
            ("failed", Some("avoided-commit")),
            ("failed", Some("publish-failed")),
            ("failed", Some("resource-enforcement-failed")),
            ("failed", Some("gate-tree-setup-failed")),
            ("failed", Some("gate-tree-checkout-missing")),
            ("failed", Some("batch-leader-failed")),
            ("interrupted", Some("host-oom")),
            ("interrupted", Some("worker-result-lost")),
            ("interrupted", Some("overflow-not-started")),
            ("cancelled", None),
        ];
        for (idx, (status, reason)) in non_gate_failures.iter().enumerate() {
            insert_land_outcome(
                &connection,
                repo_clean,
                &format!("clean-ng-{idx}"),
                status,
                *reason,
            );
        }
        // A clean streak of 4 -> p_hat = 1/6 => B = 4.
        assert_eq!(
            compute_adaptive_land_batch_size(&paths, &connection, repo_clean, None).unwrap(),
            4
        );
        seed_gate_outcomes(&connection, repo_clean, &[true; 3]);
        // A clean streak of 7 -> p_hat = 1/9 < 0.113348 => B = 8.
        assert_eq!(
            compute_adaptive_land_batch_size(&paths, &connection, repo_clean, None).unwrap(),
            8
        );

        // 3. Every genuine gate failure reason counts: a fresh failure => B = 1.
        for reason in [
            "gate-failed",
            "memory-oom",
            "runtime-exceeded",
            "overflow-runtime-exceeded",
        ] {
            let repo = format!("repo-gate-reason-{reason}");
            seed_gate_outcomes(&connection, &repo, &[true; 7]);
            insert_land_outcome(
                &connection,
                &repo,
                &format!("{repo}-f"),
                "failed",
                Some(reason),
            );
            assert_eq!(
                compute_adaptive_land_batch_size(&paths, &connection, &repo, None).unwrap(),
                1,
                "{reason} must count as a gate failure"
            );
        }

        let _ = fs::remove_dir_all(&state_dir);
    }

    #[test]
    fn adaptive_batch_size_matches_exact_golden_ratio_doubling_curve() {
        let phi = (1.0_f64 + 5.0_f64.sqrt()) * 0.5;
        let ln_phi = phi.ln();
        // Exact thresholds: p < 1 - phi^(-2/B) for B = 2, 4, ..., 2^40.
        for exponent in 1_u32..=40 {
            let batch = 1_u64 << exponent;
            let threshold = -(-2.0 * ln_phi / (batch as f64)).exp_m1();
            assert_eq!(
                adaptive_batch_size_for_failure_rate(threshold * (1.0 - 1e-12)),
                batch,
                "just below threshold for B={batch}"
            );
            assert_eq!(
                adaptive_batch_size_for_failure_rate(threshold * (1.0 + 1e-12)),
                batch / 2,
                "just above threshold for B={batch}"
            );
        }
        // Published table sanity checks.
        assert_eq!(adaptive_batch_size_for_failure_rate(0.381965), 2);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.381967), 1);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.213848), 4);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.213850), 2);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.113348), 8);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.113349), 4);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.058378), 16);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.058379), 8);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.029627), 32);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.029629), 16);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.014925), 64);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.014926), 32);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.007490), 128);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.007491), 64);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.000939), 1024);
        assert_eq!(adaptive_batch_size_for_failure_rate(0.000940), 512);
        // Safe boundaries with zero overflow.
        assert_eq!(
            adaptive_batch_size_for_failure_rate(0.0),
            MAX_SAFE_LAND_BATCH_POWER_OF_TWO
        );
        assert_eq!(
            adaptive_batch_size_for_failure_rate(1e-300),
            MAX_SAFE_LAND_BATCH_POWER_OF_TWO
        );
        assert_eq!(adaptive_batch_size_for_failure_rate(1.0), 1);
        assert_eq!(adaptive_batch_size_for_failure_rate(f64::NAN), 1);
        assert_eq!(adaptive_batch_size_for_failure_rate(f64::INFINITY), 1);
        assert_eq!(
            adaptive_batch_size_for_failure_rate(-0.1),
            MAX_SAFE_LAND_BATCH_POWER_OF_TWO
        );
    }

    #[test]
    fn adaptive_land_batch_size_follows_recency_weighted_suffix_max_estimator() {
        let (state_dir, paths, connection) =
            adaptive_test_store("adaptive-curve", Some(r#"{"land_max_batch_size":null}"#));
        let estimate = |repo: &str, demand: Option<u64>| {
            compute_adaptive_land_batch_size(&paths, &connection, repo, demand).unwrap()
        };

        // Clean streaks follow 1 / (s + 2) and keep growing past the lookback window.
        for (streak, expected) in [
            (0_usize, 1_u64),
            (1, 2),
            (2, 2),
            (3, 4),
            (4, 4),
            (7, 8),
            (16, 16),
            (32, 32),
            (66, 64),
            (132, 128),
            (2127, 2048),
            (4096, 2048),
            (4256, 4096),
            (8512, 8192),
        ] {
            let repo = format!("clean-{streak}");
            seed_gate_outcomes(&connection, &repo, &vec![true; streak]);
            assert_eq!(estimate(&repo, None), expected, "clean streak {streak}");
        }

        // The demand bounds only how far a clean streak is counted past the window.
        assert_eq!(estimate("clean-8512", Some(2)), 2048);
        assert_eq!(estimate("clean-8512", Some(5000)), 4096);

        // A single flake recovers by doubling as its clean streak grows.
        for (streak, expected) in [
            (0, 1),
            (1, 1),
            (2, 2),
            (8, 4),
            (16, 8),
            (32, 16),
            (66, 64),
            (132, 128),
        ] {
            let repo = format!("flake-{streak}");
            let mut outcomes = vec![true; 200];
            outcomes.push(false);
            outcomes.extend(vec![true; streak]);
            seed_gate_outcomes(&connection, &repo, &outcomes);
            assert_eq!(estimate(&repo, None), expected, "flake then {streak} clean");
        }

        // A failure far back has decayed away and does not pin the estimate. It still ends the
        // clean streak (at 8512 in the last case); past the 4096-run lookback window it is only
        // left out of the recency estimate.
        for (repo, streak, expected) in [
            ("decayed-4095", 4095_usize, 2048_u64),
            ("decayed-4096", 4096, 2048),
            ("decayed-8512", 8512, 8192),
        ] {
            let mut outcomes = vec![true; 100];
            outcomes.push(false);
            outcomes.extend(vec![true; streak]);
            seed_gate_outcomes(&connection, repo, &outcomes);
            assert_eq!(estimate(repo, None), expected, "{repo}");
        }

        // A burst of failures collapses to B = 1 and recovers monotonically.
        let mut burst = vec![false; 6];
        assert_eq!(
            {
                seed_gate_outcomes(&connection, "burst-0", &burst);
                estimate("burst-0", None)
            },
            1
        );
        for (added, expected) in [(8, 2), (4, 4), (15, 8), (5, 16), (10, 32), (24, 64)] {
            burst.extend(vec![true; added]);
            let repo = format!("burst-{}", burst.len());
            seed_gate_outcomes(&connection, &repo, &burst);
            assert_eq!(
                estimate(&repo, None),
                expected,
                "burst then {} clean",
                burst.len() - 6
            );
        }

        // A configured ceiling clamps the estimate.
        fs::write(
            state_dir.join("config.json"),
            r#"{"land_max_batch_size":3000}"#,
        )
        .unwrap();
        assert_eq!(estimate("clean-8512", None), 2048);

        let _ = fs::remove_dir_all(&state_dir);
    }

    #[test]
    fn adaptive_land_batch_size_is_earned_by_passing_and_dropped_by_failing() {
        let (state_dir, paths, connection) =
            adaptive_test_store("adaptive-corners", Some(r#"{"land_max_batch_size":null}"#));
        let batch_after = |repo: &str, history: &str| {
            let outcomes: Vec<bool> = history.chars().map(|outcome| outcome == 'P').collect();
            seed_gate_outcomes(&connection, repo, &outcomes);
            compute_adaptive_land_batch_size(&paths, &connection, repo, None).unwrap()
        };

        // A new repository ramps up one pass at a time.
        for (passes, expected) in [1, 2, 2, 4, 4, 4, 4, 8].into_iter().enumerate() {
            let history = "P".repeat(passes);
            assert_eq!(
                batch_after(&format!("new-{passes}"), &history),
                expected,
                "new repository after {passes} passes"
            );
        }

        let clean = "P".repeat(1000);
        let cases = [
            // Early failures never batch.
            ("F".to_owned(), 1),
            ("PF".to_owned(), 1),
            ("FP".to_owned(), 1),
            ("FF".to_owned(), 1),
            ("FPF".to_owned(), 1),
            ("FFF".to_owned(), 1),
            // A fresh failure after a long clean streak, then recovery.
            (format!("{clean}F"), 1),
            (format!("{clean}FP"), 1),
            (format!("{clean}FPP"), 2),
            (format!("{clean}FPPPPPP"), 4),
            (format!("{clean}F{}", "P".repeat(13)), 8),
            (format!("{clean}F{}", "P".repeat(66)), 64),
            (format!("{clean}FF"), 1),
            // Relapses during recovery and alternating bursts.
            (format!("{}{}F", "F".repeat(10), "P".repeat(8)), 1),
            (format!("{}{}F", "F".repeat(10), "P".repeat(3)), 1),
            ("FFFPPPPPFFF".to_owned(), 1),
        ];
        for (index, (history, expected)) in cases.iter().enumerate() {
            assert_eq!(
                batch_after(&format!("case-{index}"), history),
                *expected,
                "case {index}: {history}"
            );
        }

        let _ = fs::remove_dir_all(&state_dir);
    }

    #[test]
    fn adaptive_land_batch_size_orders_outcomes_by_completion_not_submission() {
        let (state_dir, paths, connection) = adaptive_test_store("adaptive-order", None);
        let repo = "repo-promoted";
        // Two lands submitted first fail last; five promoted lands submitted later pass first.
        seed_gate_outcomes(
            &connection,
            repo,
            &[false, false, true, true, true, true, true],
        );
        connection
            .execute(
                "UPDATE runs SET finished_at = '2026-12-08T00:00:00.000Z'
                 WHERE repository_id = ?1 AND status = 'failed'",
                params![repo],
            )
            .unwrap();
        // Submission order would read the failures at ages 6 and 7 and return B = 2.
        assert_eq!(
            compute_adaptive_land_batch_size(&paths, &connection, repo, None).unwrap(),
            1
        );

        let _ = fs::remove_dir_all(&state_dir);
    }

    /// `failures` gate failures spread evenly over `total` outcomes, ending on a failure.
    fn spread_outcomes(total: usize, failures: usize) -> Vec<bool> {
        (0..total)
            .map(|index| (index + 1) * failures / total == index * failures / total)
            .collect()
    }

    #[test]
    fn adaptive_land_batch_size_recovers_from_old_outages_on_clean_passes() {
        let (state_dir, paths, connection) =
            adaptive_test_store("adaptive-outage", Some(r#"{"land_max_batch_size":null}"#));
        // A high lifetime failure count followed by a severe burst of 18 failures in 45 runs.
        let mut history = spread_outcomes(1896, 457);
        history.extend(spread_outcomes(45, 18));
        seed_gate_outcomes(&connection, "outage", &history);

        let mut previous = 0;
        let mut first_reached = BTreeMap::new();
        for clean in 0..=140_u64 {
            if clean > 0 {
                seed_gate_outcomes(&connection, "outage", &[true]);
            }
            let batch =
                compute_adaptive_land_batch_size(&paths, &connection, "outage", None).unwrap();
            assert!(
                batch >= previous,
                "a clean pass lowered B from {previous} to {batch} after {clean} passes"
            );
            previous = batch;
            first_reached.entry(batch).or_insert(clean);
        }
        assert_eq!(
            first_reached,
            BTreeMap::from([
                (1, 0),
                (2, 3),
                (4, 8),
                (8, 16),
                (16, 25),
                (32, 38),
                (64, 66),
                (128, 132),
            ])
        );

        let _ = fs::remove_dir_all(&state_dir);
    }

    #[test]
    fn adaptive_land_batch_size_stays_conservative_at_stationary_flake_rates() {
        let (state_dir, paths, connection) =
            adaptive_test_store("adaptive-flake", Some(r#"{"land_max_batch_size":null}"#));
        // One failure in every `period` outcomes, sampled at each phase of the cycle.
        for (period, per_cycle_max) in [
            (2_usize, 1_u64),
            (3, 2),
            (4, 2),
            (10, 4),
            (20, 8),
            (100, 64),
        ] {
            let repo = format!("rate-{period}");
            seed_gate_outcomes(&connection, &repo, &spread_outcomes(50 * period, 50));
            let mut largest = 0;
            for phase in 0..period {
                let batch =
                    compute_adaptive_land_batch_size(&paths, &connection, &repo, None).unwrap();
                largest = largest.max(batch);
                seed_gate_outcomes(&connection, &repo, &[phase + 1 < period]);
            }
            assert_eq!(largest, per_cycle_max, "one failure in {period}");
        }

        let _ = fs::remove_dir_all(&state_dir);
    }

    #[test]
    fn configured_land_max_batch_size_supports_default_positive_integers_and_null_unbounded() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let state_dir = std::env::temp_dir().join(format!(
            "agcoord-store-max-batch-config-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir_all(&state_dir).unwrap();
        let paths = Paths::new(&state_dir);

        // Missing config.json defaults to 8.
        assert_eq!(configured_land_max_batch_size(&paths).unwrap(), Some(8));
        database_timeout(&paths).unwrap();

        // Omitted key defaults to 8.
        fs::write(state_dir.join("config.json"), "{}").unwrap();
        assert_eq!(configured_land_max_batch_size(&paths).unwrap(), Some(8));
        database_timeout(&paths).unwrap();

        // Explicit null selects unbounded ceiling.
        fs::write(
            state_dir.join("config.json"),
            r#"{"land_max_batch_size":null}"#,
        )
        .unwrap();
        assert_eq!(configured_land_max_batch_size(&paths).unwrap(), None);
        database_timeout(&paths).unwrap();

        // Positive signed 64-bit integers (including > 1024 and i64::MAX) are accepted.
        for limit in [1_u64, 8, 1024, 2048, 3000, i64::MAX as u64] {
            fs::write(
                state_dir.join("config.json"),
                format!(r#"{{"land_max_batch_size":{limit}}}"#),
            )
            .unwrap();
            assert_eq!(configured_land_max_batch_size(&paths).unwrap(), Some(limit));
            database_timeout(&paths).unwrap();
        }
        assert_eq!(
            largest_power_of_two_le(i64::MAX as u64),
            MAX_SAFE_LAND_BATCH_POWER_OF_TWO
        );

        // Invalid values are refused by both config validators.
        for invalid in [
            r#"{"land_max_batch_size":0}"#,
            r#"{"land_max_batch_size":-1}"#,
            r#"{"land_max_batch_size":2.5}"#,
            r#"{"land_max_batch_size":"8"}"#,
            r#"{"land_max_batch_size":"unlimited"}"#,
            r#"{"land_max_batch_size":true}"#,
            r#"{"land_max_batch_size":false}"#,
            r#"{"land_max_batch_size":9223372036854775808}"#,
            r#"{"land_max_batch_size":[]}"#,
        ] {
            fs::write(state_dir.join("config.json"), invalid).unwrap();
            assert_eq!(
                configured_land_max_batch_size(&paths).unwrap_err().code,
                "broker-config-invalid",
                "configured_land_max_batch_size should reject {invalid}"
            );
            assert_eq!(
                database_timeout(&paths).unwrap_err().code,
                "broker-config-invalid",
                "database_timeout should reject {invalid}"
            );
        }

        let _ = fs::remove_dir_all(&state_dir);
    }

    fn make_test_run(
        run_id: &str,
        sequence: i64,
        kind: &str,
        status: &str,
        phase: &str,
        worktree_id: &str,
        gate_run_id: Option<&str>,
    ) -> RunRecord {
        RunRecord {
            run_id: run_id.to_owned(),
            sequence,
            status: status.to_owned(),
            kind: kind.to_owned(),
            label: format!("{run_id} label"),
            agent: "agent".to_owned(),
            repository_id: "repo-a".to_owned(),
            repository: "repo-a".to_owned(),
            worktree_id: worktree_id.to_owned(),
            checkout: PathBuf::from("/tmp/repo-a"),
            branch: "main".to_owned(),
            head_sha: None,
            barrier: matches!(kind, "land" | "merge"),
            resources: BTreeMap::from([("jobs".to_owned(), 1), ("cpu".to_owned(), 1)]),
            resource_contract: json!({}),
            resource_state: BTreeMap::new(),
            resource_receipt: json!({}),
            gate_run_id: gate_run_id.map(str::to_owned),
            publication_adapter: None,
            publication_request: None,
            failure_reason: None,
            phase: phase.to_owned(),
            gate_exit_status: None,
            reported_exit_status: None,
            caller_pid: 1,
            command: vec!["true".to_owned()],
            environment: BTreeMap::new(),
            created_at: "2026-12-22T00:00:00Z".to_owned(),
            started_at: Some("2026-12-22T00:00:01Z".to_owned()),
            finished_at: None,
            exit_status: None,
            worker_pid: Some(2),
            worker_start_token: Some("tok".to_owned()),
            cancel_requested: false,
            cancellation_reason: None,
            promoted_at: None,
            promoted_seq: None,
            max_runtime: None,
        }
    }

    #[test]
    fn local_image_state_scopes_land_preflight_reuse_leader_dropped_and_bisection_slice() {
        let local_runtime = crate::overflow::Runtime::local(
            BTreeMap::from([("jobs".to_owned(), 4), ("cpu".to_owned(), 4)]),
            BTreeSet::new(),
        );
        let placed = BTreeMap::new();
        let used = BTreeMap::from([("jobs".to_owned(), 1), ("cpu".to_owned(), 1)]);
        let queued_check = make_test_run("check-q", 10, "check", "queued", "queued", "wt-q", None);
        let preparing_rec = crate::local_image::RunLocalImage::default();
        let entered_rec = crate::local_image::RunLocalImage {
            image_id: Some("a".repeat(64)),
            stage: Some("enter".to_owned()),
            ..Default::default()
        };

        // 1. Single land in `preflight` must NOT block queued local-image check in another worktree.
        let land_preflight =
            make_test_run("land-1", 1, "land", "running", "preflight", "wt-1", None);
        let state_preflight = LocalImageState {
            records: BTreeMap::from([
                ("land-1".to_owned(), preparing_rec.clone()),
                ("check-q".to_owned(), preparing_rec.clone()),
            ]),
            ..Default::default()
        };
        assert_eq!(
            local_blockers(
                &queued_check,
                std::slice::from_ref(&land_preflight),
                std::slice::from_ref(&queued_check),
                &local_runtime,
                &used,
                &placed,
                &BTreeMap::new(),
                &state_preflight,
                None,
            ),
            Vec::<String>::new()
        );

        // 2. Single land with `--reuse-full` (`gate_run_id = Some(...)`) must NOT block even in gating.
        let land_reused = make_test_run(
            "land-1",
            1,
            "land",
            "running",
            "gating",
            "wt-1",
            Some("full-1"),
        );
        assert_eq!(
            local_blockers(
                &queued_check,
                std::slice::from_ref(&land_reused),
                std::slice::from_ref(&queued_check),
                &local_runtime,
                &used,
                &placed,
                &BTreeMap::new(),
                &state_preflight,
                None,
            ),
            Vec::<String>::new()
        );

        // 3. Single land actively in `gating` without receipt reuse DOES block while stage is None.
        let land_gating = make_test_run("land-1", 1, "land", "running", "gating", "wt-1", None);
        assert_eq!(
            local_blockers(
                &queued_check,
                std::slice::from_ref(&land_gating),
                std::slice::from_ref(&queued_check),
                &local_runtime,
                &used,
                &placed,
                &BTreeMap::new(),
                &state_preflight,
                None,
            ),
            vec!["local-image-prepare:land-1".to_owned()]
        );

        // 4. Leader-dropped batch: `land-1` stays `running`/`preflight`/`stage=None`, slice is `["land-2"]`.
        //    Blocks while `land-2` is preparing, unblocks as soon as `land-2` enters (despite `land-1.stage == None`).
        let land_follower = make_test_run("land-2", 2, "land", "running", "gating", "wt-2", None);
        let batch_followers = BTreeMap::from([("land-2".to_owned(), "land-1".to_owned())]);
        let batch_active = vec![land_preflight.clone(), land_follower.clone()];
        let state_leader_dropped_prep = LocalImageState {
            records: BTreeMap::from([
                ("land-1".to_owned(), preparing_rec.clone()),
                ("land-2".to_owned(), preparing_rec.clone()),
                ("check-q".to_owned(), preparing_rec.clone()),
            ]),
            batch_leaders: BTreeSet::from(["land-1".to_owned()]),
            batch_slices: BTreeMap::from([("land-1".to_owned(), vec!["land-2".to_owned()])]),
            ..Default::default()
        };
        assert_eq!(
            local_blockers(
                &queued_check,
                &batch_active,
                std::slice::from_ref(&queued_check),
                &local_runtime,
                &used,
                &placed,
                &batch_followers,
                &state_leader_dropped_prep,
                None,
            ),
            vec!["local-image-prepare:land-1".to_owned()]
        );

        let state_leader_dropped_entered = LocalImageState {
            records: BTreeMap::from([
                ("land-1".to_owned(), preparing_rec.clone()),
                ("land-2".to_owned(), entered_rec.clone()),
                ("check-q".to_owned(), preparing_rec.clone()),
            ]),
            batch_leaders: BTreeSet::from(["land-1".to_owned()]),
            batch_slices: BTreeMap::from([("land-1".to_owned(), vec!["land-2".to_owned()])]),
            ..Default::default()
        };
        assert_eq!(
            local_blockers(
                &queued_check,
                &batch_active,
                std::slice::from_ref(&queued_check),
                &local_runtime,
                &used,
                &placed,
                &batch_followers,
                &state_leader_dropped_entered,
                None,
            ),
            Vec::<String>::new()
        );

        // 5. Follower-only bisection slice: `land-1` already has `stage=Some("enter")`,
        //    `set_batch_slice` resets `land-2.stage=None` -> MUST block with `local-image-prepare:land-1`.
        let state_follower_bisect = LocalImageState {
            records: BTreeMap::from([
                ("land-1".to_owned(), entered_rec),
                ("land-2".to_owned(), preparing_rec.clone()),
                ("check-q".to_owned(), preparing_rec),
            ]),
            batch_leaders: BTreeSet::from(["land-1".to_owned()]),
            batch_slices: BTreeMap::from([("land-1".to_owned(), vec!["land-2".to_owned()])]),
            ..Default::default()
        };
        assert_eq!(
            local_blockers(
                &queued_check,
                &batch_active,
                std::slice::from_ref(&queued_check),
                &local_runtime,
                &used,
                &placed,
                &batch_followers,
                &state_follower_bisect,
                None,
            ),
            vec!["local-image-prepare:land-1".to_owned()]
        );

        // 6. Schema-absent 0.17.1 spool loads cleanly without creating tables.
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE runs (run_id TEXT PRIMARY KEY);")
            .unwrap();
        let loaded = LocalImageState::load(&conn, ["check-q"]).unwrap();
        assert!(loaded.records.is_empty());
        assert!(loaded.batch_leaders.is_empty());
        assert!(loaded.batch_slices.is_empty());
    }

    #[test]
    fn local_image_submit_refuses_an_owner_that_cannot_enter_even_with_userns() {
        let local_runtime = |capabilities: &[&str]| {
            crate::overflow::Runtime::local(
                BTreeMap::from([("jobs".to_owned(), 4)]),
                capabilities.iter().map(|name| (*name).to_owned()).collect(),
            )
        };
        let owner = |local_image_enter: bool, capabilities: &[&str]| OwnerInfo {
            pid: 1,
            implementation: "rust-native".to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            build: "test".to_owned(),
            phase: "ready".to_owned(),
            capacities: BTreeMap::from([("jobs".to_owned(), 4)]),
            resource_bindings: BTreeMap::new(),
            resource_capabilities: json!({}),
            local_runtime: local_runtime(capabilities),
            local_image: true,
            local_image_enter,
            local_image_capabilities: BTreeSet::new(),
            overflow_pools: Vec::new(),
            queue_promotion: true,
            host_preflight: true,
        };
        let request = SubmitRequest {
            run_id: "img-refused".to_owned(),
            kind: "check".to_owned(),
            label: "img-refused".to_owned(),
            agent: "agent".to_owned(),
            repository_id: "repo-img".to_owned(),
            repository: "repo-img".to_owned(),
            worktree_id: "wt-img".to_owned(),
            checkout: PathBuf::from("/tmp/wt"),
            branch: "main".to_owned(),
            head_sha: Some("a".repeat(40)),
            resources: BTreeMap::from([("jobs".to_owned(), 1)]),
            gate_run_id: None,
            publication_adapter: None,
            publication_request: None,
            caller_pid: 1,
            command: vec!["true".to_owned()],
            environment: BTreeMap::new(),
            local_image: true,
            max_runtime: Some(3600),
        };
        // A host-managed broker whose installed `agcoord-image` is missing or fails its probe
        // still advertises `userns` when the host's own bwrap passes, and must refuse anyway.
        for capabilities in [
            &[crate::overflow::USERNS_CAPABILITY][..],
            &[
                crate::overflow::USERNS_CAPABILITY,
                crate::overflow::BWRAP_CAPABILITY,
            ][..],
            &[][..],
        ] {
            let error = validate_submit(&request, &owner(false, capabilities)).unwrap_err();
            assert_eq!(
                error.code, "local-image-userns-unavailable",
                "{capabilities:?}"
            );
        }
        // An owner that can enter passes this check and reaches the next one.
        let error = validate_submit(&request, &owner(true, &[])).unwrap_err();
        assert_eq!(error.code, "broker-submission-invalid");
        assert!(
            error.message.contains("Python executor"),
            "{}",
            error.message
        );
    }

    #[test]
    fn local_image_land_batching_and_reuse_enforce_bwrap_mode() {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let state_dir = std::env::temp_dir().join(format!(
            "agcoord-store-bwrap-batch-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir_all(&state_dir).unwrap();
        let paths = Paths::new(&state_dir);
        let connection =
            initialize_native(&paths, &BTreeMap::from([("jobs".to_owned(), 4)])).unwrap();
        ensure_land_batch_schema(&connection).unwrap();
        ensure_gate_environment_schema(&connection).unwrap();
        {
            let tx = connection.unchecked_transaction().unwrap();
            batch_wait::ensure_schema(&tx, paths.gate_path.as_str()).unwrap();
            tx.commit().unwrap();
        }
        crate::local_image::ensure_schema(&connection).unwrap();

        let head_sha = "a".repeat(40);
        let image_id = "b".repeat(64);
        let resources = BTreeMap::from([("jobs".to_owned(), 1)]);
        let owner_stub = OwnerInfo {
            pid: 1,
            implementation: "rust-native".to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            build: "test".to_owned(),
            phase: "ready".to_owned(),
            capacities: BTreeMap::from([("jobs".to_owned(), 4)]),
            resource_bindings: BTreeMap::new(),
            resource_capabilities: json!({}),
            local_runtime: crate::overflow::Runtime::local(
                BTreeMap::from([("jobs".to_owned(), 4)]),
                BTreeSet::from([
                    crate::overflow::BWRAP_CAPABILITY.to_owned(),
                    crate::overflow::USERNS_CAPABILITY.to_owned(),
                ]),
            ),
            local_image: true,
            local_image_enter: true,
            local_image_capabilities: BTreeSet::from(
                [crate::overflow::BWRAP_CAPABILITY.to_owned()],
            ),
            overflow_pools: Vec::new(),
            queue_promotion: true,
            host_preflight: true,
        };
        let insert_via_submit =
            |run_id: &str,
             kind: &str,
             worktree_id: &str,
             branch: &str,
             pr: Option<&str>,
             env_map: &BTreeMap<String, String>| {
                let req = SubmitRequest {
                    run_id: run_id.to_owned(),
                    kind: kind.to_owned(),
                    label: run_id.to_owned(),
                    agent: "agent".to_owned(),
                    repository_id: "repo-img".to_owned(),
                    repository: "repo-img".to_owned(),
                    worktree_id: worktree_id.to_owned(),
                    checkout: PathBuf::from("/tmp/wt"),
                    branch: branch.to_owned(),
                    head_sha: Some(head_sha.clone()),
                    resources: resources.clone(),
                    gate_run_id: None,
                    publication_adapter: pr.map(|_| "github".to_owned()),
                    publication_request: pr.map(|p| json!(p)),
                    caller_pid: 1,
                    command: vec!["true".to_owned()],
                    environment: env_map.clone(),
                    local_image: true,
                    max_runtime: Some(3600),
                };
                let (effective, decision) =
                    crate::claims::recommend(&connection, &req, &owner_stub.resource_bindings)
                        .unwrap();
                insert_request(&connection, &effective, &owner_stub, None).unwrap();
                crate::claims::insert(&connection, &req.run_id, &decision).unwrap();
                let run = load_run(&connection, run_id).unwrap();
                record_gate_environment(&connection, &run, GateEnvironmentMode::LocalImage)
                    .unwrap();
                run
            };
        let insert_land = |run_id: &str,
                           status: &str,
                           phase: &str,
                           branch: &str,
                           pr: &str,
                           env_map: &BTreeMap<String, String>| {
            insert_via_submit(
                run_id,
                "land",
                &format!("wt-{run_id}"),
                branch,
                Some(pr),
                env_map,
            );
            connection
                .execute(
                    "UPDATE runs SET status = ?2, phase = ?3 WHERE run_id = ?1",
                    params![run_id, status, phase],
                )
                .unwrap();
            load_run(&connection, run_id).unwrap()
        };

        let plain_env = BTreeMap::from([(GATE_ENVIRONMENT_ENV.to_owned(), "[]".to_owned())]);
        let bwrap_env = BTreeMap::from([
            (GATE_ENVIRONMENT_ENV.to_owned(), "[]".to_owned()),
            ("_AGCOORD_CAPABILITIES".to_owned(), "[\"bwrap\"]".to_owned()),
        ]);

        let plain_leader = insert_land(
            "land-plain-1",
            "running",
            "preflight",
            "feat/p1",
            "1",
            &plain_env,
        );
        let _plain_cand = insert_land(
            "land-plain-2",
            "queued",
            "queued",
            "feat/p2",
            "2",
            &plain_env,
        );
        let bwrap_leader = insert_land(
            "land-bwrap-1",
            "queued",
            "queued",
            "feat/b1",
            "3",
            &bwrap_env,
        );
        let _bwrap_cand = insert_land(
            "land-bwrap-2",
            "queued",
            "queued",
            "feat/b2",
            "4",
            &bwrap_env,
        );

        let rt_with_bwrap = crate::overflow::Runtime::local(
            BTreeMap::from([("jobs".to_owned(), 4)]),
            BTreeSet::from([crate::overflow::BWRAP_CAPABILITY.to_owned()]),
        );
        let rt_without_bwrap = crate::overflow::Runtime::local(
            BTreeMap::from([("jobs".to_owned(), 4)]),
            BTreeSet::new(),
        );

        // (a) Non-bwrap leader batches only plain candidate and rejects bwrap candidates.
        let (_, plain_selected, _) =
            select_land_batch_candidates(&paths, &connection, &plain_leader, &rt_with_bwrap)
                .unwrap();
        let plain_ids: Vec<&str> = plain_selected
            .iter()
            .map(|entry| entry["run_id"].as_str().unwrap())
            .collect();
        assert_eq!(plain_ids, vec!["land-plain-2"]);
        let rej_bwrap: String = connection
            .query_row(
                "SELECT pending FROM land_batch_wait WHERE run_id = 'land-bwrap-1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rej_bwrap, "execution mode differs (local-image bwrap)");

        // (b) Bwrap leader rejects plain candidates and batches matching bwrap candidate.
        connection
            .execute(
                "UPDATE runs SET status = 'running', phase = 'preflight' WHERE run_id = 'land-bwrap-1'",
                [],
            )
            .unwrap();
        connection
            .execute(
                "UPDATE runs SET status = 'queued', phase = 'queued' WHERE run_id = 'land-plain-1'",
                [],
            )
            .unwrap();
        let bwrap_leader = load_run(&connection, &bwrap_leader.run_id).unwrap();
        let (_, bwrap_selected, _) =
            select_land_batch_candidates(&paths, &connection, &bwrap_leader, &rt_with_bwrap)
                .unwrap();
        let bwrap_ids: Vec<&str> = bwrap_selected
            .iter()
            .map(|entry| entry["run_id"].as_str().unwrap())
            .collect();
        assert_eq!(bwrap_ids, vec!["land-bwrap-2"]);
        let rej_plain: String = connection
            .query_row(
                "SELECT pending FROM land_batch_wait WHERE run_id = 'land-plain-2'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(rej_plain, "execution mode differs (local-image bwrap)");

        // (c) Without local-image bwrap capability, bwrap candidate is also rejected at capability check.
        let (_, no_optin_selected, _) =
            select_land_batch_candidates(&paths, &connection, &bwrap_leader, &rt_without_bwrap)
                .unwrap();
        assert!(no_optin_selected.is_empty());

        // (d) `--reuse-full` and post-start batch verification must consult durable
        // placement scopes after `runs.environment_json` is scrubbed to `{}` on start/finish.
        connection
            .execute(
                "UPDATE runs SET environment_json = '{}' WHERE run_id = 'land-bwrap-1'",
                [],
            )
            .unwrap();
        let scrubbed_bwrap_leader = load_run(&connection, "land-bwrap-1").unwrap();
        assert!(scrubbed_bwrap_leader.environment.is_empty());
        let (_, scrubbed_bwrap_selected, _) = select_land_batch_candidates(
            &paths,
            &connection,
            &scrubbed_bwrap_leader,
            &rt_with_bwrap,
        )
        .unwrap();
        let scrubbed_bwrap_ids: Vec<&str> = scrubbed_bwrap_selected
            .iter()
            .map(|entry| entry["run_id"].as_str().unwrap())
            .collect();
        assert_eq!(scrubbed_bwrap_ids, vec!["land-bwrap-2"]);

        let insert_passed_full = |run_id: &str, env_map: &BTreeMap<String, String>| {
            insert_via_submit(run_id, "full", "wt-reuse", "feat/reuse", None, env_map);
            connection
                .execute(
                    "UPDATE runs
                     SET status = 'passed', phase = 'complete',
                         finished_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),
                         environment_json = '{}'
                     WHERE run_id = ?1",
                    params![run_id],
                )
                .unwrap();
            let req = crate::local_image::LocalImageStageRequest {
                run_id: run_id.to_owned(),
                stage: "enter".to_owned(),
                owner_pid: 1,
                owner_start_token: "tok".to_owned(),
                image_id: Some(image_id.clone()),
                step: None,
                detail: None,
            };
            crate::local_image::record_stage(&connection, run_id, &req, "2026-12-22T00:00:01Z")
                .unwrap();
        };

        insert_passed_full("full-plain", &plain_env);

        insert_via_submit(
            "land-reuse-bwrap",
            "land",
            "wt-reuse",
            "feat/reuse",
            Some("99"),
            &bwrap_env,
        );
        connection
            .execute(
                "UPDATE runs
                 SET status = 'running', phase = 'preflight', environment_json = '{}'
                 WHERE run_id = 'land-reuse-bwrap'",
                [],
            )
            .unwrap();
        let reuse_bwrap_run = load_run(&connection, "land-reuse-bwrap").unwrap();
        assert!(reuse_bwrap_run.environment.is_empty());

        // Plain full receipt (scrubbed) must NOT be reused for a bwrap land (scrubbed).
        let miss_plain_to_bwrap = try_reuse_gate_for_run(
            &paths,
            &connection,
            &reuse_bwrap_run,
            false,
            Some(&image_id),
        )
        .unwrap();
        assert_eq!(miss_plain_to_bwrap["reused"], json!(false));

        // Bwrap full receipt (scrubbed) MUST be reused for a bwrap land (scrubbed), and NOT for a plain land.
        insert_passed_full("full-bwrap", &bwrap_env);
        let hit_bwrap = try_reuse_gate_for_run(
            &paths,
            &connection,
            &reuse_bwrap_run,
            false,
            Some(&image_id),
        )
        .unwrap();
        assert_eq!(hit_bwrap["reused"], json!(true));
        assert_eq!(hit_bwrap["run_id"], json!("full-bwrap"));

        // Plain land (scrubbed) rejects newer scrubbed full-bwrap and selects older matching full-plain instead.
        insert_via_submit(
            "land-reuse-plain",
            "land",
            "wt-reuse",
            "feat/reuse2",
            Some("100"),
            &plain_env,
        );
        connection
            .execute(
                "UPDATE runs
                 SET status = 'running', phase = 'preflight', environment_json = '{}'
                 WHERE run_id = 'land-reuse-plain'",
                [],
            )
            .unwrap();
        let reuse_plain_run = load_run(&connection, "land-reuse-plain").unwrap();
        assert!(reuse_plain_run.environment.is_empty());
        let hit_plain = try_reuse_gate_for_run(
            &paths,
            &connection,
            &reuse_plain_run,
            false,
            Some(&image_id),
        )
        .unwrap();
        assert_eq!(hit_plain["reused"], json!(true));
        assert_eq!(hit_plain["run_id"], json!("full-plain"));

        let _ = fs::remove_dir_all(&state_dir);
    }

    #[test]
    fn land_host_preflight_validation_batch_compatibility_and_recording() {
        let temp = TempDirGuard::new("agcoord-store-host-preflight");
        let state_dir = temp.path().join("state");
        let checkout = temp.path().join("checkout");
        fs::create_dir_all(&state_dir).unwrap();
        fs::create_dir_all(&checkout).unwrap();
        let python = std::env::current_exe().unwrap();
        let paths = Paths::new(&state_dir);
        let connection =
            initialize_native(&paths, &BTreeMap::from([("jobs".to_owned(), 4)])).unwrap();
        ensure_land_batch_schema(&connection).unwrap();
        ensure_gate_environment_schema(&connection).unwrap();
        {
            let tx = connection.unchecked_transaction().unwrap();
            batch_wait::ensure_schema(&tx, paths.gate_path.as_str()).unwrap();
            tx.commit().unwrap();
        }
        let owner = OwnerInfo {
            pid: 1,
            implementation: "rust-native".to_owned(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            build: "test".to_owned(),
            phase: "serving".to_owned(),
            capacities: BTreeMap::from([("jobs".to_owned(), 4)]),
            resource_bindings: BTreeMap::new(),
            resource_capabilities: json!({}),
            local_runtime: crate::overflow::Runtime::local(
                BTreeMap::from([("jobs".to_owned(), 4)]),
                BTreeSet::new(),
            ),
            local_image: true,
            local_image_enter: true,
            local_image_capabilities: BTreeSet::new(),
            overflow_pools: Vec::new(),
            queue_promotion: true,
            host_preflight: true,
        };
        let make_req =
            |run_id: &str, kind: &str, branch: &str, pr: Option<u64>, preflight: Option<&str>| {
                let mut env = BTreeMap::from([(GATE_ENVIRONMENT_ENV.to_owned(), "[]".to_owned())]);
                if kind == "land" {
                    env.insert(
                        "_AGCOORD_LAND_PYTHON".to_owned(),
                        python.to_string_lossy().into_owned(),
                    );
                }
                if let Some(raw) = preflight {
                    env.insert(LAND_HOST_PREFLIGHT_COMMAND_ENV.to_owned(), raw.to_owned());
                }
                SubmitRequest {
                    run_id: run_id.to_owned(),
                    kind: kind.to_owned(),
                    label: run_id.to_owned(),
                    agent: "agent".to_owned(),
                    repository_id: "repo-preflight".to_owned(),
                    repository: "repo-preflight".to_owned(),
                    worktree_id: format!("wt-{run_id}"),
                    checkout: checkout.clone(),
                    branch: branch.to_owned(),
                    head_sha: Some("a".repeat(40)),
                    resources: BTreeMap::from([("jobs".to_owned(), 1)]),
                    gate_run_id: None,
                    publication_adapter: pr.map(|_| "github".to_owned()),
                    publication_request: pr.map(|n| json!(n)),
                    caller_pid: 1,
                    command: vec!["true".to_owned()],
                    environment: env,
                    local_image: false,
                    max_runtime: Some(3600),
                }
            };

        // Non-land or malformed host_preflight_command is refused at submit validation.
        let err = validate_submit(
            &make_req("full-1", "full", "main", None, Some("[\"true\"]")),
            &owner,
        )
        .unwrap_err();
        assert_eq!(err.code, "broker-submission-invalid");
        for bad in ["[]", "[\"\"]", "[\"ok\\u0000\"]", "not-json"] {
            let err = validate_submit(
                &make_req("land-bad", "land", "feat/bad", Some(1), Some(bad)),
                &owner,
            )
            .unwrap_err();
            assert_eq!(err.code, "broker-submission-invalid", "{bad}");
        }
        assert!(
            validate_submit(
                &make_req(
                    "land-ok",
                    "land",
                    "feat/ok",
                    Some(1),
                    Some("[\"./scripts/check.py\"]"),
                ),
                &owner,
            )
            .is_ok()
        );

        // Batch compatibility: normalized `./` matches; different command or None is rejected.
        let insert_land =
            |run_id: &str, status: &str, branch: &str, pr: u64, preflight: Option<&str>| {
                let req = make_req(run_id, "land", branch, Some(pr), preflight);
                let (effective, decision) =
                    crate::claims::recommend(&connection, &req, &owner.resource_bindings).unwrap();
                insert_request(&connection, &effective, &owner, None).unwrap();
                crate::claims::insert(&connection, &req.run_id, &decision).unwrap();
                connection
                    .execute(
                        "UPDATE runs SET status = ?2, phase = 'preflight' WHERE run_id = ?1",
                        params![run_id, status],
                    )
                    .unwrap();
                load_run(&connection, run_id).unwrap()
            };

        let leader = insert_land(
            "land-lead",
            "running",
            "feat/lead",
            1,
            Some("[\"./scripts/check.py\"]"),
        );
        let _matching = insert_land(
            "land-match",
            "queued",
            "feat/match",
            2,
            Some("[\"scripts/check.py\"]"),
        );
        let _diff = insert_land(
            "land-diff",
            "queued",
            "feat/diff",
            3,
            Some("[\"scripts/other.py\"]"),
        );
        let _none = insert_land("land-none", "queued", "feat/none", 4, None);

        let (_, selected, _) =
            select_land_batch_candidates(&paths, &connection, &leader, &owner.local_runtime)
                .unwrap();
        let selected_ids: Vec<&str> = selected
            .iter()
            .map(|entry| entry["run_id"].as_str().unwrap())
            .collect();
        assert_eq!(selected_ids, vec!["land-match"]);
        for rejected in ["land-diff", "land-none"] {
            let pending: String = connection
                .query_row(
                    "SELECT pending FROM land_batch_wait WHERE run_id = ?1",
                    params![rejected],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(pending, "host preflight command differs", "{rejected}");
        }

        // Durable recording survives environment clearing and cleans up on clear.
        record_land_host_preflight_command(
            &connection,
            "land-lead",
            &["./scripts/check.py".to_owned()],
        )
        .unwrap();
        assert_eq!(
            recorded_land_host_preflight_command(&connection, "land-lead").unwrap(),
            Some(vec!["scripts/check.py".to_owned()])
        );
        assert_eq!(
            recorded_land_host_preflight_command(&connection, "land-none").unwrap(),
            None
        );

        // `publication_failure_reason` preserves `host-preflight-failed` even on exit 75 / 125.
        let mut failed_run = leader.clone();
        failed_run.failure_reason = Some(HOST_PREFLIGHT_FAILED.to_owned());
        assert_eq!(
            publication_failure_reason(&failed_run, 75),
            Some(HOST_PREFLIGHT_FAILED)
        );
        assert_eq!(
            publication_failure_reason(&failed_run, 125),
            Some(HOST_PREFLIGHT_FAILED)
        );

        connection
            .execute("DELETE FROM runs WHERE run_id = 'land-lead'", [])
            .unwrap();
        forget_cleared_land_host_preflight(&connection).unwrap();
        assert_eq!(
            recorded_land_host_preflight_command(&connection, "land-lead").unwrap(),
            None
        );
    }

    fn seed_enforced_history_run(
        connection: &Connection,
        run_id: &str,
        checkout: &Path,
        command: &[&str],
    ) {
        let resources = BTreeMap::from([
            ("jobs".to_owned(), 1_u64),
            ("cpu".to_owned(), 2_u64),
            ("memory".to_owned(), 4 * 1024 * 1024 * 1024_u64),
            ("tmpfs".to_owned(), 1024 * 1024 * 1024_u64),
        ]);
        let bindings = BTreeMap::from([
            ("jobs".to_owned(), Binding::admission()),
            (
                "cpu".to_owned(),
                Binding {
                    backend: Some("cgroup-v2".to_owned()),
                    kind: "cpu".to_owned(),
                    mode: "required".to_owned(),
                    unit: "logical-cpu".to_owned(),
                    exec: false,
                },
            ),
            (
                "memory".to_owned(),
                Binding {
                    backend: Some("cgroup-v2".to_owned()),
                    kind: "memory".to_owned(),
                    mode: "required".to_owned(),
                    unit: "bytes".to_owned(),
                    exec: false,
                },
            ),
            (
                "tmpfs".to_owned(),
                Binding {
                    backend: Some("cgroup-v2".to_owned()),
                    kind: "tmpfs".to_owned(),
                    mode: "required".to_owned(),
                    unit: "bytes".to_owned(),
                    exec: false,
                },
            ),
        ]);
        let contract = resource_contract(&resources, &bindings).unwrap();
        let receipt = json!({
            "requested": resources,
            "applied": {
                "cpu": 2_u64,
                "memory": 4 * 1024 * 1024 * 1024_u64,
                "tmpfs": 1024 * 1024 * 1024_u64,
            },
            "peak": {
                "cpu": 2_u64,
                "memory": 512 * 1024 * 1024_u64,
                "tmpfs": 128 * 1024 * 1024_u64,
            },
            "events": [],
        });
        let timestamp = now(connection).unwrap();
        let argv: Vec<String> = command.iter().map(|part| (*part).to_owned()).collect();
        connection
            .execute(
                "INSERT INTO runs (
                    run_id, status, kind, phase, label, agent, repository_id, repository,
                    worktree_id, checkout, branch, head_sha, barrier, resources_json,
                    resource_contract_json, resource_receipt_json, resource_state_json,
                    caller_pid, command_json, environment_json, created_at, started_at,
                    finished_at, exit_status
                 ) VALUES (
                    ?1, 'passed', 'check', 'complete', ?1, 'agent', 'repo-upgrade', 'repo-upgrade',
                    'wt-upgrade', ?2, 'main', NULL, 0, ?3, ?4, ?5, '{}',
                    1, ?6, '{}', ?7, ?7, ?7, 0
                 )",
                params![
                    run_id,
                    checkout.to_string_lossy(),
                    serde_json::to_string(&resources).unwrap(),
                    serde_json::to_string(&contract).unwrap(),
                    serde_json::to_string(&receipt).unwrap(),
                    serde_json::to_string(&argv).unwrap(),
                    timestamp,
                ],
            )
            .unwrap();
        crate::overflow::record_placement_scope(connection, run_id, "check", &BTreeMap::new())
            .unwrap();
    }

    struct TempDirGuard(PathBuf);

    impl TempDirGuard {
        fn new(prefix: &str) -> Self {
            let nonce = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path =
                std::env::temp_dir().join(format!("{prefix}-{}-{nonce}", std::process::id()));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDirGuard {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn concurrent_open_protocol5_inspect_and_snapshot_migrate_pre_018_wal_spool_atomically() {
        use std::process::Command;
        use std::sync::mpsc;

        let temp = TempDirGuard::new("agcoord-store-641-open-race");
        let state_dir = temp.path().join("state");
        let checkout = temp.path().join("repo");
        fs::create_dir_all(&state_dir).unwrap();
        fs::create_dir_all(&checkout).unwrap();

        let git = |args: &[&str]| -> std::process::Output {
            let output = Command::new("git")
                .args(args)
                .current_dir(&checkout)
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&output.stderr)
            );
            output
        };

        git(&["init", "-q"]);
        fs::write(checkout.join("README.md"), "fixture\n").unwrap();
        git(&["add", "README.md"]);
        git(&[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-q",
            "-m",
            "init",
        ]);
        let commit_sha = String::from_utf8(git(&["rev-parse", "HEAD"]).stdout)
            .unwrap()
            .trim()
            .to_owned();
        assert_eq!(commit_sha.len(), 40);

        let paths = Paths::new(&state_dir);
        let setup = initialize_native(
            &paths,
            &BTreeMap::from([
                ("jobs".to_owned(), 4),
                ("cpu".to_owned(), 4),
                ("memory".to_owned(), 8 * 1024 * 1024 * 1024),
                ("tmpfs".to_owned(), 2 * 1024 * 1024 * 1024),
            ]),
        )
        .unwrap();
        seed_enforced_history_run(&setup, "check-literal", &checkout, &["/bin/true"]);
        seed_enforced_history_run(
            &setup,
            "check-object-arg",
            &checkout,
            &["/bin/echo", &commit_sha],
        );
        drop(setup);

        let drain_id = "drain-0123456789ab";
        begin_drain(&state_dir, drain_id, Some("host upgrade"), false).unwrap();
        let drained = drain_status(&state_dir).unwrap();
        assert_eq!(drained["state"], json!("drained"));

        // Rewind the WAL spool to the exact pre-0.18.0 schema (no run_claims or claim_samples).
        let rewound = connect(&paths).unwrap();
        rewound
            .execute_batch(
                "DROP TABLE claim_samples;
                 DROP TABLE run_claims;
                 DELETE FROM coordinator_meta WHERE key = 'claim_learning_floor';",
            )
            .unwrap();
        drop(rewound);

        // Hold the WAL write lock until both `inspect` (post-upgrade resume preflight)
        // and `snapshot` (concurrent `agc tui` poll) have opened the WAL and parked in
        // SQLite's busy sleep on the write lock.
        let writer_gate = connect(&paths).unwrap();
        writer_gate.execute_batch("BEGIN IMMEDIATE").unwrap();

        let (tid_tx, tid_rx) = mpsc::channel::<i64>();
        let inspect_paths = paths.clone();
        let inspect_tid_tx = tid_tx.clone();
        let inspect_thread = thread::spawn(move || {
            // SAFETY: `SYS_gettid` takes no arguments and returns the calling thread's OS TID.
            let tid = unsafe { libc::syscall(libc::SYS_gettid) };
            inspect_tid_tx.send(tid).unwrap();
            inspect(&inspect_paths, false)
        });

        let snapshot_paths = paths.clone();
        let snapshot_tid_tx = tid_tx;
        let snapshot_thread = thread::spawn(move || {
            // SAFETY: `SYS_gettid` takes no arguments and returns the calling thread's OS TID.
            let tid = unsafe { libc::syscall(libc::SYS_gettid) };
            snapshot_tid_tx.send(tid).unwrap();
            snapshot(&snapshot_paths, &SnapshotFilter::default())
        });

        let tid_a = tid_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let tid_b = tid_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        let wal_path = fs::canonicalize(&state_dir)
            .unwrap()
            .join("queue.sqlite3-wal");
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let wal_fds = fs::read_dir("/proc/self/fd")
                .unwrap()
                .filter_map(std::result::Result::ok)
                .filter(|entry| fs::read_link(entry.path()).ok().as_deref() == Some(&wal_path))
                .count();
            let both_sleeping = [tid_a, tid_b].into_iter().all(|tid| {
                fs::read_to_string(format!("/proc/self/task/{tid}/stat"))
                    .ok()
                    .and_then(|raw| {
                        raw.rsplit_once(')')
                            .and_then(|(_, rest)| rest.split_whitespace().next())
                            .map(str::to_owned)
                    })
                    .as_deref()
                    == Some("S")
            });
            if wal_fds >= 3 && both_sleeping {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for concurrent openers to block on WAL write lock (wal_fds={wal_fds}, both_sleeping={both_sleeping})"
            );
            thread::yield_now();
        }
        writer_gate.execute_batch("ROLLBACK").unwrap();
        drop(writer_gate);

        let inspected = inspect_thread
            .join()
            .expect("inspect thread panicked")
            .expect("concurrent inspect must succeed during schema migration");
        let snap = snapshot_thread
            .join()
            .expect("snapshot thread panicked")
            .expect("concurrent snapshot must succeed during schema migration");

        assert_eq!(inspected["maintenance"]["state"], json!("drained"));
        assert_eq!(snap["recent"].as_array().unwrap().len(), 2);

        let verify = connect(&paths).unwrap();
        let sample_count: i64 = verify
            .query_row("SELECT COUNT(*) FROM claim_samples", [], |row| row.get(0))
            .unwrap();
        let decision_count: i64 = verify
            .query_row("SELECT COUNT(*) FROM run_claims", [], |row| row.get(0))
            .unwrap();
        let floor: String = verify
            .query_row(
                "SELECT value FROM coordinator_meta WHERE key = 'claim_learning_floor'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(sample_count, 2);
        assert_eq!(decision_count, 1);
        assert_eq!(floor, "3");
        drop(verify);

        // Once migrated, steady-state `open_protocol5` readers (`inspect`, `snapshot`) must
        // take no write lock and succeed immediately even while a writer holds `BEGIN IMMEDIATE`.
        fs::write(
            state_dir.join("config.json"),
            r#"{"database_timeout": 0.05}"#,
        )
        .unwrap();
        let fast_paths = Paths::new(&state_dir).configured().unwrap();
        let active_writer = connect(&fast_paths).unwrap();
        active_writer.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert_eq!(
            inspect(&fast_paths, false).unwrap()["maintenance"]["state"],
            json!("drained")
        );
        assert_eq!(
            snapshot(&fast_paths, &SnapshotFilter::default()).unwrap()["recent"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        active_writer.execute_batch("ROLLBACK").unwrap();
    }

    /// Rewind every additive protocol-5 migration (including `runs.cancellation_reason`) to
    /// its pre-upgrade shape so callers exercise real migration DDL and backfills rather than
    /// unlocked fast paths.
    fn rewind_additive_migrations(connection: &Connection) {
        if cancellation_reason_column_present(connection, "main").unwrap() {
            connection
                .execute_batch("ALTER TABLE runs DROP COLUMN cancellation_reason;")
                .unwrap();
        }
        if promotion_columns_present(connection, "main").unwrap() {
            connection
                .execute_batch(
                    "DROP INDEX runs_promoted;
                     ALTER TABLE runs DROP COLUMN promoted_at;
                     ALTER TABLE runs DROP COLUMN promoted_seq;",
                )
                .unwrap();
        }
        if crate::runtime_limit::column_present(connection, "main").unwrap() {
            connection
                .execute_batch("ALTER TABLE runs DROP COLUMN max_runtime;")
                .unwrap();
        }
        connection
            .execute_batch(
                "DROP TABLE IF EXISTS claim_samples;
                 DROP TABLE IF EXISTS run_claims;
                 DELETE FROM coordinator_meta WHERE key = 'claim_learning_floor';
                 DROP TABLE IF EXISTS run_preemptions;
                 DROP TABLE IF EXISTS land_batch_steps;
                 DROP TABLE IF EXISTS land_batch_entries;
                 DROP TABLE IF EXISTS land_batches;
                 CREATE TABLE land_batches (
                     batch_id INTEGER PRIMARY KEY AUTOINCREMENT,
                     leader_run_id TEXT NOT NULL,
                     target_branch TEXT,
                     created_at TEXT NOT NULL
                 );
                 CREATE INDEX land_batches_leader ON land_batches(leader_run_id, batch_id);
                 CREATE TABLE land_batch_entries (
                     batch_id INTEGER NOT NULL REFERENCES land_batches(batch_id) ON DELETE CASCADE,
                     position INTEGER NOT NULL,
                     member_run_id TEXT NOT NULL,
                     branch TEXT NOT NULL,
                     head_sha TEXT NOT NULL,
                     publication_adapter TEXT,
                     publication_request TEXT,
                     requeued INTEGER NOT NULL DEFAULT 0,
                     final_status TEXT,
                     final_failure_reason TEXT,
                     PRIMARY KEY (batch_id, position),
                     UNIQUE (batch_id, member_run_id)
                 );
                 CREATE INDEX land_batch_entries_member ON land_batch_entries(member_run_id, batch_id);
                 CREATE TABLE land_batch_steps (
                     batch_id INTEGER NOT NULL REFERENCES land_batches(batch_id) ON DELETE CASCADE,
                     step INTEGER NOT NULL,
                     member_run_ids_json TEXT NOT NULL,
                     gated_member_ids_json TEXT NOT NULL,
                     dropped_json TEXT NOT NULL DEFAULT '[]',
                     base_sha TEXT,
                     gating_head_sha TEXT,
                     started_at TEXT NOT NULL,
                     finished_at TEXT,
                     gate_reused_from TEXT,
                     gate_exit_status INTEGER,
                     outcome TEXT NOT NULL,
                     split_left_count INTEGER,
                     split_right_count INTEGER,
                     published_sha TEXT,
                     PRIMARY KEY (batch_id, step)
                 );
                 DROP TABLE IF EXISTS overflow_charge_history;
                 DROP TABLE IF EXISTS overflow_memory_backoff;
                 DROP TABLE IF EXISTS overflow_memory_attempts;
                 DROP TABLE IF EXISTS overflow_placements;
                 CREATE TABLE overflow_placements (
                     run_id TEXT PRIMARY KEY,
                     pool TEXT NOT NULL,
                     budget_day TEXT NOT NULL,
                     cpu_seconds INTEGER NOT NULL CHECK (cpu_seconds >= 0),
                     settled INTEGER NOT NULL DEFAULT 0 CHECK (settled IN (0, 1)),
                     placed_at TEXT NOT NULL
                 );
                 CREATE INDEX overflow_placements_budget ON overflow_placements(pool, budget_day);
                 CREATE INDEX overflow_placements_live ON overflow_placements(settled);
                 DROP TABLE IF EXISTS run_local_images;
                 DROP TABLE IF EXISTS gate_environment_digests;
                 DROP TABLE IF EXISTS land_host_preflight_commands;
                 DROP INDEX IF EXISTS runs_terminal_snapshot;
                 DROP INDEX IF EXISTS runs_filter_agent;
                 DROP INDEX IF EXISTS runs_filter_kind;
                 DELETE FROM run_placement_scopes;",
            )
            .unwrap();
    }

    #[test]
    fn concurrent_schema_helpers_serialize_under_begin_immediate_without_duplicate_ddl() {
        use std::cell::RefCell;
        use std::sync::mpsc;

        thread_local! {
            static BUSY_SIGNAL: RefCell<Option<mpsc::Sender<()>>> = const { RefCell::new(None) };
        }
        fn notify_busy(_attempts: i32) -> bool {
            BUSY_SIGNAL.with(|slot| {
                if let Some(tx) = slot.borrow_mut().take() {
                    let _ = tx.send(());
                }
            });
            thread::sleep(Duration::from_millis(2));
            true
        }

        let temp = TempDirGuard::new("agcoord-store-641-helpers-race");
        let state_dir = temp.path().join("state");
        fs::create_dir_all(&state_dir).unwrap();
        let paths = Paths::new(&state_dir);
        let setup = initialize_native(&paths, &BTreeMap::from([("jobs".to_owned(), 4)])).unwrap();
        seed_enforced_history_run(&setup, "check-1", &state_dir, &["/bin/true"]);
        rewind_additive_migrations(&setup);
        drop(setup);

        let run_race = |step: fn(&Connection) -> Result<()>| {
            let holder = connect(&paths).unwrap();
            holder.execute_batch("BEGIN IMMEDIATE").unwrap();
            let (entered_tx, entered_rx) = mpsc::channel::<()>();

            let mut workers = Vec::new();
            for _ in 0..2 {
                let worker_paths = paths.clone();
                let worker_tx = entered_tx.clone();
                workers.push(thread::spawn(move || {
                    let conn = connect(&worker_paths).unwrap();
                    BUSY_SIGNAL.with(|slot| {
                        *slot.borrow_mut() = Some(worker_tx);
                    });
                    conn.busy_handler(Some(notify_busy)).unwrap();
                    step(&conn)
                }));
            }
            drop(entered_tx);

            // Wait deterministically until both threads have entered SQLite's write-lock wait.
            entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("first worker did not reach write lock");
            entered_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("second worker did not reach write lock");
            holder.execute_batch("ROLLBACK").unwrap();
            drop(holder);

            for worker in workers {
                worker
                    .join()
                    .expect("schema worker panicked")
                    .expect("concurrent schema helper must succeed");
            }
        };

        run_race(ensure_cancellation_reason_column);
        run_race(ensure_land_batch_schema);
        run_race(crate::preempt::ensure_schema);
        run_race(crate::claims::ensure_schema);
        run_race(crate::overflow::ensure_schema);
        run_race(crate::overflow::record_missing_placement_scopes);
        run_race(crate::local_image::ensure_schema);
        run_race(ensure_gate_environment_schema);
        run_race(ensure_land_host_preflight_schema);
        run_race(ensure_snapshot_indexes);
        run_race(ensure_promotion_schema);
        run_race(crate::runtime_limit::ensure_schema);

        // Rewind again BEFORE testing nested-savepoint execution inside an already-open
        // `BEGIN IMMEDIATE` caller transaction so every helper performs real DDL/backfill
        // under `SAVEPOINT` rather than returning on its unlocked fast path.
        let rewinder = connect(&paths).unwrap();
        rewind_additive_migrations(&rewinder);
        assert!(!cancellation_reason_column_present(&rewinder, "main").unwrap());
        assert!(!land_batch_schema_present(&rewinder).unwrap());
        assert!(
            table_columns(&rewinder, "run_preemptions")
                .unwrap()
                .is_empty()
        );
        assert!(table_columns(&rewinder, "run_claims").unwrap().is_empty());
        assert!(
            table_columns(&rewinder, "claim_samples")
                .unwrap()
                .is_empty()
        );
        assert!(
            table_columns(&rewinder, "run_local_images")
                .unwrap()
                .is_empty()
        );
        assert!(!gate_environment_schema_present(&rewinder).unwrap());
        assert!(!land_host_preflight_schema_present(&rewinder).unwrap());
        assert!(!snapshot_indexes_present(&rewinder).unwrap());
        assert!(!promotion_columns_present(&rewinder, "main").unwrap());
        assert_eq!(
            crate::overflow::placement_scopes(&rewinder, ["check-1"])
                .unwrap_err()
                .code,
            "broker-state-invalid"
        );
        drop(rewinder);

        // 1. Nested savepoint DDL + outer `ROLLBACK` must undo every migration and backfill.
        let outer = connect(&paths).unwrap();
        outer.execute_batch("BEGIN IMMEDIATE").unwrap();
        ensure_cancellation_reason_column(&outer).unwrap();
        ensure_land_batch_schema(&outer).unwrap();
        crate::preempt::ensure_schema(&outer).unwrap();
        crate::claims::ensure_schema(&outer).unwrap();
        crate::overflow::ensure_schema(&outer).unwrap();
        crate::overflow::record_missing_placement_scopes(&outer).unwrap();
        crate::local_image::ensure_schema(&outer).unwrap();
        ensure_gate_environment_schema(&outer).unwrap();
        ensure_land_host_preflight_schema(&outer).unwrap();
        ensure_snapshot_indexes(&outer).unwrap();
        ensure_promotion_schema(&outer).unwrap();
        assert!(!outer.is_autocommit());
        assert!(cancellation_reason_column_present(&outer, "main").unwrap());
        assert!(land_batch_schema_present(&outer).unwrap());
        assert!(!table_columns(&outer, "run_preemptions").unwrap().is_empty());
        assert!(!table_columns(&outer, "run_claims").unwrap().is_empty());
        assert!(
            !table_columns(&outer, "run_local_images")
                .unwrap()
                .is_empty()
        );
        assert!(gate_environment_schema_present(&outer).unwrap());
        assert!(land_host_preflight_schema_present(&outer).unwrap());
        assert!(snapshot_indexes_present(&outer).unwrap());
        assert_eq!(
            crate::overflow::placement_scopes(&outer, ["check-1"]).unwrap()["check-1"]
                .allowed_runtimes,
            Some(vec!["local".to_owned()])
        );
        outer.execute_batch("ROLLBACK").unwrap();
        assert!(outer.is_autocommit());
        drop(outer);

        let rolled_back = connect(&paths).unwrap();
        assert!(!cancellation_reason_column_present(&rolled_back, "main").unwrap());
        assert!(!promotion_columns_present(&rolled_back, "main").unwrap());
        assert!(!land_batch_schema_present(&rolled_back).unwrap());
        assert!(
            table_columns(&rolled_back, "run_preemptions")
                .unwrap()
                .is_empty()
        );
        assert!(
            table_columns(&rolled_back, "run_claims")
                .unwrap()
                .is_empty()
        );
        assert!(
            table_columns(&rolled_back, "claim_samples")
                .unwrap()
                .is_empty()
        );
        assert!(
            table_columns(&rolled_back, "run_local_images")
                .unwrap()
                .is_empty()
        );
        assert!(!gate_environment_schema_present(&rolled_back).unwrap());
        assert!(!land_host_preflight_schema_present(&rolled_back).unwrap());
        assert!(!snapshot_indexes_present(&rolled_back).unwrap());
        assert_eq!(
            crate::overflow::placement_scopes(&rolled_back, ["check-1"])
                .unwrap_err()
                .code,
            "broker-state-invalid"
        );

        // 2. Injected failure mid-savepoint (after `claims::ensure_schema` has already run
        //    `CREATE TABLE run_claims` and `CREATE TABLE claim_samples`) must return the
        //    error, keep `!is_autocommit()`, roll back the partial DDL/writes, preserve
        //    earlier outer-transaction writes, and allow the outer `COMMIT` to succeed.
        rolled_back
            .execute_batch(
                "CREATE TRIGGER fail_claim_floor
                 BEFORE INSERT ON coordinator_meta
                 WHEN NEW.key = 'claim_learning_floor'
                 BEGIN
                     SELECT RAISE(ABORT, 'injected claim floor failure');
                 END;",
            )
            .unwrap();
        drop(rolled_back);

        let outer = connect(&paths).unwrap();
        outer.execute_batch("BEGIN IMMEDIATE").unwrap();
        set_metadata(&outer, "outer_sentinel", "survived").unwrap();
        let injected = crate::claims::ensure_schema(&outer).unwrap_err();
        assert_eq!(injected.code, "broker-database-error");
        assert!(
            injected.message.contains("injected claim floor failure"),
            "unexpected error: {injected:?}"
        );
        assert!(!outer.is_autocommit());
        assert!(table_columns(&outer, "run_claims").unwrap().is_empty());
        assert!(table_columns(&outer, "claim_samples").unwrap().is_empty());
        assert_eq!(
            metadata(&outer, "outer_sentinel").unwrap().as_deref(),
            Some("survived")
        );
        outer.execute_batch("COMMIT").unwrap();
        assert!(outer.is_autocommit());
        drop(outer);

        let after_partial_abort = connect(&paths).unwrap();
        assert_eq!(
            metadata(&after_partial_abort, "outer_sentinel")
                .unwrap()
                .as_deref(),
            Some("survived")
        );
        assert!(
            table_columns(&after_partial_abort, "run_claims")
                .unwrap()
                .is_empty()
        );
        assert!(
            table_columns(&after_partial_abort, "claim_samples")
                .unwrap()
                .is_empty()
        );
        after_partial_abort
            .execute_batch("DROP TRIGGER fail_claim_floor;")
            .unwrap();
        drop(after_partial_abort);

        // 3. Nested savepoint DDL + outer `COMMIT` persists every migration and backfill.
        let outer = connect(&paths).unwrap();
        outer.execute_batch("BEGIN IMMEDIATE").unwrap();
        ensure_cancellation_reason_column(&outer).unwrap();
        ensure_land_batch_schema(&outer).unwrap();
        crate::preempt::ensure_schema(&outer).unwrap();
        crate::claims::ensure_schema(&outer).unwrap();
        crate::overflow::ensure_schema(&outer).unwrap();
        crate::overflow::record_missing_placement_scopes(&outer).unwrap();
        crate::local_image::ensure_schema(&outer).unwrap();
        ensure_gate_environment_schema(&outer).unwrap();
        ensure_land_host_preflight_schema(&outer).unwrap();
        ensure_snapshot_indexes(&outer).unwrap();
        ensure_promotion_schema(&outer).unwrap();
        assert!(!outer.is_autocommit());
        outer.execute_batch("COMMIT").unwrap();
        drop(outer);

        let verify = connect(&paths).unwrap();
        assert!(cancellation_reason_column_present(&verify, "main").unwrap());
        assert!(promotion_schema_present(&verify).unwrap());
        assert!(land_batch_schema_present(&verify).unwrap());
        assert_eq!(
            crate::overflow::placement_scopes(&verify, ["check-1"]).unwrap()["check-1"]
                .allowed_runtimes,
            Some(vec!["local".to_owned()])
        );
        let sample_count: i64 = verify
            .query_row("SELECT COUNT(*) FROM claim_samples", [], |row| row.get(0))
            .unwrap();
        assert_eq!(sample_count, 1);
    }

    #[test]
    fn torn_unlocked_schema_precheck_defers_validation_to_immediate_snapshot() {
        use std::cell::RefCell;
        use std::sync::mpsc;

        thread_local! {
            static ENTERED_LOCK: RefCell<Option<mpsc::Sender<()>>> = const { RefCell::new(None) };
        }
        fn notify_lock_wait(_attempts: i32) -> bool {
            ENTERED_LOCK.with(|slot| {
                if let Some(tx) = slot.borrow_mut().take() {
                    let _ = tx.send(());
                }
            });
            thread::sleep(Duration::from_millis(2));
            true
        }

        let temp = TempDirGuard::new("agcoord-store-641-torn-precheck");
        let state_dir = temp.path().join("state");
        fs::create_dir_all(&state_dir).unwrap();
        let paths = Paths::new(&state_dir);
        let setup = initialize_native(&paths, &BTreeMap::from([("jobs".to_owned(), 4)])).unwrap();
        // Stage the exact torn observation a lock-free two-statement reader sees if a
        // concurrent migration commits between `table_columns("run_claims")` (`[]`) and
        // `table_columns("claim_samples")` (`[6 columns]`): only `claim_samples` is visible
        // in the pre-lock snapshot while an active writer holds `BEGIN IMMEDIATE` and
        // finishes creating `run_claims` before committing.
        setup
            .execute_batch(
                "DROP TABLE run_claims;
                 DELETE FROM coordinator_meta WHERE key = 'claim_learning_floor';",
            )
            .unwrap();
        drop(setup);

        let writer = connect(&paths).unwrap();
        writer.execute_batch("BEGIN IMMEDIATE").unwrap();

        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let reader_paths = paths.clone();
        let reader = thread::spawn(move || {
            let conn = connect(&reader_paths).unwrap();
            ENTERED_LOCK.with(|slot| {
                *slot.borrow_mut() = Some(entered_tx);
            });
            conn.busy_handler(Some(notify_lock_wait)).unwrap();
            crate::claims::ensure_schema(&conn)
        });

        // A torn unlocked observation (`runs == []`, `samples == [6 cols]`) must NOT emit
        // spurious `broker-schema-invalid` on the fast path; it must enter `BEGIN IMMEDIATE`
        // and wait for the writer's consistent post-commit snapshot.
        if let Err(wait_err) = entered_rx.recv_timeout(Duration::from_secs(5)) {
            let early = reader.join().expect("reader panicked");
            panic!(
                "reader returned early ({early:?}) instead of acquiring BEGIN IMMEDIATE on torn view: {wait_err}"
            );
        }

        writer
            .execute_batch(
                "CREATE TABLE run_claims (
                     run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
                     decision_json TEXT NOT NULL,
                     environment_json TEXT,
                     sample_state TEXT NOT NULL DEFAULT 'pending'
                         CHECK (sample_state IN ('pending', 'recorded', 'discarded')),
                     publication_authority INTEGER NOT NULL DEFAULT 0
                         CHECK (publication_authority IN (0, 1))
                 );
                 COMMIT;",
            )
            .unwrap();
        drop(writer);

        reader
            .join()
            .expect("reader panicked")
            .expect("claims::ensure_schema must succeed once locked re-check sees valid tables");

        // Conversely, when the consistent locked snapshot itself is partial or malformed,
        // `ensure_schema` helpers still refuse with `broker-schema-invalid` under the lock.
        let corrupt = connect(&paths).unwrap();
        corrupt.execute_batch("DROP TABLE run_claims;").unwrap();
        assert_eq!(
            crate::claims::ensure_schema(&corrupt).unwrap_err().code,
            "broker-schema-invalid"
        );
        corrupt
            .execute_batch(
                "DROP TABLE overflow_memory_backoff;
                 CREATE TABLE overflow_memory_backoff (destination TEXT PRIMARY KEY);",
            )
            .unwrap();
        assert_eq!(
            crate::overflow::ensure_schema(&corrupt).unwrap_err().code,
            "broker-schema-invalid"
        );
        corrupt
            .execute_batch(
                "DROP TABLE run_preemptions;
                 CREATE TABLE run_preemptions (run_id TEXT PRIMARY KEY);",
            )
            .unwrap();
        assert_eq!(
            crate::preempt::ensure_schema(&corrupt).unwrap_err().code,
            "broker-schema-invalid"
        );
    }
}
