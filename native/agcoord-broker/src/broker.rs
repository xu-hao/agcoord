use crate::error::{AppError, Result};
use crate::host;
use crate::overflow::Pool;
use crate::platform::{
    GroupMember, OwnerLock, group_members, process_group_exists, same_worker_process,
    signal_process_group, worker_identity_conflicts,
};
use crate::reservation::Reservation;
use crate::store::{
    GateEnvironmentMode, HOST_PREFLIGHT_FAILED, LAND_GATE_ENVIRONMENT_ENV, LiveSchedulerState,
    OVERFLOW_GATE_ENVIRONMENT_ENV, Paths, RunRecord, configured_preempt_after,
    configured_reserve_after, configured_stop_grace, connect, has_running_work_to_stop,
    initialize_native, load_live_runs, load_live_scheduler_state, load_run, load_running_state,
    load_runs, local_allocations, local_blockers, local_image_declared_names,
    maintain_child_cpu_leases, maintenance_record, map_database_error, mark_maintenance_drained,
    narrow_gate_environment, now, parse_gate_environment, parse_land_options,
    parse_local_image_environment, publication_failure_reason, reconcile_batch_on_leader_exit,
    record_gate_environment, record_land_host_preflight_command, retry_pending_batch_logs,
    select_land_batch_candidates, starving_row, validate_child_cpu_leases, within_busy_bound,
};
use crate::worker::{NativeWorker, PendingWorker, WorkerFault, WorkerSetup};
use crate::{
    cgroup, overflow, preempt, project_quota, reservation, resources, runtime_limit, socket,
};
use rusqlite::{Connection, params};
use serde_json::{Map, Value, json};
use signal_hook::consts::signal::{SIGINT, SIGTERM};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::OpenOptions;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const OWNER_LOCK_STARTUP_RETRY: Duration = crate::platform::OWNER_LOCK_RETRY;

const POLL_INTERVAL: Duration = Duration::from_millis(25);
const BATCH_LOG_RETRY_INTERVAL: Duration = Duration::from_secs(1);
const IDENTITY_COMMIT_RETRY_BOUND: Duration = Duration::from_millis(1500);
const CANCEL_GRACE: Duration = Duration::from_secs(2);
/// Failure reason of a job a stopping broker ended after its stop grace.
const BROKER_STOPPED: &str = "broker-stopped";
/// How long the managed service's broker waits, before it exits after a stop or a drain, for
/// the processes still in its own cgroup, such as the cleanup a stopped overflow executor
/// handed off to delete its remote job.
const CLEANUP_GRACE: Duration = Duration::from_secs(60);
/// How often that wait looks for the processes again.
const CLEANUP_POLL_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug)]
pub struct ServeOptions {
    pub state_dir: PathBuf,
    pub capacities: BTreeMap<String, u64>,
    pub idle_timeout: Option<Duration>,
    pub host_preflight: Option<host::PreflightOptions>,
    pub crash_after: Option<String>,
    pub stop_after: Option<String>,
    pub worker_fault: Option<WorkerFault>,
    pub cgroup_fixture: Option<PathBuf>,
    pub project_quota_fixture: Option<PathBuf>,
    pub local_userns: Option<bool>,
    pub local_bwrap: Option<bool>,
    pub local_image_bwrap: Option<bool>,
    /// A wait before exit that replaces the managed service's, in any broker (tests only).
    pub cleanup_grace: Option<Duration>,
    /// A cgroup directory whose processes the wait counts instead of the broker's own
    /// (tests only).
    pub cleanup_cgroup: Option<PathBuf>,
    /// The wait before a failed cgroup cleanup's first retry (tests only).
    pub cgroup_cleanup_retry_base: Option<Duration>,
}

pub struct Broker {
    paths: Paths,
    capacities: BTreeMap<String, u64>,
    local_runtime: overflow::Runtime,
    local_image_capabilities: BTreeSet<String>,
    idle_timeout: Option<Duration>,
    managed_host: bool,
    crash_after: Option<String>,
    stop_after: Option<String>,
    worker_fault: Option<WorkerFault>,
    resource_capabilities: Value,
    cgroup_backend: Option<cgroup::CgroupBackend>,
    project_quota_backend: Option<project_quota::ProjectQuotaBackend>,
    // Drop the listener socket before releasing `_owner` so `broker.sock` is unlinked under the lock.
    socket: socket::SocketListener,
    _owner: OwnerLock,
    /// Held for the owner's lifetime so its per-tick connections are never the spool's last.
    /// Closing the last connection to a WAL database checkpoints and deletes the WAL under an
    /// exclusive lock that every opening reader waits behind, which a slow disk stretches past
    /// a short `database_timeout`.  Its `data_version` also tells the scheduler whether any
    /// other connection, in this process or another, committed since the last admission pass.
    spool_anchor: Connection,
    /// What the last admission pass that found nothing more to start depended on; `None`
    /// until one completes, and after any pass that failed part way.
    settled: Option<Settled>,
    /// Overflow pools in the configured order of preference.
    overflow_pools: Vec<Pool>,
    children: HashMap<String, NativeWorker>,
    pending_setups: HashMap<String, (PendingWorker, WorkerSetup)>,
    /// When this owner first delivered each requested stop that is still in progress.
    cancellation_started: HashMap<String, Instant>,
    group_drain_started: HashMap<String, Instant>,
    batch_log_retry_at: Instant,
    stopped: Arc<AtomicBool>,
    stop_signals: usize,
    stop_grace: Duration,
    /// How long to wait before exit for the processes still in the broker's cgroup; `None`
    /// exits at once.
    cleanup_grace: Option<Duration>,
    /// The directory of that cgroup: the managed service's verified supervisor subgroup, a
    /// test's stand-in, or `None` for the one `/proc/self/cgroup` names.
    cleanup_cgroup: Option<PathBuf>,
    /// How long the oldest starving row waits, from when it last entered the queue, before
    /// it may preempt later checks.
    preempt_after: Duration,
    /// How long a row that was not promoted waits, from when it last entered the queue,
    /// before it may reserve capacity in one overflow pool.
    reserve_after: Duration,
    idle_since: Option<Instant>,
    allocation_recorder: crate::allocation_history::Recorder,
}

/// The inputs an admission pass that started nothing depended on.  While the spool is
/// unchanged and its wake time has not come, another pass would decide the same, so the
/// broker skips it and its cost does not grow with the queue.
struct Settled {
    /// The anchor connection's `data_version` read before the pass.
    data_version: i64,
    /// The earliest moment a time threshold the pass found pending could admit, place, or
    /// preempt a row, or abandon a preemption, with no change to the spool.
    wake: Option<Instant>,
}

/// The longest an admission pass that started nothing is trusted before the queue is walked
/// again, whatever its thresholds say.
const MAX_WAKE: Duration = Duration::from_secs(60);

/// The earliest of the moments an admission pass found it must look again by.
#[derive(Default)]
struct Wake(Option<Instant>);

impl Wake {
    /// Look again once `seconds` have passed; at once for zero.
    ///
    /// The thresholds are measured on the wall clock but the wake is kept on the monotonic
    /// clock, which stops while the machine is suspended, so no wake is set further than
    /// `MAX_WAKE` ahead: a threshold that came due during a suspension acts within that.
    fn after(&mut self, seconds: f64) {
        let seconds = if seconds.is_finite() {
            seconds.clamp(0.0, MAX_WAKE.as_secs_f64())
        } else {
            0.0
        };
        self.at(Instant::now() + Duration::from_secs_f64(seconds));
    }

    fn at(&mut self, moment: Instant) {
        self.0 = Some(self.0.map_or(moment, |earlier| earlier.min(moment)));
    }
}

/// A preemption the scheduler decided on in one pass: the starving row and the running
/// checks that must stop for it.
struct PreemptionPlan {
    starving: RunRecord,
    victims: Vec<RunRecord>,
}

/// The documented reason for one failed publication run: a red gate keeps its shell status
/// under `gate-failed`; every other handback carries the stable code of its exit status.
/// The coordinator-reserved land facts travel to the worker as arguments: every
/// `_AGCOORD_` name is removed from worker environments before launch.
fn land_request_options(run: &RunRecord) -> Result<Vec<String>> {
    let parsed = parse_land_options(&run.environment)?;
    let mut options = Vec::new();
    if !parsed.target_sync {
        options.push("--no-target-sync".to_owned());
    }
    if parsed.reuse_full {
        options.push("--reuse-full".to_owned());
    }
    if !parsed.deductive_bisect {
        options.push("--no-deductive-bisect".to_owned());
    }
    for sha in parsed.avoid {
        options.extend(["--avoid".to_owned(), sha]);
    }
    if let Some(preflight) = parsed.host_preflight_command {
        options.push("--host-preflight-command-json".to_owned());
        options.push(serde_json::to_string(&preflight).map_err(|error| {
            AppError::new(
                "broker-row-invalid",
                format!("cannot encode land host preflight command: {error}"),
            )
        })?);
    }
    Ok(options)
}

impl Broker {
    /// A row placed in a pool runs `EXECUTOR... -- COMMAND...`: the executor is this
    /// machine's worker and carries the submitted command to the pool.  A land keeps its
    /// local worker for preflight and publication, and only its gate goes through the
    /// executor.
    fn worker_command(
        &self,
        connection: &Connection,
        run: &RunRecord,
        placement: Option<(&Pool, &crate::placement::ExecutionShape)>,
    ) -> Result<Vec<String>> {
        let pool = placement.map(|(pool, _)| pool);
        let is_local_image =
            pool.is_none() && crate::local_image::load(connection, &run.run_id)?.is_some();
        let submitted = match pool {
            Some(pool) => {
                let mut command = pool.executor.clone();
                command.push("--".to_owned());
                command.extend(run.command.clone());
                command
            }
            None if is_local_image => {
                let python = run
                    .environment
                    .get(crate::local_image::PYTHON_ENV)
                    .filter(|path| Path::new(path).is_absolute())
                    .ok_or_else(|| {
                        AppError::new(
                            "broker-worker-start-failed",
                            "local-image executor Python is missing or no longer an absolute file",
                        )
                    })?;
                let declared = match run.kind.as_str() {
                    "check" => parse_local_image_environment(&run.environment)?.unwrap_or_default(),
                    "full" | "land" => {
                        parse_gate_environment(&run.environment)?.unwrap_or_default()
                    }
                    _ => BTreeSet::new(),
                };
                let mut command = vec![
                    python.clone(),
                    "-m".to_owned(),
                    "agcoord.local_image".to_owned(),
                    "--run-id".to_owned(),
                    run.run_id.clone(),
                    "--state-dir".to_owned(),
                    self.paths.state_dir.to_string_lossy().into_owned(),
                    "--checkout".to_owned(),
                    run.checkout.to_string_lossy().into_owned(),
                    "--repository-id".to_owned(),
                    run.repository_id.clone(),
                ];
                let (_, required_capabilities) =
                    overflow::parse_placement_constraints(&run.environment)?;
                if required_capabilities.contains(overflow::BWRAP_CAPABILITY)
                    && self
                        .local_image_capabilities
                        .contains(overflow::BWRAP_CAPABILITY)
                {
                    command.push("--bwrap".to_owned());
                }
                if !self.managed_host {
                    // Without this flag the wrapper uses only the host-installed entrypoints.
                    command.push("--unmanaged".to_owned());
                }
                if !self.managed_host
                    && cfg!(debug_assertions)
                    && let Some(image_bin) = std::env::current_exe()
                        .ok()
                        .and_then(|p| p.parent().map(|dir| dir.join("agcoord-image")))
                        .filter(|p| p.is_file())
                {
                    command.push("--image-bin".to_owned());
                    command.push(image_bin.to_string_lossy().into_owned());
                }
                for name in local_image_declared_names(&declared) {
                    command.push("--env".to_owned());
                    command.push(name);
                }
                // The sandbox sees no host home, so the wrapper mounts the workstation's
                // result-cache key read-only at a fixed path instead of passing its host path.
                if let Some(key) = overflow::local_image_result_cache_credentials(&run.environment)?
                {
                    command.push("--result-cache-credentials".to_owned());
                    command.push(key);
                }
                command.push("--".to_owned());
                command.extend(run.command.clone());
                command
            }
            None => run.command.clone(),
        };
        if run.kind != "land" {
            return Ok(submitted);
        }
        let python = run
            .environment
            .get("_AGCOORD_LAND_PYTHON")
            .filter(|path| Path::new(path).is_absolute())
            .ok_or_else(|| {
                AppError::new(
                    "broker-worker-start-failed",
                    "land worker Python is missing or no longer an absolute file",
                )
            })?;
        let adapter = run.publication_adapter.as_deref().ok_or_else(|| {
            AppError::new("broker-row-invalid", "land run has no publication adapter")
        })?;
        let request = run.publication_request.as_ref().ok_or_else(|| {
            AppError::new("broker-row-invalid", "land run has no publication request")
        })?;
        let head = run
            .head_sha
            .as_deref()
            .ok_or_else(|| AppError::new("broker-row-invalid", "land run has no exact head"))?;
        let mut command = vec![
            python.clone(),
            "-m".to_owned(),
            "agcoord.land".to_owned(),
            "--run-id".to_owned(),
            run.run_id.clone(),
            "--state-dir".to_owned(),
            self.paths.state_dir.to_string_lossy().into_owned(),
        ];
        command.extend([
            "--checkout".to_owned(),
            run.checkout.to_string_lossy().into_owned(),
            "--branch".to_owned(),
            run.branch.clone(),
            "--head-sha".to_owned(),
            head.to_owned(),
            "--adapter".to_owned(),
            adapter.to_owned(),
            "--request-json".to_owned(),
            serde_json::to_string(request).map_err(|error| {
                AppError::new(
                    "broker-row-invalid",
                    format!("cannot encode land publication request: {error}"),
                )
            })?,
        ]);
        command.extend(land_request_options(run)?);
        if is_local_image {
            command.push("--local-image".to_owned());
        }
        let target_runtime = placement.map_or_else(
            || {
                if is_local_image {
                    overflow::Runtime::local(
                        self.local_runtime.capacities.clone(),
                        self.local_image_capabilities.clone(),
                    )
                } else {
                    self.local_runtime.clone()
                }
            },
            |(pool, shape)| pool.runtime_for_shape(Some(&shape.name)),
        );
        let (max_batch_size, candidates, screened) =
            select_land_batch_candidates(&self.paths, connection, run, &target_runtime)?;
        if screened {
            command.push("--batch-max-size".to_owned());
            command.push(max_batch_size.to_string());
            command.push("--batch-candidates-json".to_owned());
            command.push(serde_json::to_string(&candidates).map_err(|error| {
                AppError::new(
                    "broker-row-invalid",
                    format!("cannot encode land batch candidates: {error}"),
                )
            })?);
        }
        command.push("--".to_owned());
        command.extend(submitted);
        Ok(command)
    }
    pub fn start(options: ServeOptions) -> Result<Self> {
        let managed_host = options.host_preflight.is_some();
        let mut cleanup_cgroup = options.cleanup_cgroup.clone();
        if let Some(preflight) = &options.host_preflight {
            host::preflight(preflight)?;
            if cleanup_cgroup.is_none() {
                cleanup_cgroup = Some(host::service_group(preflight)?);
            }
        }
        let paths = Paths::new(&options.state_dir);
        paths.prepare()?;
        let mut paths = paths.configured()?;
        paths.gate_path = crate::store::configured_gate_path(&paths)?;
        let resource_configuration = resources::load_configuration(&options.state_dir)?;
        let mut local_capabilities = overflow::load_local_capabilities(&options.state_dir)?;
        let overflow_pools = overflow::load_pools(&options.state_dir)?;
        let capacities = if options.capacities.is_empty() {
            resource_configuration.capacities.clone()
        } else {
            options.capacities.clone()
        };
        if capacities.is_empty()
            || capacities.values().any(|units| *units == 0)
            || !capacities.contains_key("jobs")
        {
            return Err(AppError::new(
                "broker-config-invalid",
                "capacities require a positive jobs entry",
            ));
        }
        let userns_available = options
            .local_userns
            .unwrap_or_else(overflow::probe_local_userns);
        if userns_available {
            local_capabilities.insert(overflow::USERNS_CAPABILITY.to_owned());
        }
        let bwrap_available = options.local_bwrap.unwrap_or_else(|| {
            if options.local_userns == Some(false) {
                false
            } else {
                overflow::probe_local_bwrap()
            }
        });
        if bwrap_available {
            local_capabilities.insert(overflow::BWRAP_CAPABILITY.to_owned());
        }
        let local_runtime = overflow::Runtime::local(capacities.clone(), local_capabilities);
        let LocalImageRuntime {
            enter: local_image_enter,
            bwrap: image_bwrap_available,
        } = local_image_runtime(
            managed_host,
            options.local_userns,
            options.local_image_bwrap,
            userns_available,
            &InstalledImageProbes,
        );
        let mut local_image_capabilities = BTreeSet::new();
        if image_bwrap_available {
            local_image_capabilities.insert(overflow::BWRAP_CAPABILITY.to_owned());
        }
        let mut capability_map = Map::new();
        let referenced_backends: BTreeSet<String> = resource_configuration
            .bindings
            .values()
            .filter_map(|binding| binding.backend.clone())
            .collect();
        if options.cgroup_fixture.is_some()
            && !referenced_backends.contains(resources::CGROUP_BACKEND)
        {
            return Err(AppError::new(
                "broker-config-invalid",
                "cgroup fixture requires at least one cgroup-v2 binding",
            ));
        }
        if options.project_quota_fixture.is_some()
            && !referenced_backends.contains(project_quota::PROJECT_QUOTA_BACKEND)
        {
            return Err(AppError::new(
                "broker-config-invalid",
                "project quota fixture requires at least one project-quota binding",
            ));
        }
        let mut cgroup_backend = if referenced_backends.contains(resources::CGROUP_BACKEND) {
            Some(
                cgroup::CgroupBackend::new(
                    &resource_configuration,
                    &options.state_dir,
                    options.cgroup_fixture.as_deref(),
                )
                .map_err(|error| {
                    AppError::new(
                        "broker-config-invalid",
                        format!("cannot initialize cgroup-v2 backend: {}", error.code),
                    )
                })?
                .with_cleanup_retry_base(options.cgroup_cleanup_retry_base),
            )
        } else {
            None
        };
        let project_quota_backend =
            if referenced_backends.contains(project_quota::PROJECT_QUOTA_BACKEND) {
                Some(
                    project_quota::ProjectQuotaBackend::new(
                        &paths.state_dir,
                        options.project_quota_fixture.as_deref(),
                    )
                    .map_err(|error| {
                        AppError::new(
                            "broker-config-invalid",
                            format!("cannot initialize project-quota backend: {}", error.code),
                        )
                    })?,
                )
            } else {
                None
            };
        for backend in &referenced_backends {
            let capability = if backend == resources::CGROUP_BACKEND {
                cgroup_backend.as_mut().unwrap().capability()
            } else if backend == project_quota::PROJECT_QUOTA_BACKEND {
                project_quota_backend.as_ref().unwrap().capability()
            } else {
                resources::Capability::unavailable("backend-unavailable")
            };
            capability_map.insert(backend.clone(), capability.to_value());
        }
        let resource_capabilities = Value::Object(capability_map);
        let capacities_json = serde_json::to_string(&capacities).map_err(|error| {
            AppError::new(
                "broker-config-invalid",
                format!("cannot encode capacities: {error}"),
            )
        })?;
        let bindings_json =
            serde_json::to_string(&resources::bindings_value(&resource_configuration.bindings))
                .map_err(|error| {
                    AppError::new(
                        "broker-config-invalid",
                        format!("cannot encode resource bindings: {error}"),
                    )
                })?;
        let capabilities_json = serde_json::to_string(&resource_capabilities).map_err(|error| {
            AppError::new(
                "broker-config-invalid",
                format!("cannot encode resource capabilities: {error}"),
            )
        })?;
        let process_start_token = crate::platform::process_start_token(std::process::id())
            .ok_or_else(|| {
                AppError::new(
                    "broker-owner-metadata-failed",
                    "cannot identify broker process",
                )
            })?;
        let owner_metadata = format!(
            "pid={}\nprocess_start_token={}\nprotocol=5\nimplementation=rust-native\nversion={}\nbuild={}\ncapacities={}\nresource_bindings={}\nresource_capabilities={}\nlocal_runtime={}\nlocal_image=1\nlocal_image_enter={}\nlocal_image_capabilities={}\noverflow_pools={}\nqueue_promotion=1\nhost_preflight=1\n",
            std::process::id(),
            process_start_token,
            env!("CARGO_PKG_VERSION"),
            env!("AGCOORD_BUILD_ID"),
            capacities_json,
            bindings_json,
            capabilities_json,
            overflow::local_runtime_json(&local_runtime),
            i32::from(local_image_enter),
            overflow::local_image_capabilities_json(&local_image_capabilities),
            overflow::pools_json(&overflow_pools),
        );
        let mut owner = OwnerLock::acquire_with_retry(
            &options.state_dir,
            OWNER_LOCK_STARTUP_RETRY,
            Some(&format!("{owner_metadata}phase=starting\n")),
        )?;
        if options.crash_after.as_deref() == Some("owner-lock") {
            std::process::exit(86);
        }
        let (connection, runs) =
            within_busy_bound(&paths, |attempt| Self::open_spool(attempt, &capacities))?;
        // The anchor outlives startup; give it the whole bound back for every later wait.
        connection
            .busy_timeout(paths.busy_bound())
            .map_err(map_database_error)?;
        if cgroup_backend.is_none()
            && runs
                .iter()
                .any(|run| run.resource_state.contains_key(resources::CGROUP_BACKEND))
        {
            return Err(AppError::new(
                "broker-row-invalid",
                "stored cgroup recovery state has no configured native backend",
            ));
        }
        if cgroup_backend.is_none()
            && cgroup::CgroupBackend::has_leftover_manifests(&options.state_dir).map_err(
                |error| {
                    AppError::new(
                        "broker-row-invalid",
                        format!("cannot read the cgroup cleanup records: {}", error.code),
                    )
                },
            )?
        {
            return Err(AppError::new(
                "broker-row-invalid",
                "stored cgroup cleanup state has no configured native backend",
            ));
        }
        if project_quota_backend.is_none()
            && runs.iter().any(|run| {
                run.resource_state
                    .contains_key(project_quota::PROJECT_QUOTA_BACKEND)
            })
        {
            return Err(AppError::new(
                "broker-row-invalid",
                "stored project quota recovery state has no configured native backend",
            ));
        }
        if let Some(backend) = &mut cgroup_backend {
            let mut abandon_reused_root = false;
            for run in &runs {
                let Some(record) = run.resource_state.get(resources::CGROUP_BACKEND) else {
                    continue;
                };
                let request = Self::cgroup_request(run, &record.resources)?;
                match backend.validate_recovery(&request, &record.handle) {
                    Ok(()) => {}
                    Err(error)
                        if error.code == "root-reused"
                            && run.status == "running"
                            && !same_worker_process(
                                run.worker_pid,
                                run.worker_start_token.as_deref(),
                            ) =>
                    {
                        abandon_reused_root = true;
                    }
                    Err(error) => {
                        return Err(AppError::new(
                            "broker-row-invalid",
                            format!(
                                "run {} has invalid cgroup recovery state: {}",
                                run.run_id, error.code
                            ),
                        ));
                    }
                }
            }
            // Every row that names this root has been checked above, so a root that the
            // owner record no longer matches has no live recorded worker, including when no
            // row carries a cgroup record (a clean stop and start recreates the root).
            if !abandon_reused_root {
                abandon_reused_root = backend.owner_root_reused().map_err(|error| {
                    AppError::new(
                        "broker-row-invalid",
                        format!("cannot read the cgroup owner record: {}", error.code),
                    )
                })?;
            }
            if abandon_reused_root {
                backend.abandon_reused_root().map_err(|error| {
                    AppError::new(
                        "broker-row-invalid",
                        format!(
                            "cannot abandon dead workers' reused cgroup root: {}",
                            error.code
                        ),
                    )
                })?;
            }
            let live_runs: BTreeSet<String> = runs
                .iter()
                .filter(|run| matches!(run.status.as_str(), "queued" | "running"))
                .map(|run| run.run_id.clone())
                .collect();
            for notice in backend
                .recover_leftover_cleanups(&live_runs, Instant::now())
                .map_err(|error| {
                    AppError::new(
                        "broker-row-invalid",
                        format!("cannot read the cgroup cleanup records: {}", error.code),
                    )
                })?
            {
                eprintln!("{notice}");
            }
        }
        if let Some(backend) = &project_quota_backend {
            for run in &runs {
                let Some(record) = run.resource_state.get(project_quota::PROJECT_QUOTA_BACKEND)
                else {
                    continue;
                };
                let request = Self::project_quota_request(run, &record.resources)?;
                backend
                    .validate_recovery(&request, &record.handle)
                    .map_err(|error| {
                        AppError::new(
                            "broker-row-invalid",
                            format!(
                                "run {} has invalid project quota recovery state: {}",
                                run.run_id, error.code
                            ),
                        )
                    })?;
            }
        }
        let started_at = now(&connection)?;
        let stopped = Arc::new(AtomicBool::new(false));
        signal_hook::flag::register(SIGTERM, Arc::clone(&stopped)).map_err(|error| {
            AppError::new(
                "broker-signal-handler-failed",
                format!("cannot install SIGTERM handler: {error}"),
            )
        })?;
        signal_hook::flag::register(SIGINT, Arc::clone(&stopped)).map_err(|error| {
            AppError::new(
                "broker-signal-handler-failed",
                format!("cannot install SIGINT handler: {error}"),
            )
        })?;
        let stop_grace = configured_stop_grace(&paths)?;
        let preempt_after = configured_preempt_after(&paths)?;
        let reserve_after = configured_reserve_after(&paths)?;
        let socket = socket::SocketListener::bind(&paths.state_dir)?;
        Self::stop_if_requested(options.stop_after.as_deref(), "socket-bind");
        owner.publish(&format!(
            "{owner_metadata}phase=serving\nstarted_at={started_at}\n"
        ))?;
        Ok(Self {
            paths,
            capacities,
            local_runtime,
            local_image_capabilities,
            idle_timeout: options.idle_timeout,
            managed_host,
            crash_after: options.crash_after,
            stop_after: options.stop_after,
            worker_fault: options.worker_fault,
            resource_capabilities,
            cgroup_backend,
            project_quota_backend,
            socket,
            _owner: owner,
            spool_anchor: connection,
            settled: None,
            overflow_pools,
            children: HashMap::new(),
            pending_setups: HashMap::new(),
            cancellation_started: HashMap::new(),
            group_drain_started: HashMap::new(),
            batch_log_retry_at: Instant::now(),
            stopped,
            stop_signals: 0,
            stop_grace,
            cleanup_grace: cleanup_grace(managed_host, options.cleanup_grace),
            cleanup_cgroup,
            preempt_after,
            reserve_after,
            idle_since: None,
            allocation_recorder: crate::allocation_history::Recorder::default(),
        })
    }

    /// Open, migrate, and reconcile the spool an owner is starting on, and read its rows.
    ///
    /// Every step is idempotent, so a busy spool that interrupts it leaves nothing a
    /// repeat cannot finish: `start` runs it whole within the spool's busy bound.
    fn open_spool(
        paths: &Paths,
        capacities: &BTreeMap<String, u64>,
    ) -> Result<(Connection, Vec<RunRecord>)> {
        let connection = initialize_native(paths, capacities)?;
        crate::recovery::record(&connection)?;
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(map_database_error)?;
        let runs = load_runs(&connection)?;
        if let Some(maintenance) = maintenance_record(&connection)? {
            let live = runs
                .iter()
                .filter(|run| matches!(run.status.as_str(), "queued" | "running"))
                .count();
            if maintenance.state == "drained" && live != 0 {
                return Err(AppError::new(
                    "broker-maintenance-invalid",
                    "coordinator maintenance state is drained but live rows remain",
                ));
            }
            if live == 0 && maintenance.state != "recovering" {
                mark_maintenance_drained(&connection)?;
                connection
                    .execute_batch("COMMIT")
                    .map_err(map_database_error)?;
                return Err(AppError::new(
                    "broker-drained",
                    format!(
                        "coordinator is drained as {}; resume it before starting a broker",
                        maintenance.drain_id
                    ),
                ));
            }
        }
        connection
            .execute_batch("COMMIT")
            .map_err(map_database_error)?;
        preempt::recover(&connection)?;
        crate::claims::recover(&connection)?;
        crate::store::recover_land_batch_environments(&connection)?;
        overflow::recover(&connection)?;
        crate::overflow_memory::recover(&connection)?;
        validate_child_cpu_leases(&connection)?;
        maintain_child_cpu_leases(&connection)?;
        Ok((connection, runs))
    }

    fn crash(&self, point: &str) {
        if self.crash_after.as_deref() == Some(point) {
            std::process::exit(86);
        }
    }

    /// Stop this process at a point a debug build was asked to stop at, until it is
    /// continued.  A test uses the pause to act between two steps of one owner.
    fn stop_if_requested(stop_after: Option<&str>, point: &str) {
        if stop_after == Some(point) {
            // SAFETY: raise only delivers a signal to the calling process.
            unsafe {
                libc::raise(libc::SIGSTOP);
            }
        }
    }

    fn stop_at(&self, point: &str) {
        Self::stop_if_requested(self.stop_after.as_deref(), point);
    }

    pub fn serve(mut self) -> Result<()> {
        let outcome = self.serve_loop();
        self.socket.drain_and_close(&self.paths.state_dir);
        outcome
    }

    fn serve_loop(&mut self) -> Result<()> {
        loop {
            if self.stop_signalled() {
                return self.graceful_shutdown();
            }
            self.socket.serve_pending(&self.paths.state_dir, 64);
            self.retry_cgroup_cleanups();
            match self.pump_once() {
                Ok(()) => {}
                Err(error) if error.code == "broker-database-busy" => {
                    let _ = self.socket.poll_or_sleep(POLL_INTERVAL);
                    continue;
                }
                Err(error) => return Err(error),
            }
            if self.stop_signalled() {
                return self.graceful_shutdown();
            }
            // Write on the anchor: its own commits do not change PRAGMA data_version,
            // so idle history never invalidates the settled admission pass.
            self.allocation_recorder.tick(
                &self.spool_anchor,
                &self.paths,
                &self.capacities,
                &self.overflow_pools,
            );
            let (has_live, drained) = match self.check_idle_drain() {
                Ok(status) => status,
                Err(error) if error.code == "broker-database-busy" => {
                    let _ = self.socket.poll_or_sleep(POLL_INTERVAL);
                    continue;
                }
                Err(error) => return Err(error),
            };
            if drained {
                self.wait_for_left_processes();
                return Ok(());
            }
            if has_live {
                self.idle_since = None;
            } else {
                if let Some(idle_timeout) = self.idle_timeout {
                    let since = self.idle_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= idle_timeout {
                        return Ok(());
                    }
                }
            }
            if self.socket.serve_pending(&self.paths.state_dir, 64) > 0 {
                continue;
            }
            let _ = self.socket.poll_or_sleep(POLL_INTERVAL);
        }
    }

    fn check_idle_drain(&self) -> Result<(bool, bool)> {
        let connection = connect(&self.paths)?;
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(map_database_error)?;
        let has_live: bool = connection
            .query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM runs WHERE status IN ('queued', 'running')
                )",
                [],
                |row| row.get(0),
            )
            .map_err(map_database_error)?;
        if !has_live && maintenance_record(&connection)?.is_some_and(|m| m.state != "recovering") {
            mark_maintenance_drained(&connection)?;
            connection
                .execute_batch("COMMIT")
                .map_err(map_database_error)?;
            return Ok((false, true));
        }
        connection
            .execute_batch("COMMIT")
            .map_err(map_database_error)?;
        Ok((has_live, false))
    }

    fn validate_active(
        &self,
        active: &[RunRecord],
        placed: &BTreeMap<String, String>,
        batch_followers: &BTreeMap<String, String>,
        batch_owners: &BTreeMap<String, String>,
    ) -> Result<()> {
        for (name, units) in local_allocations(active, placed, batch_followers) {
            if units > self.capacities.get(&name).copied().unwrap_or(0) {
                return Err(AppError::new(
                    "broker-active-state-invalid",
                    format!("active allocation for {name} exceeds configured capacity"),
                ));
            }
        }
        let mut repositories: BTreeMap<&str, Vec<&RunRecord>> = BTreeMap::new();
        for run in active {
            repositories
                .entry(&run.repository_id)
                .or_default()
                .push(run);
        }
        for (repository, runs) in repositories {
            let mut gate_branches = BTreeSet::new();
            for run in &runs {
                if matches!(run.kind.as_str(), "full" | "land")
                    && !gate_branches.insert(&run.branch)
                {
                    return Err(AppError::new(
                        "broker-active-state-invalid",
                        format!("repository {repository} has overlapping branch gates"),
                    ));
                }
            }
            let barriers: Vec<_> = runs.iter().filter(|run| run.barrier).collect();
            if barriers.is_empty() {
                continue;
            }
            let owner_of = |run_id: &str| -> String {
                batch_owners
                    .get(run_id)
                    .cloned()
                    .unwrap_or_else(|| run_id.to_owned())
            };
            let first_owner = owner_of(&barriers[0].run_id);
            let overlap = barriers
                .iter()
                .any(|barrier| owner_of(&barrier.run_id) != first_owner)
                || runs.iter().any(|run| {
                    !run.barrier
                        && barriers
                            .iter()
                            .any(|barrier| run.worktree_id == barrier.worktree_id)
                });
            if overlap {
                return Err(AppError::new(
                    "broker-active-state-invalid",
                    format!("repository {repository} has overlapping barrier work"),
                ));
            }
        }
        Ok(())
    }

    /// Observe running work, then run an admission pass unless nothing it depends on has
    /// changed since the last one that started nothing.
    fn pump_once(&mut self) -> Result<()> {
        let mut connection = connect(&self.paths)?;
        self.retry_batch_logs(&mut connection)?;
        maintain_child_cpu_leases(&connection)?;
        let state = load_running_state(&connection)?;
        self.validate_active(
            &state.active,
            &state.placed,
            &state.batch_followers,
            &state.batch_owners,
        )?;
        for run in &state.active {
            if state.batch_followers.contains_key(&run.run_id) {
                continue;
            }
            if let Some(pool) = state
                .placed
                .get(&run.run_id)
                .and_then(|name| self.overflow_pools.iter().find(|pool| pool.name == *name))
            {
                self.expire_overflow(&connection, run, pool)?;
            } else {
                self.expire_local(&connection, run, &state.placed)?;
            }
            self.observe(&connection, run)?;
        }
        maintain_child_cpu_leases(&connection)?;
        drop(connection);

        // Read before the pass, so a commit that lands while it runs, the pass's own
        // included, makes the next tick look again.
        let data_version = self.spool_data_version()?;
        if self.settled.as_ref().is_some_and(|settled| {
            settled.data_version == data_version
                && settled.wake.is_none_or(|wake| Instant::now() < wake)
        }) {
            if cfg!(debug_assertions) && self.paths.state_dir.join("test-observe-idle").exists() {
                let _ = std::fs::write(self.paths.state_dir.join("test-admission-idle"), "idle");
            }
            return Ok(());
        }
        self.settled = None;
        let wake = self.admit()?;
        self.settled = Some(Settled {
            data_version,
            wake: wake.0,
        });
        Ok(())
    }

    fn spool_data_version(&self) -> Result<i64> {
        self.spool_anchor
            .query_row("PRAGMA data_version", [], |row| row.get(0))
            .map_err(map_database_error)
    }

    /// Start, place, or preempt for queued rows until none can be, and say when a time
    /// threshold could change that with no change to the spool.
    fn admit(&mut self) -> Result<Wake> {
        loop {
            let mut wake = Wake::default();
            let connection = connect(&self.paths)?;
            let mut state = load_live_scheduler_state(&connection)?;
            state.local_images.capabilities = self.local_image_capabilities.clone();
            self.validate_active(
                &state.active,
                &state.placed,
                &state.batch_followers,
                &state.batch_owners,
            )?;
            if state.recovery {
                // The proof helper on disk decides admission too; it is not in the spool.
                wake.after(0.0);
            }
            if self.abandon_overdue_preemptions(&connection, &state.preemption, &mut wake)? {
                // The abandoned preemption no longer holds later rows; plan from that state.
                continue;
            }
            let used = local_allocations(&state.active, &state.placed, &state.batch_followers);
            // A preemption this pass decides on holds later rows from this moment, before
            // its stops are requested: admitting a row that takes what the starving row
            // lacks would only add that row to the victims.
            let plan = match &state.hold {
                Some(_) => None,
                None => self.preemption_plan(&connection, &state, &used, &mut wake)?,
            };
            let hold = state
                .hold
                .clone()
                .or_else(|| plan.as_ref().map(|plan| preempt::Hold::of(&plan.starving)));
            let reservation =
                self.pin_reservation(&connection, &state, &used, hold.as_ref(), &mut wake)?;
            // This machine is always preferred, then a pool: a row preempts only when
            // nothing more can be admitted or placed in this pass.
            let selected = match self.next_admissible(&state, &used, hold.as_ref()) {
                Some(next) => Some((next, None)),
                None => self
                    .next_overflow(
                        &connection,
                        &state,
                        &used,
                        hold.as_ref(),
                        reservation.as_ref(),
                        &mut wake,
                    )?
                    .map(|(next, pool, shape)| (next, Some((pool, shape)))),
            };
            drop(connection);
            let Some((next, placement)) = selected else {
                let Some(plan) = plan else {
                    return Ok(wake);
                };
                if self.request_preemption(&plan)? {
                    continue;
                }
                return Ok(wake);
            };
            self.start_worker(&next, placement.as_ref().map(|(pool, shape)| (pool, shape)))?;
        }
    }

    /// Decide whether the first starving row may preempt now, and which checks stop for it.
    ///
    /// Only the first queued row in queue order that fits this machine when idle and lacks
    /// nothing but local capacity is considered.  A land or any promoted row may preempt at
    /// once; any other row must first have waited `preempt_after` since it last entered the
    /// queue, so a check that was just requeued does not stop another one in its turn.
    /// Victims are running local checks strictly behind the starving row in `queue_order()`
    /// whose environment is still retained, so that they can be requeued.  A promoted row may
    /// therefore preempt older unpromoted checks and later-promoted checks, never an
    /// earlier-promoted check, while unpromoted queues keep submission order.
    fn preemption_plan(
        &self,
        connection: &Connection,
        state: &LiveSchedulerState,
        used: &BTreeMap<String, u64>,
        wake: &mut Wake,
    ) -> Result<Option<PreemptionPlan>> {
        let Some(starving) = starving_row(
            &state.active,
            &state.queued,
            &self.local_runtime,
            used,
            &state.placed,
            &state.batch_followers,
            &state.local_images,
        ) else {
            return Ok(None);
        };
        if starving.kind != "land" && starving.promoted_seq.is_none() {
            let waited = overflow::waited(connection, state.preemption.queued_since(starving))?;
            let threshold = self.preempt_after.as_secs_f64();
            if waited < threshold {
                wake.after(threshold - waited);
                return Ok(None);
            }
        }
        let candidates: Vec<&RunRecord> = state
            .active
            .iter()
            .filter(|run| {
                run.kind == "check"
                    && run.queue_order() > starving.queue_order()
                    && !run.cancel_requested
                    && run.worker_pid.is_some()
                    && !state.placed.contains_key(&run.run_id)
                    && state.preemption.preemptible.contains(&run.run_id)
            })
            .collect();
        Ok(
            preempt::plan(starving, used, &self.local_runtime.capacities, &candidates).map(
                |victims| PreemptionPlan {
                    starving: starving.clone(),
                    victims: victims.into_iter().cloned().collect(),
                },
            ),
        )
    }

    /// Durably ask every planned victim to stop.  The ordinary cancellation path then ends
    /// each one as a complete process group, and its terminal transition requeues it.
    fn request_preemption(&self, plan: &PreemptionPlan) -> Result<bool> {
        let requested = preempt::request(&connect(&self.paths)?, &plan.starving, &plan.victims)?;
        if requested {
            self.crash("preemption-request");
            self.stop_at("preemption-request");
        }
        Ok(requested)
    }

    /// Stop waiting for victims that outlive the stop bound, and say whether any did.
    ///
    /// The bound runs from the first stop this owner delivered to the victim, not from the
    /// request: an owner that took over, or one whose pass stalled, has not yet given the
    /// victim its chance to stop.  An overdue victim keeps its claim until its processes are
    /// really gone, so nothing is admitted into its claim while any of them runs.  Later rows stop
    /// waiting behind the preemption, and the event is recorded as an incident in the
    /// victim's log and the broker's diagnostics.
    fn abandon_overdue_preemptions(
        &self,
        connection: &Connection,
        preemption: &preempt::Live,
        wake: &mut Wake,
    ) -> Result<bool> {
        let mut abandoned = false;
        for stop in &preemption.stops {
            if stop.abandoned {
                continue;
            }
            let delivered = self.cancellation_started.get(&stop.run_id);
            let overdue =
                delivered.is_some_and(|delivered| delivered.elapsed() >= preempt::STOP_BOUND);
            if !overdue {
                // Delivering the stop changes nothing in the spool, so look again until it
                // is delivered and then when its bound runs out.
                match delivered {
                    Some(delivered) => wake.at(*delivered + preempt::STOP_BOUND),
                    None => wake.after(0.0),
                }
                continue;
            }
            if !preempt::abandon(connection, &stop.run_id)? {
                continue;
            }
            abandoned = true;
            let incident = format!(
                "AGCoord: incident: {victim} was still running {bound} seconds after it was \
                 told to stop for the preemption requested by {preemptor}; that preemption \
                 is abandoned and {victim} keeps its claim until it is gone",
                victim = stop.run_id,
                bound = preempt::STOP_BOUND.as_secs(),
                preemptor = stop.preemptor,
            );
            eprintln!("{incident}");
            self.append_run_log(&stop.run_id, &[incident]);
        }
        Ok(abandoned)
    }

    /// Append coordinator lines to a run's log, starting on a line of their own.
    ///
    /// When the log already ends with exactly these lines it is left as it is, so a pass
    /// that is repeated after its commit failed, or a preemption requeue that a replacement
    /// owner completes, does not write them twice.  A log that cannot be written does not
    /// hold up the change the lines explain: each failure is reported on standard error as
    /// an incident naming the run and the log's path.
    fn append_run_log(&self, run_id: &str, lines: &[String]) {
        let block: String = lines.iter().map(|line| format!("{line}\n")).collect();
        if let Err(error) = crate::store::append_run_log(&self.paths, run_id, &block) {
            eprintln!("AGCoord: incident: {error}");
        }
    }

    /// Write the lines that explain how a run ends or why it returns to the queue, inside the
    /// transaction that records it and before that commits.
    ///
    /// A client following the run prints its log to the end once it sees the row change and
    /// may then stop reading, so every line that belongs to the change is in the log before
    /// any client can see it, unless writing the log fails, which is reported and does not
    /// hold up the change.
    fn log_finish(&self, run_id: &str, lines: &[String]) {
        self.append_run_log(run_id, lines);
        self.crash("finish-log");
    }

    /// Decide which waiting row holds the one reservation in an overflow pool, and record it.
    ///
    /// It belongs to the first row in queue order that was promoted or has waited
    /// `reserve_after`, lacks only capacity, cannot be placed now, and has a pool that would
    /// take it once running placements end.  A row that a preemption is already serving here
    /// needs none.
    fn pin_reservation(
        &self,
        connection: &Connection,
        state: &LiveSchedulerState,
        used: &BTreeMap<String, u64>,
        hold: Option<&preempt::Hold>,
        wake: &mut Wake,
    ) -> Result<Option<Reservation>> {
        let selected = self.select_reservation(connection, state, used, hold, wake)?;
        reservation::store(connection, selected.as_ref())?;
        Ok(selected)
    }

    fn select_reservation(
        &self,
        connection: &Connection,
        state: &LiveSchedulerState,
        used: &BTreeMap<String, u64>,
        hold: Option<&preempt::Hold>,
        wake: &mut Wake,
    ) -> Result<Option<Reservation>> {
        if self.overflow_pools.is_empty() {
            return Ok(None);
        }
        let mut shared = None;
        for run in &state.queued {
            if !crate::store::overflow_candidate(&run.kind, &run.environment)
                || hold.is_some_and(|hold| hold.run_id == run.run_id)
            {
                continue;
            }
            if run.promoted_seq.is_none() {
                let queued = overflow::waited(connection, state.preemption.queued_since(run))?;
                let threshold = self.reserve_after.as_secs_f64();
                if queued < threshold {
                    wake.after(threshold - queued);
                    continue;
                }
            }
            let blockers = local_blockers(
                run,
                &state.active,
                &state.queued,
                &self.local_runtime,
                used,
                &state.placed,
                &state.batch_followers,
                &state.local_images,
                hold,
            );
            // A preemption or an image being prepared here ends by itself within moments.
            if blockers.iter().all(|reason| {
                reason.starts_with("preemption:") || reason.starts_with("local-image-prepare:")
            }) {
                continue;
            }
            let Some((allowed_runtimes, required_capabilities)) =
                crate::store::overflow_constraints(run, &blockers)
            else {
                continue;
            };
            if shared.is_none() {
                let clock = overflow::clock(connection, &self.paths.state_dir)?;
                shared = Some((
                    overflow::PoolState::load_all(
                        connection,
                        &self.overflow_pools,
                        &state.active,
                        &clock,
                    )?,
                    overflow::exclusions(connection)?,
                ));
            }
            let (pool_states, exclusions) = shared.as_ref().unwrap();
            let waited = overflow::waited(connection, &run.created_at)?;
            let mut candidates = Vec::new();
            for pool in &self.overflow_pools {
                if allowed_runtimes
                    .as_ref()
                    .is_some_and(|allowed| !allowed.contains(&pool.name))
                    || exclusions
                        .get(&run.run_id)
                        .is_some_and(|excluded| excluded.contains(&pool.name))
                {
                    continue;
                }
                let pool_state = &pool_states[&pool.name];
                if let Some(seconds) = pool_state.changes_in() {
                    wake.after(seconds);
                }
                let threshold = pool.wait_threshold as f64;
                if waited < threshold {
                    wake.after(threshold - waited);
                    continue;
                }
                candidates.push(reservation::Candidate {
                    pool,
                    state: pool_state,
                    demand: crate::overflow_memory::for_pool(connection, run, pool)?,
                });
            }
            if let reservation::Target::Pin(selected) = reservation::choose(
                run,
                &candidates,
                &required_capabilities,
                state.reservation.as_ref(),
            ) {
                return Ok(Some(selected));
            }
        }
        Ok(None)
    }

    /// Choose the earliest queued row that may leave this machine, with the first
    /// configured pool that can take it now.
    ///
    /// A row qualifies only when its submitter allowed overflow, nothing but this machine's
    /// capacity or an in-flight preemption blocks it and it has waited at least the pool's
    /// threshold. The pool must have room for the claim and, when it has a budget, enough
    /// of today's allowance left for the claim's worst case, beside what is reserved there
    /// for a row ahead.
    fn next_overflow(
        &self,
        connection: &Connection,
        state: &LiveSchedulerState,
        used: &BTreeMap<String, u64>,
        hold: Option<&preempt::Hold>,
        reservation: Option<&Reservation>,
        wake: &mut Wake,
    ) -> Result<Option<(RunRecord, Pool, crate::placement::ExecutionShape)>> {
        if self.overflow_pools.is_empty() {
            return Ok(None);
        }
        let clock = overflow::clock(connection, &self.paths.state_dir)?;
        let exclusions = overflow::exclusions(connection)?;
        let none_excluded = BTreeSet::new();
        for run in &state.queued {
            let blockers = local_blockers(
                run,
                &state.active,
                &state.queued,
                &self.local_runtime,
                used,
                &state.placed,
                &state.batch_followers,
                &state.local_images,
                hold,
            );
            let Some((allowed_runtimes, required_capabilities)) =
                crate::store::overflow_constraints(run, &blockers)
            else {
                continue;
            };
            let waited = overflow::waited(connection, &run.created_at)?;
            let excluded = exclusions.get(&run.run_id).unwrap_or(&none_excluded);
            let mut best: Option<(usize, usize, &Pool, crate::placement::ExecutionShape)> = None;
            for (pool_priority, pool) in self.overflow_pools.iter().enumerate() {
                if let Some(seconds) = crate::overflow_memory::retry_in(connection, pool, &clock)? {
                    wake.after(seconds);
                }
                let resources = crate::overflow_memory::for_pool(connection, run, pool)?;
                let selection = overflow::pool_offer_selection(
                    connection,
                    pool,
                    &resources,
                    allowed_runtimes.as_ref(),
                    &required_capabilities,
                    excluded,
                    waited,
                    &state.active,
                    &state.placed,
                    &clock,
                    reservation.filter(|reservation| reservation.restricts(run, pool)),
                )?;
                if selection.offer == overflow::PoolOffer::Places
                    && let Some((shape_order, shape)) = selection.shape
                {
                    let replace = match &best {
                        None => true,
                        Some((best_pool_prio, best_shape_ord, _, best_shape)) => {
                            crate::placement::compare_shape_rank(
                                shape.cost,
                                pool_priority,
                                shape_order,
                                best_shape.cost,
                                *best_pool_prio,
                                *best_shape_ord,
                            ) == std::cmp::Ordering::Less
                        }
                    };
                    if replace {
                        best = Some((pool_priority, shape_order, pool, shape));
                    }
                }
                if let Some(seconds) = selection.retry_in {
                    wake.after(seconds);
                }
            }
            if let Some((_, _, pool, shape)) = best {
                return Ok(Some((run.clone(), pool.clone(), shape)));
            }
        }
        Ok(None)
    }

    /// Stop a placed run whose command was not reported running within the pool's start
    /// wait, or has run for the pool's whole runtime since it was.  The bounds limit what a
    /// reservation can cost, so they are enforced here rather than left to the executor.
    fn expire_overflow(&self, connection: &Connection, run: &RunRecord, pool: &Pool) -> Result<()> {
        if run.cancel_requested {
            return Ok(());
        }
        let clock = overflow::clock(connection, &self.paths.state_dir)?;
        let Some(reason) = overflow::bound_exceeded(connection, &run.run_id, pool, &clock)? else {
            return Ok(());
        };
        overflow::request_bound_stop(connection, &run.run_id, reason, &now(connection)?)?;
        Ok(())
    }

    /// Stop a job of this machine that has run for its whole maximum runtime.  A job whose
    /// command already ended keeps its own verdict.
    fn expire_local(
        &mut self,
        connection: &Connection,
        run: &RunRecord,
        placed: &BTreeMap<String, String>,
    ) -> Result<()> {
        if run.cancel_requested || placed.contains_key(&run.run_id) {
            return Ok(());
        }
        let clock = overflow::clock(connection, &self.paths.state_dir)?;
        let Some(limit) = runtime_limit::reached(connection, &run.run_id, &clock)? else {
            return Ok(());
        };
        let running = match self.children.get_mut(&run.run_id) {
            Some(child) => child
                .try_wait()
                .map_err(|error| {
                    AppError::new(
                        "broker-worker-observation-failed",
                        format!("cannot observe worker {}: {error}", run.run_id),
                    )
                })?
                .is_none(),
            None => same_worker_process(run.worker_pid, run.worker_start_token.as_deref()),
        };
        if running && runtime_limit::request_stop(connection, &run.run_id)? {
            self.append_run_log(
                &run.run_id,
                &[format!(
                    "AGCoord: {} reached its maximum runtime of {limit} seconds on this machine; \
                     stopping it ({})",
                    run.run_id,
                    runtime_limit::RUNTIME_EXCEEDED,
                )],
            );
        }
        Ok(())
    }

    /// Choose the first queued row, in queue order across repositories, that can start
    /// on this machine now.
    ///
    /// Admission is first fit: a row blocked by a barrier, by its worktree, or by capacity
    /// never holds back a later row that fits, and the blockers themselves keep barriers in
    /// queue order.
    fn next_admissible(
        &self,
        state: &LiveSchedulerState,
        used: &BTreeMap<String, u64>,
        hold: Option<&preempt::Hold>,
    ) -> Option<RunRecord> {
        state
            .queued
            .iter()
            .find(|run| {
                local_blockers(
                    run,
                    &state.active,
                    &state.queued,
                    &self.local_runtime,
                    used,
                    &state.placed,
                    &state.batch_followers,
                    &state.local_images,
                    hold,
                )
                .is_empty()
            })
            .cloned()
    }

    fn observe(&mut self, connection: &Connection, run: &RunRecord) -> Result<()> {
        if let Some((pending, setup)) = self.pending_setups.remove(&run.run_id) {
            if run.cancel_requested {
                // Aborting the setup signals the worker, so this owner has delivered a stop.
                let child = pending.abort();
                self.cancellation_started
                    .entry(run.run_id.clone())
                    .or_insert_with(Instant::now);
                self.children.insert(run.run_id.clone(), child);
            } else if pending.setup_ready() {
                return self.complete_worker_setup(connection, run, pending, setup);
            } else {
                self.pending_setups
                    .insert(run.run_id.clone(), (pending, setup));
                return Ok(());
            }
        }
        let cgroup_managed = run.resource_state.contains_key(resources::CGROUP_BACKEND);
        let resource_managed = !run.resource_state.is_empty();
        if resource_managed {
            let refreshed = load_run(connection, &run.run_id)?;
            self.capture_resource_usage(connection, &refreshed)?;
        }
        if self.children.contains_key(&run.run_id) {
            let withdrawn;
            let run = if self.ended_before_its_preemption(connection, run)? {
                withdrawn = load_run(connection, &run.run_id)?;
                &withdrawn
            } else {
                run
            };
            if run.cancel_requested {
                self.deliver_stop(connection, run)?;
            }
            let child = self.children.get_mut(&run.run_id).unwrap();
            let Some(exit) = child.try_wait().map_err(|error| {
                AppError::new(
                    "broker-worker-observation-failed",
                    format!("cannot observe worker {}: {error}", run.run_id),
                )
            })?
            else {
                return Ok(());
            };
            let exit_status = exit;
            if cgroup_managed {
                let refreshed = load_run(connection, &run.run_id)?;
                self.finish_and_cleanup_resources(connection, &refreshed)?;
            } else if !self.drain_finished_process_group(run)? {
                return Ok(());
            } else if resource_managed {
                let refreshed = load_run(connection, &run.run_id)?;
                self.finish_and_cleanup_resources(connection, &refreshed)?;
            }
            let completed = crate::overflow_memory::finish_collection(connection, run)?;
            let run = load_run(connection, &run.run_id)?;
            let exit_status = completed.unwrap_or(exit_status);
            let observed_exit = if run.kind == "land" {
                run.reported_exit_status.unwrap_or(exit_status)
            } else {
                exit_status
            };
            let placed = overflow::live_placements(connection)?.contains_key(&run.run_id);
            let host_preflight_failed =
                run.kind == "land" && run.failure_reason.as_deref() == Some(HOST_PREFLIGHT_FAILED);
            let executor_not_started = placed
                && !host_preflight_failed
                && completed.is_none()
                && ((overflow::executor_not_started(&run, exit_status)
                    && (!crate::overflow_memory::requires_refusal(connection, &run)?
                        || crate::overflow_memory::refusal_evidence(
                            connection,
                            &run,
                            &self.paths.logs,
                        )?)
                    && (!run.cancel_requested
                        || overflow::stopped_at_bound(run.failure_reason.as_deref())))
                    || overflow::stopped_waiting_for_capacity(connection, &run, &self.paths.logs)?);
            let executor_build_context_failed = placed
                && !host_preflight_failed
                && completed.is_none()
                && overflow::executor_build_context_failed(connection, &run, exit_status)?;
            let executor_failed = placed
                && !host_preflight_failed
                && completed.is_none()
                && overflow::executor_failed(&run, exit_status);
            let local_image_failed = if !placed && completed.is_none() && !host_preflight_failed {
                crate::local_image::load(connection, &run.run_id)?.filter(|record| {
                    if record.stage.as_deref() == Some("enter") {
                        return false;
                    }
                    if run.kind == "land" {
                        run.phase != "publishing"
                            && (record.failed_step.is_some()
                                || (run.phase == "gating" && run.gate_run_id.is_none()))
                    } else {
                        true
                    }
                })
            } else {
                None
            };
            let (status, selected_exit, failure_reason) = if executor_not_started {
                (
                    "not-started",
                    overflow::EXECUTOR_FAILED_EXIT,
                    Some(overflow::EXECUTOR_NOT_STARTED),
                )
            } else if run.cancel_requested {
                Self::requested_stop_outcome(&run)
            } else if executor_build_context_failed {
                (
                    "interrupted",
                    overflow::EXECUTOR_FAILED_EXIT,
                    Some(overflow::BUILD_CONTEXT_FAILED),
                )
            } else if executor_failed {
                (
                    "interrupted",
                    overflow::EXECUTOR_FAILED_EXIT,
                    Some(overflow::EXECUTOR_FAILED),
                )
            } else if let Some(record) = local_image_failed
                .as_ref()
                .filter(|record| record.failed_step.is_some())
            {
                let step = record.failed_step.as_deref().unwrap_or("enter");
                let detail = record
                    .failed_detail
                    .as_deref()
                    .unwrap_or("executor exited before entering the image");
                eprintln!(
                    "AGCoord: incident: run {} did not start, because its image is not usable (step {step}): {detail}",
                    run.run_id
                );
                (
                    "failed",
                    crate::local_image::UNAVAILABLE_EXIT,
                    Some(crate::local_image::FAILURE_REASON),
                )
            } else if observed_exit == 0 && local_image_failed.is_none() {
                ("passed", 0, None)
            } else if Self::has_resource_observation(&run, "memory-oom") {
                ("failed", observed_exit, Some("memory-oom"))
            } else if Self::has_resource_observation(&run, "host-oom") {
                ("interrupted", observed_exit, Some("host-oom"))
            } else if let Some(record) = &local_image_failed {
                let step = record.failed_step.as_deref().unwrap_or("enter");
                let detail = record
                    .failed_detail
                    .as_deref()
                    .unwrap_or("executor exited before entering the image");
                eprintln!(
                    "AGCoord: incident: run {} did not start, because its image is not usable (step {step}): {detail}",
                    run.run_id
                );
                (
                    "failed",
                    crate::local_image::UNAVAILABLE_EXIT,
                    Some(crate::local_image::FAILURE_REASON),
                )
            } else {
                (
                    "failed",
                    observed_exit,
                    publication_failure_reason(&run, observed_exit),
                )
            };
            self.finish_run(connection, &run, status, selected_exit, failure_reason)?;
            self.crash("terminal-commit");
            self.children.remove(&run.run_id);
            self.cancellation_started.remove(&run.run_id);
            self.group_drain_started.remove(&run.run_id);
            self.crash("worker-cleanup");
            return Ok(());
        }

        if same_worker_process(run.worker_pid, run.worker_start_token.as_deref()) {
            if matches!(run.kind.as_str(), "full" | "land")
                && run.checkout
                    != crate::gate_tree::GateTree::path(
                        &self.paths.state_dir,
                        &run.repository_id,
                        &run.branch,
                    )
                && !run.cancel_requested
            {
                // An owner was lost before prepared checkout commit/final release.
                // No command could have run; stop its setup group rather than leave a
                // forgotten launcher waiting on a lock without its setup deadline.
                connection.execute("UPDATE runs SET cancel_requested = 1, cancel_requested_at = ?1, failure_reason = 'worker-setup-lost' WHERE run_id = ?2 AND status = 'running'", params![now(connection)?, run.run_id]).map_err(map_database_error)?;
                let refreshed = load_run(connection, &run.run_id)?;
                Self::signal_cancel(&mut self.cancellation_started, &refreshed)?;
                return Ok(());
            }
            if run.cancel_requested {
                self.deliver_stop(connection, run)?;
            }
            return Ok(());
        }
        if cgroup_managed {
            let refreshed = load_run(connection, &run.run_id)?;
            self.finish_and_cleanup_resources(connection, &refreshed)?;
        } else if !worker_identity_conflicts(run.worker_pid, run.worker_start_token.as_deref())
            && !self.drain_finished_process_group(run)?
        {
            return Ok(());
        } else if resource_managed {
            let refreshed = load_run(connection, &run.run_id)?;
            self.finish_and_cleanup_resources(connection, &refreshed)?;
        }
        let completed = crate::overflow_memory::finish_collection(connection, run)?;
        let run = load_run(connection, &run.run_id)?;
        let placed = overflow::live_placements(connection)?.contains_key(&run.run_id);
        let host_preflight_failed =
            run.kind == "land" && run.failure_reason.as_deref() == Some(HOST_PREFLIGHT_FAILED);
        let local_image_failed = if !placed && completed.is_none() && !host_preflight_failed {
            crate::local_image::load(connection, &run.run_id)?.filter(|record| {
                if record.stage.as_deref() == Some("enter") {
                    return false;
                }
                if run.kind == "land" {
                    run.phase != "publishing"
                        && (record.failed_step.is_some()
                            || (run.phase == "gating" && run.gate_run_id.is_none()))
                } else {
                    true
                }
            })
        } else {
            None
        };
        let (status, exit_status, failure_reason) = if let Some(code) = completed {
            (if code == 0 { "passed" } else { "failed" }, code, None)
        } else if placed
            && !host_preflight_failed
            && ((overflow::executor_not_started(&run, -1)
                && (!crate::overflow_memory::requires_refusal(connection, &run)?
                    || crate::overflow_memory::refusal_evidence(
                        connection,
                        &run,
                        &self.paths.logs,
                    )?)
                && (!run.cancel_requested
                    || overflow::stopped_at_bound(run.failure_reason.as_deref())))
                || overflow::stopped_waiting_for_capacity(connection, &run, &self.paths.logs)?)
        {
            (
                "not-started",
                overflow::EXECUTOR_FAILED_EXIT,
                Some(overflow::EXECUTOR_NOT_STARTED),
            )
        } else if run.cancel_requested {
            Self::requested_stop_outcome(&run)
        } else if placed
            && !host_preflight_failed
            && overflow::executor_build_context_failed(connection, &run, -1)?
        {
            (
                "interrupted",
                overflow::EXECUTOR_FAILED_EXIT,
                Some(overflow::BUILD_CONTEXT_FAILED),
            )
        } else if placed && !host_preflight_failed && overflow::executor_failed(&run, -1) {
            (
                "interrupted",
                overflow::EXECUTOR_FAILED_EXIT,
                Some(overflow::EXECUTOR_FAILED),
            )
        } else if let Some(record) = local_image_failed
            .as_ref()
            .filter(|record| record.failed_step.is_some())
        {
            let step = record.failed_step.as_deref().unwrap_or("enter");
            let detail = record
                .failed_detail
                .as_deref()
                .unwrap_or("executor exited before entering the image");
            eprintln!(
                "AGCoord: incident: run {} did not start, because its image is not usable (step {step}): {detail}",
                run.run_id
            );
            (
                "failed",
                crate::local_image::UNAVAILABLE_EXIT,
                Some(crate::local_image::FAILURE_REASON),
            )
        } else if run.kind == "land" && run.reported_exit_status == Some(0) {
            ("passed", 0, None)
        } else if Self::has_resource_observation(&run, "memory-oom") {
            let exit = if run.kind == "land" {
                run.reported_exit_status.unwrap_or(137)
            } else {
                137
            };
            ("failed", exit, Some("memory-oom"))
        } else if Self::has_resource_observation(&run, "host-oom") {
            let exit = if run.kind == "land" {
                run.reported_exit_status.unwrap_or(137)
            } else {
                137
            };
            ("interrupted", exit, Some("host-oom"))
        } else if let Some(record) = &local_image_failed {
            let step = record.failed_step.as_deref().unwrap_or("enter");
            let detail = record
                .failed_detail
                .as_deref()
                .unwrap_or("executor exited before entering the image");
            eprintln!(
                "AGCoord: incident: run {} did not start, because its image is not usable (step {step}): {detail}",
                run.run_id
            );
            (
                "failed",
                crate::local_image::UNAVAILABLE_EXIT,
                Some(crate::local_image::FAILURE_REASON),
            )
        } else if let ("land", Some(exit_status)) = (run.kind.as_str(), run.reported_exit_status) {
            (
                "failed",
                exit_status,
                publication_failure_reason(&run, exit_status),
            )
        } else {
            ("interrupted", 125, Some("worker-result-lost"))
        };
        self.finish_run(connection, &run, status, exit_status, failure_reason)?;
        self.cancellation_started.remove(&run.run_id);
        self.group_drain_started.remove(&run.run_id);
        Ok(())
    }

    /// Whether a preemption's victim passed on its own before this owner delivered any stop
    /// to it.  Such a check is not run again: the requested stop is withdrawn, and the
    /// caller finishes the row with its verdict.  A failure is not kept, because the
    /// preemption itself may have caused it: the check's child CPU leases are cancelled as
    /// soon as the stop is requested.  That row is requeued like any other victim.
    fn ended_before_its_preemption(
        &mut self,
        connection: &Connection,
        run: &RunRecord,
    ) -> Result<bool> {
        if !run.cancel_requested
            || run.failure_reason.as_deref() != Some(preempt::PREEMPTED)
            || self.cancellation_started.contains_key(&run.run_id)
        {
            return Ok(false);
        }
        let Some(child) = self.children.get_mut(&run.run_id) else {
            return Ok(false);
        };
        let ended = child.try_wait().map_err(|error| {
            AppError::new(
                "broker-worker-observation-failed",
                format!("cannot observe worker {}: {error}", run.run_id),
            )
        })?;
        if ended != Some(0) {
            return Ok(false);
        }
        preempt::withdraw(connection, &run.run_id)?;
        Ok(true)
    }

    /// Deliver a requested stop to a worker that may still be alive, and note when this
    /// owner first did.  An enforced cgroup is killed as a whole; any other worker's
    /// process group is signalled, first to terminate and after the grace period to die.
    fn deliver_stop(&mut self, connection: &Connection, run: &RunRecord) -> Result<()> {
        self.cancellation_started
            .entry(run.run_id.clone())
            .or_insert_with(Instant::now);
        if !run.resource_state.is_empty() {
            let refreshed = load_run(connection, &run.run_id)?;
            let _ = self.cancel_resources(connection, &refreshed)?;
        }
        if !run.resource_state.contains_key(resources::CGROUP_BACKEND) {
            Self::signal_cancel(&mut self.cancellation_started, run)?;
        }
        Ok(())
    }

    fn drain_finished_process_group(&mut self, run: &RunRecord) -> Result<bool> {
        let Some(process_group) = run.worker_pid else {
            return Ok(true);
        };
        if !process_group_exists(process_group) {
            self.group_drain_started.remove(&run.run_id);
            return Ok(true);
        }
        let started = if run.cancel_requested {
            self.cancellation_started
                .entry(run.run_id.clone())
                .or_insert_with(Instant::now)
        } else {
            self.group_drain_started
                .entry(run.run_id.clone())
                .or_insert_with(Instant::now)
        };
        let signal = if started.elapsed() >= CANCEL_GRACE {
            libc::SIGKILL
        } else {
            libc::SIGTERM
        };
        signal_process_group(process_group, signal)?;
        if process_group_exists(process_group) {
            Ok(false)
        } else {
            self.group_drain_started.remove(&run.run_id);
            Ok(true)
        }
    }

    fn signal_cancel(
        cancellation_started: &mut HashMap<String, Instant>,
        run: &RunRecord,
    ) -> Result<()> {
        let Some(pid) = run.worker_pid else {
            return Ok(());
        };
        let started = cancellation_started
            .entry(run.run_id.clone())
            .or_insert_with(Instant::now);
        let signal = if started.elapsed() >= CANCEL_GRACE {
            libc::SIGKILL
        } else {
            libc::SIGTERM
        };
        signal_process_group(pid, signal)
    }

    fn finish_run(
        &self,
        connection: &Connection,
        run: &RunRecord,
        mut status: &str,
        mut exit_status: i64,
        mut failure_reason: Option<&str>,
    ) -> Result<()> {
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(map_database_error)?;
        let current = load_run(connection, &run.run_id)?;
        if current.status != "running"
            || current.worker_pid != run.worker_pid
            || current.worker_start_token != run.worker_start_token
        {
            return Err(AppError::new(
                "broker-worker-identity-mismatch",
                format!("run {} changed while its worker was observed", run.run_id),
            ));
        }
        let stop = preempt::pending_stop(connection, &current)?;
        if status == "not-started" && crate::claims::publication_authority(connection, &current)? {
            // A later batch gate may fail before starting after an earlier member
            // published. Its ordinary overflow return must not restart that batch.
            status = "failed";
            failure_reason = Some(overflow::EXECUTOR_NOT_STARTED);
        }
        let current = if matches!(status, "passed" | "failed") {
            crate::overflow_memory::collect(connection, &current, &self.paths)?;
            load_run(connection, &run.run_id)?
        } else {
            current
        };
        let retry = if stop.is_none() {
            crate::claims::retry(connection, &current, status, failure_reason, &self.paths)?
        } else {
            crate::claims::Retry::None
        };
        if matches!(retry, crate::claims::Retry::Unavailable) {
            status = "failed";
            exit_status = 137;
            failure_reason = Some("memory-retry-unavailable");
            self.log_finish(&run.run_id,&["AGCoord: learned limit hit; no allowed runtime can hold the submitted claim, so the capped retry is unavailable".to_owned()]);
        }
        if matches!(retry, crate::claims::Retry::Queued) {
            if overflow::live_placements(connection)?.contains_key(&current.run_id) {
                let at = overflow::clock(connection, &self.paths.state_dir)?;
                overflow::settle(connection, &current, true, &at)?;
                overflow::archive_settled_attempt(connection, &current.run_id)?;
            }
            crate::overflow_memory::clear_attempt(connection, &current.run_id)?;
            preempt::release(connection, &run.run_id)?;
            if current.kind == "land" {
                reconcile_batch_on_leader_exit(
                    &self.paths,
                    connection,
                    &current,
                    "requeued",
                    137,
                    None,
                )?;
            }
            self.log_finish(&run.run_id, &["AGCoord: learned memory or tmpfs limit hit; requeued once at the submitted claim at its original position".to_owned()]);
            connection
                .execute_batch("COMMIT")
                .map_err(map_database_error)?;
            crate::overflow_memory::remove_file(&self.paths, &current);
            self.stop_at("finish-commit");
            return Ok(());
        }
        // A victim returns to the queue only when the attempt that was stopped left nothing
        // behind.  One whose cgroup or quota could not be reclaimed ends here instead, and
        // keeps the receipt that says so.
        let unreclaimed = stop.is_some() && preempt::reclaim_failed(&current.resource_receipt);
        if let Some(stop) = stop.as_ref().filter(|_| !unreclaimed) {
            // The victim's process group is gone and its resources are reclaimed, exactly
            // as for a cancellation; only the outcome differs.  It waits again at its
            // original sequence, and its caller keeps waiting for the final attempt.
            crate::overflow_memory::clear_attempt(connection, &current.run_id)?;
            preempt::requeue(connection, &current, stop)?;
            // A cancel that stopped waiting before the attempt's group emptied did not leave
            // anything behind, but it is an incident.
            let failed_cancels = preempt::failed_cancels(&current.resource_receipt);
            let incident = (!failed_cancels.is_empty()).then(|| {
                format!(
                    "AGCoord: incident: the cancel of {victim} for the preemption requested \
                     by {preemptor} failed ({failed}); the attempt was reclaimed cleanly \
                     afterwards, so {victim} is requeued",
                    victim = run.run_id,
                    preemptor = stop.preemptor,
                    failed = failed_cancels.join(", "),
                )
            });
            let notice = format!(
                "AGCoord: preempted by {} at {}, attempt {}; requeued at its original \
                 position as attempt {}",
                stop.preemptor,
                stop.requested_at,
                stop.attempt,
                stop.attempt + 1,
            );
            self.log_finish(
                &run.run_id,
                &incident.iter().cloned().chain([notice]).collect::<Vec<_>>(),
            );
            connection
                .execute_batch("COMMIT")
                .map_err(map_database_error)?;
            crate::overflow_memory::remove_file(&self.paths, &current);
            self.stop_at("finish-commit");
            if let Some(incident) = incident {
                eprintln!("{incident}");
            }
            return Ok(());
        }
        if !unreclaimed
            && status == "not-started"
            && (!current.cancel_requested
                || overflow::stopped_at_bound(current.failure_reason.as_deref()))
        {
            let effective_local_runtime =
                if crate::local_image::load(connection, &current.run_id)?.is_some() {
                    overflow::Runtime::local(
                        self.local_runtime.capacities.clone(),
                        self.local_image_capabilities.clone(),
                    )
                } else {
                    self.local_runtime.clone()
                };
            if let Some(outcome) = overflow::handle_unstarted_exit(
                connection,
                &current,
                &self.overflow_pools,
                &effective_local_runtime,
                &self.paths.logs,
                &overflow::clock(connection, &self.paths.state_dir)?,
            )? {
                crate::overflow_memory::clear_attempt(connection, &current.run_id)?;
                match outcome {
                    overflow::UnstartedOutcome::BackedOff {
                        pool,
                        timeouts,
                        until,
                    } => {
                        self.log_finish(
                        &run.run_id,
                        &[format!(
                            "AGCoord: overflow pool {pool} accepted {} but had no machine for it \
                             within its start wait; requeued at its original position with \
                             nothing charged; the pool's capacity backoff runs until {until} \
                             ({timeouts} start-wait timeouts in a row)",
                            run.run_id,
                        )],
                    );
                        preempt::release(connection, &run.run_id)?;
                        if current.kind == "land" {
                            reconcile_batch_on_leader_exit(
                                &self.paths,
                                connection,
                                &current,
                                "requeued",
                                overflow::EXECUTOR_FAILED_EXIT,
                                None,
                            )?;
                        }
                        connection
                            .execute_batch("COMMIT")
                            .map_err(map_database_error)?;
                        crate::overflow_memory::remove_file(&self.paths, &current);
                        self.stop_at("finish-commit");
                        return Ok(());
                    }
                    overflow::UnstartedOutcome::Requeued { pool, returns } => {
                        self.log_finish(
                            &run.run_id,
                            &[format!(
                                "AGCoord: overflow pool {pool} did not start {}; requeued at its \
                             original position (return {returns}/{})",
                                run.run_id,
                                overflow::MAX_UNSTARTED_RETURNS,
                            )],
                        );
                        preempt::release(connection, &run.run_id)?;
                        if current.kind == "land" {
                            reconcile_batch_on_leader_exit(
                                &self.paths,
                                connection,
                                &current,
                                "requeued",
                                overflow::EXECUTOR_FAILED_EXIT,
                                None,
                            )?;
                        }
                        connection
                            .execute_batch("COMMIT")
                            .map_err(map_database_error)?;
                        crate::overflow_memory::remove_file(&self.paths, &current);
                        self.stop_at("finish-commit");
                        return Ok(());
                    }
                    ended @ (overflow::UnstartedOutcome::Exhausted { .. }
                    | overflow::UnstartedOutcome::NoRuntimeLeft { .. }) => {
                        let line = match ended {
                            overflow::UnstartedOutcome::NoRuntimeLeft { pool, excluded } => {
                                format!(
                                    "AGCoord: overflow pool {pool} did not start {}; no runtime left \
                             for it: it is excluded from overflow pools {} after failing \
                             there before start, and this machine may not or cannot hold \
                             it; ending interrupted ({})",
                                    run.run_id,
                                    excluded.join(", "),
                                    overflow::EXECUTOR_NOT_STARTED,
                                )
                            }
                            overflow::UnstartedOutcome::Exhausted { pool, returns } => format!(
                                "AGCoord: overflow pool {pool} did not start {} after {returns} \
                             requeues; ending interrupted ({})",
                                run.run_id,
                                overflow::EXECUTOR_NOT_STARTED,
                            ),
                            _ => unreachable!(),
                        };
                        self.log_finish(&run.run_id, &[line]);
                        connection
                            .execute(
                                "UPDATE runs SET status = 'interrupted', phase = 'complete',
                             finished_at = ?1, exit_status = ?2, failure_reason = ?3,
                             environment_json = '{}'
                             WHERE run_id = ?4",
                                params![
                                    now(connection)?,
                                    overflow::EXECUTOR_FAILED_EXIT,
                                    overflow::EXECUTOR_NOT_STARTED,
                                    run.run_id,
                                ],
                            )
                            .map_err(map_database_error)?;
                        preempt::release(connection, &run.run_id)?;
                        reconcile_batch_on_leader_exit(
                            &self.paths,
                            connection,
                            &current,
                            "interrupted",
                            overflow::EXECUTOR_FAILED_EXIT,
                            Some(overflow::EXECUTOR_NOT_STARTED),
                        )?;
                        connection
                            .execute_batch("COMMIT")
                            .map_err(map_database_error)?;
                        crate::overflow_memory::remove_file(&self.paths, &current);
                        self.stop_at("finish-commit");
                        return Ok(());
                    }
                }
            }
        }
        let (status, exit_status, failure_reason) = if unreclaimed {
            ("interrupted", 125, Some(preempt::RECLAIM_FAILED))
        } else if current.cancel_requested {
            Self::requested_stop_outcome(&current)
        } else {
            (status, exit_status, failure_reason)
        };
        if let Some(stop) = stop.filter(|_| unreclaimed) {
            self.log_finish(
                &run.run_id,
                &[format!(
                    "AGCoord: preempted by {} at {}, attempt {}; not requeued, because the \
                     resources of that attempt were not reclaimed cleanly ({})",
                    stop.preemptor,
                    stop.requested_at,
                    stop.attempt,
                    preempt::RECLAIM_FAILED,
                )],
            );
        }
        // A batch leader whose own request was published before a later gate reached the
        // limit has landed; only the members of that gate and the ones after it failed.
        let (row_status, row_exit, row_reason) = if failure_reason
            == Some(runtime_limit::RUNTIME_EXCEEDED)
            && runtime_limit::already_published(connection, &run.run_id)?
        {
            ("passed", 0, None)
        } else {
            (status, exit_status, failure_reason)
        };
        let started_remotely = status == "passed"
            || (status == "failed"
                && !matches!(
                    failure_reason,
                    Some(
                        "worker-start-failed"
                            | "resource-enforcement-failed"
                            | HOST_PREFLIGHT_FAILED
                    )
                )
                && !failure_reason.is_some_and(|reason| {
                    reason.starts_with("gate-tree-") || reason.starts_with("worker-")
                }));
        connection
            .execute(
                "UPDATE runs SET status = ?1, phase = 'complete', finished_at = ?2,
                 exit_status = ?3, failure_reason = ?4, environment_json = '{}'
                 WHERE run_id = ?5",
                params![
                    row_status,
                    now(connection)?,
                    row_exit,
                    row_reason,
                    run.run_id
                ],
            )
            .map_err(map_database_error)?;
        crate::claims::record(connection, &current, status, failure_reason, false)?;
        crate::claims::release(connection, &run.run_id)?;
        crate::overflow_memory::forget(connection, &current)?;
        preempt::release(connection, &run.run_id)?;
        let settled_at = overflow::clock(connection, &self.paths.state_dir)?;
        overflow::settle(connection, &current, started_remotely, &settled_at)?;
        reconcile_batch_on_leader_exit(
            &self.paths,
            connection,
            &current,
            row_status,
            exit_status,
            failure_reason,
        )?;
        connection
            .execute_batch("COMMIT")
            .map_err(map_database_error)?;
        crate::overflow_memory::remove_file(&self.paths, &current);
        self.stop_at("finish-commit");
        Ok(())
    }

    fn run_bindings(run: &RunRecord) -> Result<BTreeMap<String, resources::Binding>> {
        let bindings = resources::parse_bindings(Some(&run.resource_contract)).map_err(|_| {
            AppError::new(
                "broker-row-invalid",
                format!("run {} has an invalid stored resource contract", run.run_id),
            )
        })?;
        if bindings.keys().collect::<BTreeSet<_>>() != run.resources.keys().collect::<BTreeSet<_>>()
        {
            return Err(AppError::new(
                "broker-row-invalid",
                format!(
                    "run {} resource contract does not match its request",
                    run.run_id
                ),
            ));
        }
        Ok(bindings)
    }

    pub(crate) fn cgroup_request(
        run: &RunRecord,
        names: &[String],
    ) -> Result<cgroup::CgroupRequest> {
        let bindings = Self::run_bindings(run)?;
        let selected_resources = names
            .iter()
            .map(|name| {
                run.resources
                    .get(name)
                    .copied()
                    .map(|units| (name.clone(), units))
                    .ok_or_else(|| {
                        AppError::new(
                            "broker-row-invalid",
                            format!("run {} has inconsistent resource state", run.run_id),
                        )
                    })
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let request = cgroup::CgroupRequest::new(&run.run_id, &selected_resources, &bindings);
        if request.names() != names {
            return Err(AppError::new(
                "broker-row-invalid",
                format!("run {} has inconsistent cgroup state", run.run_id),
            ));
        }
        Ok(request)
    }

    fn project_quota_request(
        run: &RunRecord,
        names: &[String],
    ) -> Result<project_quota::QuotaRequest> {
        let bindings = Self::run_bindings(run)?;
        let selected_resources = names
            .iter()
            .map(|name| {
                run.resources
                    .get(name)
                    .copied()
                    .map(|units| (name.clone(), units))
                    .ok_or_else(|| {
                        AppError::new(
                            "broker-row-invalid",
                            format!("run {} has inconsistent resource state", run.run_id),
                        )
                    })
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let request = project_quota::QuotaRequest::new(&run.run_id, &selected_resources, &bindings);
        if request.names() != names {
            return Err(AppError::new(
                "broker-row-invalid",
                format!("run {} has inconsistent project quota state", run.run_id),
            ));
        }
        Ok(request)
    }

    fn quota_result<T>(
        result: std::result::Result<T, project_quota::QuotaError>,
    ) -> std::result::Result<T, cgroup::CgroupError> {
        result.map_err(|error| cgroup::CgroupError { code: error.code })
    }

    fn prepare_worker_setup(
        &mut self,
        connection: &Connection,
        run: &RunRecord,
    ) -> Result<(WorkerSetup, bool)> {
        let mut setup = WorkerSetup {
            apparmor_admitted: self.managed_host,
            ..WorkerSetup::default()
        };
        if let Some(record) = run.resource_state.get(resources::CGROUP_BACKEND) {
            let request = Self::cgroup_request(run, &record.resources)?;
            let backend = self.cgroup_backend.as_ref().ok_or_else(|| {
                AppError::new("broker-config-invalid", "cgroup-v2 backend is unavailable")
            })?;
            setup.isolate_cgroup = !backend.fixture();
            match backend.tmpfs_setup(&request, &record.handle) {
                Ok(tmpfs) => setup.tmpfs = tmpfs,
                Err(error) => {
                    let bindings = Self::run_bindings(run)?;
                    let affected: Vec<_> = record
                        .resources
                        .iter()
                        .filter(|name| matches!(bindings[*name].kind.as_str(), "tmpfs" | "inodes"))
                        .cloned()
                        .collect();
                    if affected.is_empty() {
                        return Err(AppError::new(
                            "broker-row-invalid",
                            format!("run {} failed unrelated worker setup", run.run_id),
                        ));
                    }
                    let mut receipt = run.resource_receipt.clone();
                    let required_failure = affected.iter().any(|name| bindings[name].required());
                    for name in affected {
                        Self::append_resource_event(
                            connection,
                            &mut receipt,
                            resources::CGROUP_BACKEND,
                            &name,
                            "attach",
                            if bindings[&name].required() {
                                "failed"
                            } else {
                                "unapplied"
                            },
                            &error.code,
                        )?;
                    }
                    Self::save_resource_records(connection, run, &receipt, &run.resource_state)?;
                    if required_failure {
                        return Ok((setup, false));
                    }
                }
            }
        }

        if let Some(record) = run.resource_state.get(project_quota::PROJECT_QUOTA_BACKEND) {
            let request = Self::project_quota_request(run, &record.resources)?;
            let result = self
                .project_quota_backend
                .as_ref()
                .ok_or_else(|| project_quota::QuotaError {
                    code: "backend-unavailable".to_owned(),
                })
                .and_then(|backend| backend.scratch_path(&request, &record.handle));
            match result {
                Ok(path) => setup.project_quota = Some(path),
                Err(error) => {
                    let bindings = Self::run_bindings(run)?;
                    let required_failure = record
                        .resources
                        .iter()
                        .any(|name| bindings[name].required());
                    let mut receipt = run.resource_receipt.clone();
                    for name in &record.resources {
                        Self::append_resource_event(
                            connection,
                            &mut receipt,
                            project_quota::PROJECT_QUOTA_BACKEND,
                            name,
                            "attach",
                            if bindings[name].required() {
                                "failed"
                            } else {
                                "unapplied"
                            },
                            &error.code,
                        )?;
                    }
                    let mut selected = BTreeMap::from([(
                        project_quota::PROJECT_QUOTA_BACKEND.to_owned(),
                        record.clone(),
                    )]);
                    self.cleanup_resource_records(connection, run, &mut receipt, &mut selected)?;
                    let cleanup_failed = Self::resource_event_exists(
                        &receipt,
                        project_quota::PROJECT_QUOTA_BACKEND,
                        None,
                        Some("cleanup"),
                        "cleanup-failed",
                    ) || receipt
                        .get("events")
                        .and_then(Value::as_array)
                        .is_some_and(|events| {
                            events.iter().any(|event| {
                                event["backend"] == project_quota::PROJECT_QUOTA_BACKEND
                                    && event["stage"] == "cleanup"
                                    && event["status"] == "failed"
                            })
                        });
                    let mut state = run.resource_state.clone();
                    state.remove(project_quota::PROJECT_QUOTA_BACKEND);
                    Self::save_resource_records(connection, run, &receipt, &state)?;
                    if required_failure || cleanup_failed {
                        return Ok((setup, false));
                    }
                }
            }
        }
        Ok((setup, true))
    }

    fn record_worker_setup(
        connection: &Connection,
        run: &RunRecord,
        setup: &WorkerSetup,
    ) -> Result<()> {
        if setup.tmpfs.is_none() && setup.project_quota.is_none() {
            return Ok(());
        }
        let bindings = Self::run_bindings(run)?;
        let mut receipt = run.resource_receipt.clone();
        if let Some(tmpfs) = &setup.tmpfs {
            let record = run
                .resource_state
                .get(resources::CGROUP_BACKEND)
                .ok_or_else(|| {
                    AppError::new(
                        "broker-row-invalid",
                        format!("run {} lost its cgroup resource state", run.run_id),
                    )
                })?;
            let applied_names: Vec<_> = record
                .resources
                .iter()
                .filter(|name| matches!(bindings[*name].kind.as_str(), "tmpfs" | "inodes"))
                .cloned()
                .collect();
            let applied = receipt
                .get_mut("applied")
                .and_then(Value::as_object_mut)
                .ok_or_else(|| {
                    AppError::new(
                        "broker-row-invalid",
                        format!("run {} has an invalid resource receipt", run.run_id),
                    )
                })?;
            for name in &applied_names {
                let units = match bindings[name].kind.as_str() {
                    "tmpfs" => tmpfs.size,
                    "inodes" => tmpfs.inodes,
                    _ => unreachable!(),
                };
                if units == 0 || units > run.resources[name] {
                    return Err(AppError::new(
                        "broker-row-invalid",
                        format!("run {} received an invalid tmpfs setup", run.run_id),
                    ));
                }
                applied.insert(name.clone(), json!(units));
            }
            for name in applied_names {
                Self::append_resource_event(
                    connection,
                    &mut receipt,
                    resources::CGROUP_BACKEND,
                    &name,
                    "attach",
                    "applied",
                    "tmpfs-mounted",
                )?;
            }
        }
        if setup.project_quota.is_some() {
            let record = run
                .resource_state
                .get(project_quota::PROJECT_QUOTA_BACKEND)
                .ok_or_else(|| {
                    AppError::new(
                        "broker-row-invalid",
                        format!("run {} lost its project quota state", run.run_id),
                    )
                })?;
            {
                let applied = receipt
                    .get_mut("applied")
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| {
                        AppError::new(
                            "broker-row-invalid",
                            format!("run {} has an invalid resource receipt", run.run_id),
                        )
                    })?;
                for name in &record.resources {
                    applied.insert(name.clone(), json!(run.resources[name]));
                }
            }
            for name in &record.resources {
                Self::append_resource_event(
                    connection,
                    &mut receipt,
                    project_quota::PROJECT_QUOTA_BACKEND,
                    name,
                    "attach",
                    "applied",
                    "quota-ready",
                )?;
            }
        }
        if setup.tmpfs.is_some() && setup.project_quota.is_some() {
            return Err(AppError::new(
                "broker-row-invalid",
                format!("run {} combined two scratch providers", run.run_id),
            ));
        }
        Self::save_resource_records(connection, run, &receipt, &run.resource_state)
    }

    fn record_worker_setup_failure(
        connection: &Connection,
        run: &RunRecord,
        code: &str,
    ) -> Result<bool> {
        if !resources::code_valid(code) {
            return Err(AppError::new(
                "broker-row-invalid",
                format!("run {} returned an invalid setup refusal", run.run_id),
            ));
        }
        let bindings = Self::run_bindings(run)?;
        let namespace_failure = code.starts_with("namespace-")
            || matches!(
                code,
                "controller-files-exposed" | "tmpfs-namespace-required"
            );
        let mut receipt = run.resource_receipt.clone();
        let mut required_failure = false;
        let mut recorded = false;
        if let Some(record) = run.resource_state.get(resources::CGROUP_BACKEND) {
            let affected: Vec<_> = record
                .resources
                .iter()
                .filter(|name| {
                    namespace_failure || matches!(bindings[*name].kind.as_str(), "tmpfs" | "inodes")
                })
                .cloned()
                .collect();
            required_failure |=
                namespace_failure || affected.iter().any(|name| bindings[name].required());
            if namespace_failure {
                let applied = receipt
                    .get_mut("applied")
                    .and_then(Value::as_object_mut)
                    .ok_or_else(|| {
                        AppError::new(
                            "broker-row-invalid",
                            format!("run {} has an invalid resource receipt", run.run_id),
                        )
                    })?;
                for name in &affected {
                    applied.remove(name);
                }
            }
            for name in affected {
                Self::append_resource_event(
                    connection,
                    &mut receipt,
                    resources::CGROUP_BACKEND,
                    &name,
                    "attach",
                    if bindings[&name].required() {
                        "failed"
                    } else {
                        "unapplied"
                    },
                    code,
                )?;
                recorded = true;
            }
        }
        if let Some(record) = run.resource_state.get(project_quota::PROJECT_QUOTA_BACKEND) {
            let applied = receipt
                .get_mut("applied")
                .and_then(Value::as_object_mut)
                .ok_or_else(|| {
                    AppError::new(
                        "broker-row-invalid",
                        format!("run {} has an invalid resource receipt", run.run_id),
                    )
                })?;
            for name in &record.resources {
                applied.remove(name);
            }
            for name in &record.resources {
                Self::append_resource_event(
                    connection,
                    &mut receipt,
                    project_quota::PROJECT_QUOTA_BACKEND,
                    name,
                    "attach",
                    if bindings[name].required() {
                        "failed"
                    } else {
                        "unapplied"
                    },
                    code,
                )?;
                recorded = true;
            }
            // Quota administration power must never be lent to user code, even when
            // the capacity bindings themselves are best effort.
            required_failure = true;
        }
        if !recorded {
            return Err(AppError::new(
                "broker-row-invalid",
                format!("run {} returned an unrelated setup refusal", run.run_id),
            ));
        }
        Self::save_resource_records(connection, run, &receipt, &run.resource_state)?;
        Ok(required_failure)
    }

    fn append_resource_event(
        connection: &Connection,
        receipt: &mut Value,
        backend: &str,
        resource: &str,
        stage: &str,
        status: &str,
        code: &str,
    ) -> Result<()> {
        let events = receipt
            .get_mut("events")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| {
                AppError::new("broker-row-invalid", "resource receipt events are invalid")
            })?;
        events.push(json!({
            "at": now(connection)?,
            "backend": backend,
            "resource": resource,
            "stage": stage,
            "status": status,
            "code": code,
        }));
        Ok(())
    }

    fn resource_event_exists(
        receipt: &Value,
        backend: &str,
        resource: Option<&str>,
        stage: Option<&str>,
        code: &str,
    ) -> bool {
        receipt
            .get("events")
            .and_then(Value::as_array)
            .is_some_and(|events| {
                events.iter().any(|event| {
                    event.get("backend").and_then(Value::as_str) == Some(backend)
                        && resource.is_none_or(|name| {
                            event.get("resource").and_then(Value::as_str) == Some(name)
                        })
                        && stage.is_none_or(|name| {
                            event.get("stage").and_then(Value::as_str) == Some(name)
                        })
                        && event.get("code").and_then(Value::as_str) == Some(code)
                })
            })
    }

    fn has_resource_observation(run: &RunRecord, code: &str) -> bool {
        run.resource_receipt
            .get("events")
            .and_then(Value::as_array)
            .is_some_and(|events| {
                events
                    .iter()
                    .any(|event| event.get("code").and_then(Value::as_str) == Some(code))
            })
    }

    fn merge_measurement(
        connection: &Connection,
        run: &RunRecord,
        receipt: &mut Value,
        backend: &str,
        stage: &str,
        measurement: cgroup::Measurement,
    ) -> Result<bool> {
        if measurement
            .peak
            .keys()
            .any(|name| !run.resources.contains_key(name))
            || measurement.observations.iter().any(|observation| {
                !run.resources.contains_key(&observation.resource)
                    || !resources::code_valid(&observation.code)
            })
        {
            return Err(AppError::new(
                "broker-row-invalid",
                format!("run {} received invalid resource measurements", run.run_id),
            ));
        }
        let applied_names = receipt
            .get("applied")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                AppError::new(
                    "broker-row-invalid",
                    format!("run {} has an invalid resource receipt", run.run_id),
                )
            })?
            .keys()
            .cloned()
            .collect::<BTreeSet<_>>();
        let measurement = cgroup::Measurement {
            peak: measurement
                .peak
                .into_iter()
                .filter(|(name, _units)| applied_names.contains(name))
                .collect(),
            observations: measurement
                .observations
                .into_iter()
                .filter(|observation| applied_names.contains(&observation.resource))
                .collect(),
        };
        let mut changed = false;
        {
            let peak = receipt
                .get_mut("peak")
                .and_then(Value::as_object_mut)
                .ok_or_else(|| {
                    AppError::new(
                        "broker-row-invalid",
                        format!("run {} has an invalid resource receipt", run.run_id),
                    )
                })?;
            for (name, units) in measurement.peak {
                let previous = peak.get(&name).and_then(Value::as_u64);
                if previous.is_none_or(|previous| units > previous) {
                    peak.insert(name, json!(units));
                    changed = true;
                }
            }
        }
        for observation in measurement.observations {
            if Self::resource_event_exists(
                receipt,
                backend,
                Some(&observation.resource),
                None,
                &observation.code,
            ) {
                continue;
            }
            Self::append_resource_event(
                connection,
                receipt,
                backend,
                &observation.resource,
                stage,
                "recorded",
                &observation.code,
            )?;
            changed = true;
        }
        Ok(changed)
    }

    fn save_resource_records(
        connection: &Connection,
        run: &RunRecord,
        receipt: &Value,
        state: &BTreeMap<String, resources::BackendState>,
    ) -> Result<()> {
        if !resources::receipt_valid(receipt, &run.resources) {
            return Err(AppError::new(
                "broker-row-invalid",
                format!("run {} produced an invalid resource receipt", run.run_id),
            ));
        }
        connection
            .execute(
                "UPDATE runs SET resource_receipt_json = ?1, resource_state_json = ?2
                 WHERE run_id = ?3",
                params![
                    serde_json::to_string(receipt).unwrap(),
                    serde_json::to_string(&resources::backend_state_value(state)).unwrap(),
                    run.run_id,
                ],
            )
            .map_err(map_database_error)?;
        Ok(())
    }

    fn cleanup_resource_records(
        &mut self,
        connection: &Connection,
        run: &RunRecord,
        receipt: &mut Value,
        state: &mut BTreeMap<String, resources::BackendState>,
    ) -> Result<()> {
        let backends: Vec<_> = state.keys().cloned().collect();
        for backend_name in backends {
            let record = state.get(&backend_name).unwrap().clone();
            let result = if backend_name == resources::CGROUP_BACKEND {
                let request = Self::cgroup_request(run, &record.resources)?;
                self.cgroup_backend
                    .as_mut()
                    .ok_or_else(|| cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                    .and_then(|backend| backend.cleanup(&request, &record.handle))
            } else if backend_name == project_quota::PROJECT_QUOTA_BACKEND {
                let request = Self::project_quota_request(run, &record.resources)?;
                self.project_quota_backend
                    .as_mut()
                    .ok_or_else(|| cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                    .and_then(|backend| {
                        Self::quota_result(backend.cleanup(&request, &record.handle))
                    })
            } else {
                Err(cgroup::CgroupError {
                    code: "backend-unavailable".to_owned(),
                })
            };
            let (status, code) = match result {
                Ok(()) => ("recorded", "cleaned"),
                Err(ref error) => ("failed", error.code.as_str()),
            };
            for name in &record.resources {
                Self::append_resource_event(
                    connection,
                    receipt,
                    &backend_name,
                    name,
                    "cleanup",
                    status,
                    code,
                )?;
            }
            state.remove(&backend_name);
        }
        Ok(())
    }

    /// Prepare the local enforcement of a row's claims before its worker exists.
    ///
    /// A row placed in an overflow pool does not consume those claims on this machine, so
    /// nothing is enforced here.  Each enforced binding is recorded as delegated to the
    /// pool, whose executor must run the command in an environment sized to the claim.
    fn prepare_resources(
        &mut self,
        connection: &Connection,
        run: &RunRecord,
        placed: bool,
    ) -> Result<bool> {
        let mut receipt = run.resource_receipt.clone();
        let mut state = run.resource_state.clone();
        if !state.is_empty() {
            return Err(AppError::new(
                "broker-row-invalid",
                format!("run {} already has prepared resource state", run.run_id),
            ));
        }
        let bindings = Self::run_bindings(run)?;
        let capabilities = self.resource_capabilities.as_object().ok_or_else(|| {
            AppError::new("broker-config-invalid", "resource capabilities invalid")
        })?;
        let mut eligible: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut required_failure = false;
        for name in run.resources.keys() {
            let binding = bindings.get(name).unwrap();
            if !binding.enforced() {
                continue;
            }
            let backend = binding.backend.as_deref().unwrap();
            if placed {
                Self::append_resource_event(
                    connection,
                    &mut receipt,
                    backend,
                    name,
                    "prepare",
                    "recorded",
                    overflow::DELEGATED_CODE,
                )?;
                continue;
            }
            let Some(issue) = resources::capability_issue(binding, capabilities.get(backend))
            else {
                eligible
                    .entry(backend.to_owned())
                    .or_default()
                    .push(name.clone());
                continue;
            };
            let status = if binding.required() {
                required_failure = true;
                "failed"
            } else {
                "unapplied"
            };
            Self::append_resource_event(
                connection,
                &mut receipt,
                backend,
                name,
                "probe",
                status,
                &issue,
            )?;
        }

        if !required_failure {
            for (backend_name, names) in eligible {
                let result = if backend_name == resources::CGROUP_BACKEND {
                    let request = Self::cgroup_request(run, &names)?;
                    self.cgroup_backend
                        .as_mut()
                        .ok_or_else(|| cgroup::CgroupError {
                            code: "backend-unavailable".to_owned(),
                        })
                        .and_then(|backend| backend.prepare(&request))
                } else if backend_name == project_quota::PROJECT_QUOTA_BACKEND {
                    let request = Self::project_quota_request(run, &names)?;
                    self.project_quota_backend
                        .as_mut()
                        .ok_or_else(|| cgroup::CgroupError {
                            code: "backend-unavailable".to_owned(),
                        })
                        .and_then(|backend| Self::quota_result(backend.prepare(&request)))
                } else {
                    Err(cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                };
                match result {
                    Ok(handle) => {
                        state.insert(
                            backend_name.clone(),
                            resources::BackendState {
                                handle,
                                resources: names.clone(),
                                finished: false,
                                cancelled: false,
                            },
                        );
                        for name in &names {
                            Self::append_resource_event(
                                connection,
                                &mut receipt,
                                &backend_name,
                                name,
                                "prepare",
                                "recorded",
                                "prepared",
                            )?;
                        }
                    }
                    Err(error) => {
                        let code = if resources::code_valid(&error.code) {
                            error.code
                        } else {
                            "prepare-failed".to_owned()
                        };
                        for name in &names {
                            let binding = bindings.get(name).unwrap();
                            let status = if binding.required() {
                                required_failure = true;
                                "failed"
                            } else {
                                "unapplied"
                            };
                            Self::append_resource_event(
                                connection,
                                &mut receipt,
                                &backend_name,
                                name,
                                "prepare",
                                status,
                                &code,
                            )?;
                        }
                    }
                }
            }
        }
        if required_failure {
            self.cleanup_resource_records(connection, run, &mut receipt, &mut state)?;
            Self::save_resource_records(connection, run, &receipt, &state)?;
            return Ok(false);
        }
        Self::save_resource_records(connection, run, &receipt, &state)?;
        Ok(true)
    }

    fn cancel_resources(&mut self, connection: &Connection, run: &RunRecord) -> Result<bool> {
        let mut receipt = run.resource_receipt.clone();
        let mut state = run.resource_state.clone();
        let mut changed = false;
        for backend_name in state.keys().cloned().collect::<Vec<_>>() {
            let record = state.get(&backend_name).unwrap().clone();
            if record.cancelled {
                continue;
            }
            let result = if backend_name == resources::CGROUP_BACKEND {
                let request = Self::cgroup_request(run, &record.resources)?;
                self.cgroup_backend
                    .as_mut()
                    .ok_or_else(|| cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                    .and_then(|backend| backend.cancel(&request, &record.handle))
            } else if backend_name == project_quota::PROJECT_QUOTA_BACKEND {
                let request = Self::project_quota_request(run, &record.resources)?;
                self.project_quota_backend
                    .as_ref()
                    .ok_or_else(|| cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                    .and_then(|backend| {
                        Self::quota_result(backend.cancel(&request, &record.handle))
                    })
            } else {
                Err(cgroup::CgroupError {
                    code: "backend-unavailable".to_owned(),
                })
            };
            let (status, code) = match result {
                Ok(()) => ("recorded", "cancelled"),
                Err(ref error) => ("failed", error.code.as_str()),
            };
            for name in &record.resources {
                Self::append_resource_event(
                    connection,
                    &mut receipt,
                    &backend_name,
                    name,
                    "cancel",
                    status,
                    code,
                )?;
            }
            state.get_mut(&backend_name).unwrap().cancelled = true;
            changed = true;
        }
        if changed {
            Self::save_resource_records(connection, run, &receipt, &state)?;
        }
        Ok(!state.is_empty())
    }

    fn capture_resource_usage(&mut self, connection: &Connection, run: &RunRecord) -> Result<()> {
        let mut receipt = run.resource_receipt.clone();
        let state = run.resource_state.clone();
        let mut changed = false;
        for (backend_name, record) in &state {
            if record.finished {
                continue;
            }
            let result = if backend_name == resources::CGROUP_BACKEND {
                let request = Self::cgroup_request(run, &record.resources)?;
                self.cgroup_backend
                    .as_mut()
                    .ok_or_else(|| cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                    .and_then(|backend| backend.usage(&request, &record.handle))
            } else if backend_name == project_quota::PROJECT_QUOTA_BACKEND {
                let request = Self::project_quota_request(run, &record.resources)?;
                self.project_quota_backend
                    .as_ref()
                    .ok_or_else(|| cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                    .and_then(|backend| Self::quota_result(backend.usage(&request, &record.handle)))
            } else {
                Err(cgroup::CgroupError {
                    code: "backend-unavailable".to_owned(),
                })
            };
            match result {
                Ok(measurement) => {
                    changed |= Self::merge_measurement(
                        connection,
                        run,
                        &mut receipt,
                        backend_name,
                        "usage",
                        measurement,
                    )?;
                }
                Err(error) => {
                    let code = if resources::code_valid(&error.code) {
                        error.code
                    } else {
                        "usage-failed".to_owned()
                    };
                    if Self::resource_event_exists(
                        &receipt,
                        backend_name,
                        None,
                        Some("usage"),
                        &code,
                    ) {
                        continue;
                    }
                    for name in &record.resources {
                        Self::append_resource_event(
                            connection,
                            &mut receipt,
                            backend_name,
                            name,
                            "usage",
                            "failed",
                            &code,
                        )?;
                    }
                    changed = true;
                }
            }
        }
        if changed {
            Self::save_resource_records(connection, run, &receipt, &state)?;
        }
        crate::claims::sampled(connection, &run.run_id)
    }

    fn attach_resources(
        &mut self,
        connection: &Connection,
        run: &RunRecord,
        worker_pid: u32,
    ) -> Result<bool> {
        let mut receipt = run.resource_receipt.clone();
        let mut state = run.resource_state.clone();
        let bindings = Self::run_bindings(run)?;
        let mut required_failure = false;
        let mut failed = BTreeSet::new();
        for backend_name in state.keys().cloned().collect::<Vec<_>>() {
            let record = state.get(&backend_name).unwrap().clone();
            let result = if backend_name == resources::CGROUP_BACKEND {
                let request = Self::cgroup_request(run, &record.resources)?;
                self.cgroup_backend
                    .as_mut()
                    .ok_or_else(|| cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                    .and_then(|backend| backend.attach(&request, &record.handle, worker_pid))
            } else if backend_name == project_quota::PROJECT_QUOTA_BACKEND {
                let request = Self::project_quota_request(run, &record.resources)?;
                self.project_quota_backend
                    .as_ref()
                    .ok_or_else(|| cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                    .and_then(|backend| {
                        Self::quota_result(backend.attach(&request, &record.handle, worker_pid))
                    })
            } else {
                Err(cgroup::CgroupError {
                    code: "backend-unavailable".to_owned(),
                })
            };
            match result {
                Ok(()) => {
                    let applied_names: Vec<_> = record
                        .resources
                        .iter()
                        .filter(|name| {
                            backend_name != project_quota::PROJECT_QUOTA_BACKEND
                                && !matches!(bindings[*name].kind.as_str(), "inodes" | "tmpfs")
                        })
                        .cloned()
                        .collect();
                    {
                        let applied = receipt
                            .get_mut("applied")
                            .and_then(Value::as_object_mut)
                            .ok_or_else(|| {
                                AppError::new(
                                    "broker-row-invalid",
                                    format!("run {} has an invalid resource receipt", run.run_id),
                                )
                            })?;
                        for name in &applied_names {
                            applied.insert(name.clone(), json!(run.resources[name]));
                        }
                    }
                    for name in &applied_names {
                        Self::append_resource_event(
                            connection,
                            &mut receipt,
                            &backend_name,
                            name,
                            "attach",
                            "applied",
                            "applied",
                        )?;
                    }
                }
                Err(error) => {
                    let code = if resources::code_valid(&error.code) {
                        error.code
                    } else {
                        "attach-failed".to_owned()
                    };
                    for name in &record.resources {
                        let binding = bindings.get(name).unwrap();
                        let status = if binding.required() {
                            required_failure = true;
                            "failed"
                        } else {
                            "unapplied"
                        };
                        Self::append_resource_event(
                            connection,
                            &mut receipt,
                            &backend_name,
                            name,
                            "attach",
                            status,
                            &code,
                        )?;
                    }
                    failed.insert(backend_name);
                }
            }
        }
        if !failed.is_empty() {
            // Attachment can fail after the kernel accepted the PID. Kill through the
            // owned leaf before discarding any private handle.
            let temporary = RunRecord {
                resource_receipt: receipt.clone(),
                resource_state: state.clone(),
                ..run.clone()
            };
            let _ = self.cancel_resources(connection, &temporary)?;
            let refreshed = load_run(connection, &run.run_id)?;
            receipt = refreshed.resource_receipt;
            state = refreshed.resource_state;
            self.cleanup_resource_records(connection, run, &mut receipt, &mut state)?;
        }
        Self::save_resource_records(connection, run, &receipt, &state)?;
        Ok(!required_failure)
    }

    fn finish_and_cleanup_resources(
        &mut self,
        connection: &Connection,
        run: &RunRecord,
    ) -> Result<()> {
        let mut receipt = run.resource_receipt.clone();
        let mut state = run.resource_state.clone();
        for backend_name in state.keys().cloned().collect::<Vec<_>>() {
            let record = state.get(&backend_name).unwrap().clone();
            if record.finished {
                continue;
            }
            let result = if backend_name == resources::CGROUP_BACKEND {
                let request = Self::cgroup_request(run, &record.resources)?;
                self.cgroup_backend
                    .as_mut()
                    .ok_or_else(|| cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                    .and_then(|backend| backend.finish(&request, &record.handle))
            } else if backend_name == project_quota::PROJECT_QUOTA_BACKEND {
                let request = Self::project_quota_request(run, &record.resources)?;
                self.project_quota_backend
                    .as_ref()
                    .ok_or_else(|| cgroup::CgroupError {
                        code: "backend-unavailable".to_owned(),
                    })
                    .and_then(|backend| {
                        Self::quota_result(backend.finish(&request, &record.handle))
                    })
            } else {
                Err(cgroup::CgroupError {
                    code: "backend-unavailable".to_owned(),
                })
            };
            let (status, code, measurement) = match result {
                Ok(measurement) => ("recorded", "finished".to_owned(), Some(measurement)),
                Err(error) => ("failed", error.code, None),
            };
            if let Some(measurement) = measurement {
                let _ = Self::merge_measurement(
                    connection,
                    run,
                    &mut receipt,
                    &backend_name,
                    "finish",
                    measurement,
                )?;
            }
            for name in &record.resources {
                Self::append_resource_event(
                    connection,
                    &mut receipt,
                    &backend_name,
                    name,
                    "finish",
                    status,
                    &code,
                )?;
            }
            state.get_mut(&backend_name).unwrap().finished = true;
        }
        Self::save_resource_records(connection, run, &receipt, &state)?;
        let refreshed = load_run(connection, &run.run_id)?;
        receipt = refreshed.resource_receipt.clone();
        state = refreshed.resource_state.clone();
        self.cleanup_resource_records(connection, &refreshed, &mut receipt, &mut state)?;
        Self::save_resource_records(connection, &refreshed, &receipt, &state)
    }

    fn start_worker(
        &mut self,
        queued: &RunRecord,
        placement: Option<(&Pool, &crate::placement::ExecutionShape)>,
    ) -> Result<()> {
        let pool = placement.map(|(pool, _)| pool);
        let connection = connect(&self.paths)?;
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(map_database_error)?;
        let mut current = load_run(&connection, &queued.run_id)?;
        if current.status != "queued" {
            connection
                .execute_batch("ROLLBACK")
                .map_err(map_database_error)?;
            return Ok(());
        }
        if let Some(pool) = pool {
            current.resources = crate::overflow_memory::for_pool(&connection, &current, pool)?;
            current.resource_receipt = resources::initial_receipt(&current.resources);
            connection
                .execute(
                    "UPDATE runs SET resources_json=?1,resource_receipt_json=?2 WHERE run_id=?3",
                    params![
                        serde_json::to_string(&current.resources).unwrap(),
                        current.resource_receipt.to_string(),
                        current.run_id
                    ],
                )
                .map_err(map_database_error)?;
        }
        let phase = if current.kind == "land" {
            "preflight"
        } else {
            "running"
        };
        connection
            .execute(
                "UPDATE runs SET status = 'running', phase = ?1, started_at = ?2
                 WHERE run_id = ?3 AND status = 'queued'",
                params![phase, now(&connection)?, current.run_id],
            )
            .map_err(map_database_error)?;
        crate::claims::retain(&connection, &current)?;
        if let Some((pool, shape)) = placement {
            // The placement and its budget reservation commit with the admission.
            let log_offset =
                std::fs::metadata(self.paths.logs.join(format!("{}.log", current.run_id)))
                    .map_or(0, |meta| meta.len());
            let placed_at = overflow::clock(&connection, &self.paths.state_dir)?;
            overflow::place(&connection, &current, pool, shape, log_offset, &placed_at)?;
            crate::overflow_memory::begin(&connection, &current, pool, &self.paths)?;
        } else {
            // A local check that may still be preempted keeps its submitted environment,
            // which the row itself drops once its worker exists, so it can be requeued.
            preempt::retain(&connection, &current)?;
        }
        connection
            .execute_batch("COMMIT")
            .map_err(map_database_error)?;
        self.crash("admission-commit");

        if let Err(error) = self.start_worker_post_admission(&queued.run_id, placement) {
            return self.recover_aborted_start(&queued.run_id, error);
        }
        Ok(())
    }

    fn start_worker_post_admission(
        &mut self,
        run_id: &str,
        placement: Option<(&Pool, &crate::placement::ExecutionShape)>,
    ) -> Result<()> {
        let pool = placement.map(|(pool, _)| pool);
        let connection = connect(&self.paths)?;
        let current = load_run(&connection, run_id)?;
        if current.cancel_requested {
            self.finish_run(&connection, &current, "cancelled", 130, None)?;
            return Ok(());
        }
        if !self.prepare_resources(&connection, &current, pool.is_some())? {
            let refreshed = load_run(&connection, &current.run_id)?;
            self.finish_run(
                &connection,
                &refreshed,
                "failed",
                125,
                Some("resource-enforcement-failed"),
            )?;
            return Ok(());
        }
        let current = load_run(&connection, &current.run_id)?;
        let (mut worker_setup, setup_ready) = self.prepare_worker_setup(&connection, &current)?;
        if !setup_ready {
            let refreshed = load_run(&connection, &current.run_id)?;
            self.finish_and_cleanup_resources(&connection, &refreshed)?;
            let refreshed = load_run(&connection, &current.run_id)?;
            self.finish_run(
                &connection,
                &refreshed,
                "failed",
                125,
                Some("resource-enforcement-failed"),
            )?;
            return Ok(());
        }
        let mut current = current;
        if matches!(current.kind.as_str(), "full" | "land") {
            // Publish before fork. A preparer reads this atomically under its setup
            // lock; any later admission waits on that lock before touching a tree.
            // Persisting reservations also protects surviving workers across owner loss.
            let reserved: Vec<_> = load_live_runs(&connection)?
                .into_iter()
                .filter(|run| {
                    run.status == "running" && matches!(run.kind.as_str(), "full" | "land")
                })
                .map(|run| {
                    crate::gate_tree::GateTree::path(
                        &self.paths.state_dir,
                        &run.repository_id,
                        &run.branch,
                    )
                })
                .collect();
            let snapshot = self.paths.state_dir.join("gate-reservations.json");
            let temporary = self.paths.state_dir.join("gate-reservations.json.tmp");
            let written = std::fs::write(&temporary, serde_json::to_vec(&reserved).unwrap())
                .and_then(|()| std::fs::rename(&temporary, &snapshot));
            if let Err(error) = written {
                use std::io::Write;
                if let Ok(mut log) = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .mode(0o600)
                    .open(self.paths.logs.join(format!("{}.log", current.run_id)))
                {
                    let _ = writeln!(
                        log,
                        "gate tree setup refused (gate-tree-setup-failed): cannot commit gate reservations: {error}"
                    );
                }
                self.finish_and_cleanup_resources(&connection, &current)?;
                let refreshed = load_run(&connection, &current.run_id)?;
                self.finish_run(
                    &connection,
                    &refreshed,
                    "failed",
                    125,
                    Some("gate-tree-setup-failed"),
                )?;
                return Ok(());
            }

            let checkout = crate::gate_tree::GateTree::path(
                &self.paths.state_dir,
                &current.repository_id,
                &current.branch,
            );
            worker_setup.gate_tree = Some(crate::gate_tree::GateTree {
                source: current.checkout.clone(),
                checkout: checkout.clone(),
                branch: current.branch.clone(),
                head: current
                    .head_sha
                    .clone()
                    .ok_or_else(|| AppError::new("broker-row-invalid", "gate has no head"))?,
            });
            current.checkout = checkout;
        }
        let log_path = self.paths.logs.join(format!("{}.log", current.run_id));
        let output = OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(&log_path)
            .map_err(|error| {
                AppError::new(
                    "broker-worker-start-failed",
                    format!("cannot open worker log: {error}"),
                )
            })?;
        // A gate whose repository declares its environment receives only those submitter
        // variables. On this machine a native full gate is the worker itself, while a land
        // worker keeps the whole environment for its Git and forge commands and is handed
        // the gate's. In an overflow pool or a local image, the executor keeps the host
        // environment (for container tools and credentials) and is told the declared names
        // so that it passes on no others.
        let declared_gate = match current.kind.as_str() {
            "full" | "land" => parse_gate_environment(&current.environment)?,
            _ => None,
        };
        let is_local_image =
            pool.is_none() && crate::local_image::load(&connection, &current.run_id)?.is_some();
        let gate_mode = if pool.is_some() {
            GateEnvironmentMode::OverflowPool
        } else if is_local_image {
            GateEnvironmentMode::LocalImage
        } else {
            GateEnvironmentMode::NativeLocal(self.paths.gate_path.as_str())
        };
        let narrowed = match (declared_gate.as_ref(), gate_mode) {
            (Some(names), GateEnvironmentMode::NativeLocal(gate_path)) => Some(
                narrow_gate_environment(&current.environment, names, Some(gate_path)),
            ),
            _ => None,
        };
        let mut memory_environment = BTreeMap::new();
        if pool.is_some() {
            crate::overflow_memory::environment(
                &connection,
                &current,
                &self.paths,
                &mut memory_environment,
            )?;
        }
        let coordinator_environment = |mut environment: BTreeMap<String, String>| {
            environment.retain(|name, _value| {
                !name.starts_with("_AGCOORD_")
                    && !name.starts_with("AGCOORD_OVERFLOW_")
                    && name != crate::placement::PLACEMENT_SHAPE_ENV
            });
            environment.remove(LAND_GATE_ENVIRONMENT_ENV);
            if pool.is_none() {
                // Variables meant only for a run on this machine, such as a workstation
                // credential, fill in names the submitter left unset. A placed run's executor
                // never receives them, so they cannot travel to another machine. Submission
                // refused an invalid entry, so there is nothing else to report here.
                let local =
                    overflow::parse_local_environment(&current.environment).unwrap_or_default();
                for (name, value) in local {
                    environment.entry(name).or_insert(value);
                }
            }
            environment
                .entry("PATH".to_owned())
                .or_insert_with(|| crate::store::DEFAULT_GATE_PATH.to_owned());
            environment.insert("AGCOORD_RUN_ID".to_owned(), current.run_id.clone());
            environment.insert("AGCOORD_RUN_KIND".to_owned(), current.kind.clone());
            environment.insert(
                "AGCOORD_STATE_DIR".to_owned(),
                self.paths.state_dir.to_string_lossy().into_owned(),
            );
            if let Some((pool, shape)) = placement {
                environment.insert("AGCOORD_OVERFLOW_POOL".to_owned(), pool.name.clone());
                environment.insert(
                    crate::placement::PLACEMENT_SHAPE_ENV.to_owned(),
                    shape.name.clone(),
                );
                environment.extend(memory_environment.clone());
                environment.insert(
                    "AGCOORD_OVERFLOW_MAX_RUNTIME".to_owned(),
                    pool.max_runtime.to_string(),
                );
                environment.insert(
                    "AGCOORD_OVERFLOW_MAX_START_WAIT".to_owned(),
                    pool.max_start_wait.to_string(),
                );
                environment.insert(
                    "AGCOORD_OVERFLOW_RESOURCES".to_owned(),
                    serde_json::to_string(&current.resources).unwrap(),
                );
                environment.insert(
                    "AGCOORD_OVERFLOW_CONTRACT".to_owned(),
                    serde_json::to_string(&current.resource_contract).unwrap(),
                );
                environment.insert(
                    overflow::OVERFLOW_PRIVILEGED_ENV.to_owned(),
                    if pool.privileged { "1" } else { "0" }.to_owned(),
                );
                if let Some(head) = &current.head_sha {
                    environment.insert(overflow::OVERFLOW_HEAD_ENV.to_owned(), head.clone());
                }
                if let Some(names) = &declared_gate {
                    environment.insert(
                        OVERFLOW_GATE_ENVIRONMENT_ENV.to_owned(),
                        serde_json::to_string(names).unwrap(),
                    );
                }
            }
            for name in ["TMPDIR", "TMP", "TEMP"] {
                environment.remove(name);
            }
            if let Some(tmpfs) = &worker_setup.tmpfs {
                let target = tmpfs.tmpdir().to_string_lossy().into_owned();
                environment.insert("TMPDIR".to_owned(), target.clone());
                environment.insert("TMP".to_owned(), target.clone());
                environment.insert("TEMP".to_owned(), target);
            }
            if let Some(project_quota) = &worker_setup.project_quota {
                let target = project_quota.to_string_lossy().into_owned();
                environment.insert("TMPDIR".to_owned(), target.clone());
                environment.insert("TMP".to_owned(), target.clone());
                environment.insert("TEMP".to_owned(), target);
            }
            environment
        };
        let environment = match (current.kind.as_str(), narrowed) {
            ("full", Some(narrowed)) => coordinator_environment(narrowed),
            (_, narrowed) => {
                let mut environment = coordinator_environment(current.environment.clone());
                if let Some(narrowed) = narrowed {
                    // The worker's own scratch variables are the ones that follow what
                    // was really mounted, so the gate takes those from the worker.
                    let mut gate = coordinator_environment(narrowed);
                    for name in ["TMPDIR", "TMP", "TEMP"] {
                        gate.remove(name);
                    }
                    environment.insert(
                        LAND_GATE_ENVIRONMENT_ENV.to_owned(),
                        serde_json::to_string(&gate).unwrap(),
                    );
                }
                environment
            }
        };
        if matches!(current.kind.as_str(), "full" | "land") {
            record_gate_environment(&connection, &current, gate_mode)?;
        }
        if current.kind == "land"
            && let Some(preflight) =
                parse_land_options(&current.environment)?.host_preflight_command
        {
            record_land_host_preflight_command(&connection, &current.run_id, &preflight)?;
        }
        crate::local_image::reset_attempt(&connection, &current.run_id)?;
        let worker_command = self.worker_command(&connection, &current, placement)?;
        let mut pending = match PendingWorker::spawn(
            &worker_command,
            &environment,
            &current.checkout,
            &output,
            self.worker_fault,
            worker_setup.clone(),
        ) {
            Ok(worker) => worker,
            Err(error) => {
                let start_failure = error.code == "broker-worker-start-failed";
                if start_failure && pool.is_some() {
                    use std::io::Write;
                    let mut log_handle = output;
                    let _ = writeln!(log_handle, "{}", error.message);
                    let refreshed = load_run(&connection, &current.run_id)?;
                    if !refreshed.resource_state.is_empty() {
                        self.finish_and_cleanup_resources(&connection, &refreshed)?;
                    }
                    let refreshed = load_run(&connection, &current.run_id)?;
                    self.finish_run(
                        &connection,
                        &refreshed,
                        "not-started",
                        overflow::EXECUTOR_FAILED_EXIT,
                        Some(overflow::EXECUTOR_NOT_STARTED),
                    )?;
                    return Ok(());
                }
                let exit_status = if start_failure { 127 } else { 125 };
                let failure_reason = if start_failure {
                    "worker-start-failed"
                } else {
                    error.code
                };
                let refreshed = load_run(&connection, &current.run_id)?;
                if !refreshed.resource_state.is_empty() {
                    self.finish_and_cleanup_resources(&connection, &refreshed)?;
                }
                let refreshed = load_run(&connection, &current.run_id)?;
                self.finish_run(
                    &connection,
                    &refreshed,
                    "failed",
                    exit_status,
                    Some(failure_reason),
                )?;
                return Ok(());
            }
        };
        let pid = pending.pid();
        let token = pending.start_token().to_owned();
        if let Err(error) = self.commit_worker_identity(&connection, &current.run_id, pid, &token) {
            drop(pending);
            return Err(error);
        }
        self.crash("worker-identity-commit");
        let attached = load_run(&connection, &current.run_id)?;
        if !self.attach_resources(&connection, &attached, pid)? {
            drop(pending);
            let refreshed = load_run(&connection, &current.run_id)?;
            self.finish_run(
                &connection,
                &refreshed,
                "failed",
                125,
                Some("resource-enforcement-failed"),
            )?;
            return Ok(());
        }
        if let Err(error) = pending.begin_setup() {
            drop(pending);
            let refreshed = load_run(&connection, &current.run_id)?;
            self.finish_and_cleanup_resources(&connection, &refreshed)?;
            let refreshed = load_run(&connection, &current.run_id)?;
            self.finish_run(&connection, &refreshed, "failed", 125, Some(error.code))?;
            return Ok(());
        }
        if worker_setup.gate_tree.is_none() {
            let connection = connect(&self.paths)?;
            let refreshed = load_run(&connection, &current.run_id)?;
            return self.complete_worker_setup(&connection, &refreshed, pending, worker_setup);
        }
        self.pending_setups
            .insert(current.run_id, (pending, worker_setup));
        Ok(())
    }

    /// Commits a spawned worker's PID and start token with a bounded retry under contention.
    fn commit_worker_identity(
        &mut self,
        connection: &Connection,
        run_id: &str,
        pid: u32,
        token: &str,
    ) -> Result<()> {
        let stopped = Arc::clone(&self.stopped);
        let already_stopped = self.stop_signals > 0;
        let result = retry_bounded_database_commit(
            IDENTITY_COMMIT_RETRY_BOUND,
            POLL_INTERVAL,
            || already_stopped || stopped.load(Ordering::Relaxed),
            || {
                connection
                    .execute_batch("BEGIN IMMEDIATE")
                    .map_err(map_database_error)?;
                let attempt = (|| {
                    let refreshed = load_run(connection, run_id)?;
                    if refreshed.status != "running" || refreshed.worker_pid.is_some() {
                        return Err(AppError::new(
                            "broker-worker-identity-mismatch",
                            format!("run {run_id} changed before worker identity commit"),
                        ));
                    }
                    connection
                        .execute(
                            "UPDATE runs SET worker_pid = ?1, worker_start_token = ?2,
                             environment_json = '{}' WHERE run_id = ?3",
                            params![i64::from(pid), token, run_id],
                        )
                        .map_err(map_database_error)?;
                    connection
                        .execute_batch("COMMIT")
                        .map_err(map_database_error)
                })();
                if attempt.is_err() {
                    let _ = connection.execute_batch("ROLLBACK");
                }
                attempt
            },
        );
        if stopped.load(Ordering::Relaxed) {
            self.stop_signalled();
        }
        result
    }

    /// Reconciles an already-`running` row when post-admission startup fails before worker release.
    fn recover_aborted_start(&mut self, run_id: &str, error: AppError) -> Result<()> {
        let connection = connect(&self.paths)?;
        let refreshed = load_run(&connection, run_id)?;
        if refreshed.status != "running" {
            return Ok(());
        }
        if !refreshed.resource_state.is_empty() {
            let _ = self.finish_and_cleanup_resources(&connection, &refreshed);
        }
        let refreshed = load_run(&connection, run_id)?;
        if refreshed.status == "running" {
            self.finish_run(
                &connection,
                &refreshed,
                "interrupted",
                125,
                Some("worker-result-lost"),
            )?;
        }
        if matches!(
            error.code,
            "broker-database-busy" | "broker-stop-requested" | "broker-worker-identity-mismatch"
        ) {
            Ok(())
        } else {
            Err(error)
        }
    }

    fn complete_worker_setup(
        &mut self,
        connection: &Connection,
        current: &RunRecord,
        mut pending: PendingWorker,
        worker_setup: WorkerSetup,
    ) -> Result<()> {
        let setup_failure = match pending.verify_setup() {
            Ok(code) => code,
            Err(error) => {
                let refreshed = load_run(connection, &current.run_id)?;
                let quota_failure = !error.code.starts_with("gate-tree-")
                    && refreshed
                        .resource_state
                        .contains_key(project_quota::PROJECT_QUOTA_BACKEND);
                if quota_failure {
                    let _ = Self::record_worker_setup_failure(connection, &refreshed, error.code)?;
                }
                let refreshed = load_run(connection, &current.run_id)?;
                let _ = self.cancel_resources(connection, &refreshed)?;
                drop(pending);
                let refreshed = load_run(connection, &current.run_id)?;
                self.finish_and_cleanup_resources(connection, &refreshed)?;
                let refreshed = load_run(connection, &current.run_id)?;
                self.finish_run(
                    connection,
                    &refreshed,
                    "failed",
                    125,
                    Some(if quota_failure {
                        "resource-enforcement-failed"
                    } else {
                        error.code
                    }),
                )?;
                return Ok(());
            }
        };
        // A resource refusal may degrade an optional scratch binding and still
        // release user code. Gate preparation succeeded on every Ok setup result,
        // so commit the executed checkout even for that best-effort fallback.
        if let Some(tree) = &worker_setup.gate_tree {
            if current.kind == "land" {
                connection.execute(
                    "INSERT OR IGNORE INTO land_batch_members (leader_run_id, member_run_id, position, active, original_checkout, original_environment_json) VALUES (?1, ?1, 0, 0, ?2, '{}')",
                    params![current.run_id, tree.source.to_string_lossy()],
                ).map_err(map_database_error)?;
            }
            connection
                .execute(
                    "UPDATE runs SET checkout = ?1 WHERE run_id = ?2 AND status = 'running'",
                    params![tree.checkout.to_string_lossy(), current.run_id],
                )
                .map_err(map_database_error)?;
        }
        let refreshed = load_run(connection, &current.run_id)?;
        if let Some(code) = setup_failure {
            if Self::record_worker_setup_failure(connection, &refreshed, code)? {
                let refreshed = load_run(connection, &current.run_id)?;
                let _ = self.cancel_resources(connection, &refreshed)?;
                drop(pending);
                let refreshed = load_run(connection, &current.run_id)?;
                self.finish_and_cleanup_resources(connection, &refreshed)?;
                let refreshed = load_run(connection, &current.run_id)?;
                self.finish_run(
                    connection,
                    &refreshed,
                    "failed",
                    125,
                    Some("resource-enforcement-failed"),
                )?;
                return Ok(());
            }
        } else {
            Self::record_worker_setup(connection, &refreshed, &worker_setup)?;
        }
        self.crash("worker-setup-commit");
        let refreshed = load_run(connection, &current.run_id)?;
        if refreshed.cancel_requested {
            let _ = self.cancel_resources(connection, &refreshed)?;
            drop(pending);
            let refreshed = load_run(connection, &current.run_id)?;
            self.finish_and_cleanup_resources(connection, &refreshed)?;
            let refreshed = load_run(connection, &current.run_id)?;
            self.finish_run(connection, &refreshed, "cancelled", 130, None)?;
            return Ok(());
        }
        let child = match pending.release() {
            Ok(child) => child,
            Err(error) => {
                let refreshed = load_run(connection, &current.run_id)?;
                let _ = self.cancel_resources(connection, &refreshed)?;
                let refreshed = load_run(connection, &current.run_id)?;
                self.finish_and_cleanup_resources(connection, &refreshed)?;
                let refreshed = load_run(connection, &current.run_id)?;
                self.finish_run(connection, &refreshed, "failed", 125, Some(error.code))?;
                return Ok(());
            }
        };
        self.crash("worker-release");
        self.children.insert(current.run_id.clone(), child);
        Ok(())
    }

    /// Records any stop signal delivered since the last check and says whether one arrived.
    fn stop_signalled(&mut self) -> bool {
        if self.stopped.swap(false, Ordering::Relaxed) {
            self.stop_signals += 1;
        }
        self.stop_signals > 0
    }

    /// Drains after a stop signal: admits nothing, leaves queued rows for the next owner, and
    /// releases ownership once the workers finish. The next owner retries any deferred batch
    /// logs. When `stop_grace` elapses or a second stop signal arrives, every running job that
    /// is not publishing is ended and recorded `interrupted` as `broker-stopped`.
    fn graceful_shutdown(&mut self) -> Result<()> {
        let stopping_since = Instant::now();
        let mut interruption_committed = false;
        loop {
            self.stop_signalled();
            self.socket.serve_pending(&self.paths.state_dir, 64);
            if !interruption_committed
                && (self.stop_signals > 1 || stopping_since.elapsed() >= self.stop_grace)
            {
                match self.request_interruption() {
                    Ok(()) => interruption_committed = true,
                    Err(error) if error.code == "broker-database-busy" => {}
                    Err(error) => return Err(error),
                }
            }
            match self.observe_active_once() {
                Ok(false) => {
                    self.wait_for_left_processes();
                    return Ok(());
                }
                Ok(true) => {}
                Err(error) if error.code == "broker-database-busy" => {}
                Err(error) => return Err(error),
            }
            let _ = self.socket.poll_or_sleep(POLL_INTERVAL);
        }
    }

    /// Before the owner exits after a stop or a drain, waits up to `cleanup_grace` for the
    /// processes still in its own cgroup, still serving clients.
    ///
    /// A stopped overflow executor runs in the broker's cgroup and hands the deletion of its
    /// remote job to a process that outlives the kill of the executor's process group, in the
    /// same cgroup.  The managed service's `KillMode=mixed` ends every process left in the
    /// service once the broker has exited, so exiting first would leave the remote job
    /// running.  A local job with a claim bound to the cgroup-v2 backend runs in a cgroup of
    /// its own and is not waited for.  Further stop signals do not shorten the wait.  A process
    /// still running at its end is reported and left as it is.
    fn wait_for_left_processes(&mut self) {
        let Some(grace) = self.cleanup_grace else {
            return;
        };
        let Some(group) = self.cleanup_group() else {
            return;
        };
        let Some(mut left) = Self::left_processes(&group) else {
            return;
        };
        if left.is_empty() {
            return;
        }
        eprintln!(
            "AGCoord: waiting up to {seconds} seconds before the broker exits for {count} still \
             in its cgroup; each may be a remote job's cleanup: {left}",
            seconds = grace.as_secs_f64(),
            count = process_count(left.len()),
            left = describe_processes(&left),
        );
        let deadline = Instant::now() + grace;
        let mut next_look = Instant::now() + CLEANUP_POLL_INTERVAL;
        loop {
            self.stop_signalled();
            self.socket.serve_pending(&self.paths.state_dir, 64);
            let now = Instant::now();
            if now >= next_look {
                let Some(current) = Self::left_processes(&group) else {
                    return;
                };
                left = current;
                if left.is_empty() {
                    return;
                }
                if now >= deadline {
                    break;
                }
                next_look = (now + CLEANUP_POLL_INTERVAL).min(deadline);
            }
            let _ = self
                .socket
                .poll_or_sleep(next_look.saturating_duration_since(Instant::now()));
        }
        eprintln!(
            "AGCoord: incident: the broker exits after waiting {seconds} seconds with {count} \
             still in its cgroup, which the service manager ends with the service; each may be \
             a remote job's cleanup, whose remote job then runs until its provider's own limit \
             ends it: {left}",
            seconds = grace.as_secs_f64(),
            count = process_count(left.len()),
            left = describe_processes(&left),
        );
    }

    /// The directory of the cgroup whose processes the wait counts, or `None`, after
    /// reporting it, when it cannot be found.
    fn cleanup_group(&self) -> Option<PathBuf> {
        if let Some(group) = &self.cleanup_cgroup {
            return Some(group.clone());
        }
        match cgroup::current_group_directory() {
            Ok(group) => Some(group),
            Err(error) => {
                eprintln!(
                    "AGCoord: incident: the broker cannot find its own cgroup ({code}), so it \
                     exits without waiting for the processes still in it; the service manager \
                     ends them with the service, and any that is a remote job's cleanup leaves \
                     that remote job to run until its provider's own limit ends it",
                    code = error.code,
                );
                None
            }
        }
    }

    /// The processes other than the broker in `group`, or `None`, after reporting it, when
    /// they cannot be listed.
    fn left_processes(group: &Path) -> Option<Vec<GroupMember>> {
        match group_members(group) {
            Ok(members) => Some(members),
            Err(error) => {
                eprintln!(
                    "AGCoord: incident: the broker cannot list the processes still in its \
                     cgroup {group} ({error}), so it exits without waiting for them; the \
                     service manager ends them with the service, and any that is a remote \
                     job's cleanup leaves that remote job to run until its provider's own limit \
                     ends it",
                    group = group.display(),
                );
                None
            }
        }
    }

    fn request_interruption(&self) -> Result<()> {
        let connection = connect(&self.paths)?;
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(map_database_error)?;
        let timestamp = now(&connection)?;
        connection
            .execute(
                "UPDATE runs SET cancel_requested = 1, cancel_requested_at = ?1,
                     failure_reason = ?2
                 WHERE status = 'running'
                   AND cancel_requested = 0
                   AND kind != 'merge'
                   AND NOT (kind = 'land' AND phase = 'publishing')",
                params![timestamp, BROKER_STOPPED],
            )
            .map_err(map_database_error)?;
        connection
            .execute_batch("COMMIT")
            .map_err(map_database_error)
    }

    /// The terminal outcome of a job whose stop was requested. A broker stop is an
    /// interruption that claims no verdict; any other request is the caller's cancellation.
    fn requested_stop_outcome(run: &RunRecord) -> (&'static str, i64, Option<&'static str>) {
        if run.failure_reason.as_deref() == Some("worker-setup-lost") {
            ("interrupted", 125, Some("worker-setup-lost"))
        } else if run.failure_reason.as_deref() == Some(BROKER_STOPPED) {
            ("interrupted", 125, Some(BROKER_STOPPED))
        } else if run.failure_reason.as_deref() == Some(runtime_limit::RUNTIME_EXCEEDED) {
            (
                "failed",
                runtime_limit::RUNTIME_EXCEEDED_EXIT,
                Some(runtime_limit::RUNTIME_EXCEEDED),
            )
        } else if run.failure_reason.as_deref() == Some(overflow::RUNTIME_EXCEEDED) {
            (
                "failed",
                overflow::RUNTIME_EXCEEDED_EXIT,
                Some(overflow::RUNTIME_EXCEEDED),
            )
        } else if run.failure_reason.as_deref() == Some(overflow::COLLECTION_EXCEEDED) {
            ("interrupted", 125, Some(overflow::COLLECTION_EXCEEDED))
        } else if run.failure_reason.as_deref() == Some(overflow::START_WAIT_EXCEEDED) {
            // The executor did not confirm that nothing ran, so there is no verdict.
            (
                "interrupted",
                overflow::EXECUTOR_FAILED_EXIT,
                Some(overflow::START_WAIT_EXCEEDED),
            )
        } else {
            ("cancelled", 130, None)
        }
    }

    fn observe_active_once(&mut self) -> Result<bool> {
        let connection = connect(&self.paths)?;
        // Running jobs keep their child CPU leases granted while the owner drains.
        maintain_child_cpu_leases(&connection)?;
        let snapshot_state = load_live_scheduler_state(&connection)?;
        let active = snapshot_state.active;
        let placed = snapshot_state.placed;
        let batch_followers = snapshot_state.batch_followers;
        let batch_owners = snapshot_state.batch_owners;
        self.validate_active(&active, &placed, &batch_followers, &batch_owners)?;
        for run in &active {
            if batch_followers.contains_key(&run.run_id) {
                continue;
            }
            self.expire_local(&connection, run, &placed)?;
            self.observe(&connection, run)?;
        }
        has_running_work_to_stop(&connection)
    }

    /// Retries the cgroup cleanups that are due, and writes the diagnostic line of each that
    /// succeeded or gave up.
    fn retry_cgroup_cleanups(&mut self) {
        if let Some(backend) = self.cgroup_backend.as_mut() {
            for notice in backend.retry_cleanups(Instant::now()) {
                eprintln!("{notice}");
            }
        }
    }

    fn retry_batch_logs(&mut self, connection: &mut Connection) -> Result<()> {
        let now = Instant::now();
        if now >= self.batch_log_retry_at {
            self.batch_log_retry_at = now + BATCH_LOG_RETRY_INTERVAL;
            retry_pending_batch_logs(&self.paths, connection)?;
        }
        Ok(())
    }
}

fn retry_bounded_database_commit(
    retry_bound: Duration,
    poll_interval: Duration,
    mut stop_requested: impl FnMut() -> bool,
    mut attempt: impl FnMut() -> Result<()>,
) -> Result<()> {
    let deadline = Instant::now() + retry_bound;
    loop {
        if stop_requested() {
            return Err(AppError::new(
                "broker-stop-requested",
                "broker stopping before worker identity commit",
            ));
        }
        match attempt() {
            Ok(()) => return Ok(()),
            Err(error) if error.code == "broker-database-busy" => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(error);
                }
                thread::sleep(poll_interval.min(remaining));
            }
            Err(error) => return Err(error),
        }
    }
}

/// How long a broker waits before it exits for the processes still in its cgroup, if at all.
///
/// Only the managed service waits by default: its service manager ends what is left in the
/// service once the broker exits.  A broker a client started leaves them running, so it exits
/// at once and releases the state directory for a host install that follows a drain.
/// Whether `--local-image` jobs can enter their sandbox, and whether they may use nested bwrap.
#[derive(Debug, PartialEq, Eq)]
struct LocalImageRuntime {
    enter: bool,
    bwrap: bool,
}

/// Probes of the root-owned host-installed local-image entrypoints.
trait HostImageProbes {
    fn image_enter(&self) -> bool;
    fn image_bwrap(&self) -> bool;
}

struct InstalledImageProbes;

impl HostImageProbes for InstalledImageProbes {
    fn image_enter(&self) -> bool {
        overflow::probe_local_image_enter()
    }
    fn image_bwrap(&self) -> bool {
        overflow::probe_local_image_bwrap()
    }
}

/// Decide the local-image runtime from the broker's mode alone, never from what the host has
/// installed. A host-managed broker accepts only its installed entrypoints and never falls back
/// to the user-namespace runtime. An unmanaged broker never probes or uses the host-installed
/// entrypoints: its wrapper runs a development `agcoord-image` or `bwrap`, so it enters only
/// with user namespaces, and nested bwrap stays a host-managed opt-in.
fn local_image_runtime(
    managed_host: bool,
    local_userns: Option<bool>,
    local_image_bwrap: Option<bool>,
    userns_available: bool,
    host: &dyn HostImageProbes,
) -> LocalImageRuntime {
    if managed_host {
        let enter = local_userns.unwrap_or_else(|| host.image_enter());
        // Nested bwrap is reachable only through an entrypoint that can enter at all.
        let bwrap = local_image_bwrap.unwrap_or_else(|| enter && host.image_bwrap());
        LocalImageRuntime { enter, bwrap }
    } else {
        LocalImageRuntime {
            enter: local_userns.unwrap_or(userns_available),
            bwrap: local_image_bwrap.unwrap_or(false),
        }
    }
}

fn cleanup_grace(managed_host: bool, requested: Option<Duration>) -> Option<Duration> {
    requested.or(managed_host.then_some(CLEANUP_GRACE))
}

/// "1 process" or "N processes".
fn process_count(count: usize) -> String {
    if count == 1 {
        "1 process".to_owned()
    } else {
        format!("{count} processes")
    }
}

/// Each process as its PID and, in parentheses, its command line.
fn describe_processes(processes: &[GroupMember]) -> String {
    processes
        .iter()
        .map(|process| format!("{} ({})", process.pid, process.command))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::{
        CLEANUP_GRACE, HostImageProbes, LocalImageRuntime, cleanup_grace, local_image_runtime,
        retry_bounded_database_commit,
    };
    use crate::error::AppError;
    use std::cell::Cell;
    use std::time::Duration;

    /// Stands in for a host with root-owned image entrypoints installed and counts each probe.
    struct InstalledHost {
        enter: bool,
        bwrap: bool,
        probes: Cell<u32>,
    }

    impl InstalledHost {
        fn new(enter: bool, bwrap: bool) -> Self {
            Self {
                enter,
                bwrap,
                probes: Cell::new(0),
            }
        }
    }

    impl HostImageProbes for InstalledHost {
        fn image_enter(&self) -> bool {
            self.probes.set(self.probes.get() + 1);
            self.enter
        }
        fn image_bwrap(&self) -> bool {
            self.probes.set(self.probes.get() + 1);
            self.bwrap
        }
    }

    #[test]
    fn unmanaged_broker_ignores_host_installed_image_entrypoints() {
        for (installed_enter, installed_bwrap) in [(false, false), (true, true)] {
            for userns_available in [false, true] {
                let host = InstalledHost::new(installed_enter, installed_bwrap);
                assert_eq!(
                    local_image_runtime(false, None, None, userns_available, &host),
                    LocalImageRuntime {
                        enter: userns_available,
                        bwrap: false,
                    },
                );
                assert_eq!(host.probes.get(), 0, "an unmanaged broker probed the host");
            }
        }
        let host = InstalledHost::new(true, true);
        assert_eq!(
            local_image_runtime(false, Some(false), Some(true), true, &host),
            LocalImageRuntime {
                enter: false,
                bwrap: true,
            },
        );
        assert_eq!(host.probes.get(), 0);
    }

    #[test]
    fn host_managed_broker_uses_only_installed_image_entrypoints() {
        for userns_available in [false, true] {
            let missing = InstalledHost::new(false, false);
            assert_eq!(
                local_image_runtime(true, None, None, userns_available, &missing),
                LocalImageRuntime {
                    enter: false,
                    bwrap: false,
                },
                "a host-managed broker fell back to the user-namespace runtime",
            );
            let installed = InstalledHost::new(true, true);
            assert_eq!(
                local_image_runtime(true, None, None, userns_available, &installed),
                LocalImageRuntime {
                    enter: true,
                    bwrap: true,
                },
            );
            assert_eq!(installed.probes.get(), 2);
            let bwrap_only = InstalledHost::new(false, true);
            assert_eq!(
                local_image_runtime(true, None, None, userns_available, &bwrap_only),
                LocalImageRuntime {
                    enter: false,
                    bwrap: false,
                },
                "a host-managed broker advertised nested bwrap it cannot enter",
            );
        }
        let installed = InstalledHost::new(true, true);
        assert_eq!(
            local_image_runtime(true, Some(false), None, true, &installed),
            LocalImageRuntime {
                enter: false,
                bwrap: false,
            },
        );
        assert_eq!(installed.probes.get(), 0);
    }

    #[test]
    fn identity_commit_retries_transient_busy_then_succeeds() {
        let attempts = Cell::new(0_u32);
        let result = retry_bounded_database_commit(
            Duration::from_millis(200),
            Duration::from_millis(5),
            || false,
            || {
                let current = attempts.get() + 1;
                attempts.set(current);
                if current < 3 {
                    Err(AppError::new(
                        "broker-database-busy",
                        "simulated busy commit",
                    ))
                } else {
                    Ok(())
                }
            },
        );
        assert!(result.is_ok());
        assert_eq!(attempts.get(), 3);
    }

    #[test]
    fn identity_commit_exhausts_retry_bound_on_sustained_busy() {
        let attempts = Cell::new(0_u32);
        let result = retry_bounded_database_commit(
            Duration::from_millis(30),
            Duration::from_millis(10),
            || false,
            || {
                attempts.set(attempts.get() + 1);
                Err(AppError::new("broker-database-busy", "still busy"))
            },
        );
        let error = result.unwrap_err();
        assert_eq!(error.code, "broker-database-busy");
        assert!(attempts.get() >= 2);
    }

    #[test]
    fn identity_commit_stops_promptly_on_stop_signal() {
        let attempts = Cell::new(0_u32);
        let result = retry_bounded_database_commit(
            Duration::from_secs(5),
            Duration::from_millis(5),
            || attempts.get() >= 2,
            || {
                attempts.set(attempts.get() + 1);
                Err(AppError::new("broker-database-busy", "busy"))
            },
        );
        let error = result.unwrap_err();
        assert_eq!(error.code, "broker-stop-requested");
        assert_eq!(attempts.get(), 2);
    }

    #[test]
    fn only_the_managed_service_waits_for_its_cgroup_before_exit_by_default() {
        assert_eq!(cleanup_grace(true, None), Some(CLEANUP_GRACE));
        assert_eq!(cleanup_grace(false, None), None);
        let requested = Some(Duration::from_millis(500));
        assert_eq!(cleanup_grace(true, requested), requested);
        assert_eq!(cleanup_grace(false, requested), requested);
    }
}
