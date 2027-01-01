mod allocation_history;
mod batch_wait;
mod broker;
mod cgroup;
mod claims;
mod error;
mod gate_tree;
mod host;
mod local_image;
mod overflow;
mod overflow_memory;
mod overflow_memory_code;
mod placement;
mod platform;
mod preempt;
mod project_quota;
mod recovery;
mod reservation;
mod resources;
mod runtime_limit;
mod socket;
mod store;
mod worker;

use broker::{Broker, ServeOptions};
use error::{AppError, Result};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::env;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use store::{
    AdmissionRequest, BatchClaimRequest, BatchMemberFinishRequest, BatchMemberPhaseRequest,
    BatchMemberReuseRequest, BatchSliceRequest, BatchStatusRequest, BatchStepPayload,
    BatchStepRequest, ChildLeaseOwnerRequest, ChildLeaseRequest, LandResultRequest,
    OverflowStageRequest, PROTOCOL, Paths, PhaseRequest, ReuseRequest, SnapshotFilter,
    SubmitRequest,
};
use worker::WorkerFault;

const NAME: &str = "agcoord-broker";
const VERSION: &str = env!("CARGO_PKG_VERSION");
const IMPLEMENTATION: &str = "rust-native";
const BUILD: &str = env!("AGCOORD_BUILD_ID");
const TARGET: &str = env!("AGCOORD_TARGET");

fn print_help() {
    println!(
        concat!(
            "{NAME} — native AGCoord scheduler and enforcement owner\n\n",
            "Usage:\n",
            "  {NAME} --version\n",
            "  {NAME} identity --json\n",
            "  {NAME} serve --state-dir PATH [--capacity NAME=UNITS]\n",
            "  {NAME} host-preflight --state-dir PATH\n",
            "  {NAME} host-client-preflight\n",
            "  {NAME} host-drain-check|host-drain-hold --state-dir PATH\n",
            "  {NAME} drain --state-dir PATH --drain-id ID [--cancel-queued] [--reason TEXT]\n",
            "  {NAME} drain-status --state-dir PATH\n",
            "  {NAME} resume --state-dir PATH --drain-id ID\n",
            "  {NAME} submit --state-dir PATH [OPTIONS] -- COMMAND...\n",
            "  {NAME} snapshot|status|log|clear|pool-reset --state-dir PATH [OPTIONS]\n",
            "  {NAME} cancel --state-dir PATH --run-id ID [--reason TEXT]\n",
            "  {NAME} promote --state-dir PATH --run-id ID\n",
            "  {NAME} wait --state-dir PATH --run-id ID --status STATUS --attempts N\n",
            "       [--log-offset BYTES]\n",
            "  {NAME} verify|phase|report --state-dir PATH [OPTIONS]\n",
            "  {NAME} lease-request|lease-status|lease-list --state-dir PATH [OPTIONS]\n",
            "  {NAME} lease-release|lease-cancel --state-dir PATH [OPTIONS]\n",
            "  {NAME} overflow-stage --state-dir PATH [OPTIONS]\n",
            "  {NAME} local-image-stage --state-dir PATH [OPTIONS]\n",
            "  {NAME} migrate|rollback --state-dir PATH\n\n",
            "Commands:\n",
            "  identity --json  Report the exact build and durable protocol identity\n",
            "  serve            Own and schedule one protocol-5 durable spool\n",
            "  host-preflight   Verify the managed host trust boundary\n",
            "  host-client-preflight Verify admitted client calls stay restricted\n",
            "  host-drain-check Prove a spool is idle and unowned before activation\n",
            "  host-recover-hold Prepare guarded recovery and hold exclusive ownership\n",
            "  host-recover-status|proof|complete|park  Inspect or advance guarded recovery\n",
            "  host-drain-hold  Hold the verified maintenance lock until input closes\n",
            "  drain            Atomically refuse new work and retain a durable receipt\n",
            "  drain-status     Read one durable drain without starting a broker\n",
            "  resume           Remove the guard for one exact completed drain\n",
            "  submit           Append one validated immutable run\n",
            "  snapshot         Read the live queue snapshot\n",
            "  allocation-history Read recorded allocations without starting an owner\n",
            "  status           Read one durable run\n",
            "  wait             Block until one run changes or its log grows past BYTES, then\n",
            "                   read it; ends when input closes\n",
            "  log              Read one bounded run-log page\n",
            "  cancel           Request durable cancellation\n",
            "  promote          Move one queued run ahead of ordinary queued runs\n",
            "  clear            Remove terminal history while the queue is idle\n",
            "  pool-reset       Clear pre-start failure state for a configured overflow pool\n",
            "  verify           Verify an admitted publication worker identity\n",
            "  phase            Commit an identity-verified land phase transition\n",
            "  report           Durably report a land publication result\n",
            "  lease-*          Manage authenticated child CPU leases\n",
            "  overflow-stage   Record an overflow executor's stage report\n",
            "  local-image-stage Record a local-image executor's stage report\n",
            "  migrate          Explicitly migrate an idle protocol-4 spool\n",
            "  rollback         Explicitly return an idle migrated spool to protocol 4"
        ),
        NAME = NAME
    );
}

fn identity_json() -> String {
    format!(
        concat!(
            "{{\"name\":\"{}\",",
            "\"version\":\"{}\",",
            "\"protocol\":{},",
            "\"implementation\":\"{}\",",
            "\"build\":\"{}\",",
            "\"target\":\"{}\",",
            "\"sqlite\":\"{}\"}}"
        ),
        NAME,
        VERSION,
        PROTOCOL,
        IMPLEMENTATION,
        BUILD,
        TARGET,
        rusqlite::version()
    )
}

fn option_value(arguments: &[String], index: &mut usize, option: &str) -> Result<String> {
    *index += 1;
    arguments
        .get(*index)
        .cloned()
        .ok_or_else(|| AppError::usage(format!("{option} requires a value")))
}

fn insert_mapping(mapping: &mut BTreeMap<String, u64>, value: &str, subject: &str) -> Result<()> {
    let (name, raw_units) = value
        .split_once('=')
        .ok_or_else(|| AppError::usage(format!("{subject} must use NAME=UNITS")))?;
    if name.is_empty()
        || name.len() > 256
        || name
            .bytes()
            .any(|byte| !(byte.is_ascii_alphanumeric() || b"-_.:".contains(&byte)))
        || mapping.contains_key(name)
    {
        return Err(AppError::usage(format!(
            "{subject} has an invalid or duplicate name"
        )));
    }
    let units = raw_units
        .parse::<u64>()
        .ok()
        .filter(|units| *units > 0 && *units <= i64::MAX as u64)
        .ok_or_else(|| AppError::usage(format!("{subject} units must be a positive integer")))?;
    mapping.insert(name.to_owned(), units);
    Ok(())
}

fn take_option(arguments: &[String], name: &str) -> Result<(Vec<String>, String)> {
    let mut remaining = Vec::new();
    let mut selected = None;
    let mut index = 0;
    while index < arguments.len() {
        if arguments[index] == "--" {
            remaining.extend_from_slice(&arguments[index..]);
            break;
        }
        if arguments[index] == name {
            if selected.is_some() {
                return Err(AppError::usage(format!("duplicate {name}")));
            }
            selected = Some(option_value(arguments, &mut index, name)?);
        } else {
            remaining.push(arguments[index].clone());
        }
        index += 1;
    }
    Ok((
        remaining,
        selected.ok_or_else(|| AppError::usage(format!("{name} is required")))?,
    ))
}

fn parse_state_only(arguments: &[String]) -> Result<PathBuf> {
    if arguments.len() == 2 && arguments[0] == "--state-dir" {
        return Ok(PathBuf::from(&arguments[1]));
    }
    Err(AppError::usage("command requires exactly --state-dir PATH"))
}

fn parse_snapshot(arguments: &[String]) -> Result<(PathBuf, SnapshotFilter)> {
    let mut state_dir = None;
    let mut repository = None;
    let mut agent = None;
    let mut kind = None;
    let mut pool = None;
    let mut limit = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir" | "--repository" | "--agent" | "--kind" | "--pool" | "--limit" => {
                option_value(arguments, &mut index, &option)?
            }
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--repository" => repository = Some(value),
            "--agent" => agent = Some(value),
            "--kind" => kind = Some(value),
            "--pool" => pool = Some(value),
            "--limit" => {
                let parsed = value
                    .parse::<usize>()
                    .map_err(|_| AppError::usage("--limit must be a positive integer"))?;
                if parsed == 0 {
                    return Err(AppError::usage("--limit must be a positive integer"));
                }
                limit = Some(parsed);
            }
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        state_dir,
        SnapshotFilter {
            repository,
            agent,
            kind,
            pool,
            limit,
        },
    ))
}

fn parse_drain(arguments: &[String]) -> Result<(PathBuf, String, Option<String>, bool)> {
    let mut state_dir = None;
    let mut drain_id = None;
    let mut reason = None;
    let mut cancel_queued = false;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        match option.as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(option_value(arguments, &mut index, &option)?));
            }
            "--drain-id" => drain_id = Some(option_value(arguments, &mut index, &option)?),
            "--reason" => reason = Some(option_value(arguments, &mut index, &option)?),
            "--cancel-queued" => cancel_queued = true,
            _ => return Err(AppError::usage(format!("unknown option: {option}"))),
        }
        index += 1;
    }
    Ok((
        state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?,
        drain_id.ok_or_else(|| AppError::usage("--drain-id is required"))?,
        reason,
        cancel_queued,
    ))
}

fn parse_resume(arguments: &[String]) -> Result<(PathBuf, String)> {
    let mut state_dir = None;
    let mut drain_id = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir" | "--drain-id" => option_value(arguments, &mut index, &option)?,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--drain-id" => drain_id = Some(value),
            _ => unreachable!(),
        }
        index += 1;
    }
    Ok((
        state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?,
        drain_id.ok_or_else(|| AppError::usage("--drain-id is required"))?,
    ))
}

fn parse_host_preflight(arguments: &[String]) -> Result<host::PreflightOptions> {
    let mut state_dir = None;
    let mut fixture_root = None;
    let mut executable = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir" | "--fixture-root" | "--executable" => {
                option_value(arguments, &mut index, &option)?
            }
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--fixture-root" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --fixture-root"));
                }
                fixture_root = Some(PathBuf::from(value));
            }
            "--executable" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --executable"));
                }
                executable = Some(PathBuf::from(value));
            }
            _ => unreachable!(),
        }
        index += 1;
    }
    Ok(host::PreflightOptions {
        state_dir: state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?,
        fixture_root,
        executable,
    })
}

fn parse_run_selector(
    arguments: &[String],
    cancel: bool,
) -> Result<(Paths, String, Option<String>, bool)> {
    let mut state_dir = None;
    let mut run_id = None;
    let mut reason = None;
    let mut crash_after_commit = false;
    let mut index = 0;
    while index < arguments.len() {
        match arguments[index].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(option_value(
                    arguments,
                    &mut index,
                    "--state-dir",
                )?));
            }
            "--run-id" => {
                run_id = Some(option_value(arguments, &mut index, "--run-id")?);
            }
            "--reason" if cancel => {
                reason = Some(option_value(arguments, &mut index, "--reason")?);
            }
            "--crash-after" if cancel => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --crash-after"));
                }
                let point = option_value(arguments, &mut index, "--crash-after")?;
                if point != "cancel-commit" {
                    return Err(AppError::usage("unknown cancel crash point"));
                }
                crash_after_commit = true;
            }
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
        reason,
        crash_after_commit,
    ))
}

fn parse_pool_reset(arguments: &[String]) -> Result<(Paths, String)> {
    let mut state_dir = None;
    let mut pool = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir" | "--pool" => option_value(arguments, &mut index, &option)?,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--pool" => pool = Some(value),
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        pool.ok_or_else(|| AppError::usage("--pool is required"))?,
    ))
}

fn parse_log(arguments: &[String]) -> Result<(Paths, String, u64, usize)> {
    let mut state_dir = None;
    let mut run_id = None;
    let mut offset = 0_u64;
    let mut limit = 64 * 1024_usize;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir" | "--run-id" | "--offset" | "--limit" => {
                option_value(arguments, &mut index, &option)?
            }
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--run-id" => run_id = Some(value),
            "--offset" => {
                offset = value
                    .parse()
                    .map_err(|_| AppError::usage("--offset must be a non-negative integer"))?;
            }
            "--limit" => {
                limit = value
                    .parse()
                    .ok()
                    .filter(|selected| *selected > 0 && *selected <= 64 * 1024)
                    .ok_or_else(|| AppError::usage("--limit must be an integer from 1 to 65536"))?;
            }
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
        offset,
        limit,
    ))
}

fn parse_serve(arguments: &[String]) -> Result<ServeOptions> {
    let mut state_dir = None;
    let mut capacities = BTreeMap::new();
    let mut idle_timeout = Some(Duration::from_secs(60));
    let mut idle_timeout_explicit = false;
    let mut host_managed = false;
    let mut host_fixture_root = None;
    let mut host_executable = None;
    let mut crash_after = None;
    let mut stop_after = None;
    let mut worker_fault = None;
    let mut cgroup_fixture = None;
    let mut project_quota_fixture = None;
    let mut local_userns = None;
    let mut local_bwrap = None;
    let mut local_image_bwrap = None;
    let mut cleanup_grace = None;
    let mut cleanup_cgroup = None;
    let mut cgroup_cleanup_retry_base = None;
    let mut index = 0;
    while index < arguments.len() {
        match arguments[index].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(option_value(
                    arguments,
                    &mut index,
                    "--state-dir",
                )?));
            }
            "--capacity" => {
                let value = option_value(arguments, &mut index, "--capacity")?;
                insert_mapping(&mut capacities, &value, "capacity")?;
            }
            "--idle-timeout" => {
                let value = option_value(arguments, &mut index, "--idle-timeout")?;
                let seconds = value
                    .parse::<f64>()
                    .ok()
                    .filter(|seconds| seconds.is_finite() && *seconds > 0.0)
                    .ok_or_else(|| AppError::usage("--idle-timeout must be a positive number"))?;
                idle_timeout = Some(Duration::from_secs_f64(seconds));
                idle_timeout_explicit = true;
            }
            "--host-managed" => host_managed = true,
            "--host-fixture-root" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --host-fixture-root"));
                }
                host_fixture_root = Some(PathBuf::from(option_value(
                    arguments,
                    &mut index,
                    "--host-fixture-root",
                )?));
            }
            "--host-executable" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --host-executable"));
                }
                host_executable = Some(PathBuf::from(option_value(
                    arguments,
                    &mut index,
                    "--host-executable",
                )?));
            }
            "--crash-after" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --crash-after"));
                }
                let point = option_value(arguments, &mut index, "--crash-after")?;
                if !matches!(
                    point.as_str(),
                    "owner-lock"
                        | "admission-commit"
                        | "worker-identity-commit"
                        | "worker-setup-commit"
                        | "worker-release"
                        | "terminal-commit"
                        | "worker-cleanup"
                        | "preemption-request"
                        | "finish-log"
                ) {
                    return Err(AppError::usage("unknown broker crash point"));
                }
                crash_after = Some(point);
            }
            "--stop-after" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --stop-after"));
                }
                let point = option_value(arguments, &mut index, "--stop-after")?;
                if !matches!(
                    point.as_str(),
                    "socket-bind" | "preemption-request" | "finish-commit"
                ) {
                    return Err(AppError::usage("unknown broker stop point"));
                }
                stop_after = Some(point);
            }
            "--worker-fault" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --worker-fault"));
                }
                let value = option_value(arguments, &mut index, "--worker-fault")?;
                worker_fault = Some(
                    WorkerFault::parse(&value)
                        .ok_or_else(|| AppError::usage("unknown worker fault"))?,
                );
            }
            "--cgroup-fixture" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --cgroup-fixture"));
                }
                cgroup_fixture = Some(PathBuf::from(option_value(
                    arguments,
                    &mut index,
                    "--cgroup-fixture",
                )?));
            }
            "--project-quota-fixture" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --project-quota-fixture"));
                }
                project_quota_fixture = Some(PathBuf::from(option_value(
                    arguments,
                    &mut index,
                    "--project-quota-fixture",
                )?));
            }
            "--cleanup-grace" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --cleanup-grace"));
                }
                let value = option_value(arguments, &mut index, "--cleanup-grace")?;
                let seconds = value
                    .parse::<f64>()
                    .ok()
                    .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
                    .ok_or_else(|| {
                        AppError::usage("--cleanup-grace must be a non-negative number")
                    })?;
                cleanup_grace = Some(Duration::from_secs_f64(seconds));
            }
            "--cleanup-cgroup" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --cleanup-cgroup"));
                }
                cleanup_cgroup = Some(PathBuf::from(option_value(
                    arguments,
                    &mut index,
                    "--cleanup-cgroup",
                )?));
            }
            "--cgroup-cleanup-retry-base" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage(
                        "unknown option: --cgroup-cleanup-retry-base",
                    ));
                }
                let value = option_value(arguments, &mut index, "--cgroup-cleanup-retry-base")?;
                let seconds = value
                    .parse::<f64>()
                    .ok()
                    .filter(|seconds| seconds.is_finite() && *seconds > 0.0)
                    .ok_or_else(|| {
                        AppError::usage("--cgroup-cleanup-retry-base must be a positive number")
                    })?;
                cgroup_cleanup_retry_base = Some(Duration::from_secs_f64(seconds));
            }
            "--local-userns" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --local-userns"));
                }
                let value = option_value(arguments, &mut index, "--local-userns")?;
                local_userns = match value.as_str() {
                    "available" => Some(true),
                    "unavailable" => Some(false),
                    _ => {
                        return Err(AppError::usage(
                            "--local-userns must be available or unavailable",
                        ));
                    }
                };
            }
            "--local-bwrap" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --local-bwrap"));
                }
                let value = option_value(arguments, &mut index, "--local-bwrap")?;
                local_bwrap = match value.as_str() {
                    "available" => Some(true),
                    "unavailable" => Some(false),
                    _ => {
                        return Err(AppError::usage(
                            "--local-bwrap must be available or unavailable",
                        ));
                    }
                };
            }
            "--local-image-bwrap" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --local-image-bwrap"));
                }
                let value = option_value(arguments, &mut index, "--local-image-bwrap")?;
                local_image_bwrap = match value.as_str() {
                    "available" => Some(true),
                    "unavailable" => Some(false),
                    _ => {
                        return Err(AppError::usage(
                            "--local-image-bwrap must be available or unavailable",
                        ));
                    }
                };
            }
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    if host_managed && (idle_timeout_explicit || !capacities.is_empty()) {
        return Err(AppError::usage(
            "--host-managed reads capacities from config.json and owns the spool until stopped",
        ));
    }
    if !host_managed && (host_fixture_root.is_some() || host_executable.is_some()) {
        return Err(AppError::usage(
            "host fixture options require --host-managed",
        ));
    }
    let host_preflight = host_managed.then(|| {
        if host_fixture_root.is_none() && host_executable.is_none() {
            host::PreflightOptions::production(state_dir.clone())
        } else {
            host::PreflightOptions {
                state_dir: state_dir.clone(),
                fixture_root: host_fixture_root,
                executable: host_executable,
            }
        }
    });
    if host_managed {
        idle_timeout = None;
    } else if capacities.is_empty() {
        capacities.insert("jobs".to_owned(), 2);
    }
    Ok(ServeOptions {
        state_dir,
        capacities,
        idle_timeout,
        host_preflight,
        crash_after,
        stop_after,
        worker_fault,
        cgroup_fixture,
        project_quota_fixture,
        local_userns,
        local_bwrap,
        local_image_bwrap,
        cleanup_grace,
        cleanup_cgroup,
        cgroup_cleanup_retry_base,
    })
}

fn parse_submit(arguments: &[String]) -> Result<(Paths, SubmitRequest)> {
    let separator = arguments
        .iter()
        .position(|argument| argument == "--")
        .ok_or_else(|| AppError::usage("submit requires -- COMMAND..."))?;
    let command = arguments[separator + 1..].to_vec();
    if command.is_empty() {
        return Err(AppError::usage("submit command cannot be empty"));
    }
    let options = &arguments[..separator];
    let mut state_dir = None;
    let mut run_id = None;
    let mut kind = None;
    let mut label = None;
    let mut agent = "unnamed".to_owned();
    let mut repository_id = None;
    let mut repository = None;
    let mut worktree_id = None;
    let mut checkout = None;
    let mut branch = None;
    let mut head_sha = None;
    let mut resources = BTreeMap::new();
    let mut gate_run_id = None;
    let mut publication_adapter = None;
    let mut publication_request = None;
    let mut caller_pid = None;
    let mut environment = BTreeMap::new();
    let mut local_image = false;
    let mut max_runtime = None;
    let mut index = 0;
    while index < options.len() {
        let option = options[index].clone();
        if option == "--local-image" {
            local_image = true;
            index += 1;
            continue;
        }
        let value = match option.as_str() {
            "--state-dir"
            | "--run-id"
            | "--kind"
            | "--label"
            | "--agent"
            | "--repository-id"
            | "--repository"
            | "--worktree-id"
            | "--checkout"
            | "--branch"
            | "--head"
            | "--resource"
            | "--gate-run-id"
            | "--publication-adapter"
            | "--publication-request-json"
            | "--caller-pid"
            | "--max-runtime"
            | "--env" => option_value(options, &mut index, &option)?,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--run-id" => run_id = Some(value),
            "--kind" => kind = Some(value),
            "--label" => label = Some(value),
            "--agent" => agent = value,
            "--repository-id" => repository_id = Some(value),
            "--repository" => repository = Some(value),
            "--worktree-id" => worktree_id = Some(value),
            "--checkout" => checkout = Some(PathBuf::from(value)),
            "--branch" => branch = Some(value),
            "--head" => head_sha = Some(value),
            "--gate-run-id" => gate_run_id = Some(value),
            "--publication-adapter" => publication_adapter = Some(value),
            "--publication-request-json" => {
                publication_request = Some(serde_json::from_str(&value).map_err(|_| {
                    AppError::usage("--publication-request-json must be valid JSON")
                })?);
            }
            "--caller-pid" => {
                caller_pid = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                        .ok_or_else(|| {
                            AppError::usage("--caller-pid must be a positive integer")
                        })?,
                );
            }
            "--max-runtime" => {
                max_runtime = Some(
                    value
                        .parse::<u64>()
                        .ok()
                        .filter(|seconds| runtime_limit::valid(*seconds))
                        .ok_or_else(|| {
                            AppError::usage(format!(
                                "--max-runtime must be whole seconds from 1 to {}",
                                runtime_limit::LONGEST
                            ))
                        })?,
                );
            }
            "--resource" => insert_mapping(&mut resources, &value, "resource")?,
            "--env" => {
                let (name, selected) = value
                    .split_once('=')
                    .ok_or_else(|| AppError::usage("environment must use NAME=VALUE"))?;
                if name.is_empty() || name.contains('\0') || environment.contains_key(name) {
                    return Err(AppError::usage(
                        "environment has an empty or duplicate name",
                    ));
                }
                environment.insert(name.to_owned(), selected.to_owned());
            }
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    let paths = Paths::new(&state_dir).configured()?;
    let kind = kind.ok_or_else(|| AppError::usage("--kind is required"))?;
    let max_runtime = runtime_limit::resolve(&paths, &kind, max_runtime)?;
    Ok((
        paths,
        SubmitRequest {
            run_id: run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
            kind,
            label: label.ok_or_else(|| AppError::usage("--label is required"))?,
            agent,
            repository_id: repository_id
                .ok_or_else(|| AppError::usage("--repository-id is required"))?,
            repository: repository.ok_or_else(|| AppError::usage("--repository is required"))?,
            worktree_id: worktree_id.ok_or_else(|| AppError::usage("--worktree-id is required"))?,
            checkout: checkout.ok_or_else(|| AppError::usage("--checkout is required"))?,
            branch: branch.ok_or_else(|| AppError::usage("--branch is required"))?,
            head_sha,
            resources,
            gate_run_id,
            publication_adapter,
            publication_request,
            caller_pid: caller_pid.ok_or_else(|| AppError::usage("--caller-pid is required"))?,
            command,
            environment,
            local_image,
            max_runtime,
        },
    ))
}

fn parse_phase(arguments: &[String]) -> Result<(Paths, PhaseRequest)> {
    let mut state_dir = None;
    let mut run_id = None;
    let mut worker_pid = None;
    let mut worker_start_token = None;
    let mut checkout = None;
    let mut head_sha = None;
    let mut new_head_sha = None;
    let mut phase = None;
    let mut gate_exit_status = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir"
            | "--run-id"
            | "--worker-pid"
            | "--worker-start-token"
            | "--checkout"
            | "--head"
            | "--new-head"
            | "--phase"
            | "--gate-exit-status" => option_value(arguments, &mut index, &option)?,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--run-id" => run_id = Some(value),
            "--worker-pid" => {
                worker_pid = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                        .ok_or_else(|| {
                            AppError::usage("--worker-pid must be a positive integer")
                        })?,
                );
            }
            "--worker-start-token" => worker_start_token = Some(value),
            "--checkout" => checkout = Some(PathBuf::from(value)),
            "--head" => head_sha = Some(value),
            "--new-head" => new_head_sha = Some(value),
            "--phase" => phase = Some(value),
            "--gate-exit-status" => {
                gate_exit_status = Some(
                    value
                        .parse::<i64>()
                        .map_err(|_| AppError::usage("--gate-exit-status must be an integer"))?,
                );
            }
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        PhaseRequest {
            run_id: run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
            worker_pid: worker_pid.ok_or_else(|| AppError::usage("--worker-pid is required"))?,
            worker_start_token: worker_start_token
                .filter(|value| !value.is_empty())
                .ok_or_else(|| AppError::usage("--worker-start-token is required"))?,
            checkout: checkout.ok_or_else(|| AppError::usage("--checkout is required"))?,
            head_sha: head_sha.ok_or_else(|| AppError::usage("--head is required"))?,
            new_head_sha,
            phase: phase.ok_or_else(|| AppError::usage("--phase is required"))?,
            gate_exit_status,
        },
    ))
}

fn parse_reuse(arguments: &[String]) -> Result<(Paths, ReuseRequest)> {
    let mut state_dir = None;
    let mut run_id = None;
    let mut worker_pid = None;
    let mut worker_start_token = None;
    let mut checkout = None;
    let mut head_sha = None;
    let mut image_id = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir"
            | "--run-id"
            | "--worker-pid"
            | "--worker-start-token"
            | "--checkout"
            | "--head"
            | "--image-id" => option_value(arguments, &mut index, &option)?,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--run-id" => run_id = Some(value),
            "--worker-pid" => {
                worker_pid = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                        .ok_or_else(|| {
                            AppError::usage("--worker-pid must be a positive integer")
                        })?,
                );
            }
            "--worker-start-token" => worker_start_token = Some(value),
            "--checkout" => checkout = Some(PathBuf::from(value)),
            "--head" => head_sha = Some(value),
            "--image-id" => image_id = Some(value),
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        ReuseRequest {
            run_id: run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
            worker_pid: worker_pid.ok_or_else(|| AppError::usage("--worker-pid is required"))?,
            worker_start_token: worker_start_token
                .filter(|value| !value.is_empty())
                .ok_or_else(|| AppError::usage("--worker-start-token is required"))?,
            checkout: checkout.ok_or_else(|| AppError::usage("--checkout is required"))?,
            head_sha: head_sha.ok_or_else(|| AppError::usage("--head is required"))?,
            image_id,
        },
    ))
}

#[derive(Default)]
struct BatchArgs {
    state_dir: Option<PathBuf>,
    run_id: Option<String>,
    worker_pid: Option<u32>,
    worker_start_token: Option<String>,
    checkout: Option<PathBuf>,
    head_sha: Option<String>,
    members_json: Option<String>,
    screened_json: Option<String>,
    target_branch: Option<String>,
    max_batch_size: Option<u64>,
    step_json: Option<String>,
    slice_head: Option<String>,
    member_run_id: Option<String>,
    phase: Option<String>,
    new_head_sha: Option<String>,
    gate_exit_status: Option<i64>,
    exit_status: Option<i64>,
    failure_reason: Option<String>,
    image_id: Option<String>,
    crash_after_commit: bool,
}

fn parse_batch_args(arguments: &[String], allowed: &[&str]) -> Result<(Paths, BatchArgs)> {
    let mut parsed = BatchArgs::default();
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let is_common = matches!(
            option.as_str(),
            "--state-dir"
                | "--run-id"
                | "--worker-pid"
                | "--worker-start-token"
                | "--checkout"
                | "--head"
        );
        if !is_common && !allowed.contains(&option.as_str()) {
            return Err(AppError::usage(format!("unknown option: {option}")));
        }
        let value = option_value(arguments, &mut index, &option)?;
        match option.as_str() {
            "--state-dir" => parsed.state_dir = Some(PathBuf::from(value)),
            "--run-id" => parsed.run_id = Some(value),
            "--worker-pid" => {
                parsed.worker_pid = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                        .ok_or_else(|| {
                            AppError::usage("--worker-pid must be a positive integer")
                        })?,
                );
            }
            "--worker-start-token" => parsed.worker_start_token = Some(value),
            "--checkout" => parsed.checkout = Some(PathBuf::from(value)),
            "--head" => parsed.head_sha = Some(value),
            "--members-json" => parsed.members_json = Some(value),
            "--screened-json" => parsed.screened_json = Some(value),
            "--target-branch" => parsed.target_branch = Some(value),
            "--max-batch-size" => {
                parsed.max_batch_size = Some(
                    value
                        .parse::<u64>()
                        .ok()
                        .filter(|limit| *limit > 0)
                        .ok_or_else(|| {
                            AppError::usage("--max-batch-size must be a positive integer")
                        })?,
                );
            }
            "--step-json" => parsed.step_json = Some(value),
            "--slice-head" => parsed.slice_head = Some(value),
            "--member-run-id" => parsed.member_run_id = Some(value),
            "--phase" => parsed.phase = Some(value),
            "--new-head" => parsed.new_head_sha = Some(value),
            "--gate-exit-status" => {
                parsed.gate_exit_status = Some(
                    value
                        .parse::<i64>()
                        .map_err(|_| AppError::usage("--gate-exit-status must be an integer"))?,
                );
            }
            "--exit-status" => {
                parsed.exit_status = Some(
                    value
                        .parse::<i64>()
                        .map_err(|_| AppError::usage("--exit-status must be an integer"))?,
                );
            }
            "--failure-reason" => parsed.failure_reason = Some(value),
            "--image-id" => parsed.image_id = Some(value),
            "--crash-after" => {
                if !cfg!(debug_assertions) {
                    return Err(AppError::usage("unknown option: --crash-after"));
                }
                if value != "finish-commit" {
                    return Err(AppError::usage("unknown batch finish crash point"));
                }
                parsed.crash_after_commit = true;
            }
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = parsed
        .state_dir
        .clone()
        .ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((Paths::new(&state_dir).configured()?, parsed))
}

fn require_batch_identity(args: &BatchArgs) -> Result<(String, u32, String, PathBuf, String)> {
    Ok((
        args.run_id
            .clone()
            .ok_or_else(|| AppError::usage("--run-id is required"))?,
        args.worker_pid
            .ok_or_else(|| AppError::usage("--worker-pid is required"))?,
        args.worker_start_token
            .clone()
            .filter(|value| !value.is_empty())
            .ok_or_else(|| AppError::usage("--worker-start-token is required"))?,
        args.checkout
            .clone()
            .ok_or_else(|| AppError::usage("--checkout is required"))?,
        args.head_sha
            .clone()
            .ok_or_else(|| AppError::usage("--head is required"))?,
    ))
}

fn parse_claim_batch(arguments: &[String]) -> Result<(Paths, BatchClaimRequest)> {
    let (paths, args) = parse_batch_args(
        arguments,
        &[
            "--members-json",
            "--target-branch",
            "--max-batch-size",
            "--screened-json",
        ],
    )?;
    let (run_id, worker_pid, worker_start_token, checkout, head_sha) =
        require_batch_identity(&args)?;
    let raw_members = args
        .members_json
        .ok_or_else(|| AppError::usage("--members-json is required"))?;
    let member_run_ids: Vec<String> = serde_json::from_str(&raw_members)
        .map_err(|_| AppError::usage("--members-json must be a JSON string array"))?;
    Ok((
        paths,
        BatchClaimRequest {
            run_id,
            worker_pid,
            worker_start_token,
            checkout,
            head_sha,
            member_run_ids,
            screened: args
                .screened_json
                .as_deref()
                .map(batch_wait::parse_screened)
                .transpose()?
                .unwrap_or_default(),
            target_branch: args.target_branch,
            max_batch_size: args.max_batch_size,
        },
    ))
}

fn parse_batch_step(arguments: &[String]) -> Result<(Paths, BatchStepRequest)> {
    let (paths, args) = parse_batch_args(arguments, &["--step-json"])?;
    let (run_id, worker_pid, worker_start_token, checkout, head_sha) =
        require_batch_identity(&args)?;
    let raw_step = args
        .step_json
        .ok_or_else(|| AppError::usage("--step-json is required"))?;
    let payload = BatchStepPayload::from_json_str(&raw_step)?;
    Ok((
        paths,
        BatchStepRequest {
            identity: BatchStatusRequest {
                run_id,
                worker_pid,
                worker_start_token,
                checkout,
                head_sha,
            },
            payload,
        },
    ))
}

fn parse_batch_status(arguments: &[String]) -> Result<(Paths, BatchStatusRequest)> {
    let (paths, args) = parse_batch_args(arguments, &[])?;
    let (run_id, worker_pid, worker_start_token, checkout, head_sha) =
        require_batch_identity(&args)?;
    Ok((
        paths,
        BatchStatusRequest {
            run_id,
            worker_pid,
            worker_start_token,
            checkout,
            head_sha,
        },
    ))
}

fn parse_batch_slice(arguments: &[String]) -> Result<(Paths, BatchSliceRequest)> {
    let (paths, args) = parse_batch_args(arguments, &["--members-json", "--slice-head"])?;
    let (run_id, worker_pid, worker_start_token, checkout, head_sha) =
        require_batch_identity(&args)?;
    let member_run_ids = serde_json::from_str(
        &args
            .members_json
            .ok_or_else(|| AppError::usage("--members-json is required"))?,
    )
    .map_err(|_| AppError::usage("--members-json must be a JSON string array"))?;
    let gating_head_sha = args
        .slice_head
        .ok_or_else(|| AppError::usage("--slice-head is required"))?;
    Ok((
        paths,
        BatchSliceRequest {
            identity: BatchStatusRequest {
                run_id,
                worker_pid,
                worker_start_token,
                checkout,
                head_sha,
            },
            gating_head_sha,
            member_run_ids,
        },
    ))
}

fn parse_batch_phase(arguments: &[String]) -> Result<(Paths, BatchMemberPhaseRequest)> {
    let (paths, args) = parse_batch_args(
        arguments,
        &[
            "--member-run-id",
            "--phase",
            "--new-head",
            "--gate-exit-status",
        ],
    )?;
    let (run_id, worker_pid, worker_start_token, checkout, head_sha) =
        require_batch_identity(&args)?;
    Ok((
        paths,
        BatchMemberPhaseRequest {
            run_id,
            worker_pid,
            worker_start_token,
            checkout,
            head_sha,
            member_run_id: args
                .member_run_id
                .ok_or_else(|| AppError::usage("--member-run-id is required"))?,
            phase: args
                .phase
                .ok_or_else(|| AppError::usage("--phase is required"))?,
            new_head_sha: args.new_head_sha,
            gate_exit_status: args.gate_exit_status,
        },
    ))
}

fn parse_batch_reuse(arguments: &[String]) -> Result<(Paths, BatchMemberReuseRequest)> {
    let (paths, args) = parse_batch_args(arguments, &["--member-run-id", "--image-id"])?;
    let (run_id, worker_pid, worker_start_token, checkout, head_sha) =
        require_batch_identity(&args)?;
    Ok((
        paths,
        BatchMemberReuseRequest {
            run_id,
            worker_pid,
            worker_start_token,
            checkout,
            head_sha,
            member_run_id: args
                .member_run_id
                .ok_or_else(|| AppError::usage("--member-run-id is required"))?,
            image_id: args.image_id,
        },
    ))
}

fn parse_batch_finish(arguments: &[String]) -> Result<(Paths, BatchMemberFinishRequest, bool)> {
    let (paths, args) = parse_batch_args(
        arguments,
        &[
            "--member-run-id",
            "--exit-status",
            "--failure-reason",
            "--gate-exit-status",
            "--crash-after",
        ],
    )?;
    let (run_id, worker_pid, worker_start_token, checkout, head_sha) =
        require_batch_identity(&args)?;
    Ok((
        paths,
        BatchMemberFinishRequest {
            run_id,
            worker_pid,
            worker_start_token,
            checkout,
            head_sha,
            member_run_id: args
                .member_run_id
                .ok_or_else(|| AppError::usage("--member-run-id is required"))?,
            exit_status: args
                .exit_status
                .ok_or_else(|| AppError::usage("--exit-status is required"))?,
            failure_reason: args.failure_reason,
            gate_exit_status: args.gate_exit_status,
        },
        args.crash_after_commit,
    ))
}

fn parse_admission(arguments: &[String]) -> Result<(Paths, AdmissionRequest)> {
    let mut state_dir = None;
    let mut run_id = None;
    let mut kind = None;
    let mut worker_pid = None;
    let mut worker_start_token = None;
    let mut checkout = None;
    let mut head_sha = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir"
            | "--run-id"
            | "--kind"
            | "--worker-pid"
            | "--worker-start-token"
            | "--checkout"
            | "--head" => option_value(arguments, &mut index, &option)?,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--run-id" => run_id = Some(value),
            "--kind" => kind = Some(value),
            "--worker-pid" => {
                worker_pid = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                        .ok_or_else(|| {
                            AppError::usage("--worker-pid must be a positive integer")
                        })?,
                );
            }
            "--worker-start-token" => worker_start_token = Some(value),
            "--checkout" => checkout = Some(PathBuf::from(value)),
            "--head" => head_sha = Some(value),
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        AdmissionRequest {
            run_id: run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
            kind: kind.ok_or_else(|| AppError::usage("--kind is required"))?,
            worker_pid: worker_pid.ok_or_else(|| AppError::usage("--worker-pid is required"))?,
            worker_start_token: worker_start_token
                .filter(|value| !value.is_empty())
                .ok_or_else(|| AppError::usage("--worker-start-token is required"))?,
            checkout: checkout.ok_or_else(|| AppError::usage("--checkout is required"))?,
            head_sha: head_sha.ok_or_else(|| AppError::usage("--head is required"))?,
        },
    ))
}

fn parse_land_result(arguments: &[String]) -> Result<(Paths, LandResultRequest)> {
    let mut state_dir = None;
    let mut run_id = None;
    let mut worker_pid = None;
    let mut worker_start_token = None;
    let mut exit_status = None;
    let mut failure_reason = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir"
            | "--run-id"
            | "--worker-pid"
            | "--worker-start-token"
            | "--exit-status"
            | "--failure-reason" => option_value(arguments, &mut index, &option)?,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--run-id" => run_id = Some(value),
            "--worker-pid" => {
                worker_pid = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                        .ok_or_else(|| {
                            AppError::usage("--worker-pid must be a positive integer")
                        })?,
                );
            }
            "--worker-start-token" => worker_start_token = Some(value),
            "--exit-status" => {
                exit_status = Some(
                    value
                        .parse::<i64>()
                        .map_err(|_| AppError::usage("--exit-status must be an integer"))?,
                );
            }
            "--failure-reason" => failure_reason = Some(value),
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        LandResultRequest {
            run_id: run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
            worker_pid: worker_pid.ok_or_else(|| AppError::usage("--worker-pid is required"))?,
            worker_start_token: worker_start_token
                .filter(|value| !value.is_empty())
                .ok_or_else(|| AppError::usage("--worker-start-token is required"))?,
            exit_status: exit_status.ok_or_else(|| AppError::usage("--exit-status is required"))?,
            failure_reason,
        },
    ))
}

fn parse_child_lease_request(arguments: &[String]) -> Result<(Paths, ChildLeaseRequest)> {
    let mut state_dir = None;
    let mut lease_id = None;
    let mut run_id = None;
    let mut requested = None;
    let mut minimum = None;
    let mut owner_pid = None;
    let mut owner_start_token = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir"
            | "--lease-id"
            | "--run-id"
            | "--requested"
            | "--minimum"
            | "--owner-pid"
            | "--owner-start-token" => option_value(arguments, &mut index, &option)?,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--lease-id" => lease_id = Some(value),
            "--run-id" => run_id = Some(value),
            "--requested" => {
                requested = Some(
                    value
                        .parse::<u64>()
                        .ok()
                        .filter(|units| *units > 0 && *units <= i64::MAX as u64)
                        .ok_or_else(|| AppError::usage("--requested must be a positive integer"))?,
                );
            }
            "--minimum" => {
                minimum = Some(
                    value
                        .parse::<u64>()
                        .ok()
                        .filter(|units| *units > 0 && *units <= i64::MAX as u64)
                        .ok_or_else(|| AppError::usage("--minimum must be a positive integer"))?,
                );
            }
            "--owner-pid" => {
                owner_pid = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                        .ok_or_else(|| AppError::usage("--owner-pid must be a positive integer"))?,
                );
            }
            "--owner-start-token" => owner_start_token = Some(value),
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        ChildLeaseRequest {
            lease_id: lease_id.ok_or_else(|| AppError::usage("--lease-id is required"))?,
            run_id: run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
            requested: requested.ok_or_else(|| AppError::usage("--requested is required"))?,
            minimum: minimum.ok_or_else(|| AppError::usage("--minimum is required"))?,
            owner_pid: owner_pid.ok_or_else(|| AppError::usage("--owner-pid is required"))?,
            owner_start_token: owner_start_token
                .filter(|value| !value.is_empty())
                .ok_or_else(|| AppError::usage("--owner-start-token is required"))?,
        },
    ))
}

fn parse_overflow_stage(arguments: &[String]) -> Result<(Paths, OverflowStageRequest)> {
    let mut state_dir = None;
    let mut run_id = None;
    let mut stage = None;
    let mut shape = None;
    let mut exit_status = None;
    let mut owner_pid = None;
    let mut owner_start_token = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir"
            | "--run-id"
            | "--stage"
            | "--shape"
            | "--owner-pid"
            | "--owner-start-token"
            | "--exit-status" => option_value(arguments, &mut index, &option)?,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--run-id" => run_id = Some(value),
            "--stage" => stage = Some(value),
            "--shape" => {
                if !crate::resources::name_valid(&value) {
                    return Err(AppError::new(
                        "broker-overflow-stage-invalid",
                        format!("overflow placement shape {value} is invalid"),
                    ));
                }
                shape = Some(value);
            }
            "--exit-status" => {
                exit_status = Some(
                    value
                        .parse::<i64>()
                        .ok()
                        .filter(|v| (0..=255).contains(v))
                        .ok_or_else(|| AppError::usage("--exit-status must be from 0 to 255"))?,
                )
            }
            "--owner-pid" => {
                owner_pid = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                        .ok_or_else(|| AppError::usage("--owner-pid must be a positive integer"))?,
                );
            }
            "--owner-start-token" => owner_start_token = Some(value),
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        OverflowStageRequest {
            run_id: run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
            shape,
            exit_status,
            stage: stage.ok_or_else(|| AppError::usage("--stage is required"))?,
            owner_pid: owner_pid.ok_or_else(|| AppError::usage("--owner-pid is required"))?,
            owner_start_token: owner_start_token
                .filter(|value| !value.is_empty())
                .ok_or_else(|| AppError::usage("--owner-start-token is required"))?,
        },
    ))
}

fn parse_local_image_stage(
    arguments: &[String],
) -> Result<(Paths, local_image::LocalImageStageRequest)> {
    let mut state_dir = None;
    let mut run_id = None;
    let mut stage = None;
    let mut owner_pid = None;
    let mut owner_start_token = None;
    let mut image_id = None;
    let mut step = None;
    let mut detail = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir"
            | "--run-id"
            | "--stage"
            | "--owner-pid"
            | "--owner-start-token"
            | "--image-id"
            | "--step"
            | "--detail" => option_value(arguments, &mut index, &option)?,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--run-id" => run_id = Some(value),
            "--stage" => stage = Some(value),
            "--owner-pid" => {
                owner_pid = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                        .ok_or_else(|| AppError::usage("--owner-pid must be a positive integer"))?,
                );
            }
            "--owner-start-token" => owner_start_token = Some(value),
            "--image-id" => image_id = Some(value),
            "--step" => step = Some(value),
            "--detail" => detail = Some(value),
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        local_image::LocalImageStageRequest {
            run_id: run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
            stage: stage.ok_or_else(|| AppError::usage("--stage is required"))?,
            owner_pid: owner_pid.ok_or_else(|| AppError::usage("--owner-pid is required"))?,
            owner_start_token: owner_start_token
                .filter(|value| !value.is_empty())
                .ok_or_else(|| AppError::usage("--owner-start-token is required"))?,
            image_id,
            step,
            detail,
        },
    ))
}

fn parse_child_lease_owner(arguments: &[String]) -> Result<(Paths, ChildLeaseOwnerRequest)> {
    let mut state_dir = None;
    let mut lease_id = None;
    let mut owner_pid = None;
    let mut owner_start_token = None;
    let mut index = 0;
    while index < arguments.len() {
        let option = arguments[index].clone();
        let value = match option.as_str() {
            "--state-dir" | "--lease-id" | "--owner-pid" | "--owner-start-token" => {
                option_value(arguments, &mut index, &option)?
            }
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        };
        match option.as_str() {
            "--state-dir" => state_dir = Some(PathBuf::from(value)),
            "--lease-id" => lease_id = Some(value),
            "--owner-pid" => {
                owner_pid = Some(
                    value
                        .parse::<u32>()
                        .ok()
                        .filter(|pid| *pid > 0)
                        .ok_or_else(|| AppError::usage("--owner-pid must be a positive integer"))?,
                );
            }
            "--owner-start-token" => owner_start_token = Some(value),
            _ => unreachable!(),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        ChildLeaseOwnerRequest {
            lease_id: lease_id.ok_or_else(|| AppError::usage("--lease-id is required"))?,
            owner_pid: owner_pid.ok_or_else(|| AppError::usage("--owner-pid is required"))?,
            owner_start_token: owner_start_token
                .filter(|value| !value.is_empty())
                .ok_or_else(|| AppError::usage("--owner-start-token is required"))?,
        },
    ))
}

fn parse_child_lease_id(arguments: &[String]) -> Result<(Paths, String)> {
    let mut state_dir = None;
    let mut lease_id = None;
    let mut index = 0;
    while index < arguments.len() {
        match arguments[index].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(option_value(
                    arguments,
                    &mut index,
                    "--state-dir",
                )?));
            }
            "--lease-id" => {
                lease_id = Some(option_value(arguments, &mut index, "--lease-id")?);
            }
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        lease_id.ok_or_else(|| AppError::usage("--lease-id is required"))?,
    ))
}

fn parse_child_lease_list(arguments: &[String]) -> Result<(Paths, Option<String>, bool)> {
    let mut state_dir = None;
    let mut run_id = None;
    let mut include_terminal = false;
    let mut index = 0;
    while index < arguments.len() {
        match arguments[index].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(option_value(
                    arguments,
                    &mut index,
                    "--state-dir",
                )?));
            }
            "--run-id" => {
                run_id = Some(option_value(arguments, &mut index, "--run-id")?);
            }
            "--include-terminal" => include_terminal = true,
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        run_id,
        include_terminal,
    ))
}

/// Parse `wait` arguments. A broker that has `wait` refuses bad ones as `broker-wait-invalid`,
/// so a client never mistakes them for the `broker-command-invalid` of a broker without it.
fn parse_wait(arguments: &[String]) -> Result<(Paths, store::WaitRequest)> {
    parse_wait_arguments(arguments).map_err(|error| {
        if error.code == "broker-command-invalid" {
            AppError {
                code: "broker-wait-invalid",
                ..error
            }
        } else {
            error
        }
    })
}

fn parse_wait_arguments(arguments: &[String]) -> Result<(Paths, store::WaitRequest)> {
    let mut state_dir = None;
    let mut run_id = None;
    let mut status = None;
    let mut attempts = None;
    let mut log_offset = None;
    let mut index = 0;
    while index < arguments.len() {
        match arguments[index].as_str() {
            "--state-dir" => {
                state_dir = Some(PathBuf::from(option_value(
                    arguments,
                    &mut index,
                    "--state-dir",
                )?));
            }
            "--run-id" => run_id = Some(option_value(arguments, &mut index, "--run-id")?),
            "--status" => status = Some(option_value(arguments, &mut index, "--status")?),
            "--attempts" => {
                let value = option_value(arguments, &mut index, "--attempts")?;
                attempts = Some(
                    value
                        .parse::<u64>()
                        .ok()
                        .filter(|attempts| *attempts > 0)
                        .ok_or_else(|| AppError::usage("--attempts must be a positive integer"))?,
                );
            }
            "--log-offset" => {
                let value = option_value(arguments, &mut index, "--log-offset")?;
                log_offset =
                    Some(value.parse::<u64>().map_err(|_| {
                        AppError::usage("--log-offset must be a non-negative integer")
                    })?);
            }
            option => return Err(AppError::usage(format!("unknown option: {option}"))),
        }
        index += 1;
    }
    let state_dir = state_dir.ok_or_else(|| AppError::usage("--state-dir is required"))?;
    Ok((
        Paths::new(&state_dir).configured()?,
        store::WaitRequest {
            run_id: run_id.ok_or_else(|| AppError::usage("--run-id is required"))?,
            seen_status: status.ok_or_else(|| AppError::usage("--status is required"))?,
            seen_attempts: attempts.ok_or_else(|| AppError::usage("--attempts is required"))?,
            log_offset,
        },
    ))
}

fn emit_json(value: &Value) -> Result<()> {
    println!(
        "{}",
        serde_json::to_string(value).map_err(|error| {
            AppError::new(
                "broker-json-encoding-failed",
                format!("cannot encode command result: {error}"),
            )
        })?
    );
    Ok(())
}

pub(crate) enum CommandTransport {
    Process,
    Socket,
}

fn phase_callback(
    transport: CommandTransport,
    mut callback: impl FnMut() -> Result<Value>,
) -> Result<Value> {
    loop {
        match callback() {
            Err(error) if error.code == "broker-claim-sample-pending" => {
                if matches!(transport, CommandTransport::Socket) {
                    // Released clients already fall back to the native subprocess on
                    // this wire response. A blocking socket handler would prevent the
                    // serving thread from taking the measurement it is waiting for.
                    return Err(AppError::new(
                        "broker-wire-unsupported",
                        "this phase checkpoint waits through the native subprocess transport",
                    ));
                }
                // The subprocess holds no transaction while the serving owner samples.
                // Reopening the callback also revalidates ownership and cancellation.
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            result => return result,
        }
    }
}

pub(crate) fn dispatch_command(
    command: &str,
    rest: &[String],
    transport: CommandTransport,
) -> Result<Value> {
    match command {
        "drain" => {
            let (state_dir, drain_id, reason, cancel_queued) = parse_drain(rest)?;
            if cancel_queued && matches!(transport, CommandTransport::Socket) {
                return Err(AppError::new(
                    "broker-drain-subprocess-required",
                    "drain --cancel-queued can return more IDs than fit in a socket frame; \
                     invoke agcoord-broker directly with the same arguments",
                ));
            }
            store::begin_drain(&state_dir, &drain_id, reason.as_deref(), cancel_queued)
        }
        "drain-status" => store::drain_status(&parse_state_only(rest)?),
        "resume" => {
            let (state_dir, drain_id) = parse_resume(rest)?;
            store::resume(&state_dir, &drain_id)
        }
        "submit" => {
            let (paths, request) = parse_submit(rest)?;
            store::submit(&paths, &request)
        }
        "snapshot" => {
            let (state_dir, filter) = parse_snapshot(rest)?;
            let paths = Paths::new(&state_dir).configured()?;
            store::snapshot(&paths, &filter)
        }
        "allocation-history" => {
            if matches!(transport, CommandTransport::Socket) {
                return Err(AppError::new(
                    "broker-wire-unsupported",
                    "read allocation history through the subprocess transport",
                ));
            }
            let (remaining, state_dir) = take_option(rest, "--state-dir")?;
            let seconds = match remaining.as_slice() {
                [] => allocation_history::DEFAULT_WINDOW,
                [flag, value] if flag == "--seconds" => value
                    .parse::<i64>()
                    .map_err(|_| AppError::usage("history seconds must be an integer"))?,
                _ => {
                    return Err(AppError::usage(
                        "allocation-history accepts only --state-dir and --seconds",
                    ));
                }
            };
            allocation_history::read(
                &Paths::new(&PathBuf::from(state_dir)).configured()?,
                seconds,
            )
        }
        "inspect" => {
            let include_starting = rest
                .last()
                .is_some_and(|value| value == "--include-starting");
            let state_arguments = if include_starting {
                &rest[..rest.len() - 1]
            } else {
                rest
            };
            let paths = Paths::new(&parse_state_only(state_arguments)?).configured()?;
            store::inspect(&paths, include_starting)
        }
        "status" => {
            let (paths, run_id, _, _) = parse_run_selector(rest, false)?;
            store::status(&paths, &run_id)
        }
        "log" => {
            let (paths, run_id, offset, limit) = parse_log(rest)?;
            store::log(&paths, &run_id, offset, limit)
        }
        "cancel" => {
            let (paths, run_id, reason, crash_after) = parse_run_selector(rest, true)?;
            store::cancel(&paths, &run_id, reason.as_deref(), crash_after)
        }
        "promote" => {
            let (paths, run_id, _, _) = parse_run_selector(rest, false)?;
            store::promote(&paths, &run_id)
        }
        "clear" => {
            let paths = Paths::new(&parse_state_only(rest)?).configured()?;
            store::clear(&paths)
        }
        "pool-reset" => {
            let (paths, pool) = parse_pool_reset(rest)?;
            store::reset_pool(&paths, &pool)
        }
        "host-recover-status" => {
            let paths = Paths::new(&parse_state_only(rest)?).configured()?;
            recovery::status(&paths)
        }
        "host-recover-proof" => {
            let (rest, id) = take_option(rest, "--recovery-id")?;
            let (paths, request) = parse_submit(&rest)?;
            recovery::submit_proof(&paths, &id, &request)
        }
        "host-recover-complete" => {
            let (rest, id) = take_option(rest, "--recovery-id")?;
            let paths = Paths::new(&parse_state_only(&rest)?).configured()?;
            recovery::complete(&paths, &id)
        }
        "host-recover-park" => {
            let (rest, id) = take_option(rest, "--recovery-id")?;
            let (rest, reason) = take_option(&rest, "--reason")?;
            let paths = Paths::new(&parse_state_only(&rest)?).configured()?;
            recovery::park(&paths, &id, &reason)
        }
        "host-drain-check" => host::drain_check(&parse_state_only(rest)?),
        "verify" => {
            let (paths, request) = parse_admission(rest)?;
            store::verify_admission(&paths, &request)
        }
        "phase" => {
            let (paths, request) = parse_phase(rest)?;
            phase_callback(transport, || store::advance_land_phase(&paths, &request))
        }
        "reuse-gate" => {
            let (paths, request) = parse_reuse(rest)?;
            store::reuse_gate(&paths, &request)
        }
        "report" => {
            let (paths, request) = parse_land_result(rest)?;
            store::report_land_result(&paths, &request)
        }
        "claim-batch" => {
            let (paths, request) = parse_claim_batch(rest)?;
            store::claim_batch(&paths, &request)
        }
        "record-batch-step" => {
            let (paths, request) = parse_batch_step(rest)?;
            store::record_batch_step(&paths, &request)
        }
        "set-batch-slice" => {
            let (paths, request) = parse_batch_slice(rest)?;
            store::set_batch_slice(&paths, &request)
        }
        "clear-batch-slice" => {
            let (paths, request) = parse_batch_status(rest)?;
            store::clear_batch_slice(&paths, &request)
        }
        "batch-status" => {
            let (paths, request) = parse_batch_status(rest)?;
            store::batch_status(&paths, &request)
        }
        "batch-phase" => {
            let (paths, request) = parse_batch_phase(rest)?;
            phase_callback(transport, || {
                store::advance_batch_member_phase(&paths, &request)
            })
        }
        "batch-reuse-gate" => {
            let (paths, request) = parse_batch_reuse(rest)?;
            store::reuse_batch_member_gate(&paths, &request)
        }
        "batch-finish" => {
            let (paths, request, crash_after_commit) = parse_batch_finish(rest)?;
            store::finish_batch_member(
                &paths,
                &request,
                crash_after_commit,
                matches!(transport, CommandTransport::Socket),
            )
        }
        "lease-request" => {
            let (paths, request) = parse_child_lease_request(rest)?;
            store::request_child_cpu_lease(&paths, &request)
        }
        "lease-status" => {
            let (paths, lease_id) = parse_child_lease_id(rest)?;
            store::child_cpu_lease_status(&paths, &lease_id)
        }
        "lease-list" => {
            let (paths, run_id, include_terminal) = parse_child_lease_list(rest)?;
            store::child_cpu_leases(&paths, run_id.as_deref(), include_terminal)
        }
        "lease-release" => {
            let (paths, request) = parse_child_lease_owner(rest)?;
            store::finish_child_cpu_lease(&paths, &request, "released")
        }
        "lease-cancel" => {
            let (paths, request) = parse_child_lease_owner(rest)?;
            store::finish_child_cpu_lease(&paths, &request, "cancelled")
        }
        "overflow-stage" => {
            let (paths, request) = parse_overflow_stage(rest)?;
            store::report_overflow_stage(&paths, &request)
        }
        "local-image-stage" => {
            let (paths, request) = parse_local_image_stage(rest)?;
            store::report_local_image_stage(&paths, &request)
        }
        "migrate" => store::migrate(&parse_state_only(rest)?),
        "rollback" => store::rollback(&parse_state_only(rest)?),
        unknown => Err(AppError::usage(format!("unknown command: {unknown}"))),
    }
}

fn parse_host_recover_hold(arguments: &[String]) -> Result<(PathBuf, PathBuf, Option<PathBuf>)> {
    let (rest, probe) = take_option(arguments, "--probe")?;
    let mut proc_fixture = None;
    let rest = if cfg!(debug_assertions) && rest.iter().any(|argument| argument == "--proc-fixture")
    {
        let (remaining, value) = take_option(&rest, "--proc-fixture")?;
        proc_fixture = Some(PathBuf::from(value));
        remaining
    } else {
        rest
    };
    Ok((parse_state_only(&rest)?, PathBuf::from(probe), proc_fixture))
}

fn run_command(arguments: &[String]) -> Result<()> {
    match arguments {
        [argument] if argument == "--version" || argument == "-V" => {
            println!("{NAME} {VERSION} (protocol {PROTOCOL}, {BUILD})");
            Ok(())
        }
        [command, format] if command == "identity" && format == "--json" => {
            println!("{}", identity_json());
            Ok(())
        }
        [command, rest @ ..] if command == "serve" => Broker::start(parse_serve(rest)?)?.serve(),
        [command, rest @ ..] if command == "host-preflight" => {
            emit_json(&host::preflight(&parse_host_preflight(rest)?)?)
        }
        [command] if command == "host-client-preflight" => emit_json(&host::client_preflight()?),
        [command, rest @ ..] if command == "host-recover-hold" => {
            let (state_dir, probe, proc_fixture) = parse_host_recover_hold(rest)?;
            host::recover_hold(&state_dir, &probe, proc_fixture.as_deref())
        }
        [command, rest @ ..] if command == "host-drain-hold" => {
            host::drain_hold(&parse_state_only(rest)?)
        }
        // A blocking wait is a command-line command only: served over the socket it would
        // stall the broker's one serving thread.
        [command, rest @ ..] if command == "wait" => {
            let (paths, request) = parse_wait(rest)?;
            emit_json(&store::wait(&paths, &request)?)
        }
        [command] if command == "identity" => Err(AppError::usage("identity requires --json")),
        [command, rest @ ..] => {
            emit_json(&dispatch_command(command, rest, CommandTransport::Process)?)
        }
        [] => {
            print_help();
            Ok(())
        }
    }
}

fn main() -> ExitCode {
    let arguments: Vec<String> = env::args().skip(1).collect();
    if matches!(arguments.as_slice(), [argument] if argument == "--help" || argument == "-h") {
        print_help();
        return ExitCode::SUCCESS;
    }
    match run_command(&arguments) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!(
                "{}",
                serde_json::to_string(&json!({
                    "code": error.code,
                    "message": error.message,
                }))
                .unwrap()
            );
            ExitCode::from(error.exit_status)
        }
    }
}
