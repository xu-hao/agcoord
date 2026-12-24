//! The time limit of a job that runs on this machine.
//!
//! A submission records its limit: the one it names, or else the host's default for its kind.
//! The owner stops a job that reaches it through the ordinary cancellation path, so the whole
//! process group ends and every claim is released, and the row ends `failed`.  A job placed in
//! an overflow pool follows that pool's own `max_runtime` instead.

use crate::error::{AppError, Result};
use crate::store::{Paths, map_database_error, now, table_columns, with_immediate_transaction};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::Value;
use std::fs;

/// The reason of a job that was stopped at its limit on this machine.  A job stopped at its
/// pool's limit has `overflow-runtime-exceeded`.
pub const RUNTIME_EXCEEDED: &str = "runtime-exceeded";
pub const RUNTIME_EXCEEDED_EXIT: i64 = crate::overflow::RUNTIME_EXCEEDED_EXIT;
/// The longest limit a submission or a configuration may name, in seconds.
pub const LONGEST: u64 = 2_147_483_647;
pub const COLUMN: &str = "max_runtime";

/// The host's default limits in seconds, named as the sections of `agcoord.toml`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Defaults {
    /// A check.
    pub run: u64,
    /// A full gate or a land.
    pub gate: u64,
}

impl Default for Defaults {
    fn default() -> Self {
        Self {
            run: 3600,
            gate: 10_800,
        }
    }
}

/// Whether a limit is a positive number of seconds that the broker can count.
pub fn valid(seconds: u64) -> bool {
    (1..=LONGEST).contains(&seconds)
}

/// Read the `max_runtime` section of `config.json`; an absent key keeps its built-in default.
pub fn parse_defaults(section: Option<&Value>) -> Result<Defaults> {
    let invalid = |message: String| AppError::new("broker-config-invalid", message);
    let mut selected = Defaults::default();
    let Some(section) = section.filter(|section| !section.is_null()) else {
        return Ok(selected);
    };
    let object = section.as_object().ok_or_else(|| {
        invalid("broker configuration section max_runtime must be a JSON object".to_owned())
    })?;
    for (name, value) in object {
        let limit = match name.as_str() {
            "run" => &mut selected.run,
            "gate" => &mut selected.gate,
            _ => {
                return Err(invalid(format!(
                    "broker configuration max_runtime has unknown key {name}"
                )));
            }
        };
        *limit = value
            .as_u64()
            .filter(|limit| valid(*limit))
            .ok_or_else(|| {
                invalid(format!(
                    "max_runtime.{name} must be whole seconds from 1 to {LONGEST}"
                ))
            })?;
    }
    Ok(selected)
}

/// The host's default limits, from `config.json` in the state directory.
pub fn configured_defaults(paths: &Paths) -> Result<Defaults> {
    let text = match fs::read_to_string(paths.state_dir.join("config.json")) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(Defaults::default());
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
    parse_defaults(document.get(COLUMN))
}

/// The limit a submission of `kind` records: the one it names, or the host's default.  A
/// retained merge has none, because it only publishes.
pub fn resolve(paths: &Paths, kind: &str, named: Option<u64>) -> Result<Option<u64>> {
    if named.is_some() || kind == "merge" {
        return Ok(named);
    }
    let defaults = configured_defaults(paths)?;
    Ok(Some(if kind == "check" {
        defaults.run
    } else {
        defaults.gate
    }))
}

pub fn column_present(connection: &Connection, schema: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('runs', ?1) WHERE name = ?2)",
            params![schema, COLUMN],
            |row| row.get(0),
        )
        .map_err(map_database_error)
}

/// Add the nullable limit to a spool an earlier release wrote.
pub fn ensure_schema(connection: &Connection) -> Result<()> {
    if column_present(connection, "main")? {
        return Ok(());
    }
    with_immediate_transaction(connection, "max_runtime_upgrade", |connection| {
        if !table_columns(connection, "runs")?
            .iter()
            .any(|column| column == COLUMN)
        {
            connection
                .execute_batch("ALTER TABLE runs ADD COLUMN max_runtime INTEGER")
                .map_err(map_database_error)?;
        }
        Ok(())
    })
}

/// Give each live row that an earlier release accepted without a limit the host's default.
pub fn adopt_unlimited(connection: &Connection, defaults: Defaults) -> Result<()> {
    connection
        .execute(
            "UPDATE runs SET max_runtime = CASE kind WHEN 'check' THEN ?1 ELSE ?2 END
             WHERE max_runtime IS NULL AND kind != 'merge' AND status IN ('queued', 'running')",
            params![defaults.run as i64, defaults.gate as i64],
        )
        .map_err(map_database_error)?;
    Ok(())
}

/// The limit in seconds that a running job of this machine has reached at `at`, if it has.
///
/// The time counts from the job's start.  The leader of a land batch runs one gate after
/// another for all its members, so there it counts from the latest gate's start, and the
/// longest limit among the active members applies.
pub fn reached(connection: &Connection, run_id: &str, at: &str) -> Result<Option<u64>> {
    connection
        .query_row(
            "SELECT seconds FROM (
                 SELECT COALESCE(
                            (SELECT MAX(member.max_runtime)
                               FROM land_batch_members batch
                               JOIN runs member ON member.run_id = batch.member_run_id
                              WHERE batch.leader_run_id = run.run_id AND batch.active = 1),
                            run.max_runtime
                        ) AS seconds,
                        MAX(
                            run.started_at,
                            COALESCE(
                                (SELECT MAX(step.started_at)
                                   FROM land_batches batch
                                   JOIN land_batch_steps step USING (batch_id)
                                  WHERE batch.leader_run_id = run.run_id),
                                run.started_at
                            )
                        ) AS since
                   FROM runs run
                  WHERE run.run_id = ?1 AND run.status = 'running'
             )
             WHERE CAST(round((julianday(?2) - julianday(since)) * 86400000.0) AS INTEGER)
                   >= seconds * 1000",
            params![run_id, at],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .map(|limit| limit.map(|limit| limit.max(0) as u64))
        .map_err(map_database_error)
}

/// Ask a job that reached its limit to stop, and say whether it was asked.
///
/// Publication is authoritative, so a publishing land is left alone.  The leader of a batch
/// keeps the `publishing` phase of its own request while it gates other members; it is asked
/// while such a gate runs, when nothing is being published.
pub fn request_stop(connection: &Connection, run_id: &str) -> Result<bool> {
    connection
        .execute(
            "UPDATE runs SET cancel_requested = 1, cancel_requested_at = ?1, failure_reason = ?2
             WHERE run_id = ?3 AND status = 'running' AND cancel_requested = 0
               AND kind != 'merge'
               AND (phase != 'publishing' OR EXISTS (
                   SELECT 1 FROM land_batch_slices WHERE leader_run_id = ?3
               ))",
            params![now(connection)?, RUNTIME_EXCEEDED, run_id],
        )
        .map(|changed| changed > 0)
        .map_err(map_database_error)
}

/// Whether a batch leader's own request was already published when a later gate of the batch
/// was stopped.
pub fn already_published(connection: &Connection, run_id: &str) -> Result<bool> {
    connection
        .query_row(
            "SELECT EXISTS(
                 SELECT 1 FROM land_batches batch
                   JOIN land_batch_steps step USING (batch_id),
                        json_each(step.gated_member_ids_json) member
                   JOIN runs run ON run.run_id = batch.leader_run_id
                  WHERE batch.leader_run_id = ?1 AND run.phase = 'publishing'
                    AND step.outcome = 'published' AND member.value = ?1
             )",
            params![run_id],
            |row| row.get(0),
        )
        .map_err(map_database_error)
}
