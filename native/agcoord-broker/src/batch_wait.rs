//! The broker knows the gate environments only at offer time. The land worker learns
//! the target branches afterwards. Stage the broker's decision until the verified leader
//! confirms which requests share its target, without keeping either environment.

use crate::error::{AppError, Result};
use crate::store::{GateEnvironmentKey, RunRecord, map_database_error};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub const SIZE: &str = "batch size reached";
pub const READINESS: &str = "merge or readiness screening failed";
pub const RESOURCES: &str = "resource envelope differs";

pub fn ensure_schema(connection: &Connection) -> Result<()> {
    const SCHEMA: &str = "
        CREATE TABLE IF NOT EXISTS land_batch_wait (
            run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
            leader_run_id TEXT NOT NULL,
            pending TEXT,
            reason TEXT
        );
        CREATE TRIGGER IF NOT EXISTS clear_land_batch_wait AFTER UPDATE OF status ON runs
        WHEN OLD.status = 'queued' AND NEW.status != 'queued' AND OLD.kind = 'land'
        BEGIN
            DELETE FROM land_batch_wait WHERE run_id = OLD.run_id;
        END;";
    connection
        .execute_batch(SCHEMA)
        .map_err(map_database_error)?;
    let mut statement = connection
        .prepare("PRAGMA table_info(land_batch_wait)")
        .map_err(map_database_error)?;
    let columns = statement
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(map_database_error)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(map_database_error)?;
    if columns != ["run_id", "leader_run_id", "pending", "reason"] {
        return Err(AppError::new(
            "broker-schema-invalid",
            "invalid land_batch_wait columns",
        ));
    }
    Ok(())
}

pub fn stage(
    connection: &Connection,
    leader: &str,
    candidate: &str,
    pending: Option<&str>,
) -> Result<()> {
    connection
        .execute(
            "INSERT INTO land_batch_wait (run_id, leader_run_id, pending) VALUES (?1, ?2, ?3)
             ON CONFLICT(run_id) DO UPDATE SET
                 leader_run_id = excluded.leader_run_id, pending = excluded.pending",
            params![candidate, leader, pending],
        )
        .map_err(map_database_error)?;
    Ok(())
}

/// These are for target lookup only. Never offer an incompatible request for merging.
pub fn exclusions(connection: &Connection, leader: &str) -> Result<Vec<Value>> {
    let mut statement = connection
        .prepare(
            "SELECT w.run_id, r.publication_request FROM land_batch_wait w
             JOIN runs r ON r.run_id = w.run_id WHERE w.leader_run_id = ?1 AND w.pending IS NOT NULL
             ORDER BY r.sequence",
        )
        .map_err(map_database_error)?;
    let mut rows = statement.query([leader]).map_err(map_database_error)?;
    let mut result = Vec::new();
    while let Some(row) = rows.next().map_err(map_database_error)? {
        let id: String = row.get(0).map_err(map_database_error)?;
        let request: String = row.get(1).map_err(map_database_error)?;
        let request: Value = serde_json::from_str(&request)
            .map_err(|_| AppError::new("broker-row-invalid", "invalid publication request"))?;
        result.push(json!({"run_id": id, "publication_request": request}));
    }
    Ok(result)
}

/// The callback can report only fixed outcomes, never free-form text or variable names.
pub fn record(
    connection: &Connection,
    leader: &str,
    candidate: &str,
    reason: Option<&str>,
) -> Result<()> {
    connection
        .execute(
            "UPDATE land_batch_wait SET reason = COALESCE(pending, ?3), pending = NULL
             WHERE run_id = ?1 AND leader_run_id = ?2",
            params![candidate, leader, reason],
        )
        .map_err(map_database_error)?;
    Ok(())
}

pub fn reason(connection: &Connection, run: &RunRecord) -> Result<Value> {
    if run.kind != "land" || run.status != "queued" {
        return Ok(Value::Null);
    }
    // A read-only client may be viewing a drained spool before the first new owner starts.
    if !connection
        .table_exists(None, "land_batch_wait")
        .map_err(map_database_error)?
    {
        return Ok(Value::Null);
    }
    let reason: Option<String> = connection
        .query_row(
            "SELECT reason FROM land_batch_wait WHERE run_id = ?1 AND reason IS NOT NULL",
            [&run.run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?;
    Ok(json!(reason))
}

// Compare the very same key as the gate digest, including declared-but-unset names.
// Keep the output single-line and bounded even for arbitrary undeclared shell keys.
pub fn environment_difference(
    leader: &GateEnvironmentKey,
    candidate: &GateEnvironmentKey,
) -> String {
    let mut names = BTreeSet::new();
    for (left, right) in [(leader, candidate), (candidate, leader)] {
        for (name, value) in &left.environment {
            if right.environment.get(name) != Some(value) {
                names.insert(name.as_str());
            }
        }
        for name in left.declared.iter().flatten() {
            if !right
                .declared
                .as_ref()
                .is_some_and(|other| other.contains(name))
            {
                names.insert(name.as_str());
            }
        }
    }
    let mut shown = Vec::new();
    for name in &names {
        if shown.len() == 16 {
            break;
        }
        if name.len() <= 64 && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') {
            shown.push(*name);
        }
    }
    if shown.len() < names.len() {
        shown.push("…");
    }
    if shown.is_empty() {
        "gate environment differs (declaration)".to_owned()
    } else {
        format!("gate environment differs ({})", shown.join(", "))
    }
}

pub fn parse_screened(raw: &str) -> Result<BTreeMap<String, Option<&'static str>>> {
    let invalid =
        || AppError::usage("--screened-json must map run IDs to excluded, readiness or size");
    let outcomes: BTreeMap<String, String> = serde_json::from_str(raw).map_err(|_| invalid())?;
    outcomes
        .into_iter()
        .map(|(id, outcome)| {
            let reason = match outcome.as_str() {
                "excluded" => None,
                "readiness" => Some(READINESS),
                "size" => Some(SIZE),
                _ => return Err(invalid()),
            };
            Ok((id, reason))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_trigger_creation_rolls_back_the_diagnostic_table() {
        // With no runs table the trigger cannot be installed.
        let connection = Connection::open_in_memory().unwrap();
        assert!(ensure_schema(&connection).is_err());
        assert!(!connection.table_exists(None, "land_batch_wait").unwrap());
    }

    #[test]
    fn failed_leader_and_startup_discard_unconfirmed_screens() {
        for restart in [false, true] {
            let connection = Connection::open_in_memory().unwrap();
            connection.execute_batch(
                "CREATE TABLE runs (run_id TEXT PRIMARY KEY, status TEXT, kind TEXT);
                 INSERT INTO runs VALUES ('leader', 'running', 'land'), ('peer', 'queued', 'land');"
            ).unwrap();
            ensure_schema(&connection).unwrap();
            let fail = || {
                connection
                    .execute(
                        "UPDATE runs SET status = 'failed' WHERE run_id = 'leader'",
                        [],
                    )
                    .unwrap()
            };
            if restart {
                // Model a stale diagnostic recovered at startup.
                fail();
            }
            stage(&connection, "leader", "peer", Some(RESOURCES)).unwrap();
            record(&connection, "leader", "peer", None).unwrap();
            stage(&connection, "leader", "peer", Some(READINESS)).unwrap();
            if restart {
                ensure_schema(&connection).unwrap();
            } else {
                fail();
            }
            let count: i64 = connection
                .query_row("SELECT count(*) FROM land_batch_wait", [], |row| row.get(0))
                .unwrap();
            assert_eq!(count, 0, "restart={restart}");
        }
    }
}
