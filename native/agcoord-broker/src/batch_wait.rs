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

/// Every outcome a leader may report, and the reason it records. An excluded request keeps
/// the reason that the broker staged for it.
const OUTCOMES: [(&str, Option<&str>); 6] = [
    ("excluded", None),
    ("readiness", Some(READINESS)),
    ("size", Some(SIZE)),
    ("refused", Some("fast check refused this combination")),
    ("leader-refused", Some("fast check refused the leader")),
    ("no-verdict", Some("fast check gave no verdict")),
];

/// Tells a leader which outcomes this broker records, so that a newer client can fall back.
pub fn outcomes() -> Vec<&'static str> {
    OUTCOMES.iter().map(|(name, _)| *name).collect()
}

// The path captured at admission is host configuration, never a submitter's PATH.
// A surviving worker keeps that path even if the next broker starts with another.
const SCHEMA: &str = "
    CREATE TABLE land_gate_paths (
        run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
        gate_path TEXT NOT NULL
    );
    CREATE TABLE land_batch_wait (
        run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
        leader_run_id TEXT,
        pending TEXT,
        reason TEXT
    );
    CREATE INDEX land_batch_wait_leader ON land_batch_wait(leader_run_id);
    CREATE TRIGGER clear_land_batch_wait AFTER UPDATE OF status ON runs
    WHEN OLD.kind = 'land' AND OLD.status != NEW.status
    BEGIN
        DELETE FROM land_batch_wait WHERE run_id = OLD.run_id;
        DELETE FROM land_gate_paths WHERE run_id = OLD.run_id AND NEW.status != 'running';
        -- Keep confirmed reasons after success, including an earlier matching target's
        -- decision if this leader could not confirm the target. Discard failed screens.
        UPDATE land_batch_wait SET leader_run_id = NULL, pending = NULL
          WHERE leader_run_id = OLD.run_id AND NEW.status = 'passed' AND reason IS NOT NULL;
        DELETE FROM land_batch_wait WHERE leader_run_id = OLD.run_id AND NEW.status != 'running';
    END;";

/// Protocol 5 records this schema revision by writing gate_path (even the default)
/// in the same transaction as both tables. Offline readers must not infer the
/// revision from table presence: a missing table on a current spool is corruption.
pub fn has_diagnostics(connection: &Connection) -> Result<bool> {
    Ok(crate::store::metadata(connection, "gate_path")?.is_some())
}

pub fn ensure_schema(transaction: &rusqlite::Transaction<'_>, gate_path: &str) -> Result<()> {
    // Rollback can restore earlier metadata while retaining the current tables.
    // Only install on a fresh or upgraded spool. Validate existing objects as-is.
    if !has_diagnostics(transaction)?
        && !transaction
            .table_exists(None, "land_batch_wait")
            .map_err(map_database_error)?
    {
        transaction
            .execute_batch(SCHEMA)
            .map_err(map_database_error)?;
    }
    validate_schema(transaction)?;
    transaction
        .execute_batch(
            "DELETE FROM land_batch_wait
           WHERE NOT EXISTS (SELECT 1 FROM runs WHERE run_id = land_batch_wait.run_id
                             AND kind = 'land' AND status = 'queued')
              OR (leader_run_id IS NOT NULL AND NOT EXISTS (
                   SELECT 1 FROM runs WHERE run_id = land_batch_wait.leader_run_id
                   AND kind = 'land' AND status = 'running'));
         DELETE FROM land_gate_paths WHERE NOT EXISTS (
             SELECT 1 FROM runs WHERE run_id = land_gate_paths.run_id
             AND kind = 'land' AND status = 'running');",
        )
        .map_err(map_database_error)?;
    crate::store::set_metadata(transaction, "gate_path", gate_path)
}

pub fn validate_schema(connection: &Connection) -> Result<()> {
    let valid: bool = connection
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'trigger'
                        AND name = 'clear_land_batch_wait' AND tbl_name = 'runs')
           AND (SELECT group_concat(name) FROM pragma_table_info('land_batch_wait'))
               IS 'run_id,leader_run_id,pending,reason'
           AND (SELECT group_concat(name) FROM pragma_table_info('land_gate_paths'))
               IS 'run_id,gate_path'",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    if !valid {
        return Err(AppError::new(
            "broker-schema-invalid",
            "invalid land_batch_wait schema",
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
    if run.kind != "land" || run.status != "queued" || !has_diagnostics(connection)? {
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
    let invalid = || {
        AppError::usage(format!(
            "--screened-json must map run IDs to one of {}",
            outcomes().join(", ")
        ))
    };
    let screened: BTreeMap<String, String> = serde_json::from_str(raw).map_err(|_| invalid())?;
    screened
        .into_iter()
        .map(|(id, outcome)| {
            OUTCOMES
                .iter()
                .find(|(name, _)| *name == outcome)
                .map(|(_, reason)| (id, *reason))
                .ok_or_else(invalid)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spool() -> Connection {
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch("CREATE TABLE coordinator_meta (key TEXT PRIMARY KEY, value TEXT);")
            .unwrap();
        connection
    }

    fn initialize(connection: &Connection) -> Result<()> {
        let transaction = connection
            .unchecked_transaction()
            .map_err(map_database_error)?;
        ensure_schema(&transaction, "/bin")?;
        transaction.commit().map_err(map_database_error)
    }

    #[test]
    fn failed_trigger_creation_rolls_back_the_diagnostic_table() {
        // With no runs table the trigger cannot be installed.
        let connection = spool();
        assert!(initialize(&connection).is_err());
        assert!(!connection.table_exists(None, "land_batch_wait").unwrap());
        assert!(!connection.table_exists(None, "land_gate_paths").unwrap());
    }

    #[test]
    fn failed_leader_and_startup_discard_unconfirmed_screens() {
        for restart in [false, true] {
            let connection = spool();
            connection.execute_batch(
                "CREATE TABLE runs (run_id TEXT PRIMARY KEY, status TEXT, kind TEXT);
                 INSERT INTO runs VALUES ('leader', 'running', 'land'), ('peer', 'queued', 'land');"
            ).unwrap();
            initialize(&connection).unwrap();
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
                initialize(&connection).unwrap();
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
