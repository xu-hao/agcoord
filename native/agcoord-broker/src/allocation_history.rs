//! Serving-owner observations. Readers never create, prune, or append history.

use crate::error::{AppError, Result};
use crate::overflow::{Pool, live_placement_records, pool_allocations_from_records};
use crate::store::{
    Paths, active_batch_followers, load_runs_with_status, local_allocations, map_database_error,
    with_immediate_transaction,
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const RETENTION_SECONDS: i64 = 900;
pub const MAX_SAMPLES: i64 = 900;
pub const DEFAULT_WINDOW: i64 = 300;

pub fn ensure_schema(connection: &Connection) -> Result<()> {
    connection
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS allocation_history (
            sequence INTEGER PRIMARY KEY,
            captured_at INTEGER NOT NULL,
            runtimes_json TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS allocation_history_time ON allocation_history(captured_at);",
        )
        .map_err(map_database_error)
}

fn clock(paths: &Paths) -> Result<i64> {
    if cfg!(debug_assertions) {
        match std::fs::read_to_string(paths.state_dir.join("test-allocation-history-clock")) {
            Ok(value) => {
                return value.trim().parse().map_err(|_| {
                    AppError::new(
                        "broker-history-clock-invalid",
                        "invalid test allocation history clock",
                    )
                });
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(AppError::new(
                    "broker-history-clock-invalid",
                    error.to_string(),
                ));
            }
        }
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .map_err(|error| AppError::new("broker-history-clock-invalid", error.to_string()))
}

#[derive(Default)]
pub struct Recorder {
    last_attempt: Option<i64>,
    failures: u8,
    retry_at: Option<i64>,
    healthy: bool,
    clock_failed: bool,
}

impl Recorder {
    pub fn tick(
        &mut self,
        connection: &Connection,
        paths: &Paths,
        capacities: &BTreeMap<String, u64>,
        pools: &[Pool],
    ) {
        let at = match clock(paths) {
            Ok(at) => at,
            Err(error) => {
                if !self.clock_failed {
                    eprintln!("allocation history clock unavailable: {error}");
                }
                self.clock_failed = true;
                return;
            }
        };
        self.clock_failed = false;
        if self.last_attempt == Some(at)
            || self
                .retry_at
                .is_some_and(|retry| at < retry && self.last_attempt.is_none_or(|last| at >= last))
        {
            return;
        }
        self.last_attempt = Some(at);
        // History is auxiliary: never spend the scheduler's spool-lock wait budget.
        // Restore the anchor's normal bound even when this transaction fails.
        let outcome = connection
            .busy_timeout(Duration::ZERO)
            .map_err(map_database_error)
            .and_then(|()| record(connection, at, capacities, pools));
        let restored = connection
            .busy_timeout(paths.busy_bound())
            .map_err(map_database_error);
        match outcome.and(restored) {
            Ok(()) => {
                self.failures = 0;
                self.retry_at = None;
                if !self.healthy {
                    self.healthy = match std::fs::remove_file(
                        paths.state_dir.join("allocation-history-incident.json"),
                    ) {
                        Ok(()) => true,
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
                        Err(error) => {
                            eprintln!("cannot clear allocation history incident: {error}");
                            false
                        }
                    };
                }
            }
            Err(error) => {
                self.healthy = false;
                self.failures = self.failures.saturating_add(1);
                let parked = self.failures >= 3;
                let retry = at + if parked { 60 } else { 1 };
                self.retry_at = Some(retry);
                eprintln!(
                    "allocation history {}: {error}; next attempt at {retry}",
                    if parked { "parked" } else { "retrying" }
                );
                let incident = json!({"state": if parked { "parked" } else { "retrying" },
                    "message": error.to_string(), "failed_at": at, "retry_at": retry});
                if let Err(error) = write_incident(paths, &incident) {
                    eprintln!("cannot persist allocation history incident: {error}");
                }
            }
        }
        // Recording is auxiliary: a failure never stops admission or cleanup.
    }
}

fn write_incident(paths: &Paths, value: &Value) -> std::io::Result<()> {
    let temporary = paths.state_dir.join("allocation-history-incident.next");
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&temporary)?;
    file.write_all(value.to_string().as_bytes())?;
    std::fs::rename(
        temporary,
        paths.state_dir.join("allocation-history-incident.json"),
    )
}

fn record(
    connection: &Connection,
    at: i64,
    capacities: &BTreeMap<String, u64>,
    pools: &[Pool],
) -> Result<()> {
    with_immediate_transaction(connection, "allocation_history_record", |connection| {
        let active = load_runs_with_status(connection, "running")?;
        let records = live_placement_records(connection)?;
        let placed = records
            .iter()
            .map(|(id, record)| (id.clone(), record.pool.clone()))
            .collect();
        let followers = active_batch_followers(connection)?;
        let local = local_allocations(&active, &placed, &followers);
        let observation = |capacity: &BTreeMap<String, u64>, used: &BTreeMap<String, u64>| {
            let allocations: BTreeMap<_, _> = capacity
                .keys()
                .map(|name| (name, used.get(name).copied().unwrap_or(0)))
                .collect();
            json!({"capacities": capacity, "allocations": allocations})
        };
        let mut runtimes = serde_json::Map::new();
        runtimes.insert("local".into(), observation(capacities, &local));
        for pool in pools {
            let used = pool_allocations_from_records(&active, &records, &pool.name);
            runtimes.insert(pool.name.clone(), observation(&pool.capacities, &used));
        }
        // A backward wall-clock step invalidates future-dated points; never present them
        // as observations of the future. Sequence order also bounds rapid owner restarts.
        connection
            .execute(
                "DELETE FROM allocation_history WHERE captured_at < ?1 OR captured_at > ?2",
                params![at - RETENTION_SECONDS, at],
            )
            .map_err(map_database_error)?;
        connection
            .execute(
                "INSERT INTO allocation_history(captured_at, runtimes_json) VALUES (?1, ?2)",
                params![at, Value::Object(runtimes).to_string()],
            )
            .map_err(map_database_error)?;
        connection
            .execute(
                "DELETE FROM allocation_history WHERE sequence NOT IN (
                SELECT sequence FROM allocation_history ORDER BY sequence DESC LIMIT ?1
             )",
                [MAX_SAMPLES],
            )
            .map_err(map_database_error)?;
        Ok(())
    })
}

pub fn read(paths: &Paths, seconds: i64) -> Result<Value> {
    if !(1..=RETENTION_SECONDS).contains(&seconds) {
        return Err(AppError::usage("history seconds must be between 1 and 900"));
    }
    let connection = crate::store::open_protocol5_readonly(paths)?;
    let transaction = connection
        .unchecked_transaction()
        .map_err(map_database_error)?;
    let at = clock(paths)?;
    let timestamp = |at: i64| -> Result<String> {
        transaction
            .query_row(
                "SELECT strftime('%Y-%m-%dT%H:%M:%SZ', ?1, 'unixepoch')",
                [at],
                |row| row.get(0),
            )
            .map_err(map_database_error)
    };
    let exists: bool = transaction.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'allocation_history')",
        [], |row| row.get(0),
    ).map_err(map_database_error)?;
    let mut samples = Vec::new();
    if exists {
        let mut statement = transaction
            .prepare(
                "SELECT captured_at, runtimes_json FROM allocation_history
             WHERE captured_at >= ?1 AND captured_at <= ?2
             ORDER BY captured_at, sequence LIMIT ?3",
            )
            .map_err(map_database_error)?;
        let rows = statement
            .query_map(params![at - seconds, at, MAX_SAMPLES], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(map_database_error)?;
        for row in rows {
            let (when, raw) = row.map_err(map_database_error)?;
            let runtimes: Value = serde_json::from_str(&raw).map_err(|error| {
                AppError::new(
                    "broker-history-invalid",
                    format!("invalid stored allocation history: {error}"),
                )
            })?;
            samples.push(json!({"captured_at": timestamp(when)?, "runtimes": runtimes}));
        }
    }
    let incident =
        match std::fs::read_to_string(paths.state_dir.join("allocation-history-incident.json")) {
            Ok(raw) => serde_json::from_str::<Value>(&raw).map_err(|error| {
                AppError::new(
                    "broker-history-invalid",
                    format!("invalid recording incident: {error}"),
                )
            })?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Value::Null,
            Err(error) => {
                return Err(AppError::new(
                    "broker-history-unavailable",
                    error.to_string(),
                ));
            }
        };
    Ok(json!({
        "incident": incident,
        "captured_at": timestamp(at)?, "window_seconds": seconds,
        "interval_seconds": 1, "retention_seconds": RETENTION_SECONDS,
        "state": if exists { "recorded" } else { "not-recorded" }, "samples": samples,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anchor_writes_do_not_invalidate_its_data_version() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "agcoord-history-anchor-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).unwrap();
        let database = directory.join("anchor.sqlite3");
        {
            let anchor = Connection::open(&database).unwrap();
            anchor.pragma_update(None, "journal_mode", "WAL").unwrap();
            ensure_schema(&anchor).unwrap();
            let other = Connection::open(&database).unwrap();
            let version = || {
                anchor
                    .query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
                    .unwrap()
            };
            let before = version();
            anchor
                .execute(
                    "INSERT INTO allocation_history(captured_at, runtimes_json) VALUES (0, '{}')",
                    [],
                )
                .unwrap();
            assert_eq!(version(), before);
            other
                .execute(
                    "INSERT INTO allocation_history(captured_at, runtimes_json) VALUES (1, '{}')",
                    [],
                )
                .unwrap();
            assert_ne!(version(), before);
        }
        std::fs::remove_dir_all(directory).unwrap();
    }
}
