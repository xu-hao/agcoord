//! Local unpacked-image execution state and stage reports for admitted local jobs.

use crate::error::{AppError, Result};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeMap;

/// Internal submission variable carrying the absolute Python interpreter for the
/// local-image executor (`python -m agcoord.local_image`).
pub const PYTHON_ENV: &str = "_AGCOORD_LOCAL_IMAGE_PYTHON";

/// Internal submission variable carrying the sorted JSON list of declared submitter
/// environment names for a local-image check (`[run] environment`).
pub const ENVIRONMENT_ENV: &str = "_AGCOORD_LOCAL_IMAGE_ENVIRONMENT";

/// Terminal failure reason when preparing or entering the unpacked image fails.
pub const FAILURE_REASON: &str = "local-image-unavailable";

/// Exit status reported when the image cannot be prepared or entered.
pub const UNAVAILABLE_EXIT: i64 = 125;

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RunLocalImage {
    pub image_id: Option<String>,
    pub stage: Option<String>,
    pub stage_at: Option<String>,
    pub failed_step: Option<String>,
    pub failed_detail: Option<String>,
}

#[derive(Clone, Debug)]
pub struct LocalImageStageRequest {
    pub run_id: String,
    pub stage: String,
    pub owner_pid: u32,
    pub owner_start_token: String,
    pub image_id: Option<String>,
    pub step: Option<String>,
    pub detail: Option<String>,
}

fn map_database_error(error: rusqlite::Error) -> AppError {
    AppError::new(
        "broker-database-error",
        format!("coordinator database error: {error}"),
    )
}

fn schema_present(connection: &Connection) -> Result<bool> {
    connection
        .query_row(
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'run_local_images'",
            [],
            |_| Ok(true),
        )
        .optional()
        .map_err(map_database_error)
        .map(|row| row.unwrap_or(false))
}

pub fn ensure_schema(connection: &Connection) -> Result<()> {
    connection
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS run_local_images (
                run_id TEXT PRIMARY KEY,
                image_id TEXT,
                stage TEXT,
                stage_at TEXT,
                failed_step TEXT,
                failed_detail TEXT
            );",
        )
        .map_err(map_database_error)
}

pub fn is_image_id(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub fn record_requested(connection: &Connection, run_id: &str) -> Result<()> {
    ensure_schema(connection)?;
    connection
        .execute(
            "INSERT INTO run_local_images (run_id) VALUES (?1)",
            params![run_id],
        )
        .map_err(map_database_error)?;
    Ok(())
}

pub fn reset_attempt(connection: &Connection, run_id: &str) -> Result<()> {
    if !schema_present(connection)? {
        return Ok(());
    }
    connection
        .execute(
            "UPDATE run_local_images
                SET image_id = NULL,
                    stage = NULL,
                    stage_at = NULL,
                    failed_step = NULL,
                    failed_detail = NULL
              WHERE run_id = ?1",
            params![run_id],
        )
        .map_err(map_database_error)?;
    Ok(())
}

pub fn load(connection: &Connection, run_id: &str) -> Result<Option<RunLocalImage>> {
    if !schema_present(connection)? {
        return Ok(None);
    }
    connection
        .query_row(
            "SELECT image_id, stage, stage_at, failed_step, failed_detail
               FROM run_local_images
              WHERE run_id = ?1",
            params![run_id],
            |row| {
                Ok(RunLocalImage {
                    image_id: row.get(0)?,
                    stage: row.get(1)?,
                    stage_at: row.get(2)?,
                    failed_step: row.get(3)?,
                    failed_detail: row.get(4)?,
                })
            },
        )
        .optional()
        .map_err(map_database_error)
}

pub fn load_many<'a>(
    connection: &Connection,
    run_ids: impl IntoIterator<Item = &'a str>,
) -> Result<BTreeMap<String, RunLocalImage>> {
    let mut records = BTreeMap::new();
    if !schema_present(connection)? {
        return Ok(records);
    }
    let mut statement = connection
        .prepare(
            "SELECT image_id, stage, stage_at, failed_step, failed_detail
               FROM run_local_images
              WHERE run_id = ?1",
        )
        .map_err(map_database_error)?;
    for run_id in run_ids {
        if let Some(record) = statement
            .query_row(params![run_id], |row| {
                Ok(RunLocalImage {
                    image_id: row.get(0)?,
                    stage: row.get(1)?,
                    stage_at: row.get(2)?,
                    failed_step: row.get(3)?,
                    failed_detail: row.get(4)?,
                })
            })
            .optional()
            .map_err(map_database_error)?
        {
            records.insert(run_id.to_owned(), record);
        }
    }
    Ok(records)
}

pub fn record_stage(
    connection: &Connection,
    run_id: &str,
    request: &LocalImageStageRequest,
    now: &str,
) -> Result<String> {
    ensure_schema(connection)?;
    let existing_stage: Option<String> = connection
        .query_row(
            "SELECT stage FROM run_local_images WHERE run_id = ?1",
            params![run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?
        .flatten();
    if let Some(finalized) = existing_stage
        .as_deref()
        .filter(|stage| matches!(*stage, "enter" | "unavailable"))
    {
        return Err(AppError::new(
            "broker-local-image-stage-late",
            format!("local-image stage for run {run_id} is already finalized as {finalized}"),
        ));
    }
    match request.stage.as_str() {
        "prepared" => {
            let Some(image_id) = request.image_id.as_deref() else {
                return Err(AppError::new(
                    "broker-local-image-stage-invalid",
                    "local-image prepared stage requires --image-id",
                ));
            };
            if !is_image_id(image_id) {
                return Err(AppError::new(
                    "broker-local-image-stage-invalid",
                    "local-image --image-id must be a 64-character lowercase hex digest",
                ));
            }
            if request.step.is_some() || request.detail.is_some() {
                return Err(AppError::new(
                    "broker-local-image-stage-invalid",
                    "local-image prepared stage does not accept --step or --detail",
                ));
            }
            connection
                .execute(
                    "UPDATE run_local_images
                        SET image_id = ?1,
                            stage = 'prepared',
                            stage_at = ?2
                      WHERE run_id = ?3",
                    params![image_id, now, run_id],
                )
                .map_err(map_database_error)?;
            Ok(now.to_owned())
        }
        "enter" => {
            let Some(image_id) = request.image_id.as_deref() else {
                return Err(AppError::new(
                    "broker-local-image-stage-invalid",
                    "local-image enter stage requires --image-id",
                ));
            };
            if !is_image_id(image_id) {
                return Err(AppError::new(
                    "broker-local-image-stage-invalid",
                    "local-image --image-id must be a 64-character lowercase hex digest",
                ));
            }
            if request.step.is_some() || request.detail.is_some() {
                return Err(AppError::new(
                    "broker-local-image-stage-invalid",
                    "local-image enter stage does not accept --step or --detail",
                ));
            }
            connection
                .execute(
                    "UPDATE run_local_images
                        SET image_id = ?1,
                            stage = 'enter',
                            stage_at = ?2,
                            failed_step = NULL,
                            failed_detail = NULL
                      WHERE run_id = ?3",
                    params![image_id, now, run_id],
                )
                .map_err(map_database_error)?;
            Ok(now.to_owned())
        }
        "unavailable" => {
            let Some(step) = request
                .step
                .as_deref()
                .map(str::trim)
                .filter(|value| !value.is_empty() && value.len() <= 64)
            else {
                return Err(AppError::new(
                    "broker-local-image-stage-invalid",
                    "local-image unavailable stage requires a non-empty --step",
                ));
            };
            if let Some(image_id) = request.image_id.as_deref()
                && !is_image_id(image_id)
            {
                return Err(AppError::new(
                    "broker-local-image-stage-invalid",
                    "local-image --image-id must be a 64-character lowercase hex digest",
                ));
            }
            let detail = request
                .detail
                .as_deref()
                .map(|value| value.chars().take(500).collect::<String>());
            connection
                .execute(
                    "UPDATE run_local_images
                        SET image_id = COALESCE(?1, image_id),
                            stage = 'unavailable',
                            stage_at = ?2,
                            failed_step = ?3,
                            failed_detail = ?4
                      WHERE run_id = ?5",
                    params![request.image_id.as_deref(), now, step, detail, run_id],
                )
                .map_err(map_database_error)?;
            Ok(now.to_owned())
        }
        other => Err(AppError::new(
            "broker-local-image-stage-invalid",
            format!("unknown local-image stage: {other}"),
        )),
    }
}

pub fn record_reused(
    connection: &Connection,
    run_id: &str,
    image_id: &str,
    now: &str,
) -> Result<()> {
    ensure_schema(connection)?;
    connection
        .execute(
            "INSERT INTO run_local_images (run_id, image_id, stage, stage_at, failed_step, failed_detail)
             VALUES (?1, ?2, 'enter', ?3, NULL, NULL)
             ON CONFLICT(run_id) DO UPDATE SET
                 image_id = excluded.image_id,
                 stage = 'enter',
                 stage_at = excluded.stage_at,
                 failed_step = NULL,
                 failed_detail = NULL",
            params![run_id, image_id, now],
        )
        .map_err(map_database_error)?;
    Ok(())
}

pub fn copy_from_leader(
    connection: &Connection,
    leader_run_id: &str,
    member_run_id: &str,
    now: &str,
) -> Result<()> {
    if !schema_present(connection)? {
        return Ok(());
    }
    let Some(leader) = load(connection, leader_run_id)? else {
        return Ok(());
    };
    let Some(image_id) = leader.image_id.as_deref() else {
        return Ok(());
    };
    let Some(member) = load(connection, member_run_id)? else {
        return Ok(());
    };
    if member.image_id.is_some() {
        return Ok(());
    }
    connection
        .execute(
            "UPDATE run_local_images
                SET image_id = ?1,
                    stage = COALESCE(stage, 'enter'),
                    stage_at = COALESCE(stage_at, ?2)
              WHERE run_id = ?3",
            params![image_id, now, member_run_id],
        )
        .map_err(map_database_error)?;
    Ok(())
}

pub fn forget_cleared(connection: &Connection) -> Result<()> {
    if !schema_present(connection)? {
        return Ok(());
    }
    connection
        .execute(
            "DELETE FROM run_local_images WHERE run_id NOT IN (SELECT run_id FROM runs)",
            [],
        )
        .map_err(map_database_error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_conn() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        ensure_schema(&conn).unwrap();
        conn
    }

    fn stage_req(
        run_id: &str,
        stage: &str,
        image_id: Option<&str>,
        step: Option<&str>,
        detail: Option<&str>,
    ) -> LocalImageStageRequest {
        LocalImageStageRequest {
            run_id: run_id.to_owned(),
            stage: stage.to_owned(),
            owner_pid: 1,
            owner_start_token: "tok".to_owned(),
            image_id: image_id.map(str::to_owned),
            step: step.map(str::to_owned),
            detail: detail.map(str::to_owned),
        }
    }

    #[test]
    fn stage_transitions_are_monotonic_and_reset_clears_image_id() {
        let conn = test_conn();
        let img_a = "a".repeat(64);
        let img_b = "b".repeat(64);
        record_requested(&conn, "check-1").unwrap();

        record_stage(
            &conn,
            "check-1",
            &stage_req("check-1", "prepared", Some(&img_a), None, None),
            "2026-12-21T00:00:01Z",
        )
        .unwrap();
        let rec = load(&conn, "check-1").unwrap().unwrap();
        assert_eq!(rec.stage.as_deref(), Some("prepared"));
        assert_eq!(rec.image_id.as_deref(), Some(img_a.as_str()));

        record_stage(
            &conn,
            "check-1",
            &stage_req("check-1", "enter", Some(&img_a), None, None),
            "2026-12-21T00:00:02Z",
        )
        .unwrap();

        // Once finalized as enter, neither unavailable nor another enter may overwrite it.
        let late_unavail = record_stage(
            &conn,
            "check-1",
            &stage_req("check-1", "unavailable", None, Some("enter"), Some("spoof")),
            "2026-12-21T00:00:03Z",
        )
        .unwrap_err();
        assert_eq!(late_unavail.code, "broker-local-image-stage-late");

        let late_enter = record_stage(
            &conn,
            "check-1",
            &stage_req("check-1", "enter", Some(&img_b), None, None),
            "2026-12-21T00:00:04Z",
        )
        .unwrap_err();
        assert_eq!(late_enter.code, "broker-local-image-stage-late");

        let rec = load(&conn, "check-1").unwrap().unwrap();
        assert_eq!(rec.stage.as_deref(), Some("enter"));
        assert_eq!(rec.image_id.as_deref(), Some(img_a.as_str()));
        assert_eq!(rec.failed_step, None);

        // Preemption reset must clear image_id as well as stage fields.
        reset_attempt(&conn, "check-1").unwrap();
        let reset = load(&conn, "check-1").unwrap().unwrap();
        assert_eq!(reset.image_id, None);
        assert_eq!(reset.stage, None);
        assert_eq!(reset.failed_step, None);
    }

    #[test]
    fn record_reused_and_copy_from_leader_populate_image_id() {
        let conn = test_conn();
        let img_a = "a".repeat(64);
        let img_b = "b".repeat(64);
        record_requested(&conn, "land-1").unwrap();
        record_requested(&conn, "land-2").unwrap();
        record_requested(&conn, "land-3").unwrap();

        record_reused(&conn, "land-1", &img_a, "2026-12-21T00:00:01Z").unwrap();
        let leader = load(&conn, "land-1").unwrap().unwrap();
        assert_eq!(leader.image_id.as_deref(), Some(img_a.as_str()));
        assert_eq!(leader.stage.as_deref(), Some("enter"));

        // Follower without image_id inherits leader's image_id.
        copy_from_leader(&conn, "land-1", "land-2", "2026-12-21T00:00:02Z").unwrap();
        let follower = load(&conn, "land-2").unwrap().unwrap();
        assert_eq!(follower.image_id.as_deref(), Some(img_a.as_str()));
        assert_eq!(follower.stage.as_deref(), Some("enter"));

        // Follower that already recorded its own reused image_id keeps it.
        record_reused(&conn, "land-3", &img_b, "2026-12-21T00:00:03Z").unwrap();
        copy_from_leader(&conn, "land-1", "land-3", "2026-12-21T00:00:04Z").unwrap();
        let reused_follower = load(&conn, "land-3").unwrap().unwrap();
        assert_eq!(reused_follower.image_id.as_deref(), Some(img_b.as_str()));
    }

    #[test]
    fn schema_absent_reads_and_resets_are_noop_for_upgraded_spools() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE runs (run_id TEXT PRIMARY KEY);")
            .unwrap();
        assert_eq!(load(&conn, "run-1").unwrap(), None);
        assert!(load_many(&conn, ["run-1"]).unwrap().is_empty());
        reset_attempt(&conn, "run-1").unwrap();
        copy_from_leader(&conn, "land-1", "land-2", "2026-12-21T00:00:00Z").unwrap();
        forget_cleared(&conn).unwrap();
    }
}
