//! Local unpacked-image execution state and stage reports for admitted local jobs.

use crate::error::{AppError, Result};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::BTreeMap;

/// Internal submission variable carrying the absolute Python interpreter for the
/// local-image executor (`python -m agcoord.local_image`).
pub const PYTHON_ENV: &str = "_AGCOORD_LOCAL_IMAGE_PYTHON";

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
}
