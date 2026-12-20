//! Memory read after container exit, separate from carried output. This protects against
//! accidental output collisions, not a deliberately dishonest executor or destination.
use crate::error::Result;
use crate::overflow::Pool;
use crate::store::{Paths, RunRecord, map_database_error};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub fn measures(pool: &Pool, environment: &BTreeMap<String, String>) -> bool {
    let argv = &pool.executor;
    let binary = argv
        .first()
        .and_then(|v| Path::new(v).file_name())
        .and_then(|s| s.to_str());
    let command = if binary == Some("agc") {
        argv.get(1).map(String::as_str)
    } else if binary.is_some_and(|b| b == "python" || b == "python3" || b.starts_with("python3."))
        && argv.get(1).is_some_and(|s| s == "-m")
    {
        match argv.get(2).map(String::as_str) {
            Some("agcoord.overflow_ssh") => Some("overflow-ssh"),
            Some("agcoord.overflow_gcp_batch") => Some("overflow-gcp-batch"),
            Some("agcoord") => argv.get(3).map(String::as_str),
            _ => None,
        }
    } else {
        None
    };
    if !matches!(command, Some("overflow-ssh" | "overflow-gcp-batch")) {
        return false;
    }
    // Ask only the local CLI, with no destination or submitted command. The current
    // release rejects this option before doing any work. Names select a safe probe
    // grammar; only an exact declaration enables measurement.
    let prefix = if argv.get(1).is_some_and(|s| s == "-m") {
        if argv.get(2).is_some_and(|s| s == "agcoord") {
            4
        } else {
            3
        }
    } else {
        2
    };
    let output = std::process::Command::new("/usr/bin/timeout")
        .env_clear()
        .envs(environment)
        .args(["--kill-after=1", "2"])
        .args(&argv[..prefix])
        .arg("--describe-memory")
        .stdin(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .output();
    output.is_ok_and(|out| {
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout).ok()
                == Some(json!({"memory_readings":1}))
    })
}

pub fn envelope(
    resources: &BTreeMap<String, u64>,
    submitted: &BTreeMap<String, u64>,
    pool: &Pool,
    environment: &BTreeMap<String, String>,
    kind: impl Fn(&str) -> String,
) -> BTreeMap<String, u64> {
    let mut result = submitted.clone();
    if measures(pool, environment) && resources.keys().filter(|n| kind(n) == "memory").count() == 1
    {
        let scratch = submitted
            .iter()
            .filter(|(n, _)| kind(n) == "tmpfs")
            .map(|(_, v)| *v)
            .max()
            .unwrap_or(0);
        for (name, value) in resources {
            if kind(name) == "memory" {
                result.insert(name.clone(), (*value).max(scratch));
            }
        }
    }
    result
}

pub fn for_pool(
    connection: &Connection,
    run: &RunRecord,
    pool: &Pool,
) -> Result<BTreeMap<String, u64>> {
    if disabled(connection, pool)? {
        return crate::claims::submitted_resources(connection, run);
    }
    Ok(envelope(
        &run.resources,
        &crate::claims::submitted_resources(connection, run)?,
        pool,
        &run.environment,
        |name| {
            run.resource_contract[name]["kind"]
                .as_str()
                .unwrap_or("generic")
                .to_owned()
        },
    ))
}
fn memory(run: &RunRecord) -> Option<&str> {
    let mut names = run.resources.keys().filter(|n| {
        run.resource_contract[*n]["kind"] == "memory"
            && run.resource_contract[*n]["unit"] == "bytes"
            && run.resource_contract[*n]["backend"].is_string()
    });
    let name = names.next()?;
    if names.next().is_some() {
        None
    } else {
        Some(name)
    }
}
fn file(paths: &Paths, run: &RunRecord) -> PathBuf {
    paths.logs.join(format!("{}.memory.json", run.run_id))
}
fn token(connection: &Connection, run: &RunRecord) -> Result<Option<String>> {
    connection
        .query_row(
            "SELECT token FROM overflow_memory_attempts WHERE run_id=?1",
            params![run.run_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_database_error)
}
pub fn begin(connection: &Connection, run: &RunRecord, pool: &Pool, paths: &Paths) -> Result<()> {
    connection
        .execute(
            "DELETE FROM overflow_memory_attempts WHERE run_id=?1",
            params![run.run_id],
        )
        .map_err(map_database_error)?;
    let _ = std::fs::remove_file(file(paths, run));
    if !disabled(connection, pool)? && measures(pool, &run.environment) && memory(run).is_some() {
        connection.execute("INSERT INTO overflow_memory_attempts(run_id,token) VALUES (?1,lower(hex(randomblob(16))))",params![run.run_id]).map_err(map_database_error)?;
    }
    Ok(())
}
pub fn environment(
    connection: &Connection,
    run: &RunRecord,
    paths: &Paths,
    env: &mut BTreeMap<String, String>,
) -> Result<()> {
    if let Some(token) = token(connection, run)? {
        env.insert("AGCOORD_OVERFLOW_ATTEMPT".into(), token);
        env.insert(
            "AGCOORD_OVERFLOW_READING".into(),
            file(paths, run).to_string_lossy().into_owned(),
        );
    }
    Ok(())
}
pub fn collect(connection: &Connection, run: &RunRecord, paths: &Paths) -> Result<bool> {
    if !crate::overflow::live_placements(connection)?.contains_key(&run.run_id) {
        return Ok(true);
    }
    // A reused full verdict carries its own already measured history, not a new sample.
    if run.gate_run_id.is_some() {
        return Ok(true);
    }
    let Some(token) = token(connection, run)? else {
        return Ok(true);
    };
    let Some(name) = memory(run) else {
        return Ok(false);
    };
    let limit = run.resources[name];
    use std::io::Read;
    let reading = std::fs::File::open(file(paths, run)).ok().and_then(|f| {
        let mut bytes = Vec::new();
        f.take(4097).read_to_end(&mut bytes).ok()?;
        if bytes.len() > 4096 {
            return None;
        }
        serde_json::from_slice::<Value>(&bytes).ok()
    });
    let Some(v) = reading else { return Ok(false) };
    if !v.as_object().is_some_and(|m| {
        m.len() == 4
            && ["attempt", "limit", "peak", "oom_kill"]
                .iter()
                .all(|k| m.contains_key(*k))
    }) || v["attempt"] != token
        || v["limit"].as_u64() != Some(limit)
        || v["peak"].as_u64().is_none_or(|p| p > limit)
        || v["oom_kill"].as_u64().is_none_or(|n| n > i64::MAX as u64)
    {
        return Ok(false);
    }
    let hit = v["oom_kill"].as_u64().unwrap() > 0;
    let mut receipt = run.resource_receipt.clone();
    receipt["applied"][name] = json!(limit);
    receipt["peak"][name] = json!(receipt["peak"][name].as_u64().unwrap_or(0).max(if hit {
        limit
    } else {
        v["peak"].as_u64().unwrap()
    }));
    let events = receipt["events"].as_array_mut().unwrap();
    events.retain(|e| !(e["resource"] == name && e["code"] == "overflow-measured"));
    for code in if hit {
        vec!["overflow-measured", "memory-max-hit", "memory-oom"]
    } else {
        vec!["overflow-measured"]
    } {
        if events
            .iter()
            .any(|e| e["resource"] == name && e["code"] == code)
        {
            continue;
        }
        events.push(json!({"at":crate::store::now(connection)?,"backend":run.resource_contract[name]["backend"],
            "resource":name,"stage":"usage","status":"recorded","code":code}));
    }
    connection
        .execute(
            "UPDATE runs SET resource_receipt_json=?1 WHERE run_id=?2",
            params![receipt.to_string(), run.run_id],
        )
        .map_err(map_database_error)?;
    Ok(true)
}

pub fn forget(connection: &Connection, run: &RunRecord) -> Result<()> {
    connection
        .execute(
            "DELETE FROM overflow_memory_attempts WHERE run_id=?1",
            params![run.run_id],
        )
        .map_err(map_database_error)?;
    Ok(())
}
pub fn remove_file(paths: &Paths, run: &RunRecord) {
    let _ = std::fs::remove_file(file(paths, run));
}

fn destination_key(pool: &Pool) -> String {
    json!([pool.name, pool.executor]).to_string()
}
fn disabled(connection: &Connection, pool: &Pool) -> Result<bool> {
    let exists: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='overflow_memory_disabled')",
            [],
            |r| r.get(0),
        )
        .map_err(map_database_error)?;
    if !exists {
        return Ok(false);
    }
    connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM overflow_memory_disabled WHERE destination=?1)",
            params![destination_key(pool)],
            |r| r.get(0),
        )
        .map_err(map_database_error)
}
pub fn refusal(connection: &Connection, run: &RunRecord, pool: &Pool, logs: &Path) -> Result<bool> {
    let Some(token) = token(connection, run)? else {
        return Ok(false);
    };
    let path = logs.join(format!("{}.memory.json", run.run_id));
    let value = std::fs::read(path)
        .ok()
        .filter(|v| v.len() < 4096)
        .and_then(|v| serde_json::from_slice::<Value>(&v).ok());
    if value != Some(json!({"attempt":token,"unavailable":true})) {
        return Ok(false);
    }
    connection
        .execute(
            "INSERT OR IGNORE INTO overflow_memory_disabled(destination) VALUES (?1)",
            params![destination_key(pool)],
        )
        .map_err(map_database_error)?;
    Ok(true)
}
