//! Memory read after container exit, separate from carried output. This protects against
//! accidental output collisions, not a deliberately dishonest executor or destination.
use crate::error::Result;
use crate::overflow::Pool;
use crate::store::{Paths, RunRecord, map_database_error};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

fn declaration_prefix(pool: &Pool) -> Option<usize> {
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
        return None;
    }
    // Ask only the local CLI, with no destination or submitted command. The current
    // release rejects this option before doing any work. Names select a safe probe
    // grammar; only an exact declaration enables measurement.
    Some(if argv.get(1).is_some_and(|s| s == "-m") {
        if argv.get(2).is_some_and(|s| s == "agcoord") {
            4
        } else {
            3
        }
    } else {
        2
    })
}
fn probe(pool: &Pool, environment: &BTreeMap<String, String>) -> bool {
    let Some(prefix) = declaration_prefix(pool) else {
        return false;
    };
    let argv = &pool.executor;
    let output = crate::overflow_memory_code::output(
        std::process::Command::new(
            resolve(pool, environment).unwrap_or_else(|| PathBuf::from(&argv[0])),
        )
        .env_clear()
        .envs(environment)
        .args(&argv[1..prefix])
        .arg("--describe-memory"),
    );
    output.is_some_and(|out| {
        serde_json::from_slice::<Value>(&out).ok() == Some(json!({"memory_readings":1}))
    })
}

fn resolve(pool: &Pool, environment: &BTreeMap<String, String>) -> Option<PathBuf> {
    let executable = Path::new(pool.executor.first()?);
    if executable.is_absolute() {
        // Python determines its virtual environment from the invoked path. Do not
        // replace a venv symlink with the base interpreter when executing probes.
        return executable.is_file().then(|| executable.to_path_buf());
    }
    if executable.components().count() != 1 {
        return None;
    }
    let search = environment
        .get("PATH")
        .map(String::as_str)
        .unwrap_or("/usr/local/bin:/usr/bin:/bin");
    let paths = std::env::split_paths(search).collect::<Vec<_>>();
    if paths.iter().any(|p| !p.is_absolute()) {
        return None;
    }
    paths
        .into_iter()
        .map(|p| p.join(executable))
        .find(|p| p.is_file())
}
fn identity(pool: &Pool, environment: &BTreeMap<String, String>) -> (String, bool) {
    use std::hash::{Hash, Hasher};
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    pool.executor.hash(&mut hash);
    let mut known = true;
    if let Some(path) = resolve(pool, environment) {
        crate::overflow_memory_code::stamp(&path, &mut hash);
        if declaration_prefix(pool).is_some() {
            let module = pool.executor.get(1).is_some_and(|s| s == "-m");
            // Standard console scripts keep their shebang/launcher across an in-place
            // package upgrade. Inspect their imported AGCoord code as for python -m.
            let mut source = String::new();
            if !module && let Ok(file) = std::fs::File::open(&path) {
                use std::io::Read;
                let _ = file.take(16384).read_to_string(&mut source);
            }
            let console =
                !module && (source.contains("from agcoord") || source.contains("import agcoord"));
            let interpreter = if module {
                Some(path.clone())
            } else if console {
                source
                    .lines()
                    .next()
                    .and_then(|line| line.strip_prefix("#!"))
                    .map(str::trim)
                    .map(PathBuf::from)
                    .filter(|python| {
                        python.is_absolute()
                            && python.is_file()
                            && python
                                .file_name()
                                .is_some_and(|name| name.to_string_lossy().starts_with("python"))
                    })
            } else {
                None
            };
            if let Some(python) = interpreter {
                crate::overflow_memory_code::stamp(&python, &mut hash);
                // Startup hooks can use any executor environment variable to resolve
                // imports. The resulting package identity, not this lookup key, is
                // what participates in destination cooldowns.
                let mut location = std::collections::hash_map::DefaultHasher::new();
                hash.finish().hash(&mut location);
                environment.hash(&mut location);
                let package = crate::overflow_memory_code::identity(
                    location.finish(),
                    &python,
                    environment,
                    if console { path.parent() } else { None },
                );
                known = package.is_some();
                package.hash(&mut hash);
            } else if console {
                known = false;
            }
        }
    }
    (format!("{:016x}", hash.finish()), known)
}
pub fn measures(pool: &Pool, environment: &BTreeMap<String, String>) -> bool {
    use std::sync::{Mutex, OnceLock};
    static CACHE: OnceLock<Mutex<BTreeMap<String, (String, bool)>>> = OnceLock::new();
    use std::hash::{Hash, Hasher};
    let (implementation, known) = identity(pool, environment);
    let mut hash = std::collections::hash_map::DefaultHasher::new();
    implementation.hash(&mut hash);
    environment.hash(&mut hash);
    let key = format!("{:016x}", hash.finish());
    if !known {
        return false;
    }
    let mut cache = CACHE
        .get_or_init(|| Mutex::new(BTreeMap::new()))
        .lock()
        .unwrap();
    if let Some((old, value)) = cache.get(&format!("{}:{key}", pool.name))
        && old == &key
    {
        return *value;
    }
    let value = resolve(pool, environment).is_some() && probe(pool, environment);
    if cache.len() >= 256 {
        cache.clear();
    }
    cache.insert(format!("{}:{key}", pool.name), (key, value));
    value
}

pub fn envelope(
    resources: &BTreeMap<String, u64>,
    submitted: &BTreeMap<String, u64>,
    pool: &Pool,
    environment: &BTreeMap<String, String>,
    kind: impl Fn(&str) -> String,
) -> BTreeMap<String, u64> {
    if measures(pool, environment) {
        measured_envelope(resources, submitted, kind)
    } else {
        submitted.clone()
    }
}

/// A measured destination keeps submitted tmpfs and all other dimensions. This is
/// also the exact persisted attempt vector accepted by claim/receipt validation.
pub fn measured_envelope(
    resources: &BTreeMap<String, u64>,
    submitted: &BTreeMap<String, u64>,
    kind: impl Fn(&str) -> String,
) -> BTreeMap<String, u64> {
    let mut result = submitted.clone();
    if resources.keys().filter(|n| kind(n) == "memory").count() != 1 {
        return result;
    }
    let mut scratch = 0;
    for (name, units) in submitted {
        if kind(name) == "tmpfs" {
            let Some((rounded, _)) = crate::resources::whole_pages(*units) else {
                return result;
            };
            scratch = scratch.max(rounded);
        }
    }
    for (name, value) in resources {
        if kind(name) == "memory" {
            result.insert(name.clone(), (*value).max(scratch).min(submitted[name]));
        }
    }
    result
}

pub fn for_pool(
    connection: &Connection,
    run: &RunRecord,
    pool: &Pool,
) -> Result<BTreeMap<String, u64>> {
    if disabled(connection, pool, run)? {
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
    remove_file(paths, run);
    if measures(pool, &run.environment) {
        let measured = !disabled(connection, pool, run)? && memory(run).is_some();
        if measured {
            connection.execute("UPDATE overflow_memory_backoff SET probe_run_id=?2, identity=?3, failures=CASE WHEN identity=?3 THEN failures ELSE 0 END WHERE destination=?1",
                params![destination_key(pool),run.run_id,identity(pool,&run.environment).0]).map_err(map_database_error)?;
        }
        connection.execute("INSERT INTO overflow_memory_attempts(run_id,token,destination,identity,measured) VALUES (?1,lower(hex(randomblob(16))),?2,?3,?4)",params![run.run_id,destination_key(pool),identity(pool,&run.environment).0,measured]).map_err(map_database_error)?;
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
            "AGCOORD_OVERFLOW_PREPARATION".into(),
            paths
                .logs
                .join(format!("{}.preparation.json", run.run_id))
                .to_string_lossy()
                .into_owned(),
        );
        if measured(connection, run)? {
            env.insert(
                "AGCOORD_OVERFLOW_READING".into(),
                file(paths, run).to_string_lossy().into_owned(),
            );
        }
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
    if !measured(connection, run)? {
        return Ok(false);
    }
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
    connection.execute("UPDATE overflow_memory_backoff SET failures=0,reason='',retry_at=NULL,probe_run_id=NULL WHERE destination=(SELECT destination FROM overflow_memory_attempts WHERE run_id=?1)",params![run.run_id]).map_err(map_database_error)?;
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
    connection.execute("UPDATE overflow_memory_backoff SET failures=min(failures+1,2),reason='measurement retry ended without a valid reading',probe_run_id=NULL,retry_at=strftime('%Y-%m-%dT%H:%M:%fZ',?2,CASE WHEN failures=0 THEN '+300 seconds' ELSE '+1800 seconds' END) WHERE probe_run_id=?1",params![run.run_id,at(connection)?]).map_err(map_database_error)?;

    connection
        .execute(
            "DELETE FROM overflow_memory_attempts WHERE run_id=?1",
            params![run.run_id],
        )
        .map_err(map_database_error)?;
    Ok(())
}

/// Clear per-attempt measurement state when an attempt ends or is requeued
/// without charging destination measurement cooldowns.
pub fn clear_attempt(connection: &Connection, run_id: &str) -> Result<()> {
    if crate::overflow::table_present(connection, "overflow_memory_backoff")? {
        connection
            .execute(
                "UPDATE overflow_memory_backoff SET probe_run_id=NULL WHERE probe_run_id=?1",
                params![run_id],
            )
            .map_err(map_database_error)?;
    }
    if crate::overflow::table_present(connection, "overflow_memory_attempts")? {
        connection
            .execute(
                "DELETE FROM overflow_memory_attempts WHERE run_id=?1",
                params![run_id],
            )
            .map_err(map_database_error)?;
    }
    Ok(())
}

/// Drop stale per-attempt measurement state for rows that are no longer running.
pub fn recover(connection: &Connection) -> Result<()> {
    if crate::overflow::table_present(connection, "overflow_memory_backoff")? {
        connection
            .execute(
                "UPDATE overflow_memory_backoff SET probe_run_id=NULL
                 WHERE probe_run_id IS NOT NULL
                   AND probe_run_id NOT IN (SELECT run_id FROM runs WHERE status='running')",
                [],
            )
            .map_err(map_database_error)?;
    }
    if crate::overflow::table_present(connection, "overflow_memory_attempts")? {
        connection
            .execute(
                "DELETE FROM overflow_memory_attempts
                 WHERE run_id NOT IN (SELECT run_id FROM runs WHERE status='running')",
                [],
            )
            .map_err(map_database_error)?;
    }
    Ok(())
}
pub fn remove_file(paths: &Paths, run: &RunRecord) {
    let _ = std::fs::remove_file(file(paths, run));
    let _ = std::fs::remove_file(paths.logs.join(format!("{}.preparation.json", run.run_id)));
}

fn destination_key(pool: &Pool) -> String {
    json!([pool.name, pool.executor]).to_string()
}

fn at(connection: &Connection) -> Result<String> {
    crate::overflow::clock(
        connection,
        Path::new(connection.path().unwrap()).parent().unwrap(),
    )
}
fn disabled(connection: &Connection, pool: &Pool, run: &RunRecord) -> Result<bool> {
    if !crate::overflow::table_present(connection, "overflow_memory_backoff")? {
        return Ok(false);
    }
    connection.query_row("SELECT EXISTS(SELECT 1 FROM overflow_memory_backoff WHERE destination=?1 AND identity=?2 AND failures>0 AND (julianday(retry_at)>julianday(?3) OR (probe_run_id IN (SELECT run_id FROM runs WHERE status='running') AND probe_run_id<>?4)))",
        params![destination_key(pool),identity(pool,&run.environment).0,at(connection)?,run.run_id],|r|r.get(0)).map_err(map_database_error)
}
pub fn state(connection: &Connection, pool: &Pool) -> Result<Value> {
    if !crate::overflow::table_present(connection, "overflow_memory_backoff")? {
        return Ok(json!({"state":"available","reason":null,"retry_at":null,"failures":0}));
    }
    let row = connection.query_row("SELECT failures,reason,retry_at,probe_run_id FROM overflow_memory_backoff WHERE destination=?1",params![destination_key(pool)],|r|Ok((r.get::<_,i64>(0)?,r.get::<_,String>(1)?,r.get::<_,Option<String>>(2)?,r.get::<_,Option<String>>(3)?))).optional().map_err(map_database_error)?;
    Ok(match row {
        Some((failures, reason, retry, probe)) if failures > 0 => {
            json!({"state":if failures>=2 {"incident"} else {"cooldown"},"reason":reason,"retry_at":retry,"failures":failures,"probe_run_id":probe})
        }
        _ => json!({"state":"available","reason":null,"retry_at":null,"failures":0}),
    })
}
pub fn row_state(connection: &Connection, row: &Value, pools: &[Pool]) -> Result<Value> {
    match pools.iter().find(|p| row["pool"].as_str() == Some(&p.name)) {
        Some(pool) => state(connection, pool),
        None => Ok(Value::Null),
    }
}
fn preparation(connection: &Connection, run: &RunRecord, logs: &Path) -> Result<Option<Value>> {
    let Some(token) = token(connection, run)? else {
        return Ok(None);
    };
    use std::io::Read;
    let value = std::fs::File::open(logs.join(format!("{}.preparation.json", run.run_id)))
        .ok()
        .and_then(|f| {
            let mut bytes = Vec::new();
            f.take(4097).read_to_end(&mut bytes).ok()?;
            (bytes.len() <= 4096)
                .then(|| serde_json::from_slice::<Value>(&bytes).ok())
                .flatten()
        });
    Ok(value.filter(|v| v["attempt"] == token))
}
fn refusal_reason(connection: &Connection, run: &RunRecord, logs: &Path) -> Result<Option<String>> {
    let Some(value) = preparation(connection, run, logs)? else {
        return Ok(None);
    };
    if !measured(connection, run)?
        || value.as_object().is_none_or(|v| v.len() != 3)
        || value["unavailable"] != true
        || value["reason"]
            .as_str()
            .is_none_or(|s| s.is_empty() || s.len() > 2048)
    {
        return Ok(None);
    }
    Ok(value["reason"].as_str().map(str::to_owned))
}
pub fn refusal_evidence(connection: &Connection, run: &RunRecord, logs: &Path) -> Result<bool> {
    if refusal_reason(connection, run, logs)?.is_some() {
        return Ok(true);
    }
    Ok(preparation(connection, run, logs)?
        .is_some_and(|v| v.as_object().is_some_and(|m| m.len() == 2) && v["prepared"] == false))
}
fn measured(connection: &Connection, run: &RunRecord) -> Result<bool> {
    connection
        .query_row(
            "SELECT measured FROM overflow_memory_attempts WHERE run_id=?1",
            params![run.run_id],
            |r| r.get(0),
        )
        .optional()
        .map(|v| v.unwrap_or(false))
        .map_err(map_database_error)
}
pub fn refusal(connection: &Connection, run: &RunRecord, pool: &Pool, logs: &Path) -> Result<bool> {
    let Some(reason) = refusal_reason(connection, run, logs)? else {
        return Ok(false);
    };
    let key: String = connection
        .query_row(
            "SELECT identity FROM overflow_memory_attempts WHERE run_id=?1",
            params![run.run_id],
            |r| r.get(0),
        )
        .map_err(map_database_error)?;
    connection.execute("INSERT INTO overflow_memory_backoff(destination,pool,identity,failures,reason,retry_at,probe_run_id) VALUES (?1,?2,?3,1,?4,strftime('%Y-%m-%dT%H:%M:%fZ',?5,'+300 seconds'),NULL)
        ON CONFLICT(destination) DO UPDATE SET failures=CASE WHEN identity=excluded.identity THEN min(failures+1,2) ELSE 1 END,identity=excluded.identity,reason=excluded.reason,probe_run_id=NULL,
        retry_at=strftime('%Y-%m-%dT%H:%M:%fZ',?5,CASE WHEN identity=excluded.identity AND failures>=1 THEN '+1800 seconds' ELSE '+300 seconds' END)",
        params![destination_key(pool),pool.name,key,reason,at(connection)?]).map_err(map_database_error)?;
    Ok(true)
}

/// Attempt-bound terminal command report, separate from optional telemetry. This
/// does not confer publication authority on a land worker.
///
/// Every overflow executor may report it once its provider finished the job, measured or
/// not, so the run keeps its executor for the post-finish output drain
/// ([`crate::overflow::COLLECTION_GRACE_MS`]) instead of being stopped at the pool's runtime
/// bound. The verdict is kept on the run's live placement.
pub fn record_finished(
    connection: &Connection,
    run: &RunRecord,
    pool: &Pool,
    request: &crate::store::OverflowStageRequest,
    now: &str,
) -> Result<Option<String>> {
    use crate::error::AppError;
    let code = request
        .exit_status
        .filter(|code| (0..=255).contains(code))
        .ok_or_else(|| {
            AppError::new(
                "broker-overflow-stage-invalid",
                "command-finished requires an exit status",
            )
        })?;
    if crate::overflow::bound_exceeded(connection, &run.run_id, pool, now)?.is_some() {
        return Err(AppError::new(
            "broker-overflow-stage-late",
            "command finished after its bound",
        ));
    }
    let changed = connection
        .execute(
            "UPDATE overflow_placements
                SET command_finished_at=?2, command_exit_status=?3,
                    collector_pid=?4, collector_token=?5
              WHERE run_id=?1 AND settled=0 AND running_at IS NOT NULL
                AND command_exit_status IS NULL",
            params![
                run.run_id,
                now,
                code,
                request.owner_pid,
                request.owner_start_token
            ],
        )
        .map_err(map_database_error)?;
    if changed != 1 {
        return Err(AppError::new(
            "broker-overflow-stage-invalid",
            "command finish requires a running placed attempt and an unchanged verdict",
        ));
    }
    connection
        .query_row(
            "SELECT command_finished_at FROM overflow_placements WHERE run_id=?1 AND settled=0",
            params![run.run_id],
            |r| r.get(0),
        )
        .map_err(map_database_error)
}

/// After a collector is forcibly drained, retain its already recorded verdict.
/// Explicit cancellation, broker shutdown and land publication keep their own rules.
pub fn finish_collection(connection: &Connection, run: &RunRecord) -> Result<Option<i64>> {
    if !crate::overflow::live_placements(connection)?.contains_key(&run.run_id) {
        return Ok(None);
    }
    if run.cancel_requested
        && run.failure_reason.as_deref() != Some(crate::overflow::COLLECTION_EXCEEDED)
    {
        return Ok(None);
    }
    let code: Option<i64> = connection
        .query_row(
            "SELECT command_exit_status FROM overflow_placements WHERE run_id=?1 AND settled=0",
            params![run.run_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(map_database_error)?
        .flatten();
    if run.kind == "land" || code.is_none() {
        return Ok(None);
    }
    connection.execute("UPDATE runs SET cancel_requested=0,cancel_requested_at=NULL,failure_reason=NULL WHERE run_id=?1 AND failure_reason=?2",params![run.run_id,crate::overflow::COLLECTION_EXCEEDED]).map_err(map_database_error)?;
    Ok(code)
}

/// A land worker can continue preflight or run another gate after its executor
/// exits. The collector's grace belongs to that process, not the enclosing land.
pub fn clear_finished_land_collector(connection: &Connection, run_id: &str) -> Result<()> {
    let collector: Option<(u32,String)> = connection.query_row(
        "SELECT collector_pid,collector_token FROM overflow_placements WHERE run_id=?1 AND settled=0 AND command_finished_at IS NOT NULL",
        params![run_id], |r| Ok((r.get(0)?,r.get(1)?))).optional().map_err(map_database_error)?;
    if let Some((pid, token)) = collector
        && !crate::platform::same_process(pid, &token)
        && connection
            .query_row(
                "SELECT kind='land' FROM runs WHERE run_id=?1",
                params![run_id],
                |r| r.get::<_, bool>(0),
            )
            .map_err(map_database_error)?
    {
        connection.execute("UPDATE overflow_placements SET command_finished_at=NULL,command_exit_status=NULL,collector_pid=NULL,collector_token=NULL WHERE run_id=?1 AND settled=0 AND collector_pid=?2 AND collector_token=?3",params![run_id,pid,token]).map_err(map_database_error)?;
    }
    Ok(())
}

/// A reduced queued envelope may become eligible when destination cooldown ends.
pub fn retry_in(connection: &Connection, pool: &Pool, now: &str) -> Result<Option<f64>> {
    connection.query_row("SELECT (julianday(retry_at)-julianday(?2))*86400 FROM overflow_memory_backoff WHERE destination=?1 AND failures>0 AND julianday(retry_at)>julianday(?2)",
        params![destination_key(pool),now], |r| r.get(0)).optional().map_err(map_database_error)
}

/// Current measured attempts need explicit refusal evidence; a carried 123 is a verdict.
pub fn requires_refusal(connection: &Connection, run: &RunRecord) -> Result<bool> {
    Ok(token(connection, run)?.is_some())
}
