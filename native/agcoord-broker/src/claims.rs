//! Broker-owned recommendations. Submitted resources remain ceilings; `runs.resources_json`
//! is the single effective claim used by admission, placement, and enforcement.
use crate::error::{AppError, Result};
use crate::resources::{Binding, initial_receipt, receipt_valid};
use crate::store::{RunRecord, SubmitRequest, map_database_error, now};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};

pub const OPT_OUT: &str = "_AGCOORD_NO_LEARNED_CLAIMS";
const GIB: u64 = 1024 * 1024 * 1024;
const WINDOW: i64 = 20;
const SCHEMA: &str = "
CREATE TABLE run_claims (
 run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
 decision_json TEXT NOT NULL,
 environment_json TEXT,
 sample_state INTEGER NOT NULL DEFAULT 0 CHECK(sample_state IN (0,1,2)),
 publication_authority INTEGER NOT NULL DEFAULT 0 CHECK(publication_authority IN (0,1))
);
CREATE TABLE claim_samples (
 sequence INTEGER PRIMARY KEY AUTOINCREMENT,
 identity_json TEXT NOT NULL,
 run_id TEXT NOT NULL REFERENCES runs(run_id) ON DELETE CASCADE,
 attempt INTEGER NOT NULL CHECK(attempt IN (1,2)),
 observed_at TEXT NOT NULL,
 peaks_json TEXT NOT NULL,
 UNIQUE(run_id, attempt)
);
CREATE INDEX claim_samples_identity ON claim_samples(identity_json, sequence DESC);
CREATE INDEX claim_samples_age ON claim_samples(observed_at);
";

fn invalid() -> AppError {
    AppError::new(
        "broker-row-invalid",
        "stored claim learning record is invalid",
    )
}

fn keys(value: &Value, expected: &[&str]) -> bool {
    value.as_object().is_some_and(|object| {
        object.keys().map(String::as_str).collect::<BTreeSet<_>>()
            == expected.iter().copied().collect()
    })
}

// Full SHA-1/SHA-256 object ids bounded by non-word characters. Keep argv boundaries,
// punctuation, whitespace, and every other byte, including abbreviated ids, exactly.
fn normalize(argument: &str, is_object: &mut impl FnMut(&str) -> bool) -> Value {
    let mut segments = Vec::new();
    let mut word_start = 0;
    let mut literal_start = 0;
    for (index, character) in argument.char_indices().chain([(argument.len(), ' ')]) {
        if character.is_ascii_alphanumeric() || character == '_' {
            continue;
        }
        let word = &argument[word_start..index];
        if matches!(word.len(), 40 | 64)
            && word.bytes().all(|b| b.is_ascii_hexdigit())
            && is_object(word)
        {
            segments.push(json!(&argument[literal_start..word_start]));
            // A typed marker cannot collide with any literal command argument.
            segments.push(Value::Null);
            literal_start = index;
        }
        word_start = index + character.len_utf8();
    }
    if segments.is_empty() {
        json!(argument)
    } else {
        segments.push(json!(&argument[literal_start..]));
        json!(segments)
    }
}

fn literal_identity(repository: &str, kind: &str, command: &[String]) -> Value {
    json!({"repository":repository, "kind":kind,"command":command})
}

struct ObjectStore {
    process: Child,
    input: Option<ChildStdin>,
    output: BufReader<ChildStdout>,
    objects: BTreeMap<String, bool>,
}

impl ObjectStore {
    fn open(checkout: &Path) -> Option<Self> {
        if !checkout.join(".git").exists() {
            return None;
        }
        let mut process = Command::new("git")
            .args(["--no-replace-objects", "-C"])
            .arg(checkout)
            .args(["cat-file", "--batch-check"])
            .env("GIT_NO_LAZY_FETCH", "1")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;
        Some(Self {
            input: process.stdin.take(),
            output: BufReader::new(process.stdout.take()?),
            process,
            objects: BTreeMap::new(),
        })
    }

    fn contains(&mut self, candidate: &str) -> bool {
        let candidate = candidate.to_ascii_lowercase();
        if let Some(present) = self.objects.get(&candidate) {
            return *present;
        }
        let present = (|| -> Option<bool> {
            let input = self.input.as_mut()?;
            writeln!(input, "{candidate}").ok()?;
            input.flush().ok()?;
            let mut line = String::new();
            self.output.read_line(&mut line).ok()?;
            let fields = line.split_whitespace().collect::<Vec<_>>();
            Some(
                fields.len() == 3
                    && fields[0] == candidate
                    && matches!(fields[1], "blob" | "tree" | "commit" | "tag")
                    && fields[2].parse::<u64>().is_ok(),
            )
        })()
        .unwrap_or(false);
        self.objects.insert(candidate, present);
        present
    }
}

impl Drop for ObjectStore {
    fn drop(&mut self) {
        self.input.take();
        let _ = self.process.wait();
    }
}

#[derive(Default)]
struct IdentityResolver(BTreeMap<PathBuf, Option<ObjectStore>>);

impl IdentityResolver {
    fn identity(
        &mut self,
        checkout: &Path,
        repository: &str,
        kind: &str,
        command: &[String],
    ) -> Value {
        let mut is_object = |word: &str| {
            if !self.0.contains_key(checkout) && self.0.len() >= 8 {
                self.0.pop_first();
            }
            self.0
                .entry(checkout.to_owned())
                .or_insert_with(|| ObjectStore::open(checkout))
                .as_mut()
                .is_some_and(|store| store.contains(word))
        };
        json!({"repository":repository, "kind":kind,
            "command":command.iter().map(|argument| normalize(argument, &mut is_object)).collect::<Vec<_>>()})
    }
}

// A decision freezes the object-store resolution at acceptance. Validate its exact
// typed shape against argv without consulting Git again: objects may later be pruned
// and the source worktree may disappear, neither of which changes the frozen identity.
fn argument_matches(argument: &str, encoded: &Value) -> bool {
    if let Some(literal) = encoded.as_str() {
        return literal == argument;
    }
    let Some(segments) = encoded
        .as_array()
        .filter(|parts| parts.len() >= 3 && parts.len() % 2 == 1)
    else {
        return false;
    };
    let mut offset = 0;
    for (index, segment) in segments.iter().enumerate() {
        if index % 2 == 0 {
            let Some(literal) = segment.as_str() else {
                return false;
            };
            if !argument[offset..].starts_with(literal) {
                return false;
            }
            offset += literal.len();
        } else {
            if !segment.is_null()
                || argument[..offset]
                    .chars()
                    .next_back()
                    .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                return false;
            }
            let word = argument[offset..]
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .next()
                .unwrap();
            if !matches!(word.len(), 40 | 64) || !word.bytes().all(|b| b.is_ascii_hexdigit()) {
                return false;
            }
            offset += word.len();
        }
    }
    offset == argument.len()
}

fn identity_matches(run: &RunRecord, identity: &Value) -> bool {
    keys(identity, &["repository", "kind", "command"])
        && identity["repository"] == run.repository_id
        && identity["kind"] == run.kind
        && identity["command"].as_array().is_some_and(|command| {
            command.len() == run.command.len()
                && run
                    .command
                    .iter()
                    .zip(command)
                    .all(|(argument, encoded)| argument_matches(argument, encoded))
        })
}

fn default_decision(identity: Value, resources: &BTreeMap<String, u64>) -> Value {
    json!({"identity":identity,"submitted":resources,"learned":resources,
        "basis":{},"enabled":true,"retried":false,"retry_receipt":null})
}

pub fn ensure_schema(connection: &Connection) -> Result<()> {
    let columns = |table: &str| -> Result<Vec<String>> {
        connection
            .prepare(&format!("PRAGMA table_info({table})"))
            .map_err(map_database_error)?
            .query_map([], |row| row.get(1))
            .map_err(map_database_error)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(map_database_error)
    };
    let runs = columns("run_claims")?;
    let samples = columns("claim_samples")?;
    if runs.is_empty() && samples.is_empty() {
        // The current release has no learning tables. Create both and seed its recent
        // receipts atomically; no per-row autocommit startup work.
        connection
            .execute_batch("SAVEPOINT claim_upgrade")
            .map_err(map_database_error)?;
        let upgrade = (|| {
            connection
                .execute_batch(SCHEMA)
                .map_err(map_database_error)?;
            connection
                .execute(
                    "INSERT INTO coordinator_meta(key,value)
                SELECT 'claim_learning_floor',CAST(COALESCE(MAX(sequence),0)+1 AS TEXT) FROM runs",
                    [],
                )
                .map_err(map_database_error)?;
            let mut statement = connection
                .prepare(
                    "SELECT run_id FROM runs WHERE status IN ('passed','failed')
                 AND julianday(COALESCE(finished_at,created_at)) >= julianday('now','-14 days')
                 ORDER BY COALESCE(finished_at,created_at), sequence",
                )
                .map_err(map_database_error)?;
            let ids = statement
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(map_database_error)?
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(map_database_error)?;
            let mut identities = IdentityResolver::default();
            for id in ids {
                let run = crate::store::load_run(connection, &id)?;
                let identity =
                    identities.identity(&run.checkout, &run.repository_id, &run.kind, &run.command);
                if identity != literal_identity(&run.repository_id, &run.kind, &run.command) {
                    insert(
                        connection,
                        &run.run_id,
                        &default_decision(identity, &run.resources),
                    )?;
                }
                record(
                    connection,
                    &run,
                    &run.status,
                    run.failure_reason.as_deref(),
                    false,
                )?;
            }
            Ok(())
        })();
        match upgrade {
            Ok(()) => connection
                .execute_batch("RELEASE claim_upgrade")
                .map_err(map_database_error)?,
            Err(error) => {
                let _ =
                    connection.execute_batch("ROLLBACK TO claim_upgrade; RELEASE claim_upgrade");
                return Err(error);
            }
        }
    } else if runs
        != [
            "run_id",
            "decision_json",
            "environment_json",
            "sample_state",
            "publication_authority",
        ]
        || samples
            != [
                "sequence",
                "identity_json",
                "run_id",
                "attempt",
                "observed_at",
                "peaks_json",
            ]
    {
        return Err(AppError::new(
            "broker-schema-invalid",
            "claim learning tables have an unsupported shape",
        ));
    }
    Ok(())
}

fn resource_map(value: &Value) -> Option<BTreeMap<String, u64>> {
    let mapping: BTreeMap<String, u64> = serde_json::from_value(value.clone()).ok()?;
    (!mapping.is_empty()
        && mapping.iter().all(|(name, units)| {
            crate::resources::name_valid(name) && *units > 0 && *units <= i64::MAX as u64
        }))
    .then_some(mapping)
}

/// The preceding release has no claim table. Once it exists, validate decisions
/// before startup or admission may mutate the rows they describe.
pub fn validate_runs(connection: &Connection, runs: &[RunRecord]) -> Result<()> {
    let present: bool = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='run_claims')",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    if present {
        for run in runs {
            decision(connection, run)?;
        }
    }
    Ok(())
}

pub fn decision(connection: &Connection, run: &RunRecord) -> Result<Value> {
    let stored: Option<String> = connection
        .query_row(
            "SELECT decision_json FROM run_claims WHERE run_id=?1",
            params![run.run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?;
    // Only rows predating the atomic upgrade may lack a decision. Deleting a
    // current row's metadata is corruption, not a reason to reinterpret its ceiling.
    let floor: String = connection
        .query_row(
            "SELECT value FROM coordinator_meta WHERE key='claim_learning_floor'",
            [],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    let floor: i64 = floor
        .parse()
        .ok()
        .filter(|floor| *floor > 0)
        .ok_or_else(invalid)?;
    let Some(stored) = stored else {
        if run.sequence >= floor {
            return Err(invalid());
        }
        return Ok(default_decision(
            literal_identity(&run.repository_id, &run.kind, &run.command),
            &run.resources,
        ));
    };
    let value: Value = serde_json::from_str(&stored).map_err(|_| invalid())?;
    if !keys(
        &value,
        &[
            "identity",
            "submitted",
            "learned",
            "basis",
            "enabled",
            "retried",
            "retry_receipt",
        ],
    ) || !identity_matches(run, &value["identity"])
        || !value["enabled"].is_boolean()
        || !value["retried"].is_boolean()
    {
        return Err(invalid());
    }
    let submitted = resource_map(&value["submitted"]).ok_or_else(invalid)?;
    let learned = resource_map(&value["learned"]).ok_or_else(invalid)?;
    if submitted.keys().ne(learned.keys())
        || learned.iter().any(|(name, units)| *units > submitted[name])
        || (run.resources != submitted && (value["retried"] == true || run.resources != learned))
        || (value["enabled"] == false && submitted != learned)
        || !value["basis"].as_object().is_some_and(|basis| {
            basis.iter().all(|(name, basis)| {
                submitted.contains_key(name)
                    && keys(basis, &["samples", "highest_peak"])
                    && basis["samples"]
                        .as_u64()
                        .is_some_and(|n| n <= WINDOW as u64)
                    && basis["highest_peak"].as_u64().is_some()
            })
        })
        || (value["retried"] == true && !receipt_valid(&value["retry_receipt"], &learned))
        || (value["retried"] == false && !value["retry_receipt"].is_null())
    {
        return Err(invalid());
    }
    if value["basis"].as_object().unwrap().keys().any(|name| {
        !matches!(
            run.resource_contract[name]["kind"].as_str(),
            Some("memory" | "tmpfs")
        )
    }) || submitted.iter().any(|(name, ceiling)| {
        learned[name] != *ceiling
            && !matches!(
                run.resource_contract[name]["kind"].as_str(),
                Some("memory" | "tmpfs")
            )
    }) || (value["enabled"] == false && value["retried"] == true)
    {
        return Err(invalid());
    }
    Ok(value)
}

fn prune(connection: &Connection, identity: &str) -> Result<()> {
    connection
        .execute(
            "DELETE FROM claim_samples WHERE observed_at<strftime('%Y-%m-%dT%H:%M:%fZ','now','-14 days')",
            [],
        )
        .map_err(map_database_error)?;
    connection.execute("DELETE FROM claim_samples WHERE identity_json=?1 AND sequence NOT IN
        (SELECT sequence FROM claim_samples WHERE identity_json=?1 ORDER BY sequence DESC LIMIT ?2)",
        params![identity,WINDOW]).map_err(map_database_error)?;
    Ok(())
}

pub fn recommend(
    connection: &Connection,
    request: &SubmitRequest,
    bindings: &BTreeMap<String, Binding>,
) -> Result<(SubmitRequest, Value)> {
    if request
        .environment
        .get(OPT_OUT)
        .is_some_and(|value| value != "1")
    {
        return Err(AppError::new(
            "broker-submission-invalid",
            "learned-claims opt-out must be 1",
        ));
    }
    let id = IdentityResolver::default().identity(
        &request.checkout,
        &request.repository_id,
        &request.kind,
        &request.command,
    );
    let encoded = id.to_string();
    prune(connection, &encoded)?;
    let mut decision = default_decision(id, &request.resources);
    decision["enabled"] =
        json!(!request.environment.contains_key(OPT_OUT) && request.kind != "merge");
    let mut statement = connection
        .prepare(
            "SELECT peaks_json FROM claim_samples
        WHERE identity_json=?1 ORDER BY sequence DESC LIMIT ?2",
        )
        .map_err(map_database_error)?;
    let samples = statement
        .query_map(params![encoded, WINDOW], |row| row.get::<_, String>(0))
        .map_err(map_database_error)?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(map_database_error)?;
    let samples = samples
        .iter()
        .map(|raw| parse_peaks(raw))
        .collect::<Result<Vec<_>>>()?;
    let mut effective = request.clone();
    for (name, ceiling) in &request.resources {
        let Some(binding) = bindings.get(name).filter(|binding| {
            matches!(binding.kind.as_str(), "memory" | "tmpfs") && binding.unit == "bytes"
        }) else {
            continue;
        };
        let peaks = samples
            .iter()
            .filter_map(|sample| {
                (sample[name]["kind"] == binding.kind)
                    .then(|| sample[name]["peak"].as_u64())
                    .flatten()
            })
            .collect::<Vec<_>>();
        let highest = peaks.iter().copied().max().unwrap_or(0);
        decision["basis"][name] = json!({"samples":peaks.len(),"highest_peak":highest});
        if peaks.len() >= 3 && decision["enabled"] == true {
            let recommendation = (u128::from(highest) * 5)
                .div_ceil(4 * u128::from(GIB))
                .max(1)
                * u128::from(GIB);
            effective.resources.insert(
                name.clone(),
                recommendation.min(u128::from(*ceiling)) as u64,
            );
        }
    }
    // A tmpfs without three measurements keeps its ceiling; shrink it to fit the
    // learned memory envelope even when memory alone has enough samples.
    let memory = effective
        .resources
        .iter()
        .filter(|(name, _)| bindings.get(*name).is_some_and(|b| b.kind == "memory"))
        .map(|(_, units)| *units)
        .min();
    if let Some(memory) = memory {
        for (name, units) in &mut effective.resources {
            if bindings.get(name).is_some_and(|b| b.kind == "tmpfs") {
                *units = (*units).min(memory);
            }
        }
    }
    decision["learned"] = json!(effective.resources);
    Ok((effective, decision))
}

pub fn insert(connection: &Connection, run_id: &str, decision: &Value) -> Result<()> {
    connection
        .execute(
            "INSERT INTO run_claims(run_id,decision_json) VALUES (?1,?2)",
            params![run_id, decision.to_string()],
        )
        .map_err(map_database_error)?;
    Ok(())
}

pub fn pool_claims(
    resources: &BTreeMap<String, u64>,
    submitted: &BTreeMap<String, u64>,
    pool: &crate::overflow::Pool,
    kind: impl Fn(&str) -> String,
) -> BTreeMap<String, u64> {
    let unmeasured = resources.iter().any(|(name, units)| {
        submitted[name] > *units
            && !pool
                .capabilities
                .contains(&format!("{}-receipts-v1", kind(name)))
    });
    if unmeasured {
        submitted.clone()
    } else {
        resources.clone()
    }
}

pub fn for_pool(
    connection: &Connection,
    run: &RunRecord,
    pool: &crate::overflow::Pool,
) -> Result<BTreeMap<String, u64>> {
    let decision = decision(connection, run)?;
    let submitted = resource_map(&decision["submitted"]).ok_or_else(invalid)?;
    Ok(pool_claims(&run.resources, &submitted, pool, |name| {
        run.resource_contract[name]["kind"]
            .as_str()
            .unwrap()
            .to_owned()
    }))
}

fn reduced_names<'a>(run: &'a RunRecord, decision: &Value) -> Vec<&'a str> {
    run.resources
        .iter()
        .filter(|(name, units)| {
            decision["submitted"][*name]
                .as_u64()
                .is_some_and(|cap| cap > **units)
        })
        .map(|(name, _)| name.as_str())
        .collect()
}

fn overflow_event(run: &RunRecord, resource: &str, code: &str) -> bool {
    run.resource_receipt["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|event| {
            event["resource"] == resource && event["code"] == code && event["status"] == "recorded"
        })
}

pub fn require_overflow_ready(connection: &Connection, run: &RunRecord) -> Result<()> {
    let decision = decision(connection, run)?;
    if reduced_names(run, &decision)
        .iter()
        .any(|name| !overflow_event(run, name, "overflow-enforced"))
    {
        return Err(AppError::new(
            "broker-overflow-telemetry-required",
            "a reduced overflow gate needs enforcement and measurement before its command starts",
        ));
    }
    Ok(())
}

pub fn overflow_complete(connection: &Connection, run: &RunRecord) -> Result<bool> {
    if !crate::overflow::live_placements(connection)?.contains_key(&run.run_id) {
        return Ok(true);
    }
    let decision = decision(connection, run)?;
    Ok(run
        .resources
        .iter()
        .filter(|(name, units)| {
            decision["submitted"][*name]
                .as_u64()
                .is_some_and(|cap| cap > **units)
                || overflow_event(run, name, "overflow-enforced")
        })
        .all(|(name, _)| {
            run.resource_receipt["events"]
                .as_array()
                .unwrap()
                .iter()
                .rev()
                .find(|event| {
                    event["resource"] == *name
                        && matches!(
                            event["code"].as_str(),
                            Some("overflow-enforced" | "overflow-measured")
                        )
                })
                .is_some_and(|event| {
                    event["code"] == "overflow-measured" && event["status"] == "recorded"
                })
        }))
}

pub fn record_overflow(
    connection: &Connection,
    run: &RunRecord,
    pool: &crate::overflow::Pool,
    value: &Value,
) -> Result<()> {
    let refused = || {
        AppError::new(
            "broker-overflow-resources-invalid",
            "overflow telemetry does not match this attempt's enforced resource contract",
        )
    };
    if !keys(value, &["complete", "resources"]) || !value["complete"].is_boolean() {
        return Err(refused());
    }
    let measurements = value["resources"]
        .as_object()
        .filter(|map| !map.is_empty())
        .ok_or_else(refused)?;
    let mut receipt = run.resource_receipt.clone();
    for (name, measurement) in measurements {
        let binding = &run.resource_contract[name];
        let kind = binding["kind"].as_str().ok_or_else(refused)?;
        if !keys(measurement, &["applied", "peak", "limit_hit", "oom_killed"])
            || !matches!(kind, "memory" | "tmpfs")
            || binding["unit"] != "bytes"
            || binding["backend"].as_str().is_none()
            || !pool.capabilities.contains(&format!("{kind}-receipts-v1"))
            || measurement["applied"].as_u64() != run.resources.get(name).copied()
            || measurement["peak"]
                .as_u64()
                .is_none_or(|peak| peak > i64::MAX as u64)
            || !measurement["limit_hit"].is_boolean()
            || !measurement["oom_killed"].is_boolean()
            || (measurement["oom_killed"] == true
                && (kind != "memory" || measurement["limit_hit"] != true))
            || (value["complete"] == true && !overflow_event(run, name, "overflow-enforced"))
        {
            return Err(refused());
        }
        receipt["applied"][name] = measurement["applied"].clone();
        let peak = measurement["peak"]
            .as_u64()
            .unwrap()
            .max(receipt["peak"][name].as_u64().unwrap_or(0))
            .max(if measurement["limit_hit"] == true {
                run.resources[name]
            } else {
                0
            });
        receipt["peak"][name] = json!(peak);
        let mut codes = vec![if value["complete"] == true {
            ("usage", "overflow-measured")
        } else {
            ("prepare", "overflow-enforced")
        }];
        if measurement["limit_hit"] == true {
            codes.push((
                "usage",
                if kind == "memory" {
                    "memory-max-hit"
                } else {
                    "tmpfs-byte-limit-hit"
                },
            ));
        }
        if measurement["oom_killed"] == true {
            codes.push(("usage", "memory-oom"));
        }
        for (stage, code) in codes {
            let events = receipt["events"].as_array_mut().unwrap();
            if matches!(code, "overflow-enforced" | "overflow-measured")
                || !events.iter().any(|event| {
                    event["resource"] == *name && event["stage"] == stage && event["code"] == code
                })
            {
                events.push(json!({"at":now(connection)?,"backend":binding["backend"],"resource":name,"stage":stage,"status":"recorded","code":code}));
            }
        }
    }
    if !receipt_valid(&receipt, &run.resources) {
        return Err(refused());
    }
    connection
        .execute(
            "UPDATE runs SET resource_receipt_json=?1 WHERE run_id=?2",
            params![receipt.to_string(), run.run_id],
        )
        .map_err(map_database_error)?;
    Ok(())
}

fn parse_peaks(raw: &str) -> Result<Value> {
    let value: Value = serde_json::from_str(raw).map_err(|_| invalid())?;
    if !value.as_object().is_some_and(|peaks| {
        !peaks.is_empty()
            && peaks.iter().all(|(name, peak)| {
                crate::resources::name_valid(name)
                    && keys(peak, &["kind", "peak"])
                    && matches!(peak["kind"].as_str(), Some("memory" | "tmpfs"))
                    && peak["peak"].as_u64().is_some()
            })
    }) {
        return Err(invalid());
    }
    Ok(value)
}

fn limit_hit(run: &RunRecord, name: &str, kind: &str) -> bool {
    run.resource_receipt["events"]
        .as_array()
        .is_some_and(|events| {
            events.iter().any(|event| {
                event["resource"] == name
                    && event["status"] == "recorded"
                    && event["code"]
                        == if kind == "memory" {
                            "memory-max-hit"
                        } else {
                            "tmpfs-byte-limit-hit"
                        }
            })
        })
}

pub fn record(
    connection: &Connection,
    run: &RunRecord,
    status: &str,
    reason: Option<&str>,
    hit: bool,
) -> Result<()> {
    if !matches!(status, "passed" | "failed")
        || (status == "failed" && !matches!(reason, None | Some("gate-failed" | "memory-oom")))
        || run.kind == "merge"
        || run.resource_receipt["events"]
            .as_array()
            .is_some_and(|events| events.iter().any(|event| event["status"] == "failed"))
    {
        return Ok(());
    }
    let mut peaks = json!({});
    let mut enforced_memory = false;
    for (name, binding) in run.resource_contract.as_object().ok_or_else(invalid)? {
        let Some(kind) = binding["kind"]
            .as_str()
            .filter(|kind| matches!(*kind, "memory" | "tmpfs"))
        else {
            continue;
        };
        if binding["unit"] != "bytes"
            || run.resource_receipt["applied"][name].as_u64().is_none()
            || run.resource_receipt["peak"][name].as_u64().is_none()
        {
            continue;
        }
        let mut peak = run.resource_receipt["peak"][name].as_u64().unwrap();
        if limit_hit(run, name, kind) {
            peak = peak.max(run.resources[name]);
        }
        peaks[name] = json!({"kind":kind,"peak":peak});
        enforced_memory |= kind == "memory";
    }
    if !enforced_memory {
        return Ok(());
    }
    let decision = decision(connection, run)?;
    let identity = decision["identity"].to_string();
    connection.execute("INSERT OR IGNORE INTO claim_samples(identity_json,run_id,attempt,observed_at,peaks_json)
        VALUES (?1,?2,?3,?4,?5)",params![identity,run.run_id,
        if decision["retried"]==true {2} else {1},
        if hit {now(connection)?} else {run.finished_at.clone().unwrap_or(now(connection)?)},peaks.to_string()])
        .map_err(map_database_error)?;
    prune(connection, &identity)
}

pub fn retain(connection: &Connection, run: &RunRecord) -> Result<()> {
    let decision = decision(connection, run)?;
    if decision["enabled"] == true
        && decision["retried"] == false
        && decision["submitted"] != decision["learned"]
    {
        connection
            .execute(
                "UPDATE run_claims SET environment_json=?1 WHERE run_id=?2",
                params![serde_json::to_string(&run.environment).unwrap(), run.run_id],
            )
            .map_err(map_database_error)?;
    }
    Ok(())
}

pub fn release(connection: &Connection, id: &str) -> Result<()> {
    connection
        .execute(
            "UPDATE run_claims SET environment_json=NULL WHERE run_id=?1",
            params![id],
        )
        .map_err(map_database_error)?;
    Ok(())
}

// Called only after the worker group has emptied and all backends were reclaimed,
// inside the same transaction that would otherwise commit the terminal verdict.
pub enum Retry {
    None,
    Queued,
    Unavailable,
}

pub fn retry(
    connection: &Connection,
    run: &RunRecord,
    status: &str,
    reason: Option<&str>,
    paths: &crate::store::Paths,
) -> Result<Retry> {
    let mut decision = decision(connection, run)?;
    if publication_authority(connection, run)?
        || run.cancel_requested
        || !matches!(status, "passed" | "failed")
        || !matches!(reason, None | Some("gate-failed" | "memory-oom"))
        || decision["enabled"] != true
        || decision["retried"] != false
        || crate::preempt::reclaim_failed(&run.resource_receipt)
    {
        return Ok(Retry::None);
    }
    let reduced_hit = run.resources.iter().any(|(name, units)| {
        decision["submitted"][name]
            .as_u64()
            .is_some_and(|cap| cap > *units)
            && run.resource_contract[name]["kind"]
                .as_str()
                .is_some_and(|kind| {
                    matches!(kind, "memory" | "tmpfs") && limit_hit(run, name, kind)
                })
    });
    if !reduced_hit {
        return Ok(Retry::None);
    }
    let environment: Option<String> = connection
        .query_row(
            "SELECT environment_json FROM run_claims WHERE run_id=?1",
            params![run.run_id],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    let environment = environment.ok_or_else(invalid)?;
    let environment_values: BTreeMap<String, String> =
        serde_json::from_str(&environment).map_err(|_| invalid())?;
    record(connection, run, status, reason, true)?;
    let submitted = resource_map(&decision["submitted"]).ok_or_else(invalid)?;
    let owner = crate::store::owner_info(paths)?;
    if let Err(error) =
        crate::store::validate_claim_placement(&submitted, &run.kind, &environment_values, &owner)
    {
        if error.code != "broker-resource-unavailable" {
            return Err(error);
        }
        return Ok(Retry::Unavailable);
    }
    decision["retried"] = json!(true);
    decision["retry_receipt"] = run.resource_receipt.clone();
    connection
        .execute(
            "UPDATE runs SET status='queued',phase='queued',started_at=NULL,finished_at=NULL,
        exit_status=NULL,reported_exit_status=NULL,failure_reason=NULL,gate_exit_status=NULL,gate_run_id=NULL,
        worker_pid=NULL,worker_start_token=NULL,resource_state_json='{}',resources_json=?1,
        resource_receipt_json=?2,environment_json=?3 WHERE run_id=?4",
            params![
                serde_json::to_string(&submitted).unwrap(),
                initial_receipt(&submitted).to_string(),
                environment,
                run.run_id
            ],
        )
        .map_err(map_database_error)?;
    connection
        .execute(
            "UPDATE run_claims SET decision_json=?1,environment_json=NULL WHERE run_id=?2",
            params![decision.to_string(), run.run_id],
        )
        .map_err(map_database_error)?;
    Ok(Retry::Queued)
}

/// Publication is sticky for the worker's whole batch, including members that
/// already finished or left the active slice before a later gate hits its limit.
pub fn publication_authority(connection: &Connection, run: &RunRecord) -> Result<bool> {
    let recorded: bool = connection
        .query_row(
            "SELECT publication_authority FROM run_claims WHERE run_id=?1",
            params![run.run_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(map_database_error)?
        .unwrap_or(false);
    Ok(recorded || (run.kind == "land" && run.phase == "publishing"))
}

pub fn mark_publication(connection: &Connection, run: &RunRecord) -> Result<()> {
    let owners = crate::store::active_batch_owners(connection)?;
    let leader = owners.get(&run.run_id).unwrap_or(&run.run_id);
    let changed = connection
        .execute(
            "UPDATE run_claims SET publication_authority=1 WHERE run_id=?1",
            params![leader],
        )
        .map_err(map_database_error)?;
    if changed == 0 {
        // A queued row retained across the current-release upgrade may predate
        // learning metadata. Freeze its existing decision when it first publishes.
        let old = crate::store::load_run(connection, leader)?;
        insert(connection, leader, &decision(connection, &old)?)?;
        connection
            .execute(
                "UPDATE run_claims SET publication_authority=1 WHERE run_id=?1",
                params![leader],
            )
            .map_err(map_database_error)?;
    }
    Ok(())
}

pub fn recover(connection: &Connection) -> Result<()> {
    connection
        .execute(
            "UPDATE run_claims SET environment_json=NULL WHERE run_id NOT IN
        (SELECT run_id FROM runs WHERE status='running')",
            [],
        )
        .map_err(map_database_error)?;
    prune(connection, "")
}

/// A gate must obtain a fresh broker measurement before it can publish. The
/// authenticated phase callback waits across a scheduler observation, so a fast
/// successful gate cannot publish between the last periodic sample and its exit.
/// Every caller owns a phase transaction; pending/refused checkpoints commit the
/// request before returning their explicit handback.
pub fn gate_checkpoint(connection: &Connection, run: &RunRecord) -> Result<()> {
    let decision = decision(connection, run)?;
    let remote = crate::overflow::live_placements(connection)?.contains_key(&run.run_id);
    if remote && !overflow_complete(connection, run)? {
        return Err(AppError::new(
            "resource-enforcement-failed",
            "the overflow gate did not finish its enforced resource measurement",
        ));
    }
    if decision["enabled"] != true
        || decision["retried"] == true
        || decision["submitted"] == decision["learned"]
        || run.resources == resource_map(&decision["submitted"]).ok_or_else(invalid)?
    {
        return Ok(());
    }
    if !remote && run.resource_state.is_empty() {
        return Ok(());
    }
    let state: i64 = connection
        .query_row(
            "SELECT sample_state FROM run_claims WHERE run_id=?1",
            params![run.run_id],
            |row| row.get(0),
        )
        .map_err(map_database_error)?;
    if !remote && state != 2 {
        connection
            .execute(
                "UPDATE run_claims SET sample_state=1 WHERE run_id=?1",
                params![run.run_id],
            )
            .map_err(map_database_error)?;
        connection
            .execute_batch("COMMIT")
            .map_err(map_database_error)?;
        return Err(AppError::new(
            "broker-claim-sample-pending",
            "waiting for the broker's gate resource measurement",
        ));
    }
    connection
        .execute(
            "UPDATE run_claims SET sample_state=0 WHERE run_id=?1",
            params![run.run_id],
        )
        .map_err(map_database_error)?;
    let hit = run.resources.iter().any(|(name, units)| {
        decision["submitted"][name]
            .as_u64()
            .is_some_and(|cap| cap > *units)
            && run.resource_contract[name]["kind"]
                .as_str()
                .is_some_and(|kind| {
                    matches!(kind, "memory" | "tmpfs") && limit_hit(run, name, kind)
                })
    });
    if hit {
        connection
            .execute(
                "UPDATE runs SET failure_reason='learned-limit-hit' WHERE run_id=?1",
                params![run.run_id],
            )
            .map_err(map_database_error)?;
        connection
            .execute_batch("COMMIT")
            .map_err(map_database_error)?;
        return Err(AppError::new(
            "broker-learned-limit-hit",
            "gate hit its learned envelope; publication is refused until a retry at the submitted claim",
        ));
    }
    if run.resource_receipt["events"]
        .as_array()
        .is_some_and(|events| {
            events
                .iter()
                .any(|event| event["stage"] == "usage" && event["status"] == "failed")
        })
    {
        return Err(AppError::new(
            "resource-enforcement-failed",
            "gate resource measurement failed",
        ));
    }
    Ok(())
}

pub fn sampled(connection: &Connection, id: &str) -> Result<()> {
    connection
        .execute(
            "UPDATE run_claims SET sample_state=2 WHERE run_id=?1 AND sample_state=1",
            params![id],
        )
        .map_err(map_database_error)?;
    Ok(())
}
