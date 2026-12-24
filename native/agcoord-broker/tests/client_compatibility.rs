mod support;

use serde_json::json;
use std::fs;
use std::io::Read;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use support::connect_broker_socket;

const HANG_GUARD: Duration = Duration::from_secs(120);
const BROKER: &str = env!("CARGO_BIN_EXE_agcoord-broker");

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new(name: &str) -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "agcoord-native-client-{name}-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct BrokerGuard(u32);

impl Drop for BrokerGuard {
    fn drop(&mut self) {
        if !Path::new(&format!("/proc/{}", self.0)).exists() {
            return;
        }
        let _ = Command::new("/bin/kill")
            .args(["-TERM", &self.0.to_string()])
            .status();
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if !Path::new(&format!("/proc/{}", self.0)).exists() {
                return;
            }
            thread::sleep(Duration::from_millis(20));
        }
        let _ = Command::new("/bin/kill")
            .args(["-KILL", &self.0.to_string()])
            .status();
    }
}

struct StateOwnerGuard(PathBuf);

impl Drop for StateOwnerGuard {
    fn drop(&mut self) {
        if let Some((guard, _owner)) = owner_guard(&self.0) {
            drop(guard);
        }
    }
}

struct ReleaseGuard(PathBuf);

impl Drop for ReleaseGuard {
    fn drop(&mut self) {
        let _ = fs::write(&self.0, "release\n");
    }
}

fn nix_uid() -> u32 {
    // Safe: getuid() cannot fail and touches no shared state.
    unsafe { libc::getuid() }
}

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

fn git(checkout: &Path, arguments: &[&str]) {
    let result = Command::new("git")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .args(arguments)
        .current_dir(checkout)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "git {:?} failed: {}",
        arguments,
        String::from_utf8_lossy(&result.stderr)
    );
}

fn git_output(checkout: &Path, arguments: &[&str]) -> String {
    let result = Command::new("git")
        .args(arguments)
        .current_dir(checkout)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "git {:?} failed: {}",
        arguments,
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap().trim().to_owned()
}

fn initialize_checkout(path: &Path) {
    fs::create_dir(path).unwrap();
    git(path, &["init", "-q"]);
    git(path, &["config", "user.name", "Native Client Test"]);
    git(
        path,
        &["config", "user.email", "native-client@example.invalid"],
    );
    fs::write(path.join("tracked.txt"), "tracked\n").unwrap();
    git(path, &["add", "tracked.txt"]);
    git(path, &["commit", "-q", "-m", "initial"]);
}

fn python_cli(arguments: &[String]) -> Output {
    python_cli_with_env(arguments, &[])
}

fn python_cli_with_env(arguments: &[String], environment: &[(&str, &str)]) -> Output {
    let mut command = Command::new("python3");
    command
        .args(["-m", "agcoord"])
        .args(arguments)
        .env("PYTHONPATH", repository_root().join("src"))
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env_remove("AGCOORD_RUN_ID")
        .env_remove("AGCOORD_RUN_KIND")
        .env_remove("AGCOORD_STATE_DIR");
    for (name, value) in environment {
        command.env(name, value);
    }
    command.output().unwrap()
}

fn python_command(arguments: &[String]) -> Output {
    Command::new("python3")
        .args(arguments)
        .env("PYTHONPATH", repository_root().join("src"))
        .env_remove("AGCOORD_RUN_ID")
        .env_remove("AGCOORD_RUN_KIND")
        .env_remove("AGCOORD_STATE_DIR")
        .output()
        .unwrap()
}

fn installed_broker(temporary: &TestDirectory) -> PathBuf {
    let selected = temporary.path().join("agcoord-broker");
    fs::copy(BROKER, &selected).unwrap();
    fs::set_permissions(&selected, fs::Permissions::from_mode(0o755)).unwrap();
    selected
}

struct RunningBroker(Child);

impl RunningBroker {
    fn start(state: &Path, executable: &Path) -> Self {
        let mut broker = Self(
            Command::new(executable)
                .args(["serve", "--state-dir"])
                .arg(state)
                .args(["--capacity", "jobs=1", "--idle-timeout", "120"])
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .expect("start native broker"),
        );
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            if let Some(status) = broker.0.try_wait().unwrap() {
                let mut stderr = String::new();
                if let Some(mut pipe) = broker.0.stderr.take() {
                    let _ = pipe.read_to_string(&mut stderr);
                }
                panic!("native broker exited before serving ({status}): {stderr}");
            }
            // Wait for the socket before reading the spool, then require this broker's
            // serving owner and snapshot.
            if connect_broker_socket(state).is_ok()
                && fs::read_to_string(state.join("broker.owner"))
                    .is_ok_and(|record| record.lines().any(|line| line == "phase=serving"))
            {
                let snapshot = Command::new(executable)
                    .args(["snapshot", "--state-dir"])
                    .arg(state)
                    .output()
                    .unwrap();
                if snapshot.status.success()
                    && parse_json_output(&snapshot)["broker_pid"] == json!(broker.0.id())
                {
                    return broker;
                }
            }
            assert!(
                Instant::now() < deadline,
                "native broker did not expose a snapshot"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
}

#[track_caller]
fn wait_for(mut condition: impl FnMut() -> bool) {
    let caller = std::panic::Location::caller();
    let deadline = Instant::now() + HANG_GUARD;
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "the condition waited for at {caller} was not satisfied within {HANG_GUARD:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[track_caller]
fn wait_for_active_ready(
    ready: &Path,
    active: &mut Option<thread::JoinHandle<Output>>,
    subject: &str,
) {
    wait_for(|| {
        if ready.exists() {
            return true;
        }
        if active.as_ref().is_some_and(thread::JoinHandle::is_finished) {
            let result = active.take().unwrap().join().unwrap();
            panic!(
                "{subject} exited before becoming ready ({}):\nstdout={}\nstderr={}",
                result.status,
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
        }
        false
    });
}

impl Drop for RunningBroker {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

fn write_config(state: &Path, broker: &Path, capacities: serde_json::Value) {
    fs::create_dir_all(state).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "capacities": capacities,
            "native_broker": {
                "path": broker,
                "allow_development": true
            }
        }))
        .unwrap(),
    )
    .unwrap();
}

fn assert_success(result: &Output, subject: &str) {
    assert!(
        result.status.success(),
        "{subject} failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
}

fn parse_json_output(result: &Output) -> serde_json::Value {
    serde_json::from_slice(&result.stdout).unwrap_or_else(|error| {
        panic!(
            "invalid JSON output ({error}): {}",
            String::from_utf8_lossy(&result.stdout)
        )
    })
}

fn owner_guard(state: &Path) -> Option<(BrokerGuard, String)> {
    let raw = fs::read_to_string(state.join("broker.owner")).ok()?;
    let pid = raw
        .lines()
        .find_map(|line| line.strip_prefix("pid="))?
        .parse()
        .ok()?;
    Some((BrokerGuard(pid), raw))
}

#[test]
fn python_cli_autostarts_the_selected_native_broker_and_runs_a_check() {
    let temporary = TestDirectory::new("autostart");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let marker = temporary.path().join("ran.txt");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1}));

    let result = python_cli(&[
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "run".to_owned(),
        "--label".to_owned(),
        "native autostart check".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--resource".to_owned(),
        "jobs=1".to_owned(),
        "--".to_owned(),
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "printf 'native client\\n' >\"$1\"".to_owned(),
        "agcoord-test".to_owned(),
        marker.to_string_lossy().into_owned(),
    ]);
    let owner = owner_guard(&state);
    assert!(
        result.status.success(),
        "client failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(fs::read_to_string(&marker).unwrap(), "native client\n");
    let (_guard, owner) = owner.expect("client did not start a broker");
    assert!(owner.contains("protocol=5\n"));
    assert!(owner.contains("implementation=rust-native\n"));
}

#[test]
fn python_public_commands_keep_the_protocol_five_json_contract() {
    let temporary = TestDirectory::new("commands");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1}));
    let _broker = RunningBroker::start(&state, &selected_broker);

    let check = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "run".to_owned(),
        "--label".to_owned(),
        "native command contract".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--".to_owned(),
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "printf 'native transcript\\n'".to_owned(),
    ]);
    assert_success(&check, "native check");
    let check_row = parse_json_output(&check);
    assert_eq!(check_row["status"], "passed");
    assert_eq!(check_row["kind"], "check");
    assert!(check_row["caller_pid"].as_u64().is_some());
    let run_id = check_row["run_id"].as_str().unwrap().to_owned();

    let shown = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "show".to_owned(),
        run_id.clone(),
    ]);
    assert_success(&shown, "native json show");
    let shown_row = parse_json_output(&shown);
    assert_eq!(shown_row["run_id"], run_id);
    assert!(shown_row["batch"].is_null());

    let shown_plain = python_cli(&[
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "show".to_owned(),
        run_id.clone(),
    ]);
    assert_success(&shown_plain, "native plain show");
    let plain_text = String::from_utf8_lossy(&shown_plain.stdout);
    assert!(
        plain_text.contains(&format!("Run: {run_id}")),
        "{plain_text}"
    );
    assert!(plain_text.contains("Status: passed"), "{plain_text}");

    let log = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "log".to_owned(),
        run_id.clone(),
    ]);
    assert_success(&log, "native log");
    let log_page = parse_json_output(&log);
    assert_eq!(log_page["text"], "native transcript\n");
    assert_eq!(log_page["eof"], true);

    let full = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "full".to_owned(),
        "--label".to_owned(),
        "native full contract".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--".to_owned(),
        "/bin/true".to_owned(),
    ]);
    assert_success(&full, "native full");
    assert_eq!(parse_json_output(&full)["status"], "passed");

    let listed = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "list".to_owned(),
    ]);
    assert_success(&listed, "native list");
    let snapshot = parse_json_output(&listed);
    assert_eq!(snapshot["protocol"], 5);
    assert_eq!(snapshot["active"], json!([]));
    assert_eq!(snapshot["queued"], json!([]));
    assert_eq!(snapshot["recent"].as_array().unwrap().len(), 2);

    let cleared = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "clear".to_owned(),
    ]);
    assert_success(&cleared, "native clear");
    assert_eq!(parse_json_output(&cleared), json!({"cleared": 2}));

    let owner = fs::read_to_string(state.join("broker.owner")).expect("native owner disappeared");
    assert!(owner.contains("protocol=5\n"));
}

#[test]
fn native_broker_reclaims_a_crashed_child_cpu_controller_and_returns_tokens() {
    let temporary = TestDirectory::new("leases");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let report = temporary.path().join("lease-report.json");
    let marker = temporary.path().join("crashed-controller-acquired");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1, "cpu": 2}));

    let source = r#"
import json
import os
from pathlib import Path
import subprocess
import sys

from agcoord.queue import CoordinatorClient

state, report, marker = sys.argv[1:]
child_source = r'''
import os
from pathlib import Path
from agcoord.queue import CoordinatorClient

client = CoordinatorClient(state_dir=os.environ["AGCOORD_STATE_DIR"], autostart=False)
lease = client.acquire_child_cpu_lease(2, timeout=120)
Path(os.environ["LEASE_MARKER"]).touch()
os._exit(17)
'''
environment = dict(os.environ)
environment["LEASE_MARKER"] = marker
controller = subprocess.Popen([sys.executable, "-c", child_source], env=environment)
if controller.wait(timeout=120) != 17:
    raise AssertionError("crash controller returned an unexpected status")
if not Path(marker).exists():
    raise AssertionError("crash controller never acquired its lease")

client = CoordinatorClient(state_dir=state, autostart=False)
with client.acquire_child_cpu_lease(2, timeout=120) as recovered:
    grant = {"granted": recovered.granted, "full": recovered.full}
leases = client.child_cpu_leases(os.environ["AGCOORD_RUN_ID"], include_terminal=True)
Path(report).write_text(json.dumps({
    "grant": grant,
    "statuses": sorted(lease["status"] for lease in leases),
}), encoding="utf-8")
"#;
    let result = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "run".to_owned(),
        "--label".to_owned(),
        "child CPU lease crash recovery".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--resource".to_owned(),
        "cpu=2".to_owned(),
        "--".to_owned(),
        "python3".to_owned(),
        "-c".to_owned(),
        source.to_owned(),
        state.to_string_lossy().into_owned(),
        report.to_string_lossy().into_owned(),
        marker.to_string_lossy().into_owned(),
    ]);
    assert_success(&result, "native child CPU lease run");
    assert_eq!(parse_json_output(&result)["status"], "passed");
    let observed: serde_json::Value = serde_json::from_slice(&fs::read(&report).unwrap()).unwrap();
    assert_eq!(observed["grant"], json!({"granted": 2, "full": true}));
    assert_eq!(observed["statuses"], json!(["cancelled", "released"]));

    let (_guard, _owner) = owner_guard(&state).expect("native owner disappeared");
}

#[test]
fn atomic_land_keeps_gate_and_publication_inside_one_native_admission() {
    let temporary = TestDirectory::new("land");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let target_checkout = temporary.path().join("target-checkout");
    let remote = temporary.path().join("origin.git");
    let bin = temporary.path().join("bin");
    let events = temporary.path().join("events.txt");
    let selected_broker = installed_broker(&temporary);
    fs::create_dir(&bin).unwrap();
    git(
        temporary.path(),
        &["init", "--bare", remote.to_str().unwrap()],
    );
    initialize_checkout(&checkout);
    git(
        &checkout,
        &["remote", "add", "origin", remote.to_str().unwrap()],
    );
    git(&checkout, &["branch", "-M", "main"]);
    git(&checkout, &["push", "-u", "origin", "main"]);
    git(&checkout, &["switch", "-c", "feature/native-land"]);
    fs::write(checkout.join("tracked.txt"), "candidate\n").unwrap();
    git(&checkout, &["add", "tracked.txt"]);
    git(&checkout, &["commit", "-q", "-m", "candidate"]);
    git(&checkout, &["push", "-u", "origin", "feature/native-land"]);
    let head = git_output(&checkout, &["rev-parse", "HEAD"]);
    git(
        temporary.path(),
        &[
            "clone",
            "--branch",
            "main",
            remote.to_str().unwrap(),
            target_checkout.to_str().unwrap(),
        ],
    );
    git(
        &target_checkout,
        &["config", "user.name", "AGCoord target test"],
    );
    git(
        &target_checkout,
        &["config", "user.email", "target@example.invalid"],
    );
    fs::write(target_checkout.join("target.txt"), "advanced\n").unwrap();
    git(&target_checkout, &["add", "target.txt"]);
    git(&target_checkout, &["commit", "-q", "-m", "advance target"]);
    let advanced_main = git_output(&target_checkout, &["rev-parse", "HEAD"]);
    git(&target_checkout, &["push", "origin", "main"]);
    write_config(&state, &selected_broker, json!({"jobs": 1}));

    let gh = bin.join("gh");
    fs::write(
        &gh,
        r#"#!/usr/bin/env python3
import json
import os
from pathlib import Path
import subprocess
import sys

arguments = sys.argv[1:]
raw_input = sys.stdin.read()
payload = json.loads(raw_input) if raw_input else None

if arguments[:2] == ["pr", "view"]:
    observed = subprocess.run(
        ["git", "ls-remote", "origin", f"refs/heads/{os.environ['AGCOORD_TEST_BRANCH']}"],
        check=True,
        text=True,
        capture_output=True,
    ).stdout.strip()
    print(json.dumps({
        "number": int(arguments[2]),
        "state": "OPEN",
        "isDraft": False,
        "baseRefName": "main",
        "headRefName": os.environ["AGCOORD_TEST_BRANCH"],
        "headRefOid": observed.split()[0],
        "isCrossRepository": False,
        "title": "Native atomic land",
        "headRepositoryOwner": {"login": "native-test"},
    }))
elif arguments[:2] == ["repo", "view"]:
    print(json.dumps({"id": "R_native_test", "nameWithOwner": "test/repository"}))
elif arguments[:3] == ["api", "--method", "POST"]:
    print(json.dumps({
        "sha": "c" * 40,
        "tree": {"sha": payload["tree"]},
        "parents": [{"sha": parent} for parent in payload["parents"]],
    }))
elif arguments[:2] == ["api", "graphql"]:
    with Path(os.environ["AGCOORD_TEST_EVENTS"]).open("a", encoding="utf-8") as stream:
        stream.write("publish\n")
    mutation = payload["variables"]["input"]["clientMutationId"]
    print(json.dumps({"data": {"updateRefs": {"clientMutationId": mutation}}}))
elif arguments[:1] == ["api"] and "/compare/" in arguments[1]:
    print(json.dumps({"merge_base_commit": {"sha": "0" * 40}}))
else:
    print(f"unexpected gh arguments: {arguments!r}", file=sys.stderr)
    raise SystemExit(93)
"#,
    )
    .unwrap();
    fs::set_permissions(&gh, fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!(
        "{}:{}",
        bin.to_string_lossy(),
        std::env::var("PATH").unwrap_or_else(|_| "/usr/bin:/bin".to_owned())
    );
    let gate = format!("printf 'gate\\n' >>'{}'", events.to_string_lossy());
    let result = python_cli_with_env(
        &[
            "--json".to_owned(),
            "--state-dir".to_owned(),
            state.to_string_lossy().into_owned(),
            "land".to_owned(),
            "123".to_owned(),
            "--checkout".to_owned(),
            checkout.to_string_lossy().into_owned(),
            "--label".to_owned(),
            "native atomic land".to_owned(),
            "--".to_owned(),
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            gate,
        ],
        &[
            ("PATH", &path),
            ("AGCOORD_TEST_BRANCH", "feature/native-land"),
            ("AGCOORD_TEST_HEAD", &head),
            ("AGCOORD_TEST_EVENTS", events.to_str().unwrap()),
        ],
    );
    assert_success(&result, "native atomic land");
    let row = parse_json_output(&result);
    assert_eq!(row["status"], "passed");
    assert_eq!(row["kind"], "land");
    assert_eq!(row["phase"], "complete");
    assert_eq!(row["gate_exit_status"], 0);
    let synchronized_head = row["head_sha"].as_str().unwrap();
    assert_ne!(synchronized_head, head);
    assert_eq!(git_output(&checkout, &["rev-parse", "HEAD"]), head);
    assert_eq!(
        git_output(&checkout, &["show", "-s", "--format=%P", synchronized_head])
            .split_whitespace()
            .collect::<Vec<_>>(),
        vec![head.as_str(), advanced_main.as_str()]
    );
    assert_eq!(
        git_output(
            &checkout,
            &["ls-remote", "origin", "refs/heads/feature/native-land"]
        )
        .split_whitespace()
        .next()
        .unwrap(),
        synchronized_head
    );
    assert_eq!(
        row["publication"],
        json!({"adapter": "github", "request": 123})
    );
    assert_eq!(
        row["command"],
        json!([
            "/bin/sh",
            "-c",
            format!("printf 'gate\\n' >>'{}'", events.to_string_lossy())
        ])
    );
    assert_eq!(fs::read_to_string(&events).unwrap(), "gate\npublish\n");

    let (_guard, _owner) = owner_guard(&state).expect("native owner disappeared");
}

#[test]
fn native_cancellation_reclaims_an_active_child_cpu_lease() {
    let temporary = TestDirectory::new("cancel-lease");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let ready = temporary.path().join("ready");
    let worker = temporary.path().join("worker.py");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1, "cpu": 2}));
    fs::write(
        &worker,
        r#"import os
from pathlib import Path
import time
from agcoord.queue import CoordinatorClient

client = CoordinatorClient(state_dir=os.environ["AGCOORD_STATE_DIR"], autostart=False)
client.acquire_child_cpu_lease(2, timeout=120)
Path(os.environ["LEASE_READY"]).touch()
while True:
    time.sleep(1)
"#,
    )
    .unwrap();
    let submitter = r#"
import os
import sys
from agcoord.queue import CoordinatorClient

state, checkout, worker, ready = sys.argv[1:]
environment = dict(os.environ)
environment["LEASE_READY"] = ready
run_id = CoordinatorClient(state_dir=state, autostart=True).submit(
    [sys.executable, worker],
    checkout=checkout,
    label="cancellable child CPU lease",
    resources={"cpu": 2},
    environment=environment,
)
print(run_id)
"#;
    let submitted = python_command(&[
        "-c".to_owned(),
        submitter.to_owned(),
        state.to_string_lossy().into_owned(),
        checkout.to_string_lossy().into_owned(),
        worker.to_string_lossy().into_owned(),
        ready.to_string_lossy().into_owned(),
    ]);
    assert_success(&submitted, "native cancellable submission");
    let run_id = String::from_utf8(submitted.stdout)
        .unwrap()
        .trim()
        .to_owned();
    assert!(run_id.starts_with("check-"));
    wait_for(|| ready.exists());

    let cancelled = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "cancel".to_owned(),
        run_id.clone(),
    ]);
    assert_success(&cancelled, "native cancellation");
    assert_eq!(parse_json_output(&cancelled)["cancel_requested"], true);

    let deadline = Instant::now() + HANG_GUARD;
    let terminal = loop {
        let shown = python_cli(&[
            "--json".to_owned(),
            "--state-dir".to_owned(),
            state.to_string_lossy().into_owned(),
            "show".to_owned(),
            run_id.clone(),
        ]);
        assert_success(&shown, "native cancellation status");
        let row = parse_json_output(&shown);
        if row["status"] == "cancelled" {
            break row;
        }
        assert!(
            Instant::now() < deadline,
            "cancelled run did not become terminal: {row}"
        );
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(terminal["exit_status"], 130);

    let leases = python_command(&[
        "-c".to_owned(),
        "import json,sys; from agcoord.queue import CoordinatorClient; print(json.dumps(CoordinatorClient(state_dir=sys.argv[1], autostart=False).child_cpu_leases(sys.argv[2], include_terminal=True)))".to_owned(),
        state.to_string_lossy().into_owned(),
        run_id,
    ]);
    assert_success(&leases, "native terminal lease query");
    let lease_rows = parse_json_output(&leases);
    assert_eq!(lease_rows.as_array().unwrap().len(), 1);
    assert_eq!(lease_rows[0]["status"], "cancelled");

    let (_guard, _owner) = owner_guard(&state).expect("native owner disappeared");
}

#[test]
fn concurrent_first_clients_converge_on_one_native_owner() {
    let temporary = TestDirectory::new("autostart-race");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 2}));

    let state_text = state.to_string_lossy().into_owned();
    let checkout_text = checkout.to_string_lossy().into_owned();
    let clients = (0..2)
        .map(|index| {
            let state = state_text.clone();
            let checkout = checkout_text.clone();
            thread::spawn(move || {
                python_cli(&[
                    "--json".to_owned(),
                    "--state-dir".to_owned(),
                    state,
                    "run".to_owned(),
                    "--label".to_owned(),
                    format!("racing client {index}"),
                    "--checkout".to_owned(),
                    checkout,
                    "--".to_owned(),
                    "/bin/true".to_owned(),
                ])
            })
        })
        .collect::<Vec<_>>();
    for (index, client) in clients.into_iter().enumerate() {
        let result = client.join().unwrap();
        assert_success(&result, &format!("racing client {index}"));
        assert_eq!(parse_json_output(&result)["status"], "passed");
    }
    let (_guard, owner) = owner_guard(&state).expect("racing clients left no owner");
    assert_eq!(
        owner
            .lines()
            .filter(|line| line.starts_with("pid="))
            .count(),
        1
    );
    let listed = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "list".to_owned(),
    ]);
    assert_success(&listed, "post-race list");
    assert_eq!(
        parse_json_output(&listed)["recent"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn durable_drain_rejects_native_submissions_then_resumes_by_exact_id() {
    let temporary = TestDirectory::new("durable-drain");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let ready = temporary.path().join("ready");
    let release = temporary.path().join("release");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1}));

    let state_for_run = state.clone();
    let checkout_for_run = checkout.clone();
    let ready_for_run = ready.clone();
    let release_for_run = release.clone();
    let mut active = Some(thread::spawn(move || {
        python_cli(&[
            "--json".to_owned(),
            "--state-dir".to_owned(),
            state_for_run.to_string_lossy().into_owned(),
            "run".to_owned(),
            "--label".to_owned(),
            "native drain survivor".to_owned(),
            "--checkout".to_owned(),
            checkout_for_run.to_string_lossy().into_owned(),
            "--".to_owned(),
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            "touch \"$1\"; while [ ! -e \"$2\" ]; do sleep 0.02; done".to_owned(),
            "agcoord-drain".to_owned(),
            ready_for_run.to_string_lossy().into_owned(),
            release_for_run.to_string_lossy().into_owned(),
        ])
    }));
    wait_for_active_ready(&ready, &mut active, "native pre-drain worker");

    let caller_pid = std::process::id().to_string();
    let queued = Command::new(&selected_broker)
        .args([
            "submit",
            "--state-dir",
            state.to_str().unwrap(),
            "--run-id",
            "check-native-drain-cancel",
            "--kind",
            "check",
            "--label",
            "native drain cancellation",
            "--repository-id",
            "repository",
            "--repository",
            checkout.to_str().unwrap(),
            "--worktree-id",
            "worktree",
            "--checkout",
            checkout.to_str().unwrap(),
            "--branch",
            "main",
            "--resource",
            "jobs=1",
            "--caller-pid",
            &caller_pid,
            "--",
            "/bin/false",
        ])
        .output()
        .unwrap();
    assert_success(&queued, "queued native drain cancellation target");

    let draining = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "drain".to_owned(),
        "--reason".to_owned(),
        "native host upgrade".to_owned(),
        "--no-wait".to_owned(),
    ]);
    assert_success(&draining, "native drain request");
    let draining = parse_json_output(&draining);
    assert_eq!(draining["state"], "draining");
    assert_eq!(draining["live"], 2);
    assert_eq!(draining["reason"], "native host upgrade");
    let drain_id = draining["drain_id"].as_str().unwrap().to_owned();

    let cancelled = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "cancel".to_owned(),
        "check-native-drain-cancel".to_owned(),
    ]);
    assert_success(&cancelled, "native cancellation during drain");
    let cancelled = parse_json_output(&cancelled);
    assert_eq!(cancelled["status"], "cancelled");
    assert_eq!(cancelled["exit_status"], 130);

    let refused = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "run".to_owned(),
        "--label".to_owned(),
        "refused while draining".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--".to_owned(),
        "/bin/true".to_owned(),
    ]);
    assert!(!refused.status.success());
    let refusal: serde_json::Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(refusal["code"], "broker-draining");
    assert!(refusal["message"].as_str().unwrap().contains("draining"));

    let direct_refusal = Command::new(&selected_broker)
        .args([
            "submit",
            "--state-dir",
            state.to_str().unwrap(),
            "--run-id",
            "check-direct-drain",
            "--kind",
            "check",
            "--label",
            "direct drain refusal",
            "--repository-id",
            "repository",
            "--repository",
            checkout.to_str().unwrap(),
            "--worktree-id",
            "worktree",
            "--checkout",
            checkout.to_str().unwrap(),
            "--branch",
            "main",
            "--resource",
            "jobs=1",
            "--caller-pid",
            &caller_pid,
            "--",
            "/bin/true",
        ])
        .output()
        .unwrap();
    assert!(!direct_refusal.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&direct_refusal.stderr).unwrap()["code"],
        "broker-draining"
    );

    fs::write(&release, "release\n").unwrap();
    let active = active.take().unwrap().join().unwrap();
    assert_success(&active, "native pre-drain worker");
    assert_eq!(parse_json_output(&active)["status"], "passed");

    let deadline = Instant::now() + HANG_GUARD;
    let drained = loop {
        let status = python_cli(&[
            "--json".to_owned(),
            "--state-dir".to_owned(),
            state.to_string_lossy().into_owned(),
            "drain".to_owned(),
            "--no-wait".to_owned(),
        ]);
        assert_success(&status, "native drain status");
        let status = parse_json_output(&status);
        if status["state"] == "drained" {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "native broker did not drain: {status}"
        );
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(drained["drain_id"], drain_id);
    assert_eq!(drained["live"], 0);
    assert!(drained["broker_pid"].is_null());

    let wrong_resume = python_cli(&[
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "resume".to_owned(),
        "drain-ffffffffffff".to_owned(),
    ]);
    assert!(!wrong_resume.status.success());
    assert!(String::from_utf8_lossy(&wrong_resume.stderr).contains("does not match"));

    let resumed = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "resume".to_owned(),
        drain_id.clone(),
    ]);
    assert_success(&resumed, "native resume");
    assert_eq!(
        parse_json_output(&resumed),
        json!({"state": "open", "drain_id": drain_id, "resumed": true})
    );

    let after = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "run".to_owned(),
        "--label".to_owned(),
        "post-resume check".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--".to_owned(),
        "/bin/true".to_owned(),
    ]);
    assert_success(&after, "post-resume native run");
    assert_eq!(parse_json_output(&after)["status"], "passed");
    let (_guard, _owner) = owner_guard(&state).expect("resumed broker disappeared");
}

#[test]
fn resume_cancels_an_active_draining_state_while_preserving_running_work() {
    let temporary = TestDirectory::new("resume-draining");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let ready = temporary.path().join("ready");
    let release = temporary.path().join("release");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 2}));

    let state_for_run = state.clone();
    let checkout_for_run = checkout.clone();
    let ready_for_run = ready.clone();
    let release_for_run = release.clone();
    let mut active = Some(thread::spawn(move || {
        python_cli(&[
            "--json".to_owned(),
            "--state-dir".to_owned(),
            state_for_run.to_string_lossy().into_owned(),
            "run".to_owned(),
            "--label".to_owned(),
            "running job across cancelled drain".to_owned(),
            "--checkout".to_owned(),
            checkout_for_run.to_string_lossy().into_owned(),
            "--".to_owned(),
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            "touch \"$1\"; while [ ! -e \"$2\" ]; do sleep 0.02; done".to_owned(),
            "agcoord-resume-draining".to_owned(),
            ready_for_run.to_string_lossy().into_owned(),
            release_for_run.to_string_lossy().into_owned(),
        ])
    }));
    wait_for_active_ready(&ready, &mut active, "running worker");

    let draining = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "drain".to_owned(),
        "--reason".to_owned(),
        "abortable host upgrade".to_owned(),
        "--no-wait".to_owned(),
    ]);
    assert_success(&draining, "drain start");
    let draining = parse_json_output(&draining);
    assert_eq!(draining["state"], "draining");
    assert_eq!(draining["live"], 1);
    let drain_id = draining["drain_id"].as_str().unwrap().to_owned();

    let wrong_resume = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "resume".to_owned(),
        "drain-ffffffffffff".to_owned(),
    ]);
    assert!(!wrong_resume.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&wrong_resume.stderr).unwrap()["code"],
        "broker-drain-id-mismatch"
    );

    let resumed = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "resume".to_owned(),
        drain_id.clone(),
    ]);
    assert_success(&resumed, "cancel active drain via resume");
    assert_eq!(
        parse_json_output(&resumed),
        json!({"state": "open", "drain_id": drain_id, "resumed": true})
    );

    let concurrent = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "run".to_owned(),
        "--label".to_owned(),
        "admitted while survivor still runs".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--".to_owned(),
        "/bin/true".to_owned(),
    ]);
    assert_success(&concurrent, "submission after cancelling drain");
    assert_eq!(parse_json_output(&concurrent)["status"], "passed");

    fs::write(&release, "release\n").unwrap();
    let active = active.take().unwrap().join().unwrap();
    assert_success(&active, "survivor run");
    assert_eq!(parse_json_output(&active)["status"], "passed");

    let after = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "run".to_owned(),
        "--label".to_owned(),
        "post-survivor check".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--".to_owned(),
        "/bin/true".to_owned(),
    ]);
    assert_success(&after, "submission after survivor completes");
    assert_eq!(parse_json_output(&after)["status"], "passed");
    let (_guard, _owner) = owner_guard(&state).expect("broker unexpectedly exited into drained");
}

#[test]
fn draining_native_spool_recovers_after_broker_crash() {
    let temporary = TestDirectory::new("drain-recovery");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let ready = temporary.path().join("ready");
    let release = temporary.path().join("release");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1}));
    let _cleanup = StateOwnerGuard(state.clone());
    let _release_cleanup = ReleaseGuard(release.clone());

    let state_for_run = state.clone();
    let checkout_for_run = checkout.clone();
    let ready_for_run = ready.clone();
    let release_for_run = release.clone();
    let mut active = Some(thread::spawn(move || {
        python_cli(&[
            "--json".to_owned(),
            "--state-dir".to_owned(),
            state_for_run.to_string_lossy().into_owned(),
            "run".to_owned(),
            "--label".to_owned(),
            "native drain crash survivor".to_owned(),
            "--checkout".to_owned(),
            checkout_for_run.to_string_lossy().into_owned(),
            "--".to_owned(),
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            "touch \"$1\"; while [ ! -e \"$2\" ]; do sleep 0.02; done".to_owned(),
            "agcoord-drain-recovery".to_owned(),
            ready_for_run.to_string_lossy().into_owned(),
            release_for_run.to_string_lossy().into_owned(),
        ])
    }));
    wait_for_active_ready(&ready, &mut active, "native recovery worker");

    let draining = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "drain".to_owned(),
        "--no-wait".to_owned(),
    ]);
    assert_success(&draining, "native recovery drain");
    let drain_id = parse_json_output(&draining)["drain_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let owner = fs::read_to_string(state.join("broker.owner")).unwrap();
    let crashed_pid = owner
        .lines()
        .find_map(|line| line.strip_prefix("pid="))
        .unwrap()
        .to_owned();
    assert!(
        Command::new("/bin/kill")
            .args(["-KILL", &crashed_pid])
            .status()
            .unwrap()
            .success()
    );
    wait_for(|| !Path::new(&format!("/proc/{crashed_pid}")).exists());

    fs::write(&release, "release\n").unwrap();
    let active = active.take().unwrap().join().unwrap();
    assert!(!active.status.success());
    let recovered = parse_json_output(&active);
    assert_eq!(recovered["status"], "interrupted");
    assert_eq!(recovered["failure_reason"], "worker-result-lost");

    let deadline = Instant::now() + HANG_GUARD;
    let drained = loop {
        let status = python_cli(&[
            "--json".to_owned(),
            "--state-dir".to_owned(),
            state.to_string_lossy().into_owned(),
            "drain".to_owned(),
            "--no-wait".to_owned(),
        ]);
        assert_success(&status, "recovered drain status");
        let status = parse_json_output(&status);
        if status["state"] == "drained" {
            break status;
        }
        assert!(
            Instant::now() < deadline,
            "replacement broker did not drain"
        );
        thread::sleep(Duration::from_millis(20));
    };
    assert_eq!(drained["drain_id"], drain_id);
    assert!(drained["broker_pid"].is_null());

    let resumed = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "resume".to_owned(),
        drain_id,
    ]);
    assert_success(&resumed, "recovered drain resume");
}

#[test]
fn a_stale_selected_binary_cannot_replace_or_command_the_live_owner() {
    let temporary = TestDirectory::new("stale-binary");
    let state = temporary.path().join("state");
    let selected_broker = installed_broker(&temporary);
    write_config(&state, &selected_broker, json!({"jobs": 1}));
    let _broker = RunningBroker::start(&state, &selected_broker);
    let original_owner = fs::read_to_string(state.join("broker.owner")).unwrap();

    let stale = temporary.path().join("stale-broker");
    let stale_identity = format!(
        concat!(
            r#"{{"name":"agcoord-broker","version":"{}","protocol":5,"#,
            r#""implementation":"rust-native","#,
            r#""build":"sha256:{}","target":"x86_64-unknown-linux-musl","sqlite":"3"}}"#,
        ),
        env!("CARGO_PKG_VERSION"),
        "0".repeat(64),
    );
    // A stale binary is a working broker whose build digest differs from the live owner's,
    // so it answers every other command exactly as the installed one does. What must refuse
    // it is the owner-identity mismatch, not an executable that cannot run a command.
    fs::write(
        &stale,
        format!(
            concat!(
                "#!/bin/sh\n",
                "if [ \"$1\" = identity ] && [ \"$2\" = --json ]; then\n",
                "  printf '%s\\n' '{}'\n",
                "  exit 0\n",
                "fi\n",
                "exec '{}' \"$@\"\n",
            ),
            stale_identity,
            selected_broker.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&stale, fs::Permissions::from_mode(0o755)).unwrap();
    write_config(&state, &stale, json!({"jobs": 1}));
    let refused = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "list".to_owned(),
    ]);
    assert!(!refused.status.success());
    let error = String::from_utf8_lossy(&refused.stderr);
    assert!(
        error.contains("does not match the selected executable"),
        "{error}"
    );
    assert!(error.contains("build"), "{error}");
    assert_eq!(
        fs::read_to_string(state.join("broker.owner")).unwrap(),
        original_owner
    );
}

#[test]
fn real_textual_refresh_renders_a_protocol_five_snapshot() {
    let temporary = TestDirectory::new("tui");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1}));
    let mut broker = RunningBroker::start(&state, &selected_broker);
    let check = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "run".to_owned(),
        "--label".to_owned(),
        "native TUI row".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--".to_owned(),
        "/bin/true".to_owned(),
    ]);
    assert_success(&check, "native TUI fixture");
    let run_id = parse_json_output(&check)["run_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let script = r##"
import asyncio
import json
import sys

from textual.widgets import DataTable, Static
from agcoord.queue import CoordinatorClient
from agcoord.tui import build_app

async def inspect():
    state, expected = sys.argv[1:]
    app = build_app(
        lambda: CoordinatorClient(state_dir=state, autostart=False),
        refresh_interval=60,
    )
    async with app.run_test(size=(100, 30)) as pilot:
        for _ in range(20):
            await pilot.pause()
            if list(app.workers):
                await app.workers.wait_for_complete()
            table = app.query_one("#gates", DataTable)
            if table.row_count:
                break
        table = app.query_one("#gates", DataTable)
        cells = [str(value) for value in table.get_row_at(0)]
        status = str(app.query_one("#gate-status", Static).content)
        print(json.dumps({
            "headers": [str(column.label) for column in table.columns.values()],
            "cells": cells,
            "status": status,
            "horizontal_scroll": table.max_scroll_x,
        }))
        if expected not in cells:
            raise AssertionError((expected, cells))

asyncio.run(inspect())
"##;
    let rendered = python_command(&[
        "-c".to_owned(),
        script.to_owned(),
        state.to_string_lossy().into_owned(),
        run_id,
    ]);
    assert_success(&rendered, "native Textual refresh");
    let observed = parse_json_output(&rendered);
    assert_eq!(
        observed["headers"],
        json!([
            "STATE", "KIND", "REPO", "RUN", "POOL", "BRANCH", "LABEL", "AGE", "DUR"
        ])
    );
    assert_eq!(observed["cells"][4], "local");
    assert_eq!(observed["horizontal_scroll"], 0);
    assert!(!observed["status"].as_str().unwrap().contains("unavailable"));
    assert!(
        broker.0.try_wait().unwrap().is_none(),
        "native owner exited"
    );
}

#[test]
fn pytest_xdist_uses_one_native_parent_lease_and_returns_it_on_failure() {
    let temporary = TestDirectory::new("xdist");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let reports = temporary.path().join("workers");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    fs::create_dir(&reports).unwrap();
    fs::write(
        checkout.join("conftest.py"),
        r#"import os
from pathlib import Path

def pytest_sessionstart(session):
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    if worker:
        (Path(os.environ["XDIST_REPORT"]) / worker).touch()
"#,
    )
    .unwrap();
    fs::write(
        checkout.join("test_native_xdist.py"),
        r#"import os

def test_one():
    assert os.environ.get("XDIST_FAIL") != "1"

def test_two():
    assert True
"#,
    )
    .unwrap();
    git(&checkout, &["add", "."]);
    git(&checkout, &["commit", "-q", "-m", "xdist fixture"]);
    write_config(&state, &selected_broker, json!({"jobs": 1, "cpu": 2}));

    let run = |failure: bool, report: &Path| {
        fs::create_dir(report).unwrap();
        python_cli_with_env(
            &[
                "--json".to_owned(),
                "--state-dir".to_owned(),
                state.to_string_lossy().into_owned(),
                "run".to_owned(),
                "--label".to_owned(),
                "native xdist check".to_owned(),
                "--checkout".to_owned(),
                checkout.to_string_lossy().into_owned(),
                "--resource".to_owned(),
                "cpu=2".to_owned(),
                "--".to_owned(),
                "python3".to_owned(),
                "-m".to_owned(),
                "pytest".to_owned(),
                "-q".to_owned(),
                "-p".to_owned(),
                "no:cacheprovider".to_owned(),
                "-n".to_owned(),
                "auto".to_owned(),
            ],
            &[
                ("PYTEST_XDIST_AUTO_NUM_WORKERS", "4"),
                ("XDIST_REPORT", report.to_str().unwrap()),
                ("XDIST_FAIL", if failure { "1" } else { "0" }),
            ],
        )
    };

    let success_report = reports.join("success");
    let success = run(false, &success_report);
    assert_success(&success, "successful native xdist run");
    let success_row = parse_json_output(&success);
    assert_eq!(success_row["status"], "passed");
    assert_eq!(
        fs::read_dir(&success_report)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from(["gw0".to_owned(), "gw1".to_owned()])
    );

    let failure_report = reports.join("failure");
    let failure = run(true, &failure_report);
    assert_eq!(failure.status.code(), Some(1));
    let failure_row = parse_json_output(&failure);
    assert_eq!(failure_row["status"], "failed");

    for row in [&success_row, &failure_row] {
        let run_id = row["run_id"].as_str().unwrap();
        let leases = python_command(&[
            "-c".to_owned(),
            "import json,sys; from agcoord.queue import CoordinatorClient; print(json.dumps(CoordinatorClient(state_dir=sys.argv[1], autostart=False).child_cpu_leases(sys.argv[2], include_terminal=True)))".to_owned(),
            state.to_string_lossy().into_owned(),
            run_id.to_owned(),
        ]);
        assert_success(&leases, "native xdist lease query");
        let leases = parse_json_output(&leases);
        assert_eq!(leases.as_array().unwrap().len(), 1);
        assert_eq!(leases[0]["run_id"], run_id);
        assert_eq!(leases[0]["status"], "released");
        assert_eq!(leases[0]["requested"], 2);
        assert_eq!(leases[0]["minimum"], 1);
        assert_eq!(leases[0]["granted"], 2);
        assert_eq!(leases[0]["full"], true);
    }
    let (_guard, _owner) = owner_guard(&state).expect("native owner disappeared");
}

#[test]
fn a_full_row_leaves_one_exact_terminal_record() {
    let temporary = TestDirectory::new("full-record");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1}));
    let head = git_output(&checkout, &["rev-parse", "HEAD"])
        .trim()
        .to_owned();

    let submitted = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "full".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--label".to_owned(),
        "release gate".to_owned(),
        "--".to_owned(),
        "/bin/true".to_owned(),
    ]);
    let (_guard, _owner) = owner_guard(&state).expect("full did not start a broker");
    assert_success(&submitted, "full submission");
    let row = parse_json_output(&submitted);
    assert_eq!(row["kind"], "full");
    assert_eq!(row["status"], "passed");

    let listed = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "list".to_owned(),
    ]);
    assert_success(&listed, "list after full");
    let snapshot = parse_json_output(&listed);
    assert_eq!(snapshot["active"].as_array().unwrap().len(), 0);
    assert_eq!(snapshot["queued"].as_array().unwrap().len(), 0);
    let recent = snapshot["recent"].as_array().unwrap();
    assert_eq!(recent.len(), 1, "{recent:?}");
    let record = &recent[0];
    assert_eq!(record["kind"], "full");
    assert_eq!(record["status"], "passed");
    assert_eq!(record["head_sha"], head);
    assert_ne!(record["checkout"], checkout.to_string_lossy().into_owned());
    assert_eq!(
        git_output(
            Path::new(record["checkout"].as_str().unwrap()),
            &["rev-parse", "HEAD"]
        ),
        head
    );
    assert_eq!(record["command"], json!(["/bin/true"]));
}

#[test]
fn an_undeclared_worker_scratch_root_is_absent_and_never_inherited() {
    let temporary = TestDirectory::new("scratch-root");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let report = temporary.path().join("scratch.txt");
    let inherited = temporary.path().join("caller-temp");
    let selected_broker = installed_broker(&temporary);
    fs::create_dir(&inherited).unwrap();
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1}));

    let submitted = python_cli_with_env(
        &[
            "--json".to_owned(),
            "--state-dir".to_owned(),
            state.to_string_lossy().into_owned(),
            "run".to_owned(),
            "--label".to_owned(),
            "undeclared scratch check".to_owned(),
            "--checkout".to_owned(),
            checkout.to_string_lossy().into_owned(),
            "--".to_owned(),
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            r#"printf 'tmpdir=[%s] tmp=[%s] temp=[%s]\n' "$TMPDIR" "$TMP" "$TEMP" >"$1""#
                .to_owned(),
            "agcoord-test".to_owned(),
            report.to_string_lossy().into_owned(),
        ],
        &[
            ("TMPDIR", inherited.to_str().unwrap()),
            ("TMP", inherited.to_str().unwrap()),
            ("TEMP", inherited.to_str().unwrap()),
        ],
    );
    let (_guard, _owner) = owner_guard(&state).expect("run did not start a broker");
    assert_success(&submitted, "undeclared scratch run");
    let row = parse_json_output(&submitted);
    let run_id = row["run_id"].as_str().unwrap().to_owned();

    let observed = fs::read_to_string(&report).unwrap();
    assert_eq!(
        observed.trim(),
        "tmpdir=[] tmp=[] temp=[]",
        "a run that declared no scratch received a temporary directory"
    );
    let worker_root = PathBuf::from("/tmp").join(format!("agcoord-{}", nix_uid()));
    assert!(
        !worker_root.join(&run_id).exists(),
        "an undeclared run left a scratch directory named after its run id"
    );
}

#[test]
fn a_dirty_checkout_is_refused_at_submission_without_a_row() {
    let temporary = TestDirectory::new("dirty-refusal");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let marker = temporary.path().join("must-not-run.txt");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1}));
    fs::write(checkout.join("untracked.txt"), "dirty\n").unwrap();

    let refused = python_cli(&[
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "full".to_owned(),
        "--label".to_owned(),
        "dirty checkout refusal".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--".to_owned(),
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "printf 'ran\\n' >\"$1\"".to_owned(),
        "agcoord-test".to_owned(),
        marker.to_string_lossy().into_owned(),
    ]);
    let owner = owner_guard(&state);

    assert_eq!(refused.status.code(), Some(2));
    let error = String::from_utf8_lossy(&refused.stderr).to_lowercase();
    assert!(
        error.contains("dirty") || error.contains("clean"),
        "refusal did not name the dirty checkout: {error}"
    );
    assert!(!marker.exists(), "the refused command still ran");

    if let Some((_guard, _record)) = owner {
        let listed = python_cli(&[
            "--json".to_owned(),
            "--state-dir".to_owned(),
            state.to_string_lossy().into_owned(),
            "list".to_owned(),
        ]);
        assert_success(&listed, "list after refusal");
        let snapshot = parse_json_output(&listed);
        assert_eq!(snapshot["active"].as_array().unwrap().len(), 0);
        assert_eq!(snapshot["queued"].as_array().unwrap().len(), 0);
        assert_eq!(snapshot["recent"].as_array().unwrap().len(), 0);
    }
}

#[test]
fn an_admitted_worker_cannot_nest_another_coordinated_submission() {
    let temporary = TestDirectory::new("no-nesting");
    let state = temporary.path().join("state");
    let other_state = temporary.path().join("other-state");
    let checkout = temporary.path().join("checkout");
    let report = temporary.path().join("nested.txt");
    let selected_broker = installed_broker(&temporary);
    initialize_checkout(&checkout);
    write_config(&state, &selected_broker, json!({"jobs": 1}));
    write_config(&other_state, &selected_broker, json!({"jobs": 1}));
    let _broker = RunningBroker::start(&state, &selected_broker);
    let source = repository_root().join("src");

    let submitted = python_cli(&[
        "--json".to_owned(),
        "--state-dir".to_owned(),
        state.to_string_lossy().into_owned(),
        "run".to_owned(),
        "--label".to_owned(),
        "outer admitted worker".to_owned(),
        "--checkout".to_owned(),
        checkout.to_string_lossy().into_owned(),
        "--".to_owned(),
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        concat!(
            r#"PYTHONPATH="$1" python3 -m agcoord --state-dir "$2" run "#,
            r#"--label "nested check" --checkout "$3" -- /bin/true >"$4" 2>&1; printf 'exit=%s\n' "$?" >>"$4""#,
        )
        .to_owned(),
        "agcoord-test".to_owned(),
        source.to_string_lossy().into_owned(),
        other_state.to_string_lossy().into_owned(),
        checkout.to_string_lossy().into_owned(),
        report.to_string_lossy().into_owned(),
    ]);
    assert_success(&submitted, "admitted worker run");

    let nested = fs::read_to_string(&report).unwrap();
    assert!(
        !nested.contains("exit=0\n"),
        "a nested coordinated submission succeeded: {nested}"
    );
    assert!(
        nested.contains("a coordinated job cannot submit another coordinated job"),
        "the refusal did not name the ownership rule: {nested}"
    );
    assert!(
        owner_guard(&other_state).is_none(),
        "the nested submission started a second broker"
    );
    assert!(
        !other_state.join("queue.sqlite3").exists(),
        "the nested submission created a queue in another state directory"
    );
}
