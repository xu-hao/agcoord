mod support;

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use support::connect_broker_socket;

const BROKER: &str = env!("CARGO_BIN_EXE_agcoord-broker");
const MIB: u64 = 1024 * 1024;
/// Longest a test waits for something its own actions make certain to happen: a broker that
/// starts, a run that reaches a status, a file a job writes, a lock the broker lets go of.
/// Reaching it means something hung. It is not a speed requirement: how fast the host runs
/// decides how long a test takes, never whether it passes, so it is far longer than any of
/// these takes on a starved host (the slowest, a three-gate batch bisection, needs about 16
/// seconds with a quarter of one CPU).
const HANG_GUARD: Duration = Duration::from_secs(120);
/// Busy timeout of one lock attempt, shorter than a frozen broker would hold the lock.
const QUEUE_LOCK_ATTEMPT: Duration = Duration::from_millis(100);
/// How long a preempted check may outlive its stop before the preemption is abandoned.
const STOP_BOUND: Duration = Duration::from_secs(5);
/// How many seconds short of an overflow bound a test sets the overflow clock to show that the
/// bound has not been reached yet. That clock is real time plus the offset the test writes, so
/// the real time that passes between the event the bound counts from and the broker's pass
/// that checks it comes off this margin. A margin of a second fails on a saturated host; one
/// hang guard does not: only a host that takes as long as a hang between those steps can
/// spend it, so how fast the host runs decides how long the test takes, never whether it
/// passes. The other side of a bound is exact: a clock past it is never undone by real time.
const CLOCK_MARGIN: i64 = HANG_GUARD.as_secs() as i64;

struct TestDirectory(PathBuf);

impl TestDirectory {
    fn new(name: &str) -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "agcoord-native-{name}-{}-{nonce}",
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

struct MountGuard(PathBuf);

impl Drop for MountGuard {
    fn drop(&mut self) {
        let _ = Command::new("umount").arg(&self.0).status();
    }
}

struct RunningBroker {
    child: Option<Child>,
}

impl RunningBroker {
    fn start(state_dir: &Path, capacities: &[(&str, u64)]) -> Self {
        Self::start_with_options(state_dir, capacities, &[])
    }

    fn start_with_worker_fault(state_dir: &Path, capacities: &[(&str, u64)], fault: &str) -> Self {
        Self::start_with_options(state_dir, capacities, &["--worker-fault", fault])
    }

    fn start_with_options(state_dir: &Path, capacities: &[(&str, u64)], options: &[&str]) -> Self {
        let mut command = Command::new(BROKER);
        command
            .arg("serve")
            .arg("--state-dir")
            .arg(state_dir)
            .arg("--idle-timeout")
            .arg(HANG_GUARD.as_secs().to_string());
        for (name, units) in capacities {
            command.arg("--capacity").arg(format!("{name}={units}"));
        }
        command.args(options);
        let child = command
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start native broker");
        Self::wait_until_ready(state_dir, child)
    }

    fn wait_until_ready(state_dir: &Path, mut child: Child) -> Self {
        let deadline = Instant::now() + HANG_GUARD;
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                let stderr = child_stderr(&mut child);
                panic!("native broker exited early with {status}: {stderr}");
            }
            if serves(state_dir, child.id()) {
                break;
            }
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("native broker did not expose a snapshot");
            }
            thread::sleep(Duration::from_millis(20));
        }
        Self { child: Some(child) }
    }

    fn kill(&mut self) {
        let mut child = self.child.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }

    fn terminate(&mut self) -> std::process::ExitStatus {
        self.terminate_with_stderr().0
    }

    fn terminate_with_stderr(&mut self) -> (std::process::ExitStatus, String) {
        let mut child = self.child.take().unwrap();
        let status = if let Some(status) = child.try_wait().unwrap() {
            status
        } else {
            let signaled = Command::new("/bin/kill")
                .args(["-TERM", &child.id().to_string()])
                .status()
                .unwrap();
            assert!(signaled.success());
            wait_for_broker_exit(&mut child)
        };
        let stderr = child_stderr(&mut child);
        (status, stderr)
    }

    fn is_running(&mut self) -> bool {
        self.child
            .as_mut()
            .is_some_and(|child| child.try_wait().unwrap().is_none())
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().unwrap().id()
    }

    fn signal_terminate(&mut self) {
        let child = self.child.as_ref().unwrap();
        assert!(
            Command::new("/bin/kill")
                .args(["-TERM", &child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    }

    fn wait(&mut self) -> std::process::ExitStatus {
        let status = wait_for_broker_exit(self.child.as_mut().unwrap());
        self.child = None;
        status
    }
}

/// Waits for a broker the test has stopped, or one set to crash, to exit. A graceful stop
/// waits for running work, and test-owned jobs never end by themselves, so a broker that
/// ignores its stop would otherwise keep this wait open until its stop grace elapses or
/// forever; reaching `HANG_GUARD` kills it and fails the test instead.
fn wait_for_broker_exit(child: &mut Child) -> std::process::ExitStatus {
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "the broker did not exit within {HANG_GUARD:?}; its stderr:\n{}",
                written_stderr(child)
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

/// What an exited broker wrote to its captured stderr, read without waiting for the pipe to
/// close: a job the broker started may hold its end open for as long as the job runs.
fn written_stderr(child: &mut Child) -> String {
    let Some(pipe) = child.stderr.as_mut() else {
        return "<stderr was not captured>".to_owned();
    };
    // SAFETY: fcntl receives the live descriptor of the pipe that `child` owns.
    unsafe {
        let flags = libc::fcntl(pipe.as_raw_fd(), libc::F_GETFL);
        libc::fcntl(pipe.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK);
    }
    let mut written = Vec::new();
    let mut buffer = [0; 8192];
    while let Ok(count @ 1..) = pipe.read(&mut buffer) {
        written.extend_from_slice(&buffer[..count]);
    }
    String::from_utf8_lossy(&written).into_owned()
}

fn start_crashing_broker(state_dir: &Path, crash_after: &str) -> Child {
    start_crashing_broker_with_capacities(state_dir, &[("jobs", 1)], crash_after)
}

fn start_crashing_broker_with_capacities(
    state_dir: &Path,
    capacities: &[(&str, u64)],
    crash_after: &str,
) -> Child {
    let mut command = Command::new(BROKER);
    command.args(["serve", "--state-dir", state_argument(state_dir)]);
    for (name, units) in capacities {
        command.arg("--capacity").arg(format!("{name}={units}"));
    }
    let mut child = command
        .args([
            "--idle-timeout",
            &HANG_GUARD.as_secs().to_string(),
            "--crash-after",
            crash_after,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            let stderr = child_stderr(&mut child);
            panic!("crash broker exited early with {status}: {stderr}");
        }
        if serves(state_dir, child.id()) {
            return child;
        }
        assert!(Instant::now() < deadline, "crash broker did not start");
        thread::sleep(Duration::from_millis(20));
    }
}

/// Whether the broker `pid` has started on `state_dir` and published itself as serving.
///
/// The snapshot is read only once the broker's socket accepts a connection, and `snapshot`
/// checks `broker.owner` before opening SQLite and refuses `phase=starting`. The broker binds
/// its socket after it has created, migrated and opened its spool, so no read of the spool
/// here can overlap that startup or return before `phase=serving` is atomically published.
fn serves(state_dir: &Path, pid: u32) -> bool {
    connect_broker_socket(state_dir).is_ok()
        && snapshot(state_dir).is_some_and(|value| value["broker_pid"] == json!(pid))
}

fn child_stderr(child: &mut Child) -> String {
    let Some(mut pipe) = child.stderr.take() else {
        return "<stderr was not captured>".to_owned();
    };
    let mut stderr = String::new();
    pipe.read_to_string(&mut stderr)
        .expect("read native broker stderr");
    stderr
}

impl Drop for RunningBroker {
    fn drop(&mut self) {
        let Some(mut child) = self.child.take() else {
            return;
        };
        if child.try_wait().ok().flatten().is_some() {
            return;
        }
        let _ = Command::new("/bin/kill")
            .args(["-TERM", &child.id().to_string()])
            .status();
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if child.try_wait().ok().flatten().is_some() {
                return;
            }
            thread::sleep(Duration::from_millis(20));
        }
        let _ = child.kill();
        let _ = child.wait();
    }
}

/// Waits until `condition` holds; only a hang ends the wait without it. The hang guard's
/// panic names the line that waited, so a wait that never finishes says which one it was.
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
fn wait_for_nonempty_file(path: &Path) -> Vec<u8> {
    let mut contents = None;
    wait_for(|| match fs::read(path) {
        Ok(value) if !value.is_empty() => {
            contents = Some(value);
            true
        }
        _ => false,
    });
    contents.unwrap()
}

/// A deliberate queue write lock held from a test-owned connection.
///
/// The broker under test commits a short write transaction on every poll tick, so one
/// `BEGIN IMMEDIATE` attempt can outlast the connection's busy timeout on a loaded host.
/// The lock is retried within a bound so a slow tick cannot fail a test before it reaches
/// the behaviour it asserts.
fn lock_queue_writes(state: &Path) -> Connection {
    let locker = open_queue_locker(state);
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        match locker.execute_batch("BEGIN IMMEDIATE") {
            Ok(()) => return locker,
            Err(error) => assert!(
                is_database_busy(&error) && Instant::now() < deadline,
                "could not take the queue write lock: {error}"
            ),
        }
    }
}

/// Stops `broker_pid` with SIGSTOP at a moment when it holds no queue write transaction.
///
/// A stop that lands inside one of the broker's poll-tick transactions would hold the
/// WAL writer lock until the matching SIGCONT, so no later lock attempt by the test could
/// succeed. Taking and releasing a probe lock proves the freeze fell between ticks; on
/// contention the broker is resumed and stopped again.
fn freeze_broker_outside_queue_writes(broker_pid: u32, state: &Path) {
    let probe = open_queue_locker(state);
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        signal_process(broker_pid, "-STOP");
        match probe.execute_batch("BEGIN IMMEDIATE") {
            Ok(()) => {
                probe.execute_batch("ROLLBACK").unwrap();
                return;
            }
            Err(error) => {
                assert!(
                    is_database_busy(&error) && Instant::now() < deadline,
                    "could not freeze the broker outside a queue write transaction: {error}"
                );
                signal_process(broker_pid, "-CONT");
                thread::sleep(Duration::from_millis(20));
            }
        }
    }
}

fn open_queue_locker(state: &Path) -> Connection {
    let locker = Connection::open(state.join("queue.sqlite3")).unwrap();
    locker.busy_timeout(QUEUE_LOCK_ATTEMPT).unwrap();
    locker
}

fn is_database_busy(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(failure, _)
            if failure.code == rusqlite::ErrorCode::DatabaseBusy
    )
}

fn signal_process(pid: u32, signal: &str) {
    assert!(
        Command::new("/bin/kill")
            .args([signal, &pid.to_string()])
            .status()
            .unwrap()
            .success(),
        "could not send {signal} to process {pid}"
    );
}

fn run(arguments: &[&str]) -> Output {
    output_within_hang_guard(Command::new(BROKER).args(arguments))
}

/// Like `Command::output`, but a command still running at `HANG_GUARD` is killed and fails
/// the test. A broker command such as `serve` that should refuse to start would otherwise
/// wait, if it started after all, for as long as a held job runs: forever.
fn output_within_hang_guard(command: &mut Command) -> Output {
    let mut child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run native broker command");
    let read = |mut pipe: Box<dyn Read + Send>| {
        thread::spawn(move || {
            let mut bytes = Vec::new();
            pipe.read_to_end(&mut bytes).map(|_| bytes)
        })
    };
    let stdout = read(Box::new(child.stdout.take().unwrap()));
    let stderr = read(Box::new(child.stderr.take().unwrap()));
    let deadline = Instant::now() + HANG_GUARD;
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{command:?} did not finish within {HANG_GUARD:?}");
        }
        thread::sleep(Duration::from_millis(20));
    };
    Output {
        status,
        stdout: stdout.join().unwrap().unwrap(),
        stderr: stderr.join().unwrap().unwrap(),
    }
}

fn json_output(arguments: &[&str]) -> Value {
    let result = run(arguments);
    assert!(
        result.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr)
    );
    serde_json::from_slice(&result.stdout).unwrap()
}

fn state_argument(state_dir: &Path) -> &str {
    state_dir.to_str().unwrap()
}

/// A mode-0755 copy of the broker in `directory`, for a test that names the broker in a
/// state directory's configuration. Clients refuse a group- or world-writable executable,
/// and the build output's mode follows the umask the build ran under, so `BROKER` itself
/// is refused on a host whose umask leaves it group-writable.
fn client_broker(directory: &Path) -> PathBuf {
    let staged = directory.join("agcoord-broker");
    fs::copy(BROKER, &staged).unwrap();
    fs::set_permissions(&staged, fs::Permissions::from_mode(0o755)).unwrap();
    staged
}

fn real_cgroup_root() -> Option<PathBuf> {
    std::env::var_os("AGCOORD_TEST_CGROUP_ROOT")
        .map(fs::canonicalize)
        .transpose()
        .unwrap()
}

fn assert_no_cgroup_owner(root: &Path) {
    assert!(
        !fs::read_dir(root)
            .unwrap()
            .flatten()
            .any(|entry| entry.file_name().to_string_lossy().starts_with("agcoord-u"))
    );
}

fn snapshot(state_dir: &Path) -> Option<Value> {
    let result = run(&["snapshot", "--state-dir", state_argument(state_dir)]);
    result
        .status
        .success()
        .then(|| serde_json::from_slice(&result.stdout).unwrap())
}

fn status(state_dir: &Path, run_id: &str) -> Value {
    json_output(&[
        "status",
        "--state-dir",
        state_argument(state_dir),
        "--run-id",
        run_id,
    ])
}

fn process_start_token(pid: u64) -> String {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let closing = stat.rfind(')').unwrap();
    stat[closing + 2..]
        .split_whitespace()
        .nth(19)
        .unwrap()
        .to_owned()
}

fn process_state(pid: u64) -> Option<String> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let closing = stat.rfind(')')?;
    stat[closing + 2..]
        .split_whitespace()
        .next()
        .map(ToOwned::to_owned)
}

/// Waits until every process that opened the FIFO `reader` reads from for writing has closed
/// it, discarding what they wrote.
#[track_caller]
fn wait_for_writers_to_close(reader: &mut File) {
    // SAFETY: fcntl reads and then sets the status flags of a descriptor `reader` owns.
    let flags = unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_GETFL) };
    assert!(flags >= 0, "{}", std::io::Error::last_os_error());
    // SAFETY: as above.
    let set = unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) };
    assert_eq!(set, 0, "{}", std::io::Error::last_os_error());
    let mut buffer = [0_u8; 4096];
    wait_for(|| match reader.read(&mut buffer) {
        Ok(0) => true,
        Ok(_) => false,
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => false,
        Err(error) => panic!("reading the FIFO failed: {error}"),
    });
}

/// User plus system CPU seconds a live process has consumed so far.
fn process_cpu_seconds(pid: u32) -> f64 {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    let closing = stat.rfind(')').unwrap();
    let fields: Vec<&str> = stat[closing + 2..].split_whitespace().collect();
    // utime and stime are stat fields 14 and 15; index 0 here is field 3.
    let ticks = fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap();
    // SAFETY: sysconf reads one process-wide constant.
    let per_second = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    ticks as f64 / per_second as f64
}

/// Runs one `status` query and returns its row with the CPU seconds that process consumed.
fn command_with_cpu_seconds(state_dir: &Path, label: &str, arguments: &[&str]) -> (Value, f64) {
    let output = state_dir
        .parent()
        .unwrap()
        .join(format!("{label}-output.json"));
    let child = Command::new(BROKER)
        .args(arguments)
        .stdout(File::create(&output).unwrap())
        .spawn()
        .unwrap();
    let pid = libc::pid_t::try_from(child.id()).unwrap();
    let mut wait_status = 0;
    // SAFETY: rusage is plain data that wait4 overwrites.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: reaps this test's own child once, writing only into the locals above.
    let reaped = unsafe { libc::wait4(pid, &mut wait_status, 0, &mut usage) };
    assert_eq!(reaped, pid);
    assert!(libc::WIFEXITED(wait_status) && libc::WEXITSTATUS(wait_status) == 0);
    drop(child);
    let seconds = |time: libc::timeval| time.tv_sec as f64 + time.tv_usec as f64 / 1e6;
    let cpu = seconds(usage.ru_utime) + seconds(usage.ru_stime);
    (
        serde_json::from_slice(&fs::read(&output).unwrap()).unwrap(),
        cpu,
    )
}

fn status_with_cpu_seconds(state_dir: &Path, run_id: &str) -> (Value, f64) {
    command_with_cpu_seconds(
        state_dir,
        &format!("{run_id}-status"),
        &[
            "status",
            "--state-dir",
            state_argument(state_dir),
            "--run-id",
            run_id,
        ],
    )
}

struct ProcessGuard {
    pid: u32,
    token: String,
    armed: bool,
}

impl ProcessGuard {
    fn new(pid: u32) -> Self {
        Self {
            pid,
            token: process_start_token(u64::from(pid)),
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        if self.armed
            && fs::read_to_string(format!("/proc/{}/stat", self.pid))
                .ok()
                .and_then(|stat| {
                    let closing = stat.rfind(')')?;
                    stat[closing + 2..]
                        .split_whitespace()
                        .nth(19)
                        .map(ToOwned::to_owned)
                })
                .as_deref()
                == Some(&self.token)
        {
            let _ = Command::new("/bin/kill")
                .args(["-KILL", &self.pid.to_string()])
                .status();
        }
    }
}

struct ChildGuard(Child);

impl ChildGuard {
    fn is_running(&mut self) -> bool {
        self.0.try_wait().unwrap().is_none()
    }

    fn id(&self) -> u32 {
        self.0.id()
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
        }
        let _ = self.0.wait();
    }
}

fn advance_land_phase(state_dir: &Path, run_id: &str, row: &Value, phase: &str) -> Output {
    let worker_pid = row["worker_pid"].as_u64().unwrap();
    let token = process_start_token(worker_pid);
    let pid = worker_pid.to_string();
    let checkout = row["checkout"].as_str().unwrap();
    let head = row["head_sha"].as_str().unwrap();
    let mut arguments = vec![
        "phase",
        "--state-dir",
        state_argument(state_dir),
        "--run-id",
        run_id,
        "--worker-pid",
        &pid,
        "--worker-start-token",
        &token,
        "--checkout",
        checkout,
        "--head",
        head,
        "--phase",
        phase,
    ];
    if phase == "publishing" {
        arguments.extend(["--gate-exit-status", "0"]);
    }
    run(&arguments)
}

fn update_land_head(state_dir: &Path, run_id: &str, row: &Value, new_head: &str) -> Output {
    let worker_pid = row["worker_pid"].as_u64().unwrap();
    let token = process_start_token(worker_pid);
    let pid = worker_pid.to_string();
    run(&[
        "phase",
        "--state-dir",
        state_argument(state_dir),
        "--run-id",
        run_id,
        "--worker-pid",
        &pid,
        "--worker-start-token",
        &token,
        "--checkout",
        row["checkout"].as_str().unwrap(),
        "--head",
        row["head_sha"].as_str().unwrap(),
        "--new-head",
        new_head,
        "--phase",
        "preflight",
    ])
}

/// Waits until the run reports `expected`. A run that ends in another status never changes
/// again, so that fails at once, with the row and the run's log, which say why it ended.
#[track_caller]
fn wait_status(state_dir: &Path, run_id: &str, expected: &str) -> Value {
    let deadline = Instant::now() + HANG_GUARD;
    loop {
        let observed = status(state_dir, run_id);
        if observed["status"] == expected {
            return observed;
        }
        let current = observed["status"].as_str().unwrap_or_default();
        let ended = matches!(current, "passed" | "failed" | "cancelled" | "interrupted");
        if ended || Instant::now() >= deadline {
            let outcome = if ended {
                format!("ended {current}")
            } else {
                format!("was still {current} after {HANG_GUARD:?}")
            };
            panic!(
                "run {run_id} {outcome} instead of reaching {expected}: {observed}\nlog:\n{}",
                run_log(state_dir, run_id)
            );
        }
        thread::sleep(Duration::from_millis(20));
    }
}

struct Submission<'a> {
    run_id: &'a str,
    kind: &'a str,
    repository: &'a str,
    checkout: &'a Path,
    command: Vec<String>,
    gate_run_id: Option<&'a str>,
}

fn submit(state_dir: &Path, submission: &Submission<'_>) -> Output {
    submit_with_environment(state_dir, submission, &[])
}

fn submit_with_environment(
    state_dir: &Path,
    submission: &Submission<'_>,
    environment: &[(&str, &str)],
) -> Output {
    submit_with_resources_and_environment(state_dir, submission, &[], environment)
}

fn submit_with_resources(
    state_dir: &Path,
    submission: &Submission<'_>,
    resources: &[(&str, u64)],
) -> Output {
    submit_with_resources_and_environment(state_dir, submission, resources, &[])
}

fn submit_with_resources_and_environment(
    state_dir: &Path,
    submission: &Submission<'_>,
    resources: &[(&str, u64)],
    environment: &[(&str, &str)],
) -> Output {
    submit_in_worktree(state_dir, submission, resources, environment, None)
}

fn submit_in_worktree(
    state_dir: &Path,
    submission: &Submission<'_>,
    resources: &[(&str, u64)],
    environment: &[(&str, &str)],
    worktree_id: Option<&str>,
) -> Output {
    // Exact-head jobs exercise real Git materialization at admission. Other kinds
    // share this fixture so a preceding receipt and publication name the same head.
    if submission.checkout.is_dir() && !submission.checkout.join(".git").exists() {
        for arguments in [
            vec!["init", "-q", "-b", "ticket"],
            vec!["config", "user.name", "AGCoord test"],
            vec!["config", "user.email", "test@example.invalid"],
            vec!["commit", "-q", "--allow-empty", "-m", "initial"],
        ] {
            let output = Command::new("git")
                .arg("-C")
                .arg(submission.checkout)
                .args(arguments)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
    let head_output = Command::new("git")
        .arg("-C")
        .arg(submission.checkout)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    let head = if head_output.status.success() {
        String::from_utf8(head_output.stdout)
            .unwrap()
            .trim()
            .to_owned()
    } else {
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned()
    };
    let selected_worktree = worktree_id
        .map(str::to_owned)
        .unwrap_or_else(|| format!("worktree-{}", submission.repository));
    let mut arguments = vec![
        "submit".to_owned(),
        "--state-dir".to_owned(),
        state_argument(state_dir).to_owned(),
        "--run-id".to_owned(),
        submission.run_id.to_owned(),
        "--kind".to_owned(),
        submission.kind.to_owned(),
        "--label".to_owned(),
        format!("{} label", submission.run_id),
        "--repository-id".to_owned(),
        submission.repository.to_owned(),
        "--repository".to_owned(),
        submission.repository.to_owned(),
        "--worktree-id".to_owned(),
        selected_worktree,
        "--checkout".to_owned(),
        submission.checkout.to_str().unwrap().to_owned(),
        "--branch".to_owned(),
        "ticket".to_owned(),
        "--head".to_owned(),
        head,
        "--resource".to_owned(),
        "jobs=1".to_owned(),
        "--caller-pid".to_owned(),
        std::process::id().to_string(),
    ];
    for (name, units) in resources {
        arguments.extend(["--resource".to_owned(), format!("{name}={units}")]);
    }
    if let Some(gate_run_id) = submission.gate_run_id {
        arguments.extend(["--gate-run-id".to_owned(), gate_run_id.to_owned()]);
    }
    if matches!(submission.kind, "merge" | "land") {
        arguments.extend([
            "--publication-adapter".to_owned(),
            "github".to_owned(),
            "--publication-request-json".to_owned(),
            "1".to_owned(),
        ]);
    }
    if submission.kind == "land"
        && !environment
            .iter()
            .any(|(name, _)| *name == "_AGCOORD_LAND_PYTHON")
    {
        let passthrough = submission.checkout.join("agcoord-test-land-python");
        fs::write(
            &passthrough,
            "#!/bin/sh\nprintf '%s\\n' \"$@\" >\"$0.argv\"\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
        )
        .unwrap();
        fs::set_permissions(&passthrough, fs::Permissions::from_mode(0o755)).unwrap();
        arguments.extend([
            "--env".to_owned(),
            format!("_AGCOORD_LAND_PYTHON={}", passthrough.to_string_lossy()),
        ]);
    }
    for (name, value) in environment {
        arguments.extend(["--env".to_owned(), format!("{name}={value}")]);
    }
    arguments.push("--".to_owned());
    arguments.extend(submission.command.clone());
    Command::new(BROKER).args(arguments).output().unwrap()
}

fn submit_ok(state_dir: &Path, submission: &Submission<'_>) {
    assert_submitted(submission, submit(state_dir, submission));
}

fn submit_ok_in_worktree(
    state_dir: &Path,
    submission: &Submission<'_>,
    resources: &[(&str, u64)],
    worktree_id: Option<&str>,
) {
    assert_submitted(
        submission,
        submit_in_worktree(state_dir, submission, resources, &[], worktree_id),
    );
}

fn assert_submitted(submission: &Submission<'_>, result: Output) {
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&result.stdout).unwrap(),
        json!({"run_id": submission.run_id})
    );
}

/// A shell loop that ends once `release`, a shell word such as `"$2"`, names an existing path
/// or this test process has exited. A test-owned job holds its claim with it and has no timer
/// of its own: a timer would end it at a moment the test did not choose, however slow the
/// host, while the test still asserts it is queued or running. The test releases each such job
/// itself, usually through `ReleaseFiles`.
fn hold_until_released(release: &str) -> String {
    format!(
        "while [ ! -e {release} ] && {}; do sleep 0.02; done",
        shell_test_alive()
    )
}

/// A shell condition that holds while this test process runs.
fn shell_test_alive() -> String {
    format!("kill -0 {} 2>/dev/null", std::process::id())
}

/// `script` with each `SHELL_TEST_ALIVE` replaced by `shell_test_alive()` and each
/// `PYTHON_TEST_ALIVE` by a Python expression, for scripts that import `os`, that holds while
/// this test process runs. A job script that waits for a file or until it is stopped also
/// checks one of them, so it never outlives a test that crashed before releasing it.
fn with_test_alive(script: &str) -> String {
    script
        .replace("SHELL_TEST_ALIVE", &shell_test_alive())
        .replace(
            "PYTHON_TEST_ALIVE",
            &format!("os.path.exists('/proc/{}')", std::process::id()),
        )
}

/// A job that touches `entered`, appends one line to `started` if given, and then runs until
/// `release` exists or this test process has exited.
fn blocking_command(entered: &Path, release: &Path, started: Option<&Path>) -> Vec<String> {
    let mut script = "touch \"$1\"; ".to_owned();
    if started.is_some() {
        script.push_str("printf 'started\\n' >>\"$3\"; ");
    }
    script.push_str(&hold_until_released("\"$2\""));
    let mut command = vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        script,
        "agcoord-test".to_owned(),
        entered.to_str().unwrap().to_owned(),
        release.to_str().unwrap().to_owned(),
    ];
    if let Some(started) = started {
        command.push(started.to_str().unwrap().to_owned());
    }
    command
}

/// Release this test's workers before its broker guard runs, including after an assertion.
struct ReleaseFiles(Vec<PathBuf>);

impl Drop for ReleaseFiles {
    fn drop(&mut self) {
        for path in &self.0 {
            let _ = fs::write(path, "release");
        }
    }
}

fn touch_command(path: &Path) -> Vec<String> {
    vec![
        "/usr/bin/touch".to_owned(),
        path.to_str().unwrap().to_owned(),
    ]
}

#[test]
fn workers_without_scratch_resources_do_not_inherit_caller_temp_paths() {
    let temporary = TestDirectory::new("no-scratch-environment");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);

    for kind in ["check", "full", "land"] {
        let run_id = format!("{kind}-no-scratch");
        let report = temporary.path().join(format!("{kind}-environment.json"));
        let submission = Submission {
            run_id: &run_id,
            kind,
            repository: "repo-no-scratch",
            checkout: &checkout,
            command: vec![
                "/usr/bin/python3".to_owned(),
                "-c".to_owned(),
                "import json,os,pathlib,sys; pathlib.Path(sys.argv[1]).write_text(json.dumps({name: os.environ.get(name) for name in ('TMPDIR','TMP','TEMP')}), encoding='ascii')".to_owned(),
                report.to_string_lossy().into_owned(),
            ],
            gate_run_id: None,
        };
        let result = submit_with_environment(
            &state,
            &submission,
            &[
                ("TMPDIR", "/caller/tmp"),
                ("TMP", "/caller/tmp"),
                ("TEMP", "/caller/tmp"),
            ],
        );
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        wait_status(&state, &run_id, "passed");
        let observed: Value = serde_json::from_slice(&fs::read(&report).unwrap()).unwrap();
        assert_eq!(observed, json!({"TMPDIR": null, "TMP": null, "TEMP": null}));
    }

    assert!(broker.terminate().success());
}

fn append_command(path: &Path, value: &str) -> Vec<String> {
    vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "printf '%s\\n' \"$1\" >>\"$2\"".to_owned(),
        "agcoord-test".to_owned(),
        value.to_owned(),
        path.to_str().unwrap().to_owned(),
    ]
}

fn write_project_quota_config(state: &Path, mode: &str) {
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "disk": {
                    "backend": "project-quota",
                    "kind": "storage",
                    "mode": mode,
                    "unit": "bytes"
                },
                "disk_inodes": {
                    "backend": "project-quota",
                    "kind": "inodes",
                    "mode": mode,
                    "unit": "inodes"
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
}

fn create_legacy_database(state: &Path, checkout: &Path, selected_protocol: u64) {
    fs::create_dir(state).unwrap();
    let database = state.join("queue.sqlite3");
    let phase_column = if selected_protocol >= 2 {
        "phase TEXT NOT NULL,"
    } else {
        ""
    };
    let gate_columns = if selected_protocol >= 2 {
        "gate_exit_status INTEGER, reported_exit_status INTEGER,"
    } else {
        ""
    };
    let resource_columns = if selected_protocol >= 3 {
        "resource_contract_json TEXT NOT NULL, resource_receipt_json TEXT NOT NULL, resource_state_json TEXT NOT NULL,"
    } else {
        ""
    };
    let schema = format!(
        "CREATE TABLE coordinator_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
         INSERT INTO coordinator_meta(key, value) VALUES ('protocol', '{selected_protocol}');
         CREATE TABLE runs (
            sequence INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id TEXT NOT NULL UNIQUE,
            status TEXT NOT NULL,
            kind TEXT NOT NULL,
            {phase_column}
            label TEXT NOT NULL,
            agent TEXT NOT NULL,
            repository_id TEXT NOT NULL,
            repository TEXT NOT NULL,
            worktree_id TEXT NOT NULL,
            checkout TEXT NOT NULL,
            branch TEXT NOT NULL,
            head_sha TEXT,
            barrier INTEGER NOT NULL,
            resources_json TEXT NOT NULL,
            {resource_columns}
            gate_run_id TEXT,
            publication_adapter TEXT,
            publication_request TEXT,
            failure_reason TEXT,
            {gate_columns}
            caller_pid INTEGER NOT NULL,
            command_json TEXT NOT NULL,
            environment_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            started_at TEXT,
            finished_at TEXT,
            exit_status INTEGER,
            worker_pid INTEGER,
            worker_start_token TEXT,
            cancel_requested INTEGER NOT NULL DEFAULT 0,
            cancel_requested_at TEXT
         );"
    );
    let db = Connection::open(&database).unwrap();
    db.execute_batch(&schema).unwrap();
    let phase_name = if selected_protocol >= 2 {
        ", phase"
    } else {
        ""
    };
    let phase_value = if selected_protocol >= 2 {
        ", 'complete'"
    } else {
        ""
    };
    let resource_names = if selected_protocol >= 3 {
        ", resource_contract_json, resource_receipt_json, resource_state_json"
    } else {
        ""
    };
    let resource_values = if selected_protocol >= 3 {
        ", '{\"jobs\":{\"backend\":null,\"kind\":\"generic\",\"mode\":\"admission-only\",\"unit\":\"admission-unit\"}}', '{\"requested\":{\"jobs\":1},\"applied\":{},\"peak\":{},\"events\":[]}', '{}'"
    } else {
        ""
    };
    db.execute(
        &format!(
            "INSERT INTO runs (
                run_id, status, kind, label, agent, repository_id, repository,
                worktree_id, checkout, branch, head_sha, barrier, resources_json,
                caller_pid, command_json, environment_json, created_at, started_at,
                finished_at, exit_status{phase_name}{resource_names}
             ) VALUES (
                'legacy-full', 'passed', 'full', 'legacy full', 'legacy-agent',
                'repo-a', 'repo-a', 'worktree-a', ?1, 'ticket',
                'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 1, '{{\"jobs\":1}}',
                42, '[\"true\"]', '{{}}', '2026-08-31T00:00:00Z',
                '2026-08-31T00:00:01Z', '2026-08-31T00:00:02Z', 0
                {phase_value}{resource_values}
             )"
        ),
        params![checkout.to_str().unwrap()],
    )
    .unwrap();
}

#[test]
fn full_is_not_a_lane_barrier_and_lane_work_packs_by_capacity() {
    let temporary = TestDirectory::new("lane-packing");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 3)]);
    let first_entered = temporary.path().join("first-entered");
    let first_release = temporary.path().join("first-release");
    let full_entered = temporary.path().join("full-entered");
    let full_release = temporary.path().join("full-release");
    let large = temporary.path().join("large");
    let small = temporary.path().join("small");
    let other = temporary.path().join("other");
    let _releases = ReleaseFiles(vec![first_release.clone(), full_release.clone()]);

    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "check-first",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&first_entered, &first_release, None),
            gate_run_id: None,
        },
        &[("cpu", 1)],
        None,
    );
    wait_for(|| first_entered.exists());
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "full-receipt",
            kind: "full",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&full_entered, &full_release, None),
            gate_run_id: None,
        },
        &[("cpu", 1)],
        None,
    );
    // A full is ordinary lane work: it overlaps the running check in its own worktree.
    wait_for(|| full_entered.exists());
    let full = status(&state, "full-receipt");
    assert_eq!(full["status"], "running");
    assert_eq!(full["barrier"], false);

    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "check-large",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&large),
            gate_run_id: None,
        },
        &[("cpu", 2)],
        None,
    );
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "check-small",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&small),
            gate_run_id: None,
        },
        &[("cpu", 1)],
        None,
    );
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "check-other",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: touch_command(&other),
            gate_run_id: None,
        },
        &[("cpu", 1)],
        None,
    );

    // Later rows from both repositories pack into the CPU the two-CPU row cannot use.
    for run_id in ["check-small", "check-other"] {
        assert_eq!(wait_status(&state, run_id, "passed")["pool"], Value::Null);
    }
    assert!(small.exists() && other.exists());
    assert!(!large.exists());
    let blocked = status(&state, "check-large");
    assert_eq!(blocked["status"], "queued");
    assert_eq!(blocked["blocked_by"], json!(["resource:cpu"]));
    assert_eq!(
        snapshot(&state).unwrap()["allocations"],
        json!({"cpu": 2, "jobs": 2})
    );

    fs::write(&first_release, "release").unwrap();
    wait_status(&state, "check-first", "passed");
    fs::write(&full_release, "release").unwrap();
    wait_status(&state, "full-receipt", "passed");
    wait_status(&state, "check-large", "passed");
    wait_status(&state, "check-small", "passed");
    wait_status(&state, "check-other", "passed");
    assert!(large.exists());
    assert_eq!(
        snapshot(&state).unwrap()["allocations"],
        json!({"cpu": 0, "jobs": 0})
    );
    assert!(broker.terminate().success());
}

#[test]
fn rows_that_fit_start_while_an_older_row_of_any_kind_is_short() {
    for kind in ["land", "check", "full", "merge"] {
        let temporary = TestDirectory::new(&format!("greedy-admission-{kind}"));
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        // The older row may preempt at once, so only what it would gain decides below.
        write_broker_config(&state, json!({"preempt_after": 0}));
        let gib = 1024 * MIB;
        let mut broker = RunningBroker::start(
            &state,
            &[
                ("jobs", 24),
                ("cpu", 24),
                ("memory", 48 * gib),
                ("tmpfs", 16 * gib),
            ],
        );
        let path = |name: &str| temporary.path().join(name);
        let _releases = ReleaseFiles(vec![
            path("check-active-a-release"),
            path("check-active-b-release"),
            path("short-release"),
            path("later-release"),
        ]);
        if kind == "merge" {
            submit_ok(
                &state,
                &Submission {
                    run_id: "full-gate",
                    kind: "full",
                    repository: "repo-a",
                    checkout: &checkout,
                    command: touch_command(&path("gate-done")),
                    gate_run_id: None,
                },
            );
            wait_status(&state, "full-gate", "passed");
        }
        // Two running rows hold twelve of the sixteen GiB of scratch.
        for run_id in ["check-active-a", "check-active-b"] {
            submit_check(
                &state,
                &checkout,
                run_id,
                "repo-a",
                attempt_command(
                    &path(&format!("{run_id}-starts")),
                    &path(&format!("{run_id}-release")),
                ),
                &[("cpu", 4), ("memory", 16 * gib), ("tmpfs", 6 * gib)],
            );
            wait_status(&state, run_id, "running");
        }
        // The older row lacks only scratch: it claims eight GiB and four are free.
        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id: "short-row",
                kind,
                repository: "repo-a",
                checkout: &checkout,
                command: attempt_command(&path("short-starts"), &path("short-release")),
                gate_run_id: (kind == "merge").then_some("full-gate"),
            },
            &[("cpu", 4), ("memory", 16 * gib), ("tmpfs", 8 * gib)],
            Some("worktree-short"),
        );
        assert_eq!(
            status(&state, "short-row")["blocked_by"],
            json!(["resource:tmpfs"]),
            "short row kind {kind}"
        );
        // Later rows from two repositories fit now, so each starts at once.  Nothing is held
        // back for the older row, not even units of the resource it lacks.
        let later_rows = [
            ("check-later-a1", "repo-a"),
            ("check-later-b1", "repo-b"),
            ("check-later-a2", "repo-a"),
            ("check-later-b2", "repo-b"),
        ];
        for (run_id, repository) in later_rows {
            submit_check(
                &state,
                &checkout,
                run_id,
                repository,
                attempt_command(&path(&format!("{run_id}-starts")), &path("later-release")),
                &[("cpu", 2), ("memory", 2 * gib), ("tmpfs", gib / 2)],
            );
            let later = wait_status(&state, run_id, "running");
            assert_eq!(later["blocked_by"], json!([]), "short row kind {kind}");
            assert_eq!(later["pool"], Value::Null);
        }
        let snap = snapshot(&state).unwrap();
        assert_eq!(
            snap["allocations"],
            json!({"cpu": 16, "jobs": 6, "memory": 40 * gib, "tmpfs": 14 * gib})
        );
        // The older row now lacks memory as well.  It is the only queued row, and it waits
        // on its own shortages alone.
        let waiting = status(&state, "short-row");
        assert_eq!(waiting["status"], "queued");
        assert_eq!(
            waiting["blocked_by"],
            json!(["resource:memory", "resource:tmpfs"])
        );
        assert_eq!(snap["queued"].as_array().unwrap().len(), 1);
        // Stopping every later check would still leave the older row short of scratch, so
        // none is stopped.  Once an earlier row leaves, its whole claim fits and it starts
        // beside the later rows.
        fs::write(path("check-active-a-release"), "release").unwrap();
        wait_status(&state, "check-active-a", "passed");
        wait_for(|| attempts_started(&path("short-starts")) == 1);
        assert_eq!(status(&state, "short-row")["status"], "running");
        for (run_id, _repository) in later_rows {
            let later = status(&state, run_id);
            assert_eq!(later["status"], "running", "short row kind {kind}");
            assert_eq!(later["attempts"], 1);
            assert_eq!(later["preempted_by"], Value::Null);
            assert_eq!(attempts_started(&path(&format!("{run_id}-starts"))), 1);
        }
        for release in ["check-active-b-release", "short-release", "later-release"] {
            fs::write(path(release), "release").unwrap();
        }
        wait_status(&state, "check-active-b", "passed");
        wait_status(&state, "short-row", "passed");
        for (run_id, _repository) in later_rows {
            wait_status(&state, run_id, "passed");
        }
        assert!(broker.terminate().success());
    }
}

#[test]
fn a_repository_blocked_row_preempts_nothing() {
    let temporary = TestDirectory::new("repository-blocked");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 0}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 24), ("cpu", 24)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![path("land-release"), path("later-release")]);
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "land-active",
            kind: "land",
            repository: "repo-a",
            checkout: &checkout,
            command: attempt_command(&path("land-starts"), &path("land-release")),
            gate_run_id: None,
        },
        &[("cpu", 4)],
        None,
    );
    wait_for(|| attempts_started(&path("land-starts")) == 1);
    // A second land and a check in the first land's worktree wait for the repository.
    for (run_id, kind, worktree) in [
        ("land-second", "land", "worktree-second"),
        ("check-same-worktree", "check", "worktree-repo-a"),
    ] {
        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id,
                kind,
                repository: "repo-a",
                checkout: &checkout,
                command: touch_command(&path(run_id)),
                gate_run_id: None,
            },
            &[("cpu", 20)],
            Some(worktree),
        );
    }
    assert_eq!(
        status(&state, "land-second")["blocked_by"],
        json!([
            "gate-tree:active:land-active",
            "repository:repo-a:active:land-active"
        ])
    );
    assert_eq!(
        status(&state, "check-same-worktree")["blocked_by"],
        json!(["repository:repo-a:barrier:land-active"])
    );
    // Later checks from two repositories start beside the running land.
    for (run_id, repository) in [("check-a", "repo-a"), ("check-b", "repo-b")] {
        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id,
                kind: "check",
                repository,
                checkout: &checkout,
                command: attempt_command(
                    &path(&format!("{run_id}-starts")),
                    &path("later-release"),
                ),
                gate_run_id: None,
            },
            &[("cpu", 2)],
            Some("worktree-checks"),
        );
        wait_status(&state, run_id, "running");
    }
    // Both waiting rows now also lack CPUs that the later checks hold.  Neither could start
    // even with those CPUs, so nothing is stopped for them, although a land that lacks
    // nothing but capacity may preempt at once.
    assert_eq!(
        status(&state, "land-second")["blocked_by"],
        json!([
            "gate-tree:active:land-active",
            "repository:repo-a:active:land-active",
            "resource:cpu"
        ])
    );
    assert_eq!(
        status(&state, "check-same-worktree")["blocked_by"],
        json!(["repository:repo-a:barrier:land-active", "resource:cpu"])
    );
    thread::sleep(Duration::from_millis(750));
    for run_id in ["check-a", "check-b"] {
        let later = status(&state, run_id);
        assert_eq!(later["status"], "running");
        assert_eq!(later["cancel_requested"], false);
        assert_eq!(later["attempts"], 1);
    }
    fs::write(path("later-release"), "release").unwrap();
    fs::write(path("land-release"), "release").unwrap();
    for run_id in [
        "land-active",
        "check-a",
        "check-b",
        "land-second",
        "check-same-worktree",
    ] {
        wait_status(&state, run_id, "passed");
    }
    for run_id in ["check-a", "check-b"] {
        assert_eq!(attempts_started(&path(&format!("{run_id}-starts"))), 1);
    }
    assert!(broker.terminate().success());
}

#[test]
fn land_barrier_excludes_only_lane_work_in_its_own_worktree() {
    let temporary = TestDirectory::new("worktree-barrier");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 4)]);
    let first_entered = temporary.path().join("first-entered");
    let first_release = temporary.path().join("first-release");
    let second_entered = temporary.path().join("second-entered");
    let second_release = temporary.path().join("second-release");
    let same = temporary.path().join("same");
    let other = temporary.path().join("other");
    let full_done = temporary.path().join("full-done");

    submit_ok(
        &state,
        &Submission {
            run_id: "land-first",
            kind: "land",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&first_entered, &first_release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| first_entered.exists());
    assert_eq!(status(&state, "land-first")["barrier"], true);

    submit_ok(
        &state,
        &Submission {
            run_id: "check-same-worktree",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&same),
            gate_run_id: None,
        },
    );
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "check-other-worktree",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&other),
            gate_run_id: None,
        },
        &[],
        Some("worktree-repo-a-second"),
    );
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "full-other-worktree",
            kind: "full",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&full_done),
            gate_run_id: None,
        },
        &[],
        Some("worktree-repo-a-second"),
    );
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "land-second",
            kind: "land",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&second_entered, &second_release, None),
            gate_run_id: None,
        },
        &[],
        Some("worktree-repo-a-second"),
    );

    // Work in another worktree of the same repository passes the running land, even
    // though a same-worktree check queued ahead of it; that check and the second land
    // stay behind the barrier.
    wait_status(&state, "check-other-worktree", "passed");
    let full = status(&state, "full-other-worktree");
    assert_eq!(full["status"], "queued");
    assert_eq!(full["blocked_by"], json!(["gate-tree:active:land-first"]));
    assert!(!same.exists());
    assert!(!second_entered.exists());
    let same_worktree = status(&state, "check-same-worktree");
    assert_eq!(same_worktree["status"], "queued");
    assert_eq!(
        same_worktree["blocked_by"],
        json!(["repository:repo-a:barrier:land-first"])
    );
    let second = status(&state, "land-second");
    assert_eq!(second["status"], "queued");
    assert_eq!(
        second["blocked_by"],
        json!([
            "gate-tree:active:land-first",
            "gate-tree:fifo:full-other-worktree",
            "repository:repo-a:active:land-first",
            "repository:repo-a:fifo:full-other-worktree"
        ])
    );
    assert_eq!(status(&state, "land-first")["status"], "running");

    // Once the first land finishes, the same-worktree check and the second land (in the
    // other worktree) overlap: two lands never do.
    fs::write(&first_release, "release").unwrap();
    wait_status(&state, "land-first", "passed");
    wait_status(&state, "full-other-worktree", "passed");
    wait_status(&state, "check-same-worktree", "passed");
    wait_for(|| second_entered.exists());
    assert_eq!(status(&state, "land-second")["status"], "running");
    fs::write(&second_release, "release").unwrap();
    wait_status(&state, "land-second", "passed");
    assert_eq!(snapshot(&state).unwrap()["allocations"], json!({"jobs": 0}));
    assert!(broker.terminate().success());
}

#[test]
fn admission_follows_submission_order_across_repositories() {
    let temporary = TestDirectory::new("submission-order");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let order = temporary.path().join("order");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "order-anchor",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    // One repository queues two rows around another repository's rows.  The single job
    // slot is handed out in plain submission order, not in turns between repositories.
    let submissions = [
        ("order-a1", "repo-a", "a1"),
        ("order-z1", "repo-z", "z1"),
        ("order-a2", "repo-a", "a2"),
        ("order-c1", "repo-c", "c1"),
    ];
    for (run_id, repository, value) in submissions {
        submit_ok(
            &state,
            &Submission {
                run_id,
                kind: "check",
                repository,
                checkout: &checkout,
                command: append_command(&order, value),
                gate_run_id: None,
            },
        );
    }
    fs::write(&release, "release").unwrap();
    for (run_id, _repository, _value) in submissions {
        wait_status(&state, run_id, "passed");
    }
    assert_eq!(fs::read_to_string(&order).unwrap(), "a1\nz1\na2\nc1\n");
    assert!(broker.terminate().success());
}

#[test]
fn scheduling_ticks_and_status_polls_do_not_pay_for_terminal_history() {
    // Finished rows accumulate until `clear`. A host that has run thousands of gates must
    // not decode them on every scheduling tick or on every waiting client's status poll.
    const HISTORY: i64 = 5_000;
    const WINDOW: Duration = Duration::from_secs(2);
    let temporary = TestDirectory::new("history-polling");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);

    let padding = "p".repeat(512);
    let template = Submission {
        run_id: "history-template",
        kind: "check",
        repository: "history",
        checkout: &checkout,
        command: touch_command(&temporary.path().join("template-ran")),
        gate_run_id: None,
    };
    assert_submitted(
        &template,
        submit_with_environment(
            &state,
            &template,
            &[
                ("PADDING_A", &padding),
                ("PADDING_B", &padding),
                ("PADDING_C", &padding),
                ("PADDING_D", &padding),
            ],
        ),
    );
    wait_status(&state, "history-template", "passed");

    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let running = Submission {
        run_id: "history-running",
        kind: "check",
        repository: "live",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    submit_ok(&state, &running);
    wait_for(|| entered.exists());
    let waiting = Submission {
        run_id: "history-waiting",
        kind: "check",
        repository: "live",
        checkout: &checkout,
        command: touch_command(&temporary.path().join("waiting-ran")),
        gate_run_id: None,
    };
    submit_ok(&state, &waiting);

    let writer = lock_queue_writes(&state);
    let columns = writer
        .prepare(
            "SELECT name FROM pragma_table_info('runs')
             WHERE name NOT IN ('sequence', 'run_id') ORDER BY cid",
        )
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join(", ");
    writer
        .execute(
            &format!(
                "WITH RECURSIVE copy(number) AS (
                     SELECT 1 UNION ALL SELECT number + 1 FROM copy WHERE number < ?1
                 )
                 INSERT INTO runs (run_id, {columns})
                 SELECT 'history-' || number, {columns} FROM runs, copy
                 WHERE run_id = 'history-template'"
            ),
            params![HISTORY],
        )
        .unwrap();
    copy_claim_decisions(&writer, "history-", HISTORY, "history-template");
    // Each copied row carries the template's record of where it may run, as a submission's does.
    writer
        .execute(
            "WITH RECURSIVE copy(number) AS (
                 SELECT 1 UNION ALL SELECT number + 1 FROM copy WHERE number < ?1
             )
             INSERT INTO run_placement_scopes
                 (run_id, allowed_runtimes_json, required_capabilities_json)
             SELECT 'history-' || number, allowed_runtimes_json, required_capabilities_json
             FROM run_placement_scopes, copy
             WHERE run_id = 'history-template'",
            params![HISTORY],
        )
        .unwrap();
    writer.execute_batch("COMMIT").unwrap();
    drop(writer);

    let broker_pid = broker.child.as_ref().unwrap().id();
    let before = process_cpu_seconds(broker_pid);
    thread::sleep(WINDOW);
    let broker_cpu = process_cpu_seconds(broker_pid) - before;
    let (waiting_row, status_cpu) = status_with_cpu_seconds(&state, "history-waiting");
    fs::write(&release, "").unwrap();

    assert_eq!(waiting_row["status"], "queued");
    assert_eq!(waiting_row["position"], 1);
    assert!(
        broker_cpu < WINDOW.as_secs_f64() / 4.0,
        "the broker spent {broker_cpu:.2} CPU seconds in a {WINDOW:?} window beside \
         {HISTORY} finished rows"
    );
    assert!(
        status_cpu < 0.1,
        "one status poll spent {status_cpu:.3} CPU seconds beside {HISTORY} finished rows"
    );
    assert_eq!(status(&state, "history-1")["status"], "passed");
    wait_status(&state, "history-waiting", "passed");
    assert!(broker.terminate().success());
}

// Synthetic current rows carry the same decision as the unchanged template.
fn copy_claim_decisions(connection: &Connection, prefix: &str, copies: i64, template: &str) {
    connection
        .execute(
            "WITH RECURSIVE copy(number) AS (
        SELECT 1 UNION ALL SELECT number+1 FROM copy WHERE number<?2)
        INSERT INTO run_claims(run_id,decision_json)
        SELECT ?1||number,decision_json FROM run_claims,copy WHERE run_id=?3",
            params![prefix, copies, template],
        )
        .unwrap();
}

/// Record `count` passed lands of `repository`, finished now, as copies of the finished run
/// `template`.
fn record_passed_lands(state: &Path, template: &str, repository: &str, count: i64) {
    let writer = lock_queue_writes(state);
    let prefix = format!("{template}-{repository}-");
    let recorded: i64 = writer
        .query_row(
            "SELECT COUNT(*) FROM runs WHERE run_id >= ?1 AND run_id < ?1 || '~'",
            params![prefix],
            |row| row.get(0),
        )
        .unwrap();
    let columns = writer
        .prepare(
            "SELECT name FROM pragma_table_info('runs')
             WHERE name NOT IN ('sequence', 'run_id', 'kind', 'repository_id', 'finished_at')
             ORDER BY cid",
        )
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join(", ");
    for number in recorded..recorded + count {
        let run_id = format!("{prefix}{number}");
        writer
            .execute(
                &format!(
                    "INSERT INTO runs (run_id, kind, repository_id, finished_at, {columns})
                     SELECT ?1, 'land', ?2, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'), {columns}
                     FROM runs WHERE run_id = ?3"
                ),
                params![run_id, repository, template],
            )
            .unwrap();
        writer
            .execute(
                "INSERT INTO run_claims (run_id, decision_json)
                 SELECT ?1, json_set(decision_json, '$.identity.kind', 'land',
                                     '$.identity.repository', ?2)
                 FROM run_claims WHERE run_id = ?3",
                params![run_id, repository, template],
            )
            .unwrap();
        writer
            .execute(
                "INSERT INTO run_placement_scopes
                     (run_id, allowed_runtimes_json, required_capabilities_json)
                 SELECT ?1, allowed_runtimes_json, required_capabilities_json
                 FROM run_placement_scopes WHERE run_id = ?2",
                params![run_id, template],
            )
            .unwrap();
    }
    writer.execute_batch("COMMIT").unwrap();
}

/// Give `repository` the three passed lands that earn it batches of four. Needs a free job
/// slot.
fn earn_batches_of_four(state: &Path, temporary: &Path, repository: &str) {
    let checkout = temporary.join("clean-history");
    fs::create_dir(&checkout).unwrap();
    submit_ok(
        state,
        &Submission {
            run_id: "clean-history",
            kind: "check",
            repository: "repo-clean-history",
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    wait_status(state, "clean-history", "passed");
    record_passed_lands(state, "clean-history", repository, 3);
}

/// Queue `copies` more rows exactly like `template`, behind it, in one external commit.
fn queue_copies(state: &Path, template: &str, prefix: &str, copies: i64) {
    let writer = lock_queue_writes(state);
    let columns = writer
        .prepare(
            "SELECT name FROM pragma_table_info('runs')
             WHERE name NOT IN ('sequence', 'run_id') ORDER BY cid",
        )
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join(", ");
    writer
        .execute(
            &format!(
                "WITH RECURSIVE copy(number) AS (
                     SELECT 1 UNION ALL SELECT number + 1 FROM copy WHERE number < ?2
                 )
                 INSERT INTO runs (run_id, {columns})
                 SELECT ?1 || number, {columns} FROM runs, copy WHERE run_id = ?3"
            ),
            params![prefix, copies, template],
        )
        .unwrap();
    copy_claim_decisions(&writer, prefix, copies, template);
    writer.execute_batch("COMMIT").unwrap();
}

#[test]
fn an_idle_broker_does_not_pay_for_a_long_queue() {
    // Nothing can start while the only job slot is taken and nothing changes, so a pass
    // that finds nothing to admit must not be repeated over every queued row each tick.
    const QUEUED: i64 = 1_000;
    const WINDOW: Duration = Duration::from_secs(2);
    let temporary = TestDirectory::new("idle-long-queue");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let order = temporary.path().join("order");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);

    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let _release = ReleaseFiles(vec![release.clone()]);
    submit_ok(
        &state,
        &Submission {
            run_id: "idle-blocker",
            kind: "check",
            repository: "live",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    let first = Submission {
        run_id: "idle-first",
        kind: "check",
        repository: "live",
        checkout: &checkout,
        command: append_command(&order, "first"),
        gate_run_id: None,
    };
    submit_ok(&state, &first);
    queue_copies(&state, "idle-first", "idle-copy-", QUEUED);
    let last = Submission {
        run_id: "idle-last",
        kind: "check",
        repository: "other",
        checkout: &checkout,
        command: append_command(&order, "last"),
        gate_run_id: None,
    };
    submit_ok(&state, &last);

    // Let the broker take in the submissions, then watch it while nothing changes.
    thread::sleep(Duration::from_millis(500));
    let broker_pid = broker.pid();
    let before = process_cpu_seconds(broker_pid);
    thread::sleep(WINDOW);
    let broker_cpu = process_cpu_seconds(broker_pid) - before;
    assert!(
        broker_cpu < WINDOW.as_secs_f64() / 4.0,
        "the broker spent {broker_cpu:.2} CPU seconds in a {WINDOW:?} window with \
         {QUEUED} rows queued behind a running blocker and nothing changing"
    );
    assert_eq!(status(&state, "idle-last")["status"], "queued");

    // Skipping idle passes changes when the queue is walked, not which row starts: with the
    // copies gone, releasing the blocker starts the rest in submission order.
    let writer = lock_queue_writes(&state);
    writer
        .execute("DELETE FROM runs WHERE run_id LIKE 'idle-copy-%'", [])
        .unwrap();
    writer.execute_batch("COMMIT").unwrap();
    drop(writer);
    fs::write(&release, "release").unwrap();
    wait_status(&state, "idle-first", "passed");
    wait_status(&state, "idle-last", "passed");
    assert_eq!(fs::read_to_string(&order).unwrap(), "first\nlast\n");
    assert!(broker.terminate().success());
}

#[test]
fn a_commit_from_another_process_wakes_an_idle_scheduler() {
    // The broker walks the queue again only after something changes.  A commit made by
    // another process, with nothing ending or starting in the broker, is such a change.
    let temporary = TestDirectory::new("foreign-commit-wakes");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 4)]);
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let _release = ReleaseFiles(vec![release.clone()]);
    let ran = temporary.path().join("ran");

    // A running land holds the repository's barrier, so a later land waits behind it, and
    // a check in that later land's worktree waits behind the queued land.
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "wake-running-land",
            kind: "land",
            repository: "repo-wake",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
        &[],
        Some("worktree-wake-running"),
    );
    wait_for(|| entered.exists());
    for (run_id, kind, command) in [
        ("wake-queued-land", "land", touch_command(&ran)),
        ("wake-check", "check", touch_command(&ran)),
    ] {
        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id,
                kind,
                repository: "repo-wake",
                checkout: &checkout,
                command,
                gate_run_id: None,
            },
            &[],
            Some("worktree-wake-queued"),
        );
    }
    // Let the broker settle on a pass that starts nothing.
    thread::sleep(Duration::from_millis(500));
    let check = status(&state, "wake-check");
    assert_eq!(check["status"], "queued");
    assert_eq!(
        check["blocked_by"],
        json!(["repository:repo-wake:barrier:wake-queued-land"])
    );

    // Another process removes the queued land; the broker itself commits nothing.
    let writer = lock_queue_writes(&state);
    writer
        .execute("DELETE FROM runs WHERE run_id = 'wake-queued-land'", [])
        .unwrap();
    writer.execute_batch("COMMIT").unwrap();
    drop(writer);
    wait_status(&state, "wake-check", "passed");
    assert_eq!(status(&state, "wake-running-land")["status"], "running");

    fs::write(&release, "release").unwrap();
    wait_status(&state, "wake-running-land", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn snapshots_and_log_reads_do_not_pay_for_terminal_history() {
    // TUI refreshes and `agc list` call `snapshot` repeatedly, and pressing `l` reads `log`.
    // Neither may deserialize every retained terminal row in SQLite.
    const HISTORY: i64 = 10_000;
    let temporary = TestDirectory::new("history-snapshot");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);

    let caller_pid = std::process::id().to_string();
    let oldest = run(&[
        "submit",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "history-oldest",
        "--kind",
        "check",
        "--label",
        "oldest retained row",
        "--agent",
        "oldest-agent",
        "--repository-id",
        "repo-oldest",
        "--repository",
        "github.com/example/oldest-repo/.git",
        "--worktree-id",
        "wt-oldest",
        "--checkout",
        checkout.to_str().unwrap(),
        "--branch",
        "main",
        "--caller-pid",
        &caller_pid,
        "--resource",
        "jobs=1",
        "--",
        "/bin/sh",
        "-c",
        "printf 'oldest log line\\n'",
    ]);
    assert!(oldest.status.success());
    wait_status(&state, "history-oldest", "passed");

    let padding = "p".repeat(512);
    let template = Submission {
        run_id: "history-template",
        kind: "check",
        repository: "history",
        checkout: &checkout,
        command: touch_command(&temporary.path().join("template-ran")),
        gate_run_id: None,
    };
    assert_submitted(
        &template,
        submit_with_environment(
            &state,
            &template,
            &[
                ("PADDING_A", &padding),
                ("PADDING_B", &padding),
                ("PADDING_C", &padding),
                ("PADDING_D", &padding),
            ],
        ),
    );
    wait_status(&state, "history-template", "passed");

    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let running = Submission {
        run_id: "history-running",
        kind: "check",
        repository: "live",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    submit_ok(&state, &running);
    wait_for(|| entered.exists());

    let writer = lock_queue_writes(&state);
    let columns = writer
        .prepare(
            "SELECT name FROM pragma_table_info('runs')
             WHERE name NOT IN ('sequence', 'run_id', 'finished_at') ORDER BY cid",
        )
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join(", ");
    writer
        .execute(
            &format!(
                "WITH RECURSIVE copy(number) AS (
                     SELECT 1 UNION ALL SELECT number + 1 FROM copy WHERE number < ?1
                 )
                 INSERT INTO runs (run_id, finished_at, {columns})
                 SELECT 'history-' || number, '2099-01-01T00:00:00Z', {columns}
                 FROM runs, copy
                 WHERE run_id = 'history-template'"
            ),
            params![HISTORY],
        )
        .unwrap();
    copy_claim_decisions(&writer, "history-", HISTORY, "history-template");
    // Each copied row carries the template's record of where it may run, as a submission's does.
    writer
        .execute(
            "WITH RECURSIVE copy(number) AS (
                 SELECT 1 UNION ALL SELECT number + 1 FROM copy WHERE number < ?1
             )
             INSERT INTO run_placement_scopes
                 (run_id, allowed_runtimes_json, required_capabilities_json)
             SELECT 'history-' || number, allowed_runtimes_json, required_capabilities_json
             FROM run_placement_scopes, copy
             WHERE run_id = 'history-template'",
            params![HISTORY],
        )
        .unwrap();
    writer.execute_batch("COMMIT").unwrap();
    drop(writer);

    let (snap, snapshot_cpu) = command_with_cpu_seconds(
        &state,
        "unfiltered-snapshot",
        &["snapshot", "--state-dir", state_argument(&state)],
    );
    let (repo_snap, repo_cpu) = command_with_cpu_seconds(
        &state,
        "repo-snapshot",
        &[
            "snapshot",
            "--state-dir",
            state_argument(&state),
            "--repository",
            "github.com/example/oldest-repo",
        ],
    );
    let (log_page, log_cpu) = command_with_cpu_seconds(
        &state,
        "oldest-log",
        &[
            "log",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            "history-oldest",
        ],
    );
    fs::write(&release, "").unwrap();
    wait_status(&state, "history-running", "passed");
    assert!(broker.terminate().success());

    assert_eq!(snap["recent"].as_array().unwrap().len(), 50);
    assert_eq!(snap["recent"][0]["run_id"], format!("history-{HISTORY}"));
    assert_eq!(
        snap["available_filters"]["repositories"]["repo-oldest"],
        "github.com/example/oldest-repo/.git"
    );
    assert!(
        snap["available_filters"]["agents"]
            .as_array()
            .unwrap()
            .contains(&json!("oldest-agent"))
    );
    assert_eq!(snap["available_filters"]["pools"], json!(["local"]));
    assert_eq!(repo_snap["recent"].as_array().unwrap().len(), 1);
    assert_eq!(repo_snap["recent"][0]["run_id"], "history-oldest");
    assert_eq!(log_page["text"], "oldest log line\n");
    assert_eq!(log_page["data"], "b2xkZXN0IGxvZyBsaW5lCg==");
    assert!(
        snapshot_cpu < 0.08,
        "one unfiltered snapshot spent {snapshot_cpu:.3} CPU seconds beside {HISTORY} finished rows"
    );
    assert!(
        repo_cpu < 0.08,
        "one filtered snapshot spent {repo_cpu:.3} CPU seconds beside {HISTORY} finished rows"
    );
    assert!(
        log_cpu < 0.08,
        "one log read spent {log_cpu:.3} CPU seconds beside {HISTORY} finished rows"
    );
}

#[test]
fn a_busy_protocol_read_is_refused_as_retryable_contention() {
    let temporary = TestDirectory::new("busy-protocol-read");
    let state = temporary.path().join("state");
    fs::create_dir(&state).unwrap();
    // Only the read below, which the test expects to be refused, gets the short bound.
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    assert!(broker.terminate().success());
    fs::write(state.join("config.json"), r#"{"database_timeout":0.05}"#).unwrap();

    // An exclusive-mode writer holds the database file lock, so any reader must wait for it.
    let holder = Connection::open(state.join("queue.sqlite3")).unwrap();
    holder
        .execute_batch(
            "PRAGMA locking_mode = EXCLUSIVE;
             BEGIN IMMEDIATE;
             UPDATE coordinator_meta SET value = value WHERE key = 'protocol';
             COMMIT;",
        )
        .unwrap();
    let refused = run(&[
        "status",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "no-such-run",
    ]);
    drop(holder);

    assert!(!refused.status.success());
    let refusal: Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(refusal["code"], "broker-database-busy", "{refusal}");
}

/// A served and stopped spool returned to SQLite's rollback journal, as every new spool is
/// until its first owner switches it to WAL, with `database_timeout` as its busy bound.
///
/// While another connection holds the spool's write lock, the switch to WAL is one of the
/// waits SQLite answers with `SQLITE_BUSY` at once instead of through the busy timeout.
fn rollback_journal_spool(name: &str, database_timeout: Duration) -> (TestDirectory, PathBuf) {
    let temporary = TestDirectory::new(name);
    let state = temporary.path().join("state");
    fs::create_dir(&state).unwrap();
    fs::write(
        state.join("config.json"),
        json!({"database_timeout": database_timeout.as_secs_f64()}).to_string(),
    )
    .unwrap();
    let mut bootstrap = RunningBroker::start(&state, &[("jobs", 1)]);
    assert!(bootstrap.terminate().success());
    let journal: String = Connection::open(state.join("queue.sqlite3"))
        .unwrap()
        .query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))
        .unwrap();
    assert_eq!(journal, "delete");
    (temporary, state)
}

fn journal_mode(state: &Path) -> String {
    Connection::open(state.join("queue.sqlite3"))
        .unwrap()
        .query_row("PRAGMA journal_mode", [], |row| row.get(0))
        .unwrap()
}

#[test]
fn a_starting_broker_waits_for_a_spool_lock_released_within_its_busy_bound() {
    // The bound is the hang guard, so only the release, never the bound, can end the wait.
    const HOLD: Duration = Duration::from_secs(1);
    let (_temporary, state) = rollback_journal_spool("startup-busy-wait", HANG_GUARD);
    let holder = Connection::open(state.join("queue.sqlite3")).unwrap();
    holder.execute_batch("BEGIN IMMEDIATE").unwrap();
    let release = thread::spawn(move || {
        thread::sleep(HOLD);
        holder.execute_batch("ROLLBACK").unwrap();
    });

    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    release.join().unwrap();

    assert_eq!(journal_mode(&state), "wal");
    assert!(broker.terminate().success());
}

#[test]
fn a_starting_broker_refuses_a_busy_spool_only_once_its_busy_bound_is_spent() {
    const BOUND: Duration = Duration::from_secs(1);
    let (_temporary, state) = rollback_journal_spool("startup-busy-refusal", BOUND);
    let holder = Connection::open(state.join("queue.sqlite3")).unwrap();
    holder.execute_batch("BEGIN IMMEDIATE").unwrap();

    let started = Instant::now();
    let refused = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--idle-timeout",
        "30",
        "--capacity",
        "jobs=1",
    ]);
    let waited = started.elapsed();
    holder.execute_batch("ROLLBACK").unwrap();
    drop(holder);

    assert!(!refused.status.success());
    let refusal: Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(refusal["code"], "broker-database-busy", "{refusal}");
    assert!(
        waited >= BOUND,
        "the broker refused after {waited:?}, before its {BOUND:?} busy bound was spent"
    );
    assert_eq!(journal_mode(&state), "delete");
}

#[test]
fn a_serving_broker_never_closes_the_last_spool_connection() {
    // When the last connection to a WAL database closes, SQLite checkpoints and deletes the WAL
    // under an exclusive lock that every opening reader waits behind; on a slow disk that wait
    // outlasts a short database_timeout. A live owner must never be that last connection.
    let temporary = TestDirectory::new("spool-anchor");
    let state = temporary.path().join("state");
    let broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let wal = state.join("queue.sqlite3-wal");
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut samples = 0;
    let mut absent = 0;
    while Instant::now() < deadline {
        samples += 1;
        if !wal.exists() {
            absent += 1;
        }
        thread::sleep(Duration::from_millis(2));
    }
    drop(broker);
    assert_eq!(
        absent, 0,
        "the spool WAL was missing in {absent} of {samples} samples while its owner idled"
    );
}

#[test]
fn inspect_reports_the_spool_generation_and_its_owner_without_requiring_one() {
    // Clients must learn the protocol, the live owner, and any drain from the broker rather
    // than by reading the spool themselves, including when nothing owns it.
    let temporary = TestDirectory::new("inspect");
    let state = temporary.path().join("state");

    let missing = run(&["inspect", "--state-dir", state_argument(&state)]);
    assert!(!missing.status.success());
    let refusal: Value = serde_json::from_slice(&missing.stderr).unwrap();
    assert_eq!(refusal["code"], "broker-state-missing", "{refusal}");

    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let served = json_output(&["inspect", "--state-dir", state_argument(&state)]);
    assert_eq!(served["protocol"], 5);
    assert_eq!(served["maintenance"], Value::Null);
    let owner = &served["owner"];
    assert_eq!(owner["pid"], json!(broker.child.as_ref().unwrap().id()));
    assert_eq!(owner["implementation"], "rust-native");
    assert_eq!(owner["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(owner["capacities"]["jobs"], 1);
    assert!(
        owner["build"]
            .as_str()
            .is_some_and(|build| !build.is_empty()),
        "{owner}"
    );

    assert!(broker.terminate().success());
    let idle = json_output(&["inspect", "--state-dir", state_argument(&state)]);
    assert_eq!(idle["protocol"], 5);
    assert_eq!(idle["owner"], Value::Null);
    assert_eq!(idle["maintenance"], Value::Null);
}

#[test]
fn starting_owner_refuses_ordinary_commands_and_readiness_until_serving_is_published() {
    // A broker binds its socket before replacing `phase=starting` with `phase=serving`. While
    // that final publication is still in flight on disk, readiness checks and ordinary commands
    // must still see `broker-starting` rather than treating the bound socket as serving.
    let temporary = TestDirectory::new("starting-readiness");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();

    let child = Command::new(BROKER)
        .args([
            "serve",
            "--state-dir",
            state_argument(&state),
            "--idle-timeout",
            "120",
            "--capacity",
            "jobs=1",
            "--stop-after",
            "socket-bind",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start paused native broker");
    let pid = child.id();
    let mut pending = RunningBroker { child: Some(child) };
    wait_for(|| {
        process_state(u64::from(pid)).as_deref() == Some("T")
            && connect_broker_socket(&state).is_ok()
    });

    let starting = json_output(&[
        "inspect",
        "--state-dir",
        state_argument(&state),
        "--include-starting",
    ]);
    assert_eq!(starting["owner"]["pid"], json!(pid));
    assert_eq!(starting["owner"]["phase"], "starting");

    for refused in [
        run(&["inspect", "--state-dir", state_argument(&state)]),
        run(&["snapshot", "--state-dir", state_argument(&state)]),
        submit(
            &state,
            &Submission {
                run_id: "check-before-serving",
                kind: "check",
                repository: "repo-starting",
                checkout: &checkout,
                command: vec!["/bin/true".to_owned()],
                gate_run_id: None,
            },
        ),
    ] {
        assert!(
            !refused.status.success(),
            "command accepted a starting owner: stdout={} stderr={}",
            String::from_utf8_lossy(&refused.stdout),
            String::from_utf8_lossy(&refused.stderr),
        );
        let payload: Value = serde_json::from_slice(&refused.stderr).unwrap();
        assert_eq!(payload["code"], "broker-starting", "{payload}");
    }
    assert!(
        !serves(&state, pid),
        "readiness predicate returned true before phase=serving was published"
    );

    signal_process(pid, "-CONT");
    let mut broker = RunningBroker::wait_until_ready(&state, pending.child.take().unwrap());
    let served = json_output(&["inspect", "--state-dir", state_argument(&state)]);
    assert_eq!(served["owner"]["pid"], json!(pid));
    assert_eq!(served["owner"]["phase"], "serving");
    assert!(broker.terminate().success());
}

#[test]
fn queued_and_running_cancellation_are_durable() {
    let temporary = TestDirectory::new("cancel");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");

    submit_ok(
        &state,
        &Submission {
            run_id: "running-cancel",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    submit_ok(
        &state,
        &Submission {
            run_id: "queued-cancel",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: touch_command(&temporary.path().join("never")),
            gate_run_id: None,
        },
    );

    let queued = json_output(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "queued-cancel",
    ]);
    assert_eq!(queued["status"], "cancelled");
    assert_eq!(queued["exit_status"], 130);
    let running = json_output(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "running-cancel",
    ]);
    assert_eq!(running["status"], "running");
    assert_eq!(running["cancel_requested"], true);
    let finished = wait_status(&state, "running-cancel", "cancelled");
    assert_eq!(finished["exit_status"], 130);
    assert!(broker.terminate().success());
}

#[test]
fn committed_cancellation_wins_a_waiting_terminal_transition() {
    let temporary = TestDirectory::new("cancel-terminal-race");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::write(state.join("config.json"), r#"{"database_timeout":1}"#).unwrap();
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "cancel-terminal-race",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());

    let locker = lock_queue_writes(&state);
    locker
        .execute(
            "UPDATE runs SET cancel_requested = 1,
                cancel_requested_at = '2026-08-31T00:00:00Z'
             WHERE run_id = 'cancel-terminal-race'",
            [],
        )
        .unwrap();
    fs::write(&release, "release").unwrap();
    thread::sleep(Duration::from_millis(100));
    locker.execute_batch("COMMIT").unwrap();

    let finished = wait_status(&state, "cancel-terminal-race", "cancelled");
    assert_eq!(finished["exit_status"], 130);
    assert!(broker.terminate().success());
}

#[test]
fn ownership_and_protocol_refusals_are_stable_and_non_mutating() {
    let temporary = TestDirectory::new("ownership");
    let state = temporary.path().join("state");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);

    let started = Instant::now();
    let contender = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
    ]);
    assert!(!contender.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&contender.stderr).unwrap()["code"],
        "broker-already-owned"
    );
    // Refused without waiting out the 10-second default database_timeout.
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(broker.terminate().success());

    let database = state.join("queue.sqlite3");
    let db = Connection::open(&database).unwrap();
    db.execute(
        "UPDATE coordinator_meta SET value = '99' WHERE key = 'protocol'",
        [],
    )
    .unwrap();
    drop(db);
    let unsupported = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
    ]);
    assert!(!unsupported.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&unsupported.stderr).unwrap()["code"],
        "broker-protocol-unsupported"
    );
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT value FROM coordinator_meta WHERE key = 'protocol'",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        "99"
    );
}

#[test]
fn broker_start_retries_a_transient_owner_lock_probe() {
    let temporary = TestDirectory::new("transient-owner-lock");
    let state = temporary.path().join("state");
    fs::create_dir(&state).unwrap();
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(state.join("broker.lock"))
        .unwrap();
    // SAFETY: flock receives a live descriptor owned by `lock`, which remains open until the
    // transient probe is explicitly released below.
    assert_eq!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );

    let mut child = Command::new(BROKER)
        .args([
            "serve",
            "--state-dir",
            state_argument(&state),
            "--capacity",
            "jobs=1",
            "--idle-timeout",
            "30",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    thread::sleep(Duration::from_millis(75));
    if let Some(status) = child.try_wait().unwrap() {
        let stderr = child_stderr(&mut child);
        panic!("broker did not tolerate the transient probe: {status}: {stderr}");
    }

    // SAFETY: this releases only the probe lock acquired on the same live descriptor above.
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_UN) }, 0);
    let mut broker = RunningBroker::wait_until_ready(&state, child);
    assert!(broker.terminate().success());
}

#[test]
fn read_only_commands_share_ownership_probes_without_false_owner_refusal() {
    let temporary = TestDirectory::new("shared-owner-lock-probe");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();

    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let submitted = submit_with_resources(
        &state,
        &Submission {
            run_id: "check-1",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        },
        &[],
    );
    assert!(submitted.status.success());
    wait_status(&state, "check-1", "passed");
    let drained = json_output(&[
        "drain",
        "--state-dir",
        state_argument(&state),
        "--drain-id",
        "drain-684000000001",
        "--reason",
        "concurrent read probe",
    ]);
    assert_eq!(drained["drain_id"], "drain-684000000001");
    assert!(broker.terminate().success());

    // Another concurrent read-only command holds a shared probe lock on `broker.lock` while
    // `broker.owner` still records the exited broker's PID.
    let probe = File::open(state.join("broker.lock")).unwrap();
    // SAFETY: `probe` owns a live descriptor for the duration of this test block.
    assert_eq!(
        unsafe { libc::flock(probe.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) },
        0
    );

    assert_eq!(status(&state, "check-1")["status"], "passed");
    let maintenance = json_output(&["drain-status", "--state-dir", state_argument(&state)]);
    assert!(maintenance["broker_pid"].is_null());
    assert_eq!(maintenance["state"], "drained");
    let inspected = json_output(&["inspect", "--state-dir", state_argument(&state)]);
    assert!(inspected["owner"].is_null());
    assert_eq!(inspected["maintenance"]["state"], "drained");
    let listed = json_output(&["snapshot", "--state-dir", state_argument(&state)]);
    assert!(listed["broker_pid"].is_null());

    // SAFETY: releases the shared probe lock acquired on `probe` above.
    assert_eq!(unsafe { libc::flock(probe.as_raw_fd(), libc::LOCK_UN) }, 0);
}

#[test]
fn read_only_commands_ride_out_bounded_owner_publication_and_exit_handoff() {
    use std::ffi::CString;
    use std::os::fd::FromRawFd;

    let temporary = TestDirectory::new("owner-handoff-window");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();

    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let submitted = submit_with_resources(
        &state,
        &Submission {
            run_id: "check-1",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        },
        &[],
    );
    assert!(submitted.status.success());
    wait_status(&state, "check-1", "passed");
    json_output(&[
        "drain",
        "--state-dir",
        state_argument(&state),
        "--drain-id",
        "drain-684000000002",
        "--reason",
        "owner handoff check",
    ]);
    assert!(broker.terminate().success());

    let owner_path = state.join("broker.owner");
    let dead_record = fs::read_to_string(&owner_path).unwrap();
    let lock = OpenOptions::new()
        .read(true)
        .write(true)
        .open(state.join("broker.lock"))
        .unwrap();

    let run_across_handoff = |arguments: &[&str], on_stale_read: &dyn Fn()| -> Output {
        // SAFETY: `inotify_init1` takes only documented flags and returns a new owned fd or -1.
        let raw_watch = unsafe { libc::inotify_init1(libc::IN_CLOEXEC) };
        assert!(raw_watch >= 0, "{}", std::io::Error::last_os_error());
        // SAFETY: `raw_watch` is a freshly created owned descriptor.
        let mut watch_file = unsafe { File::from_raw_fd(raw_watch) };
        let c_owner = CString::new(owner_path.to_str().unwrap()).unwrap();
        // SAFETY: `watch_file` is open and `c_owner` is a NUL-terminated path string.
        let descriptor = unsafe {
            libc::inotify_add_watch(
                watch_file.as_raw_fd(),
                c_owner.as_ptr(),
                libc::IN_CLOSE_NOWRITE,
            )
        };
        assert!(descriptor >= 0, "{}", std::io::Error::last_os_error());

        let mut child = Command::new(BROKER)
            .args(arguments)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let read_pipe = |mut pipe: Box<dyn Read + Send>| {
            thread::spawn(move || {
                let mut bytes = Vec::new();
                pipe.read_to_end(&mut bytes).map(|_| bytes)
            })
        };
        let stdout = read_pipe(Box::new(child.stdout.take().unwrap()));
        let stderr = read_pipe(Box::new(child.stderr.take().unwrap()));

        let mut poll_fd = libc::pollfd {
            fd: watch_file.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let timeout_ms = i32::try_from(HANG_GUARD.as_millis()).unwrap();
        // SAFETY: `poll_fd` points to one live stack `pollfd` for the duration of the call.
        let ready = unsafe { libc::poll(&mut poll_fd, 1, timeout_ms) };
        assert!(ready > 0, "reader never inspected stale broker.owner");
        let mut buffer = [0_u8; 256];
        let _ = watch_file.read(&mut buffer).unwrap();

        on_stale_read();

        let deadline = Instant::now() + HANG_GUARD;
        let exit = loop {
            if let Some(exit) = child.try_wait().unwrap() {
                break exit;
            }
            assert!(Instant::now() < deadline, "reader hung after handoff");
            thread::sleep(Duration::from_millis(10));
        };
        Output {
            status: exit,
            stdout: stdout.join().unwrap().unwrap(),
            stderr: stderr.join().unwrap().unwrap(),
        }
    };

    // 1. Outgoing owner teardown: lock was still held when probed, `broker.owner` named the
    //    exited process, and the kernel releases `broker.lock` immediately afterwards.
    // SAFETY: `lock` owns a live descriptor for this test.
    assert_eq!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );
    let teardown_status = run_across_handoff(
        &[
            "status",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            "check-1",
        ],
        &|| {
            // SAFETY: releases the exclusive lock held on `lock` above.
            assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_UN) }, 0);
        },
    );
    assert!(
        teardown_status.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&teardown_status.stdout),
        String::from_utf8_lossy(&teardown_status.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&teardown_status.stdout).unwrap()["status"],
        "passed"
    );

    // 2. Incoming replacement owner publication: `broker.lock` is acquired first while
    //    `broker.owner` still names the dead predecessor, then atomic rename publishes the new
    //    live starting owner record.
    fs::write(&owner_path, &dead_record).unwrap();
    // SAFETY: `lock` owns a live descriptor for this test.
    assert_eq!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) },
        0
    );
    let own_pid = std::process::id();
    let own_token = process_start_token(u64::from(own_pid));
    let mut replacement_lines = Vec::new();
    for line in dead_record.lines() {
        if line.starts_with("pid=") {
            replacement_lines.push(format!("pid={own_pid}"));
        } else if line.starts_with("process_start_token=") {
            replacement_lines.push(format!("process_start_token={own_token}"));
        } else if line.starts_with("phase=") {
            replacement_lines.push("phase=starting".to_owned());
        } else {
            replacement_lines.push(line.to_owned());
        }
    }
    let replacement_record = format!("{}\n", replacement_lines.join("\n"));
    let staged_owner = state.join(".broker.owner-test.tmp");
    let replacement_inspect = run_across_handoff(
        &[
            "inspect",
            "--state-dir",
            state_argument(&state),
            "--include-starting",
        ],
        &|| {
            fs::write(&staged_owner, &replacement_record).unwrap();
            fs::rename(&staged_owner, &owner_path).unwrap();
        },
    );
    assert!(
        replacement_inspect.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&replacement_inspect.stdout),
        String::from_utf8_lossy(&replacement_inspect.stderr)
    );
    let inspected: Value = serde_json::from_slice(&replacement_inspect.stdout).unwrap();
    assert_eq!(inspected["owner"]["pid"], json!(own_pid));
    assert_eq!(inspected["owner"]["phase"], "starting");

    // 3. Bounded end of retries: if an exclusive lock holder never publishes a live owner
    //    record, inspection still fails closed with `broker-owner-metadata-invalid`.
    fs::write(&owner_path, &dead_record).unwrap();
    let wedged = run(&[
        "inspect",
        "--state-dir",
        state_argument(&state),
        "--include-starting",
    ]);
    assert!(!wedged.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&wedged.stderr).unwrap()["code"],
        "broker-owner-metadata-invalid"
    );
    // SAFETY: releases the exclusive lock held on `lock` above.
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_UN) }, 0);
}

#[test]
fn replacement_adopts_a_live_worker_without_duplicate_execution() {
    let temporary = TestDirectory::new("adoption");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let starts = temporary.path().join("starts");
    let mut first = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "adopted-check",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, Some(&starts)),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    let worker_pid = status(&state, "adopted-check")["worker_pid"].clone();
    first.kill();

    let mut second = RunningBroker::start(&state, &[("jobs", 1)]);
    assert_eq!(status(&state, "adopted-check")["worker_pid"], worker_pid);
    assert_eq!(fs::read_to_string(&starts).unwrap().lines().count(), 1);
    fs::write(&release, "release").unwrap();
    let interrupted = wait_status(&state, "adopted-check", "interrupted");
    assert_eq!(interrupted["failure_reason"], "worker-result-lost");
    assert_eq!(fs::read_to_string(&starts).unwrap().lines().count(), 1);
    assert!(second.terminate().success());
}

#[test]
fn graceful_stop_interrupts_work_that_outlives_the_stop_grace() {
    let temporary = TestDirectory::new("shutdown-grace");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::write(state.join("config.json"), r#"{"stop_grace":0.3}"#).unwrap();
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "shutdown-overdue",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    let stopped_at = Instant::now();
    broker.signal_terminate();
    assert!(broker.wait().success());
    assert!(stopped_at.elapsed() >= Duration::from_millis(300));
    let row = status(&state, "shutdown-overdue");
    assert_eq!(row["status"], "interrupted");
    assert_eq!(row["exit_status"], 125);
    assert_eq!(row["failure_reason"], "broker-stopped");
}

#[test]
fn a_second_stop_signal_interrupts_running_work_without_waiting_for_the_grace() {
    let temporary = TestDirectory::new("shutdown-second-signal");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    // The grace outlasts the hang guard on the broker's exit, and the job never ends by
    // itself, so only the second signal lets the broker exit before that guard fails the test.
    fs::create_dir(&state).unwrap();
    fs::write(state.join("config.json"), r#"{"stop_grace":3600}"#).unwrap();
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let _release = ReleaseFiles(vec![release.clone()]);
    submit_ok(
        &state,
        &Submission {
            run_id: "shutdown-forced",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    broker.signal_terminate();
    thread::sleep(Duration::from_millis(200));
    assert!(
        broker.is_running(),
        "a first stop signal must wait for running work"
    );
    assert_eq!(status(&state, "shutdown-forced")["status"], "running");
    broker.signal_terminate();
    assert!(broker.wait().success());
    let row = status(&state, "shutdown-forced");
    assert_eq!(row["status"], "interrupted");
    assert_eq!(row["exit_status"], 125);
    assert_eq!(row["failure_reason"], "broker-stopped");
}

#[test]
fn graceful_stop_lets_running_work_finish_and_leaves_queued_work_for_the_next_owner() {
    let temporary = TestDirectory::new("shutdown-queued");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let queued_marker = temporary.path().join("queued-ran");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "shutdown-active",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    submit_ok(
        &state,
        &Submission {
            run_id: "shutdown-queued",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: touch_command(&queued_marker),
            gate_run_id: None,
        },
    );

    broker.signal_terminate();
    thread::sleep(Duration::from_millis(300));
    assert!(
        broker.is_running(),
        "a graceful stop must wait for running work"
    );
    assert_eq!(status(&state, "shutdown-active")["status"], "running");
    fs::write(&release, "release").unwrap();
    assert!(broker.wait().success());
    let active = status(&state, "shutdown-active");
    assert_eq!(active["status"], "passed");
    assert_eq!(active["exit_status"], 0);
    // Capacity freed while stopping, but a stopping owner admits nothing new.
    assert_eq!(status(&state, "shutdown-queued")["status"], "queued");
    assert!(!queued_marker.exists());
}

#[test]
fn graceful_stop_retries_a_contended_interruption_commit() {
    let temporary = TestDirectory::new("shutdown-contention");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::write(
        state.join("config.json"),
        r#"{"database_timeout":0.05,"stop_grace":0}"#,
    )
    .unwrap();
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "shutdown-contended",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    let locker = lock_queue_writes(&state);
    broker.signal_terminate();
    thread::sleep(Duration::from_millis(150));
    let retained_ownership = broker.is_running();
    locker.execute_batch("ROLLBACK").unwrap();
    assert!(
        retained_ownership,
        "broker abandoned a clean shutdown on contention"
    );
    assert!(broker.wait().success());
    let row = status(&state, "shutdown-contended");
    assert_eq!(row["status"], "interrupted");
    assert_eq!(row["failure_reason"], "broker-stopped");
}

#[test]
fn one_worker_start_failure_does_not_stop_the_broker() {
    let temporary = TestDirectory::new("spawn-failure");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let succeeded = temporary.path().join("succeeded");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "bad-executable",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/definitely/not/an/executable".to_owned()],
            gate_run_id: None,
        },
    );
    submit_ok(
        &state,
        &Submission {
            run_id: "good-executable",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: touch_command(&succeeded),
            gate_run_id: None,
        },
    );

    let failed = wait_status(&state, "bad-executable", "failed");
    assert_eq!(failed["failure_reason"], "worker-start-failed");
    wait_status(&state, "good-executable", "passed");
    assert!(succeeded.exists());
    assert!(broker.terminate().success());
}

#[test]
fn transient_database_contention_keeps_the_same_owner_and_honors_timeout() {
    let temporary = TestDirectory::new("database-contention");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::write(state.join("config.json"), r#"{"database_timeout":0.05}"#).unwrap();
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let after = temporary.path().join("after");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let owner_pid = snapshot(&state).unwrap()["broker_pid"].clone();
    submit_ok(
        &state,
        &Submission {
            run_id: "contention-active",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    submit_ok(
        &state,
        &Submission {
            run_id: "contention-after",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: touch_command(&after),
            gate_run_id: None,
        },
    );

    let locker = lock_queue_writes(&state);
    fs::write(&release, "release").unwrap();
    thread::sleep(Duration::from_millis(180));
    let started = Instant::now();
    let refused = run(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "contention-after",
    ]);
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-database-busy"
    );
    // The configured 0.05-second database_timeout, not the 10-second default.
    assert!(started.elapsed() < Duration::from_secs(5));
    locker.execute_batch("ROLLBACK").unwrap();

    wait_status(&state, "contention-active", "passed");
    wait_status(&state, "contention-after", "passed");
    assert!(after.exists());
    assert_eq!(snapshot(&state).unwrap()["broker_pid"], owner_pid);
    assert!(broker.terminate().success());
}

#[test]
fn identity_commit_contention_never_orphans_a_started_worker() {
    let temporary = TestDirectory::new("identity-contention");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::write(state.join("config.json"), r#"{"database_timeout":0.05}"#).unwrap();
    fs::create_dir(&checkout).unwrap();
    let marker = temporary.path().join("worker-ran");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let fifo = state.join("logs/identity-contention.log");
    assert!(
        Command::new("/usr/bin/mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    submit_ok(
        &state,
        &Submission {
            run_id: "identity-contention",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        },
    );
    wait_for(|| {
        let row = status(&state, "identity-contention");
        row["status"] == "running" && row["worker_pid"].is_null()
    });

    let locker = lock_queue_writes(&state);
    let _fifo_reader = OpenOptions::new().read(true).open(&fifo).unwrap();
    thread::sleep(Duration::from_millis(150));
    assert!(
        !marker.exists(),
        "worker ran before its durable identity commit completed"
    );
    locker.execute_batch("ROLLBACK").unwrap();

    let completed = wait_status(&state, "identity-contention", "passed");
    assert!(marker.exists());
    assert!(completed["worker_pid"].is_number());
    assert!(broker.terminate().success());
}

#[test]
fn exhausted_identity_commit_contention_aborts_worker_and_allows_idle_exit() {
    let temporary = TestDirectory::new("identity-contention-exhausted");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let marker = temporary.path().join("worker-must-not-run");
    let holder_entered = temporary.path().join("holder-entered");
    let holder_release = temporary.path().join("holder-release");
    // The broker under test exits once idle for 0.4 seconds, so it must have the row from its
    // first pass: a submission after it starts would have to arrive within that time. A first
    // broker therefore takes the submission while a held check fills its one slot, and stops
    // without admitting it.
    let mut first = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "identity-holder",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: blocking_command(&holder_entered, &holder_release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| holder_entered.exists());
    let fifo = state.join("logs/identity-exhausted.log");
    assert!(
        Command::new("/usr/bin/mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    submit_ok(
        &state,
        &Submission {
            run_id: "identity-exhausted",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        },
    );
    first.signal_terminate();
    fs::write(&holder_release, "release").unwrap();
    assert!(first.wait().success());
    assert_eq!(status(&state, "identity-exhausted")["status"], "queued");
    fs::write(state.join("config.json"), r#"{"database_timeout":0.05}"#).unwrap();
    let mut broker =
        RunningBroker::start_with_options(&state, &[("jobs", 1)], &["--idle-timeout", "0.4"]);
    wait_for(|| {
        let row = status(&state, "identity-exhausted");
        row["status"] == "running" && row["worker_pid"].is_null()
    });

    let locker = lock_queue_writes(&state);
    // Opening the log meets the broker's own opening of it, which it does just before it
    // starts the worker with the log as its output.
    let mut log = OpenOptions::new().read(true).open(&fifo).unwrap();
    // Hold the write lock until the broker has spent its identity-commit retries and ended
    // the worker it started, so it must abort the unrecorded worker instead of spinning
    // indefinitely. The log ends once neither the broker nor that worker holds it. The
    // retries are bounded by the broker's own clock, so the test waits for their end rather
    // than for a time that a descheduled broker could outlast.
    wait_for_writers_to_close(&mut log);
    assert!(
        !marker.exists(),
        "worker ran while identity commit was blocked"
    );
    locker.execute_batch("ROLLBACK").unwrap();
    drop(locker);

    let finished = wait_status(&state, "identity-exhausted", "interrupted");
    assert_eq!(finished["exit_status"], 125);
    assert_eq!(finished["failure_reason"], "worker-result-lost");
    assert!(finished["worker_pid"].is_null());
    assert!(!marker.exists());

    // An unbacked running row must never defeat --idle-timeout once recovered.
    wait_for(|| !broker.is_running());
    assert!(broker.wait().success());
}

#[test]
fn identity_commit_contention_honors_stop_signal_without_orphaning_worker() {
    let temporary = TestDirectory::new("identity-contention-stop");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::write(state.join("config.json"), r#"{"database_timeout":0.05}"#).unwrap();
    fs::create_dir(&checkout).unwrap();
    let marker = temporary.path().join("worker-must-not-run");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let fifo = state.join("logs/identity-stop.log");
    assert!(
        Command::new("/usr/bin/mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success()
    );
    submit_ok(
        &state,
        &Submission {
            run_id: "identity-stop",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        },
    );
    wait_for(|| {
        let row = status(&state, "identity-stop");
        row["status"] == "running" && row["worker_pid"].is_null()
    });

    let locker = lock_queue_writes(&state);
    let _fifo_reader = OpenOptions::new().read(true).open(&fifo).unwrap();
    thread::sleep(Duration::from_millis(150));
    broker.signal_terminate();
    thread::sleep(Duration::from_millis(150));
    locker.execute_batch("ROLLBACK").unwrap();
    drop(locker);

    assert!(broker.wait().success());
    let finished = status(&state, "identity-stop");
    assert_eq!(finished["status"], "interrupted");
    assert_eq!(finished["failure_reason"], "worker-result-lost");
    assert!(finished["worker_pid"].is_null());
    assert!(!marker.exists());
}

#[test]
fn native_owner_refuses_invalid_sections_in_the_shared_broker_config() {
    let temporary = TestDirectory::new("invalid-config");
    for (index, document) in [
        r#"{"capacities":"jobs=2"}"#,
        r#"{"bindings":[]}"#,
        r#"{"cgroup_root":""}"#,
        r#"{"cgroup_io":{"paths":[]}}"#,
        r#"{"cgroup_io":{"paths":["relative"]}}"#,
        r#"{"preempt_after":-1}"#,
        r#"{"preempt_after":"120"}"#,
        r#"{"reserve_after":-1}"#,
        r#"{"reserve_after":"900"}"#,
        r#"{"land_max_batch_size":0}"#,
        r#"{"land_max_batch_size":-1}"#,
        r#"{"land_max_batch_size":"unlimited"}"#,
        r#"{"land_max_batch_size":true}"#,
        r#"{"land_max_batch_size":9223372036854775808}"#,
        r#"{"gate_path":"/bin"}"#,
    ]
    .into_iter()
    .enumerate()
    {
        let state = temporary.path().join(format!("state-{index}"));
        fs::create_dir(&state).unwrap();
        fs::write(state.join("config.json"), document).unwrap();
        let refused = run(&[
            "serve",
            "--state-dir",
            state_argument(&state),
            "--capacity",
            "jobs=1",
            "--idle-timeout",
            "0.1",
        ]);
        assert!(
            !refused.status.success(),
            "invalid config was accepted: {document}"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
            "broker-config-invalid"
        );
        assert!(!state.join("queue.sqlite3").exists());
    }
}

#[test]
fn required_cgroup_binding_refuses_before_user_code_when_delegation_is_unavailable() {
    let temporary = TestDirectory::new("required-cgroup-unavailable");
    let state = temporary.path().join("state");
    let root = temporary.path().join("not-a-cgroup");
    let checkout = temporary.path().join("checkout");
    let marker = temporary.path().join("must-not-run");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cpu": {
                    "backend": "cgroup-v2",
                    "kind": "cpu",
                    "mode": "required",
                    "unit": "logical-cpu"
                }
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1), ("cpu", 1)]);

    let machine = snapshot(&state).unwrap();
    assert_eq!(
        machine["resource_bindings"]["cpu"],
        json!({
            "backend": "cgroup-v2",
            "kind": "cpu",
            "mode": "required",
            "unit": "logical-cpu",
        })
    );
    assert_eq!(
        machine["resource_capabilities"]["cgroup-v2"]["reason"],
        "not-cgroup-v2"
    );

    let submission = Submission {
        run_id: "required-cgroup-unavailable",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: touch_command(&marker),
        gate_run_id: None,
    };
    let submitted = submit_with_resources(&state, &submission, &[("cpu", 1)]);
    assert!(submitted.status.success());
    let failed = wait_status(&state, submission.run_id, "failed");
    assert_eq!(failed["exit_status"], 125);
    assert_eq!(failed["failure_reason"], "resource-enforcement-failed");
    assert_eq!(failed["resource_receipt"]["applied"], json!({}));
    assert!(
        failed["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["resource"] == "cpu"
                && event["stage"] == "probe"
                && event["status"] == "failed"
                && event["code"] == "not-cgroup-v2")
    );
    assert!(!marker.exists());
    assert!(broker.terminate().success());
}

#[test]
fn best_effort_cgroup_binding_runs_unenforced_when_delegation_is_unavailable() {
    let temporary = TestDirectory::new("best-effort-cgroup-unavailable");
    let state = temporary.path().join("state");
    let root = temporary.path().join("not-a-cgroup");
    let checkout = temporary.path().join("checkout");
    let marker = temporary.path().join("ran-unenforced");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cpu": {"backend":"cgroup-v2", "kind":"cpu", "mode":"best-effort", "unit":"logical-cpu"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1), ("cpu", 1)]);
    let submission = Submission {
        run_id: "best-effort-cgroup-unavailable",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: touch_command(&marker),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cpu", 1)])
            .status
            .success()
    );
    let passed = wait_status(&state, submission.run_id, "passed");
    assert!(marker.exists());
    assert_eq!(passed["resource_receipt"]["applied"], json!({}));
    assert!(
        passed["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["resource"] == "cpu"
                && event["stage"] == "probe"
                && event["status"] == "unapplied"
                && event["code"] == "not-cgroup-v2")
    );
    assert!(broker.terminate().success());
}

#[test]
fn project_quota_fixture_provisions_private_scratch_and_retains_usage() {
    let temporary = TestDirectory::new("project-quota-fixture");
    let fixture = temporary.path().join("quota-filesystem");
    let state = fixture.join("state");
    let checkout = temporary.path().join("checkout");
    let report = temporary.path().join("report.json");
    for path in [&fixture, &state, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "disk": {
                    "backend": "project-quota",
                    "kind": "storage",
                    "mode": "required",
                    "unit": "bytes"
                },
                "disk_inodes": {
                    "backend": "project-quota",
                    "kind": "inodes",
                    "mode": "required",
                    "unit": "inodes"
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        &["--project-quota-fixture", fixture.to_str().unwrap()],
    );
    let machine = snapshot(&state).unwrap();
    assert_eq!(
        machine["resource_capabilities"]["project-quota"]["available"],
        true
    );

    let command = vec![
        "/usr/bin/python3".to_owned(),
        "-c".to_owned(),
        "import ctypes,json,os,pathlib,sys; target=pathlib.Path(os.environ['TMPDIR']); (target/'payload').write_bytes(b'x'*8192); status={line.split(':',1)[0]:line.split(':',1)[1].strip() for line in pathlib.Path('/proc/self/status').read_text().splitlines() if ':' in line}; libc=ctypes.CDLL(None,use_errno=True); ctypes.set_errno(0); reacquire=libc.prctl(47,2,21,0,0); pathlib.Path(sys.argv[1]).write_text(json.dumps({'target':str(target),'mode':target.stat().st_mode & 0o777,'caps':[status[name] for name in ('CapEff','CapPrm','CapInh','CapAmb')],'no_new_privs':status['NoNewPrivs'],'reacquire':[reacquire,ctypes.get_errno()]}))".to_owned(),
        report.to_str().unwrap().to_owned(),
    ];
    let submission = Submission {
        run_id: "project-quota-fixture",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command,
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &submission,
            &[("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        )
        .status
        .success()
    );
    let passed = wait_status(&state, submission.run_id, "passed");
    let observed: Value = serde_json::from_slice(&fs::read(&report).unwrap()).unwrap();
    let target = PathBuf::from(observed["target"].as_str().unwrap());
    assert_eq!(observed["mode"], 0o700);
    assert_eq!(
        observed["caps"],
        json!([
            "0000000000000000",
            "0000000000000000",
            "0000000000000000",
            "0000000000000000"
        ])
    );
    assert_eq!(observed["no_new_privs"], "1");
    assert_eq!(observed["reacquire"], json!([-1, libc::EPERM]));
    assert_eq!(
        passed["resource_receipt"]["applied"],
        json!({"disk": 8 * 1024 * 1024, "disk_inodes": 64})
    );
    assert!(passed["resource_receipt"]["peak"]["disk"].as_u64().unwrap() >= 8192);
    assert!(
        passed["resource_receipt"]["peak"]["disk_inodes"]
            .as_u64()
            .unwrap()
            >= 2
    );
    assert!(!target.exists());
    assert!(
        fs::read_dir(state.join("project-quota").join("runs"))
            .unwrap()
            .next()
            .is_none()
    );
    assert!(broker.terminate().success());
}

#[test]
fn project_quota_fixture_refuses_incomplete_misaligned_or_mixed_policies() {
    let temporary = TestDirectory::new("project-quota-policy-refusals");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let cases = [
        (
            "missing-inodes",
            json!({
                "disk": {"backend":"project-quota", "kind":"storage", "mode":"required", "unit":"bytes"},
                "disk_inodes": {"backend":"project-quota", "kind":"inodes", "mode":"required", "unit":"inodes"}
            }),
            vec![("disk", 8 * 1024 * 1024)],
            "quota-policy-incomplete",
        ),
        (
            "misaligned-bytes",
            json!({
                "disk": {"backend":"project-quota", "kind":"storage", "mode":"required", "unit":"bytes"},
                "disk_inodes": {"backend":"project-quota", "kind":"inodes", "mode":"required", "unit":"inodes"}
            }),
            vec![("disk", 8 * 1024 * 1024 + 1), ("disk_inodes", 64)],
            "quota-byte-alignment-invalid",
        ),
        (
            "mixed-modes",
            json!({
                "disk": {"backend":"project-quota", "kind":"storage", "mode":"required", "unit":"bytes"},
                "disk_inodes": {"backend":"project-quota", "kind":"inodes", "mode":"best-effort", "unit":"inodes"}
            }),
            vec![("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
            "quota-mode-mismatch",
        ),
    ];
    for (name, bindings, requested, expected_code) in cases {
        let fixture = temporary.path().join(format!("fixture-{name}"));
        let state = fixture.join("state");
        fs::create_dir_all(&state).unwrap();
        fs::write(
            state.join("config.json"),
            serde_json::to_vec(&json!({"bindings": bindings})).unwrap(),
        )
        .unwrap();
        let mut capacities = vec![
            ("jobs", 1),
            ("disk", 16 * 1024 * 1024),
            ("disk_inodes", 128),
        ];
        if name == "missing-inodes" {
            capacities.retain(|(resource, _)| *resource != "disk_inodes");
        }
        let mut broker = RunningBroker::start_with_options(
            &state,
            &capacities,
            &["--project-quota-fixture", fixture.to_str().unwrap()],
        );
        let marker = temporary.path().join(format!("must-not-run-{name}"));
        let submission = Submission {
            run_id: name,
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        };
        assert!(
            submit_with_resources(&state, &submission, &requested)
                .status
                .success()
        );
        let failed = wait_status(&state, name, "failed");
        assert_eq!(failed["failure_reason"], "resource-enforcement-failed");
        assert!(
            failed["resource_receipt"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["stage"] == "prepare" && event["code"] == expected_code),
            "{name}: {failed}"
        );
        assert!(!marker.exists());
        assert!(broker.terminate().success());
    }
}

#[test]
fn unavailable_project_quota_obeys_required_or_best_effort_no_scratch() {
    let temporary = TestDirectory::new("project-quota-unavailable");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    for (mode, expected_status, ran) in [
        ("required", "failed", false),
        ("best-effort", "passed", true),
    ] {
        let fixture = temporary.path().join(format!("missing-{mode}"));
        let state = temporary.path().join(format!("state-{mode}"));
        fs::create_dir(&state).unwrap();
        write_project_quota_config(&state, mode);
        let mut broker = RunningBroker::start_with_options(
            &state,
            &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
            &["--project-quota-fixture", fixture.to_str().unwrap()],
        );
        assert_eq!(
            snapshot(&state).unwrap()["resource_capabilities"]["project-quota"]["reason"],
            "quota-root-unavailable"
        );
        let report = temporary.path().join(format!("environment-{mode}.json"));
        let submission = Submission {
            run_id: mode,
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: vec![
                "/usr/bin/python3".to_owned(),
                "-c".to_owned(),
                "import json,os,pathlib,sys; pathlib.Path(sys.argv[1]).write_text(json.dumps({name: os.environ.get(name) for name in ('TMPDIR','TMP','TEMP')}), encoding='ascii')".to_owned(),
                report.to_string_lossy().into_owned(),
            ],
            gate_run_id: None,
        };
        assert!(
            submit_with_resources_and_environment(
                &state,
                &submission,
                &[("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
                &[
                    ("TMPDIR", "/caller/tmp"),
                    ("TMP", "/caller/tmp"),
                    ("TEMP", "/caller/tmp"),
                ],
            )
            .status
            .success()
        );
        let finished = wait_status(&state, mode, expected_status);
        assert_eq!(report.exists(), ran);
        if ran {
            assert_eq!(
                serde_json::from_str::<Value>(&fs::read_to_string(&report).unwrap()).unwrap(),
                json!({"TMPDIR": null, "TMP": null, "TEMP": null})
            );
        }
        assert_eq!(
            finished["resource_receipt"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| event["code"] == "quota-root-unavailable")
                .count(),
            2
        );
        assert!(broker.terminate().success());
    }
}

#[test]
fn project_quota_worker_privilege_refusal_always_fails_closed() {
    let temporary = TestDirectory::new("project-quota-privilege-refusal");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    for mode in ["required", "best-effort"] {
        let fixture = temporary.path().join(format!("fixture-{mode}"));
        let state = fixture.join("state");
        fs::create_dir_all(&state).unwrap();
        write_project_quota_config(&state, mode);
        let mut broker = RunningBroker::start_with_options(
            &state,
            &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
            &[
                "--project-quota-fixture",
                fixture.to_str().unwrap(),
                "--worker-fault",
                "privilege-verification",
            ],
        );
        let marker = temporary.path().join(format!("must-not-run-{mode}"));
        let submission = Submission {
            run_id: mode,
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        };
        assert!(
            submit_with_resources(
                &state,
                &submission,
                &[("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
            )
            .status
            .success()
        );
        let failed = wait_status(&state, mode, "failed");
        assert_eq!(failed["exit_status"], 125);
        assert_eq!(failed["failure_reason"], "resource-enforcement-failed");
        assert!(!marker.exists());
        assert_eq!(
            failed["resource_receipt"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|event| event["code"] == "worker-privilege-drop-unverified")
                .count(),
            2
        );
        assert!(broker.terminate().success());
    }
}

#[test]
fn project_quota_fixture_keeps_parallel_allocations_distinct() {
    let temporary = TestDirectory::new("project-quota-parallel");
    let fixture = temporary.path().join("fixture");
    let state = fixture.join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    write_project_quota_config(&state, "required");
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 2), ("disk", 8 * 1024 * 1024), ("disk_inodes", 128)],
        &["--project-quota-fixture", fixture.to_str().unwrap()],
    );
    let script = with_test_alive(
        "import os,pathlib,sys,time; target=pathlib.Path(os.environ['TMPDIR']); (target/'payload').write_bytes(b'x'*4096); pathlib.Path(sys.argv[1]).write_text(str(target)); release=pathlib.Path(sys.argv[2]);\nwhile not release.exists() and PYTHON_TEST_ALIVE: time.sleep(.01)",
    );
    let mut submissions = Vec::new();
    for (name, repository) in [
        ("quota-parallel-a", "repo-a"),
        ("quota-parallel-b", "repo-b"),
    ] {
        let report = temporary.path().join(format!("{name}.path"));
        let release = temporary.path().join(format!("{name}.release"));
        let submission = Submission {
            run_id: name,
            kind: "check",
            repository,
            checkout: &checkout,
            command: vec![
                "/usr/bin/python3".to_owned(),
                "-c".to_owned(),
                script.to_owned(),
                report.to_str().unwrap().to_owned(),
                release.to_str().unwrap().to_owned(),
            ],
            gate_run_id: None,
        };
        assert!(
            submit_with_resources(
                &state,
                &submission,
                &[("disk", 4 * 1024 * 1024), ("disk_inodes", 32)],
            )
            .status
            .success()
        );
        submissions.push((name, report, release));
    }
    let targets: Vec<_> = submissions
        .iter()
        .map(|(_, report, _)| {
            PathBuf::from(String::from_utf8(wait_for_nonempty_file(report)).unwrap())
        })
        .collect();
    assert_ne!(targets[0], targets[1]);
    assert!(targets.iter().all(|target| target.is_dir()));
    for (_, _, release) in &submissions {
        fs::write(release, "release").unwrap();
    }
    for (name, _, _) in &submissions {
        let passed = wait_status(&state, name, "passed");
        assert_eq!(
            passed["resource_receipt"]["applied"],
            json!({"disk": 4 * 1024 * 1024, "disk_inodes": 32})
        );
    }
    assert!(targets.iter().all(|target| !target.exists()));
    let registry: Value = serde_json::from_slice(
        &fs::read(fixture.join(".agcoord-project-quota-fixture.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(registry["projects"], json!({}));
    assert!(broker.terminate().success());
}

#[test]
fn project_quota_cancellation_retains_terminal_usage_before_cleanup() {
    let temporary = TestDirectory::new("project-quota-cancel");
    let fixture = temporary.path().join("fixture");
    let state = fixture.join("state");
    let checkout = temporary.path().join("checkout");
    let report = temporary.path().join("target.path");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    write_project_quota_config(&state, "required");
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        &["--project-quota-fixture", fixture.to_str().unwrap()],
    );
    let submission = Submission {
        run_id: "project-quota-cancel",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            with_test_alive(
                "import os,pathlib,sys,time; target=pathlib.Path(os.environ['TMPDIR']); (target/'payload').write_bytes(b'x'*8192); pathlib.Path(sys.argv[1]).write_text(str(target));\nwhile PYTHON_TEST_ALIVE: time.sleep(1)",
            ),
            report.to_str().unwrap().to_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &submission,
            &[("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        )
        .status
        .success()
    );
    let target = PathBuf::from(String::from_utf8(wait_for_nonempty_file(&report)).unwrap());
    assert!(
        run(&[
            "cancel",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            submission.run_id,
        ])
        .status
        .success()
    );
    let cancelled = wait_status(&state, submission.run_id, "cancelled");
    assert!(
        cancelled["resource_receipt"]["peak"]["disk"]
            .as_u64()
            .unwrap()
            >= 8192
    );
    assert!(
        cancelled["resource_receipt"]["peak"]["disk_inodes"]
            .as_u64()
            .unwrap()
            >= 2
    );
    let codes: BTreeSet<_> = cancelled["resource_receipt"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["code"].as_str())
        .collect();
    assert!(codes.contains("cancelled"));
    assert!(codes.contains("finished"));
    assert!(codes.contains("cleaned"));
    assert!(!target.exists());
    assert!(broker.terminate().success());
}

#[test]
fn replacement_recovers_live_project_quota_state_and_cleans_owned_data() {
    let temporary = TestDirectory::new("project-quota-recovery");
    let fixture = temporary.path().join("fixture");
    let state = fixture.join("state");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered.path");
    let release = temporary.path().join("release");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    write_project_quota_config(&state, "required");
    let fixture_argument = fixture.to_str().unwrap();
    let mut crashing = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        &[
            "--project-quota-fixture",
            fixture_argument,
            "--crash-after",
            "worker-release",
        ],
    );
    let submission = Submission {
        run_id: "project-quota-recovery",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            with_test_alive(
                "import os,pathlib,sys,time; target=pathlib.Path(os.environ['TMPDIR']); (target/'survives').write_bytes(b'x'*8192); pathlib.Path(sys.argv[1]).write_text(str(target)); release=pathlib.Path(sys.argv[2]);\nwhile not release.exists() and PYTHON_TEST_ALIVE: time.sleep(.01)",
            ),
            entered.to_str().unwrap().to_owned(),
            release.to_str().unwrap().to_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &submission,
            &[("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        )
        .status
        .success()
    );
    assert_eq!(crashing.wait().code(), Some(86));
    let target = PathBuf::from(String::from_utf8(wait_for_nonempty_file(&entered)).unwrap());
    let original_pid = status(&state, submission.run_id)["worker_pid"].clone();
    let mut replacement = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        &["--project-quota-fixture", fixture_argument],
    );
    assert_eq!(
        status(&state, submission.run_id)["worker_pid"],
        original_pid
    );
    fs::write(&release, "release").unwrap();
    let interrupted = wait_status(&state, submission.run_id, "interrupted");
    assert_eq!(interrupted["failure_reason"], "worker-result-lost");
    assert!(
        interrupted["resource_receipt"]["peak"]["disk"]
            .as_u64()
            .unwrap()
            >= 8192
    );
    let codes: BTreeSet<_> = interrupted["resource_receipt"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["code"].as_str())
        .collect();
    assert!(codes.contains("finished"));
    assert!(codes.contains("cleaned"));
    assert!(!target.exists());
    assert!(replacement.terminate().success());
}

#[test]
fn project_quota_identity_and_setup_crashes_reclaim_without_execution() {
    let temporary = TestDirectory::new("project-quota-pre-release-crashes");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    for crash_point in ["worker-identity-commit", "worker-setup-commit"] {
        let fixture = temporary.path().join(format!("fixture-{crash_point}"));
        let state = fixture.join("state");
        fs::create_dir_all(&state).unwrap();
        write_project_quota_config(&state, "required");
        let fixture_argument = fixture.to_str().unwrap();
        let marker = temporary.path().join(format!("must-not-run-{crash_point}"));
        let mut crashing = RunningBroker::start_with_options(
            &state,
            &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
            &[
                "--project-quota-fixture",
                fixture_argument,
                "--crash-after",
                crash_point,
            ],
        );
        let submission = Submission {
            run_id: crash_point,
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        };
        assert!(
            submit_with_resources(
                &state,
                &submission,
                &[("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
            )
            .status
            .success()
        );
        assert_eq!(crashing.wait().code(), Some(86));
        thread::sleep(Duration::from_millis(100));
        assert!(!marker.exists());
        let mut replacement = RunningBroker::start_with_options(
            &state,
            &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
            &["--project-quota-fixture", fixture_argument],
        );
        let interrupted = wait_status(&state, crash_point, "interrupted");
        assert_eq!(interrupted["failure_reason"], "worker-result-lost");
        assert!(!marker.exists());
        assert!(
            fs::read_dir(state.join("project-quota").join("runs"))
                .unwrap()
                .next()
                .is_none()
        );
        let registry: Value = serde_json::from_slice(
            &fs::read(fixture.join(".agcoord-project-quota-fixture.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(registry["projects"], json!({}));
        assert!(replacement.terminate().success());
    }
}

#[test]
fn replacement_refuses_a_changed_project_quota_handle_without_mutation() {
    let temporary = TestDirectory::new("project-quota-handle-mismatch");
    let fixture = temporary.path().join("fixture");
    let state = fixture.join("state");
    let checkout = temporary.path().join("checkout");
    let marker = temporary.path().join("must-not-run");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    write_project_quota_config(&state, "required");
    let fixture_argument = fixture.to_str().unwrap();
    let mut crashing = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        &[
            "--project-quota-fixture",
            fixture_argument,
            "--crash-after",
            "worker-identity-commit",
        ],
    );
    let submission = Submission {
        run_id: "project-quota-handle-mismatch",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: touch_command(&marker),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &submission,
            &[("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        )
        .status
        .success()
    );
    assert_eq!(crashing.wait().code(), Some(86));
    let database = state.join("queue.sqlite3");
    let db = Connection::open(&database).unwrap();
    let original_state: String = db
        .query_row(
            "SELECT resource_state_json FROM runs WHERE run_id = ?1",
            params![submission.run_id],
            |row| row.get(0),
        )
        .unwrap();
    let mut changed: Value = serde_json::from_str(&original_state).unwrap();
    changed["project-quota"]["handle"]["token"] = json!("00000000000000000000000000000000");
    let changed_state = serde_json::to_string(&changed).unwrap();
    db.execute(
        "UPDATE runs SET resource_state_json = ?1 WHERE run_id = ?2",
        params![changed_state, submission.run_id],
    )
    .unwrap();
    drop(db);
    let manifest = fs::read_dir(state.join("project-quota"))
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("run-"))
        })
        .unwrap();
    let manifest_before = fs::read(&manifest).unwrap();
    let registry_path = fixture.join(".agcoord-project-quota-fixture.json");
    let registry_before = fs::read(&registry_path).unwrap();

    let refused = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
        "--capacity",
        "disk=8388608",
        "--capacity",
        "disk_inodes=64",
        "--project-quota-fixture",
        fixture_argument,
    ]);
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-row-invalid"
    );
    assert_eq!(fs::read(&manifest).unwrap(), manifest_before);
    assert_eq!(fs::read(&registry_path).unwrap(), registry_before);
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT resource_state_json FROM runs WHERE run_id = ?1",
            params![submission.run_id],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        changed_state
    );
    db.execute(
        "UPDATE runs SET resource_state_json = ?1 WHERE run_id = ?2",
        params![original_state, submission.run_id],
    )
    .unwrap();
    drop(db);
    let mut replacement = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        &["--project-quota-fixture", fixture_argument],
    );
    wait_status(&state, submission.run_id, "interrupted");
    assert!(!marker.exists());
    assert!(!manifest.exists());
    assert!(replacement.terminate().success());
}

#[test]
fn project_quota_cleanup_refuses_a_replaced_tree_without_removing_it() {
    let temporary = TestDirectory::new("project-quota-tree-reuse");
    let fixture = temporary.path().join("fixture");
    let state = fixture.join("state");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered.path");
    let release = temporary.path().join("release");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    write_project_quota_config(&state, "required");
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        &["--project-quota-fixture", fixture.to_str().unwrap()],
    );
    let submission = Submission {
        run_id: "project-quota-tree-reuse",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            with_test_alive(
                "import os,pathlib,sys,time; target=pathlib.Path(os.environ['TMPDIR']); (target/'owned').write_text('owned'); pathlib.Path(sys.argv[1]).write_text(str(target)); release=pathlib.Path(sys.argv[2]);\nwhile not release.exists() and PYTHON_TEST_ALIVE: time.sleep(.01)",
            ),
            entered.to_str().unwrap().to_owned(),
            release.to_str().unwrap().to_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &submission,
            &[("disk", 8 * 1024 * 1024), ("disk_inodes", 64)],
        )
        .status
        .success()
    );
    let target = PathBuf::from(String::from_utf8(wait_for_nonempty_file(&entered)).unwrap());
    let original_identity = fs::metadata(&target).unwrap().ino();
    let replacement_tree = target.with_extension("replacement");
    fs::create_dir(&replacement_tree).unwrap();
    fs::set_permissions(&replacement_tree, fs::Permissions::from_mode(0o700)).unwrap();
    assert_ne!(
        fs::metadata(&replacement_tree).unwrap().ino(),
        original_identity
    );
    let replacement = replacement_tree.join("replacement");
    fs::write(&replacement, "must survive").unwrap();
    fs::remove_dir_all(&target).unwrap();
    fs::rename(&replacement_tree, &target).unwrap();
    let replacement = target.join("replacement");
    fs::write(&release, "release").unwrap();
    let passed = wait_status(&state, submission.run_id, "passed");
    assert!(target.is_dir());
    assert_eq!(fs::read_to_string(&replacement).unwrap(), "must survive");
    assert!(
        passed["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["code"] == "quota-tree-reused" && event["status"] == "failed")
    );
    assert!(broker.terminate().success());
}

#[test]
fn real_ext4_project_quota_enforces_bytes_inodes_and_parallel_identity() {
    if std::env::var_os("AGCOORD_TEST_PROJECT_QUOTA").as_deref() != Some(std::ffi::OsStr::new("1"))
    {
        return;
    }
    for command in ["mkfs.ext4", "mount", "umount"] {
        assert!(
            Command::new("/usr/bin/env")
                .args(["sh", "-c", &format!("command -v {command}")])
                .stdout(Stdio::null())
                .status()
                .unwrap()
                .success(),
            "{command} is required for the real quota test"
        );
    }
    let temporary = TestDirectory::new("real-project-quota");
    let image = temporary.path().join("project-quota.ext4");
    let mountpoint = temporary.path().join("mounted");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&mountpoint).unwrap();
    fs::create_dir(&checkout).unwrap();
    File::create(&image)
        .unwrap()
        .set_len(128 * 1024 * 1024)
        .unwrap();
    assert!(
        Command::new("mkfs.ext4")
            .args(["-q", "-F", "-O", "quota,project", "-Q", "prjquota"])
            .arg(&image)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("mount")
            .args(["-o", "loop,prjquota"])
            .arg(&image)
            .arg(&mountpoint)
            .status()
            .unwrap()
            .success()
    );
    let _mount = MountGuard(mountpoint.clone());
    let state = mountpoint.join("state");
    fs::create_dir(&state).unwrap();
    write_project_quota_config(&state, "required");
    let mut broker = RunningBroker::start(
        &state,
        &[
            ("jobs", 2),
            ("disk", 16 * 1024 * 1024),
            ("disk_inodes", 256),
        ],
    );
    assert_eq!(
        snapshot(&state).unwrap()["resource_capabilities"]["project-quota"]["available"],
        true
    );

    let byte_report = temporary.path().join("byte-report.json");
    let byte_submission = Submission {
        run_id: "real-project-quota-bytes",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            r#"import errno,json,os,pathlib,sys
target=pathlib.Path(os.environ['TMPDIR'])
fd=os.open(target/'payload', os.O_WRONLY|os.O_CREAT|os.O_EXCL, 0o600)
written=0
limited=False
try:
    while True:
        try: written += os.write(fd, b'x'*4096)
        except OSError as exc:
            if exc.errno not in (errno.EDQUOT, errno.ENOSPC): raise
            limited=True
            break
finally: os.close(fd)
pathlib.Path(sys.argv[1]).write_text(json.dumps({'limited':limited,'target':str(target),'written':written}))"#.to_owned(),
            byte_report.to_str().unwrap().to_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &byte_submission,
            &[("disk", 2 * 1024 * 1024), ("disk_inodes", 128)],
        )
        .status
        .success()
    );
    let byte_finished = wait_status(&state, byte_submission.run_id, "passed");
    let byte_observed: Value = serde_json::from_slice(&fs::read(&byte_report).unwrap()).unwrap();
    assert_eq!(byte_observed["limited"], true);
    assert!(byte_observed["written"].as_u64().unwrap() > 0);
    assert!(byte_observed["written"].as_u64().unwrap() <= 2 * 1024 * 1024);
    assert!(!Path::new(byte_observed["target"].as_str().unwrap()).exists());
    assert!(
        byte_finished["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["code"] == "storage-byte-limit-hit")
    );

    let inode_report = temporary.path().join("inode-report.json");
    let inode_submission = Submission {
        run_id: "real-project-quota-inodes",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            r#"import errno,json,os,pathlib,sys
target=pathlib.Path(os.environ['TMPDIR'])
created=0
limited=False
while True:
    try:
        (target/f'item-{created}').touch(exist_ok=False)
        created += 1
    except OSError as exc:
        if exc.errno not in (errno.EDQUOT, errno.ENOSPC): raise
        limited=True
        break
pathlib.Path(sys.argv[1]).write_text(json.dumps({'created':created,'limited':limited,'target':str(target)}))"#.to_owned(),
            inode_report.to_str().unwrap().to_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &inode_submission,
            &[("disk", 8 * 1024 * 1024), ("disk_inodes", 16)],
        )
        .status
        .success()
    );
    let inode_finished = wait_status(&state, inode_submission.run_id, "passed");
    let inode_observed: Value = serde_json::from_slice(&fs::read(&inode_report).unwrap()).unwrap();
    assert_eq!(inode_observed["limited"], true);
    assert!(inode_observed["created"].as_u64().unwrap() > 0);
    assert!(inode_observed["created"].as_u64().unwrap() < 16);
    assert!(!Path::new(inode_observed["target"].as_str().unwrap()).exists());
    assert!(
        inode_finished["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["code"] == "storage-inode-limit-hit")
    );

    let parallel_script = with_test_alive(
        "import fcntl,json,os,pathlib,struct,sys,time; target=pathlib.Path(os.environ['TMPDIR']); (target/'payload').write_bytes(b'x'*(1024*1024)); raw=bytearray(28); descriptor=os.open(target,os.O_RDONLY|os.O_DIRECTORY); fcntl.ioctl(descriptor,(2<<30)|(28<<16)|(ord('X')<<8)|31,raw,True); os.close(descriptor); project_id=struct.unpack_from('I',raw,12)[0]; pathlib.Path(sys.argv[1]).write_text(json.dumps({'target':str(target),'project_id':project_id})); release=pathlib.Path(sys.argv[2]);\nwhile not release.exists() and PYTHON_TEST_ALIVE: time.sleep(.01)",
    );
    let mut parallel = Vec::new();
    for (name, repository) in [("real-quota-a", "repo-a"), ("real-quota-b", "repo-b")] {
        let report = temporary.path().join(format!("{name}.path"));
        let release = temporary.path().join(format!("{name}.release"));
        let submission = Submission {
            run_id: name,
            kind: "check",
            repository,
            checkout: &checkout,
            command: vec![
                "/usr/bin/python3".to_owned(),
                "-c".to_owned(),
                parallel_script.to_owned(),
                report.to_str().unwrap().to_owned(),
                release.to_str().unwrap().to_owned(),
            ],
            gate_run_id: None,
        };
        assert!(
            submit_with_resources(
                &state,
                &submission,
                &[("disk", 4 * 1024 * 1024), ("disk_inodes", 64)],
            )
            .status
            .success()
        );
        parallel.push((name, report, release));
    }
    let observations: Vec<Value> = parallel
        .iter()
        .map(|(_, report, _)| serde_json::from_slice(&wait_for_nonempty_file(report)).unwrap())
        .collect();
    let targets: Vec<_> = observations
        .iter()
        .map(|observed| PathBuf::from(observed["target"].as_str().unwrap()))
        .collect();
    assert_ne!(targets[0], targets[1]);
    assert_ne!(observations[0]["project_id"], observations[1]["project_id"]);
    for (_, _, release) in &parallel {
        fs::write(release, "release").unwrap();
    }
    for (name, _, _) in &parallel {
        wait_status(&state, name, "passed");
    }
    assert!(targets.iter().all(|target| !target.exists()));
    assert!(broker.terminate().success());

    for crash_point in ["worker-identity-commit", "worker-setup-commit"] {
        let marker = temporary.path().join(format!("{crash_point}-must-not-run"));
        let mut crashing = RunningBroker::start_with_options(
            &state,
            &[("jobs", 1), ("disk", 8 * MIB), ("disk_inodes", 64)],
            &["--crash-after", crash_point],
        );
        let submission = Submission {
            run_id: crash_point,
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        };
        assert!(
            submit_with_resources(
                &state,
                &submission,
                &[("disk", 8 * MIB), ("disk_inodes", 64)],
            )
            .status
            .success()
        );
        assert_eq!(crashing.wait().code(), Some(86));
        thread::sleep(Duration::from_millis(100));
        assert!(!marker.exists());
        let mut replacement = RunningBroker::start(
            &state,
            &[("jobs", 1), ("disk", 8 * MIB), ("disk_inodes", 64)],
        );
        let interrupted = wait_status(&state, crash_point, "interrupted");
        assert_eq!(interrupted["failure_reason"], "worker-result-lost");
        assert!(!marker.exists());
        assert!(
            fs::read_dir(state.join("project-quota").join("runs"))
                .unwrap()
                .next()
                .is_none()
        );
        assert!(replacement.terminate().success());
    }

    let crash_entered = temporary.path().join("crash-entered.path");
    let crash_release = temporary.path().join("crash-release");
    let mut crashing = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("disk", 8 * MIB), ("disk_inodes", 64)],
        &["--crash-after", "worker-release"],
    );
    let crash_submission = Submission {
        run_id: "real-project-quota-recovery",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            with_test_alive(
                "import os,pathlib,sys,time; target=pathlib.Path(os.environ['TMPDIR']); (target/'survives').write_bytes(b'x'*8192); pathlib.Path(sys.argv[1]).write_text(str(target)); release=pathlib.Path(sys.argv[2]);\nwhile not release.exists() and PYTHON_TEST_ALIVE: time.sleep(.01)",
            ),
            crash_entered.to_str().unwrap().to_owned(),
            crash_release.to_str().unwrap().to_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &crash_submission,
            &[("disk", 8 * MIB), ("disk_inodes", 64)],
        )
        .status
        .success()
    );
    assert_eq!(crashing.wait().code(), Some(86));
    let crash_target =
        PathBuf::from(String::from_utf8(wait_for_nonempty_file(&crash_entered)).unwrap());
    let original_pid = status(&state, crash_submission.run_id)["worker_pid"].clone();
    let mut replacement = RunningBroker::start(
        &state,
        &[("jobs", 1), ("disk", 8 * MIB), ("disk_inodes", 64)],
    );
    assert_eq!(
        status(&state, crash_submission.run_id)["worker_pid"],
        original_pid
    );
    fs::write(&crash_release, "release").unwrap();
    let interrupted = wait_status(&state, crash_submission.run_id, "interrupted");
    assert_eq!(interrupted["failure_reason"], "worker-result-lost");
    assert!(
        interrupted["resource_receipt"]["peak"]["disk"]
            .as_u64()
            .unwrap()
            >= 8192
    );
    assert!(!crash_target.exists());
    assert!(replacement.terminate().success());
}

#[test]
fn cgroup_fixture_refuses_impossible_and_ambiguous_resource_contracts_stably() {
    let temporary = TestDirectory::new("cgroup-refusal-codes");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let cases = vec![
        (
            "memory-order",
            json!({
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "soft": {"backend":"cgroup-v2", "kind":"memory-high", "mode":"required", "unit":"bytes"}
            }),
            vec![("ram", 4096), ("soft", 8192)],
            "memory-limit-impossible",
        ),
        (
            "io-unconfigured",
            json!({
                "bandwidth": {"backend":"cgroup-v2", "kind":"io-bandwidth", "mode":"required", "unit":"bytes-per-second"}
            }),
            vec![("bandwidth", 1_000_000)],
            "io-path-unconfigured",
        ),
        (
            "controller-ambiguous",
            json!({
                "ram_a": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "ram_b": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"}
            }),
            vec![("ram_a", 4096), ("ram_b", 4096)],
            "controller-ambiguous",
        ),
    ];
    for (name, bindings, requested, expected) in cases {
        let state = temporary.path().join(format!("state-{name}"));
        let root = temporary.path().join(format!("root-{name}"));
        let marker = temporary.path().join(format!("must-not-run-{name}"));
        fs::create_dir(&state).unwrap();
        fs::create_dir(&root).unwrap();
        fs::write(
            state.join("config.json"),
            serde_json::to_vec(&json!({"bindings": bindings, "cgroup_root": &root})).unwrap(),
        )
        .unwrap();
        let mut capacities = vec![("jobs", 1)];
        capacities.extend(requested.iter().copied());
        let mut broker = RunningBroker::start_with_options(
            &state,
            &capacities,
            &["--cgroup-fixture", root.to_str().unwrap()],
        );
        let submission = Submission {
            run_id: name,
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        };
        assert!(
            submit_with_resources(&state, &submission, &requested)
                .status
                .success()
        );
        let failed = wait_status(&state, name, "failed");
        assert_eq!(failed["failure_reason"], "resource-enforcement-failed");
        assert!(
            failed["resource_receipt"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["code"] == expected),
            "missing {expected} for {name}"
        );
        assert!(!marker.exists());
        assert!(
            !fs::read_dir(&root)
                .unwrap()
                .flatten()
                .any(|entry| entry.file_type().unwrap().is_dir())
        );
        assert!(broker.terminate().success());
    }
}

#[test]
fn cgroup_fixture_refuses_unreadable_initial_metrics_before_user_code() {
    let temporary = TestDirectory::new("cgroup-initial-metric-refusals");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();

    let cases = [
        (
            "cpu-stat",
            json!({
                "cpu": {"backend":"cgroup-v2", "kind":"cpu", "mode":"required", "unit":"logical-cpu"}
            }),
            vec![("cpu", 1)],
            None,
            json!({"cpu.stat": "broken\n"}),
            "cpu-stat-invalid",
        ),
        (
            "memory-pressure",
            json!({
                "ram-soft": {"backend":"cgroup-v2", "kind":"memory-high", "mode":"required", "unit":"bytes"}
            }),
            vec![("ram-soft", 64 * 1024 * 1024)],
            None,
            json!({"memory.pressure": "broken\n"}),
            "memory-pressure-invalid",
        ),
        (
            "io-stat",
            json!({
                "read-rate": {"backend":"cgroup-v2", "kind":"io-bandwidth", "mode":"required", "unit":"read-bytes-per-second"}
            }),
            vec![("read-rate", 1024 * 1024)],
            Some("scratch"),
            json!({"io.stat": "broken\n"}),
            "io-stat-invalid",
        ),
        (
            "missing-memory-current",
            json!({
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"}
            }),
            vec![("ram", 64 * 1024 * 1024)],
            None,
            json!({"memory.current": null}),
            "controller-file-missing",
        ),
    ];

    for (name, bindings, requested, io_directory, faults, code) in cases {
        let state = temporary.path().join(format!("state-{name}"));
        let root = temporary.path().join(format!("delegated-{name}"));
        let marker = temporary.path().join(format!("must-not-run-{name}"));
        fs::create_dir(&state).unwrap();
        fs::create_dir(&root).unwrap();
        let io_path = io_directory.map(|directory| {
            let path = temporary.path().join(format!("{directory}-{name}"));
            fs::create_dir(&path).unwrap();
            path
        });
        let mut configuration = json!({"bindings": bindings, "cgroup_root": root});
        if let Some(io_path) = &io_path {
            configuration["cgroup_io"] = json!({"paths": [io_path]});
        }
        fs::write(
            state.join("config.json"),
            serde_json::to_vec(&configuration).unwrap(),
        )
        .unwrap();
        fs::write(
            root.join(".agcoord-fixture-leaf-faults.json"),
            serde_json::to_vec(&faults).unwrap(),
        )
        .unwrap();
        let mut capacities = vec![("jobs", 1)];
        capacities.extend(requested.iter().copied());
        let mut broker = RunningBroker::start_with_options(
            &state,
            &capacities,
            &["--cgroup-fixture", root.to_str().unwrap()],
        );
        let submission = Submission {
            run_id: name,
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        };
        assert!(
            submit_with_resources(&state, &submission, &requested)
                .status
                .success()
        );
        let failed = wait_status(&state, submission.run_id, "failed");
        assert_eq!(failed["exit_status"], 125);
        assert_eq!(failed["failure_reason"], "resource-enforcement-failed");
        assert!(
            failed["resource_receipt"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["stage"] == "prepare"
                    && event["status"] == "failed"
                    && event["code"] == code),
            "{name}: {failed}"
        );
        assert!(!marker.exists());
        assert!(
            !fs::read_dir(&root)
                .unwrap()
                .any(|entry| entry.unwrap().path().is_dir())
        );
        assert!(broker.terminate().success());
    }
}

#[test]
fn typed_cgroup_fixture_applies_controls_before_release_and_cleans_owned_leaf() {
    let temporary = TestDirectory::new("typed-cgroup-fixture");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cpu": {
                    "backend": "cgroup-v2",
                    "kind": "cpu",
                    "mode": "required",
                    "unit": "logical-cpu"
                },
                "pids": {
                    "backend": "cgroup-v2",
                    "kind": "processes",
                    "mode": "required",
                    "unit": "processes"
                }
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let root_argument = root.to_str().unwrap();
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cpu", 2), ("pids", 8)],
        &["--cgroup-fixture", root_argument],
    );
    let machine = snapshot(&state).unwrap();
    assert_eq!(
        machine["resource_capabilities"]["cgroup-v2"]["available"],
        true
    );

    let submission = Submission {
        run_id: "typed-cgroup-fixture",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    let submitted = submit_with_resources(&state, &submission, &[("cpu", 2), ("pids", 8)]);
    assert!(submitted.status.success());
    wait_for(|| entered.exists());
    let running = status(&state, submission.run_id);
    assert_eq!(
        running["resource_receipt"]["applied"],
        json!({"cpu": 2, "pids": 8})
    );
    let worker_pid = running["worker_pid"].as_u64().unwrap();
    let owner = fs::read_dir(&root)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("agcoord-u")
        })
        .unwrap();
    let leaf = fs::read_dir(&owner)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("run-")
        })
        .unwrap();
    assert_eq!(
        fs::read_to_string(leaf.join("cpu.max")).unwrap(),
        "200000 100000\n"
    );
    assert_eq!(fs::read_to_string(leaf.join("pids.max")).unwrap(), "8\n");
    assert!(
        fs::read_to_string(leaf.join("cgroup.procs"))
            .unwrap()
            .lines()
            .any(|line| line == worker_pid.to_string())
    );

    fs::write(&release, "release").unwrap();
    let passed = wait_status(&state, submission.run_id, "passed");
    let codes: BTreeSet<_> = passed["resource_receipt"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["code"].as_str())
        .collect();
    assert!(
        ["prepared", "applied", "cleaned"]
            .into_iter()
            .all(|code| codes.contains(code))
    );
    assert!(fs::read_dir(&root).unwrap().next().is_none());
    assert!(broker.terminate().success());
}

#[test]
fn cgroup_fixture_cancellation_kills_descendants_and_cleans_the_exact_leaf() {
    let temporary = TestDirectory::new("cgroup-tree-cancel");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let child_pid = temporary.path().join("child.pid");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cgroup_slot": {"backend":"cgroup-v2", "kind":"generic", "mode":"required", "unit":"admission-unit"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let script = with_test_alive(
        r#"
import os
from pathlib import Path
import sys
import time

first = os.fork()
if first == 0:
    os.setsid()
    detached = os.fork()
    if detached == 0:
        target = Path(sys.argv[1])
        pending = target.with_name(target.name + '.pending')
        pending.write_text(str(os.getpid()), encoding='ascii')
        pending.replace(target)
        while PYTHON_TEST_ALIVE:
            time.sleep(1)
        os._exit(0)
    time.sleep(0.5)
    os._exit(0)
while PYTHON_TEST_ALIVE:
    time.sleep(1)
"#,
    );
    let submission = Submission {
        run_id: "cgroup-tree-cancel",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            script.to_owned(),
            child_pid.to_string_lossy().into_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    wait_for(|| child_pid.exists());
    let descendant: u32 = fs::read_to_string(&child_pid)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let mut guard = ProcessGuard::new(descendant);
    assert!(
        run(&[
            "cancel",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            submission.run_id,
        ])
        .status
        .success()
    );
    let cancelled = wait_status(&state, submission.run_id, "cancelled");
    wait_for(|| process_state(u64::from(descendant)).is_none_or(|status| status == "Z"));
    guard.disarm();
    let codes: BTreeSet<_> = cancelled["resource_receipt"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["code"].as_str())
        .collect();
    assert!(
        ["cancelled", "cleaned"]
            .into_iter()
            .all(|code| codes.contains(code))
    );
    assert!(fs::read_dir(&root).unwrap().next().is_none());
    assert!(broker.terminate().success());
}

/// Makes a directory the fixture reads as a cgroup a job created beneath its leaf: the membership
/// and event files every cgroup has, with no process in it.
fn fixture_child_cgroup(path: &Path) {
    fs::create_dir(path).unwrap();
    fs::write(path.join(".agcoord-members.json"), "{}").unwrap();
    fs::write(path.join("cgroup.procs"), "").unwrap();
    fs::write(path.join("cgroup.events"), "populated 0\n").unwrap();
}

/// Starts a fixture broker with one cpu-bound leaf per run. A test that needs retries sets a
/// short wait for the first one, so it never waits for the production schedule.
fn start_fixture_cleanup_broker(
    state: &Path,
    root: &Path,
    retry_base: Option<&str>,
) -> RunningBroker {
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cpu": {"backend": "cgroup-v2", "kind": "cpu", "mode": "required", "unit": "logical-cpu"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let root_argument = root.to_str().unwrap();
    let mut options = vec!["--cgroup-fixture", root_argument];
    if let Some(base) = retry_base {
        options.extend(["--cgroup-cleanup-retry-base", base]);
    }
    RunningBroker::start_with_options(state, &[("jobs", 1), ("cpu", 2)], &options)
}

/// Whether the broker still keeps a run manifest in its state directory.
fn cgroup_manifest_exists(state: &Path) -> bool {
    fs::read_dir(state.join("cgroup-v2")).is_ok_and(|entries| {
        entries
            .flatten()
            .any(|entry| entry.file_name().to_string_lossy().starts_with("run-"))
    })
}

/// The status and code of each cleanup event in a run's resource receipt.
fn cleanup_events(status: &Value) -> Vec<(String, String)> {
    status["resource_receipt"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|event| event["stage"] == "cleanup")
        .map(|event| {
            (
                event["status"].as_str().unwrap().to_owned(),
                event["code"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// Appends what the broker has written to its stderr so far, without waiting for more.
fn drain_stderr(child: &mut Child, into: &mut String) {
    let Some(pipe) = child.stderr.as_mut() else {
        return;
    };
    // SAFETY: fcntl receives the live descriptor of the pipe that `child` owns; the flags it
    // reads are restored before returning, so the pipe blocks again for a later read.
    let flags = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_GETFL) };
    unsafe {
        libc::fcntl(pipe.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK);
    }
    let mut buffer = [0; 8192];
    while let Ok(count @ 1..) = pipe.read(&mut buffer) {
        into.push_str(&String::from_utf8_lossy(&buffer[..count]));
    }
    unsafe {
        libc::fcntl(pipe.as_raw_fd(), libc::F_SETFL, flags);
    }
}

#[test]
fn cgroup_fixture_cleanup_removes_a_child_cgroup_the_job_created() {
    let temporary = TestDirectory::new("cgroup-child-cleanup");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    let mut broker = start_fixture_cleanup_broker(&state, &root, None);
    let submission = Submission {
        run_id: "cgroup-child-cleanup",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cpu", 2)])
            .status
            .success()
    );
    wait_for(|| entered.exists());
    // The job creates a cgroup beneath its leaf, then exits.
    fixture_child_cgroup(&only_cgroup_leaf(&root).join("job-child"));
    fs::write(&release, "release").unwrap();
    let passed = wait_status(&state, submission.run_id, "passed");
    assert_eq!(
        cleanup_events(&passed),
        [("recorded".to_owned(), "cleaned".to_owned())]
    );
    assert!(fs::read_dir(&root).unwrap().next().is_none());
    assert!(!cgroup_manifest_exists(&state));
    assert!(!state.join("cgroup-v2").join("owner.json").exists());
    assert!(broker.terminate().success());
}

#[test]
fn cgroup_fixture_cleanup_retries_a_populated_descendant_until_it_empties() {
    let temporary = TestDirectory::new("cgroup-cleanup-retry");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    let mut broker = start_fixture_cleanup_broker(&state, &root, Some("0.2"));
    let submission = Submission {
        run_id: "cgroup-cleanup-retry",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cpu", 2)])
            .status
            .success()
    );
    wait_for(|| entered.exists());
    let leaf = only_cgroup_leaf(&root);
    // A populated child cgroup, which the broker must neither remove nor signal, while held.
    let held = leaf.join("job-child");
    fixture_child_cgroup(&held);
    fs::write(held.join(FIXTURE_HELD), "").unwrap();
    fs::write(&release, "release").unwrap();
    let passed = wait_status(&state, submission.run_id, "passed");
    assert_eq!(
        cleanup_events(&passed),
        [("failed".to_owned(), "leaf-populated".to_owned())]
    );
    assert!(leaf.is_dir());
    assert!(cgroup_manifest_exists(&state));
    // Once the child empties, a retry removes it, the leaf, and the manifest, which releases
    // the owner record.
    fs::remove_file(held.join(FIXTURE_HELD)).unwrap();
    wait_for(|| fs::read_dir(&root).unwrap().next().is_none());
    assert!(!cgroup_manifest_exists(&state));
    assert!(!state.join("cgroup-v2").join("owner.json").exists());
    let (status, stderr) = broker.terminate_with_stderr();
    assert!(status.success());
    assert!(
        stderr.contains("AGCoord: cgroup cleanup of run cgroup-cleanup-retry succeeded"),
        "{stderr}"
    );
    assert!(!stderr.contains("AGCoord: incident"), "{stderr}");
}

#[test]
fn cgroup_fixture_cleanup_reports_one_incident_and_a_restart_retries_it() {
    let temporary = TestDirectory::new("cgroup-cleanup-incident");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    let mut broker = start_fixture_cleanup_broker(&state, &root, Some("0.05"));
    let submission = Submission {
        run_id: "cgroup-cleanup-incident",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cpu", 2)])
            .status
            .success()
    );
    wait_for(|| entered.exists());
    let leaf = only_cgroup_leaf(&root);
    let held = leaf.join("job-child");
    fixture_child_cgroup(&held);
    fs::write(held.join(FIXTURE_HELD), "").unwrap();
    fs::write(&release, "release").unwrap();
    let passed = wait_status(&state, submission.run_id, "passed");
    assert_eq!(
        cleanup_events(&passed),
        [("failed".to_owned(), "leaf-populated".to_owned())]
    );
    // The retries run on the broker's tick until the sixth failed attempt: one incident.
    let mut stderr = String::new();
    wait_for(|| {
        drain_stderr(broker.child.as_mut().unwrap(), &mut stderr);
        stderr.contains("AGCoord: incident: cgroup cleanup of run cgroup-cleanup-incident")
    });
    // The broker has stopped retrying, so freeing the child does not let it remove the leaf.
    fs::remove_file(held.join(FIXTURE_HELD)).unwrap();
    thread::sleep(Duration::from_millis(500));
    assert!(leaf.is_dir());
    assert!(cgroup_manifest_exists(&state));
    let (status, rest) = broker.terminate_with_stderr();
    stderr.push_str(&rest);
    assert!(status.success());
    assert_eq!(
        stderr
            .matches("AGCoord: incident: cgroup cleanup of run cgroup-cleanup-incident")
            .count(),
        1,
        "{stderr}"
    );
    assert!(stderr.contains(leaf.to_str().unwrap()), "{stderr}");
    // A restart begins a new bounded series, and its first attempt removes the leftovers.
    let mut broker = start_fixture_cleanup_broker(&state, &root, Some("0.05"));
    wait_for(|| fs::read_dir(&root).unwrap().next().is_none());
    assert!(!cgroup_manifest_exists(&state));
    assert!(broker.terminate().success());
}

#[test]
fn cgroup_fixture_leftover_manifest_refuses_startup_without_a_backend_until_restored() {
    let temporary = TestDirectory::new("cgroup-cleanup-no-backend");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    let mut broker = start_fixture_cleanup_broker(&state, &root, None);
    let submission = Submission {
        run_id: "cgroup-cleanup-no-backend",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cpu", 2)])
            .status
            .success()
    );
    wait_for(|| entered.exists());
    let held = only_cgroup_leaf(&root).join("job-child");
    fixture_child_cgroup(&held);
    fs::write(held.join(FIXTURE_HELD), "").unwrap();
    fs::write(&release, "release").unwrap();
    wait_status(&state, submission.run_id, "passed");
    // The broker stops with the cleanup still failed, so the manifest is the only record of the leaf.
    assert!(broker.terminate().success());
    assert!(cgroup_manifest_exists(&state));

    // Without a cgroup-v2 binding no broker can retry that cleanup, so startup refuses.
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({"bindings": {}})).unwrap(),
    )
    .unwrap();
    let refused = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
        "--idle-timeout",
        "0.05",
    ]);
    assert!(!refused.status.success());
    let refusal: Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(refusal["code"], "broker-row-invalid");
    assert!(
        refusal["message"]
            .as_str()
            .unwrap()
            .contains("stored cgroup cleanup state has no configured native backend")
    );
    assert!(cgroup_manifest_exists(&state));
    assert!(held.is_dir());

    // Restoring the binding and freeing the child lets the startup retry remove the leftovers.
    fs::remove_file(held.join(FIXTURE_HELD)).unwrap();
    let mut broker = start_fixture_cleanup_broker(&state, &root, None);
    wait_for(|| fs::read_dir(&root).unwrap().next().is_none());
    assert!(!cgroup_manifest_exists(&state));
    assert!(broker.terminate().success());
}

#[test]
fn replacement_recovers_a_live_cgroup_worker_and_cleans_its_durable_leaf() {
    let temporary = TestDirectory::new("cgroup-crash-recovery");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cgroup_slot": {"backend":"cgroup-v2", "kind":"generic", "mode":"required", "unit":"admission-unit"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let root_argument = root.to_str().unwrap();
    let mut crashing = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &[
            "--cgroup-fixture",
            root_argument,
            "--crash-after",
            "worker-release",
        ],
    );
    let submission = Submission {
        run_id: "cgroup-crash-recovery",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    assert_eq!(crashing.wait().code(), Some(86));
    wait_for(|| entered.exists());
    let original_pid = status(&state, submission.run_id)["worker_pid"].clone();
    let mut replacement = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &["--cgroup-fixture", root_argument],
    );
    assert_eq!(
        status(&state, submission.run_id)["worker_pid"],
        original_pid
    );
    fs::write(&release, "release").unwrap();
    let interrupted = wait_status(&state, submission.run_id, "interrupted");
    assert_eq!(interrupted["failure_reason"], "worker-result-lost");
    let codes: BTreeSet<_> = interrupted["resource_receipt"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["code"].as_str())
        .collect();
    assert!(
        ["finished", "cleaned"]
            .into_iter()
            .all(|code| codes.contains(code))
    );
    assert!(fs::read_dir(&root).unwrap().next().is_none());
    assert!(replacement.terminate().success());
}

#[test]
fn replacement_recovers_a_dead_worker_after_the_cgroup_root_is_recreated() {
    let temporary = TestDirectory::new("cgroup-recreated-root-recovery");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let old_root = temporary.path().join("old-delegated");
    let checkout = temporary.path().join("checkout");
    let stale_marker = temporary.path().join("stale-must-not-run");
    let fresh_marker = temporary.path().join("fresh-ran");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cgroup_slot": {"backend":"cgroup-v2", "kind":"generic", "mode":"required", "unit":"admission-unit"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let root_argument = root.to_str().unwrap();
    let mut crashing = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &[
            "--cgroup-fixture",
            root_argument,
            "--crash-after",
            "worker-identity-commit",
        ],
    );
    let stale = Submission {
        run_id: "cgroup-recreated-root-stale",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: touch_command(&stale_marker),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &stale, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    assert_eq!(crashing.wait().code(), Some(86));
    let stale_pid = status(&state, stale.run_id)["worker_pid"].as_u64().unwrap();
    wait_for(|| process_state(stale_pid).is_none());
    assert!(!stale_marker.exists());

    fs::rename(&root, &old_root).unwrap();
    fs::create_dir(&root).unwrap();

    let mut replacement = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &["--cgroup-fixture", root_argument],
    );
    let recovered = wait_status(&state, stale.run_id, "interrupted");
    assert_eq!(recovered["failure_reason"], "worker-result-lost");
    assert!(!stale_marker.exists());

    let fresh = Submission {
        run_id: "cgroup-recreated-root-fresh",
        kind: "check",
        repository: "repo-b",
        checkout: &checkout,
        command: touch_command(&fresh_marker),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &fresh, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    wait_status(&state, fresh.run_id, "passed");
    assert!(fresh_marker.exists());
    assert!(replacement.terminate().success());
}

#[test]
fn restart_abandons_the_owner_record_of_a_recreated_cgroup_root_with_no_recorded_worker() {
    let temporary = TestDirectory::new("cgroup-clean-recreated-root");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let old_root = temporary.path().join("old-delegated");
    let checkout = temporary.path().join("checkout");
    let first_marker = temporary.path().join("first-ran");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let _release = ReleaseFiles(vec![release.clone()]);
    let fresh_marker = temporary.path().join("fresh-ran");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cgroup_slot": {"backend":"cgroup-v2", "kind":"generic", "mode":"required", "unit":"admission-unit"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let root_argument = root.to_str().unwrap();
    let mut first_broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &["--cgroup-fixture", root_argument],
    );
    let first = Submission {
        run_id: "cgroup-clean-recreated-first",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, Some(&first_marker)),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &first, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    wait_for(|| entered.exists());
    let owner_record = state.join("cgroup-v2").join("owner.json");
    let stale_record = fs::read(&owner_record).unwrap();
    fs::write(&release, "release").unwrap();
    wait_status(&state, first.run_id, "passed");
    assert!(first_broker.terminate().success());

    // A stop that leaves its owner record behind has no running row, and systemd
    // recreates the root on start.
    fs::write(&owner_record, stale_record).unwrap();
    fs::rename(&root, &old_root).unwrap();
    fs::create_dir(&root).unwrap();

    let mut replacement = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &["--cgroup-fixture", root_argument],
    );
    let fresh = Submission {
        run_id: "cgroup-clean-recreated-fresh",
        kind: "check",
        repository: "repo-b",
        checkout: &checkout,
        command: touch_command(&fresh_marker),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &fresh, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    wait_status(&state, fresh.run_id, "passed");
    assert!(fresh_marker.exists());
    assert!(replacement.terminate().success());
}

#[test]
fn replacement_refuses_a_recreated_cgroup_root_while_its_worker_is_live() {
    let temporary = TestDirectory::new("cgroup-live-recreated-root");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let old_root = temporary.path().join("old-delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let _release = ReleaseFiles(vec![release.clone()]);
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cgroup_slot": {"backend":"cgroup-v2", "kind":"generic", "mode":"required", "unit":"admission-unit"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let root_argument = root.to_str().unwrap();
    let mut crashing = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &[
            "--cgroup-fixture",
            root_argument,
            "--crash-after",
            "worker-release",
        ],
    );
    let submission = Submission {
        run_id: "cgroup-live-recreated-root",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    assert_eq!(crashing.wait().code(), Some(86));
    wait_for(|| entered.exists());
    let worker_pid = status(&state, submission.run_id)["worker_pid"]
        .as_u64()
        .unwrap();

    fs::rename(&root, &old_root).unwrap();
    fs::create_dir(&root).unwrap();
    let refused = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
        "--capacity",
        "cgroup_slot=1",
        "--cgroup-fixture",
        root_argument,
        "--idle-timeout",
        "0.05",
    ]);
    assert!(!refused.status.success());
    let refusal: Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(refusal["code"], "broker-row-invalid");
    assert!(refusal["message"].as_str().unwrap().contains("root-reused"));
    assert!(process_state(worker_pid).is_some_and(|state| state != "Z"));

    fs::write(&release, "release").unwrap();
    wait_for(|| process_state(worker_pid).is_none());
}

#[test]
fn replacement_refuses_a_cgroup_handle_that_no_longer_matches_its_manifest() {
    let temporary = TestDirectory::new("cgroup-corrupt-recovery-handle");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let marker = temporary.path().join("must-not-run");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cgroup_slot": {"backend":"cgroup-v2", "kind":"generic", "mode":"required", "unit":"admission-unit"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let root_argument = root.to_str().unwrap();
    let mut crashing = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &[
            "--cgroup-fixture",
            root_argument,
            "--crash-after",
            "worker-identity-commit",
        ],
    );
    let submission = Submission {
        run_id: "cgroup-corrupt-recovery-handle",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: touch_command(&marker),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    assert_eq!(crashing.wait().code(), Some(86));
    let database = state.join("queue.sqlite3");
    let db = Connection::open(&database).unwrap();
    let original: String = db
        .query_row(
            "SELECT resource_state_json FROM runs WHERE run_id = 'cgroup-corrupt-recovery-handle'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut corrupted: Value = serde_json::from_str(&original).unwrap();
    corrupted["cgroup-v2"]["handle"]["token"] = "00000000000000000000000000000000".into();
    let corrupted = serde_json::to_string(&corrupted).unwrap();
    db.execute(
        "UPDATE runs SET resource_state_json = ?1 WHERE run_id = 'cgroup-corrupt-recovery-handle'",
        params![corrupted],
    )
    .unwrap();
    drop(db);

    let refused = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
        "--capacity",
        "cgroup_slot=1",
        "--cgroup-fixture",
        root_argument,
        "--idle-timeout",
        "0.05",
    ]);
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-row-invalid"
    );
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT resource_state_json FROM runs WHERE run_id = 'cgroup-corrupt-recovery-handle'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        corrupted
    );
    let mut non_ascii_leaf: Value = serde_json::from_str(&original).unwrap();
    non_ascii_leaf["cgroup-v2"]["handle"]["leaf"] = "run-aaaaaaaaaaaaaaaéaaaaaaaaaaaa".into();
    let non_ascii_leaf = serde_json::to_string(&non_ascii_leaf).unwrap();
    db.execute(
        "UPDATE runs SET resource_state_json = ?1 WHERE run_id = 'cgroup-corrupt-recovery-handle'",
        params![non_ascii_leaf],
    )
    .unwrap();
    drop(db);

    let refused = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
        "--capacity",
        "cgroup_slot=1",
        "--cgroup-fixture",
        root_argument,
        "--idle-timeout",
        "0.05",
    ]);
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-row-invalid"
    );
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT resource_state_json FROM runs WHERE run_id = 'cgroup-corrupt-recovery-handle'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        non_ascii_leaf
    );
    db.execute(
        "UPDATE runs SET resource_state_json = ?1 WHERE run_id = 'cgroup-corrupt-recovery-handle'",
        params![original],
    )
    .unwrap();
    drop(db);

    let mut replacement = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &["--cgroup-fixture", root_argument],
    );
    wait_status(&state, submission.run_id, "interrupted");
    assert!(!marker.exists());
    assert!(fs::read_dir(&root).unwrap().next().is_none());
    assert!(replacement.terminate().success());
}

#[test]
fn real_cgroup_cleanup_removes_a_child_cgroup_the_job_created() {
    let Some(root) = real_cgroup_root() else {
        return;
    };
    let temporary = TestDirectory::new("real-cgroup-child-cleanup");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cgroup_slot": {"backend":"cgroup-v2", "kind":"generic", "mode":"required", "unit":"admission-unit"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1), ("cgroup_slot", 1)]);
    assert_eq!(
        snapshot(&state).unwrap()["resource_capabilities"]["cgroup-v2"]["available"],
        true
    );
    // The job creates a cgroup beneath its own leaf, then exits.
    let script = r#"
import os
from pathlib import Path

for line in Path('/proc/self/mountinfo').read_text(encoding='ascii').splitlines():
    left, separator, right = line.partition(' - ')
    if separator and right.split()[0] == 'cgroup2':
        os.mkdir(Path(left.split()[4]) / 'job-child')
        break
else:
    raise AssertionError('isolated worker has no cgroup2 mount')
"#;
    let submission = Submission {
        run_id: "real-cgroup-child-cleanup",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            script.to_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    let passed = wait_status(&state, submission.run_id, "passed");
    assert_eq!(
        cleanup_events(&passed),
        [("recorded".to_owned(), "cleaned".to_owned())]
    );
    assert_no_cgroup_owner(&root);
    assert!(!cgroup_manifest_exists(&state));
    assert!(broker.terminate().success());
}

#[test]
fn real_cgroup_delegation_hides_parent_controls_from_the_worker() {
    let Some(root) = real_cgroup_root() else {
        return;
    };
    let temporary = TestDirectory::new("real-cgroup-namespace");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let report = temporary.path().join("namespace.json");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cgroup_slot": {"backend":"cgroup-v2", "kind":"generic", "mode":"required", "unit":"admission-unit"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1), ("cgroup_slot", 1)]);
    assert_eq!(
        snapshot(&state).unwrap()["resource_capabilities"]["cgroup-v2"]["available"],
        true
    );
    let script = r#"
import errno
import json
import os
from pathlib import Path
import sys

mounts = []
for line in Path('/proc/self/mountinfo').read_text(encoding='ascii').splitlines():
    left, separator, right = line.partition(' - ')
    if separator and right.split()[0] == 'cgroup2':
        mounts.append(Path(left.split()[4]))
if not mounts:
    raise AssertionError('isolated worker has no cgroup2 mount')
protected = []
visible_parents = []
for mount in mounts:
    visible_parents.extend(path.name for path in mount.iterdir() if path.name.startswith('agcoord-u'))
    try:
        descriptor = os.open(mount / 'cgroup.kill', os.O_WRONLY | os.O_CLOEXEC)
        try:
            os.write(descriptor, b'1\n')
        finally:
            os.close(descriptor)
    except OSError as exc:
        if exc.errno not in {errno.EACCES, errno.EPERM, errno.EROFS}:
            raise
        protected.append(str(mount))
    else:
        raise AssertionError('worker could rewrite its cgroup namespace root')
Path(sys.argv[1]).write_text(json.dumps({
    'cgroup': Path('/proc/self/cgroup').read_text(encoding='ascii'),
    'mounts': [str(path) for path in mounts],
    'protected': protected,
    'visible_parents': visible_parents,
}), encoding='ascii')
"#;
    let submission = Submission {
        run_id: "real-cgroup-namespace",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            script.to_owned(),
            report.to_string_lossy().into_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    let passed = wait_status(&state, submission.run_id, "passed");
    assert_eq!(
        passed["resource_receipt"]["applied"],
        json!({"cgroup_slot": 1})
    );
    let observed: Value = serde_json::from_slice(&fs::read(&report).unwrap()).unwrap();
    assert_eq!(observed["cgroup"], "0::/\n");
    assert_eq!(observed["visible_parents"], json!([]));
    assert_eq!(
        observed["protected"].as_array().unwrap().len(),
        observed["mounts"].as_array().unwrap().len()
    );
    assert_no_cgroup_owner(&root);
    assert!(broker.terminate().success());
}

#[test]
fn real_cgroup_cpu_and_pid_limits_cover_the_complete_process_tree() {
    let Some(root) = real_cgroup_root() else {
        return;
    };
    let temporary = TestDirectory::new("real-cgroup-compute");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let report = temporary.path().join("compute.json");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cpu": {"backend":"cgroup-v2", "kind":"cpu", "mode":"required", "unit":"logical-cpu"},
                "pids": {"backend":"cgroup-v2", "kind":"processes", "mode":"required", "unit":"processes"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1), ("cpu", 1), ("pids", 8)]);
    let script = r#"
import errno
import json
import os
from pathlib import Path
import subprocess
import sys
import time

busy = '''
import time
end = time.monotonic() + 1.0
value = 1
while time.monotonic() < end:
    value = (value * 48271) % 2147483647
'''
before = os.times()
started = time.monotonic()
workers = [subprocess.Popen([sys.executable, '-c', busy]) for _ in range(4)]
for worker in workers:
    worker.wait()
wall = time.monotonic() - started
after = os.times()
child_cpu = after.children_user + after.children_system - before.children_user - before.children_system
sleepers = []
exhausted = False
for _attempt in range(32):
    try:
        sleepers.append(subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)']))
    except OSError as exc:
        if exc.errno != errno.EAGAIN:
            raise
        exhausted = True
        break
try:
    Path(sys.argv[1]).write_text(json.dumps({
        'affinity': len(os.sched_getaffinity(0)),
        'child_cpu': child_cpu,
        'exhausted': exhausted,
        'sleepers': len(sleepers),
        'wall': wall,
    }), encoding='ascii')
finally:
    for sleeper in sleepers:
        sleeper.terminate()
    for sleeper in sleepers:
        sleeper.wait()
"#;
    let submission = Submission {
        run_id: "real-cgroup-compute",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            script.to_owned(),
            report.to_string_lossy().into_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cpu", 1), ("pids", 8)])
            .status
            .success()
    );
    let passed = wait_status(&state, submission.run_id, "passed");
    let observed: Value = serde_json::from_slice(&fs::read(&report).unwrap()).unwrap();
    assert!(
        observed["child_cpu"].as_f64().unwrap() <= observed["wall"].as_f64().unwrap() * 1.5 + 0.1
    );
    assert_eq!(observed["exhausted"], true);
    assert!(observed["sleepers"].as_u64().unwrap() <= 7);
    let codes: BTreeSet<_> = passed["resource_receipt"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["code"].as_str())
        .collect();
    assert!(codes.contains("pids-limit-hit"));
    if observed["affinity"].as_u64().unwrap() > 1 {
        assert!(codes.contains("cpu-throttled"));
    }
    assert!((1..=8).contains(&passed["resource_receipt"]["peak"]["pids"].as_u64().unwrap()));
    assert_no_cgroup_owner(&root);
    assert!(broker.terminate().success());
}

#[test]
fn real_cgroup_memory_pressure_oom_and_swap_contracts_are_local() {
    let Some(root) = real_cgroup_root() else {
        return;
    };
    const MIB: u64 = 1024 * 1024;
    let temporary = TestDirectory::new("real-cgroup-memory");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let swap_report = temporary.path().join("swap-limit");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "pressure": {"backend":"cgroup-v2", "kind":"memory-high", "mode":"required", "unit":"bytes"},
                "swap": {"backend":"cgroup-v2", "kind":"swap", "mode":"required", "unit":"bytes"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(
        &state,
        &[
            ("jobs", 1),
            ("ram", 128 * MIB),
            ("pressure", 32 * MIB),
            ("swap", 16 * MIB),
        ],
    );
    let oom = Submission {
        run_id: "real-cgroup-oom",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            "blocks = []\nwhile True:\n block = bytearray(4 * 1024 * 1024)\n for offset in range(0, len(block), 4096): block[offset] = 1\n blocks.append(block)".to_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &oom, &[("ram", 64 * MIB)])
            .status
            .success()
    );
    let failed = wait_status(&state, oom.run_id, "failed");
    assert_eq!(failed["failure_reason"], "memory-oom");
    assert!(
        failed["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["code"] == "memory-oom")
    );

    let pressure = Submission {
        run_id: "real-cgroup-pressure",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            "payload = bytearray(48 * 1024 * 1024)\nfor offset in range(0, len(payload), 4096): payload[offset] = 1".to_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &pressure,
            &[("pressure", 32 * MIB), ("ram", 128 * MIB)],
        )
        .status
        .success()
    );
    let pressured = wait_status(&state, pressure.run_id, "passed");
    let pressure_codes: BTreeSet<_> = pressured["resource_receipt"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["code"].as_str())
        .collect();
    assert!(
        ["memory-high-throttled", "memory-pressure"]
            .into_iter()
            .all(|code| pressure_codes.contains(code))
    );
    assert!(!pressure_codes.contains("memory-oom"));

    let swap = Submission {
        run_id: "real-cgroup-swap",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            "from pathlib import Path\nimport sys\nfor line in Path('/proc/self/mountinfo').read_text(encoding='ascii').splitlines():\n left, separator, right = line.partition(' - ')\n if separator and right.split()[0] == 'cgroup2':\n  Path(sys.argv[1]).write_text((Path(left.split()[4]) / 'memory.swap.max').read_text(encoding='ascii').strip(), encoding='ascii')\n  break\nelse:\n raise AssertionError('missing cgroup2 mount')".to_owned(),
            swap_report.to_string_lossy().into_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &swap, &[("swap", 16 * MIB)])
            .status
            .success()
    );
    let swap_total = fs::read_to_string("/proc/meminfo")
        .unwrap()
        .lines()
        .find(|line| line.starts_with("SwapTotal:"))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u64>()
        .unwrap();
    if swap_total == 0 {
        let refused = wait_status(&state, swap.run_id, "failed");
        assert_eq!(refused["failure_reason"], "resource-enforcement-failed");
        assert!(
            refused["resource_receipt"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["code"] == "swap-disabled")
        );
        assert!(!swap_report.exists());
    } else {
        let passed = wait_status(&state, swap.run_id, "passed");
        assert_eq!(passed["resource_receipt"]["applied"]["swap"], 16 * MIB);
        assert_eq!(
            fs::read_to_string(&swap_report).unwrap(),
            (16 * MIB).to_string()
        );
    }
    assert_no_cgroup_owner(&root);
    assert!(broker.terminate().success());
}

#[test]
fn cgroup_fixture_reports_conservative_compute_and_memory_peaks_and_events() {
    let temporary = TestDirectory::new("cgroup-compute-memory-receipt");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cpu": {"backend":"cgroup-v2", "kind":"cpu", "mode":"required", "unit":"logical-cpu"},
                "pids": {"backend":"cgroup-v2", "kind":"processes", "mode":"required", "unit":"processes"},
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "ram_soft": {"backend":"cgroup-v2", "kind":"memory-high", "mode":"required", "unit":"bytes"},
                "swap": {"backend":"cgroup-v2", "kind":"swap", "mode":"required", "unit":"bytes"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[
            ("jobs", 1),
            ("cpu", 2),
            ("pids", 8),
            ("ram", 4096),
            ("ram_soft", 2048),
            ("swap", 1024),
        ],
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let submission = Submission {
        run_id: "cgroup-compute-memory-receipt",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &submission,
            &[
                ("cpu", 2),
                ("pids", 8),
                ("ram", 4096),
                ("ram_soft", 2048),
                ("swap", 1024)
            ],
        )
        .status
        .success()
    );
    wait_for(|| entered.exists());
    let owner = fs::read_dir(&root)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    let leaf = fs::read_dir(&owner)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    fs::write(
        leaf.join("cpu.stat"),
        "usage_usec 100\nnr_throttled 1\nthrottled_usec 20\n",
    )
    .unwrap();
    fs::write(leaf.join("pids.current"), "3\n").unwrap();
    fs::write(leaf.join("pids.peak"), "5\n").unwrap();
    fs::write(leaf.join("pids.events"), "max 1\n").unwrap();
    fs::write(leaf.join("memory.current"), "100\n").unwrap();
    fs::write(leaf.join("memory.peak"), "200\n").unwrap();
    fs::write(
        leaf.join("memory.events"),
        "high 1\nmax 1\noom 1\noom_kill 1\noom_group_kill 0\n",
    )
    .unwrap();
    fs::write(
        leaf.join("memory.pressure"),
        "some avg10=0.01 avg60=0.00 avg300=0.00 total=5\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
    )
    .unwrap();
    fs::write(leaf.join("memory.swap.current"), "20\n").unwrap();
    fs::write(leaf.join("memory.swap.peak"), "30\n").unwrap();
    fs::write(leaf.join("memory.swap.events"), "high 0\nmax 0\nfail 1\n").unwrap();

    wait_for(|| {
        let row = status(&state, submission.run_id);
        row["resource_receipt"]["peak"]["pids"] == 5
            && row["resource_receipt"]["peak"]["ram"] == 200
            && row["resource_receipt"]["peak"]["swap"] == 30
    });
    let sampled = status(&state, submission.run_id);
    let events = sampled["resource_receipt"]["events"].as_array().unwrap();
    for code in [
        "cpu-throttled",
        "pids-limit-hit",
        "memory-max-hit",
        "memory-oom",
        "memory-high-throttled",
        "memory-pressure",
        "swap-limit-hit",
    ] {
        assert_eq!(
            events.iter().filter(|event| event["code"] == code).count(),
            1,
            "event {code} was missing or duplicated"
        );
    }

    fs::write(leaf.join("memory.current"), "300\n").unwrap();
    fs::write(leaf.join("memory.peak"), "400\n").unwrap();
    fs::write(&release, "release").unwrap();
    let passed = wait_status(&state, submission.run_id, "passed");
    assert_eq!(passed["resource_receipt"]["peak"]["ram"], 400);
    assert!(broker.terminate().success());
}

#[test]
fn cgroup_fixture_applies_and_measures_directional_io_controls() {
    let temporary = TestDirectory::new("cgroup-io-receipt");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let scratch = temporary.path().join("scratch");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    for path in [&state, &root, &scratch, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "read_bps": {"backend":"cgroup-v2", "kind":"io-bandwidth", "mode":"required", "unit":"read-bytes-per-second"},
                "write_bps": {"backend":"cgroup-v2", "kind":"io-bandwidth", "mode":"required", "unit":"write-bytes-per-second"},
                "read_iops": {"backend":"cgroup-v2", "kind":"io-operations", "mode":"required", "unit":"read-operations-per-second"},
                "write_iops": {"backend":"cgroup-v2", "kind":"io-operations", "mode":"required", "unit":"write-operations-per-second"},
                "weight": {"backend":"cgroup-v2", "kind":"io-weight", "mode":"required", "unit":"weight"}
            },
            "cgroup_root": root,
            "cgroup_io": {"paths": [scratch]},
        }))
        .unwrap(),
    )
    .unwrap();
    let requested = [
        ("read_bps", 8_000_000),
        ("write_bps", 6_000_000),
        ("read_iops", 80),
        ("write_iops", 60),
        ("weight", 250),
    ];
    let mut capacities = vec![("jobs", 1)];
    capacities.extend(requested);
    let mut broker = RunningBroker::start_with_options(
        &state,
        &capacities,
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let submission = Submission {
        run_id: "cgroup-io-receipt",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &requested)
            .status
            .success()
    );
    wait_for(|| entered.exists());
    let owner = fs::read_dir(&root)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    let leaf = fs::read_dir(&owner)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    let io_max = fs::read_to_string(leaf.join("io.max")).unwrap();
    for setting in ["rbps=8000000", "wbps=6000000", "riops=80", "wiops=60"] {
        assert!(io_max.contains(setting), "missing {setting} in {io_max:?}");
    }
    assert!(
        fs::read_to_string(leaf.join("io.weight"))
            .unwrap()
            .lines()
            .any(|line| line == "7:31 250")
    );
    fs::write(
        leaf.join("io.stat"),
        "7:31 rbytes=10000000 wbytes=8000000 rios=100 wios=80 dbytes=0 dios=0\n",
    )
    .unwrap();
    wait_for(|| {
        let receipt = status(&state, submission.run_id)["resource_receipt"].clone();
        ["read_bps", "write_bps", "read_iops", "write_iops"]
            .into_iter()
            .all(|name| {
                receipt["peak"][name]
                    .as_u64()
                    .is_some_and(|units| units > 0)
            })
    });
    let running = status(&state, submission.run_id);
    assert_eq!(
        running["resource_receipt"]["applied"],
        json!({
            "read_bps": 8_000_000,
            "write_bps": 6_000_000,
            "read_iops": 80,
            "write_iops": 60,
            "weight": 250,
        })
    );
    fs::write(&release, "release").unwrap();
    assert_eq!(
        wait_status(&state, submission.run_id, "passed")["status"],
        "passed"
    );
    assert!(broker.terminate().success());
}

#[test]
fn cgroup_fixture_applies_and_measures_bidirectional_io_units() {
    let temporary = TestDirectory::new("cgroup-io-combined");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let scratch = temporary.path().join("scratch");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    for path in [&state, &root, &scratch, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "bandwidth": {"backend":"cgroup-v2", "kind":"io-bandwidth", "mode":"required", "unit":"bytes-per-second"},
                "operations": {"backend":"cgroup-v2", "kind":"io-operations", "mode":"required", "unit":"operations-per-second"}
            },
            "cgroup_root": root,
            "cgroup_io": {"paths": [scratch]},
        }))
        .unwrap(),
    )
    .unwrap();
    let requested = [("bandwidth", 5_000_000), ("operations", 50)];
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), requested[0], requested[1]],
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let submission = Submission {
        run_id: "cgroup-io-combined",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &requested)
            .status
            .success()
    );
    wait_for(|| entered.exists());
    let owner = fs::read_dir(&root)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    let leaf = fs::read_dir(owner)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    let limits = fs::read_to_string(leaf.join("io.max")).unwrap();
    for expected in ["rbps=5000000", "wbps=5000000", "riops=50", "wiops=50"] {
        assert!(
            limits.contains(expected),
            "missing {expected} in {limits:?}"
        );
    }
    fs::write(
        leaf.join("io.stat"),
        "7:31 rbytes=9000000 wbytes=7000000 rios=90 wios=70 dbytes=0 dios=0\n",
    )
    .unwrap();
    wait_for(|| {
        let receipt = status(&state, submission.run_id)["resource_receipt"].clone();
        ["bandwidth", "operations"].into_iter().all(|name| {
            receipt["peak"][name]
                .as_u64()
                .is_some_and(|value| value > 0)
        })
    });
    fs::write(&release, "release").unwrap();
    let passed = wait_status(&state, submission.run_id, "passed");
    assert_eq!(
        passed["resource_receipt"]["applied"],
        json!({"bandwidth": 5_000_000, "operations": 50})
    );
    assert!(broker.terminate().success());
}

#[test]
fn invalid_cgroup_tmpfs_policy_refuses_at_submission() {
    let temporary = TestDirectory::new("cgroup-tmpfs-admission");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "scratch": {"backend":"cgroup-v2", "kind":"tmpfs", "mode":"required", "unit":"bytes"},
                "files": {"backend":"cgroup-v2", "kind":"inodes", "mode":"required", "unit":"inodes"},
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "optional_ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"best-effort", "unit":"bytes"}
            },
            "cgroup_root": root,
        })).unwrap(),
    ).unwrap();
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[
            ("jobs", 1),
            ("scratch", 1048577),
            ("files", 128),
            ("ram", 1048576),
            ("optional_ram", 1048576),
        ],
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let submission = Submission {
        run_id: "tmpfs-admission",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec!["true".to_owned()],
        gate_run_id: None,
    };
    for (claims, code) in [
        (vec![("scratch", 1048576)], "tmpfs-policy-incomplete"),
        (vec![("files", 128)], "tmpfs-policy-incomplete"),
        (
            vec![("scratch", 1048576), ("files", 128)],
            "tmpfs-memory-required",
        ),
        (
            vec![
                ("scratch", 1048576),
                ("files", 128),
                ("optional_ram", 1048576),
            ],
            "tmpfs-memory-required",
        ),
        (
            vec![("scratch", 1), ("files", 128), ("ram", 1048576)],
            "tmpfs-size-impossible",
        ),
        (
            vec![("scratch", 1048576), ("files", 128), ("ram", 524288)],
            "tmpfs-memory-impossible",
        ),
    ] {
        let result = submit_with_resources(&state, &submission, &claims);
        assert!(!result.status.success(), "broker queued {claims:?}");
        let error: Value = serde_json::from_slice(&result.stderr).unwrap();
        assert_eq!(error["code"], code);
        if code == "tmpfs-memory-impossible" {
            let message = error["message"].as_str().unwrap();
            assert!(
                message.contains("scratch=1048576") && message.contains("ram=524288"),
                "{message}"
            );
        }
        assert_eq!(snapshot(&state).unwrap()["recent"], json!([]));
    }

    // One extra byte rounds down to the hard limit. The refused ID is still available.
    let result = submit_with_resources(
        &state,
        &submission,
        &[("scratch", 1048577), ("files", 128), ("ram", 1048576)],
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    wait_status(&state, submission.run_id, "passed");
    assert!(broker.terminate().success());
}

#[test]
fn cgroup_fixture_provisions_private_tmpfs_and_retains_usage_receipt() {
    let temporary = TestDirectory::new("cgroup-tmpfs-setup");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let observed_target = temporary.path().join("observed-target");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "scratch": {"backend":"cgroup-v2", "kind":"tmpfs", "mode":"required", "unit":"bytes"},
                "scratch_inodes": {"backend":"cgroup-v2", "kind":"inodes", "mode":"required", "unit":"inodes"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let requested = [
        ("ram", 64 * 1024 * 1024),
        ("scratch", 16 * 1024 * 1024),
        ("scratch_inodes", 128),
    ];
    let mut capacities = vec![("jobs", 1)];
    capacities.extend(requested);
    let mut broker = RunningBroker::start_with_options(
        &state,
        &capacities,
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let submission = Submission {
        run_id: "cgroup-tmpfs-setup",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            "import os,pathlib,sys; assert os.environ['TMPDIR'] == os.environ['TMP'] == os.environ['TEMP']; target = pathlib.Path(os.environ['TMPDIR']); pathlib.Path(sys.argv[1]).write_text(str(target), encoding='ascii'); (target / 'payload').write_bytes(b'x' * 8192); (target / 'extra').touch()".to_owned(),
            observed_target.to_string_lossy().into_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &requested)
            .status
            .success()
    );
    let passed = wait_status(&state, submission.run_id, "passed");
    assert_eq!(
        passed["resource_receipt"]["applied"],
        json!({
            "ram": 64 * 1024 * 1024,
            "scratch": 16 * 1024 * 1024,
            "scratch_inodes": 128,
        })
    );
    assert!(
        passed["resource_receipt"]["peak"]["scratch"]
            .as_u64()
            .unwrap()
            >= 8192
    );
    assert!(
        passed["resource_receipt"]["peak"]["scratch_inodes"]
            .as_u64()
            .unwrap()
            >= 2
    );
    assert!(
        passed["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["code"] == "tmpfs-mounted")
    );
    let target = PathBuf::from(fs::read_to_string(&observed_target).unwrap());
    assert!(!target.exists());
    assert!(broker.terminate().success());
}

#[test]
fn cgroup_tmpfs_scratch_path_supports_unix_domain_sockets() {
    let temporary = TestDirectory::new("cgroup-tmpfs-socket");
    let state = temporary
        .path()
        .join("home/example-user/.local/state/agcoord");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let report = temporary.path().join("observed.json");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "scratch": {"backend":"cgroup-v2", "kind":"tmpfs", "mode":"required", "unit":"bytes"},
                "scratch_inodes": {"backend":"cgroup-v2", "kind":"inodes", "mode":"required", "unit":"inodes"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let capacities = [
        ("jobs", 1),
        ("ram", 256 * 1024 * 1024),
        ("scratch", 64 * 1024 * 1024),
        ("scratch_inodes", 256),
    ];
    let requested = [
        ("ram", 64 * 1024 * 1024),
        ("scratch", 16 * 1024 * 1024),
        ("scratch_inodes", 128),
    ];
    let mut broker = RunningBroker::start_with_options(
        &state,
        &capacities,
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let script = r#"
import json, os, pathlib, socket, sys
tmpdir = pathlib.Path(os.environ['TMPDIR'])
assert os.environ['TMPDIR'] == os.environ['TMP'] == os.environ['TEMP']
sock_path = tmpdir / 'plugin1234567890123456'
sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
try:
    sock.bind(str(sock_path))
finally:
    sock.close()
(tmpdir / 'payload').write_bytes(b'x' * 8192)
pathlib.Path(sys.argv[1]).write_text(json.dumps({
    'tmpdir': str(tmpdir),
    'resolved': str(tmpdir.resolve()),
    'socket': str(sock_path),
}), encoding='ascii')
"#;
    let submission = Submission {
        run_id: "cgroup-tmpfs-unix-socket",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            script.to_owned(),
            report.to_string_lossy().into_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &requested)
            .status
            .success()
    );
    let passed = wait_status(&state, submission.run_id, "passed");
    assert!(
        passed["resource_receipt"]["peak"]["scratch"]
            .as_u64()
            .unwrap()
            >= 8192
    );
    let observed: Value = serde_json::from_slice(&fs::read(&report).unwrap()).unwrap();
    let tmpdir = PathBuf::from(observed["tmpdir"].as_str().unwrap());
    let resolved = PathBuf::from(observed["resolved"].as_str().unwrap());
    assert!(fs::symlink_metadata(&tmpdir).is_err());
    assert!(!resolved.exists());
    assert!(broker.terminate().success());
}

#[test]
fn cgroup_tmpfs_mount_failure_obeys_required_or_no_scratch_mode() {
    let temporary = TestDirectory::new("cgroup-tmpfs-worker-failure");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();

    for (kind, mode, expected_status, expected_event_status, user_code_runs) in [
        ("check", "required", "failed", "failed", false),
        ("check", "best-effort", "passed", "unapplied", true),
        ("full", "required", "failed", "failed", false),
        ("full", "best-effort", "passed", "unapplied", true),
        // A declared land gate takes its scratch variables from its worker, which has
        // none when the scratch was not mounted.
        ("land", "best-effort", "passed", "unapplied", true),
    ] {
        let state = temporary.path().join(format!("state-{kind}-{mode}"));
        let root = temporary.path().join(format!("delegated-{kind}-{mode}"));
        let report = temporary
            .path()
            .join(format!("environment-{kind}-{mode}.json"));
        fs::create_dir(&state).unwrap();
        fs::create_dir(&root).unwrap();
        fs::write(
            state.join("config.json"),
            serde_json::to_vec(&json!({
                "bindings": {
                    "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                    "scratch": {"backend":"cgroup-v2", "kind":"tmpfs", "mode":mode, "unit":"bytes"},
                    "scratch_inodes": {"backend":"cgroup-v2", "kind":"inodes", "mode":mode, "unit":"inodes"}
                },
                "cgroup_root": root,
            }))
            .unwrap(),
        )
        .unwrap();
        let requested = [
            ("ram", 64 * 1024 * 1024),
            ("scratch", 16 * 1024 * 1024),
            ("scratch_inodes", 128),
        ];
        let mut capacities = vec![("jobs", 1)];
        capacities.extend(requested);
        let mut broker = RunningBroker::start_with_options(
            &state,
            &capacities,
            &[
                "--cgroup-fixture",
                root.to_str().unwrap(),
                "--worker-fault",
                "tmpfs-mount-unavailable",
            ],
        );
        let submission = Submission {
            run_id: mode,
            kind,
            repository: "repo-a",
            checkout: &checkout,
            command: vec![
                "/usr/bin/python3".to_owned(),
                "-c".to_owned(),
                "import json,os,pathlib,sys; gate = json.loads(os.environ.get('AGCOORD_LAND_GATE_ENVIRONMENT', '{}')); pathlib.Path(sys.argv[1]).write_text(json.dumps({**{name: os.environ.get(name) for name in ('TMPDIR','TMP','TEMP')}, 'checkout': os.getcwd(), 'gate': sorted(set(gate) - {'AGCOORD_RUN_ID', 'AGCOORD_RUN_KIND', 'AGCOORD_STATE_DIR'})}), encoding='ascii')".to_owned(),
                report.to_string_lossy().into_owned(),
            ],
            gate_run_id: None,
        };
        assert!(
            submit_with_resources_and_environment(
                &state,
                &submission,
                &requested,
                &[
                    ("TMPDIR", "/caller/tmp"),
                    ("TMP", "/caller/tmp"),
                    ("TEMP", "/caller/tmp"),
                    ("KEPT", "kept"),
                    if kind == "land" {
                        ("_AGCOORD_GATE_ENVIRONMENT", r#"["KEPT"]"#)
                    } else {
                        ("UNRELATED", "1")
                    },
                ],
            )
            .status
            .success()
        );
        let finished = wait_status(&state, submission.run_id, expected_status);
        assert_eq!(report.exists(), user_code_runs);
        if user_code_runs {
            // The stand-in land worker sees what a real one is handed for its gate.
            let gate = if kind == "land" {
                json!(["KEPT", "PATH"])
            } else {
                json!([])
            };
            assert_eq!(
                serde_json::from_str::<Value>(&fs::read_to_string(&report).unwrap()).unwrap(),
                json!({"TMPDIR": null, "TMP": null, "TEMP": null, "checkout": finished["checkout"], "gate": gate})
            );
        }
        if kind != "check" && user_code_runs {
            assert_ne!(finished["checkout"], checkout.to_string_lossy().as_ref());
        }
        assert_eq!(
            finished["failure_reason"],
            if mode == "required" {
                json!("resource-enforcement-failed")
            } else {
                Value::Null
            }
        );
        assert_eq!(
            finished["resource_receipt"]["applied"],
            json!({"ram": 64 * 1024 * 1024})
        );
        for name in ["scratch", "scratch_inodes"] {
            assert!(
                finished["resource_receipt"]["events"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|event| event["resource"] == name
                        && event["stage"] == "attach"
                        && event["status"] == expected_event_status
                        && event["code"] == "tmpfs-mount-unavailable")
            );
        }
        assert!(
            !fs::read_dir(&root)
                .unwrap()
                .any(|entry| entry.unwrap().path().is_dir())
        );
        assert!(broker.terminate().success());
    }
}

#[test]
fn cgroup_namespace_setup_failure_is_never_released_to_user_code() {
    let temporary = TestDirectory::new("cgroup-namespace-worker-failure");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let marker = temporary.path().join("must-not-run");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cgroup_slot": {"backend":"cgroup-v2", "kind":"generic", "mode":"best-effort", "unit":"admission-unit"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("cgroup_slot", 1)],
        &[
            "--cgroup-fixture",
            root.to_str().unwrap(),
            "--worker-fault",
            "namespace-isolation-unavailable",
        ],
    );
    let submission = Submission {
        run_id: "cgroup-namespace-worker-failure",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: touch_command(&marker),
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("cgroup_slot", 1)])
            .status
            .success()
    );
    let failed = wait_status(&state, submission.run_id, "failed");
    assert_eq!(failed["exit_status"], 125);
    assert_eq!(failed["failure_reason"], "resource-enforcement-failed");
    assert_eq!(failed["resource_receipt"]["applied"], json!({}));
    assert!(
        failed["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["resource"] == "cgroup_slot"
                && event["stage"] == "attach"
                && event["status"] == "unapplied"
                && event["code"] == "namespace-isolation-unavailable")
    );
    assert!(!marker.exists());
    assert!(
        !fs::read_dir(&root)
            .unwrap()
            .any(|entry| entry.unwrap().path().is_dir())
    );
    assert!(broker.terminate().success());
}

#[test]
fn real_cgroup_tmpfs_enforces_bytes_inodes_and_private_teardown() {
    let Some(root) = real_cgroup_root() else {
        return;
    };
    const MIB: u64 = 1024 * 1024;
    let temporary = TestDirectory::new("real-cgroup-tmpfs");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let report = temporary.path().join("limits.json");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "scratch": {"backend":"cgroup-v2", "kind":"tmpfs", "mode":"required", "unit":"bytes"},
                "scratch_inodes": {"backend":"cgroup-v2", "kind":"inodes", "mode":"required", "unit":"inodes"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(
        &state,
        &[
            ("jobs", 1),
            ("ram", 128 * MIB),
            ("scratch", 64 * MIB),
            ("scratch_inodes", 2048),
        ],
    );
    let script = r#"
import errno
import json
import os
from pathlib import Path
import sys
import time

target = Path(os.environ['TMPDIR']).resolve()
mount = None
for line in Path('/proc/self/mountinfo').read_text(encoding='ascii').splitlines():
    left, separator, right = line.partition(' - ')
    if separator and left.split()[4] == str(target):
        mount = {
            'filesystem': right.split()[0],
            'options': sorted(set(left.split()[5].split(',') + right.split()[2].split(','))),
        }
        break
if mount is None:
    raise AssertionError('TMPDIR is not a mount')
created = []
inode_exhausted = False
for index in range(256):
    try:
        path = target / f'inode-{index}'
        path.touch(exist_ok=False)
        created.append(path)
    except OSError as exc:
        if exc.errno != errno.ENOSPC:
            raise
        inode_exhausted = True
        break
time.sleep(0.2)
for path in created:
    path.unlink()
written = 0
byte_exhausted = False
descriptor = os.open(target / 'payload', os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
try:
    block = b'x' * (1024 * 1024)
    while True:
        try:
            written += os.write(descriptor, block)
        except OSError as exc:
            if exc.errno != errno.ENOSPC:
                raise
            byte_exhausted = True
            break
finally:
    os.close(descriptor)
time.sleep(0.2)
Path(sys.argv[1]).write_text(json.dumps({
    'byte_exhausted': byte_exhausted,
    'created': len(created),
    'inode_exhausted': inode_exhausted,
    'mount': mount,
    'target': str(target),
    'written': written,
}), encoding='ascii')
"#;
    let submission = Submission {
        run_id: "real-cgroup-tmpfs",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            script.to_owned(),
            report.to_string_lossy().into_owned(),
        ],
        gate_run_id: None,
    };
    let requested = [
        ("ram", 128 * MIB),
        ("scratch", 16 * MIB),
        ("scratch_inodes", 32),
    ];
    assert!(
        submit_with_resources(&state, &submission, &requested)
            .status
            .success()
    );
    let passed = wait_status(&state, submission.run_id, "passed");
    let observed: Value = serde_json::from_slice(&fs::read(&report).unwrap()).unwrap();
    assert_eq!(observed["byte_exhausted"], true);
    assert_eq!(observed["inode_exhausted"], true);
    assert!((1..32).contains(&observed["created"].as_u64().unwrap()));
    assert!((1..=16 * MIB).contains(&observed["written"].as_u64().unwrap()));
    assert_eq!(observed["mount"]["filesystem"], "tmpfs");
    for option in ["nodev", "noexec", "nosuid"] {
        assert!(
            observed["mount"]["options"]
                .as_array()
                .unwrap()
                .iter()
                .any(|value| value == option)
        );
    }
    assert!(!PathBuf::from(observed["target"].as_str().unwrap()).exists());
    let codes: BTreeSet<_> = passed["resource_receipt"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["code"].as_str())
        .collect();
    assert!(
        [
            "tmpfs-byte-limit-hit",
            "tmpfs-inode-limit-hit",
            "tmpfs-mounted"
        ]
        .into_iter()
        .all(|code| codes.contains(code))
    );
    assert!(
        passed["resource_receipt"]["peak"]["ram"].as_u64().unwrap()
            >= passed["resource_receipt"]["peak"]["scratch"]
                .as_u64()
                .unwrap()
    );
    assert_no_cgroup_owner(&root);
    assert!(broker.terminate().success());
}

#[test]
fn real_cgroup_io_covers_combined_directional_and_weight_units() {
    let Some(root) = real_cgroup_root() else {
        return;
    };
    if std::env::var("AGCOORD_TEST_CGROUP_IO").as_deref() != Ok("1") {
        return;
    }
    const MIB: u64 = 1024 * 1024;
    for command in ["dd", "mkfs.ext4", "mount", "umount"] {
        assert!(Command::new(command).arg("--help").output().is_ok());
    }

    let temporary = TestDirectory::new("real-cgroup-io");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let image = temporary.path().join("block-io.ext4");
    let mountpoint = temporary.path().join("mounted");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::create_dir(&mountpoint).unwrap();
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&image)
        .unwrap()
        .set_len(128 * MIB)
        .unwrap();
    assert!(
        Command::new("mkfs.ext4")
            .args(["-q", "-F"])
            .arg(&image)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new("mount")
            .args(["-o", "loop"])
            .arg(&image)
            .arg(&mountpoint)
            .status()
            .unwrap()
            .success()
    );
    let _mount = MountGuard(mountpoint.clone());
    fs::set_permissions(&mountpoint, fs::Permissions::from_mode(0o777)).unwrap();
    let input = mountpoint.join("input");
    fs::write(&input, vec![b'x'; 4 * MIB as usize]).unwrap();
    assert!(Command::new("sync").status().unwrap().success());

    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "bandwidth": {"backend":"cgroup-v2", "kind":"io-bandwidth", "mode":"required", "unit":"bytes-per-second"},
                "iops": {"backend":"cgroup-v2", "kind":"io-operations", "mode":"required", "unit":"operations-per-second"},
                "read_bps": {"backend":"cgroup-v2", "kind":"io-bandwidth", "mode":"required", "unit":"read-bytes-per-second"},
                "write_bps": {"backend":"cgroup-v2", "kind":"io-bandwidth", "mode":"required", "unit":"write-bytes-per-second"},
                "read_iops": {"backend":"cgroup-v2", "kind":"io-operations", "mode":"required", "unit":"read-operations-per-second"},
                "write_iops": {"backend":"cgroup-v2", "kind":"io-operations", "mode":"required", "unit":"write-operations-per-second"},
                "io_weight": {"backend":"cgroup-v2", "kind":"io-weight", "mode":"required", "unit":"weight"}
            },
            "cgroup_root": root,
            "cgroup_io": {"paths": [mountpoint]},
        }))
        .unwrap(),
    )
    .unwrap();
    let capacities = [
        ("jobs", 1),
        ("bandwidth", 8 * MIB),
        ("iops", 128),
        ("read_bps", 10 * MIB),
        ("write_bps", 8 * MIB),
        ("read_iops", 160),
        ("write_iops", 128),
        ("io_weight", 250),
    ];
    let mut broker = RunningBroker::start(&state, &capacities);
    assert_eq!(
        snapshot(&state).unwrap()["resource_capabilities"]["cgroup-v2"]["available"],
        true
    );

    let workload = with_test_alive(
        r#"
set -eu
touch "$1"
while [ ! -e "$2" ] && SHELL_TEST_ALIVE; do sleep 0.01; done
dd if="$IO_SCRATCH/input" of=/dev/null bs=65536 count=64 iflag=direct status=none
dd if=/dev/zero of="$IO_SCRATCH/$3" bs=65536 count=64 oflag=direct conv=fsync status=none
"#,
    );
    let find_leaf = || {
        let owners: Vec<_> = fs::read_dir(&root)
            .unwrap()
            .flatten()
            .filter(|entry| {
                entry.path().is_dir()
                    && entry.file_name().to_string_lossy().starts_with("agcoord-u")
            })
            .map(|entry| entry.path())
            .collect();
        assert_eq!(owners.len(), 1);
        let leaves: Vec<_> = fs::read_dir(&owners[0])
            .unwrap()
            .flatten()
            .filter(|entry| {
                entry.path().is_dir() && entry.file_name().to_string_lossy().starts_with("run-")
            })
            .map(|entry| entry.path())
            .collect();
        assert_eq!(leaves.len(), 1);
        leaves[0].clone()
    };

    let combined_entered = temporary.path().join("combined-entered");
    let combined_release = temporary.path().join("combined-release");
    let combined = Submission {
        run_id: "real-cgroup-io-combined",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            workload.to_owned(),
            "agcoord-io".to_owned(),
            combined_entered.to_string_lossy().into_owned(),
            combined_release.to_string_lossy().into_owned(),
            "combined-output".to_owned(),
        ],
        gate_run_id: None,
    };
    let combined_resources = [("bandwidth", 8 * MIB), ("iops", 128), ("io_weight", 250)];
    assert!(
        submit_with_resources_and_environment(
            &state,
            &combined,
            &combined_resources,
            &[("IO_SCRATCH", mountpoint.to_str().unwrap())],
        )
        .status
        .success()
    );
    wait_for(|| combined_entered.exists());
    let combined_leaf = find_leaf();
    let combined_limits = fs::read_to_string(combined_leaf.join("io.max")).unwrap();
    assert!(combined_limits.contains(&format!("rbps={} ", 8 * MIB)));
    assert!(combined_limits.contains(&format!("wbps={} ", 8 * MIB)));
    assert!(combined_limits.contains("riops=128"));
    assert!(combined_limits.contains("wiops=128"));
    assert!(
        fs::read_to_string(combined_leaf.join("io.weight"))
            .unwrap()
            .lines()
            .any(|line| line.ends_with(" 250"))
    );
    fs::write(&combined_release, "release").unwrap();
    let combined_finished = wait_status(&state, combined.run_id, "passed");
    assert_eq!(
        combined_finished["resource_receipt"]["applied"],
        json!({"bandwidth": 8 * MIB, "iops": 128, "io_weight": 250})
    );
    assert!(
        combined_finished["resource_receipt"]["peak"]["bandwidth"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(
        combined_finished["resource_receipt"]["peak"]["iops"]
            .as_u64()
            .unwrap()
            > 0
    );

    let directional_entered = temporary.path().join("directional-entered");
    let directional_release = temporary.path().join("directional-release");
    let directional = Submission {
        run_id: "real-cgroup-io-directional",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            workload.to_owned(),
            "agcoord-io".to_owned(),
            directional_entered.to_string_lossy().into_owned(),
            directional_release.to_string_lossy().into_owned(),
            "directional-output".to_owned(),
        ],
        gate_run_id: None,
    };
    let directional_resources = [
        ("read_bps", 10 * MIB),
        ("write_bps", 8 * MIB),
        ("read_iops", 160),
        ("write_iops", 128),
        ("io_weight", 250),
    ];
    assert!(
        submit_with_resources_and_environment(
            &state,
            &directional,
            &directional_resources,
            &[("IO_SCRATCH", mountpoint.to_str().unwrap())],
        )
        .status
        .success()
    );
    wait_for(|| directional_entered.exists());
    let directional_leaf = find_leaf();
    let directional_limits = fs::read_to_string(directional_leaf.join("io.max")).unwrap();
    assert!(directional_limits.contains(&format!("rbps={} ", 10 * MIB)));
    assert!(directional_limits.contains(&format!("wbps={} ", 8 * MIB)));
    assert!(directional_limits.contains("riops=160"));
    assert!(directional_limits.contains("wiops=128"));
    fs::write(&directional_release, "release").unwrap();
    let directional_finished = wait_status(&state, directional.run_id, "passed");
    assert_eq!(
        directional_finished["resource_receipt"]["applied"],
        json!({
            "read_bps": 10 * MIB,
            "write_bps": 8 * MIB,
            "read_iops": 160,
            "write_iops": 128,
            "io_weight": 250,
        })
    );
    for name in ["read_bps", "write_bps", "read_iops", "write_iops"] {
        assert!(
            directional_finished["resource_receipt"]["peak"][name]
                .as_u64()
                .unwrap()
                > 0
        );
    }
    assert_no_cgroup_owner(&root);
    assert!(broker.terminate().success());
}

#[test]
fn running_owner_retains_the_configuration_loaded_at_startup() {
    let temporary = TestDirectory::new("config-snapshot");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    // Any valid bound other than the default; a short one would make this test's own snapshot
    // polls during startup a real busy refusal on a loaded host.
    fs::write(state.join("config.json"), r#"{"database_timeout":30}"#).unwrap();
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "config-snapshot",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    fs::write(
        state.join("config.json"),
        r#"{"database_timeout":"broken"}"#,
    )
    .unwrap();
    fs::write(&release, "release").unwrap();
    let database = state.join("queue.sqlite3");
    wait_for(|| {
        assert!(broker.is_running(), "broker re-read changed configuration");
        Connection::open(&database)
            .unwrap()
            .query_row(
                "SELECT status FROM runs WHERE run_id = 'config-snapshot'",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
            == "passed"
    });
    assert!(broker.terminate().success());
}

#[test]
fn migration_refuses_live_and_preserves_terminal_project_quota_identity() {
    let temporary = TestDirectory::new("project-quota-migration");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut bootstrap = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "legacy-full",
            kind: "full",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/usr/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    wait_status(&state, "legacy-full", "passed");
    assert!(bootstrap.terminate().success());
    let resources = json!({"disk": 8 * MIB, "disk_inodes": 64, "jobs": 1});
    let contract = json!({
        "disk": {"backend":"project-quota", "kind":"storage", "mode":"required", "unit":"bytes"},
        "disk_inodes": {"backend":"project-quota", "kind":"inodes", "mode":"required", "unit":"inodes"},
        "jobs": {"backend":null, "kind":"generic", "mode":"admission-only", "unit":"admission-unit"}
    });
    let receipt = json!({
        "requested": resources,
        "applied": {"disk": 8 * MIB, "disk_inodes": 64},
        "peak": {"disk": 4096, "disk_inodes": 2},
        "events": [
            {"at":"2026-08-31T00:00:01Z", "backend":"project-quota", "resource":"disk", "stage":"attach", "status":"applied", "code":"quota-ready"},
            {"at":"2026-08-31T00:00:01Z", "backend":"project-quota", "resource":"disk_inodes", "stage":"attach", "status":"applied", "code":"quota-ready"}
        ]
    });
    let resource_state = json!({
        "project-quota": {
            "handle": {
                "version": 1,
                "token": "0123456789abcdef0123456789abcdef",
                "project_id": 1500000042_u64,
                "path": "/managed/project-quota/run-identity-0123456789ab",
                "path_device": 41,
                "path_inode": 42,
                "filesystem": "ext4",
                "mount_device": "8:30",
                "hard_bytes": 8 * MIB,
                "hard_inodes": 64
            },
            "resources": ["disk", "disk_inodes"],
            "finished": false,
            "cancelled": false
        }
    });
    let encoded = (
        serde_json::to_string(&resources).unwrap(),
        serde_json::to_string(&contract).unwrap(),
        serde_json::to_string(&receipt).unwrap(),
        serde_json::to_string(&resource_state).unwrap(),
    );
    let database = state.join("queue.sqlite3");
    let db = Connection::open(&database).unwrap();
    db.execute_batch("DROP TABLE claim_samples; DROP TABLE run_claims;")
        .unwrap();
    db.execute("DELETE FROM coordinator_meta WHERE key != 'protocol'", [])
        .unwrap();
    db.execute(
        "UPDATE coordinator_meta SET value='4' WHERE key='protocol'",
        [],
    )
    .unwrap();
    db.execute(
        "UPDATE runs SET status='running', phase='running', finished_at=NULL,
             exit_status=NULL, resources_json=?1, resource_contract_json=?2,
             resource_receipt_json=?3, resource_state_json=?4
         WHERE run_id='legacy-full'",
        params![encoded.0, encoded.1, encoded.2, encoded.3],
    )
    .unwrap();
    drop(db);

    let refused = run(&["migrate", "--state-dir", state_argument(&state)]);
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-migration-live-runs"
    );
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT resource_state_json FROM runs WHERE run_id='legacy-full'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        encoded.3
    );
    db.execute(
        "UPDATE runs SET status='interrupted', phase='complete',
             finished_at='2026-08-31T00:00:02Z', exit_status=125
         WHERE run_id='legacy-full'",
        [],
    )
    .unwrap();
    drop(db);
    let migrated = json_output(&["migrate", "--state-dir", state_argument(&state)]);
    assert_eq!(migrated["from_protocol"], 4);
    assert_eq!(migrated["to_protocol"], 5);
    let db = Connection::open(&database).unwrap();
    let preserved: (String, String, String) = db
        .query_row(
            "SELECT resource_contract_json, resource_receipt_json, resource_state_json
             FROM runs WHERE run_id='legacy-full'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(preserved, (encoded.1, encoded.2, encoded.3));
}

#[test]
fn corrupt_resource_receipt_fails_stably_without_rewriting_state() {
    let temporary = TestDirectory::new("resource-receipt-corruption");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "corrupt-resource-receipt",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/usr/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    wait_status(&state, "corrupt-resource-receipt", "passed");
    assert!(broker.terminate().success());

    let database = state.join("queue.sqlite3");
    let db = Connection::open(&database).unwrap();
    let invalid_receipt =
        r#"{"requested":{"jobs":1},"applied":{"unknown":1},"peak":{},"events":[]}"#;
    db.execute(
        "UPDATE runs SET resource_receipt_json = ?1 WHERE run_id = 'corrupt-resource-receipt'",
        params![invalid_receipt],
    )
    .unwrap();
    let metadata_before: Vec<(String, String)> = db
        .prepare("SELECT key, value FROM coordinator_meta ORDER BY key")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap();
    drop(db);

    for operation in ["migrate", "serve"] {
        let result = if operation == "migrate" {
            run(&["migrate", "--state-dir", state_argument(&state)])
        } else {
            run(&[
                "serve",
                "--state-dir",
                state_argument(&state),
                "--capacity",
                "jobs=1",
            ])
        };
        assert!(!result.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&result.stderr).unwrap()["code"],
            "broker-row-invalid"
        );
    }

    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT resource_receipt_json FROM runs WHERE run_id = 'corrupt-resource-receipt'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        invalid_receipt
    );
    let metadata_after: Vec<(String, String)> = db
        .prepare("SELECT key, value FROM coordinator_meta ORDER BY key")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap();
    assert_eq!(metadata_after, metadata_before);
}

#[test]
fn corrupt_resource_contract_or_state_fails_before_owner_mutation() {
    let temporary = TestDirectory::new("resource-record-corruption");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "corrupt-resource-record",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/usr/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    wait_status(&state, "corrupt-resource-record", "passed");
    assert!(broker.terminate().success());

    let database = state.join("queue.sqlite3");
    for (column, invalid) in [
        (
            "resource_contract_json",
            r#"{"unknown":{"backend":null,"kind":"generic","mode":"admission-only","unit":"admission-unit"}}"#,
        ),
        (
            "resource_state_json",
            r#"{"cgroup-v2":{"handle":{},"resources":["jobs"],"finished":false,"cancelled":false}}"#,
        ),
    ] {
        let db = Connection::open(&database).unwrap();
        let original: String = db
            .query_row(
                &format!("SELECT {column} FROM runs WHERE run_id = 'corrupt-resource-record'"),
                [],
                |row| row.get(0),
            )
            .unwrap();
        db.execute(
            &format!("UPDATE runs SET {column} = ?1 WHERE run_id = 'corrupt-resource-record'"),
            params![invalid],
        )
        .unwrap();
        let metadata_before: Vec<(String, String)> = db
            .prepare("SELECT key, value FROM coordinator_meta ORDER BY key")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        drop(db);

        for result in [
            run(&["migrate", "--state-dir", state_argument(&state)]),
            run(&[
                "serve",
                "--state-dir",
                state_argument(&state),
                "--capacity",
                "jobs=1",
                "--idle-timeout",
                "0.05",
            ]),
        ] {
            assert!(!result.status.success(), "{column} corruption was accepted");
            assert_eq!(
                serde_json::from_slice::<Value>(&result.stderr).unwrap()["code"],
                "broker-row-invalid"
            );
        }

        let db = Connection::open(&database).unwrap();
        assert_eq!(
            db.query_row(
                &format!("SELECT {column} FROM runs WHERE run_id = 'corrupt-resource-record'"),
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap(),
            invalid
        );
        let metadata_after: Vec<(String, String)> = db
            .prepare("SELECT key, value FROM coordinator_meta ORDER BY key")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<std::result::Result<_, _>>()
            .unwrap();
        assert_eq!(metadata_after, metadata_before);
        db.execute(
            &format!("UPDATE runs SET {column} = ?1 WHERE run_id = 'corrupt-resource-record'"),
            params![original],
        )
        .unwrap();
    }
}

#[test]
fn corrupt_schema_or_row_fails_stably_without_rewriting_state() {
    let temporary = TestDirectory::new("corruption");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "corrupt-row",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/usr/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    wait_status(&state, "corrupt-row", "passed");
    assert!(broker.terminate().success());
    let database = state.join("queue.sqlite3");
    let db = Connection::open(&database).unwrap();
    db.execute(
        "UPDATE runs SET resources_json = 'not-json' WHERE run_id = 'corrupt-row'",
        [],
    )
    .unwrap();
    let metadata_before: Vec<(String, String)> = db
        .prepare("SELECT key, value FROM coordinator_meta ORDER BY key")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap();
    drop(db);

    let corrupt_migration = run(&["migrate", "--state-dir", state_argument(&state)]);
    assert!(!corrupt_migration.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&corrupt_migration.stderr).unwrap()["code"],
        "broker-row-invalid"
    );
    let corrupt = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
    ]);
    assert!(!corrupt.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&corrupt.stderr).unwrap()["code"],
        "broker-row-invalid"
    );
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT resources_json FROM runs WHERE run_id = 'corrupt-row'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        "not-json"
    );
    let metadata_after: Vec<(String, String)> = db
        .prepare("SELECT key, value FROM coordinator_meta ORDER BY key")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap();
    assert_eq!(metadata_after, metadata_before);
    db.execute("DROP TABLE child_cpu_leases", []).unwrap();
    drop(db);

    let partial = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
    ]);
    assert!(!partial.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&partial.stderr).unwrap()["code"],
        "broker-schema-invalid"
    );
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT value FROM coordinator_meta WHERE key = 'protocol'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        "5"
    );
}

#[test]
fn stored_nul_values_are_rejected_before_worker_syscalls() {
    let temporary = TestDirectory::new("stored-nul");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "nul-row",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/usr/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    wait_status(&state, "nul-row", "passed");
    assert!(broker.terminate().success());
    let database = state.join("queue.sqlite3");
    let db = Connection::open(&database).unwrap();
    db.execute(
        r#"UPDATE runs SET environment_json = '{"BAD":"before\u0000after"}'
           WHERE run_id = 'nul-row'"#,
        [],
    )
    .unwrap();
    drop(db);

    let refused = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
        "--idle-timeout",
        "0.1",
    ]);
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-row-invalid"
    );
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT environment_json FROM runs WHERE run_id = 'nul-row'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        r#"{"BAD":"before\u0000after"}"#
    );
}

#[test]
fn ownership_and_admission_commit_crashes_recover_without_duplicate_work() {
    let temporary = TestDirectory::new("crash-ownership-admission");
    let owner_state = temporary.path().join("owner-state");
    let owner_crash = run(&[
        "serve",
        "--state-dir",
        state_argument(&owner_state),
        "--capacity",
        "jobs=1",
        "--crash-after",
        "owner-lock",
    ]);
    assert_eq!(owner_crash.status.code(), Some(86));
    let mut owner_replacement = RunningBroker::start(&owner_state, &[("jobs", 1)]);
    assert!(owner_replacement.terminate().success());

    let state = temporary.path().join("admission-state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let marker = temporary.path().join("must-not-run");
    let mut crashing = start_crashing_broker(&state, "admission-commit");
    submit_ok(
        &state,
        &Submission {
            run_id: "admission-crash",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        },
    );
    assert_eq!(wait_for_broker_exit(&mut crashing).code(), Some(86));
    assert_eq!(status(&state, "admission-crash")["status"], "running");
    assert!(!marker.exists());
    let mut replacement = RunningBroker::start(&state, &[("jobs", 1)]);
    let recovered = wait_status(&state, "admission-crash", "interrupted");
    assert_eq!(recovered["failure_reason"], "worker-result-lost");
    assert!(!marker.exists());
    assert!(replacement.terminate().success());
}

#[test]
fn worker_identity_and_terminal_commit_crashes_recover_durably() {
    let temporary = TestDirectory::new("crash-worker-terminal");
    let state = temporary.path().join("worker-state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let marker = temporary.path().join("must-not-run-before-release");
    let mut crashing = start_crashing_broker(&state, "worker-identity-commit");
    submit_ok(
        &state,
        &Submission {
            run_id: "identity-crash",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        },
    );
    assert_eq!(wait_for_broker_exit(&mut crashing).code(), Some(86));
    thread::sleep(Duration::from_millis(250));
    assert!(
        !marker.exists(),
        "the admitted command ran before the broker released its launcher"
    );
    let original_pid = status(&state, "identity-crash")["worker_pid"].clone();
    let mut replacement = RunningBroker::start(&state, &[("jobs", 1)]);
    assert_eq!(status(&state, "identity-crash")["worker_pid"], original_pid);
    let recovered = wait_status(&state, "identity-crash", "interrupted");
    assert_eq!(recovered["failure_reason"], "worker-result-lost");
    assert!(!marker.exists());
    assert!(replacement.terminate().success());

    let terminal_state = temporary.path().join("terminal-state");
    let mut terminal_crash = start_crashing_broker(&terminal_state, "terminal-commit");
    submit_ok(
        &terminal_state,
        &Submission {
            run_id: "terminal-crash",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: vec!["/usr/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    assert_eq!(wait_for_broker_exit(&mut terminal_crash).code(), Some(86));
    assert_eq!(
        status(&terminal_state, "terminal-crash")["status"],
        "passed"
    );
    let terminal_database = lock_queue_writes(&terminal_state);
    let release_database = thread::spawn(move || {
        thread::sleep(Duration::from_millis(500));
        terminal_database.execute_batch("COMMIT").unwrap();
    });
    let mut terminal_replacement = RunningBroker::start(&terminal_state, &[("jobs", 1)]);
    let replacement_pid = terminal_replacement.child.as_ref().unwrap().id();
    let observed_owner = snapshot(&terminal_state).unwrap()["broker_pid"].clone();
    release_database.join().unwrap();
    assert_eq!(
        observed_owner,
        json!(replacement_pid),
        "replacement startup accepted stale owner metadata"
    );
    assert_eq!(
        status(&terminal_state, "terminal-crash")["status"],
        "passed"
    );
    let (terminal_status, terminal_stderr) = terminal_replacement.terminate_with_stderr();
    assert!(
        terminal_status.success(),
        "terminal recovery broker exited with {terminal_status}: {terminal_stderr}"
    );

    let cleanup_state = temporary.path().join("cleanup-state");
    let mut cleanup_crash = start_crashing_broker(&cleanup_state, "worker-cleanup");
    submit_ok(
        &cleanup_state,
        &Submission {
            run_id: "cleanup-crash",
            kind: "check",
            repository: "repo-c",
            checkout: &checkout,
            command: vec!["/usr/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    assert_eq!(wait_for_broker_exit(&mut cleanup_crash).code(), Some(86));
    assert_eq!(status(&cleanup_state, "cleanup-crash")["status"], "passed");
    let mut cleanup_replacement = RunningBroker::start(&cleanup_state, &[("jobs", 1)]);
    assert_eq!(status(&cleanup_state, "cleanup-crash")["status"], "passed");
    assert!(cleanup_replacement.terminate().success());
}

#[test]
fn setup_and_final_release_crashes_preserve_exactly_once_execution() {
    let temporary = TestDirectory::new("crash-worker-release");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();

    let setup_state = temporary.path().join("setup-state");
    let setup_marker = temporary.path().join("setup-must-not-run");
    let mut setup_crash = start_crashing_broker(&setup_state, "worker-setup-commit");
    submit_ok(
        &setup_state,
        &Submission {
            run_id: "setup-crash",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&setup_marker),
            gate_run_id: None,
        },
    );
    assert_eq!(wait_for_broker_exit(&mut setup_crash).code(), Some(86));
    thread::sleep(Duration::from_millis(250));
    assert!(!setup_marker.exists());
    let mut setup_replacement = RunningBroker::start(&setup_state, &[("jobs", 1)]);
    wait_status(&setup_state, "setup-crash", "interrupted");
    assert!(!setup_marker.exists());
    assert!(setup_replacement.terminate().success());

    let release_state = temporary.path().join("release-state");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let starts = temporary.path().join("starts");
    let mut release_crash = start_crashing_broker(&release_state, "worker-release");
    submit_ok(
        &release_state,
        &Submission {
            run_id: "release-crash",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: blocking_command(&entered, &release, Some(&starts)),
            gate_run_id: None,
        },
    );
    assert_eq!(wait_for_broker_exit(&mut release_crash).code(), Some(86));
    wait_for(|| entered.exists());
    let original_pid = status(&release_state, "release-crash")["worker_pid"].clone();
    let mut release_replacement = RunningBroker::start(&release_state, &[("jobs", 1)]);
    assert_eq!(
        status(&release_state, "release-crash")["worker_pid"],
        original_pid
    );
    assert_eq!(fs::read_to_string(&starts).unwrap().lines().count(), 1);
    fs::write(&release, "release").unwrap();
    wait_status(&release_state, "release-crash", "interrupted");
    assert_eq!(fs::read_to_string(&starts).unwrap().lines().count(), 1);
    assert!(release_replacement.terminate().success());
}

#[test]
fn admitted_command_enters_with_no_privilege_or_inherited_broker_descriptors() {
    let temporary = TestDirectory::new("worker-privilege");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let report = temporary.path().join("privilege.json");
    let script = with_test_alive(
        r#"
import fcntl
import json
import os
import pathlib
import sys
import time

opened = []
for descriptor in range(3, 256):
    try:
        fcntl.fcntl(descriptor, fcntl.F_GETFD)
    except OSError:
        continue
    opened.append(descriptor)
status = {}
for line in pathlib.Path('/proc/self/status').read_text(encoding='ascii').splitlines():
    name, separator, value = line.partition(':')
    if separator and name in {'CapEff', 'CapPrm', 'CapInh', 'CapAmb', 'NoNewPrivs'}:
        status[name] = value.strip()
pathlib.Path(sys.argv[1]).write_text(
    json.dumps({
        'status': status,
        'open_fds': opened,
        'internal': sorted(name for name in os.environ if name.startswith('_AGCOORD_')),
        'safe': os.environ.get('SAFE_VISIBLE'),
    }),
    encoding='ascii',
)
while not pathlib.Path(sys.argv[2]).exists() and PYTHON_TEST_ALIVE:
    time.sleep(0.01)
"#,
    );
    let release = temporary.path().join("release");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let submission = Submission {
        run_id: "worker-privilege",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            script.to_owned(),
            report.to_str().unwrap().to_owned(),
            release.to_str().unwrap().to_owned(),
        ],
        gate_run_id: None,
    };
    let submitted = submit_with_environment(
        &state,
        &submission,
        &[
            ("_AGCOORD_FORGED", "must-not-escape"),
            ("SAFE_VISIBLE", "kept"),
        ],
    );
    assert!(submitted.status.success());
    wait_for(|| report.exists());
    let database = Connection::open(state.join("queue.sqlite3")).unwrap();
    let durable_environment: String = database
        .query_row(
            "SELECT environment_json FROM runs WHERE run_id = 'worker-privilege'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(durable_environment, "{}");
    drop(database);
    let report: Value = serde_json::from_str(&fs::read_to_string(&report).unwrap()).unwrap();
    assert_eq!(report["open_fds"], json!([]));
    assert_eq!(report["internal"], json!([]));
    assert_eq!(report["safe"], "kept");
    assert_eq!(report["status"]["CapEff"], "0000000000000000");
    assert_eq!(report["status"]["CapPrm"], "0000000000000000");
    assert_eq!(report["status"]["CapInh"], "0000000000000000");
    assert_eq!(report["status"]["CapAmb"], "0000000000000000");
    assert_eq!(report["status"]["NoNewPrivs"], "1");
    fs::write(&release, "release").unwrap();
    wait_status(&state, "worker-privilege", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn forged_replayed_or_broken_worker_handshakes_fail_closed() {
    let temporary = TestDirectory::new("worker-handshake-faults");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    for fault in [
        "launcher-death",
        "hello-token",
        "replayed-token",
        "substituted-channel",
        "setup-token",
        "privilege-verification",
        "retained-descriptor",
        "final-token",
    ] {
        let state = temporary.path().join(format!("state-{fault}"));
        let marker = temporary.path().join(format!("ran-{fault}"));
        let mut broker = RunningBroker::start_with_worker_fault(&state, &[("jobs", 1)], fault);
        submit_ok(
            &state,
            &Submission {
                run_id: "faulted-worker",
                kind: "check",
                repository: "repo-a",
                checkout: &checkout,
                command: touch_command(&marker),
                gate_run_id: None,
            },
        );
        let failed = wait_status(&state, "faulted-worker", "failed");
        assert_eq!(failed["exit_status"], 125, "fault {fault}");
        assert!(!marker.exists(), "fault {fault} released user code");
        assert!(
            broker.terminate().success(),
            "fault {fault} killed the broker"
        );
    }
}

#[test]
fn cancellation_drains_the_complete_owned_process_group_before_terminal_state() {
    let temporary = TestDirectory::new("worker-tree-cancel");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let child_pid = temporary.path().join("child.pid");
    let entered = temporary.path().join("entered");
    // The descendant ignores SIGTERM and, like the job itself, has no timer of its own: only
    // the cancellation's SIGKILL, or this test process exiting, ends it.
    let script = format!(
        r#"
/bin/sh -c 'trap "" TERM; while kill -0 {test} 2>/dev/null; do sleep 0.1; done' agcoord-descendant &
printf '%s\n' "$!" >"$1"
touch "$2"
while kill -0 {test} 2>/dev/null; do sleep 0.1; done
"#,
        test = std::process::id()
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "worker-tree-cancel",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: vec![
                "/bin/sh".to_owned(),
                "-c".to_owned(),
                script,
                "agcoord-tree".to_owned(),
                child_pid.to_str().unwrap().to_owned(),
                entered.to_str().unwrap().to_owned(),
            ],
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    let descendant: u32 = fs::read_to_string(&child_pid)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let mut guard = ProcessGuard::new(descendant);
    let cancellation = run(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "worker-tree-cancel",
    ]);
    assert!(cancellation.status.success());
    wait_status(&state, "worker-tree-cancel", "cancelled");
    wait_for(|| process_state(u64::from(descendant)).is_none_or(|state| state == "Z"));
    guard.disarm();
    assert!(broker.terminate().success());
}

#[test]
fn stale_worker_identity_never_signals_an_unrelated_reused_process_group() {
    let temporary = TestDirectory::new("worker-pid-reuse");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::write(state.join("config.json"), r#"{"stop_grace":0}"#).unwrap();
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let marker = temporary.path().join("must-not-run");
    let mut bootstrap = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "capacity-blocker",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    submit_ok(
        &state,
        &Submission {
            run_id: "stale-worker",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: touch_command(&marker),
            gate_run_id: None,
        },
    );
    assert_eq!(status(&state, "stale-worker")["status"], "queued");
    // With no stop grace, the stop ends the blocker at once instead of waiting for it, and a
    // stopping owner admits nothing new, so the stale row stays queued.
    assert!(bootstrap.terminate().success());
    assert_eq!(status(&state, "capacity-blocker")["status"], "interrupted");
    assert_eq!(status(&state, "stale-worker")["status"], "queued");

    let mut unrelated_command = Command::new("/bin/sleep");
    unrelated_command.arg("30").process_group(0);
    let mut unrelated = ChildGuard(unrelated_command.spawn().unwrap());
    let stale_token = process_start_token(u64::from(unrelated.id()))
        .parse::<u64>()
        .unwrap()
        .saturating_add(1)
        .to_string();
    let database = state.join("queue.sqlite3");
    let db = Connection::open(&database).unwrap();
    db.execute(
        "UPDATE runs SET status = 'running', phase = 'running',
         started_at = '2026-08-31T00:00:00Z', worker_pid = ?1,
         worker_start_token = ?2 WHERE run_id = 'stale-worker'",
        params![i64::from(unrelated.id()), stale_token],
    )
    .unwrap();
    drop(db);

    let mut replacement = RunningBroker::start(&state, &[("jobs", 1)]);
    let recovered = wait_status(&state, "stale-worker", "interrupted");
    assert_eq!(recovered["failure_reason"], "worker-result-lost");
    assert!(
        unrelated.is_running(),
        "the broker signalled a process group whose start token did not match"
    );
    assert!(!marker.exists());
    assert!(replacement.terminate().success());
}

#[test]
fn cancellation_commit_crash_preserves_the_request_for_the_owner() {
    let temporary = TestDirectory::new("crash-cancel");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "cancel-crash",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    let cancellation = run(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "cancel-crash",
        "--reason",
        "operator stopped this run",
        "--crash-after",
        "cancel-commit",
    ]);
    assert_eq!(cancellation.status.code(), Some(86));
    let finished = wait_status(&state, "cancel-crash", "cancelled");
    assert_eq!(finished["exit_status"], 130);
    assert_eq!(finished["cancellation_reason"], "operator stopped this run");
    assert!(follower_log(&state, "cancel-crash").contains("operator stopped this run\n"));
    assert!(broker.terminate().success());
}

#[test]
fn drain_cancels_the_queue_in_the_guard_transaction_before_readmission() {
    drain_queue_at_admission_boundary(false);
}

#[test]
fn queue_cancelling_drain_finishes_immediately_without_an_owner() {
    drain_queue_at_admission_boundary(true);
}

fn drain_queue_at_admission_boundary(stop_owner: bool) {
    let temporary = TestDirectory::new("drain-cancel-queue");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let ran = temporary.path().join("queued-worker-ran");
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1)],
        &["--stop-after", "finish-commit"],
    );
    submit_check(
        &state,
        &checkout,
        "blocker",
        "repo-a",
        blocking_command(&entered, &release, None),
        &[],
    );
    wait_for(|| entered.exists());
    for id in ["queued-z", "queued-a"] {
        submit_check(&state, &checkout, id, "repo-b", touch_command(&ran), &[]);
        assert_eq!(status(&state, id)["status"], "queued");
    }

    // Simulate an older protocol-5 database, including reads before any upgrade writes.
    let db = Connection::open(state.join("queue.sqlite3")).unwrap();
    db.busy_timeout(HANG_GUARD).unwrap();
    db.execute_batch(
        "ALTER TABLE runs DROP COLUMN cancellation_reason;
         CREATE TRIGGER require_drain_guard BEFORE UPDATE OF status ON runs
         WHEN OLD.status = 'queued' AND NEW.status = 'cancelled'
           AND NOT EXISTS (SELECT 1 FROM coordinator_meta
                           WHERE key = 'maintenance_state' AND value = 'draining')
         BEGIN SELECT RAISE(ABORT, 'missing drain in cancellation transaction'); END;",
    )
    .unwrap();
    assert!(status(&state, "queued-z")["cancellation_reason"].is_null());
    fs::write(&release, "release").unwrap();
    wait_until_stopped(&broker, || status(&state, "blocker")["status"] == "passed");

    // Failing a log append for the second row rolls back the first row and the guard.
    let bad_log = state.join("logs/queued-a.log");
    fs::create_dir(&bad_log).unwrap();
    let arguments = [
        "drain",
        "--state-dir",
        state_argument(&state),
        "--drain-id",
        "drain-123456789abc",
        "--cancel-queued",
    ];
    let refused = run(&arguments);
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-cancellation-log-unavailable"
    );
    assert!(snapshot(&state).unwrap()["maintenance"].is_null());
    for id in ["queued-z", "queued-a"] {
        assert_eq!(status(&state, id)["status"], "queued");
    }
    fs::remove_dir(bad_log).unwrap();
    if stop_owner {
        broker.kill();
    }

    let receipt = json_output(&arguments);
    assert_eq!(receipt["live"], 0);
    if stop_owner {
        assert_eq!(receipt["state"], "drained");
        assert!(receipt["broker_pid"].is_null());
    }
    assert_eq!(
        receipt["cancelled_queued_ids"],
        json!(["queued-z", "queued-a"])
    );
    assert_eq!(receipt["cancelled_queued_count"], 2);
    for id in ["queued-z", "queued-a"] {
        let row = status(&state, id);
        assert_eq!(row["status"], "cancelled");
        assert_eq!(row["exit_status"], 130);
        assert!(row["started_at"].is_null());
        assert_eq!(row["cancellation_reason"], "maintenance drain");
        assert_eq!(
            follower_log(&state, id),
            "AGCoord: cancellation requested: maintenance drain\n"
        );
    }
    if !stop_owner {
        let submission = submit(
            &state,
            &Submission {
                run_id: "after-drain",
                kind: "check",
                repository: "repo-c",
                checkout: &checkout,
                command: touch_command(&ran),
                gate_run_id: None,
            },
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&submission.stderr).unwrap()["code"],
            "broker-draining"
        );
        signal_process(broker.pid(), "-CONT");
        wait_for(|| !broker.is_running());
        assert!(broker.wait().success());
    }
    let drained = json_output(&["drain-status", "--state-dir", state_argument(&state)]);
    assert_eq!(drained["state"], "drained");
    assert!(drained["broker_pid"].is_null());
    assert!(!ran.exists());
}

#[test]
fn land_request_options_reach_the_worker_as_arguments() {
    let temporary = TestDirectory::new("land-request-options");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let avoided = [
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        "cccccccccccccccccccccccccccccccccccccccc",
    ];
    let avoid_value = avoided.join(",");
    let submission = Submission {
        run_id: "land-options",
        kind: "land",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };

    assert_submitted(
        &submission,
        submit_in_worktree(
            &state,
            &submission,
            &[],
            &[
                ("_AGCOORD_LAND_TARGET_SYNC", "0"),
                ("_AGCOORD_LAND_REUSE_FULL", "1"),
                ("_AGCOORD_LAND_AVOID", avoid_value.as_str()),
            ],
            None,
        ),
    );
    wait_for(|| entered.exists());
    let recorded = fs::read_to_string(checkout.join("agcoord-test-land-python.argv")).unwrap();
    let arguments: Vec<&str> = recorded.lines().collect();
    let separator = arguments
        .iter()
        .position(|argument| *argument == "--")
        .expect("the land worker command separates its gate command");
    let options = &arguments[..separator];
    assert!(options.contains(&"--no-target-sync"), "{options:?}");
    assert!(options.contains(&"--reuse-full"), "{options:?}");
    let requested: Vec<&str> = options
        .windows(2)
        .filter(|pair| pair[0] == "--avoid")
        .map(|pair| pair[1])
        .collect();
    assert_eq!(requested, avoided);
    assert!(
        options
            .iter()
            .all(|argument| !argument.contains("_AGCOORD_"))
    );
    fs::write(&release, b"").unwrap();
    wait_terminal(&state, "land-options");

    for (name, value) in [
        ("_AGCOORD_LAND_TARGET_SYNC", "maybe"),
        ("_AGCOORD_LAND_REUSE_FULL", "yes"),
        (
            "_AGCOORD_LAND_AVOID",
            "BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB",
        ),
    ] {
        let refused = submit_in_worktree(
            &state,
            &Submission {
                run_id: "land-invalid-option",
                kind: "land",
                repository: "repo-a",
                checkout: &checkout,
                command: blocking_command(&entered, &release, None),
                gate_run_id: None,
            },
            &[],
            &[(name, value)],
            None,
        );
        assert!(!refused.status.success(), "{name}={value} was accepted");
        assert_eq!(
            serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
            "broker-submission-invalid"
        );
    }
    assert!(
        snapshot(&state).unwrap()["active"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(broker.terminate().success());
}

#[test]
fn failed_lands_record_their_documented_failure_reason() {
    let temporary = TestDirectory::new("land-failure-reasons");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let report = |run_id: &str, row: &Value, exit_status: &str| {
        let worker_pid = row["worker_pid"].as_u64().unwrap();
        let token = process_start_token(worker_pid);
        let pid = worker_pid.to_string();
        let reported = run(&[
            "report",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            run_id,
            "--worker-pid",
            &pid,
            "--worker-start-token",
            &token,
            "--exit-status",
            exit_status,
        ]);
        assert!(
            reported.status.success(),
            "{}",
            String::from_utf8_lossy(&reported.stderr)
        );
    };
    let land = |run_id: &'static str, entered: &Path, release: &Path| {
        let submission = Submission {
            run_id,
            kind: "land",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(entered, release, None),
            gate_run_id: None,
        };
        submit_ok(&state, &submission);
        wait_for(|| entered.exists());
        status(&state, run_id)
    };

    // A preflight handback carries the stable code of the status the worker reported.
    let stale_entered = temporary.path().join("stale-entered");
    let stale_release = temporary.path().join("stale-release");
    let stale = land("land-stale", &stale_entered, &stale_release);
    report("land-stale", &stale, "75");
    fs::write(&stale_release, b"").unwrap();
    let stale = wait_status(&state, "land-stale", "failed");
    assert_eq!(stale["exit_status"], 75);
    assert_eq!(stale["failure_reason"], "stale-main");

    // A red gate keeps its shell status under gate-failed.
    let red_entered = temporary.path().join("red-entered");
    let red_release = temporary.path().join("red-release");
    let red = land("land-red", &red_entered, &red_release);
    let gating = advance_land_phase(&state, "land-red", &red, "gating");
    assert!(
        gating.status.success(),
        "{}",
        String::from_utf8_lossy(&gating.stderr)
    );
    let worker_pid = red["worker_pid"].as_u64().unwrap();
    let token = process_start_token(worker_pid);
    let pid = worker_pid.to_string();
    let recorded = run(&[
        "phase",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-red",
        "--worker-pid",
        &pid,
        "--worker-start-token",
        &token,
        "--checkout",
        red["checkout"].as_str().unwrap(),
        "--head",
        red["head_sha"].as_str().unwrap(),
        "--phase",
        "gating",
        "--gate-exit-status",
        "3",
    ]);
    assert!(
        recorded.status.success(),
        "{}",
        String::from_utf8_lossy(&recorded.stderr)
    );
    report("land-red", &red, "3");
    fs::write(&red_release, b"").unwrap();
    let red = wait_status(&state, "land-red", "failed");
    assert_eq!(red["exit_status"], 3);
    assert_eq!(red["gate_exit_status"], 3);
    assert_eq!(red["failure_reason"], "gate-failed");

    // An unknown handback status is a merge error.
    let other_entered = temporary.path().join("other-entered");
    let other_release = temporary.path().join("other-release");
    let other = land("land-other", &other_entered, &other_release);
    report("land-other", &other, "9");
    fs::write(&other_release, b"").unwrap();
    let other = wait_status(&state, "land-other", "failed");
    assert_eq!(other["exit_status"], 9);
    assert_eq!(other["failure_reason"], "merge-error");
    assert!(broker.terminate().success());
}

#[test]
fn land_phase_commit_is_the_atomic_cancellation_authority_boundary() {
    let temporary = TestDirectory::new("land-phase");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "authoritative-land",
            kind: "land",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    let preflight = status(&state, "authoritative-land");
    assert_eq!(preflight["phase"], "preflight");

    let synchronized_head = "b".repeat(40);
    let retargeted = update_land_head(&state, "authoritative-land", &preflight, &synchronized_head);
    assert!(
        retargeted.status.success(),
        "{}",
        String::from_utf8_lossy(&retargeted.stderr)
    );
    let preflight: Value = serde_json::from_slice(&retargeted.stdout).unwrap();
    assert_eq!(preflight["phase"], "preflight");
    assert_eq!(preflight["head_sha"], synchronized_head);

    let gating = advance_land_phase(&state, "authoritative-land", &preflight, "gating");
    assert!(gating.status.success());
    let gating_row: Value = serde_json::from_slice(&gating.stdout).unwrap();
    assert_eq!(gating_row["phase"], "gating");
    let backwards = advance_land_phase(&state, "authoritative-land", &gating_row, "preflight");
    assert!(!backwards.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&backwards.stderr).unwrap()["code"],
        "broker-land-phase-invalid"
    );
    let publishing = advance_land_phase(&state, "authoritative-land", &gating_row, "publishing");
    assert!(publishing.status.success());
    let publishing_row: Value = serde_json::from_slice(&publishing.stdout).unwrap();
    assert_eq!(publishing_row["phase"], "publishing");
    assert_eq!(publishing_row["gate_exit_status"], 0);

    let cancellation = run(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "authoritative-land",
        "--reason",
        "cannot stop publication",
    ]);
    assert!(!cancellation.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&cancellation.stderr).unwrap()["code"],
        "broker-publication-authoritative"
    );
    let queued_marker = temporary.path().join("queued-ran");
    submit_check(
        &state,
        &checkout,
        "queued-after-land",
        "repo-b",
        touch_command(&queued_marker),
        &[],
    );
    let draining = json_output(&[
        "drain",
        "--state-dir",
        state_argument(&state),
        "--drain-id",
        "drain-123456789abc",
        "--cancel-queued",
        "--reason",
        "upgrade while publishing",
    ]);
    assert_eq!(draining["state"], "draining");
    assert_eq!(draining["live"], 1);
    assert_eq!(
        draining["cancelled_queued_ids"],
        json!(["queued-after-land"])
    );
    let land = status(&state, "authoritative-land");
    assert_eq!(land["phase"], "publishing");
    assert_eq!(land["cancel_requested"], false);
    assert!(land["cancellation_reason"].is_null());
    fs::write(&release, "release").unwrap();
    let finished = wait_status(&state, "authoritative-land", "passed");
    assert_eq!(finished["phase"], "complete");
    assert_eq!(finished["gate_exit_status"], 0);
    wait_for(|| !broker.is_running());
    assert!(broker.wait().success());
    assert!(!queued_marker.exists());
    let drained = json_output(&["drain-status", "--state-dir", state_argument(&state)]);
    assert_eq!(drained["state"], "drained");
    assert!(drained["broker_pid"].is_null());
}

#[test]
fn a_dead_land_worker_identity_cannot_advance_publication() {
    let temporary = TestDirectory::new("dead-land-worker");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::write(state.join("config.json"), r#"{"database_timeout":0.05}"#).unwrap();
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "dead-land-worker",
            kind: "land",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    let row = status(&state, "dead-land-worker");
    let worker_pid = row["worker_pid"].as_u64().unwrap();
    let worker_token = process_start_token(worker_pid);
    let broker_pid = broker.child.as_ref().unwrap().id();
    freeze_broker_outside_queue_writes(broker_pid, &state);
    assert!(
        Command::new("/bin/kill")
            .args(["-KILL", "--", &format!("-{worker_pid}")])
            .status()
            .unwrap()
            .success()
    );
    wait_for(|| process_state(worker_pid).is_none_or(|state| state == "Z"));
    let worker_pid = worker_pid.to_string();
    let phase = [
        "phase",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "dead-land-worker",
        "--worker-pid",
        &worker_pid,
        "--worker-start-token",
        &worker_token,
        "--checkout",
        row["checkout"].as_str().unwrap(),
        "--head",
        row["head_sha"].as_str().unwrap(),
        "--phase",
        "gating",
    ];
    // The probe meets transient database contention: the lock is held until the probe has
    // been refused for it, however long the host takes to start the probe.
    let locker = lock_queue_writes(&state);
    let contended = run(&phase);
    locker.execute_batch("ROLLBACK").unwrap();
    drop(locker);
    assert!(!contended.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&contended.stderr).unwrap()["code"],
        "broker-database-busy"
    );
    let refused = run(&phase);
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-land-identity-mismatch"
    );

    signal_process(broker_pid, "-CONT");
    wait_status(&state, "dead-land-worker", "failed");
    assert!(broker.terminate().success());
}

#[test]
fn migration_and_rollback_preserve_history_and_reject_stale_gates() {
    let temporary = TestDirectory::new("migration");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut bootstrap = RunningBroker::start(&state, &[("jobs", 1)]);
    assert!(bootstrap.terminate().success());

    let database = state.join("queue.sqlite3");
    let db = Connection::open(&database).unwrap();
    db.execute_batch(
        "ALTER TABLE runs DROP COLUMN cancellation_reason;
         DROP INDEX runs_promoted;
         ALTER TABLE runs DROP COLUMN promoted_at;
         ALTER TABLE runs DROP COLUMN promoted_seq;
         ALTER TABLE runs DROP COLUMN max_runtime;",
    )
    .unwrap();
    db.execute_batch("DROP TABLE claim_samples; DROP TABLE run_claims;")
        .unwrap();
    db.execute("DELETE FROM coordinator_meta WHERE key != 'protocol'", [])
        .unwrap();
    db.execute(
        "UPDATE coordinator_meta SET value = '4' WHERE key = 'protocol'",
        [],
    )
    .unwrap();
    db.execute(
        "INSERT INTO runs (
            run_id, status, kind, phase, label, agent, repository_id, repository,
            worktree_id, checkout, branch, head_sha, barrier, resources_json,
            resource_contract_json, resource_receipt_json, resource_state_json,
            caller_pid, command_json, environment_json, created_at, started_at,
            finished_at, exit_status
         ) VALUES (
            'legacy-full', 'passed', 'full', 'complete', 'legacy gate', 'agent',
            'repo-a', 'repo-a', 'worktree-a', ?1, 'ticket',
            'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', 1, '{\"jobs\":1}',
            '{\"jobs\":{\"backend\":null,\"kind\":\"generic\",\"mode\":\"admission-only\",\"unit\":\"admission-unit\"}}',
            '{\"requested\":{\"jobs\":1},\"applied\":{},\"peak\":{},\"events\":[]}',
            '{}', 42, '[\"true\"]', '{}', '2026-08-31T00:00:00Z',
            '2026-08-31T00:00:01Z', '2026-08-31T00:00:02Z', 0
         )",
        params![checkout.to_str().unwrap()],
    )
    .unwrap();
    drop(db);

    let migrated = json_output(&["migrate", "--state-dir", state_argument(&state)]);
    assert_eq!(
        migrated,
        json!({"changed": true, "from_protocol": 4, "to_protocol": 5})
    );
    assert!(state.join("queue.sqlite3.protocol4.bak").is_file());
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    assert_eq!(status(&state, "legacy-full")["status"], "passed");

    let stale = submit(
        &state,
        &Submission {
            run_id: "stale-merge",
            kind: "merge",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/usr/bin/true".to_owned()],
            gate_run_id: Some("legacy-full"),
        },
    );
    assert!(!stale.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&stale.stderr).unwrap()["code"],
        "stale-gate-verdict"
    );
    submit_ok(
        &state,
        &Submission {
            run_id: "native-full",
            kind: "full",
            repository: "repo-b",
            checkout: &checkout,
            command: vec!["/usr/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    let native_full = wait_status(&state, "native-full", "passed");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let _release = ReleaseFiles(vec![release.clone()]);
    submit_check(
        &state,
        &checkout,
        "native-cancel",
        "repo-b",
        blocking_command(&entered, &release, None),
        &[],
    );
    wait_for(|| entered.exists());
    json_output(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "native-cancel",
        "--reason",
        "rollback rehearsal",
    ]);
    let cancelled = wait_status(&state, "native-cancel", "cancelled");
    assert_eq!(cancelled["cancellation_reason"], "rollback rehearsal");
    assert!(broker.terminate().success());
    let db = Connection::open(&database).unwrap();
    // A terminal row keeps the promotion it was queued with.
    db.execute(
        "UPDATE runs SET promoted_at = '2026-08-31T00:00:03Z', promoted_seq = 1
         WHERE run_id = 'native-cancel'",
        [],
    )
    .unwrap();
    db.execute(
        "UPDATE runs SET label = 'tampered after backup' WHERE run_id = 'legacy-full'",
        [],
    )
    .unwrap();
    drop(db);

    let rolled_back = json_output(&["rollback", "--state-dir", state_argument(&state)]);
    assert_eq!(
        rolled_back,
        json!({"changed": true, "from_protocol": 5, "to_protocol": 4})
    );
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT label FROM runs WHERE run_id = 'legacy-full'",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        "legacy gate"
    );
    assert_eq!(
        db.query_row(
            "SELECT status FROM runs WHERE run_id = 'native-full'",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        "passed"
    );
    let reasoned_rows: Vec<(String, Option<String>)> = db
        .prepare(
            "SELECT status, cancellation_reason FROM runs
                  WHERE run_id IN ('legacy-full', 'native-cancel') ORDER BY sequence",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        reasoned_rows,
        vec![
            ("passed".to_owned(), None),
            (
                "cancelled".to_owned(),
                Some("rollback rehearsal".to_owned())
            ),
        ]
    );
    assert!(
        db.query_row(
            "SELECT value FROM coordinator_meta
             WHERE key = 'invalid_gate_through_sequence'",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap()
        .parse::<i64>()
        .unwrap()
            >= native_full["sequence"].as_i64().unwrap()
    );
    assert_eq!(
        db.query_row(
            "SELECT value FROM coordinator_meta WHERE key = 'protocol'",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        "4"
    );
    drop(db);

    assert_eq!(
        json_output(&["migrate", "--state-dir", state_argument(&state)]),
        json!({"changed": true, "from_protocol": 4, "to_protocol": 5})
    );
    assert_eq!(
        json_output(&["rollback", "--state-dir", state_argument(&state)]),
        json!({"changed": true, "from_protocol": 5, "to_protocol": 4})
    );
    let db = Connection::open(&database).unwrap();
    let restored: (
        String,
        Option<String>,
        Option<String>,
        Option<i64>,
        Option<i64>,
    ) = db
        .query_row(
            "SELECT status, cancellation_reason, promoted_at, promoted_seq, max_runtime
             FROM runs WHERE run_id = 'native-cancel'",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(
        restored,
        (
            "cancelled".to_owned(),
            Some("rollback rehearsal".to_owned()),
            Some("2026-08-31T00:00:03Z".to_owned()),
            Some(1),
            Some(3600)
        )
    );
}

#[test]
fn every_legacy_protocol_migrates_through_protocol_four_without_inventing_evidence() {
    for legacy_protocol in 1..=3 {
        let temporary = TestDirectory::new(&format!("migration-{legacy_protocol}"));
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        create_legacy_database(&state, &checkout, legacy_protocol);

        let migrated = json_output(&["migrate", "--state-dir", state_argument(&state)]);
        assert_eq!(
            migrated,
            json!({
                "changed": true,
                "from_protocol": legacy_protocol,
                "to_protocol": 5,
            })
        );
        assert!(state.join("queue.sqlite3.protocol4.bak").is_file());
        let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
        let historical = status(&state, "legacy-full");
        assert_eq!(historical["status"], "passed");
        assert_eq!(historical["phase"], "complete");
        assert_eq!(historical["gate_exit_status"], Value::Null);
        assert_eq!(
            historical["resource_contract"],
            json!({
                "jobs": {
                    "backend": null,
                    "kind": "generic",
                    "mode": "admission-only",
                    "unit": "admission-unit",
                }
            })
        );
        assert_eq!(
            historical["resource_receipt"],
            json!({
                "requested": {"jobs": 1},
                "applied": {},
                "peak": {},
                "events": [],
            })
        );
        assert!(broker.terminate().success());

        assert_eq!(
            json_output(&["rollback", "--state-dir", state_argument(&state)]),
            json!({"changed": true, "from_protocol": 5, "to_protocol": 4})
        );
        let db = Connection::open(state.join("queue.sqlite3")).unwrap();
        assert_eq!(
            db.query_row(
                "SELECT value FROM coordinator_meta WHERE key = 'protocol'",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap(),
            "4"
        );
        assert_eq!(
            db.query_row(
                "SELECT status FROM runs WHERE run_id = 'legacy-full'",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap(),
            "passed"
        );
    }
}

#[test]
fn migration_refuses_an_existing_corrupt_backup_before_protocol_transition() {
    let temporary = TestDirectory::new("migration-corrupt-backup");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "backup-history",
            kind: "full",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/usr/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    wait_status(&state, "backup-history", "passed");
    assert!(broker.terminate().success());

    let database = state.join("queue.sqlite3");
    let backup = state.join("queue.sqlite3.protocol4.bak");
    let db = Connection::open(&database).unwrap();
    db.execute(
        "UPDATE coordinator_meta SET value = '4' WHERE key = 'protocol'",
        [],
    )
    .unwrap();
    db.execute(
        "DELETE FROM coordinator_meta WHERE key IN
         ('owner_implementation', 'schema_fingerprint', 'native_gate_floor')",
        [],
    )
    .unwrap();
    db.execute("VACUUM INTO ?1", params![backup.to_str().unwrap()])
        .unwrap();
    drop(db);
    let backup_db = Connection::open(&backup).unwrap();
    backup_db
        .execute(
            "UPDATE runs SET resources_json = 'not-json' WHERE run_id = 'backup-history'",
            [],
        )
        .unwrap();
    drop(backup_db);

    let refused = run(&["migrate", "--state-dir", state_argument(&state)]);
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-migration-backup-invalid"
    );
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT value FROM coordinator_meta WHERE key = 'protocol'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        "4"
    );
}

#[test]
fn each_migration_cycle_uses_a_fresh_protocol_four_rollback_baseline() {
    let temporary = TestDirectory::new("migration-fresh-backup");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    create_legacy_database(&state, &checkout, 3);

    json_output(&["migrate", "--state-dir", state_argument(&state)]);
    json_output(&["rollback", "--state-dir", state_argument(&state)]);
    let database = state.join("queue.sqlite3");
    let db = Connection::open(&database).unwrap();
    db.execute("DELETE FROM runs WHERE run_id = 'legacy-full'", [])
        .unwrap();
    drop(db);

    json_output(&["migrate", "--state-dir", state_argument(&state)]);
    json_output(&["rollback", "--state-dir", state_argument(&state)]);
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT COUNT(*) FROM runs WHERE run_id = 'legacy-full'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap(),
        0
    );
    let backup_count = fs::read_dir(&state)
        .unwrap()
        .filter_map(std::result::Result::ok)
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("queue.sqlite3.protocol4")
        })
        .count();
    assert!(backup_count >= 2);
}

#[test]
fn migration_requires_a_complete_wal_checkpoint_before_backup() {
    let temporary = TestDirectory::new("migration-checkpoint");
    let state = temporary.path().join("state");
    fs::create_dir(&state).unwrap();
    // Only the migration below, which the test expects to be refused, gets the short bound.
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    assert!(broker.terminate().success());
    fs::write(state.join("config.json"), r#"{"database_timeout":0.05}"#).unwrap();
    let database = state.join("queue.sqlite3");
    let setup = Connection::open(&database).unwrap();
    setup
        .execute(
            "UPDATE coordinator_meta SET value = '4' WHERE key = 'protocol'",
            [],
        )
        .unwrap();
    setup
        .execute(
            "DELETE FROM coordinator_meta WHERE key IN
             ('owner_implementation', 'schema_fingerprint', 'native_gate_floor')",
            [],
        )
        .unwrap();
    drop(setup);

    let reader = Connection::open(&database).unwrap();
    reader.execute_batch("BEGIN").unwrap();
    reader
        .query_row("SELECT COUNT(*) FROM runs", [], |row| row.get::<_, i64>(0))
        .unwrap();
    let writer = Connection::open(&database).unwrap();
    writer
        .execute(
            "INSERT INTO coordinator_meta(key, value) VALUES ('checkpoint-fixture', 'new')",
            [],
        )
        .unwrap();
    drop(writer);

    let refused = run(&["migrate", "--state-dir", state_argument(&state)]);
    reader.execute_batch("ROLLBACK").unwrap();
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-migration-backup-failed"
    );
    let db = Connection::open(&database).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT value FROM coordinator_meta WHERE key = 'protocol'",
            [],
            |row| row.get::<_, String>(0),
        )
        .unwrap(),
        "4"
    );
}

/// Run the public verifier from a process at `depth` below the recorded worker and write
/// "<exit> <that process's pid>" to `report`. Depth 0 is the worker itself; depth 1 is its
/// direct child, which is what a command under a scratch launcher is; depth 2 a grandchild.
fn admission_probe(checkout: &Path, report: &Path, depth: usize) -> Vec<String> {
    let verify = concat!(
        "python3 -m agcoord verify-admission --state-dir \"$AGCOORD_STATE_DIR\" ",
        "--checkout \"$PWD\" --run-id \"$AGCOORD_RUN_ID\" --kind \"$AGCOORD_RUN_KIND\" ",
        "--head-sha \"$(git rev-parse HEAD)\" --worker-pid $$ 2>\"$2.err\"; ",
        "printf '%s %s' $? $$ >\"$2\"",
    );
    // Each nesting level is one more real child process presenting its own `$$`.
    let mut script = verify.to_owned();
    for _ in 0..depth {
        script = format!(
            "/bin/sh -c '{}' agcoord-test \"$1\" \"$2\"",
            script.replace('\'', "'\\''")
        );
    }
    vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        script,
        "agcoord-test".to_owned(),
        checkout.to_string_lossy().into_owned(),
        report.to_string_lossy().into_owned(),
    ]
}

fn probe_result(report: &Path) -> (String, i64) {
    let observed = String::from_utf8(wait_for_nonempty_file(report)).unwrap();
    let (exit, pid) = observed.trim().split_once(' ').unwrap();
    (exit.to_owned(), pid.parse().unwrap())
}

fn probe_stderr(report: &Path) -> String {
    fs::read_to_string(report.with_extension("txt.err")).unwrap_or_default()
}

#[track_caller]
fn wait_terminal(state: &Path, run_id: &str) {
    wait_for(|| {
        snapshot(state).is_some_and(|value| {
            value["recent"]
                .as_array()
                .is_some_and(|rows| rows.iter().any(|row| row["run_id"] == run_id))
        })
    });
}

fn recorded_worker_pid(state: &Path, run_id: &str) -> Option<i64> {
    let db = Connection::open(state.join("queue.sqlite3")).unwrap();
    db.query_row(
        "SELECT worker_pid FROM runs WHERE run_id = ?1",
        params![run_id],
        |row| row.get::<_, Option<i64>>(0),
    )
    .unwrap()
}

#[test]
fn full_worker_under_a_tmpfs_policy_verifies_its_admission() {
    let temporary = TestDirectory::new("tmpfs-admission");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    let staged_broker = client_broker(temporary.path());
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "scratch": {"backend":"cgroup-v2", "kind":"tmpfs", "mode":"required", "unit":"bytes"},
                "scratch_inodes": {"backend":"cgroup-v2", "kind":"inodes", "mode":"required", "unit":"inodes"}
            },
            "cgroup_root": root,
            "native_broker": {"path": staged_broker, "allow_development": true}
        }))
        .unwrap(),
    )
    .unwrap();
    let requested = [
        ("ram", 64 * 1024 * 1024),
        ("scratch", 16 * 1024 * 1024),
        ("scratch_inodes", 128),
    ];
    let mut capacities = vec![("jobs", 1)];
    capacities.extend(requested);
    let broker = RunningBroker::start_with_options(
        &state,
        &capacities,
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../src");
    let environment = [("PYTHONPATH", source.to_str().unwrap())];

    // (run id, scratch policy?, depth below the recorded worker, expected verifier exit)
    let cases = [
        ("policy-self", true, 0, "0"),
        ("policy-child", true, 1, "0"),
        ("policy-grandchild", true, 2, "2"),
        ("plain-self", false, 0, "0"),
        ("plain-child", false, 1, "2"),
    ];
    for (run_id, policy, depth, expected) in cases {
        let report = temporary.path().join(format!("{run_id}.txt"));
        let submission = Submission {
            run_id,
            kind: "full",
            repository: "repo-a",
            checkout: &checkout,
            command: admission_probe(&checkout, &report, depth),
            gate_run_id: None,
        };
        let resources: &[(&str, u64)] = if policy { &requested } else { &[] };
        assert!(
            submit_with_resources_and_environment(&state, &submission, resources, &environment)
                .status
                .success(),
            "{run_id}: submission refused"
        );
        let (exit, pid) = probe_result(&report);
        wait_terminal(&state, run_id);
        let recorded = recorded_worker_pid(&state, run_id).unwrap();
        assert_eq!(
            exit,
            expected,
            "{run_id}: verifier exit (presented pid {pid}, recorded worker {recorded}): {}",
            probe_stderr(&report)
        );
        if depth == 0 {
            assert_eq!(
                recorded, pid,
                "{run_id}: depth 0 must be the recorded worker"
            );
        } else {
            assert_ne!(
                recorded, pid,
                "{run_id}: a descendant must present its own pid"
            );
        }
    }
    drop(broker);
}

// ---------------------------------------------------------------- #177: executable scratch

#[test]
fn cgroup_fixture_records_an_exec_tmpfs_binding_in_the_contract_only_when_set() {
    let temporary = TestDirectory::new("cgroup-tmpfs-exec-contract");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    for (name, exec) in [
        ("plain", None),
        ("exec", Some(true)),
        ("explicit-off", Some(false)),
    ] {
        let state = temporary.path().join(format!("state-{name}"));
        let root = temporary.path().join(format!("root-{name}"));
        fs::create_dir(&state).unwrap();
        fs::create_dir(&root).unwrap();
        let mut scratch =
            json!({"backend":"cgroup-v2", "kind":"tmpfs", "mode":"required", "unit":"bytes"});
        if let Some(exec) = exec {
            scratch["exec"] = json!(exec);
        }
        fs::write(
            state.join("config.json"),
            serde_json::to_vec(&json!({
                "bindings": {
                    "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                    "scratch": scratch,
                    "scratch_inodes": {"backend":"cgroup-v2", "kind":"inodes", "mode":"required", "unit":"inodes"}
                },
                "cgroup_root": root,
            }))
            .unwrap(),
        )
        .unwrap();
        let requested = [
            ("ram", 64 * 1024 * 1024),
            ("scratch", 16 * 1024 * 1024),
            ("scratch_inodes", 128),
        ];
        let mut capacities = vec![("jobs", 1)];
        capacities.extend(requested);
        let broker = RunningBroker::start_with_options(
            &state,
            &capacities,
            &["--cgroup-fixture", root.to_str().unwrap()],
        );
        let submission = Submission {
            run_id: name,
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        };
        assert!(
            submit_with_resources(&state, &submission, &requested)
                .status
                .success()
        );
        let passed = wait_status(&state, submission.run_id, "passed");
        let contract = &passed["resource_contract"]["scratch"];
        // The flag rides the stored contract only when the operator set it; a configuration
        // that never mentions it, or says false, keeps the exact shape every contract had.
        assert_eq!(contract["kind"], "tmpfs");
        assert_eq!(
            contract.get("exec").cloned(),
            if exec == Some(true) {
                Some(json!(true))
            } else {
                None
            },
            "{name}"
        );
        drop(broker);
    }
}

#[test]
fn real_cgroup_exec_tmpfs_binding_mounts_without_noexec_and_runs_a_program() {
    let Some(root) = real_cgroup_root() else {
        return;
    };
    const MIB: u64 = 1024 * 1024;
    let temporary = TestDirectory::new("real-cgroup-tmpfs-exec");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    let report = temporary.path().join("observed.json");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "scratch": {"backend":"cgroup-v2", "kind":"tmpfs", "mode":"required", "unit":"bytes", "exec": true},
                "scratch_inodes": {"backend":"cgroup-v2", "kind":"inodes", "mode":"required", "unit":"inodes"}
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let broker = RunningBroker::start(
        &state,
        &[
            ("jobs", 1),
            ("ram", 128 * MIB),
            ("scratch", 64 * MIB),
            ("scratch_inodes", 2048),
        ],
    );
    let script = r#"
import json
import os
import stat
import subprocess
import sys
from pathlib import Path
target = Path(os.environ['TMPDIR']).resolve()
options = None
for line in Path('/proc/self/mountinfo').read_text(encoding='ascii').splitlines():
    left, separator, right = line.partition(' - ')
    if separator and left.split()[4] == str(target):
        options = sorted(set(left.split()[5].split(',') + right.split()[2].split(',')))
        break
if options is None:
    raise AssertionError('TMPDIR is not a mount')
program = target / 'double.sh'
program.write_text('#!/bin/sh\necho ran-from-scratch\n', encoding='ascii')
program.chmod(program.stat().st_mode | stat.S_IEXEC)
ran = subprocess.run([str(program)], capture_output=True, text=True)
Path(sys.argv[1]).write_text(json.dumps({
    'options': options,
    'returncode': ran.returncode,
    'stdout': ran.stdout.strip(),
}), encoding='ascii')
"#;
    let submission = Submission {
        run_id: "real-cgroup-tmpfs-exec",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            script.to_owned(),
            report.to_string_lossy().into_owned(),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(
            &state,
            &submission,
            &[
                ("ram", 128 * MIB),
                ("scratch", 64 * MIB),
                ("scratch_inodes", 2048)
            ],
        )
        .status
        .success()
    );
    wait_status(&state, submission.run_id, "passed");
    let observed: Value = serde_json::from_slice(&fs::read(&report).unwrap()).unwrap();
    for option in ["nodev", "nosuid"] {
        assert!(
            observed["options"]
                .as_array()
                .unwrap()
                .iter()
                .any(|o| o == option),
            "{option}"
        );
    }
    assert!(
        !observed["options"]
            .as_array()
            .unwrap()
            .iter()
            .any(|o| o == "noexec"),
        "an exec binding must not mount noexec: {:?}",
        observed["options"]
    );
    assert_eq!(observed["returncode"], 0);
    assert_eq!(observed["stdout"], "ran-from-scratch");
    drop(broker);
}

#[test]
fn a_configuration_that_misuses_exec_is_refused_naming_the_binding() {
    let temporary = TestDirectory::new("cgroup-tmpfs-exec-refusal");
    for (name, bindings, expected) in [
        (
            "wrong-kind",
            json!({"ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes", "exec": true}}),
            "resource binding ram sets exec, which only a tmpfs binding may",
        ),
        (
            "not-a-bool",
            json!({"scratch": {"backend":"cgroup-v2", "kind":"tmpfs", "mode":"required", "unit":"bytes", "exec": "yes"}}),
            "resource binding scratch exec must be true or false",
        ),
        (
            "unknown-key",
            json!({"scratch": {"backend":"cgroup-v2", "kind":"tmpfs", "mode":"required", "unit":"bytes", "executable": true}}),
            "resource binding scratch must contain exactly backend, kind, mode, and unit",
        ),
    ] {
        let state = temporary.path().join(format!("state-{name}"));
        let root = temporary.path().join(format!("root-{name}"));
        fs::create_dir(&state).unwrap();
        fs::create_dir(&root).unwrap();
        fs::write(
            state.join("config.json"),
            serde_json::to_vec(&json!({"bindings": bindings, "cgroup_root": root})).unwrap(),
        )
        .unwrap();
        let output = output_within_hang_guard(
            Command::new(BROKER)
                .arg("serve")
                .arg("--state-dir")
                .arg(&state)
                .arg("--idle-timeout")
                .arg("5")
                .arg("--capacity")
                .arg("jobs=1"),
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success(),
            "{name}: the broker accepted a misused exec"
        );
        assert!(stderr.contains(expected), "{name}: {stderr}");
    }
}

#[test]
fn recent_terminal_runs_are_ordered_by_completion_time_descending() {
    let temporary = TestDirectory::new("recent-terminal-ordering");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let _broker = RunningBroker::start(&state, &[("jobs", 2)]);
    let first_entered = temporary.path().join("first-entered");
    let first_release = temporary.path().join("first-release");

    submit_ok(
        &state,
        &Submission {
            run_id: "check-first-completes-second",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&first_entered, &first_release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| first_entered.exists());

    submit_ok(
        &state,
        &Submission {
            run_id: "check-second-completes-first",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    let second = wait_status(&state, "check-second-completes-first", "passed");

    fs::write(&first_release, "release").unwrap();
    let first = wait_status(&state, "check-first-completes-second", "passed");

    assert!(first["finished_at"].as_str().unwrap() > second["finished_at"].as_str().unwrap());

    let snap = snapshot(&state).expect("broker snapshot");
    let recent = snap["recent"].as_array().expect("recent array");
    assert!(recent.len() >= 2);
    assert_eq!(recent[0]["run_id"], "check-first-completes-second");
    assert_eq!(recent[1]["run_id"], "check-second-completes-first");
}

/// Write a test-owned executor that records what the broker handed it and then runs the
/// carried command, standing in for an adapter that would run it on another machine.
fn write_overflow_executor(directory: &Path) -> PathBuf {
    let executor = directory.join("agcoord-test-executor");
    fs::write(
        &executor,
        "#!/bin/sh\nprintf '%s\\n' \"$AGCOORD_OVERFLOW_POOL\" \"$AGCOORD_OVERFLOW_MAX_RUNTIME\" \"$AGCOORD_OVERFLOW_MAX_START_WAIT\" \"$AGCOORD_OVERFLOW_RESOURCES\" \"$@\" >\"$0.seen\"\nprintf '%s\\n' \"$AGCOORD_OVERFLOW_CONTRACT\" >\"$0.contract\"\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    executor
}

fn write_overflow_config(state: &Path, pool: Value) {
    write_overflow_pools(state, vec![pool]);
}

fn write_overflow_pools(state: &Path, pools: Vec<Value>) {
    fs::create_dir_all(state).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({"overflow_pools": pools})).unwrap(),
    )
    .unwrap();
}

/// Four copies of `pool` named `<name>-1` to `<name>-4`.  A pre-start failure excludes a
/// run from its pool, so only a run with more pools than pre-start returns can use them all.
fn four_pools(name: &str, pool: Value) -> Vec<Value> {
    (1..=4)
        .map(|index| {
            let mut copy = pool.clone();
            copy["name"] = json!(format!("{name}-{index}"));
            copy
        })
        .collect()
}

fn submit_overflow_ok(state: &Path, submission: &Submission<'_>, resources: &[(&str, u64)]) {
    assert_submitted(
        submission,
        submit_in_worktree(
            state,
            submission,
            resources,
            &[("_AGCOORD_OVERFLOW", "1")],
            None,
        ),
    );
}

/// Write one test-owned state directory's broker configuration before its broker starts.
fn write_broker_config(state: &Path, document: Value) {
    fs::create_dir_all(state).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&document).unwrap(),
    )
    .unwrap();
}

/// A configuration under which a waiting row may preempt at once and every row that claims
/// `cgroup_slot` runs in its own leaf of the fixture cgroup tree at `root`.
fn cgroup_slot_config(root: &Path) -> Value {
    json!({
        "preempt_after": 0,
        "bindings": {
            "cgroup_slot": {
                "backend": "cgroup-v2",
                "kind": "generic",
                "mode": "required",
                "unit": "admission-unit",
            }
        },
        "cgroup_root": root,
    })
}

/// The only leaf below a fixture cgroup root.
fn only_cgroup_leaf(root: &Path) -> PathBuf {
    let children = |directory: &Path, prefix: &str| -> Vec<PathBuf> {
        fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.is_dir()
                    && path
                        .file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with(prefix)
            })
            .collect()
    };
    let owners = children(root, "agcoord-u");
    assert_eq!(owners.len(), 1, "{owners:?}");
    let leaves = children(&owners[0], "run-");
    assert_eq!(leaves.len(), 1, "{leaves:?}");
    leaves[0].clone()
}

/// The rows whose submitted environment the coordinator currently keeps so that it can
/// requeue them.
fn retained_environments(state: &Path) -> Vec<String> {
    let database = Connection::open(state.join("queue.sqlite3")).unwrap();
    let mut statement = database
        .prepare(
            "SELECT run_id FROM run_preemptions WHERE environment_json IS NOT NULL
             ORDER BY run_id",
        )
        .unwrap();
    statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// A check that appends one line to `starts` on every attempt and then holds its claim until
/// `release` exists or this test process has exited.
fn attempt_command(starts: &Path, release: &Path) -> Vec<String> {
    vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        format!(
            "printf 'started\\n' >>\"$1\"; {}",
            hold_until_released("\"$2\"")
        ),
        "agcoord-test".to_owned(),
        starts.to_str().unwrap().to_owned(),
        release.to_str().unwrap().to_owned(),
    ]
}

/// Like `attempt_command`, but the first attempt survives SIGTERM, so its stop takes the
/// whole cancellation grace, and every later attempt exits at once with `later_exit`.
fn stubborn_attempt_command(starts: &Path, release: &Path, later_exit: u8) -> Vec<String> {
    vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        format!(
            "printf 'started\\n' >>\"$1\"; if [ \"$(wc -l <\"$1\")\" -gt 1 ]; then exit \"$3\"; fi; trap '' TERM; {}",
            hold_until_released("\"$2\"")
        ),
        "agcoord-test".to_owned(),
        starts.to_str().unwrap().to_owned(),
        release.to_str().unwrap().to_owned(),
        later_exit.to_string(),
    ]
}

/// Like `attempt_command`, but the command ends with `exit` once it is released, so its
/// verdict is its own.
fn verdict_command(starts: &Path, release: &Path, exit: u8) -> Vec<String> {
    vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        format!(
            "printf 'started\\n' >>\"$1\"; {}; exit \"$3\"",
            hold_until_released("\"$2\"")
        ),
        "agcoord-test".to_owned(),
        starts.to_str().unwrap().to_owned(),
        release.to_str().unwrap().to_owned(),
        exit.to_string(),
    ]
}

/// How many attempts an `attempt_command` check has started.
fn attempts_started(starts: &Path) -> usize {
    fs::read_to_string(starts)
        .map(|text| text.lines().count())
        .unwrap_or(0)
}

fn submit_check(
    state: &Path,
    checkout: &Path,
    run_id: &str,
    repository: &str,
    command: Vec<String>,
    resources: &[(&str, u64)],
) {
    submit_ok_in_worktree(
        state,
        &Submission {
            run_id,
            kind: "check",
            repository,
            checkout,
            command,
            gate_run_id: None,
        },
        resources,
        None,
    );
}

/// Seconds from one coordinator timestamp to a later one.
fn seconds_between(earlier: &str, later: &str) -> f64 {
    Connection::open_in_memory()
        .unwrap()
        .query_row(
            "SELECT (julianday(?1) - julianday(?2)) * 86400.0",
            params![later, earlier],
            |row| row.get(0),
        )
        .unwrap()
}

fn run_log(state: &Path, run_id: &str) -> String {
    fs::read_to_string(state.join("logs").join(format!("{run_id}.log"))).unwrap_or_default()
}

/// Read a run's log to its current end through the `log` command, page by page, as a client
/// following the run does once its row has ended.
fn follower_log(state: &Path, run_id: &str) -> String {
    let mut text = String::new();
    let mut offset = 0;
    loop {
        let page = json_output(&[
            "log",
            "--state-dir",
            state_argument(state),
            "--run-id",
            run_id,
            "--offset",
            &offset.to_string(),
            "--limit",
            "65536",
        ]);
        text.push_str(page["text"].as_str().unwrap());
        offset = page["next_offset"].as_u64().unwrap();
        if page["eof"] == true {
            return text;
        }
    }
}

/// Wait until a broker started with `--stop-after` has stopped itself at its stop point while
/// `reached` holds, so a stop the test already continued is never mistaken for the next one.
#[track_caller]
fn wait_until_stopped(broker: &RunningBroker, mut reached: impl FnMut() -> bool) {
    wait_for(|| process_state(u64::from(broker.pid())).as_deref() == Some("T") && reached());
}

/// The time at which `preemptor` asked `victim` to stop, read from the line that marks the
/// victim's first preemption in its log.
fn first_preemption_requested_at(state: &Path, victim: &str, preemptor: &str) -> String {
    let log = run_log(state, victim);
    let prefix = format!("AGCoord: preempted by {preemptor} at ");
    let marker = log
        .lines()
        .find(|line| line.starts_with(&prefix))
        .unwrap_or_else(|| panic!("no preemption by {preemptor} in the log of {victim}: {log}"));
    marker
        .strip_prefix(&prefix)
        .unwrap()
        .strip_suffix(", attempt 1; requeued at its original position as attempt 2")
        .unwrap_or_else(|| panic!("unexpected preemption marker: {marker}"))
        .to_owned()
}

#[test]
fn a_requeue_repeated_by_a_replacement_owner_writes_its_notice_once() {
    let temporary = TestDirectory::new("preempt-notice-once");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 0}));
    let capacities = [("jobs", 8), ("cpu", 4)];
    // This owner dies once it has written the lines of a run's end or requeue, before that
    // commits.
    let mut crashing =
        RunningBroker::start_with_options(&state, &capacities, &["--crash-after", "finish-log"]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("starving-release"),
        path("victim-release"),
    ]);
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-starving",
        "repo-a",
        attempt_command(&path("starving-starts"), &path("starving-release")),
        &[("cpu", 4)],
    );
    submit_check(
        &state,
        &checkout,
        "check-victim",
        "repo-b",
        attempt_command(&path("victim-starts"), &path("victim-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-victim", "running");

    // The holder's end writes no line. The victim is then preempted, and its owner dies
    // between writing the notice and committing the requeue.
    fs::write(path("holder-release"), "release").unwrap();
    assert_eq!(crashing.wait().code(), Some(86));
    assert_eq!(status(&state, "check-victim")["status"], "running");
    let notice = "AGCoord: preempted by check-starving at ";
    assert_eq!(run_log(&state, "check-victim").matches(notice).count(), 1);

    // The replacement decides the same requeue again and commits it; the notice the earlier
    // owner wrote is the one the log keeps.
    let mut replacement = RunningBroker::start(&state, &capacities);
    wait_for(|| attempts_started(&path("starving-starts")) == 1);
    let requeued = status(&state, "check-victim");
    assert_eq!(requeued["status"], "queued");
    assert_eq!(requeued["attempts"], 2);
    let log = follower_log(&state, "check-victim");
    assert_eq!(log.matches(notice).count(), 1, "{log}");
    assert!(
        log.ends_with(", attempt 1; requeued at its original position as attempt 2\n"),
        "{log}"
    );

    fs::write(path("starving-release"), "release").unwrap();
    fs::write(path("victim-release"), "release").unwrap();
    assert_eq!(wait_status(&state, "check-victim", "passed")["attempts"], 2);
    assert!(replacement.terminate().success());
}

#[test]
fn a_requeue_whose_notice_cannot_be_written_still_commits_and_is_reported() {
    let temporary = TestDirectory::new("preempt-notice-unwritable");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 0}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("starving-release"),
        path("victim-release"),
    ]);
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-starving",
        "repo-a",
        attempt_command(&path("starving-starts"), &path("starving-release")),
        &[("cpu", 4)],
    );
    submit_check(
        &state,
        &checkout,
        "check-victim",
        "repo-b",
        attempt_command(&path("victim-starts"), &path("victim-release")),
        &[("cpu", 2)],
    );
    wait_for(|| attempts_started(&path("victim-starts")) == 1);
    // The running attempt keeps the file it has open, now under another name, and a
    // directory takes the log's place, so the broker cannot open the log.
    let log = state.join("logs").join("check-victim.log");
    fs::rename(&log, path("first-attempt.log")).unwrap();
    fs::create_dir(&log).unwrap();

    // The victim is preempted; its requeue commits although its notice cannot be written.
    fs::write(path("holder-release"), "release").unwrap();
    wait_for(|| attempts_started(&path("starving-starts")) == 1);
    let requeued = status(&state, "check-victim");
    assert_eq!(requeued["status"], "queued");
    assert_eq!(requeued["attempts"], 2);
    assert_eq!(requeued["preempted_by"], "check-starving");

    // With its log writable again, the next attempt runs as usual.
    fs::remove_dir(&log).unwrap();
    fs::write(path("starving-release"), "release").unwrap();
    fs::write(path("victim-release"), "release").unwrap();
    assert_eq!(wait_status(&state, "check-victim", "passed")["attempts"], 2);
    let (exit, stderr) = broker.terminate_with_stderr();
    assert!(exit.success(), "{stderr}");
    let reported = format!(
        "AGCoord: incident: cannot open the log of check-victim at {}: ",
        log.display()
    );
    assert!(stderr.contains(&reported), "{stderr}");
    for written in [
        fs::read_to_string(path("first-attempt.log")).unwrap(),
        run_log(&state, "check-victim"),
    ] {
        assert!(!written.contains("AGCoord: preempted by"), "{written}");
    }
}

#[test]
fn a_starving_row_preempts_the_latest_submitted_check_after_preempt_after() {
    let temporary = TestDirectory::new("preempt-latest");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 3}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 8), ("gpu", 1)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("starving-release"),
        path("older-release"),
        path("younger-release"),
    ]);

    // An earlier row holds four of eight CPUs, so the six-CPU row cannot start.
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 4)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-starving",
        "repo-a",
        attempt_command(&path("starving-starts"), &path("starving-release")),
        &[("cpu", 6)],
    );
    let starving = status(&state, "check-starving");
    assert_eq!(starving["blocked_by"], json!(["resource:cpu"]));
    // Two later checks fit beside the holder and start at once.
    submit_check(
        &state,
        &checkout,
        "check-older",
        "repo-b",
        attempt_command(&path("older-starts"), &path("older-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-older", "running");
    submit_check(
        &state,
        &checkout,
        "check-younger",
        "repo-b",
        stubborn_attempt_command(&path("younger-starts"), &path("younger-release"), 7),
        &[("cpu", 2)],
    );
    let admitted = wait_status(&state, "check-younger", "running");
    assert_eq!(admitted["attempts"], 1);
    assert_eq!(admitted["preempted_by"], Value::Null);

    // The holder leaves.  Stopping the younger check alone would now let the starving row
    // start, and once that row has waited `preempt_after` the check is asked to stop exactly
    // like a cancelled job.  It ignores SIGTERM, so it is observable while it stops.
    fs::write(path("holder-release"), "release").unwrap();
    wait_status(&state, "check-holder", "passed");
    wait_for(|| status(&state, "check-younger")["cancel_requested"] == true);
    let stopping = status(&state, "check-younger");
    assert_eq!(stopping["status"], "running");
    assert_eq!(stopping["failure_reason"], "preempted");
    assert_eq!(stopping["preempted_by"], "check-starving");
    assert_eq!(stopping["attempts"], 1);
    // While it stops, a later row that would fit waits behind the starving row instead of
    // taking the capacity that is being freed for it.
    submit_check(
        &state,
        &checkout,
        "check-latecomer",
        "repo-b",
        touch_command(&path("latecomer")),
        &[("cpu", 1)],
    );
    let held = status(&state, "check-latecomer");
    assert_eq!(held["status"], "queued");
    assert_eq!(held["blocked_by"], json!(["preemption:check-starving"]));
    // A later row that claims nothing the starving row lacks is admitted as usual.
    submit_check(
        &state,
        &checkout,
        "check-unrelated",
        "repo-b",
        touch_command(&path("unrelated")),
        &[("gpu", 1)],
    );
    wait_status(&state, "check-unrelated", "passed");

    // The victim returns to the queue at its original sequence and the starving row starts.
    wait_for(|| attempts_started(&path("starving-starts")) == 1);
    // The unrelated row started while the victim was still stopping.
    let unrelated_started = status(&state, "check-unrelated")["started_at"].clone();
    let starving_started = status(&state, "check-starving")["started_at"].clone();
    assert!(
        unrelated_started.as_str().unwrap() < starving_started.as_str().unwrap(),
        "{unrelated_started} {starving_started}"
    );
    let requeued = status(&state, "check-younger");
    assert_eq!(requeued["status"], "queued");
    assert_eq!(requeued["attempts"], 2);
    assert_eq!(requeued["preempted_by"], "check-starving");
    assert_eq!(requeued["sequence"], admitted["sequence"]);
    assert_eq!(requeued["created_at"], admitted["created_at"]);
    assert_eq!(requeued["cancel_requested"], false);
    assert_eq!(requeued["failure_reason"], Value::Null);
    assert_eq!(requeued["worker_pid"], Value::Null);
    assert_eq!(requeued["started_at"], Value::Null);
    assert_eq!(requeued["blocked_by"], json!(["resource:cpu"]));
    // It keeps its place ahead of the row submitted after it.
    assert_eq!(requeued["position"], 1);
    assert_eq!(status(&state, "check-latecomer")["position"], 2);
    // Only the latest-submitted check was stopped: the earlier one alone was not needed.
    let spared = status(&state, "check-older");
    assert_eq!(spared["status"], "running");
    assert_eq!(spared["cancel_requested"], false);
    assert_eq!(spared["attempts"], 1);

    // The victim's log marks the preemption, which waited for `preempt_after`.
    let requested_at = first_preemption_requested_at(&state, "check-younger", "check-starving");
    let waited = seconds_between(starving["created_at"].as_str().unwrap(), &requested_at);
    assert!(waited > 2.99, "preempted after only {waited}s");

    // The caller of the preempted check observes only its final attempt.
    fs::write(path("starving-release"), "release").unwrap();
    wait_status(&state, "check-starving", "passed");
    let finished = wait_status(&state, "check-younger", "failed");
    assert_eq!(finished["exit_status"], 7);
    assert_eq!(finished["attempts"], 2);
    assert_eq!(finished["preempted_by"], "check-starving");
    assert_eq!(attempts_started(&path("younger-starts")), 2);
    wait_status(&state, "check-latecomer", "passed");
    fs::write(path("older-release"), "release").unwrap();
    assert_eq!(wait_status(&state, "check-older", "passed")["attempts"], 1);
    assert_eq!(attempts_started(&path("older-starts")), 1);
    assert_eq!(attempts_started(&path("starving-starts")), 1);
    assert_eq!(
        snapshot(&state).unwrap()["allocations"],
        json!({"cpu": 0, "gpu": 0, "jobs": 0})
    );
    // Nothing of any submission is kept once its row has ended.
    assert!(retained_environments(&state).is_empty());
    assert!(broker.terminate().success());
}

#[test]
fn a_starving_land_preempts_at_once_while_other_kinds_wait_preempt_after() {
    for (kind, configured, preempts_at_once) in [
        ("land", Some(3600), true),
        ("check", Some(3600), false),
        ("full", Some(3600), false),
        ("merge", Some(3600), false),
        // Left unconfigured on a machine without a pool, the wait is five minutes for
        // every kind but a land.
        ("land", None, true),
        ("check", None, false),
    ] {
        let temporary = TestDirectory::new(&format!("preempt-immediacy-{kind}"));
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        if let Some(seconds) = configured {
            // No row of another kind can have waited this long by the end of the test.
            write_broker_config(&state, json!({"preempt_after": seconds}));
        }
        let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
        let path = |name: &str| temporary.path().join(name);
        let _releases = ReleaseFiles(vec![
            path("holder-release"),
            path("starving-release"),
            path("later-release"),
        ]);
        if kind == "merge" {
            submit_ok(
                &state,
                &Submission {
                    run_id: "full-gate",
                    kind: "full",
                    repository: "repo-a",
                    checkout: &checkout,
                    command: touch_command(&path("gate-done")),
                    gate_run_id: None,
                },
            );
            wait_status(&state, "full-gate", "passed");
        }
        submit_check(
            &state,
            &checkout,
            "check-holder",
            "repo-a",
            attempt_command(&path("holder-starts"), &path("holder-release")),
            &[("cpu", 2)],
        );
        wait_status(&state, "check-holder", "running");
        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id: "starving-row",
                kind,
                repository: "repo-a",
                checkout: &checkout,
                command: attempt_command(&path("starving-starts"), &path("starving-release")),
                gate_run_id: (kind == "merge").then_some("full-gate"),
            },
            &[("cpu", 4)],
            Some("worktree-starving"),
        );
        assert_eq!(
            status(&state, "starving-row")["blocked_by"],
            json!(["resource:cpu"]),
            "starving kind {kind}"
        );
        submit_check(
            &state,
            &checkout,
            "check-later",
            "repo-b",
            attempt_command(&path("later-starts"), &path("later-release")),
            &[("cpu", 2)],
        );
        wait_status(&state, "check-later", "running");

        // The holder leaves: stopping the later check would now let the waiting row start.
        fs::write(path("holder-release"), "release").unwrap();
        wait_status(&state, "check-holder", "passed");
        if preempts_at_once {
            // A waiting land holds up every later landing in its repository, so it does
            // not wait `preempt_after`.
            wait_for(|| attempts_started(&path("starving-starts")) == 1);
            let requeued = status(&state, "check-later");
            assert_eq!(requeued["status"], "queued");
            assert_eq!(requeued["attempts"], 2);
            assert_eq!(requeued["preempted_by"], "starving-row");
            fs::write(path("starving-release"), "release").unwrap();
            wait_status(&state, "starving-row", "passed");
            wait_for(|| attempts_started(&path("later-starts")) == 2);
            fs::write(path("later-release"), "release").unwrap();
            wait_status(&state, "check-later", "passed");
        } else {
            thread::sleep(Duration::from_millis(750));
            let later = status(&state, "check-later");
            assert_eq!(later["status"], "running", "starving kind {kind}");
            assert_eq!(later["cancel_requested"], false, "starving kind {kind}");
            assert_eq!(later["attempts"], 1);
            let waiting = status(&state, "starving-row");
            assert_eq!(waiting["status"], "queued", "starving kind {kind}");
            assert_eq!(waiting["blocked_by"], json!(["resource:cpu"]));
            fs::write(path("later-release"), "release").unwrap();
            assert_eq!(wait_status(&state, "check-later", "passed")["attempts"], 1);
            wait_for(|| attempts_started(&path("starving-starts")) == 1);
            fs::write(path("starving-release"), "release").unwrap();
            wait_status(&state, "starving-row", "passed");
            assert_eq!(attempts_started(&path("later-starts")), 1);
        }
        assert!(broker.terminate().success());
    }
}

#[test]
fn lands_fulls_merges_and_opted_out_checks_are_never_preempted() {
    for later in ["full", "land", "merge", "check"] {
        let temporary = TestDirectory::new(&format!("preempt-exempt-{later}"));
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        // The starving check may preempt at once, so only the later row's exemption keeps
        // that row running.
        write_broker_config(&state, json!({"preempt_after": 0}));
        let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
        let path = |name: &str| temporary.path().join(name);
        let _releases = ReleaseFiles(vec![
            path("holder-release"),
            path("starving-release"),
            path("exempt-release"),
        ]);
        if later == "merge" {
            submit_ok(
                &state,
                &Submission {
                    run_id: "full-gate",
                    kind: "full",
                    repository: "repo-b",
                    checkout: &checkout,
                    command: touch_command(&path("gate-done")),
                    gate_run_id: None,
                },
            );
            wait_status(&state, "full-gate", "passed");
        }
        submit_check(
            &state,
            &checkout,
            "check-holder",
            "repo-a",
            attempt_command(&path("holder-starts"), &path("holder-release")),
            &[("cpu", 2)],
        );
        wait_status(&state, "check-holder", "running");
        submit_check(
            &state,
            &checkout,
            "check-starving",
            "repo-a",
            attempt_command(&path("starving-starts"), &path("starving-release")),
            &[("cpu", 4)],
        );
        // A later row of an exempt kind, or a check that opted out, takes the free CPUs.
        let exempt = Submission {
            run_id: "later-exempt",
            kind: later,
            repository: "repo-b",
            checkout: &checkout,
            command: attempt_command(&path("exempt-starts"), &path("exempt-release")),
            gate_run_id: (later == "merge").then_some("full-gate"),
        };
        let environment: &[(&str, &str)] = if later == "check" {
            &[("_AGCOORD_NO_PREEMPT", "1")]
        } else {
            &[]
        };
        assert_submitted(
            &exempt,
            submit_in_worktree(&state, &exempt, &[("cpu", 2)], environment, None),
        );
        wait_for(|| attempts_started(&path("exempt-starts")) == 1);
        // A running check keeps its submission so that it can be requeued; a row that is
        // never preempted keeps none.
        assert_eq!(
            retained_environments(&state),
            vec!["check-holder".to_owned()],
            "later kind {later}"
        );

        // The holder leaves: stopping the later row alone would let the starving check start
        // at once, but that row is never a victim, so the starving check keeps waiting.
        fs::write(path("holder-release"), "release").unwrap();
        wait_status(&state, "check-holder", "passed");
        thread::sleep(Duration::from_millis(750));
        let running = status(&state, "later-exempt");
        assert_eq!(running["status"], "running", "later kind {later}");
        assert_eq!(running["cancel_requested"], false, "later kind {later}");
        assert_eq!(running["attempts"], 1);
        assert_eq!(running["preempted_by"], Value::Null);
        let waiting = status(&state, "check-starving");
        assert_eq!(waiting["status"], "queued", "later kind {later}");
        assert_eq!(waiting["blocked_by"], json!(["resource:cpu"]));

        fs::write(path("exempt-release"), "release").unwrap();
        assert_eq!(wait_status(&state, "later-exempt", "passed")["attempts"], 1);
        wait_for(|| attempts_started(&path("starving-starts")) == 1);
        fs::write(path("starving-release"), "release").unwrap();
        wait_status(&state, "check-starving", "passed");
        assert_eq!(attempts_started(&path("exempt-starts")), 1);
        assert!(broker.terminate().success());
    }
}

#[test]
fn only_a_check_may_opt_out_of_preemption() {
    let temporary = TestDirectory::new("opt-out-validation");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    for (run_id, kind, value) in [("check-zero", "check", "0"), ("full-opted", "full", "1")] {
        let submission = Submission {
            run_id,
            kind,
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&temporary.path().join(run_id)),
            gate_run_id: None,
        };
        let refused =
            submit_with_environment(&state, &submission, &[("_AGCOORD_NO_PREEMPT", value)]);
        assert!(!refused.status.success(), "{run_id} was accepted");
        assert_eq!(
            serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
            "broker-submission-invalid"
        );
        assert!(!temporary.path().join(run_id).exists());
    }
    let snap = snapshot(&state).unwrap();
    assert_eq!(snap["queued"], json!([]));
    assert_eq!(snap["recent"], json!([]));
    let opted = Submission {
        run_id: "check-opted",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: touch_command(&temporary.path().join("check-opted")),
        gate_run_id: None,
    };
    assert_submitted(
        &opted,
        submit_with_environment(&state, &opted, &[("_AGCOORD_NO_PREEMPT", "1")]),
    );
    wait_status(&state, "check-opted", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn a_check_preempted_twice_is_never_preempted_again() {
    let temporary = TestDirectory::new("preempt-cap");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 0}));
    let mut broker = RunningBroker::start(
        &state,
        &[("jobs", 16), ("cpu", 4), ("gpu", 1), ("license", 1)],
    );
    let path = |name: &str| temporary.path().join(name);
    let names = [
        "hold-gpu",
        "hold-license",
        "hold-cpu",
        "first",
        "second",
        "third",
        "victim",
    ];
    let _releases = ReleaseFiles(
        names
            .iter()
            .map(|name| path(&format!("{name}-release")))
            .collect(),
    );
    let submit = |name: &str, resources: &[(&str, u64)]| {
        submit_check(
            &state,
            &checkout,
            name,
            "repo-a",
            attempt_command(
                &path(&format!("{name}-starts")),
                &path(&format!("{name}-release")),
            ),
            resources,
        );
    };
    let release = |name: &str| fs::write(path(&format!("{name}-release")), "release").unwrap();
    let started = |name: &str| attempts_started(&path(&format!("{name}-starts")));

    // Three older rows wait: all for CPUs, the second and third also for a resource a
    // holder keeps, which decides when each becomes the row that only lacks CPUs.
    submit("hold-gpu", &[("gpu", 1)]);
    submit("hold-license", &[("license", 1)]);
    submit("hold-cpu", &[("cpu", 2)]);
    for holder in ["hold-gpu", "hold-license", "hold-cpu"] {
        wait_status(&state, holder, "running");
    }
    submit("first", &[("cpu", 4)]);
    submit("second", &[("cpu", 4), ("gpu", 1)]);
    submit("third", &[("cpu", 4), ("license", 1)]);
    submit("victim", &[("cpu", 2)]);
    wait_for(|| started("victim") == 1);
    assert_eq!(
        status(&state, "first")["blocked_by"],
        json!(["resource:cpu"])
    );

    // First preemption: the first row only lacks the victim's CPUs.
    release("hold-cpu");
    wait_for(|| started("first") == 1);
    let once = status(&state, "victim");
    assert_eq!(once["status"], "queued");
    assert_eq!(once["attempts"], 2);
    assert_eq!(once["preempted_by"], "first");

    // The victim runs again while the second row still waits for the GPU as well.  It can
    // be requeued once more, so its submitted environment is kept again.
    release("first");
    wait_for(|| started("victim") == 2);
    assert!(retained_environments(&state).contains(&"victim".to_owned()));
    assert_eq!(
        status(&state, "second")["blocked_by"],
        json!(["resource:cpu", "resource:gpu"])
    );
    thread::sleep(Duration::from_millis(300));
    assert_eq!(status(&state, "victim")["cancel_requested"], false);

    // Second preemption: the GPU is free, so the second row only lacks the victim's CPUs.
    release("hold-gpu");
    wait_for(|| started("second") == 1);
    let twice = status(&state, "victim");
    assert_eq!(twice["status"], "queued");
    assert_eq!(twice["attempts"], 3);
    assert_eq!(twice["preempted_by"], "second");

    // The victim runs a third time.  The third row then only lacks its CPUs too, but a
    // check that was preempted twice is never stopped again, so the third row waits.
    release("second");
    wait_for(|| started("victim") == 3);
    // It will not return to the queue again, so nothing of its submission is kept.
    assert!(!retained_environments(&state).contains(&"victim".to_owned()));
    release("hold-license");
    wait_status(&state, "hold-license", "passed");
    assert_eq!(
        status(&state, "third")["blocked_by"],
        json!(["resource:cpu"])
    );
    thread::sleep(Duration::from_millis(750));
    let protected = status(&state, "victim");
    assert_eq!(protected["status"], "running");
    assert_eq!(protected["cancel_requested"], false);
    assert_eq!(protected["attempts"], 3);
    assert_eq!(status(&state, "third")["status"], "queued");
    assert_eq!(started("third"), 0);

    release("victim");
    let finished = wait_status(&state, "victim", "passed");
    assert_eq!(finished["attempts"], 3);
    assert_eq!(finished["preempted_by"], "second");
    wait_for(|| started("third") == 1);
    release("third");
    wait_status(&state, "third", "passed");
    assert_eq!(started("victim"), 3);
    for name in ["first", "second", "third"] {
        assert_eq!(started(name), 1);
    }
    assert!(broker.terminate().success());
}

#[test]
fn a_starving_row_overflows_when_a_pool_has_room_and_preempts_only_when_none_does() {
    let temporary = TestDirectory::new("overflow-before-preemption");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    // The pool runs one job at a time.  `preempt_after` equals the pool's wait threshold, so
    // a row may preempt no sooner than it could have overflowed.
    write_broker_config(
        &state,
        json!({
            "preempt_after": 2,
            "overflow_pools": [{
                "name": "elsewhere",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [executor],
                "wait_threshold": 2,
                "max_runtime": 60,
            }],
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("first-release"),
        path("second-release"),
        path("later-release"),
    ]);
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-holder", "running");
    for name in ["first", "second"] {
        let run_id = format!("check-{name}");
        submit_overflow_ok(
            &state,
            &Submission {
                run_id: &run_id,
                kind: "check",
                repository: "repo-a",
                checkout: &checkout,
                command: attempt_command(
                    &path(&format!("{name}-starts")),
                    &path(&format!("{name}-release")),
                ),
                gate_run_id: None,
            },
            &[("cpu", 4)],
        );
        assert_eq!(
            status(&state, &run_id)["blocked_by"],
            json!(["resource:cpu"])
        );
    }
    submit_check(
        &state,
        &checkout,
        "check-later",
        "repo-b",
        attempt_command(&path("later-starts"), &path("later-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-later", "running");

    // The holder leaves, so from now on stopping the later check would let the first
    // waiting row start here.  At the threshold the pool has room, so that row is placed
    // there instead and the later check keeps running.
    fs::write(path("holder-release"), "release").unwrap();
    let holder = wait_status(&state, "check-holder", "passed");
    wait_for(|| attempts_started(&path("first-starts")) == 1);
    let first = status(&state, "check-first");
    assert_eq!(first["status"], "running");
    assert_eq!(first["pool"], "elsewhere");
    assert!(
        holder["finished_at"].as_str().unwrap() < first["started_at"].as_str().unwrap(),
        "the first row was placed before preemption could have served it"
    );
    assert!(
        seconds_between(
            first["created_at"].as_str().unwrap(),
            first["started_at"].as_str().unwrap()
        ) > 1.9
    );

    // The pool is full now.  The second row cannot leave this machine, so it preempts the
    // later check and starts here.
    wait_for(|| attempts_started(&path("second-starts")) == 1);
    let second = status(&state, "check-second");
    assert_eq!(second["status"], "running");
    assert_eq!(second["pool"], Value::Null);
    let requeued = status(&state, "check-later");
    assert_eq!(requeued["status"], "queued");
    assert_eq!(requeued["attempts"], 2);
    assert_eq!(requeued["preempted_by"], "check-second");
    assert_eq!(attempts_started(&path("first-starts")), 1);
    // It could not preempt sooner than `preempt_after`.
    let requested_at = first_preemption_requested_at(&state, "check-later", "check-second");
    let waited = seconds_between(second["created_at"].as_str().unwrap(), &requested_at);
    assert!(waited > 1.99, "preempted after only {waited}s");
    let snap = snapshot(&state).unwrap();
    assert_eq!(snap["allocations"], json!({"cpu": 4, "jobs": 1}));
    assert_eq!(
        snap["overflow_pools"][0]["allocations"],
        json!({"cpu": 4, "jobs": 1})
    );

    for name in ["first", "second", "later"] {
        fs::write(path(&format!("{name}-release")), "release").unwrap();
    }
    for run_id in ["check-first", "check-second", "check-later"] {
        wait_status(&state, run_id, "passed");
    }
    assert_eq!(attempts_started(&path("later-starts")), 2);
    assert!(broker.terminate().success());
}

#[test]
fn a_row_waiting_for_its_worktree_barrier_never_overflows_around_it() {
    let temporary = TestDirectory::new("overflow-lane-blocked");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    write_overflow_config(
        &state,
        json!({
            "name": "elsewhere",
            "capacities": {"jobs": 2, "cpu": 4},
            "executor": [executor],
            "wait_threshold": 1,
            "max_runtime": 60,
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![path("land-release")]);
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "land-active",
            kind: "land",
            repository: "repo-a",
            checkout: &checkout,
            command: attempt_command(&path("land-starts"), &path("land-release")),
            gate_run_id: None,
        },
        &[("cpu", 4)],
        Some("worktree-landing"),
    );
    wait_for(|| attempts_started(&path("land-starts")) == 1);
    let lane_blocked = Submission {
        run_id: "check-lane-blocked",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: touch_command(&path("lane-blocked")),
        gate_run_id: None,
    };
    assert_submitted(
        &lane_blocked,
        submit_in_worktree(
            &state,
            &lane_blocked,
            &[("cpu", 1)],
            &[("_AGCOORD_OVERFLOW", "1")],
            Some("worktree-landing"),
        ),
    );
    // The pool has room and the threshold passes, but the row waits for the land in its
    // worktree as well as for capacity, so it stays on this machine's queue.
    thread::sleep(Duration::from_millis(2500));
    let waiting = status(&state, "check-lane-blocked");
    assert_eq!(waiting["status"], "queued");
    assert_eq!(waiting["pool"], Value::Null);
    assert_eq!(
        waiting["blocked_by"],
        json!(["repository:repo-a:barrier:land-active", "resource:cpu"])
    );
    assert!(!path("lane-blocked").exists());
    fs::write(path("land-release"), "release").unwrap();
    wait_status(&state, "land-active", "passed");
    assert_eq!(
        wait_status(&state, "check-lane-blocked", "passed")["pool"],
        Value::Null
    );
    assert!(broker.terminate().success());
}

#[test]
fn an_overflow_only_claim_never_preempts_local_work() {
    let temporary = TestDirectory::new("overflow-only-no-preemption");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    write_broker_config(
        &state,
        json!({
            "preempt_after": 0,
            "overflow_pools": [{
                "name": "elsewhere",
                "capacities": {"jobs": 4, "cpu": 8},
                "executor": [executor],
                "wait_threshold": 60,
                "max_runtime": 60,
            }],
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![path("later-release")]);
    let oversized = Submission {
        run_id: "check-oversized",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: touch_command(&path("oversized")),
        gate_run_id: None,
    };
    let refused = submit_with_resources(&state, &oversized, &[("cpu", 5)]);
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-resource-unavailable"
    );
    submit_overflow_ok(&state, &oversized, &[("cpu", 5)]);
    // The overflow-only row is older than every local row and lacks nothing but CPUs, yet
    // this machine could never run it, so it stops no later check to make room here.
    for run_id in ["check-a", "check-b"] {
        submit_check(
            &state,
            &checkout,
            run_id,
            "repo-b",
            attempt_command(&path(&format!("{run_id}-starts")), &path("later-release")),
            &[("cpu", 2)],
        );
        wait_status(&state, run_id, "running");
    }
    assert_eq!(
        status(&state, "check-oversized")["blocked_by"],
        json!(["resource:cpu"])
    );
    thread::sleep(Duration::from_millis(750));
    for run_id in ["check-a", "check-b"] {
        let later = status(&state, run_id);
        assert_eq!(later["status"], "running");
        assert_eq!(later["cancel_requested"], false);
        assert_eq!(later["attempts"], 1);
    }
    assert_eq!(status(&state, "check-oversized")["status"], "queued");
    json_output(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "check-oversized",
    ]);
    wait_status(&state, "check-oversized", "cancelled");
    fs::write(path("later-release"), "release").unwrap();
    for run_id in ["check-a", "check-b"] {
        wait_status(&state, run_id, "passed");
    }
    assert!(!path("oversized").exists());
    assert!(broker.terminate().success());
}

/// A check whose first attempt leaves a zombie in its process group: a child that already
/// exited and that only a holder outside the group can reap.  Stopping the group therefore
/// cannot empty it until `release` exists or this test process exits.  Every later attempt
/// exits at once.
fn lingering_group_command(starts: &Path, ready: &Path, release: &Path) -> Vec<String> {
    let script = with_test_alive(
        r#"
import os
import sys
import time

starts, ready, release = sys.argv[1:4]
with open(starts, "a", encoding="ascii") as stream:
    stream.write("started\n")
with open(starts, encoding="ascii") as stream:
    if len(stream.readlines()) > 1:
        raise SystemExit(0)
holder = os.fork()
if holder == 0:
    zombie = os.fork()
    if zombie == 0:
        os._exit(0)
    os.setpgid(0, 0)
    open(ready, "w", encoding="ascii").close()
    while not os.path.exists(release) and PYTHON_TEST_ALIVE:
        time.sleep(0.02)
    os.waitpid(zombie, 0)
    os._exit(0)
while PYTHON_TEST_ALIVE:
    time.sleep(0.05)
"#,
    );
    vec![
        "/usr/bin/python3".to_owned(),
        "-c".to_owned(),
        script.to_owned(),
        starts.to_str().unwrap().to_owned(),
        ready.to_str().unwrap().to_owned(),
        release.to_str().unwrap().to_owned(),
    ]
}

#[test]
fn a_victim_that_does_not_stop_keeps_its_claim_and_its_preemption_is_abandoned() {
    let temporary = TestDirectory::new("preempt-abandoned");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 0}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("starving-release"),
        path("group-release"),
    ]);
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-starving",
        "repo-a",
        attempt_command(&path("starving-starts"), &path("starving-release")),
        &[("cpu", 4)],
    );
    submit_check(
        &state,
        &checkout,
        "check-stuck",
        "repo-b",
        lingering_group_command(
            &path("stuck-starts"),
            &path("group-ready"),
            &path("group-release"),
        ),
        &[("cpu", 2)],
    );
    wait_for(|| path("group-ready").exists());

    // The holder leaves and the starving check asks the later one to stop.  Its command
    // dies, but its process group does not empty.
    fs::write(path("holder-release"), "release").unwrap();
    wait_status(&state, "check-holder", "passed");
    wait_for(|| status(&state, "check-stuck")["cancel_requested"] == true);
    // While the stop is awaited, a later row waits behind the starving check.
    submit_check(
        &state,
        &checkout,
        "check-latecomer",
        "repo-b",
        touch_command(&path("latecomer")),
        &[("cpu", 1)],
    );
    assert_eq!(
        status(&state, "check-latecomer")["blocked_by"],
        json!(["preemption:check-starving"])
    );

    // After the stop bound the preemption is abandoned and recorded as an incident.
    wait_for(|| {
        run_log(&state, "check-stuck").contains(
            "AGCoord: incident: check-stuck was still running 5 seconds after it was told to \
             stop for the preemption requested by check-starving",
        )
    });
    // The later row no longer waits behind the abandoned preemption.
    wait_status(&state, "check-latecomer", "passed");
    // The victim keeps its claim, and the starving check was never admitted into it.
    let stuck = status(&state, "check-stuck");
    assert_eq!(stuck["status"], "running");
    assert_eq!(stuck["cancel_requested"], true);
    assert_eq!(stuck["failure_reason"], "preempted");
    assert_eq!(stuck["attempts"], 1);
    assert_eq!(
        snapshot(&state).unwrap()["allocations"],
        json!({"cpu": 2, "jobs": 1})
    );
    let starving = status(&state, "check-starving");
    assert_eq!(starving["status"], "queued");
    assert_eq!(starving["blocked_by"], json!(["resource:cpu"]));
    assert_eq!(attempts_started(&path("starving-starts")), 0);

    // Once the group is really gone the victim is requeued like any preempted check, and
    // only then does the starving check start.
    fs::write(path("group-release"), "release").unwrap();
    wait_for(|| attempts_started(&path("starving-starts")) == 1);
    let requeued = status(&state, "check-stuck");
    assert_eq!(requeued["status"], "queued");
    assert_eq!(requeued["attempts"], 2);
    assert_eq!(requeued["preempted_by"], "check-starving");
    fs::write(path("starving-release"), "release").unwrap();
    wait_status(&state, "check-starving", "passed");
    let finished = wait_status(&state, "check-stuck", "passed");
    assert_eq!(finished["attempts"], 2);
    assert_eq!(attempts_started(&path("stuck-starts")), 2);
    let (exit, stderr) = broker.terminate_with_stderr();
    assert!(exit.success(), "{stderr}");
    assert!(
        stderr.contains("AGCoord: incident: check-stuck was still running 5 seconds after"),
        "{stderr}"
    );
}

#[test]
fn a_caller_cancellation_wins_over_a_preemption_that_is_still_stopping_the_row() {
    let temporary = TestDirectory::new("preempt-cancelled");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 0}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("starving-release"),
        path("victim-release"),
    ]);
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-starving",
        "repo-a",
        attempt_command(&path("starving-starts"), &path("starving-release")),
        &[("cpu", 4)],
    );
    submit_check(
        &state,
        &checkout,
        "check-victim",
        "repo-b",
        stubborn_attempt_command(&path("victim-starts"), &path("victim-release"), 0),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-victim", "running");
    fs::write(path("holder-release"), "release").unwrap();
    wait_status(&state, "check-holder", "passed");
    wait_for(|| status(&state, "check-victim")["failure_reason"] == "preempted");

    // The victim survives SIGTERM for the cancellation grace.  Its caller cancels it in
    // that window, so it ends cancelled instead of returning to the queue.
    let cancelling = json_output(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "check-victim",
    ]);
    assert_eq!(cancelling["status"], "running");
    assert_eq!(cancelling["cancel_requested"], true);
    assert_eq!(cancelling["failure_reason"], Value::Null);
    assert_eq!(cancelling["preempted_by"], Value::Null);
    let cancelled = wait_status(&state, "check-victim", "cancelled");
    assert_eq!(cancelled["exit_status"], 130);
    assert_eq!(cancelled["attempts"], 1);
    assert_eq!(cancelled["preempted_by"], Value::Null);
    assert!(!run_log(&state, "check-victim").contains("preempted by"));

    // Its capacity is free all the same, so the starving check starts.
    wait_for(|| attempts_started(&path("starving-starts")) == 1);
    fs::write(path("starving-release"), "release").unwrap();
    wait_status(&state, "check-starving", "passed");
    assert_eq!(attempts_started(&path("victim-starts")), 1);
    assert_eq!(status(&state, "check-victim")["status"], "cancelled");
    assert!(broker.terminate().success());
}

#[test]
fn a_replacement_owner_completes_a_requested_preemption() {
    let temporary = TestDirectory::new("preempt-replacement");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 0}));
    let capacities = [("jobs", 8), ("cpu", 4)];
    let mut crashing =
        start_crashing_broker_with_capacities(&state, &capacities, "preemption-request");
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("starving-release"),
        path("victim-release"),
    ]);
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-starving",
        "repo-a",
        attempt_command(&path("starving-starts"), &path("starving-release")),
        &[("cpu", 4)],
    );
    submit_check(
        &state,
        &checkout,
        "check-victim",
        "repo-b",
        attempt_command(&path("victim-starts"), &path("victim-release")),
        &[("cpu", 2)],
    );
    wait_for(|| attempts_started(&path("victim-starts")) == 1);

    // The owner dies right after it durably requested the stop and before it signalled
    // the victim, which therefore still runs.
    fs::write(path("holder-release"), "release").unwrap();
    assert_eq!(wait_for_broker_exit(&mut crashing).code(), Some(86));
    let database = Connection::open(state.join("queue.sqlite3")).unwrap();
    let (run_status, reason, worker_pid): (String, Option<String>, i64) = database
        .query_row(
            "SELECT status, failure_reason, worker_pid FROM runs WHERE run_id = 'check-victim'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    drop(database);
    assert_eq!(run_status, "running");
    assert_eq!(reason.as_deref(), Some("preempted"));
    assert!(process_state(u64::try_from(worker_pid).unwrap()).is_some());

    // A replacement starts only after the stop bound has passed since the request.  It
    // adopts the live victim, stops it, requeues it, and only then starts the starving
    // check: no command runs twice at once and nothing is lost.  The bound runs from the
    // stop the replacement delivers, so the preemption is not abandoned on the way.
    thread::sleep(STOP_BOUND + Duration::from_millis(500));
    let mut replacement = RunningBroker::start(&state, &capacities);
    wait_for(|| attempts_started(&path("starving-starts")) == 1);
    let requeued = status(&state, "check-victim");
    assert_eq!(requeued["status"], "queued");
    assert_eq!(requeued["attempts"], 2);
    assert_eq!(requeued["preempted_by"], "check-starving");
    let log = run_log(&state, "check-victim");
    assert!(
        log.contains("AGCoord: preempted by check-starving at "),
        "{log}"
    );
    assert!(!log.contains("incident"), "{log}");
    fs::write(path("starving-release"), "release").unwrap();
    wait_status(&state, "check-starving", "passed");
    wait_for(|| attempts_started(&path("victim-starts")) == 2);
    fs::write(path("victim-release"), "release").unwrap();
    let finished = wait_status(&state, "check-victim", "passed");
    assert_eq!(finished["attempts"], 2);
    assert_eq!(attempts_started(&path("starving-starts")), 1);
    let (exit, stderr) = replacement.terminate_with_stderr();
    assert!(exit.success(), "{stderr}");
    assert!(!stderr.contains("incident"), "{stderr}");
}

#[test]
fn a_preempted_check_under_a_cgroup_binding_is_reclaimed_and_prepared_again() {
    let temporary = TestDirectory::new("preempt-cgroup");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    write_broker_config(&state, cgroup_slot_config(&root));
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 8), ("cpu", 4), ("cgroup_slot", 8)],
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("starving-release"),
        path("victim-release"),
    ]);
    // Every row claims the bound resource, so each runs in its own coordinator-owned leaf.
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 2), ("cgroup_slot", 1)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-starving",
        "repo-a",
        attempt_command(&path("starving-starts"), &path("starving-release")),
        &[("cpu", 4), ("cgroup_slot", 1)],
    );
    submit_check(
        &state,
        &checkout,
        "check-victim",
        "repo-b",
        attempt_command(&path("victim-starts"), &path("victim-release")),
        &[("cpu", 2), ("cgroup_slot", 1)],
    );
    wait_for(|| attempts_started(&path("victim-starts")) == 1);
    assert_ne!(
        status(&state, "check-victim")["resource_receipt"]["events"],
        json!([]),
        "the first attempt runs under the enforced binding"
    );

    // The holder leaves and the starving check preempts.  The victim's leaf is killed and
    // removed like a cancelled job's, and the row waits again with a fresh receipt.
    fs::write(path("holder-release"), "release").unwrap();
    wait_status(&state, "check-holder", "passed");
    wait_for(|| attempts_started(&path("starving-starts")) == 1);
    let requeued = status(&state, "check-victim");
    assert_eq!(requeued["status"], "queued");
    assert_eq!(requeued["attempts"], 2);
    assert_eq!(requeued["preempted_by"], "check-starving");
    assert_eq!(
        requeued["resource_receipt"],
        json!({
            "requested": {"cgroup_slot": 1, "cpu": 2, "jobs": 1},
            "applied": {},
            "peak": {},
            "events": [],
        })
    );

    // Its next attempt is prepared and enforced again from nothing, and its receipt
    // describes that attempt alone.
    fs::write(path("starving-release"), "release").unwrap();
    wait_status(&state, "check-starving", "passed");
    wait_for(|| attempts_started(&path("victim-starts")) == 2);
    fs::write(path("victim-release"), "release").unwrap();
    let finished = wait_status(&state, "check-victim", "passed");
    assert_eq!(finished["attempts"], 2);
    let codes: Vec<_> = finished["resource_receipt"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|event| event["code"].as_str())
        .collect();
    assert!(codes.contains(&"cleaned"), "{codes:?}");
    assert!(!codes.contains(&"cancelled"), "{codes:?}");
    // No leaf of either attempt is left behind.
    assert!(fs::read_dir(&root).unwrap().next().is_none());
    assert!(broker.terminate().success());
}

#[test]
fn a_victim_whose_leaf_is_not_reclaimed_ends_interrupted_with_its_receipt() {
    let temporary = TestDirectory::new("preempt-unreclaimed");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    write_broker_config(&state, cgroup_slot_config(&root));
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 8), ("cpu", 4), ("cgroup_slot", 8)],
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("starving-release"),
        path("victim-release"),
    ]);
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-starving",
        "repo-a",
        attempt_command(&path("starving-starts"), &path("starving-release")),
        &[("cpu", 4)],
    );
    // Only the victim claims the bound resource, so its leaf is the only one.
    submit_check(
        &state,
        &checkout,
        "check-victim",
        "repo-b",
        attempt_command(&path("victim-starts"), &path("victim-release")),
        &[("cpu", 2), ("cgroup_slot", 1)],
    );
    wait_for(|| attempts_started(&path("victim-starts")) == 1);
    // The victim's leaf gains a child group that still holds a process, so once the attempt is
    // stopped the leaf is still populated and cannot be removed.
    let leaf = only_cgroup_leaf(&root);
    let nested = leaf.join("nested");
    fixture_child_cgroup(&nested);
    fs::write(nested.join(FIXTURE_HELD), "").unwrap();

    // The starving check preempts the victim.  Its processes are gone, but what the
    // attempt held is not reclaimed, so it is not run again: it ends interrupted, and its
    // receipt still says what failed.
    fs::write(path("holder-release"), "release").unwrap();
    wait_status(&state, "check-holder", "passed");
    let ended = wait_status(&state, "check-victim", "interrupted");
    assert_eq!(ended["exit_status"], 125);
    assert_eq!(ended["failure_reason"], "preemption-reclaim-failed");
    assert_eq!(ended["attempts"], 1);
    assert_eq!(ended["preempted_by"], "check-starving");
    let events = ended["resource_receipt"]["events"].as_array().unwrap();
    assert!(
        events.iter().any(|event| event["stage"] == "cleanup"
            && event["status"] == "failed"
            && event["code"] == "leaf-populated"),
        "{events:?}"
    );
    let log = run_log(&state, "check-victim");
    assert!(
        log.contains("AGCoord: preempted by check-starving at ",)
            && log.contains(
                ", attempt 1; not requeued, because the resources of that attempt were not \
             reclaimed cleanly (preemption-reclaim-failed)"
            ),
        "{log}"
    );
    assert!(!log.contains("requeued at its original position"), "{log}");
    // The refused leaf is left in place rather than removed as if it were clean.
    assert!(leaf.join("nested").is_dir());
    assert!(!retained_environments(&state).contains(&"check-victim".to_owned()));

    // The starving check runs; the victim never does again.
    wait_for(|| attempts_started(&path("starving-starts")) == 1);
    fs::write(path("starving-release"), "release").unwrap();
    wait_status(&state, "check-starving", "passed");
    assert_eq!(attempts_started(&path("victim-starts")), 1);
    assert_eq!(status(&state, "check-victim")["status"], "interrupted");
    assert!(broker.terminate().success());
}

/// A file that keeps a fixture leaf populated, as a process that no kill can end would,
/// until the test removes it.
const FIXTURE_HELD: &str = ".agcoord-fixture-held";

#[test]
fn a_victim_whose_leaf_empties_after_its_cancel_gave_up_is_requeued() {
    let temporary = TestDirectory::new("preempt-late-empty");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    write_broker_config(&state, cgroup_slot_config(&root));
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 8), ("cpu", 4), ("cgroup_slot", 8)],
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("starving-release"),
        path("victim-release"),
    ]);
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-starving",
        "repo-a",
        attempt_command(&path("starving-starts"), &path("starving-release")),
        &[("cpu", 4)],
    );
    submit_check(
        &state,
        &checkout,
        "check-victim",
        "repo-b",
        attempt_command(&path("victim-starts"), &path("victim-release")),
        &[("cpu", 2), ("cgroup_slot", 1)],
    );
    wait_for(|| attempts_started(&path("victim-starts")) == 1);
    // The victim's leaf stays populated after its own processes are gone, as if it held a
    // process that no kill can end.
    let leaf = only_cgroup_leaf(&root);
    fs::write(leaf.join(FIXTURE_HELD), "").unwrap();

    // The starving check preempts the victim.  The cancel kills the victim's processes but
    // gives up waiting for the leaf to empty.
    fs::write(path("holder-release"), "release").unwrap();
    wait_status(&state, "check-holder", "passed");
    wait_for(|| {
        status(&state, "check-victim")["resource_receipt"]["events"]
            .as_array()
            .is_some_and(|events| {
                events
                    .iter()
                    .any(|event| event["stage"] == "cancel" && event["status"] == "failed")
            })
    });
    // Then the leaf empties, while the broker still waits for it to finish the attempt.
    fs::remove_file(leaf.join(FIXTURE_HELD)).unwrap();

    // The attempt ended clean, so the victim is requeued like any other; the cancel that
    // gave up is recorded as an incident.
    wait_for(|| attempts_started(&path("starving-starts")) == 1);
    let requeued = status(&state, "check-victim");
    assert_eq!(requeued["status"], "queued");
    assert_eq!(requeued["attempts"], 2);
    assert_eq!(requeued["preempted_by"], "check-starving");
    assert_eq!(requeued["resource_receipt"]["events"], json!([]));
    let log = run_log(&state, "check-victim");
    assert!(
        log.contains(
            "AGCoord: incident: the cancel of check-victim for the preemption requested by \
             check-starving failed (cgroup-v2 cgroup_slot: leaf-populated); the attempt was \
             reclaimed cleanly afterwards, so check-victim is requeued"
        ),
        "{log}"
    );
    assert!(
        log.contains("AGCoord: preempted by check-starving at "),
        "{log}"
    );
    assert!(!leaf.exists());

    fs::write(path("starving-release"), "release").unwrap();
    wait_status(&state, "check-starving", "passed");
    wait_for(|| attempts_started(&path("victim-starts")) == 2);
    fs::write(path("victim-release"), "release").unwrap();
    assert_eq!(wait_status(&state, "check-victim", "passed")["attempts"], 2);
    assert!(fs::read_dir(&root).unwrap().next().is_none());
    let (exit, stderr) = broker.terminate_with_stderr();
    assert!(exit.success(), "{stderr}");
    assert!(
        stderr.contains("AGCoord: incident: the cancel of check-victim"),
        "{stderr}"
    );
}

#[test]
fn a_later_row_that_would_take_what_the_starving_row_needs_waits_while_victims_stop() {
    for later in ["full", "check"] {
        let temporary = TestDirectory::new(&format!("preempt-hold-{later}"));
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        write_broker_config(&state, json!({"preempt_after": 0}));
        // The broker pauses right after it requests the preemption, so the later row is
        // submitted while the victim certainly still holds its claim.
        let mut broker = RunningBroker::start_with_options(
            &state,
            &[("jobs", 8), ("cpu", 4), ("memory", 8)],
            &["--stop-after", "preemption-request"],
        );
        let path = |name: &str| temporary.path().join(name);
        let _releases = ReleaseFiles(vec![
            path("holder-release"),
            path("starving-release"),
            path("victim-release"),
            path("later-release"),
        ]);
        submit_check(
            &state,
            &checkout,
            "check-holder",
            "repo-a",
            attempt_command(&path("holder-starts"), &path("holder-release")),
            &[("cpu", 2)],
        );
        wait_status(&state, "check-holder", "running");
        // The starving check needs memory too, but only CPUs are short.
        submit_check(
            &state,
            &checkout,
            "check-starving",
            "repo-a",
            attempt_command(&path("starving-starts"), &path("starving-release")),
            &[("cpu", 4), ("memory", 4)],
        );
        assert_eq!(
            status(&state, "check-starving")["blocked_by"],
            json!(["resource:cpu"])
        );
        // The victim survives SIGTERM for the cancellation grace, so it is slow to stop.
        submit_check(
            &state,
            &checkout,
            "check-victim",
            "repo-b",
            stubborn_attempt_command(&path("victim-starts"), &path("victim-release"), 0),
            &[("cpu", 2)],
        );
        wait_for(|| attempts_started(&path("victim-starts")) == 1);
        fs::write(path("holder-release"), "release").unwrap();
        wait_for(|| process_state(u64::from(broker.pid())).as_deref() == Some("T"));
        assert_eq!(status(&state, "check-victim")["cancel_requested"], true);

        // While the victim stops, a later row that claims no CPU but memory the starving
        // check will need waits: admitting it would leave the starving check unable to fit
        // once the victim is gone.
        let submission = Submission {
            run_id: "later-memory",
            kind: later,
            repository: "repo-c",
            checkout: &checkout,
            command: attempt_command(&path("later-starts"), &path("later-release")),
            gate_run_id: None,
        };
        submit_ok_in_worktree(&state, &submission, &[("memory", 6)], None);
        let held = status(&state, "later-memory");
        assert_eq!(held["status"], "queued", "later kind {later}");
        assert_eq!(
            held["blocked_by"],
            json!(["preemption:check-starving"]),
            "later kind {later}"
        );
        signal_process(broker.pid(), "-CONT");

        // The victim is stopped once, and the starving check starts with the memory free.
        wait_for(|| attempts_started(&path("starving-starts")) == 1);
        let requeued = status(&state, "check-victim");
        assert_eq!(requeued["status"], "queued");
        assert_eq!(requeued["attempts"], 2);
        // The later row never ran beside the starving check's victim or before that check.
        let waiting = status(&state, "later-memory");
        assert_eq!(waiting["status"], "queued", "later kind {later}");
        assert_eq!(waiting["blocked_by"], json!(["resource:memory"]));
        assert_eq!(waiting["cancel_requested"], false);
        assert_eq!(attempts_started(&path("later-starts")), 0);

        // Both start once the starving check ends; nothing was stopped twice.
        fs::write(path("starving-release"), "release").unwrap();
        wait_status(&state, "check-starving", "passed");
        assert_eq!(wait_status(&state, "check-victim", "passed")["attempts"], 2);
        wait_for(|| attempts_started(&path("later-starts")) == 1);
        fs::write(path("later-release"), "release").unwrap();
        let finished = wait_status(&state, "later-memory", "passed");
        assert_eq!(finished["attempts"], 1, "later kind {later}");
        assert_eq!(finished["preempted_by"], Value::Null);
        assert_eq!(attempts_started(&path("victim-starts")), 2);
        assert_eq!(attempts_started(&path("starving-starts")), 1);
        assert!(broker.terminate().success());
    }
}

#[test]
fn a_victim_that_ends_before_its_stop_is_delivered_keeps_only_a_passing_verdict() {
    for exit in [0_u8, 3] {
        let temporary = TestDirectory::new(&format!("preempt-ended-first-{exit}"));
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        write_broker_config(&state, json!({"preempt_after": 0}));
        // The broker stops itself right after it durably requests a preemption, before it
        // delivers anything to the victim.
        let mut broker = RunningBroker::start_with_options(
            &state,
            &[("jobs", 8), ("cpu", 4)],
            &["--stop-after", "preemption-request"],
        );
        let path = |name: &str| temporary.path().join(name);
        let _releases = ReleaseFiles(vec![
            path("holder-release"),
            path("starving-release"),
            path("victim-release"),
        ]);
        submit_check(
            &state,
            &checkout,
            "check-holder",
            "repo-a",
            attempt_command(&path("holder-starts"), &path("holder-release")),
            &[("cpu", 2)],
        );
        wait_status(&state, "check-holder", "running");
        submit_check(
            &state,
            &checkout,
            "check-starving",
            "repo-a",
            attempt_command(&path("starving-starts"), &path("starving-release")),
            &[("cpu", 4)],
        );
        submit_check(
            &state,
            &checkout,
            "check-victim",
            "repo-b",
            verdict_command(&path("victim-starts"), &path("victim-release"), exit),
            &[("cpu", 2)],
        );
        // The worker's identity is committed after the row starts running, so wait for it.
        wait_for(|| {
            attempts_started(&path("victim-starts")) == 1
                && status(&state, "check-victim")["worker_pid"].is_number()
        });
        let worker_pid = status(&state, "check-victim")["worker_pid"]
            .as_u64()
            .unwrap();

        // The holder leaves, the starving check asks the victim to stop, and the owner
        // pauses.
        fs::write(path("holder-release"), "release").unwrap();
        wait_for(|| process_state(u64::from(broker.pid())).as_deref() == Some("T"));
        let requested = status(&state, "check-victim");
        assert_eq!(requested["status"], "running");
        assert_eq!(requested["failure_reason"], "preempted");
        assert_eq!(requested["preempted_by"], "check-starving");

        // Meanwhile the victim finishes on its own.
        fs::write(path("victim-release"), "release").unwrap();
        wait_for(|| process_state(worker_pid).is_none_or(|state| state == "Z"));
        signal_process(broker.pid(), "-CONT");

        if exit == 0 {
            // It passed before anything was stopped, so it is not run again.
            let finished = wait_status(&state, "check-victim", "passed");
            assert_eq!(finished["exit_status"], 0);
            assert_eq!(finished["failure_reason"], Value::Null);
            assert_eq!(finished["cancel_requested"], false);
            assert_eq!(finished["attempts"], 1);
            assert_eq!(finished["preempted_by"], Value::Null);
            assert!(!run_log(&state, "check-victim").contains("preempted by"));
        } else {
            // A failure may have been caused by the requested stop itself, so it is not
            // kept: the check is requeued like any other victim.
            wait_for(|| attempts_started(&path("starving-starts")) == 1);
            let requeued = status(&state, "check-victim");
            assert_eq!(requeued["status"], "queued");
            assert_eq!(requeued["attempts"], 2);
            assert_eq!(requeued["preempted_by"], "check-starving");
            assert!(
                run_log(&state, "check-victim")
                    .contains("AGCoord: preempted by check-starving at ")
            );
        }
        // The capacity it held reaches the starving check.
        wait_for(|| attempts_started(&path("starving-starts")) == 1);
        fs::write(path("starving-release"), "release").unwrap();
        wait_status(&state, "check-starving", "passed");
        if exit != 0 {
            let finished = wait_status(&state, "check-victim", "failed");
            assert_eq!(finished["exit_status"], i64::from(exit));
            assert_eq!(finished["attempts"], 2);
        }
        assert_eq!(
            attempts_started(&path("victim-starts")),
            if exit == 0 { 1 } else { 2 }
        );
        assert!(retained_environments(&state).is_empty());
        assert!(broker.terminate().success());
    }
}

#[test]
fn a_requeued_check_waits_preempt_after_again_before_it_preempts() {
    let temporary = TestDirectory::new("preempt-requeued-clock");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let preempt_after = 6.0;
    write_broker_config(&state, json!({"preempt_after": preempt_after}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4), ("gpu", 4)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("holder-release"),
        path("starving-release"),
        path("victim-release"),
        path("later-release"),
    ]);
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 2)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-starving",
        "repo-a",
        attempt_command(&path("starving-starts"), &path("starving-release")),
        &[("cpu", 4)],
    );
    submit_check(
        &state,
        &checkout,
        "check-victim",
        "repo-b",
        attempt_command(&path("victim-starts"), &path("victim-release")),
        &[("cpu", 2), ("gpu", 2)],
    );
    wait_for(|| attempts_started(&path("victim-starts")) == 1);
    // Every row here was submitted longer than `preempt_after` ago before the holder leaves.
    thread::sleep(Duration::from_secs_f64(preempt_after + 0.2));

    // The starving check preempts the victim and starts.
    fs::write(path("holder-release"), "release").unwrap();
    wait_status(&state, "check-holder", "passed");
    wait_for(|| attempts_started(&path("starving-starts")) == 1);
    let requeued = status(&state, "check-victim");
    assert_eq!(requeued["status"], "queued");
    assert_eq!(requeued["attempts"], 2);
    assert_eq!(requeued["preempted_by"], "check-starving");

    // A later check that needs only GPUs takes three of the four.  Once the starving check
    // ends, the victim lacks only the GPU that check holds, and stopping it would let the
    // victim start.
    submit_check(
        &state,
        &checkout,
        "check-later",
        "repo-c",
        attempt_command(&path("later-starts"), &path("later-release")),
        &[("gpu", 3)],
    );
    wait_for(|| attempts_started(&path("later-starts")) == 1);
    fs::write(path("starving-release"), "release").unwrap();
    wait_status(&state, "check-starving", "passed");
    assert_eq!(
        status(&state, "check-victim")["blocked_by"],
        json!(["resource:gpu"])
    );

    // The victim was submitted long ago, but it entered the queue again only now, so it
    // waits `preempt_after` once more instead of stopping the later check at once.
    thread::sleep(Duration::from_millis(500));
    let spared = status(&state, "check-later");
    assert_eq!(spared["status"], "running");
    assert_eq!(spared["cancel_requested"], false);
    assert_eq!(spared["attempts"], 1);
    wait_for(|| attempts_started(&path("victim-starts")) == 2);
    let stopped = status(&state, "check-later");
    assert_eq!(stopped["status"], "queued");
    assert_eq!(stopped["attempts"], 2);
    assert_eq!(stopped["preempted_by"], "check-victim");
    let requeued_at = first_preemption_requested_at(&state, "check-victim", "check-starving");
    let preempted_at = first_preemption_requested_at(&state, "check-later", "check-victim");
    let waited = seconds_between(&requeued_at, &preempted_at);
    assert!(
        waited > preempt_after - 0.01,
        "preempted {waited}s after it was requeued"
    );

    fs::write(path("victim-release"), "release").unwrap();
    assert_eq!(wait_status(&state, "check-victim", "passed")["attempts"], 2);
    wait_for(|| attempts_started(&path("later-starts")) == 2);
    fs::write(path("later-release"), "release").unwrap();
    assert_eq!(wait_status(&state, "check-later", "passed")["attempts"], 2);
    assert!(broker.terminate().success());
}

#[test]
fn a_wide_check_waits_behind_back_to_back_fulls_and_nothing_is_reserved_for_it() {
    let temporary = TestDirectory::new("preempt-starvation-gap");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    // The wide check may preempt at once, so only the fulls' exemption keeps it waiting.
    write_broker_config(&state, json!({"preempt_after": 0}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
    let path = |name: &str| temporary.path().join(name);
    let fulls = ["full-1", "full-2", "full-3", "full-4"];
    let mut releases: Vec<_> = fulls
        .iter()
        .map(|run_id| path(&format!("{run_id}-release")))
        .collect();
    releases.push(path("wide-release"));
    let _releases = ReleaseFiles(releases);
    let submit_full = |index: usize| {
        let run_id = fulls[index];
        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id,
                kind: "full",
                repository: &format!("repo-full-{index}"),
                checkout: &checkout,
                command: attempt_command(
                    &path(&format!("{run_id}-starts")),
                    &path(&format!("{run_id}-release")),
                ),
                gate_run_id: None,
            },
            &[("cpu", 2)],
            None,
        );
        wait_for(|| attempts_started(&path(&format!("{run_id}-starts"))) == 1);
    };
    let assert_waiting_on_capacity_alone = || {
        let wide = status(&state, "check-wide");
        assert_eq!(wide["status"], "queued");
        assert_eq!(wide["blocked_by"], json!(["resource:cpu"]));
        assert_eq!(wide["attempts"], 1);
    };

    submit_full(0);
    submit_check(
        &state,
        &checkout,
        "check-wide",
        "repo-a",
        attempt_command(&path("wide-starts"), &path("wide-release")),
        &[("cpu", 4)],
    );
    assert_waiting_on_capacity_alone();
    // Each later full fits beside the running one and starts first fit, so all four CPUs
    // are never free at once.  The wide check lacks only capacity, may preempt at once, and
    // keeps waiting: a full is never a victim, and nothing is held back for the wide check.
    for index in 1..fulls.len() {
        submit_full(index);
        assert_waiting_on_capacity_alone();
        fs::write(path(&format!("{}-release", fulls[index - 1])), "release").unwrap();
        wait_status(&state, fulls[index - 1], "passed");
        thread::sleep(Duration::from_millis(300));
        assert_waiting_on_capacity_alone();
        let running = status(&state, fulls[index]);
        assert_eq!(running["status"], "running");
        assert_eq!(running["cancel_requested"], false);
        assert_eq!(running["attempts"], 1);
    }
    assert_eq!(attempts_started(&path("wide-starts")), 0);

    // Once no full starts any more, the wide check runs.
    fs::write(
        path(&format!("{}-release", fulls[fulls.len() - 1])),
        "release",
    )
    .unwrap();
    wait_for(|| attempts_started(&path("wide-starts")) == 1);
    fs::write(path("wide-release"), "release").unwrap();
    wait_status(&state, "check-wide", "passed");
    for run_id in fulls {
        assert_eq!(status(&state, run_id)["attempts"], 1);
    }
    assert!(broker.terminate().success());
}

#[test]
fn a_starting_owner_drops_kept_environments_and_stops_of_rows_that_are_not_running() {
    let temporary = TestDirectory::new("preempt-recovery");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1), ("cpu", 4)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![path("holder-release")]);
    for run_id in ["check-preempted", "check-plain"] {
        submit_check(
            &state,
            &checkout,
            run_id,
            "repo-a",
            touch_command(&path(run_id)),
            &[("cpu", 1)],
        );
        wait_status(&state, run_id, "passed");
    }
    // One queued row waits behind a running one when the owner stops.
    submit_check(
        &state,
        &checkout,
        "check-holder",
        "repo-a",
        attempt_command(&path("holder-starts"), &path("holder-release")),
        &[("cpu", 1)],
    );
    wait_status(&state, "check-holder", "running");
    submit_check(
        &state,
        &checkout,
        "check-queued",
        "repo-a",
        touch_command(&path("check-queued")),
        &[("cpu", 1)],
    );
    // While it runs, the holder's submission is kept so that it could be requeued.
    assert_eq!(
        retained_environments(&state),
        vec!["check-holder".to_owned()]
    );
    // Stopping lets the holder finish and leaves the queued row for the next owner.
    broker.signal_terminate();
    thread::sleep(Duration::from_millis(300));
    fs::write(path("holder-release"), "release").unwrap();
    assert!(broker.wait().success());
    assert_eq!(status(&state, "check-holder")["status"], "passed");
    assert_eq!(status(&state, "check-queued")["status"], "queued");
    assert!(retained_environments(&state).is_empty());

    // An earlier owner left records behind that do not match the rows: kept environments
    // and requested stops of rows that are not running, and a record of a row that is gone.
    let database = Connection::open(state.join("queue.sqlite3")).unwrap();
    for (run_id, attempts, preempted_by) in [
        ("check-preempted", 2, Some("check-elsewhere")),
        ("check-plain", 1, None),
        ("check-queued", 2, Some("check-elsewhere")),
        ("check-forgotten", 1, None),
    ] {
        database
            .execute(
                "INSERT INTO run_preemptions
                    (run_id, attempts, preempted_by, queued_at, stopping_for,
                     stop_requested_at, abandoned, environment_json)
                 VALUES (?1, ?2, ?3, '2026-01-01T00:00:00.000Z', 'check-other',
                         '2026-01-01T00:00:00.000Z', 1, '{\"SECRET\":\"1\"}')",
                params![run_id, attempts, preempted_by],
            )
            .unwrap();
    }
    drop(database);

    let mut replacement = RunningBroker::start(&state, &[("jobs", 1), ("cpu", 4)]);
    let database = Connection::open(state.join("queue.sqlite3")).unwrap();
    let record = |run_id: &str| {
        database
            .query_row(
                "SELECT attempts, preempted_by, stopping_for, stop_requested_at, abandoned,
                        environment_json
                 FROM run_preemptions WHERE run_id = ?1",
                params![run_id],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, Option<String>>(1)?,
                        row.get::<_, Option<String>>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, i64>(4)?,
                        row.get::<_, Option<String>>(5)?,
                    ))
                },
            )
            .optional()
            .unwrap()
    };
    // Nothing of a submission is kept for a row that is not running, and no stop is in
    // flight for it; what a row reports about its attempts stays.
    let preempted_record = Some((2, Some("check-elsewhere".to_owned()), None, None, 0, None));
    assert_eq!(record("check-preempted"), preempted_record);
    assert_eq!(record("check-plain"), None);
    assert_eq!(record("check-forgotten"), None);
    assert_eq!(status(&state, "check-preempted")["attempts"], 2);
    assert_eq!(
        status(&state, "check-preempted")["preempted_by"],
        "check-elsewhere"
    );
    // The queued row, which the new owner may admit at once, runs normally, and once it has
    // ended nothing of any submission is kept.
    wait_status(&state, "check-queued", "passed");
    assert!(retained_environments(&state).is_empty());
    drop(database);
    assert!(replacement.terminate().success());
}

#[test]
fn an_eligible_row_overflows_to_a_pool_after_its_wait_threshold() {
    let temporary = TestDirectory::new("overflow-placement");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    write_overflow_config(
        &state,
        json!({
            "name": "elsewhere",
            "capacities": {"jobs": 2, "cpu": 4},
            "executor": [executor.to_str().unwrap(), "--flag"],
            "wait_threshold": 1,
            "max_runtime": 60,
            "budget": {"cpu_hours_per_day": 1, "rollover_utc": "06:00"},
            "cpu_hour_price": 0.5,
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    let first_entered = temporary.path().join("first-entered");
    let first_release = temporary.path().join("first-release");
    let over_entered = temporary.path().join("over-entered");
    let over_release = temporary.path().join("over-release");
    let local = temporary.path().join("local");

    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "check-first",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&first_entered, &first_release, None),
            gate_run_id: None,
        },
        &[("cpu", 1)],
        None,
    );
    wait_for(|| first_entered.exists());
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "check-local",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&local),
            gate_run_id: None,
        },
        &[("cpu", 1)],
        None,
    );

    // A claim this machine can never hold is refused unless the submitter allowed
    // overflow and a pool offers it.
    let wide = Submission {
        run_id: "check-over",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&over_entered, &over_release, None),
        gate_run_id: None,
    };
    let refused = submit_with_resources(&state, &wide, &[("cpu", 2)]);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("broker-resource-unavailable"));
    let unoffered = submit_in_worktree(
        &state,
        &wide,
        &[("cpu", 5)],
        &[("_AGCOORD_OVERFLOW", "1")],
        None,
    );
    assert!(!unoffered.status.success());

    submit_overflow_ok(&state, &wide, &[("cpu", 2)]);
    // The row waits locally until the pool's threshold has passed.
    let waiting = status(&state, "check-over");
    assert_eq!(waiting["status"], "queued");
    assert_eq!(waiting["pool"], Value::Null);
    assert_eq!(waiting["blocked_by"], json!(["resource:cpu"]));

    wait_for(|| over_entered.exists());
    let placed = status(&state, "check-over");
    assert_eq!(placed["status"], "running");
    assert_eq!(placed["pool"], "elsewhere");
    let seen = fs::read_to_string(executor.with_extension("seen")).unwrap();
    let seen: Vec<_> = seen.lines().collect();
    // The pool's runtime, and its start wait, by default the runtime when that is shorter.
    assert_eq!(
        &seen[..6],
        [
            "elsewhere",
            "60",
            "60",
            "{\"cpu\":2,\"jobs\":1}",
            "--flag",
            "--"
        ]
    );
    assert_eq!(seen[6], "/bin/sh");

    // The pool holds the placed claim; this machine's allocations and the row that did
    // not allow overflow are unaffected.
    let snap = snapshot(&state).unwrap();
    assert_eq!(snap["allocations"], json!({"cpu": 1, "jobs": 1}));
    assert_eq!(
        snap["available_filters"]["pools"],
        json!(["elsewhere", "local"])
    );
    let filtered = |pool: &str| {
        let result = run(&[
            "snapshot",
            "--state-dir",
            state_argument(&state),
            "--pool",
            pool,
        ]);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        serde_json::from_slice::<Value>(&result.stdout).unwrap()
    };
    let remote = filtered("elsewhere");
    assert_eq!(remote["active"][0]["run_id"], "check-over");
    assert_eq!(remote["queued"], json!([]));
    assert_eq!(
        remote["available_filters"]["pools"],
        json!(["elsewhere", "local"])
    );
    let missing = filtered("unknown");
    assert_eq!(missing["active"], json!([]));
    assert_eq!(missing["queued"], json!([]));
    assert_eq!(missing["recent"], json!([]));
    let local_snap = filtered("local");
    assert_eq!(local_snap["active"][0]["run_id"], "check-first");
    assert_eq!(local_snap["queued"][0]["run_id"], "check-local");
    assert_eq!(
        local_snap["available_filters"]["pools"],
        json!(["elsewhere", "local"])
    );
    let pool = &snap["overflow_pools"][0];
    assert_eq!(pool["name"], "elsewhere");
    assert_eq!(pool["allocations"], json!({"cpu": 2, "jobs": 1}));
    assert_eq!(pool["budget"]["rollover_utc"], "06:00");
    assert_eq!(pool["cpu_hour_price"], 0.5);
    // Two CPUs for the 60-second start wait plus the 60-second runtime are reserved while
    // the run is live.
    let reserved = pool["budget"]["used_cpu_hours"].as_f64().unwrap();
    assert!((reserved - 240.0 / 3600.0).abs() < 1e-9, "{reserved}");
    let local_row = status(&state, "check-local");
    assert_eq!(local_row["status"], "queued");
    assert_eq!(local_row["blocked_by"], json!(["resource:cpu"]));

    fs::write(&over_release, "release").unwrap();
    let finished = wait_status(&state, "check-over", "passed");
    assert_eq!(finished["pool"], "elsewhere");
    assert_eq!(
        finished["resource_receipt"]["events"],
        json!([]),
        "admission-only claims record no enforcement"
    );
    let snap = snapshot(&state).unwrap();
    assert_eq!(filtered("elsewhere")["recent"][0]["run_id"], "check-over");
    assert_eq!(filtered("local")["recent"], json!([]));
    let pool = &snap["overflow_pools"][0];
    assert_eq!(pool["allocations"], json!({"cpu": 0, "jobs": 0}));
    // The unused part of the reservation is returned when the run ends.
    let settled = pool["budget"]["used_cpu_hours"].as_f64().unwrap();
    assert!(settled > 0.0 && settled < reserved, "{settled}");

    fs::write(&first_release, "release").unwrap();
    let local_row = wait_status(&state, "check-local", "passed");
    assert_eq!(local_row["pool"], Value::Null);
    assert!(local.exists());
    assert!(broker.terminate().success());
}

#[test]
fn an_overflow_budget_bounds_concurrent_reservations() {
    let temporary = TestDirectory::new("overflow-budget");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    // Each two-CPU row reserves 4/3 CPU-hours for its 600-second start wait and 1800-second
    // runtime, so the budget covers one live reservation.
    write_overflow_config(
        &state,
        json!({
            "name": "paid",
            "capacities": {"jobs": 4, "cpu": 8},
            "executor": [executor.to_str().unwrap()],
            "max_start_wait": 600,
            "max_runtime": 1800,
            "budget": {"cpu_hours_per_day": 1.5},
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    let first_entered = temporary.path().join("first-entered");
    let first_release = temporary.path().join("first-release");
    let second = temporary.path().join("second");

    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-first",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&first_entered, &first_release, None),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    wait_for(|| first_entered.exists());
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-second",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: touch_command(&second),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    thread::sleep(Duration::from_millis(400));
    let waiting = status(&state, "check-second");
    assert_eq!(waiting["status"], "queued");
    assert_eq!(waiting["pool"], Value::Null);
    // The pool has room for the claim, so its budget alone keeps the row off it, and the
    // row says so wherever its state is read.
    assert_eq!(
        waiting["blocked_by"],
        json!(["resource:cpu", "budget:paid"])
    );
    let listed = snapshot(&state).unwrap();
    assert_eq!(
        listed["queued"][0]["blocked_by"],
        json!(["resource:cpu", "budget:paid"])
    );
    assert!(!second.exists());

    // Finishing the first run returns its unused reservation, which admits the second.
    fs::write(&first_release, "release").unwrap();
    wait_status(&state, "check-first", "passed");
    let placed = wait_status(&state, "check-second", "passed");
    assert_eq!(placed["pool"], "paid");
    assert!(second.exists());
    assert!(broker.terminate().success());
}

#[test]
fn a_claim_no_pool_budget_can_ever_cover_is_refused_at_submission() {
    let temporary = TestDirectory::new("overflow-budget-refusal");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    // Each claimed CPU reserves 2/3 CPU-hour for the 600-second start wait and the
    // 1800-second runtime, so the pool's whole day covers a claim of at most two CPUs.
    write_overflow_config(
        &state,
        json!({
            "name": "paid",
            "capacities": {"jobs": 4, "cpu": 8},
            "executor": [executor.to_str().unwrap()],
            "max_start_wait": 600,
            "max_runtime": 1800,
            "budget": {"cpu_hours_per_day": 1.5},
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 4)]);
    let submission = |run_id| Submission {
        run_id,
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec!["/bin/true".to_owned()],
        gate_run_id: None,
    };

    // This machine is too small and the pool's budget is too small: nothing can ever run it.
    let refused = submit_in_worktree(
        &state,
        &submission("check-never"),
        &[("cpu", 5)],
        &[("_AGCOORD_OVERFLOW", "1")],
        None,
    );
    assert!(!refused.status.success());
    let message = String::from_utf8_lossy(&refused.stderr);
    assert!(message.contains("broker-resource-unavailable"), "{message}");
    assert!(
        message.contains("overflow pool paid")
            && message.contains("reserves 3.33 CPU-hours")
            && message.contains("daily budget of 1.5 CPU-hours"),
        "{message}"
    );
    let unknown = run(&[
        "status",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "check-never",
    ]);
    assert!(!unknown.status.success(), "the refused row was not queued");

    // Restricted to the pool, the same refusal applies even to a claim this machine holds.
    let pool_only = submit_in_worktree(
        &state,
        &submission("check-pool-only"),
        &[("cpu", 3)],
        &[
            ("_AGCOORD_OVERFLOW", "1"),
            ("_AGCOORD_RUNTIMES", r#"["paid"]"#),
        ],
        None,
    );
    assert!(!pool_only.status.success());
    let message = String::from_utf8_lossy(&pool_only.stderr);
    assert!(
        message.contains("overflow pool paid") && message.contains("reserves 2 CPU-hours"),
        "{message}"
    );

    // A claim this machine can hold, or one the budget can cover, is still accepted.
    submit_overflow_ok(&state, &submission("check-local"), &[("cpu", 3)]);
    assert_submitted(
        &submission("check-covered"),
        submit_in_worktree(
            &state,
            &submission("check-covered"),
            &[("cpu", 1)],
            &[
                ("_AGCOORD_OVERFLOW", "1"),
                ("_AGCOORD_RUNTIMES", r#"["paid"]"#),
            ],
            None,
        ),
    );
    wait_status(&state, "check-local", "passed");
    assert_eq!(
        wait_status(&state, "check-covered", "passed")["pool"],
        "paid"
    );
    assert!(broker.terminate().success());
}

/// Move the clock that overflow timing in a debug broker measures to `offset` seconds
/// after the real time, for this state directory's broker and its callbacks.
fn set_overflow_clock(state: &Path, offset: i64) {
    fs::write(state.join("test-clock-offset"), offset.to_string()).unwrap();
}

/// Write a test-owned executor that waits for `go` before it reports the carried command
/// running through the broker's stage callback, then runs it.  Stopped before `go`, it
/// exits 123: nothing started.  Each start appends a line to `attempts`.
fn write_reporting_executor(directory: &Path, go: &Path, attempts: &Path) -> PathBuf {
    let executor = directory.join("agcoord-reporting-executor");
    let report = directory.join("report.json");
    fs::write(
        &executor,
        format!(
            "#!/bin/sh\n\
             echo \"$AGCOORD_RUN_ID\" >>'{attempts}'\n\
             trap 'exit 123' TERM\n\
             while [ ! -e '{go}' ]; do {test_alive} || exit 123; sleep 0.02; done\n\
             token=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)\n\
             '{broker}' overflow-stage --state-dir \"$AGCOORD_STATE_DIR\" \
             --run-id \"$AGCOORD_RUN_ID\" --stage running --owner-pid $$ \
             --owner-start-token \"$token\" >'{report}' || exit 125\n\
             trap - TERM\n\
             while [ \"$1\" != -- ]; do shift; done\n\
             shift\n\
             exec \"$@\"\n",
            attempts = attempts.display(),
            go = go.display(),
            test_alive = shell_test_alive(),
            broker = BROKER,
            report = report.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    executor
}

/// Wait until the broker has completed a whole scheduling pass begun after this call: two
/// local checks, the second submitted after the first passed, both pass.  Each pass checks
/// every placed run's bounds before it admits or observes anything, so a bound the clock
/// had already reached would have stopped its run by then.
fn complete_a_broker_pass(state: &Path, checkout: &Path, name: &str) {
    for step in ["first", "second"] {
        let run_id = format!("check-pass-{name}-{step}");
        let repository = format!("repo-pass-{name}-{step}");
        let marker = checkout.join(format!("{run_id}.done"));
        submit_ok_in_worktree(
            state,
            &Submission {
                run_id: &run_id,
                kind: "check",
                repository: &repository,
                checkout,
                command: touch_command(&marker),
                gate_run_id: None,
            },
            &[("cpu", 1)],
            None,
        );
        wait_status(state, &run_id, "passed");
    }
}

fn line_count(path: &Path) -> usize {
    fs::read_to_string(path).map_or(0, |text| text.lines().count())
}

#[test]
fn a_slow_start_keeps_the_whole_runtime_counted_from_the_running_report() {
    let temporary = TestDirectory::new("overflow-runtime");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let go = temporary.path().join("go");
    let attempts = temporary.path().join("attempts");
    let executor = write_reporting_executor(temporary.path(), &go, &attempts);
    write_overflow_config(
        &state,
        json!({
            "name": "bounded",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": [executor.to_str().unwrap()],
            "max_start_wait": 7200,
            "max_runtime": 3600,
            "budget": {"cpu_hours_per_day": 100},
        }),
    );
    set_overflow_clock(&state, 0);
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    let entered = temporary.path().join("entered");
    let never_released = temporary.path().join("never-released");

    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-long",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &never_released, None),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    wait_for(|| line_count(&attempts) == 1);
    let placed = status(&state, "check-long");
    assert_eq!(placed["overflow_stages"]["running"], Value::Null);
    // The list snapshot carries the same stage times, so a list can tell a job still being
    // prepared from one whose command is running.
    let listed_stages = |state: &Path| {
        snapshot(state).unwrap()["active"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["run_id"] == "check-long")
            .unwrap()["overflow_stages"]
            .clone()
    };
    assert_eq!(listed_stages(&state), placed["overflow_stages"]);

    // The machine took fifty minutes to start the command.
    set_overflow_clock(&state, 3000);
    fs::write(&go, "go").unwrap();
    wait_for(|| entered.exists());
    let report: Value =
        serde_json::from_slice(&fs::read(temporary.path().join("report.json")).unwrap()).unwrap();
    assert_eq!(report["stage"], "running");

    // Reaching running lowered the reservation from the start wait and runtime to the time it
    // took, counted in whole seconds rounded up, plus the runtime. That time is the 3000
    // seconds the clock moved plus however long the host took between the two reports, so
    // it is read from the recorded stage times rather than assumed.
    let stages = status(&state, "check-long")["overflow_stages"].clone();
    let started_after = seconds_between(
        stages["placed"].as_str().unwrap(),
        stages["running"].as_str().unwrap(),
    );
    assert!(started_after >= 3000.0, "{started_after}");
    let used = snapshot(&state).unwrap()["overflow_pools"][0]["budget"]["used_cpu_hours"]
        .as_f64()
        .unwrap()
        * 3600.0;
    // The bounds allow for the reservation's conversion to CPU-hours and back.
    assert!(
        (2.0 * (started_after + 3600.0) - 0.01..=2.0 * (started_after + 1.0 + 3600.0) + 0.01)
            .contains(&used),
        "{used} CPU-seconds for a command started {started_after} seconds after placement"
    );
    assert!(used < 2.0 * (7200.0 + 3600.0), "{used}");

    // An hour and more after placement, the command has run for less than the pool's runtime.
    set_overflow_clock(&state, 3000 + 3600 - CLOCK_MARGIN);
    complete_a_broker_pass(&state, &checkout, "runtime");
    let running = status(&state, "check-long");
    assert_eq!(running["status"], "running");
    assert_eq!(running["cancel_requested"], false);
    let stages = &running["overflow_stages"];
    assert_eq!(stages["running"], report["at"]);
    assert_eq!(&listed_stages(&state), stages);
    assert!(stages["placed"].as_str().unwrap() < stages["running"].as_str().unwrap());
    for unobserved in ["image_pushed", "submitted", "scheduled", "finished"] {
        assert_eq!(stages[unobserved], Value::Null, "{unobserved}");
    }

    // Past the runtime counted from the running report, the run is ended as before.
    set_overflow_clock(&state, 3000 + 3601);
    let stopped = wait_status(&state, "check-long", "failed");
    assert_eq!(stopped["pool"], "bounded");
    assert_eq!(stopped["failure_reason"], "overflow-runtime-exceeded");
    assert_eq!(stopped["exit_status"], 124);
    assert!(stopped["overflow_stages"]["finished"].is_string());
    assert_eq!(
        snapshot(&state).unwrap()["overflow_pools"][0]["allocations"],
        json!({"cpu": 0, "jobs": 0})
    );
    assert!(broker.terminate().success());
}

#[test]
fn a_run_never_reported_running_is_requeued_at_the_start_wait_and_then_ends_not_started() {
    let temporary = TestDirectory::new("overflow-start-wait");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let never = temporary.path().join("never");
    let attempts = temporary.path().join("attempts");
    let executor = write_reporting_executor(temporary.path(), &never, &attempts);
    write_overflow_pools(
        &state,
        four_pools(
            "slow",
            json!({
                "capacities": {"jobs": 1, "cpu": 2},
                "executor": [executor.to_str().unwrap()],
                "max_start_wait": 600,
                "max_runtime": 3600,
                "failure_threshold": 10,
            }),
        ),
    );
    set_overflow_clock(&state, 0);
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    let ran = temporary.path().join("ran");

    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-unstarted",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&ran),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    let mut offset = 0;
    for attempt in 1..=4 {
        wait_for(|| line_count(&attempts) == attempt);
        // Short of the start wait, the placement holds.
        set_overflow_clock(&state, offset + 600 - CLOCK_MARGIN);
        complete_a_broker_pass(&state, &checkout, &format!("start-wait-{attempt}"));
        assert_eq!(status(&state, "check-unstarted")["status"], "running");
        assert_eq!(line_count(&attempts), attempt);
        offset += 601;
        set_overflow_clock(&state, offset);
    }
    let ended = wait_status(&state, "check-unstarted", "interrupted");
    assert_eq!(ended["failure_reason"], "overflow-not-started");
    assert_eq!(ended["exit_status"], 125);
    assert_eq!(line_count(&attempts), 4);
    assert!(!ran.exists());
    let log = run_log(&state, "check-unstarted");
    assert!(
        log.contains("requeued at its original position (return 1/3)"),
        "{log}"
    );
    assert!(
        log.contains("did not start check-unstarted after 3 requeues"),
        "{log}"
    );
    // Failing before the provider accepted the job counts toward each pool's threshold,
    // excludes the run from that pool so each attempt used the next one, and backs nothing
    // off.
    for pool in snapshot(&state).unwrap()["overflow_pools"]
        .as_array()
        .unwrap()
    {
        assert_eq!(pool["consecutive_prestart_failures"], 1, "{pool}");
        assert_eq!(pool["capacity_backoff"], Value::Null, "{pool}");
        assert_eq!(pool["consecutive_start_wait_timeouts"], 0, "{pool}");
    }
    assert!(broker.terminate().success());
}

/// Write a test-owned executor that reports the carried command `submitted` through the
/// broker's stage callback, as a provider that accepted the job but has no machine yet,
/// then waits for `go` before it reports `running` and runs the command.  Stopped before
/// `go`, it runs `on_stop`, such as `exit 123` (nothing started).  Each start appends a line
/// to `attempts`.
fn write_submitting_executor(
    directory: &Path,
    go: &Path,
    attempts: &Path,
    on_stop: &str,
) -> PathBuf {
    let executor = directory.join("agcoord-submitting-executor");
    fs::write(
        &executor,
        format!(
            "#!/bin/sh\n\
             echo \"$AGCOORD_RUN_ID\" >>'{attempts}'\n\
             trap '{on_stop}' TERM\n\
             token=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)\n\
             report() {{ '{broker}' overflow-stage --state-dir \"$AGCOORD_STATE_DIR\" \
             --run-id \"$AGCOORD_RUN_ID\" --stage \"$1\" --owner-pid $$ \
             --owner-start-token \"$token\" >/dev/null || exit 125; }}\n\
             report submitted\n\
             while [ ! -e '{go}' ]; do {test_alive} || exit 123; sleep 0.02; done\n\
             report running\n\
             trap - TERM\n\
             while [ \"$1\" != -- ]; do shift; done\n\
             shift\n\
             exec \"$@\"\n",
            attempts = attempts.display(),
            go = go.display(),
            test_alive = shell_test_alive(),
            broker = BROKER,
            on_stop = on_stop,
        ),
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    executor
}

#[test]
fn a_start_wait_timeout_after_submission_backs_the_pool_off_without_charging_anything() {
    let temporary = TestDirectory::new("overflow-capacity-backoff");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let go = temporary.path().join("go");
    let attempts = temporary.path().join("attempts");
    let executor = write_submitting_executor(temporary.path(), &go, &attempts, "exit 123");
    // A threshold of one would mark the pool unavailable at its first counted failure.
    write_overflow_config(
        &state,
        json!({
            "name": "short",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": [executor.to_str().unwrap()],
            "max_start_wait": 600,
            "max_runtime": 3600,
            "failure_threshold": 1,
            "probe_after": 300,
            "budget": {"cpu_hours_per_day": 100},
        }),
    );
    set_overflow_clock(&state, 0);
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    let ran = temporary.path().join("ran");
    let release = temporary.path().join("release");
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-waiting",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&ran, &release, None),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    let pool = || snapshot(&state).unwrap()["overflow_pools"][0].clone();
    let mut offset = 0;
    // More timeouts than the job's three pre-start returns; the backoff doubles from
    // probe_after and stops growing at 30 minutes.
    for (timeout, backoff) in [(1, 300), (2, 600), (3, 1200), (4, 1800), (5, 1800)] {
        wait_for(|| {
            line_count(&attempts) == timeout
                && status(&state, "check-waiting")["overflow_stages"]["submitted"].is_string()
        });
        offset += 601;
        set_overflow_clock(&state, offset);
        wait_for(|| status(&state, "check-waiting")["status"] != "running");
        let row = status(&state, "check-waiting");
        let record = pool();
        assert_eq!(record["consecutive_prestart_failures"], 0, "{record}");
        assert_eq!(record["available"], true, "{record}");
        assert_eq!(row["status"], "queued", "{row}");
        assert_eq!(
            record["consecutive_start_wait_timeouts"], timeout,
            "{record}"
        );
        // Nothing is charged for the wait.
        assert_eq!(record["budget"]["used_cpu_hours"], 0.0, "{record}");
        let backoff_state = &record["capacity_backoff"];
        assert_eq!(backoff_state["reason"], "overflow-start-wait-exceeded");
        assert!(backoff_state["until"].is_string(), "{record}");
        // During the backoff the pool takes no new job.
        set_overflow_clock(&state, offset + backoff - CLOCK_MARGIN);
        complete_a_broker_pass(&state, &checkout, &format!("backoff-{timeout}"));
        assert_eq!(status(&state, "check-waiting")["status"], "queued");
        assert_eq!(line_count(&attempts), timeout);
        offset += backoff + 1;
        set_overflow_clock(&state, offset);
        complete_a_broker_pass(&state, &checkout, &format!("after-backoff-{timeout}"));
    }
    // A machine arrives: the job runs, and its running report ends the backoff.
    wait_for(|| line_count(&attempts) == 6);
    fs::write(&go, "go").unwrap();
    wait_for(|| ran.exists());
    // While the job still runs, before its end settles the pool, the running report alone
    // has reset the count.
    assert_eq!(status(&state, "check-waiting")["status"], "running");
    let record = pool();
    assert_eq!(record["capacity_backoff"], Value::Null, "{record}");
    assert_eq!(record["consecutive_start_wait_timeouts"], 0, "{record}");
    fs::write(&release, "release").unwrap();
    let passed = wait_status(&state, "check-waiting", "passed");
    assert_eq!(passed["pool"], "short");
    let log = run_log(&state, "check-waiting");
    assert!(!log.contains("(return 1/3)"), "{log}");
    assert!(broker.terminate().success());
}

#[test]
fn a_queued_row_reports_backoff_when_an_overflow_pool_is_in_capacity_backoff() {
    let temporary = TestDirectory::new("overflow-backoff-blocker");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let go = temporary.path().join("go");
    let attempts = temporary.path().join("attempts");
    let executor = write_submitting_executor(temporary.path(), &go, &attempts, "exit 123");
    write_overflow_config(
        &state,
        json!({
            "name": "short",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": [executor.to_str().unwrap()],
            "max_start_wait": 600,
            "max_runtime": 3600,
            "probe_after": 300,
            "budget": {"cpu_hours_per_day": 100},
        }),
    );
    set_overflow_clock(&state, 0);
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    let holder_entered = temporary.path().join("holder-entered");
    let holder_release = temporary.path().join("holder-release");
    let ran = temporary.path().join("ran");
    let release = temporary.path().join("release");

    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "check-local-holder",
            kind: "check",
            repository: "repo-b",
            checkout: &checkout,
            command: blocking_command(&holder_entered, &holder_release, None),
            gate_run_id: None,
        },
        &[("cpu", 1)],
        None,
    );
    wait_for(|| holder_entered.exists());

    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-waiting",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&ran, &release, None),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    wait_for(|| {
        line_count(&attempts) == 1
            && status(&state, "check-waiting")["overflow_stages"]["submitted"].is_string()
    });

    // Advance past the start wait so the pool enters capacity backoff and requeues the row.
    set_overflow_clock(&state, 601);
    wait_for(|| status(&state, "check-waiting")["status"] == "queued");

    // A local-only row waiting for CPU must not blame the pool's backoff.
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "check-local-only",
            kind: "check",
            repository: "repo-c",
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        },
        &[("cpu", 1)],
        None,
    );

    let waiting = status(&state, "check-waiting");
    assert_eq!(
        waiting["blocked_by"],
        json!(["resource:cpu", "backoff:short"])
    );
    assert_eq!(
        status(&state, "check-local-only")["blocked_by"],
        json!(["resource:cpu"])
    );
    let listed = snapshot(&state).unwrap();
    assert_eq!(
        listed["overflow_pools"][0]["capacity_backoff"]["reason"],
        "overflow-start-wait-exceeded"
    );
    let queued_waiting = listed["queued"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["run_id"] == "check-waiting")
        .unwrap();
    assert_eq!(
        queued_waiting["blocked_by"],
        json!(["resource:cpu", "backoff:short"])
    );

    // Once the backoff ends on the shared overflow clock, the pool places the row again.
    fs::write(&go, "go").unwrap();
    fs::write(&release, "release").unwrap();
    fs::write(&holder_release, "release").unwrap();
    set_overflow_clock(&state, 601 + 301);
    let passed = wait_status(&state, "check-waiting", "passed");
    assert_eq!(passed["pool"], "short");
    wait_status(&state, "check-local-only", "passed");
    wait_status(&state, "check-local-holder", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn start_wait_timeouts_of_jobs_placed_together_grow_the_capacity_backoff_once() {
    let temporary = TestDirectory::new("overflow-capacity-shortage");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let go = temporary.path().join("go");
    let attempts = temporary.path().join("attempts");
    let executor = write_submitting_executor(temporary.path(), &go, &attempts, "exit 123");
    write_overflow_config(
        &state,
        json!({
            "name": "pair",
            "capacities": {"jobs": 2, "cpu": 4},
            "executor": [executor.to_str().unwrap()],
            "max_start_wait": 600,
            "max_runtime": 3600,
            "probe_after": 300,
        }),
    );
    set_overflow_clock(&state, 0);
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    let jobs = ["check-left", "check-right"];
    for (index, run_id) in jobs.iter().enumerate() {
        submit_overflow_ok(
            &state,
            &Submission {
                run_id,
                kind: "check",
                repository: &format!("repo-{index}"),
                checkout: &checkout,
                command: touch_command(&temporary.path().join(run_id)),
                gate_run_id: None,
            },
            &[("cpu", 2)],
        );
    }
    let pool = || snapshot(&state).unwrap()["overflow_pools"][0].clone();
    let mut offset = 0;
    // Two rounds of one shortage: both jobs time out together each time.
    for (round, timeouts, backoff) in [(1, 1, 300), (2, 2, 600)] {
        wait_for(|| {
            line_count(&attempts) == 2 * round
                && jobs.iter().all(|run_id| {
                    status(&state, run_id)["overflow_stages"]["submitted"].is_string()
                })
        });
        offset += 601;
        set_overflow_clock(&state, offset);
        wait_for(|| {
            jobs.iter()
                .all(|run_id| status(&state, run_id)["status"] == "queued")
        });
        let record = pool();
        assert_eq!(
            record["consecutive_start_wait_timeouts"], timeouts,
            "{record}"
        );
        assert_eq!(record["consecutive_prestart_failures"], 0, "{record}");
        assert!(record["capacity_backoff"]["until"].is_string(), "{record}");
        offset += backoff + 1;
        set_overflow_clock(&state, offset);
        // An idle broker wakes for the backoff's end on its real clock; wake it now that the
        // test clock has passed it.
        complete_a_broker_pass(&state, &checkout, &format!("shortage-{round}"));
    }
    wait_for(|| line_count(&attempts) == 6);
    fs::write(&go, "go").unwrap();
    for run_id in jobs {
        wait_status(&state, run_id, "passed");
    }
    assert!(broker.terminate().success());
}

/// Place one job on a pool whose executor reports `submitted` and runs `on_stop` when the
/// start wait stops it, and show that the job is requeued with a capacity backoff.
fn a_capacity_stop_requeues_whatever_the_executor_exit(name: &str, on_stop: &str) {
    let temporary = TestDirectory::new(name);
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let go = temporary.path().join("go");
    let attempts = temporary.path().join("attempts");
    let executor = write_submitting_executor(temporary.path(), &go, &attempts, on_stop);
    write_overflow_config(
        &state,
        json!({
            "name": "short",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": [executor.to_str().unwrap()],
            "max_start_wait": 600,
            "max_runtime": 3600,
            "failure_threshold": 1,
            "probe_after": 300,
        }),
    );
    set_overflow_clock(&state, 0);
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-stopped",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&temporary.path().join("ran")),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    wait_for(|| status(&state, "check-stopped")["overflow_stages"]["submitted"].is_string());
    set_overflow_clock(&state, 601);
    wait_for(|| status(&state, "check-stopped")["status"] != "running");
    let row = status(&state, "check-stopped");
    assert_eq!(row["status"], "queued", "{row}");
    let pool = &snapshot(&state).unwrap()["overflow_pools"][0];
    assert_eq!(pool["available"], true, "{pool}");
    assert_eq!(pool["consecutive_prestart_failures"], 0, "{pool}");
    assert_eq!(pool["consecutive_start_wait_timeouts"], 1, "{pool}");
    assert!(pool["capacity_backoff"]["until"].is_string(), "{pool}");
    assert!(broker.terminate().success());
}

#[test]
fn an_executor_exiting_143_at_a_capacity_stop_still_requeues_the_job() {
    a_capacity_stop_requeues_whatever_the_executor_exit("overflow-capacity-143", "exit 143");
}

#[test]
fn an_executor_killed_at_a_capacity_stop_still_requeues_the_job() {
    a_capacity_stop_requeues_whatever_the_executor_exit("overflow-capacity-killed", "kill -9 $$");
}

#[test]
fn a_follower_that_sees_a_capacity_backoff_requeue_finds_its_line_in_the_log() {
    let temporary = TestDirectory::new("overflow-backoff-line-before-commit");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let go = temporary.path().join("go");
    let attempts = temporary.path().join("attempts");
    let executor = write_submitting_executor(temporary.path(), &go, &attempts, "exit 123");
    write_overflow_config(
        &state,
        json!({
            "name": "short",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": [executor.to_str().unwrap()],
            "max_start_wait": 600,
            "max_runtime": 3600,
            "probe_after": 300,
        }),
    );
    set_overflow_clock(&state, 0);
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 4), ("cpu", 1)],
        &["--stop-after", "finish-commit"],
    );
    let ran = temporary.path().join("ran");
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-backoff-log",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&ran),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    wait_for(|| {
        line_count(&attempts) == 1
            && status(&state, "check-backoff-log")["overflow_stages"]["submitted"].is_string()
    });
    set_overflow_clock(&state, 601);
    wait_until_stopped(&broker, || {
        status(&state, "check-backoff-log")["status"] == "queued"
    });
    let requeued = status(&state, "check-backoff-log");
    let log = follower_log(&state, "check-backoff-log");
    assert!(
        log.contains(
            "AGCoord: overflow pool short accepted check-backoff-log but had no machine for it \
             within its start wait; requeued at its original position with nothing charged; the \
             pool's capacity backoff runs until "
        ) && log.ends_with(" (1 start-wait timeouts in a row)\n"),
        "{log}"
    );
    assert_eq!(requeued["log_bytes"], log.len());
    signal_process(broker.pid(), "-CONT");
    assert!(broker.terminate().success());
    assert_eq!(run_log(&state, "check-backoff-log"), log);
    assert_eq!(log.matches("AGCoord: ").count(), 1, "{log}");
    assert!(!ran.exists());
}

#[test]
fn a_follower_that_sees_a_run_requeued_or_ended_finds_the_coordinator_line_in_its_log() {
    let temporary = TestDirectory::new("overflow-line-before-commit");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let attempts = temporary.path().join("attempts");
    let executor = temporary.path().join("agcoord-test-unstarted-executor");
    fs::write(
        &executor,
        format!(
            "#!/bin/sh\necho start >>'{}'\necho 'executor could not start' >&2\nexit 123\n",
            attempts.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    write_overflow_pools(
        &state,
        four_pools(
            "never",
            json!({
                "capacities": {"jobs": 1, "cpu": 2},
                "executor": [executor.to_str().unwrap()],
                "max_runtime": 60,
                "failure_threshold": 10,
            }),
        ),
    );
    // The broker stops itself right after each commit that returns the run to the queue or
    // ends it, which is when a follower can first see that row.
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 4), ("cpu", 1)],
        &["--stop-after", "finish-commit"],
    );
    let ran = temporary.path().join("ran");
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-unstarted",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&ran),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );

    for returns in 1..=3 {
        wait_until_stopped(&broker, || line_count(&attempts) == returns);
        let requeued = status(&state, "check-unstarted");
        assert_eq!(requeued["status"], "queued");
        let log = follower_log(&state, "check-unstarted");
        assert!(
            log.ends_with(&format!(
                "executor could not start\nAGCoord: overflow pool never-{returns} did not \
                 start check-unstarted; requeued at its original position (return {returns}/3)\n"
            )),
            "{log}"
        );
        signal_process(broker.pid(), "-CONT");
    }
    wait_until_stopped(&broker, || line_count(&attempts) == 4);
    // A follower that reads the ended row prints the log to its end and exits; the line that
    // says why the run ended is already there.
    let ended = status(&state, "check-unstarted");
    assert_eq!(ended["status"], "interrupted");
    assert_eq!(ended["failure_reason"], "overflow-not-started");
    let log = follower_log(&state, "check-unstarted");
    let closing = "AGCoord: overflow pool never-4 did not start check-unstarted after 3 \
                   requeues; ending interrupted (overflow-not-started)\n";
    assert!(log.ends_with(closing), "{log}");
    assert_eq!(ended["log_bytes"], log.len());
    signal_process(broker.pid(), "-CONT");
    assert!(broker.terminate().success());
    // Nothing was added once the run had ended, and no line was written twice.
    assert_eq!(run_log(&state, "check-unstarted"), log);
    assert_eq!(log.matches("AGCoord: ").count(), 4, "{log}");
    assert!(!ran.exists());
}

#[test]
fn an_executor_stopped_at_the_start_wait_without_confirming_ends_without_a_verdict() {
    let temporary = TestDirectory::new("overflow-start-wait-unconfirmed");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    // This executor never reports a stage, so only the start wait bounds it.
    let executor = write_overflow_executor(temporary.path());
    write_overflow_config(
        &state,
        json!({
            "name": "silent",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": [executor.to_str().unwrap()],
            "max_runtime": 3600,
        }),
    );
    set_overflow_clock(&state, 0);
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    let entered = temporary.path().join("entered");
    let never_released = temporary.path().join("never-released");

    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-silent",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &never_released, None),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    wait_for(|| entered.exists());
    // Without max_start_wait, the start wait is the 900-second start allowance, shorter
    // than this pool's runtime, counted from placement.
    set_overflow_clock(&state, 900 - CLOCK_MARGIN);
    complete_a_broker_pass(&state, &checkout, "silent");
    assert_eq!(status(&state, "check-silent")["status"], "running");
    set_overflow_clock(&state, 900);
    let stopped = wait_status(&state, "check-silent", "interrupted");
    assert_eq!(stopped["failure_reason"], "overflow-start-wait-exceeded");
    assert_eq!(stopped["exit_status"], 125);
    assert_eq!(stopped["overflow_stages"]["running"], Value::Null);
    assert!(broker.terminate().success());
}

#[test]
fn a_spool_whose_placements_predate_stage_times_is_readable_before_an_owner_upgrades_it() {
    let temporary = TestDirectory::new("overflow-stage-read-path");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    write_overflow_config(
        &state,
        json!({
            "name": "elsewhere",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": [executor.to_str().unwrap()],
            "max_runtime": 3600,
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    let done = temporary.path().join("done");
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-before",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&done),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    wait_status(&state, "check-before", "passed");
    assert!(broker.terminate().success());
    // Return the placements table to the shape an earlier broker wrote.
    let connection = Connection::open(state.join("queue.sqlite3")).unwrap();
    for column in [
        "image_pushed_at",
        "submitted_at",
        "scheduled_at",
        "running_at",
    ] {
        connection
            .execute_batch(&format!(
                "ALTER TABLE overflow_placements DROP COLUMN {column};"
            ))
            .unwrap();
    }
    drop(connection);

    // No owner runs: status reads the spool directly.
    let shown = status(&state, "check-before");
    assert_eq!(shown["pool"], "elsewhere");
    let stages = &shown["overflow_stages"];
    assert!(stages["placed"].is_string());
    assert!(stages["finished"].is_string());
    for unobserved in ["image_pushed", "submitted", "scheduled", "running"] {
        assert_eq!(stages[unobserved], Value::Null, "{unobserved}");
    }
}

#[test]
fn only_the_placed_runs_worker_tree_may_report_its_stages() {
    let temporary = TestDirectory::new("overflow-stage-identity");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    write_overflow_config(
        &state,
        json!({
            "name": "elsewhere",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": [executor.to_str().unwrap()],
            "max_runtime": 3600,
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-placed",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    wait_for(|| entered.exists());
    let own_pid = std::process::id().to_string();
    let stat = fs::read_to_string("/proc/self/stat").unwrap();
    let own_token = stat[stat.rfind(')').unwrap() + 2..]
        .split_whitespace()
        .nth(19)
        .unwrap()
        .to_owned();
    let refused = run(&[
        "overflow-stage",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "check-placed",
        "--stage",
        "running",
        "--owner-pid",
        &own_pid,
        "--owner-start-token",
        &own_token,
    ]);
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("broker-overflow-stage-refused"),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    assert_eq!(
        status(&state, "check-placed")["overflow_stages"]["running"],
        Value::Null
    );
    fs::write(&release, "release").unwrap();
    wait_status(&state, "check-placed", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn a_land_sends_only_its_gate_through_the_pool_executor() {
    let temporary = TestDirectory::new("overflow-land");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    write_overflow_config(
        &state,
        json!({
            "name": "elsewhere",
            "capacities": {"jobs": 1, "cpu": 4},
            "executor": [executor.to_str().unwrap()],
            "max_runtime": 60,
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 1)]);
    let gated = temporary.path().join("gated");

    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "land-over",
            kind: "land",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&gated),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    let landed = wait_status(&state, "land-over", "passed");
    assert_eq!(landed["pool"], "elsewhere");
    assert!(gated.exists());
    // The land worker stays this machine's worker; the executor wraps only the gate
    // command that follows the worker's own separator.
    let argv = fs::read_to_string(checkout.join("agcoord-test-land-python.argv")).unwrap();
    let argv: Vec<_> = argv.lines().collect();
    let separator = argv.iter().position(|argument| *argument == "--").unwrap();
    assert!(argv[..separator].contains(&"--run-id"));
    assert_eq!(
        &argv[separator + 1..],
        [
            executor.to_str().unwrap(),
            "--",
            "/usr/bin/touch",
            gated.to_str().unwrap()
        ]
    );
    assert!(broker.terminate().success());
}

#[test]
fn a_claim_above_a_pool_single_job_limit_falls_through_to_the_next_pool() {
    let temporary = TestDirectory::new("overflow-max-claim");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    fs::create_dir_all(&state).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({"overflow_pools": [
            {
                "name": "small-jobs",
                "capacities": {"jobs": 4, "cpu": 8},
                "max_claim": {"cpu": 1},
                "executor": [executor.to_str().unwrap()],
                "max_runtime": 60,
            },
            {
                "name": "large-jobs",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [executor.to_str().unwrap()],
                "max_runtime": 60,
            },
        ]}))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 1)]);
    let ran = temporary.path().join("ran");
    let wide = Submission {
        run_id: "check-wide",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: touch_command(&ran),
        gate_run_id: None,
    };

    // No pool can run five CPUs as one job, although the first pool holds eight in total.
    let unoffered = submit_in_worktree(
        &state,
        &wide,
        &[("cpu", 5)],
        &[("_AGCOORD_OVERFLOW", "1")],
        None,
    );
    assert!(!unoffered.status.success());

    submit_overflow_ok(&state, &wide, &[("cpu", 2)]);
    let placed = wait_status(&state, "check-wide", "passed");
    assert_eq!(placed["pool"], "large-jobs");
    assert_eq!(
        snapshot(&state).unwrap()["overflow_pools"][0]["max_claim"],
        json!({"cpu": 1})
    );
    assert!(broker.terminate().success());
}

#[test]
fn a_required_claim_is_delegated_to_the_pool_instead_of_enforced_locally() {
    let temporary = TestDirectory::new("overflow-delegated");
    let state = temporary.path().join("state");
    let root = temporary.path().join("not-a-cgroup");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    // This machine cannot enforce the required CPU binding at all, so the same claim run
    // locally is refused before user code.
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "cpu": {
                    "backend": "cgroup-v2",
                    "kind": "cpu",
                    "mode": "required",
                    "unit": "logical-cpu"
                }
            },
            "cgroup_root": root,
            "overflow_pools": [{
                "name": "elsewhere",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [executor.to_str().unwrap()],
                "max_runtime": 60,
            }],
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 1)]);
    let ran = temporary.path().join("ran");

    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-required",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&ran),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    let finished = wait_status(&state, "check-required", "passed");
    assert_eq!(finished["pool"], "elsewhere");
    assert!(ran.exists());
    let receipt = &finished["resource_receipt"];
    assert_eq!(receipt["applied"], json!({}));
    let events = receipt["events"].as_array().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["resource"], "cpu");
    assert_eq!(events[0]["status"], "recorded");
    assert_eq!(events[0]["code"], "overflow-delegated");
    // The executor is told what each claim means so that it can size the remote run.
    let seen = fs::read_to_string(executor.with_extension("contract")).unwrap();
    let contract: Value = serde_json::from_str(seen.trim()).unwrap();
    assert_eq!(contract["cpu"]["kind"], "cpu");
    assert_eq!(contract["cpu"]["mode"], "required");
    assert!(broker.terminate().success());
}

#[test]
fn an_executor_that_cannot_obtain_a_verdict_ends_the_run_without_one() {
    let temporary = TestDirectory::new("overflow-executor-failed");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = temporary.path().join("agcoord-test-lost-executor");
    fs::write(
        &executor,
        "#!/bin/sh\necho 'connection lost' >&2\nexit 125\n",
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    write_overflow_config(
        &state,
        json!({
            "name": "elsewhere",
            "capacities": {"jobs": 1, "cpu": 4},
            "executor": [executor.to_str().unwrap()],
            "max_runtime": 60,
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 1)]);
    let must_not_run = temporary.path().join("must-not-run");

    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-lost",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&must_not_run),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    let lost = wait_status(&state, "check-lost", "interrupted");
    assert_eq!(lost["failure_reason"], "overflow-executor-failed");
    assert_eq!(lost["exit_status"], 125);
    assert!(!must_not_run.exists());
    assert!(broker.terminate().success());
}

#[test]
fn an_unstarted_overflow_executor_requeues_preserving_order_and_trips_the_pool() {
    let temporary = TestDirectory::new("overflow-not-started");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let broken = temporary.path().join("agcoord-test-unstarted-executor");
    fs::write(
        &broken,
        "#!/bin/sh\necho 'registry login denied' >&2\nexit 123\n",
    )
    .unwrap();
    fs::set_permissions(&broken, fs::Permissions::from_mode(0o755)).unwrap();
    let backup = write_overflow_executor(temporary.path());
    fs::create_dir_all(&state).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({"overflow_pools": [
            {
                "name": "broken",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [broken.to_str().unwrap()],
                "max_runtime": 60,
                "probe_after": 3600,
                "failure_threshold": 2,
            },
            {
                "name": "backup",
                "capacities": {"jobs": 1, "cpu": 4},
                "executor": [backup.to_str().unwrap()],
                "max_runtime": 60,
            },
        ]}))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 1)]);
    let backup_entered = temporary.path().join("backup-entered");
    let backup_release = temporary.path().join("backup-release");
    let order = temporary.path().join("order.log");
    let _releases = ReleaseFiles(vec![backup_release.clone()]);

    // Hold backup with one job restricted to backup while broken fails before start.
    assert!(
        submit_in_worktree(
            &state,
            &Submission {
                run_id: "hold-backup",
                kind: "check",
                repository: "repo-hold",
                checkout: &checkout,
                command: blocking_command(&backup_entered, &backup_release, None),
                gate_run_id: None,
            },
            &[("cpu", 2)],
            &[
                ("_AGCOORD_OVERFLOW", "1"),
                ("_AGCOORD_RUNTIMES", "[\"backup\"]"),
            ],
            None,
        )
        .status
        .success()
    );
    wait_for(|| backup_entered.exists());

    // Submit check-earlier then check-later. Each fails before start on broken once, which
    // excludes it from broken; the two consecutive failures trip broken to unavailable, and
    // check-earlier stays ahead of check-later.
    for (run_id, repo) in [("check-earlier", "repo-a"), ("check-later", "repo-b")] {
        submit_overflow_ok(
            &state,
            &Submission {
                run_id,
                kind: "check",
                repository: repo,
                checkout: &checkout,
                command: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    format!("echo {run_id} >> '{}'", order.display()),
                ],
                gate_run_id: None,
            },
            &[("cpu", 2)],
        );
    }

    wait_for(|| snapshot(&state).unwrap()["overflow_pools"][0]["available"] == json!(false));
    let snap = snapshot(&state).unwrap();
    assert_eq!(
        snap["overflow_pools"][0]["last_error"],
        "registry login denied"
    );
    assert!(snap["overflow_pools"][0]["unavailable_since"].is_string());
    let queued_ids: Vec<_> = snap["queued"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(queued_ids, vec!["check-earlier", "check-later"]);

    // Release backup: check-earlier runs on backup BEFORE check-later, and neither interrupts.
    fs::write(&backup_release, "go").unwrap();
    wait_status(&state, "hold-backup", "passed");
    assert_eq!(
        wait_status(&state, "check-earlier", "passed")["pool"],
        "backup"
    );
    assert_eq!(
        wait_status(&state, "check-later", "passed")["pool"],
        "backup"
    );
    let lines: Vec<_> = fs::read_to_string(&order)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(lines, vec!["check-earlier", "check-later"]);

    // Operator pool-reset immediately restores broken to available.
    let reset = run(&[
        "pool-reset",
        "--state-dir",
        state_argument(&state),
        "--pool",
        "broken",
    ]);
    assert!(reset.status.success());
    let reset_receipt: Value = serde_json::from_slice(&reset.stdout).unwrap();
    assert_eq!(
        reset_receipt,
        json!({"pool": "broken", "available": true, "reset": true})
    );
    assert_eq!(
        snapshot(&state).unwrap()["overflow_pools"][0]["available"],
        json!(true)
    );
    assert!(broker.terminate().success());
}

#[test]
fn gate_trees_isolate_exact_heads_and_serialize_one_branch() {
    let temporary = TestDirectory::new("gate-isolation");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 3)]);
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let second = temporary.path().join("second");
    let _releases = ReleaseFiles(vec![release.clone()]);
    // Initialize the real source through the common submission fixture.
    submit_ok(
        &state,
        &Submission {
            run_id: "initialize",
            kind: "check",
            repository: "repo",
            checkout: &checkout,
            command: vec!["/bin/true".into()],
            gate_run_id: None,
        },
    );
    wait_status(&state, "initialize", "passed");
    fs::write(checkout.join("tracked"), "committed\n").unwrap();
    fs::write(checkout.join(".gitignore"), "cache/\n").unwrap();
    for args in [vec!["add", "."], vec!["commit", "-qm", "tracked"]] {
        assert!(
            Command::new("git")
                .arg("-C")
                .arg(&checkout)
                .args(args)
                .status()
                .unwrap()
                .success()
        );
    }
    let mut command = blocking_command(&entered, &release, None);
    // The wrapper waits in the gate tree, then verifies committed content there.
    let wait = command[2].clone();
    command[2] = format!(
        "mkdir -p cache; echo warm >cache/artifact; {wait}; test \"$(cat tracked)\" = committed"
    );
    submit_ok(
        &state,
        &Submission {
            run_id: "full-first",
            kind: "full",
            repository: "repo",
            checkout: &checkout,
            command,
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    let first = status(&state, "full-first");
    let gate = PathBuf::from(first["checkout"].as_str().unwrap());
    assert_ne!(gate, checkout);
    assert_eq!(first["worktree_id"], "worktree-repo");
    let stamp = fs::metadata(gate.join("tracked"))
        .unwrap()
        .modified()
        .unwrap();
    fs::write(checkout.join("tracked"), "concurrent edit\n").unwrap();
    submit_ok(
        &state,
        &Submission {
            run_id: "full-second",
            kind: "full",
            repository: "repo",
            checkout: &checkout,
            command: vec![
                "/bin/sh".into(),
                "-c".into(),
                format!(
                    "test \"$(cat cache/artifact)\" = warm && touch '{}'",
                    second.display()
                ),
            ],
            gate_run_id: None,
        },
    );
    let queued = status(&state, "full-second");
    assert!(
        queued["blocked_by"]
            .as_array()
            .unwrap()
            .contains(&json!("gate-tree:active:full-first"))
    );
    assert!(!second.exists());
    fs::write(&release, "go").unwrap();
    wait_status(&state, "full-first", "passed");
    let finished = wait_status(&state, "full-second", "passed");
    assert_eq!(finished["checkout"], first["checkout"]);
    assert_eq!(
        fs::metadata(gate.join("tracked"))
            .unwrap()
            .modified()
            .unwrap(),
        stamp
    );
    assert_eq!(
        fs::read_to_string(checkout.join("tracked")).unwrap(),
        "concurrent edit\n"
    );
    assert!(broker.terminate().success());
}

#[test]
fn pending_gate_setup_is_nonblocking_cancellable_and_recoverable() {
    use std::os::fd::AsRawFd;
    let temporary = TestDirectory::new("gate-pending");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 3)]);
    let root = state.join("gate-trees");
    fs::create_dir(&root).unwrap();
    let lock = fs::File::create(root.join("setup.lock")).unwrap();
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX) }, 0);
    let marker = temporary.path().join("must-not-run");
    for run_id in ["full-cancel", "full-recovery"] {
        submit_ok(
            &state,
            &Submission {
                run_id,
                kind: "full",
                repository: "repo",
                checkout: &checkout,
                command: touch_command(&marker),
                gate_run_id: None,
            },
        );
    }
    wait_for(|| status(&state, "full-cancel")["worker_pid"].is_number());
    let check = temporary.path().join("check");
    submit_ok(
        &state,
        &Submission {
            run_id: "check-responsive",
            kind: "check",
            repository: "repo",
            checkout: &checkout,
            command: touch_command(&check),
            gate_run_id: None,
        },
    );
    wait_status(&state, "check-responsive", "passed");
    assert!(check.exists());
    assert!(
        run(&[
            "cancel",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            "full-cancel"
        ])
        .status
        .success()
    );
    wait_status(&state, "full-cancel", "cancelled");
    wait_for(|| status(&state, "full-recovery")["worker_pid"].is_number());
    // Simulate owner loss while the authenticated launcher is still waiting on setup.
    broker.child.as_mut().unwrap().kill().unwrap();
    wait_for_broker_exit(broker.child.as_mut().unwrap());
    broker.child.take();
    let mut replacement = RunningBroker::start(&state, &[("jobs", 3)]);
    let recovered = wait_status(&state, "full-recovery", "interrupted");
    assert_eq!(recovered["failure_reason"], "worker-setup-lost");
    assert!(!marker.exists());
    assert_eq!(unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_UN) }, 0);
    submit_ok(
        &state,
        &Submission {
            run_id: "full-retry",
            kind: "full",
            repository: "repo",
            checkout: &checkout,
            command: vec!["/bin/true".into()],
            gate_run_id: None,
        },
    );
    wait_status(&state, "full-retry", "passed");
    assert!(replacement.terminate().success());
}

#[test]
fn gate_setup_refuses_missing_checkout_head_and_cache_failures() {
    for (damage, reason) in [
        ("checkout", "gate-tree-checkout-missing"),
        ("head", "gate-tree-head-missing"),
        ("cache", "gate-tree-setup-failed"),
    ] {
        let temporary = TestDirectory::new(&format!("gate-refusal-{damage}"));
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
        let entered = temporary.path().join("entered");
        let release = temporary.path().join("release");
        let _releases = ReleaseFiles(vec![release.clone()]);
        submit_ok(
            &state,
            &Submission {
                run_id: "hold",
                kind: "check",
                repository: "repo",
                checkout: &checkout,
                command: blocking_command(&entered, &release, None),
                gate_run_id: None,
            },
        );
        wait_for(|| entered.exists());
        let marker = temporary.path().join("must-not-run");
        submit_ok(
            &state,
            &Submission {
                run_id: "full-refused",
                kind: "full",
                repository: "repo",
                checkout: &checkout,
                command: touch_command(&marker),
                gate_run_id: None,
            },
        );
        match damage {
            "checkout" => fs::rename(&checkout, temporary.path().join("moved")).unwrap(),
            "head" => fs::remove_dir_all(checkout.join(".git")).unwrap(),
            _ => fs::write(state.join("gate-trees"), "not a directory").unwrap(),
        }
        fs::write(&release, "go").unwrap();
        let row = wait_status(&state, "full-refused", "failed");
        assert_eq!(row["failure_reason"], reason);
        assert_eq!(row["exit_status"], 125);
        assert!(!marker.exists());
        assert!(broker.terminate().success());
    }
}

#[test]
fn land_batch_selects_compatible_candidates_and_manages_claims() {
    let temporary = TestDirectory::new("land-batch-broker");
    let state = temporary.path().join("state");
    let wt1 = temporary.path().join("wt1");
    let wt2 = temporary.path().join("wt2");
    let wt3 = temporary.path().join("wt3");
    let wt4 = temporary.path().join("wt4");
    for wt in [&wt1, &wt2, &wt3, &wt4] {
        fs::create_dir(wt).unwrap();
    }
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    earn_batches_of_four(&state, temporary.path(), "repo-batch");

    let entered_hold = temporary.path().join("hold-entered");
    let release_hold = temporary.path().join("hold-release");
    let _releases = ReleaseFiles(vec![release_hold.clone()]);
    submit_ok(
        &state,
        &Submission {
            run_id: "hold-slot",
            kind: "check",
            repository: "repo-batch",
            checkout: &wt1,
            command: blocking_command(&entered_hold, &release_hold, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered_hold.exists());

    let submit_custom_land = |run_id: &str, wt: &Path, branch: &str, pr: &str, cmd: Vec<String>| {
        if !wt.join(".git").exists() {
            for args in [
                vec!["init", "-q", "-b", branch],
                vec!["config", "user.name", "AGCoord test"],
                vec!["config", "user.email", "test@example.invalid"],
                vec!["commit", "-q", "--allow-empty", "-m", "initial"],
            ] {
                assert!(
                    Command::new("git")
                        .arg("-C")
                        .arg(wt)
                        .args(args)
                        .status()
                        .unwrap()
                        .success()
                );
            }
        }
        let head = String::from_utf8(
            Command::new("git")
                .arg("-C")
                .arg(wt)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_owned();
        let passthrough = wt.join("agcoord-test-land-python");
        fs::write(
                &passthrough,
                "#!/bin/sh\nprintf '%s\\n' \"$@\" >\"$0.argv\"\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
            )
            .unwrap();
        fs::set_permissions(&passthrough, fs::Permissions::from_mode(0o755)).unwrap();
        let mut arguments = vec![
            "submit".to_owned(),
            "--state-dir".to_owned(),
            state_argument(&state).to_owned(),
            "--run-id".to_owned(),
            run_id.to_owned(),
            "--kind".to_owned(),
            "land".to_owned(),
            "--label".to_owned(),
            run_id.to_owned(),
            "--repository-id".to_owned(),
            "repo-batch".to_owned(),
            "--repository".to_owned(),
            "repo-batch".to_owned(),
            "--worktree-id".to_owned(),
            format!("worktree-{run_id}"),
            "--checkout".to_owned(),
            wt.to_str().unwrap().to_owned(),
            "--branch".to_owned(),
            branch.to_owned(),
            "--head".to_owned(),
            head,
            "--resource".to_owned(),
            "jobs=1".to_owned(),
            "--caller-pid".to_owned(),
            std::process::id().to_string(),
            "--publication-adapter".to_owned(),
            "github".to_owned(),
            "--publication-request-json".to_owned(),
            pr.to_owned(),
            "--env".to_owned(),
            format!("_AGCOORD_LAND_PYTHON={}", passthrough.to_string_lossy()),
            "--".to_owned(),
        ];
        arguments.extend(cmd);
        let output = Command::new(BROKER).args(arguments).output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };

    // Leader + compatible follower share the same command; third row has a different command.
    let worker_entered = temporary.path().join("leader-entered");
    let worker_release = temporary.path().join("leader-release");
    let shared_gate_dir = temporary.path().join("shared-gate");
    fs::create_dir(&shared_gate_dir).unwrap();
    let leader_cmd = blocking_command(&worker_entered, &worker_release, None);
    let incompat_cmd = touch_command(&temporary.path().join("other-gate-marker"));

    submit_custom_land("land-1", &wt1, "feat/one", "101", leader_cmd.clone());
    submit_custom_land("land-2", &wt2, "feat/two", "102", leader_cmd.clone());
    submit_custom_land("land-3", &wt3, "feat/three", "103", incompat_cmd);
    submit_custom_land("land-4", &wt4, "feat/four", "104", leader_cmd);

    fs::write(&release_hold, b"").unwrap();
    wait_for(|| worker_entered.exists());

    let recorded = fs::read_to_string(wt1.join("agcoord-test-land-python.argv")).unwrap();
    let arguments: Vec<&str> = recorded.lines().collect();
    let batch_idx = arguments
        .iter()
        .position(|arg| *arg == "--batch-candidates-json")
        .expect("leader land command should receive --batch-candidates-json");
    let candidates: Value = serde_json::from_str(arguments[batch_idx + 1]).unwrap();
    let candidate_ids: Vec<&str> = candidates
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(candidate_ids, vec!["land-2", "land-4"]);

    // Use leader identity to claim land-2 and land-4 into the batch.
    let leader_row = status(&state, "land-1");
    let pid = leader_row["worker_pid"].as_u64().unwrap().to_string();
    let db = rusqlite::Connection::open(state.join("queue.sqlite3")).unwrap();
    let token: String = db
        .query_row(
            "SELECT worker_start_token FROM runs WHERE run_id = 'land-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let checkout_str = leader_row["checkout"].as_str().unwrap().to_owned();
    let head_str = leader_row["head_sha"].as_str().unwrap().to_owned();

    let members_json = serde_json::to_string(&vec!["land-2", "land-4"]).unwrap();
    let claim_out = Command::new(BROKER)
        .args([
            "claim-batch",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            "land-1",
            "--worker-pid",
            &pid,
            "--worker-start-token",
            &token,
            "--checkout",
            &checkout_str,
            "--head",
            &head_str,
            "--members-json",
            &members_json,
        ])
        .output()
        .unwrap();
    assert!(
        claim_out.status.success(),
        "{}",
        String::from_utf8_lossy(&claim_out.stderr)
    );
    let claimed: Value = serde_json::from_slice(&claim_out.stdout).unwrap();
    let claimed_ids: Vec<&str> = claimed["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(claimed_ids, vec!["land-1", "land-2", "land-4"]);

    // The recorded slice is the only head accepted while the gate is active.
    let slice_head = "1234567890abcdef1234567890abcdef12345678";
    let slice_members = r#"["land-1","land-2"]"#;
    let identity = [
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-1",
        "--worker-pid",
        &pid,
        "--worker-start-token",
        &token,
        "--checkout",
        &checkout_str,
        "--head",
        &head_str,
    ];
    let set = Command::new(BROKER)
        .arg("set-batch-slice")
        .args(identity)
        .args(["--slice-head", slice_head, "--members-json", slice_members])
        .output()
        .unwrap();
    assert!(
        set.status.success(),
        "{}",
        String::from_utf8_lossy(&set.stderr)
    );
    let slice = status(&state, "land-1")["batch_slice"].clone();
    assert_eq!(slice["gating_head_sha"], slice_head);
    assert_eq!(slice["members"][0]["branch"], "feat/one");
    assert_eq!(slice["members"][0]["head_sha"], head_str);
    assert_eq!(
        slice["members"][0]["original_checkout"],
        wt1.to_str().unwrap()
    );
    assert_eq!(
        slice["members"][1]["original_checkout"],
        wt2.to_str().unwrap()
    );
    assert_eq!(
        slice["members"][1]["publication"],
        json!({"adapter": "github", "request": 102})
    );
    assert_eq!(
        slice["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["run_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["land-1", "land-2"]
    );
    let verify = |head: &str| {
        Command::new(BROKER)
            .args([
                "verify",
                "--state-dir",
                state_argument(&state),
                "--run-id",
                "land-1",
                "--kind",
                "land",
                "--worker-pid",
                &pid,
                "--worker-start-token",
                &token,
                "--checkout",
                &checkout_str,
                "--head",
                head,
            ])
            .output()
            .unwrap()
    };
    assert!(verify(slice_head).status.success());
    let refused = verify("ffffffffffffffffffffffffffffffffffffffff");
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-admission-mismatch"
    );
    let clear = Command::new(BROKER)
        .arg("clear-batch-slice")
        .args(identity)
        .output()
        .unwrap();
    assert!(clear.status.success());
    assert!(status(&state, "land-1")["batch_slice"].is_null());
    let mut invalid_identity = identity;
    invalid_identity[7] = "invalid-start-token";
    for command in ["set-batch-slice", "clear-batch-slice"] {
        let mut call = Command::new(BROKER);
        call.arg(command).args(invalid_identity);
        if command == "set-batch-slice" {
            call.args(["--slice-head", slice_head, "--members-json", slice_members]);
        }
        let rejected = call.output().unwrap();
        assert!(!rejected.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&rejected.stderr).unwrap()["code"],
            "broker-land-identity-mismatch"
        );
    }
    assert!(verify(&head_str).status.success());
    assert!(!verify(slice_head).status.success());
    for (head, members) in [
        ("ABCDEF7890abcdef1234567890abcdef12345678", slice_members),
        (slice_head, r#"["land-3"]"#),
        (slice_head, r#"["land-1","land-1"]"#),
        (slice_head, "[]"),
    ] {
        let bad = Command::new(BROKER)
            .arg("set-batch-slice")
            .args(identity)
            .args(["--slice-head", head, "--members-json", members])
            .output()
            .unwrap();
        assert!(!bad.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&bad.stderr).unwrap()["code"],
            "broker-batch-slice-invalid"
        );
        assert!(status(&state, "land-1")["batch_slice"].is_null());
    }
    let follower_only = Command::new(BROKER)
        .arg("set-batch-slice")
        .args(identity)
        .args([
            "--slice-head",
            slice_head,
            "--members-json",
            r#"["land-2"]"#,
        ])
        .output()
        .unwrap();
    assert!(follower_only.status.success());
    assert_eq!(
        status(&state, "land-1")["batch_slice"]["members"][0]["run_id"],
        "land-2"
    );
    assert!(verify(slice_head).status.success());
    assert!(
        Command::new(BROKER)
            .arg("clear-batch-slice")
            .args(identity)
            .status()
            .unwrap()
            .success()
    );

    // Followers are active ('running') without double-counting machine allocations!
    let snap = snapshot(&state).unwrap();
    assert_eq!(snap["allocations"]["jobs"], 1);
    assert_eq!(status(&state, "land-2")["status"], "running");

    // Advance phase on land-2 and finish land-2 cleanly.
    let phase_out = Command::new(BROKER)
        .args([
            "batch-phase",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            "land-1",
            "--worker-pid",
            &pid,
            "--worker-start-token",
            &token,
            "--checkout",
            &checkout_str,
            "--head",
            &head_str,
            "--member-run-id",
            "land-2",
            "--phase",
            "gating",
        ])
        .output()
        .unwrap();
    assert!(phase_out.status.success());
    assert_eq!(status(&state, "land-2")["phase"], "gating");

    let finish_out = Command::new(BROKER)
        .args([
            "batch-finish",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            "land-1",
            "--worker-pid",
            &pid,
            "--worker-start-token",
            &token,
            "--checkout",
            &checkout_str,
            "--head",
            &head_str,
            "--member-run-id",
            "land-2",
            "--exit-status",
            "0",
            "--gate-exit-status",
            "0",
        ])
        .output()
        .unwrap();
    assert!(
        finish_out.status.success(),
        "{}",
        String::from_utf8_lossy(&finish_out.stderr)
    );
    assert_eq!(status(&state, "land-2")["status"], "passed");

    // Cancellation clears an active slice while the remaining follower returns to the queue.
    assert!(
        Command::new(BROKER)
            .arg("set-batch-slice")
            .args(identity)
            .args([
                "--slice-head",
                slice_head,
                "--members-json",
                r#"["land-4"]"#
            ])
            .status()
            .unwrap()
            .success()
    );
    // Cancel leader while land-4 is still active -> land-4 must return cleanly to 'queued'!
    assert!(
        Command::new(BROKER)
            .args([
                "cancel",
                "--state-dir",
                state_argument(&state),
                "--run-id",
                "land-1"
            ])
            .status()
            .unwrap()
            .success()
    );
    fs::write(&worker_release, b"").unwrap();
    let cancelled = wait_status(&state, "land-1", "cancelled");
    assert!(cancelled["batch_slice"].is_null());
    // The leader's cancellation requeues land-4 in the same commit, and the broker may admit
    // and finish land-4 before the next status poll, so its transient 'queued' status is not
    // a state every schedule shows. The leader's batch records the requeue durably.
    let land_4 = cancelled["batch"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|member| member["run_id"] == "land-4")
        .cloned()
        .unwrap();
    assert_eq!(land_4["status"], "requeued");
    wait_status(&state, "land-3", "passed");
    wait_status(&state, "land-4", "passed");
    // No follower's submitted environment outlives its membership.
    let kept: Vec<String> = db
        .prepare(
            "SELECT member_run_id FROM land_batch_members WHERE original_environment_json != '{}'",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap();
    assert!(kept.is_empty(), "environments left in the spool: {kept:?}");
    assert!(broker.terminate().success());
}

/// Submit one `land` request of the batch-test repository, for publication request
/// `request`, from its own worktree and branch, whose land runner runs `command` directly.
fn submit_batch_land(
    state: &Path,
    run_id: &str,
    worktree: &Path,
    branch: &str,
    request: &str,
    command: &[String],
) {
    let output = submit_batch_land_with(state, run_id, worktree, branch, request, command, &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// Submit one land whose stand-in worker records its arguments and then runs the gate.
fn submit_batch_land_with(
    state: &Path,
    run_id: &str,
    worktree: &Path,
    branch: &str,
    request: &str,
    command: &[String],
    environment: &[&str],
) -> std::process::Output {
    for args in [
        vec!["init", "-q", "-b", branch],
        vec!["config", "user.name", "AGCoord test"],
        vec!["config", "user.email", "test@example.invalid"],
        vec!["commit", "-q", "--allow-empty", "-m", "initial"],
    ] {
        assert!(
            Command::new("git")
                .arg("-C")
                .arg(worktree)
                .args(args)
                .status()
                .unwrap()
                .success()
        );
    }
    let head = String::from_utf8(
        Command::new("git")
            .arg("-C")
            .arg(worktree)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_owned();
    let passthrough = worktree.join("agcoord-test-land-python");
    fs::write(
        &passthrough,
        "#!/bin/sh\nprintf '%s\\n' \"$@\" >\"$0.argv\"\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
    )
    .unwrap();
    fs::set_permissions(&passthrough, fs::Permissions::from_mode(0o755)).unwrap();
    let worktree_id = format!("worktree-{run_id}");
    let pid = std::process::id().to_string();
    let land_python = format!("_AGCOORD_LAND_PYTHON={}", passthrough.display());
    let mut arguments = vec![
        "submit",
        "--state-dir",
        state_argument(state),
        "--run-id",
        run_id,
        "--kind",
        "land",
        "--label",
        run_id,
        "--repository-id",
        "repo-batch",
        "--repository",
        "repo-batch",
        "--worktree-id",
        &worktree_id,
        "--checkout",
        worktree.to_str().unwrap(),
        "--branch",
        branch,
        "--head",
        &head,
        "--resource",
        "jobs=1",
        "--caller-pid",
        &pid,
        "--publication-adapter",
        "github",
        "--publication-request-json",
        request,
        "--env",
        &land_python,
    ];
    for entry in environment {
        arguments.extend(["--env", entry]);
    }
    arguments.push("--");
    arguments.extend(command.iter().map(String::as_str));
    Command::new(BROKER).args(arguments).output().unwrap()
}

#[test]
fn land_batch_members_share_the_environment_their_gate_receives() {
    let temporary = TestDirectory::new("land-batch-gate-environment");
    let state = temporary.path().join("state");
    let worktrees: Vec<PathBuf> = (0..=6)
        .map(|index| temporary.path().join(format!("wt{index}")))
        .collect();
    for worktree in &worktrees {
        fs::create_dir(worktree).unwrap();
    }
    let _broker = RunningBroker::start(&state, &[("jobs", 1)]);
    earn_batches_of_four(&state, temporary.path(), "repo-batch");
    let entered_hold = temporary.path().join("hold-entered");
    let release_hold = temporary.path().join("hold-release");
    let entered_gate = temporary.path().join("gate-entered");
    let release_gate = temporary.path().join("gate-release");
    let _releases = ReleaseFiles(vec![release_hold.clone(), release_gate.clone()]);
    submit_ok(
        &state,
        &Submission {
            run_id: "hold-slot",
            kind: "check",
            repository: "repo-hold",
            checkout: &worktrees[0],
            command: blocking_command(&entered_hold, &release_hold, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered_hold.exists());

    let gate = blocking_command(&entered_gate, &release_gate, None);
    let declared = r#"_AGCOORD_GATE_ENVIRONMENT=["GATE_MODE","GATE_UNSET"]"#;
    let submissions: [(&str, &[&str]); 6] = [
        ("land-1", &[declared, "GATE_MODE=a", "NOISE=1"]),
        // The same declared values: what differs is not declared.
        ("land-2", &[declared, "GATE_MODE=a", "NOISE=2"]),
        // A different declared value.
        ("land-3", &[declared, "GATE_MODE=b", "NOISE=1"]),
        // A declared variable the leader leaves unset.
        ("land-4", &[declared, "GATE_MODE=a", "GATE_UNSET="]),
        // Another declaration with the same values.
        (
            "land-5",
            &[r#"_AGCOORD_GATE_ENVIRONMENT=["GATE_MODE"]"#, "GATE_MODE=a"],
        ),
        // No declaration: this gate would receive NOISE too.
        ("land-6", &["GATE_MODE=a", "NOISE=1"]),
    ];
    for (index, (run_id, environment)) in submissions.into_iter().enumerate() {
        let submitted = submit_batch_land_with(
            &state,
            run_id,
            &worktrees[index + 1],
            &format!("feat/{run_id}"),
            &(101 + index).to_string(),
            &gate,
            environment,
        );
        assert!(
            submitted.status.success(),
            "{}",
            String::from_utf8_lossy(&submitted.stderr)
        );
    }
    fs::write(&release_hold, "release").unwrap();
    wait_for(|| entered_gate.exists());

    let recorded = fs::read_to_string(worktrees[1].join("agcoord-test-land-python.argv")).unwrap();
    let arguments: Vec<&str> = recorded.lines().collect();
    let offered = arguments
        .iter()
        .position(|argument| *argument == "--batch-candidates-json")
        .expect("the leader is offered its compatible candidates");
    let candidates: Value = serde_json::from_str(arguments[offered + 1]).unwrap();
    let offered_ids: Vec<&str> = candidates
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(offered_ids, vec!["land-2"]);

    // A claim is held to the same rule, whatever the worker asks for.
    let leader = status(&state, "land-1");
    let pid = leader["worker_pid"].as_u64().unwrap().to_string();
    let token: String = rusqlite::Connection::open(state.join("queue.sqlite3"))
        .unwrap()
        .query_row(
            "SELECT worker_start_token FROM runs WHERE run_id = 'land-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let claimed = Command::new(BROKER)
        .args([
            "claim-batch",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            "land-1",
            "--worker-pid",
            &pid,
            "--worker-start-token",
            &token,
            "--checkout",
            leader["checkout"].as_str().unwrap(),
            "--head",
            leader["head_sha"].as_str().unwrap(),
            "--members-json",
            r#"["land-3","land-4","land-5","land-6","land-2"]"#,
        ])
        .output()
        .unwrap();
    assert!(
        claimed.status.success(),
        "{}",
        String::from_utf8_lossy(&claimed.stderr)
    );
    let claimed: Value = serde_json::from_slice(&claimed.stdout).unwrap();
    let claimed_ids: Vec<&str> = claimed["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(claimed_ids, vec!["land-1", "land-2"]);
    for run_id in ["land-3", "land-4", "land-5", "land-6"] {
        assert_eq!(status(&state, run_id)["status"], "queued", "{run_id}");
    }

    // Only a digest of the compared variables is kept, never a value.
    let database = rusqlite::Connection::open(state.join("queue.sqlite3")).unwrap();
    let digest: String = database
        .query_row(
            "SELECT digest FROM gate_environment_digests WHERE run_id = 'land-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(digest.len(), 64);
    assert!(digest.bytes().all(|byte| byte.is_ascii_hexdigit()));
    let leader_record: String = database
        .query_row(
            "SELECT original_environment_json FROM land_batch_members
             WHERE member_run_id = 'land-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(leader_record, "{}");
}

#[test]
fn a_batch_follower_keeps_no_environment_once_it_ends_or_leaves_the_batch() {
    let temporary = TestDirectory::new("land-batch-follower-environment");
    let state = temporary.path().join("state");
    let worktrees: Vec<PathBuf> = (0..=4)
        .map(|index| temporary.path().join(format!("wt{index}")))
        .collect();
    for worktree in &worktrees {
        fs::create_dir(worktree).unwrap();
    }
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    earn_batches_of_four(&state, temporary.path(), "repo-batch");
    let entered_hold = temporary.path().join("hold-entered");
    let release_hold = temporary.path().join("hold-release");
    let entered_gate = temporary.path().join("gate-entered");
    let release_gate = temporary.path().join("gate-release");
    let _releases = ReleaseFiles(vec![release_hold.clone(), release_gate.clone()]);
    submit_ok(
        &state,
        &Submission {
            run_id: "hold-slot",
            kind: "check",
            repository: "repo-hold",
            checkout: &worktrees[0],
            command: blocking_command(&entered_hold, &release_hold, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered_hold.exists());
    let gate = blocking_command(&entered_gate, &release_gate, None);
    for (index, worktree) in worktrees.iter().enumerate().skip(1) {
        let run_id = format!("land-{index}");
        let submitted = submit_batch_land_with(
            &state,
            &run_id,
            worktree,
            &format!("feat/{run_id}"),
            &(100 + index).to_string(),
            &gate,
            &[
                r#"_AGCOORD_GATE_ENVIRONMENT=["GATE_MODE"]"#,
                "GATE_MODE=a",
                "FOLLOWER_SECRET=kept-only-while-needed",
            ],
        );
        assert!(
            submitted.status.success(),
            "{}",
            String::from_utf8_lossy(&submitted.stderr)
        );
    }
    fs::write(&release_hold, "release").unwrap();
    wait_for(|| entered_gate.exists());

    let leader = status(&state, "land-1");
    let pid = leader["worker_pid"].as_u64().unwrap().to_string();
    let database = rusqlite::Connection::open(state.join("queue.sqlite3")).unwrap();
    let token: String = database
        .query_row(
            "SELECT worker_start_token FROM runs WHERE run_id = 'land-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let checkout = leader["checkout"].as_str().unwrap().to_owned();
    let head = leader["head_sha"].as_str().unwrap().to_owned();
    let identity = [
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-1",
        "--worker-pid",
        &pid,
        "--worker-start-token",
        &token,
        "--checkout",
        &checkout,
        "--head",
        &head,
    ];
    let claimed = Command::new(BROKER)
        .arg("claim-batch")
        .args(identity)
        .args(["--members-json", r#"["land-2","land-3","land-4"]"#])
        .output()
        .unwrap();
    assert!(
        claimed.status.success(),
        "{}",
        String::from_utf8_lossy(&claimed.stderr)
    );
    let claimed: Value = serde_json::from_slice(&claimed.stdout).unwrap();
    let claimed_ids: Vec<&str> = claimed["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(claimed_ids, vec!["land-1", "land-2", "land-3", "land-4"]);
    let kept = |run_id: &str| -> Option<String> {
        database
            .query_row(
                "SELECT original_environment_json FROM land_batch_members WHERE member_run_id = ?1",
                [run_id],
                |row| row.get(0),
            )
            .optional()
            .unwrap()
    };
    for run_id in ["land-2", "land-3", "land-4"] {
        assert!(
            kept(run_id).unwrap().contains("FOLLOWER_SECRET"),
            "{run_id} keeps its environment while it may be requeued"
        );
    }
    let finish = |member: &str, exit_status: &str| {
        let finished = Command::new(BROKER)
            .arg("batch-finish")
            .args(identity)
            .args([
                "--member-run-id",
                member,
                "--exit-status",
                exit_status,
                "--gate-exit-status",
                exit_status,
            ])
            .output()
            .unwrap();
        assert!(
            finished.status.success(),
            "{}",
            String::from_utf8_lossy(&finished.stderr)
        );
    };
    // Published and failed followers end inside the batch.
    finish("land-2", "0");
    assert_eq!(status(&state, "land-2")["status"], "passed");
    assert_eq!(kept("land-2").as_deref(), Some("{}"));
    finish("land-3", "1");
    assert_ne!(status(&state, "land-3")["status"], "running");
    assert_eq!(kept("land-3").as_deref(), Some("{}"));

    // A cancelled follower ends with its leader.
    for run_id in ["land-4", "land-1"] {
        assert!(
            Command::new(BROKER)
                .args([
                    "cancel",
                    "--state-dir",
                    state_argument(&state),
                    "--run-id",
                    run_id
                ])
                .status()
                .unwrap()
                .success()
        );
    }
    fs::write(&release_gate, "release").unwrap();
    wait_status(&state, "land-1", "cancelled");
    wait_status(&state, "land-4", "cancelled");
    assert_eq!(kept("land-4").as_deref(), Some("{}"));
    let left: Vec<String> = database
        .prepare(
            "SELECT member_run_id FROM land_batch_members WHERE original_environment_json != '{}'",
        )
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<std::result::Result<_, _>>()
        .unwrap();
    assert!(left.is_empty(), "environments left in the spool: {left:?}");

    // A spool written before this rule is cleared when the next broker starts.
    database
        .execute(
            "UPDATE land_batch_members SET original_environment_json = '{\"FOLLOWER_SECRET\":\"stale\"}'
             WHERE member_run_id = 'land-2'",
            [],
        )
        .unwrap();
    assert!(broker.terminate().success());
    let _restarted = RunningBroker::start(&state, &[("jobs", 1)]);
    wait_for(|| kept("land-2").as_deref() == Some("{}"));
}

#[test]
fn a_declared_gate_in_a_pool_names_its_variables_to_the_executor_and_batches_on_them() {
    let temporary = TestDirectory::new("pool-gate-environment");
    let state = temporary.path().join("state");
    let worktrees: Vec<PathBuf> = (0..=4)
        .map(|index| temporary.path().join(format!("wt{index}")))
        .collect();
    for worktree in &worktrees {
        fs::create_dir(worktree).unwrap();
    }
    // The executor records its own environment and then runs the carried command.
    let executor = temporary.path().join("agcoord-test-executor");
    fs::write(
        &executor,
        "#!/bin/sh\nenv >\"$0.$AGCOORD_RUN_ID.environment\"\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    write_overflow_config(
        &state,
        json!({
            "name": "elsewhere",
            "capacities": {"jobs": 1},
            "executor": [executor.to_str().unwrap()],
            "wait_threshold": 0,
            "max_runtime": 60,
        }),
    );
    fs::write(state.join("gate.json"), r#"{"gate_path":"/host-only/bin"}"#).unwrap();
    let _broker = RunningBroker::start(&state, &[("jobs", 4)]);
    let entered_hold = temporary.path().join("hold-entered");
    let release_hold = temporary.path().join("hold-release");
    let entered_gate = temporary.path().join("gate-entered");
    let release_gate = temporary.path().join("gate-release");
    let _releases = ReleaseFiles(vec![release_hold.clone(), release_gate.clone()]);
    let pool_only = [
        ("_AGCOORD_OVERFLOW", "1"),
        ("_AGCOORD_RUNTIMES", r#"["elsewhere"]"#),
    ];
    let hold = Submission {
        run_id: "hold-pool",
        kind: "check",
        repository: "repo-hold",
        checkout: &worktrees[0],
        command: blocking_command(&entered_hold, &release_hold, None),
        gate_run_id: None,
    };
    assert_submitted(
        &hold,
        submit_in_worktree(&state, &hold, &[], &pool_only, None),
    );
    wait_for(|| entered_hold.exists());

    let gate = blocking_command(&entered_gate, &release_gate, None);
    let declared = r#"_AGCOORD_GATE_ENVIRONMENT=["GATE_MODE"]"#;
    let placed = ["_AGCOORD_OVERFLOW=1", r#"_AGCOORD_RUNTIMES=["elsewhere"]"#];
    let submissions: [(&str, [&str; 3]); 4] = [
        ("land-1", [declared, "GATE_MODE=a", "CHECK_MODE=strict"]),
        ("land-2", [declared, "GATE_MODE=a", "CHECK_MODE=lenient"]),
        ("land-3", [declared, "GATE_MODE=b", "CHECK_MODE=strict"]),
        (
            "land-4",
            ["UNDECLARED=1", "GATE_MODE=a", "CHECK_MODE=strict"],
        ),
    ];
    for (index, (run_id, environment)) in submissions.into_iter().enumerate() {
        let environment: Vec<&str> = environment.into_iter().chain(placed).collect();
        let submitted = submit_batch_land_with(
            &state,
            run_id,
            &worktrees[index + 1],
            &format!("feat/{run_id}"),
            &(101 + index).to_string(),
            &gate,
            &environment,
        );
        assert!(
            submitted.status.success(),
            "{}",
            String::from_utf8_lossy(&submitted.stderr)
        );
    }
    fs::write(&release_hold, "release").unwrap();
    wait_for(|| entered_gate.exists());
    assert_eq!(status(&state, "land-1")["pool"], "elsewhere");

    // The executor keeps the submitter's whole environment, which holds its credentials,
    // and learns which names the repository declares.
    let seen = fs::read_to_string(
        temporary
            .path()
            .join("agcoord-test-executor.land-1.environment"),
    )
    .unwrap();
    let seen: Vec<&str> = seen.lines().collect();
    assert!(
        seen.contains(&r#"AGCOORD_OVERFLOW_GATE_ENVIRONMENT=["GATE_MODE"]"#),
        "{seen:?}"
    );
    assert!(seen.contains(&"GATE_MODE=a"));
    assert!(seen.contains(&"CHECK_MODE=strict"));
    assert!(!seen.contains(&"PATH=/host-only/bin"));

    // Only the request with the same declared values may share the gate.
    let recorded = fs::read_to_string(worktrees[1].join("agcoord-test-land-python.argv")).unwrap();
    let arguments: Vec<&str> = recorded.lines().collect();
    let offered = arguments
        .iter()
        .position(|argument| *argument == "--batch-candidates-json")
        .expect("the leader is offered its compatible candidate");
    let candidates: Value = serde_json::from_str(arguments[offered + 1]).unwrap();
    let offered_ids: Vec<&str> = candidates
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(offered_ids, vec!["land-2"]);

    for run_id in ["land-4", "land-3", "land-2", "land-1"] {
        json_output(&[
            "cancel",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            run_id,
        ]);
    }
    wait_for(|| status(&state, "land-1")["status"] == "cancelled");
}

#[test]
fn a_malformed_or_misplaced_gate_environment_is_refused_at_submission() {
    let temporary = TestDirectory::new("gate-environment-refusals");
    let state = temporary.path().join("state");
    let worktree = temporary.path().join("wt");
    fs::create_dir(&worktree).unwrap();
    let _broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let gate = vec!["/bin/true".to_owned()];
    for (index, declared) in [
        "not json",
        r#"{"GATE_MODE":"a"}"#,
        r#"["GATE_MODE",1]"#,
        r#"["B","A"]"#,
        r#"["A","A"]"#,
        r#"["1A"]"#,
        r#"["A=B"]"#,
        r#"[""]"#,
        r#"["TMPDIR"]"#,
        r#"["AGCOORD_RUN_ID"]"#,
        r#"["_AGCOORD_OVERFLOW"]"#,
    ]
    .into_iter()
    .enumerate()
    {
        let refused = submit_batch_land_with(
            &state,
            &format!("land-{index}"),
            &worktree,
            "feat/refused",
            "101",
            &gate,
            &[&format!("_AGCOORD_GATE_ENVIRONMENT={declared}")],
        );
        assert!(!refused.status.success(), "{declared}");
        let message = String::from_utf8_lossy(&refused.stderr);
        assert!(message.contains("broker-submission-invalid"), "{message}");
        assert!(message.contains("gate environment must be"), "{message}");
    }
    let misplaced = Command::new(BROKER)
        .args([
            "submit",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            "check-1",
            "--kind",
            "check",
            "--label",
            "check",
            "--repository-id",
            "repo",
            "--repository",
            "repo",
            "--worktree-id",
            "worktree",
            "--checkout",
            worktree.to_str().unwrap(),
            "--branch",
            "feat/refused",
            "--resource",
            "jobs=1",
            "--caller-pid",
            &std::process::id().to_string(),
            "--env",
            r#"_AGCOORD_GATE_ENVIRONMENT=["GATE_MODE"]"#,
            "--",
            "/bin/true",
        ])
        .output()
        .unwrap();
    assert!(!misplaced.status.success());
    assert!(
        String::from_utf8_lossy(&misplaced.stderr)
            .contains("only a full or land gate takes a gate environment")
    );
}

#[test]
fn a_batch_member_that_ends_already_has_the_batch_log() {
    exercise_batch_member_log_retry(false);
}

#[test]
fn graceful_stop_hands_deferred_batch_log_to_the_replacement_owner() {
    exercise_batch_member_log_retry(true);
}

fn exercise_batch_member_log_retry(restart_broker: bool) {
    let temporary = TestDirectory::new("land-batch-member-log");
    let state = temporary.path().join("state");
    let worktrees: Vec<PathBuf> = (1..=5)
        .map(|index| temporary.path().join(format!("wt{index}")))
        .collect();
    for worktree in &worktrees {
        fs::create_dir(worktree).unwrap();
    }
    {
        let mut seeding = RunningBroker::start(&state, &[("jobs", 1)]);
        earn_batches_of_four(&state, temporary.path(), "repo-batch");
        assert!(seeding.terminate().success());
    }
    // The broker stops itself right after each commit that ends a run.
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1)],
        &["--stop-after", "finish-commit"],
    );
    let entered_hold = temporary.path().join("hold-entered");
    let release_hold = temporary.path().join("hold-release");
    let entered_gate = temporary.path().join("gate-entered");
    let release_gate = temporary.path().join("gate-release");
    let _releases = ReleaseFiles(vec![release_hold.clone(), release_gate.clone()]);
    submit_ok(
        &state,
        &Submission {
            run_id: "hold-slot",
            kind: "check",
            repository: "repo-hold",
            checkout: &worktrees[0],
            command: blocking_command(&entered_hold, &release_hold, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered_hold.exists());

    // The leader's gate prints a line, then fails once it is released.
    let gate = vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        format!(
            "echo 'combined gate output'; touch \"$1\"; {}; exit 3",
            hold_until_released("\"$2\"")
        ),
        "agcoord-test".to_owned(),
        entered_gate.to_str().unwrap().to_owned(),
        release_gate.to_str().unwrap().to_owned(),
    ];
    for (index, run_id) in ["land-1", "land-2", "land-3", "land-4"]
        .into_iter()
        .enumerate()
    {
        let branch = format!("feat/{run_id}");
        let request = (101 + index).to_string();
        submit_batch_land(
            &state,
            run_id,
            &worktrees[index + 1],
            &branch,
            &request,
            &gate,
        );
    }
    fs::write(&release_hold, "release").unwrap();
    wait_until_stopped(&broker, || {
        status(&state, "hold-slot")["status"] == "passed"
    });
    signal_process(broker.pid(), "-CONT");
    wait_for(|| entered_gate.exists());

    let leader = status(&state, "land-1");
    let pid = leader["worker_pid"].as_u64().unwrap().to_string();
    let token: String = rusqlite::Connection::open(state.join("queue.sqlite3"))
        .unwrap()
        .query_row(
            "SELECT worker_start_token FROM runs WHERE run_id = 'land-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let identity = [
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-1",
        "--worker-pid",
        &pid,
        "--worker-start-token",
        &token,
        "--checkout",
        leader["checkout"].as_str().unwrap(),
        "--head",
        leader["head_sha"].as_str().unwrap(),
    ];
    let claimed = Command::new(BROKER)
        .arg("claim-batch")
        .args(identity)
        .args(["--members-json", r#"["land-2","land-3","land-4"]"#])
        .output()
        .unwrap();
    assert!(
        claimed.status.success(),
        "{}",
        String::from_utf8_lossy(&claimed.stderr)
    );

    let reason = "operator cancelled this batch member";
    let requested = json_output(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-2",
        "--reason",
        reason,
    ]);
    assert_eq!(requested["cancellation_reason"], reason);
    assert_eq!(requested["status"], "running");

    // The process can copy the whole leader log but cannot grow the resulting file.
    let source = OpenOptions::new()
        .write(true)
        .open(state.join("logs/land-1.log"))
        .unwrap();
    let original_len = source.metadata().unwrap().len();
    let limit = fs::metadata(state.join("queue.sqlite3-wal")).unwrap().len() + MIB;
    source.set_len(limit).unwrap();
    assert_eq!(
        std::os::unix::fs::FileExt::write_at(&source, b"\n", limit - 1).unwrap(),
        1
    );
    let mut limited = Command::new(BROKER);
    limited.arg("batch-finish").args(identity).args([
        "--member-run-id",
        "land-2",
        "--exit-status",
        "0",
        "--gate-exit-status",
        "0",
    ]);
    // SAFETY: only signal disposition and resource limits of the new child are changed.
    unsafe {
        limited.pre_exec(move || {
            if libc::signal(libc::SIGXFSZ, libc::SIG_IGN) == libc::SIG_ERR
                || libc::setrlimit(
                    libc::RLIMIT_FSIZE,
                    &libc::rlimit {
                        rlim_cur: limit,
                        rlim_max: limit,
                    },
                ) != 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let deferred = limited.output().unwrap();
    source.set_len(original_len).unwrap();
    assert!(
        deferred.status.success(),
        "{}",
        String::from_utf8_lossy(&deferred.stderr)
    );
    assert!(
        deferred.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&deferred.stderr)
    );
    let receipt: Value = serde_json::from_slice(&deferred.stdout).unwrap();
    let still_running = status(&state, "land-2");
    assert_eq!(receipt, still_running);
    assert_eq!(still_running["status"], "running");
    assert_eq!(still_running["cancellation_reason"], reason);
    assert!(!state.join("logs/land-2.log").exists());

    // The leader reports a member's result; that command stops right after the member's
    // terminal commit, where a follower of the member can first see its cancellation.
    let finished = Command::new(BROKER)
        .arg("batch-finish")
        .args(identity)
        .args([
            "--member-run-id",
            "land-2",
            "--exit-status",
            "0",
            "--gate-exit-status",
            "0",
            "--crash-after",
            "finish-commit",
        ])
        .output()
        .unwrap();
    assert_eq!(
        finished.status.code(),
        Some(86),
        "{}",
        String::from_utf8_lossy(&finished.stderr)
    );
    let member = status(&state, "land-2");
    assert_eq!(member["status"], "cancelled");
    assert_eq!(member["cancellation_reason"], reason);
    let log = follower_log(&state, "land-2");
    assert!(log.contains("combined gate output\n"), "{log:?}");
    assert!(
        log.ends_with(&format!("AGCoord: cancellation requested: {reason}\n")),
        "{log:?}"
    );

    // The leader's gate fails while the other members are still in its batch, so they end
    // with the leader. One of them has a directory where its log would be, so the batch log
    // cannot be copied there: the member still ends, and the broker reports the failure.
    let unwritable = state.join("logs").join("land-4.log");
    fs::create_dir(&unwritable).unwrap();
    json_output(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-3",
        "--reason",
        reason,
    ]);
    json_output(&[
        "report",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-1",
        "--worker-pid",
        &pid,
        "--worker-start-token",
        &token,
        "--exit-status",
        "3",
    ]);
    let blocked_member_log = state.join("logs/land-3.log");
    fs::create_dir(&blocked_member_log).unwrap();
    let owner_pid = broker.pid();
    fs::write(&release_gate, "release").unwrap();
    wait_until_stopped(&broker, || status(&state, "land-1")["status"] == "failed");
    assert_eq!(status(&state, "land-3")["status"], "running");
    signal_process(owner_pid, "-CONT");

    // This check only fits after the leader releases the single job slot.
    submit_check(
        &state,
        &worktrees[0],
        "unrelated",
        "repo-unrelated",
        vec!["/bin/true".to_owned()],
        &[],
    );
    wait_until_stopped(&broker, || {
        status(&state, "unrelated")["status"] == "passed"
    });
    assert_eq!(status(&state, "land-3")["status"], "running");
    assert_eq!(snapshot(&state).unwrap()["broker_pid"], owner_pid);

    let stopped_stderr = if restart_broker {
        broker.signal_terminate();
        signal_process(owner_pid, "-CONT");
        let deadline = Instant::now() + HANG_GUARD;
        while broker.is_running() {
            assert!(
                Instant::now() < deadline,
                "graceful stop hung waiting for a deferred log for {HANG_GUARD:?}"
            );
            thread::sleep(Duration::from_millis(20));
        }
        let (exit, stderr) = broker.terminate_with_stderr();
        assert!(exit.success(), "{stderr}");
        assert!(blocked_member_log.is_dir());
        assert!(
            snapshot(&state).is_none(),
            "the old broker still owns the spool"
        );
        assert_eq!(status(&state, "land-3")["status"], "running");

        broker = RunningBroker::start(&state, &[("jobs", 1)]);
        assert_eq!(snapshot(&state).unwrap()["broker_pid"], broker.pid());
        assert_eq!(status(&state, "land-3")["status"], "running");
        stderr
    } else {
        signal_process(owner_pid, "-CONT");
        String::new()
    };
    fs::remove_dir(blocked_member_log).unwrap();
    let member = wait_status(&state, "land-3", "cancelled");
    assert_eq!(member["exit_status"], 130);
    assert_eq!(member["cancellation_reason"], reason);
    let log = follower_log(&state, "land-3");
    assert!(log.contains("combined gate output\n"), "{log:?}");
    assert!(
        log.ends_with(&format!("AGCoord: cancellation requested: {reason}\n")),
        "{log:?}"
    );
    assert_eq!(member["log_bytes"], log.len());
    assert_eq!(status(&state, "land-4")["status"], "failed");
    assert!(unwritable.is_dir());
    assert_eq!(snapshot(&state).unwrap()["broker_pid"], broker.pid());
    let (exit, stderr) = broker.terminate_with_stderr();
    assert!(exit.success(), "{stderr}");
    let stderr = stopped_stderr + &stderr;
    assert!(stderr.contains("broker-batch-log-unavailable"), "{stderr}");
    let reported = format!(
        "AGCoord: incident: cannot copy the log of batch leader land-1 at {} to member land-4 \
         at {}: ",
        state.join("logs").join("land-1.log").display(),
        unwritable.display()
    );
    assert!(stderr.contains(&reported), "{stderr}");
}

#[test]
fn batch_slice_gate_verifies_real_heads_through_both_bisection_orders() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    let python = String::from_utf8(
        Command::new("python3")
            .args(["-c", "import sys; print(sys.executable)"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_owned();
    for bad in ["", "1", "2"] {
        let temporary = TestDirectory::new("slice-gate-bisect");
        let base = temporary.path();
        let setup = Command::new(&python)
            .current_dir(root)
            .args([
                "-c",
                r#"
import json, sys
from pathlib import Path
sys.path.insert(0, 'tests')
from test_land_batch import _setup_remote_and_worktrees, _install_stateful_gh
base = Path(sys.argv[1])
remote, state, checkouts, prs = _setup_remote_and_worktrees(base, [
    {'pr': n, 'branch': f'feat/p{n}', 'files': {f'p{n}.txt': 'yes\n'}} for n in (1, 2)
])
bin_dir = _install_stateful_gh(base, remote, state, base / 'gh.jsonl')
print(json.dumps({'remote': str(remote), 'state': str(state), 'bin': str(bin_dir),
                  'checkouts': {str(n): str(p) for n, p in checkouts.items()}, 'prs': prs}))
"#,
                base.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            setup.status.success(),
            "{}",
            String::from_utf8_lossy(&setup.stderr)
        );
        let config: Value = serde_json::from_slice(&setup.stdout).unwrap();
        let wt1 = PathBuf::from(config["checkouts"]["1"].as_str().unwrap());
        let state = base.join("broker-state");
        fs::create_dir_all(&state).unwrap();
        fs::write(
            state.join("config.json"),
            json!({"native_broker": {
                "path": client_broker(base), "allow_development": true
            }})
            .to_string(),
        )
        .unwrap();
        let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
        earn_batches_of_four(&state, base, "repo-slice");
        let hold_release = base.join("hold-release");
        let _releases = ReleaseFiles(vec![hold_release.clone()]);
        submit_ok(
            &state,
            &Submission {
                run_id: "hold-slice",
                kind: "check",
                repository: "repo-slice",
                checkout: &wt1,
                command: held_until(&hold_release),
                gate_run_id: None,
            },
        );
        // The hold has no timer of its own, so both lands queue behind it and are gated together.
        wait_status(&state, "hold-slice", "running");
        let gate = base.join("gate.py");
        let gate_log = base.join("gates.jsonl");
        fs::write(&gate, r#"
import json, os, subprocess, sys
from pathlib import Path
from agcoord.queue import CoordinatorClient
head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True).strip()
args = [sys.executable, '-m', 'agcoord', '--json', 'verify-admission',
        '--state-dir', os.environ['AGCOORD_STATE_DIR'], '--checkout', os.getcwd(),
        '--run-id', os.environ['AGCOORD_RUN_ID'], '--kind', 'land',
        '--worker-pid', str(os.getppid()), '--head-sha']
good = subprocess.run(args + [head], capture_output=True, text=True)
wrong = subprocess.run(args + ['f' * 40], capture_output=True, text=True)
row = CoordinatorClient(state_dir=os.environ['AGCOORD_STATE_DIR']).admitted_run_status(os.environ['AGCOORD_RUN_ID'])
with open(os.environ['SLICE_GATE_LOG'], 'a') as stream:
    stream.write(json.dumps({'head': head, 'slice': row['batch_slice'], 'good': good.returncode,
                             'wrong': wrong.returncode, 'wrong_error': wrong.stderr}) + '\n')
if good.returncode or not wrong.returncode:
    sys.exit(91)
if os.environ['BAD_PR'] and Path('p' + os.environ['BAD_PR'] + '.txt').exists():
    sys.exit(5)
"#).unwrap();
        let path = format!(
            "{}:{}",
            config["bin"].as_str().unwrap(),
            std::env::var("PATH").unwrap()
        );
        for pr in [1, 2] {
            let id = format!("land-slice-{pr}");
            let branch = format!("feat/p{pr}");
            let checkout = config["checkouts"][pr.to_string()].as_str().unwrap();
            let head = config["prs"][pr.to_string()]["headRefOid"]
                .as_str()
                .unwrap();
            let result = Command::new(BROKER)
                .args([
                    "submit",
                    "--state-dir",
                    state_argument(&state),
                    "--run-id",
                    &id,
                    "--kind",
                    "land",
                    "--label",
                    &id,
                    "--repository-id",
                    "repo-slice",
                    "--repository",
                    "repo-slice",
                    "--worktree-id",
                    &format!("wt-{pr}"),
                    "--checkout",
                    checkout,
                    "--branch",
                    &branch,
                    "--head",
                    head,
                    "--resource",
                    "jobs=1",
                    "--caller-pid",
                    &std::process::id().to_string(),
                    "--publication-adapter",
                    "github",
                    "--publication-request-json",
                    &pr.to_string(),
                    "--env",
                    &format!("_AGCOORD_LAND_PYTHON={python}"),
                    "--env",
                    &format!("PATH={path}"),
                    "--env",
                    &format!("PYTHONPATH={}", root.join("src").display()),
                    "--env",
                    &format!("SLICE_GATE_LOG={}", gate_log.display()),
                    "--env",
                    &format!("BAD_PR={bad}"),
                    "--",
                    &python,
                    gate.to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
        }
        fs::write(&hold_release, b"").unwrap();
        for pr in [1, 2] {
            let id = format!("land-slice-{pr}");
            let expected = if bad == pr.to_string() {
                "failed"
            } else {
                "passed"
            };
            let row = wait_status(&state, &id, expected);
            if expected == "failed" {
                assert_eq!(row["failure_reason"], "gate-failed");
            }
            assert!(row["batch_slice"].is_null());
        }
        let gates: Vec<Value> = fs::read_to_string(&gate_log)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let expected: Vec<Vec<usize>> = if bad.is_empty() {
            vec![vec![1, 2]]
        } else if bad == "1" {
            vec![vec![1, 2], vec![1], vec![2]]
        } else {
            vec![vec![1, 2], vec![1]]
        };
        assert_eq!(gates.len(), expected.len());
        for (observed, members) in gates.iter().zip(expected) {
            assert_eq!(observed["good"], 0, "{observed}");
            assert_ne!(observed["wrong"], 0);
            assert_eq!(
                serde_json::from_str::<Value>(observed["wrong_error"].as_str().unwrap()).unwrap()["code"],
                "broker-admission-mismatch"
            );
            assert_eq!(observed["slice"]["gating_head_sha"], observed["head"]);
            let expected_members: Vec<Value> = members
                .into_iter()
                .map(|pr| {
                    json!({
                        "run_id": format!("land-slice-{pr}"), "branch": format!("feat/p{pr}"),
                        "head_sha": config["prs"][pr.to_string()]["headRefOid"],
                        "original_checkout": config["checkouts"][pr.to_string()],
                        "publication": {"adapter": "github", "request": pr}
                    })
                })
                .collect();
            assert_eq!(observed["slice"]["members"], json!(expected_members));
        }
        let prs: Value =
            serde_json::from_slice(&fs::read(config["state"].as_str().unwrap()).unwrap()).unwrap();
        for pr in [1, 2] {
            assert_eq!(
                prs[pr.to_string()]["state"],
                if bad == pr.to_string() {
                    "OPEN"
                } else {
                    "MERGED"
                }
            );
        }
        assert!(broker.terminate().success());
    }
}

#[test]
fn unified_runtimes_filter_capabilities_and_propagate_privileged_placement() {
    let temporary = TestDirectory::new("unified-runtime-capabilities");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    let records = temporary.path().join("records");
    fs::create_dir(&records).unwrap();
    let executor = temporary.path().join("priv-executor");
    fs::write(
        &executor,
        format!(
            "#!/bin/sh\nprintf '%s:%s\\n' \"$AGCOORD_OVERFLOW_POOL\" \"${{AGCOORD_OVERFLOW_PRIVILEGED:-unset}}\" >\"{}/$AGCOORD_RUN_ID\"\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
            records.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();

    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "capabilities": ["kvm"],
            "overflow_pools": [
                {
                    "name": "cloud-run",
                    "capacities": {"jobs": 2, "cpu": 4},
                    "executor": [executor.to_str().unwrap()],
                    "wait_threshold": 1,
                    "max_runtime": 60,
                },
                {
                    "name": "batch-priv",
                    "capacities": {"jobs": 2, "cpu": 8},
                    "executor": [executor.to_str().unwrap()],
                    "wait_threshold": 1,
                    "max_runtime": 60,
                    "privileged": true,
                    "capabilities": ["ssd"],
                }
            ]
        }))
        .unwrap(),
    )
    .unwrap();

    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 2), ("cpu", 2)],
        &["--local-userns", "unavailable"],
    );

    let snap = snapshot(&state).unwrap();
    assert_eq!(snap["overflow_pools"][0]["name"], "cloud-run");
    assert_eq!(snap["overflow_pools"][0]["privileged"], false);
    assert_eq!(snap["overflow_pools"][0]["capabilities"], json!([]));
    assert_eq!(snap["overflow_pools"][1]["name"], "batch-priv");
    assert_eq!(snap["overflow_pools"][1]["privileged"], true);
    assert_eq!(
        snap["overflow_pools"][1]["capabilities"],
        json!(["bwrap", "ssd", "userns"])
    );

    // Unknown runtime, overflow runtime without _AGCOORD_OVERFLOW=1, and split resource+capability
    // combinations that no single runtime satisfies are refused at submission.
    let probe_sub = Submission {
        run_id: "check-refused",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec!["/bin/true".to_owned()],
        gate_run_id: None,
    };
    let unknown_rt = submit_in_worktree(
        &state,
        &probe_sub,
        &[("cpu", 1)],
        &[
            ("_AGCOORD_OVERFLOW", "1"),
            ("_AGCOORD_RUNTIMES", "[\"missing\"]"),
        ],
        None,
    );
    assert!(!unknown_rt.status.success());
    assert!(String::from_utf8_lossy(&unknown_rt.stderr).contains("broker-submission-invalid"));

    let conflict_no_overflow = submit_in_worktree(
        &state,
        &probe_sub,
        &[("cpu", 1)],
        &[("_AGCOORD_RUNTIMES", "[\"batch-priv\"]")],
        None,
    );
    assert!(!conflict_no_overflow.status.success());
    assert!(
        String::from_utf8_lossy(&conflict_no_overflow.stderr).contains("broker-submission-invalid")
    );

    let split_unsatisfied = submit_in_worktree(
        &state,
        &probe_sub,
        &[("cpu", 4)],
        &[
            ("_AGCOORD_OVERFLOW", "1"),
            ("_AGCOORD_CAPABILITIES", "[\"kvm\"]"),
        ],
        None,
    );
    assert!(!split_unsatisfied.status.success());
    assert!(
        String::from_utf8_lossy(&split_unsatisfied.stderr).contains("broker-resource-unavailable")
    );

    // Local run strips caller-spoofed AGCOORD_OVERFLOW_PRIVILEGED and satisfies configured "kvm".
    let local_out = temporary.path().join("local-priv");
    let local_cmd = format!(
        "printf '%s' \"${{AGCOORD_OVERFLOW_PRIVILEGED:-unset}}\" >\"{}\"",
        local_out.display()
    );
    let local_sub = Submission {
        run_id: "check-local-kvm",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec!["/bin/sh".to_owned(), "-c".to_owned(), local_cmd],
        gate_run_id: None,
    };
    assert_submitted(
        &local_sub,
        submit_in_worktree(
            &state,
            &local_sub,
            &[("cpu", 1)],
            &[
                ("AGCOORD_OVERFLOW_PRIVILEGED", "1"),
                ("_AGCOORD_CAPABILITIES", "[\"kvm\"]"),
            ],
            None,
        ),
    );
    let local_done = wait_status(&state, "check-local-kvm", "passed");
    assert_eq!(local_done["pool"], Value::Null);
    assert_eq!(fs::read_to_string(&local_out).unwrap(), "unset");

    // Requiring "userns" skips local (unavailable -> blocked_by capability:userns) and skips
    // unprivileged cloud-run, placing onto batch-priv with AGCOORD_OVERFLOW_PRIVILEGED=1.
    let userns_sub = Submission {
        run_id: "check-userns",
        kind: "check",
        repository: "repo-b",
        checkout: &checkout,
        command: vec!["/bin/true".to_owned()],
        gate_run_id: None,
    };
    assert_submitted(
        &userns_sub,
        submit_in_worktree(
            &state,
            &userns_sub,
            &[("cpu", 1)],
            &[
                ("_AGCOORD_OVERFLOW", "1"),
                ("_AGCOORD_CAPABILITIES", "[\"userns\"]"),
            ],
            None,
        ),
    );
    let waiting_userns = status(&state, "check-userns");
    assert_eq!(waiting_userns["blocked_by"], json!(["capability:userns"]));
    let finished_userns = wait_status(&state, "check-userns", "passed");
    assert_eq!(finished_userns["pool"], "batch-priv");
    assert_eq!(
        fs::read_to_string(records.join("check-userns")).unwrap(),
        "batch-priv:1\n"
    );

    // Explicit --runtime cloud-run skips idle local (blocked_by runtime:local) and runs with
    // AGCOORD_OVERFLOW_PRIVILEGED=0.
    let cloud_sub = Submission {
        run_id: "check-cloud-only",
        kind: "check",
        repository: "repo-c",
        checkout: &checkout,
        command: vec!["/bin/true".to_owned()],
        gate_run_id: None,
    };
    assert_submitted(
        &cloud_sub,
        submit_in_worktree(
            &state,
            &cloud_sub,
            &[("cpu", 1)],
            &[
                ("_AGCOORD_OVERFLOW", "1"),
                ("_AGCOORD_RUNTIMES", "[\"cloud-run\"]"),
            ],
            None,
        ),
    );
    let waiting_cloud = status(&state, "check-cloud-only");
    assert_eq!(waiting_cloud["blocked_by"], json!(["runtime:local"]));
    let finished_cloud = wait_status(&state, "check-cloud-only", "passed");
    assert_eq!(finished_cloud["pool"], "cloud-run");
    assert_eq!(
        fs::read_to_string(records.join("check-cloud-only")).unwrap(),
        "cloud-run:0\n"
    );

    // Ordinary overflow job without capability flags still places onto privileged pool cleanly.
    let ordinary_wide = Submission {
        run_id: "check-ordinary-wide",
        kind: "check",
        repository: "repo-d",
        checkout: &checkout,
        command: vec!["/bin/true".to_owned()],
        gate_run_id: None,
    };
    submit_overflow_ok(&state, &ordinary_wide, &[("cpu", 6)]);
    let finished_wide = wait_status(&state, "check-ordinary-wide", "passed");
    assert_eq!(finished_wide["pool"], "batch-priv");
    assert_eq!(
        fs::read_to_string(records.join("check-ordinary-wide")).unwrap(),
        "batch-priv:1\n"
    );

    assert!(broker.terminate().success());
}

#[test]
fn every_row_reports_the_runtimes_it_may_use_and_the_capabilities_it_requires() {
    let temporary = TestDirectory::new("allowed-runtimes");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    let executor = temporary.path().join("executor");
    fs::write(
        &executor,
        "#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    let pool = |name: &str| {
        json!({
            "name": name,
            "capacities": {"jobs": 2, "cpu": 4},
            "executor": [executor.to_str().unwrap()],
            "wait_threshold": 1,
            "max_runtime": 60,
        })
    };
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "capabilities": ["kvm"],
            "overflow_pools": [pool("zeta"), pool("alpha")],
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 2)]);

    // (run, placement environment, allowed_runtimes, required_capabilities)
    type Case<'a> = (&'a str, &'a [(&'a str, &'a str)], Value, Value);
    let cases: [Case<'_>; 6] = [
        (
            "check-unrestricted",
            &[("_AGCOORD_OVERFLOW", "1")],
            Value::Null,
            json!([]),
        ),
        ("check-no-overflow", &[], json!(["local"]), json!([])),
        (
            "check-selected",
            &[
                ("_AGCOORD_OVERFLOW", "1"),
                ("_AGCOORD_RUNTIMES", r#"["zeta","local","alpha"]"#),
            ],
            json!(["local", "alpha", "zeta"]),
            json!([]),
        ),
        (
            "check-pool-only",
            &[
                ("_AGCOORD_OVERFLOW", "1"),
                ("_AGCOORD_RUNTIMES", r#"["zeta"]"#),
            ],
            json!(["zeta"]),
            json!([]),
        ),
        (
            "check-capability",
            &[
                ("_AGCOORD_OVERFLOW", "1"),
                ("_AGCOORD_CAPABILITIES", r#"["kvm"]"#),
            ],
            Value::Null,
            json!(["kvm"]),
        ),
        (
            "check-local-capability",
            &[("_AGCOORD_CAPABILITIES", r#"["kvm"]"#)],
            json!(["local"]),
            json!(["kvm"]),
        ),
    ];
    for (run_id, environment, allowed, required) in &cases {
        let submission = Submission {
            run_id,
            kind: "check",
            repository: run_id,
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        };
        assert_submitted(
            &submission,
            submit_in_worktree(&state, &submission, &[("cpu", 1)], environment, None),
        );
        let accepted = status(&state, run_id);
        assert_eq!(accepted["allowed_runtimes"], *allowed, "{run_id} accepted");
        assert_eq!(accepted["required_capabilities"], *required, "{run_id}");
        let finished = wait_status(&state, run_id, "passed");
        assert_eq!(finished["allowed_runtimes"], *allowed, "{run_id} finished");
        assert_eq!(finished["required_capabilities"], *required, "{run_id}");
    }
    let listed = snapshot(&state).unwrap();
    for (run_id, _environment, allowed, required) in &cases {
        let row = listed["recent"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["run_id"] == *run_id)
            .unwrap();
        assert_eq!(row["allowed_runtimes"], *allowed, "{run_id} listed");
        assert_eq!(row["required_capabilities"], *required, "{run_id} listed");
    }
    assert!(broker.terminate().success());
}

#[test]
fn an_owner_records_where_rows_an_earlier_broker_accepted_may_run() {
    let temporary = TestDirectory::new("allowed-runtimes-upgrade");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    let executor = temporary.path().join("executor");
    fs::write(
        &executor,
        "#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "capabilities": ["kvm"],
            "overflow_pools": [{
                "name": "zeta",
                "capacities": {"jobs": 2, "cpu": 4},
                "executor": [executor.to_str().unwrap()],
                "wait_threshold": 1,
                "max_runtime": 60,
            }],
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1), ("cpu", 2)]);
    let submit_row = |run_id: &str, command: &[&str], environment: &[(&str, &str)]| {
        let submission = Submission {
            run_id,
            kind: "check",
            repository: run_id,
            checkout: &checkout,
            command: command.iter().map(|part| (*part).to_owned()).collect(),
            gate_run_id: None,
        };
        assert_submitted(
            &submission,
            submit_in_worktree(&state, &submission, &[("cpu", 1)], environment, None),
        );
    };
    submit_row(
        "check-ran-on-pool",
        &["/bin/true"],
        &[
            ("_AGCOORD_OVERFLOW", "1"),
            ("_AGCOORD_RUNTIMES", r#"["zeta"]"#),
        ],
    );
    assert_eq!(
        wait_status(&state, "check-ran-on-pool", "passed")["pool"],
        "zeta"
    );
    submit_row(
        "check-ran-here",
        &["/bin/true"],
        &[("_AGCOORD_OVERFLOW", "1")],
    );
    assert_eq!(
        wait_status(&state, "check-ran-here", "passed")["pool"],
        Value::Null
    );
    let release = temporary.path().join("release");
    let hold = format!(
        "while [ -d '{}' ] && [ ! -e '{}' ]; do sleep 0.05; done",
        temporary.path().display(),
        release.display()
    );
    submit_row("check-holder", &["/bin/sh", "-c", &hold], &[]);
    wait_status(&state, "check-holder", "running");
    submit_row(
        "check-waiting",
        &["/bin/true"],
        &[
            ("_AGCOORD_OVERFLOW", "1"),
            ("_AGCOORD_RUNTIMES", r#"["local"]"#),
            ("_AGCOORD_CAPABILITIES", r#"["kvm"]"#),
        ],
    );
    assert_eq!(status(&state, "check-waiting")["status"], "queued");
    broker.kill();

    // The spool as a broker that predates the record left it.
    Connection::open(state.join("queue.sqlite3"))
        .unwrap()
        .execute("DELETE FROM run_placement_scopes", [])
        .unwrap();

    let mut broker = RunningBroker::start(&state, &[("jobs", 1), ("cpu", 2)]);
    // A row that had started kept no environment: it reports the runtime it ran on.
    let on_pool = status(&state, "check-ran-on-pool");
    assert_eq!(on_pool["allowed_runtimes"], json!(["zeta"]));
    assert_eq!(on_pool["required_capabilities"], json!([]));
    let here = status(&state, "check-ran-here");
    assert_eq!(here["allowed_runtimes"], json!(["local"]));
    assert_eq!(here["required_capabilities"], json!([]));
    // A queued row still held its submission, which resolves as it would have then, and
    // keeps that answer once it has run.
    let queued = status(&state, "check-waiting");
    assert_eq!(queued["allowed_runtimes"], json!(["local"]));
    assert_eq!(queued["required_capabilities"], json!(["kvm"]));
    fs::write(&release, "").unwrap();
    let waiting = wait_status(&state, "check-waiting", "passed");
    assert_eq!(waiting["allowed_runtimes"], json!(["local"]));
    assert_eq!(waiting["required_capabilities"], json!(["kvm"]));
    assert!(snapshot(&state).is_some());
    assert!(broker.terminate().success());
}

#[test]
fn local_userns_probe_availability_controls_local_userns_admission() {
    let temporary = TestDirectory::new("local-userns-probe");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir_all(&state).unwrap();
    fs::create_dir(&checkout).unwrap();

    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 2), ("cpu", 2)],
        &["--local-userns", "available"],
    );
    let local_userns = Submission {
        run_id: "check-local-userns",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec!["/bin/true".to_owned()],
        gate_run_id: None,
    };
    assert_submitted(
        &local_userns,
        submit_in_worktree(
            &state,
            &local_userns,
            &[("cpu", 1)],
            &[("_AGCOORD_CAPABILITIES", "[\"userns\"]")],
            None,
        ),
    );
    let done = wait_status(&state, "check-local-userns", "passed");
    assert_eq!(done["pool"], Value::Null);
    assert!(broker.terminate().success());
}

#[test]
fn land_batch_retains_history_across_bisect_follower_views_and_requeue() {
    let temporary = TestDirectory::new("land-batch-history");
    let state = temporary.path().join("state");
    let wt1 = temporary.path().join("wt1");
    let wt2 = temporary.path().join("wt2");
    let wt3 = temporary.path().join("wt3");
    let wt4 = temporary.path().join("wt4");
    let wt5 = temporary.path().join("wt5");
    for wt in [&wt1, &wt2, &wt3, &wt4, &wt5] {
        fs::create_dir(wt).unwrap();
    }
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    earn_batches_of_four(&state, temporary.path(), "repo-batch-history");

    let entered_hold = temporary.path().join("hold-entered");
    let release_hold = temporary.path().join("hold-release");
    let entered_1 = temporary.path().join("leader1-entered");
    let release_1 = temporary.path().join("leader1-release");
    let entered_4 = temporary.path().join("leader4-entered");
    let release_4 = temporary.path().join("leader4-release");
    let _releases = ReleaseFiles(vec![
        release_hold.clone(),
        release_1.clone(),
        release_4.clone(),
    ]);
    submit_ok(
        &state,
        &Submission {
            run_id: "hold-slot",
            kind: "check",
            repository: "repo-batch-history",
            checkout: &wt1,
            command: blocking_command(&entered_hold, &release_hold, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered_hold.exists());

    let submit_custom_land = |run_id: &str, wt: &Path, branch: &str, pr: &str, cmd: Vec<String>| {
        if !wt.join(".git").exists() {
            for args in [
                vec!["init", "-q", "-b", branch],
                vec!["config", "user.name", "AGCoord test"],
                vec!["config", "user.email", "test@example.invalid"],
                vec!["commit", "-q", "--allow-empty", "-m", "initial"],
            ] {
                assert!(
                    Command::new("git")
                        .arg("-C")
                        .arg(wt)
                        .args(args)
                        .status()
                        .unwrap()
                        .success()
                );
            }
        }
        let head = String::from_utf8(
            Command::new("git")
                .arg("-C")
                .arg(wt)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_owned();
        let passthrough = wt.join(format!("agcoord-test-land-python-{run_id}"));
        fs::write(
            &passthrough,
            "#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
        )
        .unwrap();
        fs::set_permissions(&passthrough, fs::Permissions::from_mode(0o755)).unwrap();
        let mut arguments = vec![
            "submit".to_owned(),
            "--state-dir".to_owned(),
            state_argument(&state).to_owned(),
            "--run-id".to_owned(),
            run_id.to_owned(),
            "--kind".to_owned(),
            "land".to_owned(),
            "--label".to_owned(),
            run_id.to_owned(),
            "--repository-id".to_owned(),
            "repo-batch-history".to_owned(),
            "--repository".to_owned(),
            "repo-batch-history".to_owned(),
            "--worktree-id".to_owned(),
            format!("worktree-{run_id}"),
            "--checkout".to_owned(),
            wt.to_str().unwrap().to_owned(),
            "--branch".to_owned(),
            branch.to_owned(),
            "--head".to_owned(),
            head,
            "--resource".to_owned(),
            "jobs=1".to_owned(),
            "--caller-pid".to_owned(),
            std::process::id().to_string(),
            "--publication-adapter".to_owned(),
            "github".to_owned(),
            "--publication-request-json".to_owned(),
            pr.to_owned(),
            "--env".to_owned(),
            format!("_AGCOORD_LAND_PYTHON={}", passthrough.to_string_lossy()),
            "--".to_owned(),
        ];
        arguments.extend(cmd);
        let output = Command::new(BROKER).args(arguments).output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    };

    let shared_cmd = blocking_command(&entered_1, &release_1, None);
    let standalone_cmd = touch_command(&temporary.path().join("standalone-3"));
    submit_custom_land("land-1", &wt1, "feat/one", "201", shared_cmd.clone());
    submit_custom_land("land-2", &wt2, "feat/two", "202", shared_cmd.clone());
    submit_custom_land("land-3", &wt3, "feat/three", "203", standalone_cmd);
    submit_custom_land("land-4", &wt4, "feat/four", "204", shared_cmd);

    fs::write(&release_hold, b"").unwrap();
    wait_for(|| entered_1.exists());

    let leader_row = status(&state, "land-1");
    assert!(leader_row["batch"].is_null());
    let pid = leader_row["worker_pid"].as_u64().unwrap().to_string();
    let db = rusqlite::Connection::open(state.join("queue.sqlite3")).unwrap();
    let token: String = db
        .query_row(
            "SELECT worker_start_token FROM runs WHERE run_id = 'land-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let checkout_str = leader_row["checkout"].as_str().unwrap().to_owned();
    let head_str = leader_row["head_sha"].as_str().unwrap().to_owned();
    let identity = [
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-1",
        "--worker-pid",
        &pid,
        "--worker-start-token",
        &token,
        "--checkout",
        &checkout_str,
        "--head",
        &head_str,
    ];

    let claim = Command::new(BROKER)
        .arg("claim-batch")
        .args(identity)
        .args([
            "--target-branch",
            "main",
            "--members-json",
            r#"["land-2","land-4"]"#,
        ])
        .output()
        .unwrap();
    assert!(
        claim.status.success(),
        "{}",
        String::from_utf8_lossy(&claim.stderr)
    );

    // Reject unauthenticated and malformed step records.
    let mut bad_identity = identity;
    bad_identity[7] = "wrong-token";
    let unauth = Command::new(BROKER)
        .arg("record-batch-step")
        .args(bad_identity)
        .args([
            "--step-json",
            r#"{"member_run_ids":["land-1"],"outcome":"running"}"#,
        ])
        .output()
        .unwrap();
    assert!(!unauth.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&unauth.stderr).unwrap()["code"],
        "broker-land-identity-mismatch"
    );
    for invalid_step in [
        r#"{"member_run_ids":["land-3"],"outcome":"running"}"#,
        r#"{"member_run_ids":["land-1"],"outcome":"published"}"#,
        r#"{"member_run_ids":["land-1"],"outcome":"bisected","split":[0,1]}"#,
    ] {
        let rejected = Command::new(BROKER)
            .arg("record-batch-step")
            .args(identity)
            .args(["--step-json", invalid_step])
            .output()
            .unwrap();
        assert!(!rejected.status.success(), "{invalid_step}");
        assert_eq!(
            serde_json::from_slice::<Value>(&rejected.stderr).unwrap()["code"],
            "broker-batch-step-invalid"
        );
    }

    let base_sha = "0000000000000000000000000000000000000000";
    let head_step1 = "1111111111111111111111111111111111111111";
    let head_step2 = "2222222222222222222222222222222222222222";
    let head_step3 = "3333333333333333333333333333333333333333";

    // Step 1: combined batch starts running, then bisects 3 into 1 + 2.
    let step1_start = Command::new(BROKER)
        .arg("record-batch-step")
        .args(identity)
        .args([
            "--step-json",
            &json!({
                "member_run_ids": ["land-1", "land-2", "land-4"],
                "gated_member_run_ids": ["land-1", "land-2", "land-4"],
                "base_sha": base_sha,
                "gating_head_sha": head_step1,
                "outcome": "running",
            })
            .to_string(),
        ])
        .output()
        .unwrap();
    assert!(step1_start.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&step1_start.stdout).unwrap()["step"],
        1
    );
    let live_follower = status(&state, "land-2");
    assert_eq!(live_follower["batch"]["role"], "follower");
    assert_eq!(live_follower["batch"]["leader_run_id"], "land-1");
    assert_eq!(live_follower["batch"]["steps"][0]["outcome"], "running");

    assert!(
        Command::new(BROKER)
            .arg("record-batch-step")
            .args(identity)
            .args([
                "--step-json",
                &json!({
                    "step": 1,
                    "gate_exit_status": 1,
                    "outcome": "bisected",
                    "split": [1, 2],
                })
                .to_string(),
            ])
            .status()
            .unwrap()
            .success()
    );

    // Step 2: singleton [land-2] fails gate and finalizes early as follower.
    assert!(
        Command::new(BROKER)
            .arg("record-batch-step")
            .args(identity)
            .args([
                "--step-json",
                &json!({
                    "member_run_ids": ["land-2"],
                    "gated_member_run_ids": ["land-2"],
                    "base_sha": base_sha,
                    "gating_head_sha": head_step2,
                    "outcome": "running",
                })
                .to_string(),
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(BROKER)
            .arg("record-batch-step")
            .args(identity)
            .args([
                "--step-json",
                &json!({
                    "step": 2,
                    "gate_exit_status": 5,
                    "outcome": "gate-failed",
                })
                .to_string(),
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(BROKER)
            .arg("batch-phase")
            .args(identity)
            .args([
                "--member-run-id",
                "land-2",
                "--phase",
                "gating",
                "--gate-exit-status",
                "5",
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(BROKER)
            .arg("batch-finish")
            .args(identity)
            .args([
                "--member-run-id",
                "land-2",
                "--exit-status",
                "5",
                "--failure-reason",
                "gate-failed",
                "--gate-exit-status",
                "5",
            ])
            .status()
            .unwrap()
            .success()
    );

    // Step 3: [land-4] starts running, then leader land-1 is cancelled!
    assert!(
        Command::new(BROKER)
            .arg("record-batch-step")
            .args(identity)
            .args([
                "--step-json",
                &json!({
                    "member_run_ids": ["land-4"],
                    "gated_member_run_ids": ["land-4"],
                    "base_sha": base_sha,
                    "gating_head_sha": head_step3,
                    "outcome": "running",
                })
                .to_string(),
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(BROKER)
            .args([
                "cancel",
                "--state-dir",
                state_argument(&state),
                "--run-id",
                "land-1"
            ])
            .status()
            .unwrap()
            .success()
    );

    // Before releasing land-4's subsequent run, swap land-4's command file wait to release_4
    // and queue land-5 so requeued land-4 can lead a brand-new batch without PK collisions!
    let next_cmd = blocking_command(&entered_4, &release_4, None);
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    db.execute(
        "UPDATE runs SET command_json = ?1 WHERE run_id = 'land-4'",
        rusqlite::params![serde_json::to_string(&next_cmd).unwrap()],
    )
    .unwrap();
    db.execute("UPDATE run_claims SET decision_json=json_set(decision_json,'$.identity.command',json(?1)) WHERE run_id='land-4'",
        params![serde_json::to_string(&next_cmd).unwrap()]).unwrap();
    db.execute_batch("COMMIT").unwrap();
    drop(db);
    submit_custom_land("land-5", &wt5, "feat/five", "205", next_cmd);

    fs::write(&release_1, b"").unwrap();
    wait_status(&state, "land-1", "cancelled");
    wait_status(&state, "land-3", "passed");
    wait_for(|| entered_4.exists());

    // Standalone land-3 has null batch.
    assert!(status(&state, "land-3")["batch"].is_null());

    // Both cancelled leader land-1 and early-finalized follower land-2 retain full 3-step history!
    let b1 = status(&state, "land-1")["batch"].clone();
    let b2 = status(&state, "land-2")["batch"].clone();
    assert_eq!(b1["role"], "leader");
    assert_eq!(b2["role"], "follower");
    assert_eq!(b1["target_branch"], "main");
    assert_eq!(b1["members"], b2["members"]);
    assert_eq!(b1["steps"], b2["steps"]);
    let statuses: Vec<&str> = b1["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["status"].as_str().unwrap())
        .collect();
    assert_eq!(statuses, vec!["cancelled", "failed", "requeued"]);
    let outcomes: Vec<&str> = b1["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["outcome"].as_str().unwrap())
        .collect();
    assert_eq!(outcomes, vec!["bisected", "gate-failed", "cancelled"]);
    assert!(b1["steps"][2]["finished_at"].is_string());

    // Requeued land-4 has batch == null before claiming a new batch, and can claim land-5 cleanly!
    let row4 = status(&state, "land-4");
    assert!(row4["batch"].is_null());
    // The fresh gate failure dropped the batch size to 1; later passes earn batches again.
    record_passed_lands(&state, "clean-history", "repo-batch-history", 6);
    let pid4 = row4["worker_pid"].as_u64().unwrap().to_string();
    let db = rusqlite::Connection::open(state.join("queue.sqlite3")).unwrap();
    let token4: String = db
        .query_row(
            "SELECT worker_start_token FROM runs WHERE run_id = 'land-4'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    drop(db);
    let checkout4 = row4["checkout"].as_str().unwrap().to_owned();
    let head4 = row4["head_sha"].as_str().unwrap().to_owned();
    let claim2 = Command::new(BROKER)
        .args([
            "claim-batch",
            "--state-dir",
            state_argument(&state),
            "--run-id",
            "land-4",
            "--worker-pid",
            &pid4,
            "--worker-start-token",
            &token4,
            "--checkout",
            &checkout4,
            "--head",
            &head4,
            "--target-branch",
            "main",
            "--members-json",
            r#"["land-5"]"#,
        ])
        .output()
        .unwrap();
    assert!(
        claim2.status.success(),
        "{}",
        String::from_utf8_lossy(&claim2.stderr)
    );
    let pub_sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    assert!(
        Command::new(BROKER)
            .args([
                "record-batch-step",
                "--state-dir",
                state_argument(&state),
                "--run-id",
                "land-4",
                "--worker-pid",
                &pid4,
                "--worker-start-token",
                &token4,
                "--checkout",
                &checkout4,
                "--head",
                &head4,
                "--step-json",
                &json!({
                    "member_run_ids": ["land-4", "land-5"],
                    "gated_member_run_ids": ["land-4", "land-5"],
                    "base_sha": base_sha,
                    "gating_head_sha": head_step3,
                    "gate_exit_status": 0,
                    "outcome": "published",
                    "published_sha": pub_sha,
                })
                .to_string(),
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(BROKER)
            .args([
                "batch-finish",
                "--state-dir",
                state_argument(&state),
                "--run-id",
                "land-4",
                "--worker-pid",
                &pid4,
                "--worker-start-token",
                &token4,
                "--checkout",
                &checkout4,
                "--head",
                &head4,
                "--member-run-id",
                "land-5",
                "--exit-status",
                "0",
                "--gate-exit-status",
                "0",
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(BROKER)
            .args([
                "phase",
                "--state-dir",
                state_argument(&state),
                "--run-id",
                "land-4",
                "--worker-pid",
                &pid4,
                "--worker-start-token",
                &token4,
                "--checkout",
                &checkout4,
                "--head",
                &head4,
                "--phase",
                "publishing",
                "--gate-exit-status",
                "0",
            ])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        Command::new(BROKER)
            .args([
                "report",
                "--state-dir",
                state_argument(&state),
                "--run-id",
                "land-4",
                "--worker-pid",
                &pid4,
                "--worker-start-token",
                &token4,
                "--exit-status",
                "0",
            ])
            .status()
            .unwrap()
            .success()
    );
    fs::write(&release_4, b"").unwrap();
    wait_status(&state, "land-4", "passed");
    wait_status(&state, "land-5", "passed");

    let snap = snapshot(&state).unwrap();
    let recent_by_id: std::collections::BTreeMap<&str, &Value> = snap["recent"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["run_id"].as_str().unwrap(), row))
        .collect();
    assert_eq!(recent_by_id["land-4"]["batch"]["leader_run_id"], "land-4");
    assert_eq!(recent_by_id["land-4"]["batch"]["role"], "leader");
    assert_eq!(recent_by_id["land-5"]["batch"]["leader_run_id"], "land-4");
    assert_eq!(recent_by_id["land-5"]["batch"]["role"], "follower");
    assert_eq!(
        recent_by_id["land-5"]["batch"]["steps"][0]["published_sha"],
        pub_sha
    );
    // Original batch 1 still shows land-4 as "requeued" even after land-4 passed in batch 2!
    assert_eq!(
        recent_by_id["land-1"]["batch"]["members"][2]["status"],
        "requeued"
    );
    assert!(recent_by_id["land-3"]["batch"].is_null());

    // Deduced step outcomes ("deduced-bisected", "deduced-gate-failed") and adaptive B = 2^k clamping:
    // Six passes recorded after the failed "land-2", plus "land-3", earned B = 4 before this batch
    // was claimed.
    assert_eq!(recent_by_id["land-4"]["batch"]["max_batch_size"], 4);
    assert_eq!(
        recent_by_id["land-4"]["batch"]["steps"][0]["attributed"],
        json!([])
    );

    assert!(broker.terminate().success());
}

fn socket_rpc_call(state_dir: &Path, request: &Value) -> Value {
    let fd =
        connect_broker_socket(state_dir).unwrap_or_else(|error| panic!("connect failed: {error}"));

    let body = serde_json::to_vec(request).unwrap();
    let mut framed = Vec::with_capacity(4 + body.len());
    framed.extend_from_slice(&(body.len() as u32).to_be_bytes());
    framed.extend_from_slice(&body);
    for chunk in framed.chunks(32 * 1024) {
        let sent = unsafe {
            libc::send(
                fd.as_raw_fd(),
                chunk.as_ptr().cast::<libc::c_void>(),
                chunk.len(),
                0,
            )
        };
        assert_eq!(sent as usize, chunk.len());
    }

    let mut response = Vec::new();
    let mut packet = vec![0u8; 64 * 1024];
    let mut expected_len = None;
    loop {
        if let Some(total) = expected_len
            && response.len() >= 4 + total
        {
            break;
        }
        let n = unsafe {
            libc::recv(
                fd.as_raw_fd(),
                packet.as_mut_ptr().cast::<libc::c_void>(),
                packet.len(),
                0,
            )
        };
        assert!(n > 0);
        response.extend_from_slice(&packet[..n as usize]);
        if expected_len.is_none() && response.len() >= 4 {
            expected_len =
                Some(
                    u32::from_be_bytes([response[0], response[1], response[2], response[3]])
                        as usize,
                );
        }
    }
    serde_json::from_slice(&response[4..4 + expected_len.unwrap()]).unwrap()
}

#[test]
fn socket_refuses_queue_cancellation_and_plain_drain_keeps_its_legacy_receipt() {
    let temporary = TestDirectory::new("socket-bulk-drain");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let _release = ReleaseFiles(vec![release.clone()]);
    submit_check(
        &state,
        &checkout,
        "active",
        "repo-a",
        blocking_command(&entered, &release, None),
        &[],
    );
    wait_for(|| entered.exists());
    submit_check(
        &state,
        &checkout,
        "queued",
        "repo-b",
        vec!["/bin/false".to_owned()],
        &[],
    );

    let refused = socket_rpc_call(
        &state,
        &json!({
            "wire": 1, "command": "drain", "arguments": [
                "--state-dir", state_argument(&state), "--drain-id", "drain-111111111111",
                "--cancel-queued",
            ],
        }),
    );
    assert_eq!(refused["ok"], false);
    assert_eq!(refused["code"], "broker-drain-subprocess-required");
    assert!(
        refused["message"]
            .as_str()
            .unwrap()
            .contains("invoke agcoord-broker directly")
    );
    assert!(snapshot(&state).unwrap()["maintenance"].is_null());
    let queued = status(&state, "queued");
    assert_eq!(queued["status"], "queued");
    assert!(queued["cancellation_reason"].is_null());
    assert!(!state.join("logs/queued.log").exists());

    let plain = socket_rpc_call(
        &state,
        &json!({
            "wire": 1, "command": "drain", "arguments": [
                "--state-dir", state_argument(&state), "--drain-id", "drain-222222222222",
                "--reason", "--cancel-queued",
            ],
        }),
    );
    assert_eq!(plain["ok"], true, "{plain}");
    let plain = plain["result"].as_object().unwrap();
    assert_eq!(
        plain.keys().map(String::as_str).collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "state",
            "drain_id",
            "reason",
            "started_at",
            "protocol",
            "live",
            "broker_pid",
        ])
    );
    assert_eq!(plain["reason"], "--cancel-queued");
    assert_eq!(plain["live"], 2);
    assert_eq!(status(&state, "queued")["status"], "queued");

    let mut bulk = json_output(&[
        "drain",
        "--state-dir",
        state_argument(&state),
        "--drain-id",
        "drain-333333333333",
        "--cancel-queued",
    ]);
    let bulk = bulk.as_object_mut().unwrap();
    assert_eq!(bulk.remove("cancelled_queued_ids"), Some(json!(["queued"])));
    assert_eq!(bulk.remove("cancelled_queued_count"), Some(json!(1)));
    assert_eq!(bulk.insert("live".to_owned(), json!(2)), Some(json!(1)));
    assert_eq!(&*bulk, plain);
    fs::write(&release, "release").unwrap();
    wait_for(|| !broker.is_running());
    assert!(broker.wait().success());
}

#[test]
fn socket_serves_commands_with_refusal_parity_and_owner_only_permissions() {
    let temporary = TestDirectory::new("socket-commands");
    let state = temporary.path().join("state");
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);

    let sock_path = state.join("broker.sock");
    let meta = fs::symlink_metadata(&sock_path).unwrap();
    assert!(meta.file_type().is_socket());
    assert_eq!(meta.permissions().mode() & 0o777, 0o600);

    let inspect_resp = socket_rpc_call(
        &state,
        &json!({
            "wire": 1,
            "command": "inspect",
            "arguments": ["--state-dir", state_argument(&state)],
        }),
    );
    assert_eq!(inspect_resp["ok"], true);
    assert_eq!(inspect_resp["wire"], 1);
    assert_eq!(inspect_resp["result"]["protocol"], 5);

    // Refusal parity: unknown run status over socket must match CLI refusal code and message.
    let cli_missing = run(&[
        "status",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "missing-run",
    ]);
    assert!(!cli_missing.status.success());
    let cli_refusal: Value = serde_json::from_slice(&cli_missing.stderr).unwrap();
    let sock_missing = socket_rpc_call(
        &state,
        &json!({
            "wire": 1,
            "command": "status",
            "arguments": ["--state-dir", state_argument(&state), "--run-id", "missing-run"],
        }),
    );
    assert_eq!(sock_missing["ok"], false);
    assert_eq!(sock_missing["code"], cli_refusal["code"]);
    assert_eq!(sock_missing["message"], cli_refusal["message"]);

    // Unsupported wire version and mismatched state-dir fail stably.
    let bad_wire = socket_rpc_call(
        &state,
        &json!({
            "wire": 99,
            "command": "inspect",
            "arguments": ["--state-dir", state_argument(&state)],
        }),
    );
    assert_eq!(bad_wire["ok"], false);
    assert_eq!(bad_wire["code"], "broker-wire-unsupported");

    let other_state = temporary.path().join("other");
    fs::create_dir(&other_state).unwrap();
    let mismatch = socket_rpc_call(
        &state,
        &json!({
            "wire": 1,
            "command": "inspect",
            "arguments": ["--state-dir", state_argument(&other_state)],
        }),
    );
    assert_eq!(mismatch["ok"], false);
    assert_eq!(mismatch["code"], "broker-state-mismatch");

    let unknown_cmd = socket_rpc_call(
        &state,
        &json!({
            "wire": 1,
            "command": "not-a-command",
            "arguments": ["--state-dir", state_argument(&state)],
        }),
    );
    assert_eq!(unknown_cmd["ok"], false);
    assert_eq!(unknown_cmd["code"], "broker-command-invalid");

    assert!(broker.terminate().success());
    assert!(!sock_path.exists());
}

#[test]
fn socket_recovers_stale_socket_and_refuses_obstruction() {
    let temporary = TestDirectory::new("socket-recovery");
    let state = temporary.path().join("state");
    fs::create_dir(&state).unwrap();
    let sock_path = state.join("broker.sock");
    drop(std::os::unix::net::UnixListener::bind(&sock_path).unwrap());
    assert!(
        fs::symlink_metadata(&sock_path)
            .unwrap()
            .file_type()
            .is_socket()
    );

    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let resp = socket_rpc_call(
        &state,
        &json!({
            "wire": 1,
            "command": "inspect",
            "arguments": ["--state-dir", state_argument(&state)],
        }),
    );
    assert_eq!(resp["ok"], true);
    assert!(broker.terminate().success());
    assert!(!sock_path.exists());

    fs::create_dir(&sock_path).unwrap();
    let output = run(&[
        "serve",
        "--state-dir",
        state_argument(&state),
        "--capacity",
        "jobs=1",
        "--idle-timeout",
        "1",
    ]);
    assert!(!output.status.success());
    let refusal: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(refusal["code"], "broker-socket-failed");
    assert!(sock_path.is_dir());
}

#[test]
fn socket_submit_wakes_scheduler_and_completes_run() {
    let temporary = TestDirectory::new("socket-submit");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let marker = temporary.path().join("ran");

    let submitted = socket_rpc_call(
        &state,
        &json!({
            "wire": 1,
            "command": "submit",
            "arguments": [
                "--state-dir",
                state_argument(&state),
                "--run-id",
                "sock-check-1",
                "--kind",
                "check",
                "--label",
                "socket-check label",
                "--repository-id",
                "repo-sock",
                "--repository",
                "repo-sock",
                "--worktree-id",
                "worktree-repo-sock",
                "--checkout",
                state_argument(&checkout),
                "--branch",
                "ticket",
                "--head",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "--resource",
                "jobs=1",
                "--agent",
                "tester",
                "--caller-pid",
                std::process::id().to_string(),
                "--",
                "/bin/sh",
                "-c",
                format!("echo ok-from-socket; : > '{}'", marker.display()),
            ],
        }),
    );
    assert_eq!(submitted["ok"], true, "{submitted}");
    assert_eq!(submitted["result"]["run_id"], "sock-check-1");

    let final_row = wait_status(&state, "sock-check-1", "passed");
    assert_eq!(final_row["exit_status"], 0);
    assert!(marker.exists());

    let sock_status = socket_rpc_call(
        &state,
        &json!({
            "wire": 1,
            "command": "status",
            "arguments": ["--state-dir", state_argument(&state), "--run-id", "sock-check-1"],
        }),
    );
    assert_eq!(sock_status["ok"], true);
    assert_eq!(sock_status["result"]["status"], "passed");

    let sock_log = socket_rpc_call(
        &state,
        &json!({
            "wire": 1,
            "command": "log",
            "arguments": ["--state-dir", state_argument(&state), "--run-id", "sock-check-1"],
        }),
    );
    assert_eq!(sock_log["ok"], true);
    assert!(
        sock_log["result"]["text"]
            .as_str()
            .unwrap()
            .contains("ok-from-socket")
    );

    assert!(broker.terminate().success());
}

#[test]
fn worker_raises_oom_score_adj_above_broker() {
    let temporary = TestDirectory::new("worker-oom-score-adj");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let submission = Submission {
        run_id: "check-worker-oom-score",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/usr/bin/python3".to_owned(),
            "-c".to_owned(),
            "print(open('/proc/self/oom_score_adj').read().strip())".to_owned(),
        ],
        gate_run_id: None,
    };
    assert!(submit(&state, &submission).status.success());
    let passed = wait_status(&state, submission.run_id, "passed");
    assert_eq!(passed["exit_status"], 0);
    let sock_log = socket_rpc_call(
        &state,
        &json!({
            "wire": 1,
            "command": "log",
            "arguments": ["--state-dir", state_argument(&state), "--run-id", submission.run_id],
        }),
    );
    let log_text = sock_log["result"]["text"].as_str().unwrap();
    let score: i32 = log_text
        .trim()
        .parse()
        .expect("worker logged integer oom_score_adj");
    let parent: i32 = fs::read_to_string("/proc/self/oom_score_adj")
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    if parent < 200 {
        assert!(
            score > parent,
            "expected worker oom_score_adj ({score}) > parent ({parent})"
        );
    }
    assert!(
        score >= 200,
        "expected worker oom_score_adj >= 200, got {score}"
    );
    assert!(broker.terminate().success());
}

#[test]
fn replacement_recovers_host_oom_without_cgroup_oom_as_interrupted() {
    let temporary = TestDirectory::new("cgroup-host-oom-recovery");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    for path in [&state, &root, &checkout] {
        fs::create_dir(path).unwrap();
    }
    fs::write(root.join("cgroup.controllers"), "memory\n").unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let root_argument = root.to_str().unwrap();
    let mut crashing = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("ram", 4096)],
        &[
            "--cgroup-fixture",
            root_argument,
            "--crash-after",
            "worker-release",
        ],
    );
    let submission = Submission {
        run_id: "cgroup-host-oom-recovery-run",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            format!(
                ": > '{}'; while [ ! -f '{}' ] && {}; do sleep 0.01; done; exit 137",
                entered.display(),
                release.display(),
                shell_test_alive(),
            ),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("ram", 4096)])
            .status
            .success()
    );
    assert_eq!(crashing.wait().code(), Some(86));
    wait_for(|| entered.exists());
    let owner = fs::read_dir(&root)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    let leaf = fs::read_dir(&owner)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    fs::write(leaf.join("memory.current"), "1024\n").unwrap();
    fs::write(leaf.join("memory.peak"), "2048\n").unwrap();
    fs::write(
        leaf.join("memory.events"),
        "high 0\nmax 0\noom 0\noom_kill 1\noom_group_kill 0\n",
    )
    .unwrap();
    let mut replacement = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("ram", 4096)],
        &["--cgroup-fixture", root_argument],
    );
    fs::write(&release, "release").unwrap();
    let interrupted = wait_status(&state, submission.run_id, "interrupted");
    assert_eq!(interrupted["failure_reason"], "host-oom");
    let events = interrupted["resource_receipt"]["events"]
        .as_array()
        .unwrap();
    assert!(events.iter().any(|event| event["code"] == "host-oom"));
    assert!(!events.iter().any(|event| event["code"] == "memory-oom"));
    assert!(replacement.terminate().success());
}

#[test]
fn cgroup_fixture_classifies_host_oom_without_cgroup_oom_as_interrupted() {
    let temporary = TestDirectory::new("cgroup-host-oom");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    fs::create_dir(&state).unwrap();
    fs::create_dir_all(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(root.join("cgroup.controllers"), "memory\n").unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("ram", 4096)],
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let submission = Submission {
        run_id: "cgroup-host-oom-run",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            format!(
                ": > '{}'; while [ ! -f '{}' ] && {}; do sleep 0.01; done; exit 137",
                entered.display(),
                release.display(),
                shell_test_alive(),
            ),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("ram", 4096)])
            .status
            .success()
    );
    wait_for(|| entered.exists());
    let owner = fs::read_dir(&root)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    let leaf = fs::read_dir(&owner)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    fs::write(leaf.join("memory.current"), "1024\n").unwrap();
    fs::write(leaf.join("memory.peak"), "2048\n").unwrap();
    fs::write(
        leaf.join("memory.events"),
        "high 0\nmax 0\noom 0\noom_kill 1\noom_group_kill 0\n",
    )
    .unwrap();
    fs::write(&release, "release").unwrap();

    let interrupted = wait_status(&state, submission.run_id, "interrupted");
    assert_eq!(interrupted["failure_reason"], "host-oom");
    let events = interrupted["resource_receipt"]["events"]
        .as_array()
        .unwrap();
    assert!(events.iter().any(|event| event["code"] == "host-oom"));
    assert!(!events.iter().any(|event| event["code"] == "memory-oom"));
    assert!(broker.terminate().success());
}

#[test]
fn cgroup_fixture_classifies_cgroup_oom_with_oom_and_oom_kill_as_memory_oom() {
    let temporary = TestDirectory::new("cgroup-memory-oom");
    let state = temporary.path().join("state");
    let root = temporary.path().join("delegated");
    let checkout = temporary.path().join("checkout");
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    fs::create_dir(&state).unwrap();
    fs::create_dir_all(&root).unwrap();
    fs::create_dir(&checkout).unwrap();
    fs::write(root.join("cgroup.controllers"), "memory\n").unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "bindings": {
                "ram": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
            },
            "cgroup_root": root,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut broker = RunningBroker::start_with_options(
        &state,
        &[("jobs", 1), ("ram", 4096)],
        &["--cgroup-fixture", root.to_str().unwrap()],
    );
    let submission = Submission {
        run_id: "cgroup-memory-oom-run",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: vec![
            "/bin/sh".to_owned(),
            "-c".to_owned(),
            format!(
                ": > '{}'; while [ ! -f '{}' ] && {}; do sleep 0.01; done; exit 137",
                entered.display(),
                release.display(),
                shell_test_alive(),
            ),
        ],
        gate_run_id: None,
    };
    assert!(
        submit_with_resources(&state, &submission, &[("ram", 4096)])
            .status
            .success()
    );
    wait_for(|| entered.exists());
    let owner = fs::read_dir(&root)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    let leaf = fs::read_dir(&owner)
        .unwrap()
        .flatten()
        .map(|entry| entry.path())
        .find(|path| path.is_dir())
        .unwrap();
    fs::write(leaf.join("memory.current"), "4096\n").unwrap();
    fs::write(leaf.join("memory.peak"), "4096\n").unwrap();
    fs::write(
        leaf.join("memory.events"),
        "high 1\nmax 1\noom 1\noom_kill 1\noom_group_kill 0\n",
    )
    .unwrap();
    fs::write(&release, "release").unwrap();

    let failed = wait_status(&state, submission.run_id, "failed");
    assert_eq!(failed["failure_reason"], "memory-oom");
    let events = failed["resource_receipt"]["events"].as_array().unwrap();
    assert!(events.iter().any(|event| event["code"] == "memory-oom"));
    assert!(!events.iter().any(|event| event["code"] == "host-oom"));
    assert!(broker.terminate().success());
}

fn spawn_wait(state_dir: &Path, run_id: &str, seen_status: &str) -> Child {
    spawn_wait_with(state_dir, run_id, seen_status, &[])
}

fn spawn_wait_with(state_dir: &Path, run_id: &str, seen_status: &str, extra: &[&str]) -> Child {
    Command::new(BROKER)
        .args([
            "wait",
            "--state-dir",
            state_argument(state_dir),
            "--run-id",
            run_id,
            "--status",
            seen_status,
            "--attempts",
            "1",
        ])
        .args(extra)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start a blocking wait")
}

fn wait_finished(mut child: Child) -> Output {
    let deadline = Instant::now() + HANG_GUARD;
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the blocking wait did not return within {HANG_GUARD:?}");
        }
        thread::sleep(Duration::from_millis(20));
    }
    child.wait_with_output().unwrap()
}

/// A job that runs until `release` exists or this test process has exited.
fn held_until(release: &Path) -> Vec<String> {
    vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        hold_until_released("\"$1\""),
        "agcoord-test".to_owned(),
        release.to_str().unwrap().to_owned(),
    ]
}

#[test]
fn a_blocking_wait_returns_on_a_change_or_owner_loss_and_ends_when_its_input_closes() {
    let temporary = TestDirectory::new("blocking-wait");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let first_release = temporary.path().join("first-release");
    let second_release = temporary.path().join("second-release");
    let _release = ReleaseFiles(vec![first_release.clone(), second_release.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    for (run_id, release) in [
        ("check-blocker", &first_release),
        ("check-waiting", &second_release),
    ] {
        submit_ok(
            &state,
            &Submission {
                run_id,
                kind: "check",
                repository: "repo-wait",
                checkout: &checkout,
                command: held_until(release),
                gate_run_id: None,
            },
        );
    }
    wait_status(&state, "check-blocker", "running");
    assert_eq!(status(&state, "check-waiting")["status"], "queued");

    let unknown = wait_finished(spawn_wait(&state, "check-unknown", "queued"));
    assert!(!unknown.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&unknown.stderr).unwrap()["code"],
        "broker-run-unknown"
    );

    // A broker that has `wait` refuses bad arguments with a code of their own, which a client
    // cannot mistake for the generic refusal of a broker without the command.
    let invalid = run(&[
        "wait",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "check-waiting",
        "--status",
        "queued",
        "--attempts",
        "0",
    ]);
    assert_eq!(invalid.status.code(), Some(2));
    assert_eq!(
        serde_json::from_slice::<Value>(&invalid.stderr).unwrap()["code"],
        "broker-wait-invalid"
    );

    // Nothing changes, so the wait holds until its caller closes its input.
    let mut abandoned = spawn_wait(&state, "check-waiting", "queued");
    thread::sleep(Duration::from_millis(600));
    assert!(
        abandoned.try_wait().unwrap().is_none(),
        "the wait returned although nothing changed"
    );
    drop(abandoned.stdin.take());
    let abandoned = wait_finished(abandoned);
    assert!(!abandoned.status.success());
    assert!(abandoned.stdout.is_empty());
    assert_eq!(
        serde_json::from_slice::<Value>(&abandoned.stderr).unwrap()["code"],
        "broker-wait-abandoned"
    );

    // Admission is a change: the wait prints the run's ordinary status object.
    let admitted = spawn_wait(&state, "check-waiting", "queued");
    fs::write(&first_release, "release").unwrap();
    let admitted = wait_finished(admitted);
    assert!(
        admitted.status.success(),
        "{}",
        String::from_utf8_lossy(&admitted.stderr)
    );
    let row: Value = serde_json::from_slice(&admitted.stdout).unwrap();
    assert_eq!(row["run_id"], "check-waiting");
    assert_eq!(row["status"], "running");
    assert_eq!(row["attempts"], 1);

    // Losing the owner returns the unchanged row, so the caller can reconnect.
    let mut orphaned = spawn_wait(&state, "check-waiting", "running");
    thread::sleep(Duration::from_millis(400));
    assert!(orphaned.try_wait().unwrap().is_none());
    broker.kill();
    let orphaned = wait_finished(orphaned);
    assert!(
        orphaned.status.success(),
        "{}",
        String::from_utf8_lossy(&orphaned.stderr)
    );
    let row: Value = serde_json::from_slice(&orphaned.stdout).unwrap();
    assert_eq!(row["status"], "running");

    // A replacement takes the orphaned run over and ends it.
    let _replacement = RunningBroker::start(&state, &[("jobs", 1)]);
    fs::write(&second_release, "release").unwrap();
    wait_for(|| status(&state, "check-waiting")["finished_at"].is_string());
}

/// A job that prints `started`, prints `more` once `more` exists, and ends once `release`
/// exists or this test process has exited.
fn printing_when_told(more: &Path, release: &Path) -> Vec<String> {
    vec![
        "/bin/sh".to_owned(),
        "-c".to_owned(),
        "echo started; \
         while [ ! -e \"$1\" ] && kill -0 \"$3\" 2>/dev/null; do sleep 0.02; done; echo more; \
         while [ ! -e \"$2\" ] && kill -0 \"$3\" 2>/dev/null; do sleep 0.02; done"
            .to_owned(),
        "agcoord-test".to_owned(),
        more.to_str().unwrap().to_owned(),
        release.to_str().unwrap().to_owned(),
        std::process::id().to_string(),
    ]
}

#[test]
fn a_blocking_wait_given_a_log_offset_also_returns_once_the_log_grows_past_it() {
    let temporary = TestDirectory::new("blocking-log-wait");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let more = temporary.path().join("more");
    let release = temporary.path().join("release");
    let _release = ReleaseFiles(vec![more.clone(), release.clone()]);
    let _broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_ok(
        &state,
        &Submission {
            run_id: "check-printing",
            kind: "check",
            repository: "repo-log-wait",
            checkout: &checkout,
            command: printing_when_told(&more, &release),
            gate_run_id: None,
        },
    );
    let started = "started\n".len() as u64;
    wait_for(|| status(&state, "check-printing")["log_bytes"] == json!(started));
    let running = status(&state, "check-printing");
    assert_eq!(running["status"], "running");

    // Output already past the offset is compared only from the wait's second read, so a wait
    // that ends for new output has lasted a read interval however busy the run.
    let behind = Instant::now();
    let caught_up = wait_finished(spawn_wait_with(
        &state,
        "check-printing",
        "running",
        &["--log-offset", "0"],
    ));
    assert!(behind.elapsed() >= Duration::from_millis(250));
    assert!(
        caught_up.status.success(),
        "{}",
        String::from_utf8_lossy(&caught_up.stderr)
    );
    let row: Value = serde_json::from_slice(&caught_up.stdout).unwrap();
    assert_eq!(row["status"], "running");
    assert_eq!(row["log_bytes"], json!(started));

    // At the log's end the wait holds while the run prints nothing...
    let offset = started.to_string();
    let mut quiet = spawn_wait_with(
        &state,
        "check-printing",
        "running",
        &["--log-offset", &offset],
    );
    thread::sleep(Duration::from_millis(600));
    assert!(
        quiet.try_wait().unwrap().is_none(),
        "the wait returned although the run printed nothing"
    );
    // ...and returns the still running run once it prints more.
    fs::write(&more, "more").unwrap();
    let grown = wait_finished(quiet);
    assert!(
        grown.status.success(),
        "{}",
        String::from_utf8_lossy(&grown.stderr)
    );
    let row: Value = serde_json::from_slice(&grown.stdout).unwrap();
    assert_eq!(row["status"], "running");
    assert_eq!(row["log_bytes"], json!("started\nmore\n".len()));

    let invalid = run(&[
        "wait",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "check-printing",
        "--status",
        "running",
        "--attempts",
        "1",
        "--log-offset",
        "-1",
    ]);
    assert_eq!(invalid.status.code(), Some(2));
    assert_eq!(
        serde_json::from_slice::<Value>(&invalid.stderr).unwrap()["code"],
        "broker-wait-invalid"
    );

    fs::write(&release, "release").unwrap();
    wait_status(&state, "check-printing", "passed");
}

// Recorded kernel metrics, never real memory pressure, drive claim learning.
const GIB: u64 = 1024 * MIB;

// Kernel counters change atomically. Give the file-backed fixture the same
// property, including when the host pauses a writer after opening its file.
fn write_claim_metric(path: &Path, contents: impl AsRef<[u8]>) {
    let replacement = path.with_file_name(format!(
        ".{}.next",
        path.file_name().unwrap().to_string_lossy()
    ));
    fs::write(&replacement, contents).unwrap();
    fs::rename(replacement, path).unwrap();
}

struct LearnedClaimsFixture {
    _directory: TestDirectory,
    broker: RunningBroker,
    state: PathBuf,
    root: PathBuf,
    checkout: PathBuf,
    entered: PathBuf,
    release: PathBuf,
}

impl LearnedClaimsFixture {
    fn new() -> Self {
        let directory = TestDirectory::new("learned-claims");
        let state = directory.path().join("state");
        let root = directory.path().join("delegated");
        let checkout = directory.path().join("checkout");
        for path in [&state, &root, &checkout] {
            fs::create_dir(path).unwrap();
        }
        fs::write(state.join("config.json"), serde_json::to_vec(&json!({
            "bindings": {
                "memory": {"backend":"cgroup-v2", "kind":"memory", "mode":"required", "unit":"bytes"},
                "tmpfs": {"backend":"cgroup-v2", "kind":"tmpfs", "mode":"required", "unit":"bytes"},
                "tmpfs_inodes": {"backend":"cgroup-v2", "kind":"inodes", "mode":"required", "unit":"inodes"}
            }, "cgroup_root":root,
        })).unwrap()).unwrap();
        let broker = RunningBroker::start_with_options(
            &state,
            &[
                ("jobs", 1),
                ("cpu", 2),
                ("memory", 16 * GIB),
                ("tmpfs", 8 * GIB),
                ("tmpfs_inodes", 128),
            ],
            &["--cgroup-fixture", root.to_str().unwrap()],
        );
        let entered = directory.path().join("entered");
        let release = directory.path().join("release");
        Self {
            _directory: directory,
            broker,
            state,
            root,
            checkout,
            entered,
            release,
        }
    }

    fn command(&self) -> Vec<String> {
        let mut command = blocking_command(&self.entered, &self.release, None);
        command[2].push_str("; if [ -e \"$3\" ]; then exit 1; fi");
        command.push(
            self._directory
                .path()
                .join("fail-command")
                .to_string_lossy()
                .into_owned(),
        );
        command
    }

    fn submit(&self, id: &str, command: Vec<String>, memory: u64, env: &[(&str, &str)]) -> Value {
        self.submit_kind(id, "check", command, memory, env)
    }

    fn submit_kind(
        &self,
        id: &str,
        kind: &str,
        command: Vec<String>,
        memory: u64,
        env: &[(&str, &str)],
    ) -> Value {
        let result = submit_with_resources_and_environment(
            &self.state,
            &Submission {
                run_id: id,
                kind,
                repository: "repo-a",
                checkout: &self.checkout,
                command,
                gate_run_id: None,
            },
            &[
                ("cpu", 1),
                ("memory", memory),
                ("tmpfs", memory / 2),
                ("tmpfs_inodes", 128),
            ],
            env,
        );
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        wait_for(|| {
            if self.entered.exists() {
                return true;
            }
            let row = status(&self.state, id);
            assert!(
                !matches!(
                    row["status"].as_str(),
                    Some("failed" | "cancelled" | "interrupted")
                ),
                "worker never entered: {row}\n{}",
                run_log(&self.state, id)
            );
            false
        });
        wait_status(&self.state, id, "running")
    }

    fn finish(&self, id: &str, peak: u64) -> Value {
        wait_for(|| self.entered.exists());
        let leaf = only_cgroup_leaf(&self.root);
        write_claim_metric(&leaf.join("memory.peak"), peak.to_string());
        fs::write(&self.release, "release").unwrap();
        let expected = if self._directory.path().join("fail-command").exists() {
            "failed"
        } else {
            "passed"
        };
        let row = wait_status(&self.state, id, expected);
        assert!(
            row["resource_receipt"]["events"]
                .as_array()
                .unwrap()
                .iter()
                .all(|event| event["status"] != "failed"),
            "fixture measurement failed: {}",
            row["resource_receipt"]
        );

        fs::remove_file(&self.release).unwrap();
        fs::remove_file(&self.entered).unwrap();
        row
    }

    fn seed(&self) {
        for index in 0..3 {
            let id = format!("sample-{index}");
            self.submit(&id, self.command(), 8 * GIB, &[]);
            self.finish(&id, GIB);
        }
    }
}

impl Drop for LearnedClaimsFixture {
    fn drop(&mut self) {
        // All workers, even those left by a failed assertion, end before their broker.
        fs::write(&self.release, "release").unwrap();
        if self.broker.child.is_some() {
            assert!(self.broker.terminate().success());
        }
    }
}

#[test]
fn learned_claims_use_three_enforced_samples_and_preserve_other_resources() {
    let fixture = LearnedClaimsFixture::new();
    for index in 0..3 {
        let id = format!("sample-{index}");
        let row = fixture.submit(&id, fixture.command(), 8 * GIB, &[]);
        assert_eq!(row["resources"]["memory"], 8 * GIB);
        fixture.finish(&id, GIB);
    }
    let row = fixture.submit("learned", fixture.command(), 8 * GIB, &[]);
    assert_eq!(row["resources"]["memory"], 2 * GIB);
    assert_eq!(row["resources"]["tmpfs"], GIB);
    assert_eq!(row["resources"]["tmpfs_inodes"], 128);
    assert_eq!(row["resources"]["cpu"], 1);
    assert_eq!(row["resources"]["jobs"], 1);
    assert_eq!(row["submitted_resources"]["memory"], 8 * GIB);
    assert_eq!(
        row["claim_basis"]["memory"],
        json!({"samples":3,"highest_peak":GIB})
    );
    fixture.finish("learned", GIB);
}

#[test]
fn learned_claims_are_capped_and_opt_out_uses_the_submission_exactly() {
    let fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let row = fixture.submit("capped", fixture.command(), GIB / 2, &[]);
    assert_eq!(row["resources"]["memory"], GIB / 2);
    assert_eq!(row["resources"]["tmpfs"], GIB / 4);
    fixture.finish("capped", GIB / 4);
    let row = fixture.submit(
        "opt-out",
        fixture.command(),
        8 * GIB,
        &[("_AGCOORD_NO_LEARNED_CLAIMS", "1")],
    );
    assert_eq!(row["resources"], row["submitted_resources"]);
    assert_eq!(row["claim_learning"], false);
    fixture.finish("opt-out", GIB);
}

#[test]
fn learned_claims_identity_removes_full_git_ids_but_keeps_commands_distinct() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.submit("initialize-repository", fixture.command(), 8 * GIB, &[]);
    let initialized = fixture.finish("initialize-repository", GIB);
    let first_object = initialized["head_sha"].as_str().unwrap();
    assert!(
        Command::new("git")
            .arg("-C")
            .arg(&fixture.checkout)
            .args(["commit", "-q", "--allow-empty", "-m", "another commit"])
            .status()
            .unwrap()
            .success()
    );
    let head = Command::new("git")
        .arg("-C")
        .arg(&fixture.checkout)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    assert!(head.status.success());
    let second_object = String::from_utf8(head.stdout).unwrap().trim().to_owned();
    for (index, (prefix, suffix)) in [("", ""), ("--commit=", ""), ("--source=/data/", "/input")]
        .iter()
        .enumerate()
    {
        let mut command = fixture.command();
        command.push(format!("{prefix}{first_object}{suffix}"));
        let first_id = format!("first-{index}");
        let first = fixture.submit(&first_id, command.clone(), 8 * GIB, &[]);
        fixture.finish(&first_id, GIB);
        *command.last_mut().unwrap() = format!("{prefix}{second_object}{suffix}");
        let second_id = format!("second-{index}");
        let second = fixture.submit(&second_id, command.clone(), 8 * GIB, &[]);
        assert_eq!(first["claim_identity"], second["claim_identity"]);
        assert!(first["claim_identity"].is_object());
        fixture.finish(&second_id, GIB);
        command.push("different-command".into());
        let third_id = format!("third-{index}");
        let third = fixture.submit(&third_id, command, 8 * GIB, &[]);
        assert_ne!(first["claim_identity"], third["claim_identity"]);
        fixture.finish(&third_id, GIB);
    }
    let identity = status(&fixture.state, "first-0")["claim_identity"].clone();
    assert!(fixture.broker.terminate().success());
    fs::rename(
        fixture.checkout.join(".git"),
        fixture._directory.path().join("retired-object-store"),
    )
    .unwrap();
    fixture.broker = RunningBroker::start_with_options(
        &fixture.state,
        &[
            ("jobs", 1),
            ("cpu", 2),
            ("memory", 16 * GIB),
            ("tmpfs", 8 * GIB),
            ("tmpfs_inodes", 128),
        ],
        &["--cgroup-fixture", fixture.root.to_str().unwrap()],
    );
    assert_eq!(
        status(&fixture.state, "first-0")["claim_identity"],
        identity
    );
}

fn assert_non_object_hex_stays_literal(argument: impl Fn(&str) -> String) {
    let fixture = LearnedClaimsFixture::new();
    let mut command = fixture.command();
    command.push(argument(&"a".repeat(40)));
    for index in 0..3 {
        let id = format!("hex-sample-{index}");
        fixture.submit(&id, command.clone(), 8 * GIB, &[]);
        fixture.finish(&id, GIB);
    }
    let original = status(&fixture.state, "hex-sample-2");
    *command.last_mut().unwrap() = argument(&"b".repeat(40));
    let changed = fixture.submit("another-dataset", command, 8 * GIB, &[]);
    assert_ne!(changed["claim_identity"], original["claim_identity"]);
    assert_eq!(changed["claim_basis"]["memory"]["samples"], 0);
    assert_eq!(changed["resources"]["memory"], 8 * GIB);
    fixture.finish("another-dataset", GIB);
}

#[test]
fn learned_claims_keep_standalone_non_object_hex_literal() {
    assert_non_object_hex_stays_literal(str::to_owned);
}

#[test]
fn learned_claims_keep_flag_non_object_hex_literal() {
    assert_non_object_hex_stays_literal(|id| format!("--dataset={id}"));
}

#[test]
fn learned_claims_keep_path_non_object_hex_literal() {
    assert_non_object_hex_stays_literal(|id| format!("--dataset=/data/{id}/input"));
}

#[test]
fn learned_claims_memory_hit_retries_once_at_cap_at_the_original_sequence() {
    let fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let row = fixture.submit("retry", fixture.command(), 8 * GIB, &[]);
    assert_eq!(row["resources"]["memory"], 2 * GIB);
    let leaf = only_cgroup_leaf(&fixture.root);
    write_claim_metric(
        &leaf.join("memory.events"),
        "high 0\nmax 1\noom 1\noom_kill 1\noom_group_kill 0\n",
    );
    wait_for(|| {
        status(&fixture.state, "retry")["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["code"] == "memory-max-hit")
    });
    // Kill the observed first attempt; its receipt supplies the lower bound sample.
    fs::remove_file(&fixture.entered).unwrap();
    signal_process(row["worker_pid"].as_u64().unwrap() as u32, "-KILL");
    wait_for(|| status(&fixture.state, "retry")["memory_retry"] == true);
    let retried = wait_status(&fixture.state, "retry", "running");
    assert_eq!(retried["sequence"], row["sequence"]);
    assert_eq!(retried["resources"]["memory"], 8 * GIB);
    assert_ne!(retried["worker_pid"], row["worker_pid"]);
    fixture.finish("retry", GIB);
    let next = fixture.submit("after-hit", fixture.command(), 8 * GIB, &[]);
    assert_eq!(next["resources"]["memory"], 3 * GIB);
    fixture.finish("after-hit", GIB);
}

#[test]
fn learned_claims_count_command_failures_but_exclude_cancelled_attempts_and_old_samples() {
    let fixture = LearnedClaimsFixture::new();
    for id in ["passed-one", "passed-two"] {
        fixture.submit(id, fixture.command(), 8 * GIB, &[]);
        fixture.finish(id, GIB);
    }
    fixture.submit("cancelled", fixture.command(), 8 * GIB, &[]);
    let result = run(&[
        "cancel",
        "--state-dir",
        state_argument(&fixture.state),
        "--run-id",
        "cancelled",
    ]);
    assert!(result.status.success());
    wait_status(&fixture.state, "cancelled", "cancelled");
    fs::remove_file(&fixture.entered).unwrap();
    fs::write(fixture._directory.path().join("fail-command"), "fail").unwrap();
    let row = fixture.submit("command-failed", fixture.command(), 8 * GIB, &[]);
    assert_eq!(row["resources"]["memory"], 8 * GIB);
    fixture.finish("command-failed", GIB);
    fs::remove_file(fixture._directory.path().join("fail-command")).unwrap();
    let row = fixture.submit("after-failure", fixture.command(), 8 * GIB, &[]);
    assert_eq!(row["claim_basis"]["memory"]["samples"], 3);
    assert_eq!(row["resources"]["memory"], 2 * GIB);
    fixture.finish("after-failure", GIB);
    let database = Connection::open(fixture.state.join("queue.sqlite3")).unwrap();
    database
        .execute(
            "UPDATE claim_samples SET observed_at='2000-01-01T00:00:00.000Z'",
            [],
        )
        .unwrap();
    let row = fixture.submit("after-expiration", fixture.command(), 8 * GIB, &[]);
    assert_eq!(row["resources"]["memory"], 8 * GIB);
    assert_eq!(row["claim_basis"]["memory"]["samples"], 0);
    fixture.finish("after-expiration", GIB);
}

#[test]
fn learned_claims_a_hit_at_the_submitted_cap_fails_without_a_retry() {
    let fixture = LearnedClaimsFixture::new();
    let row = fixture.submit("at-cap", fixture.command(), 8 * GIB, &[]);
    let leaf = only_cgroup_leaf(&fixture.root);
    write_claim_metric(
        &leaf.join("memory.events"),
        "high 0\nmax 1\noom 1\noom_kill 1\noom_group_kill 0\n",
    );
    wait_for(|| {
        status(&fixture.state, "at-cap")["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["code"] == "memory-max-hit")
    });
    fs::remove_file(&fixture.entered).unwrap();
    signal_process(row["worker_pid"].as_u64().unwrap() as u32, "-KILL");
    let ended = wait_status(&fixture.state, "at-cap", "failed");
    assert_eq!(ended["failure_reason"], "memory-oom");
    assert_eq!(ended["memory_retry"], false);
    assert_eq!(ended["resources"]["memory"], 8 * GIB);
}

#[test]
fn learned_claims_seed_the_current_release_receipts_once_and_survive_restart() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    assert!(fixture.broker.terminate().success());
    let database = Connection::open(fixture.state.join("queue.sqlite3")).unwrap();
    database
        .execute_batch(
            "DROP TABLE claim_samples; DROP TABLE run_claims;
        DELETE FROM coordinator_meta WHERE key='claim_learning_floor';",
        )
        .unwrap();
    drop(database);
    for _ in 0..2 {
        fixture.broker = RunningBroker::start_with_options(
            &fixture.state,
            &[
                ("jobs", 1),
                ("cpu", 2),
                ("memory", 16 * GIB),
                ("tmpfs", 8 * GIB),
                ("tmpfs_inodes", 128),
            ],
            &["--cgroup-fixture", fixture.root.to_str().unwrap()],
        );
        let database = Connection::open(fixture.state.join("queue.sqlite3")).unwrap();
        let count: i64 = database
            .query_row("SELECT COUNT(*) FROM claim_samples", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 3);
        assert!(fixture.broker.terminate().success());
    }
    fixture.broker = RunningBroker::start_with_options(
        &fixture.state,
        &[
            ("jobs", 1),
            ("cpu", 2),
            ("memory", 16 * GIB),
            ("tmpfs", 8 * GIB),
            ("tmpfs_inodes", 128),
        ],
        &["--cgroup-fixture", fixture.root.to_str().unwrap()],
    );
    let row = fixture.submit("upgraded", fixture.command(), 8 * GIB, &[]);
    assert_eq!(row["resources"]["memory"], 2 * GIB);
    fixture.finish("upgraded", GIB);
}

#[test]
fn learned_claims_gate_histories_are_keyed_by_kind_and_gate_command() {
    let fixture = LearnedClaimsFixture::new();
    for kind in ["full", "land"] {
        for index in 0..4 {
            let id = format!("{kind}-{index}");
            let row = fixture.submit_kind(&id, kind, fixture.command(), 8 * GIB, &[]);
            assert_eq!(
                row["resources"]["memory"],
                if index < 3 { 8 * GIB } else { 2 * GIB }
            );
            assert_eq!(row["claim_identity"]["kind"], kind);
            fixture.finish(&id, GIB);
        }
    }
}

#[test]
fn learned_claims_unattested_overflow_uses_the_submitted_envelope() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    assert!(fixture.broker.terminate().success());
    let executor = write_overflow_executor(fixture._directory.path());
    let config = fixture.state.join("config.json");
    let mut document: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    document["overflow_pools"] = json!([{
        "name":"unmeasured", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
        "executor":[executor],"wait_threshold":0,"max_runtime":60
    }]);
    fs::write(config, serde_json::to_vec(&document).unwrap()).unwrap();
    fixture.broker = RunningBroker::start_with_options(
        &fixture.state,
        &[
            ("jobs", 1),
            ("cpu", 2),
            ("memory", GIB),
            ("tmpfs", GIB),
            ("tmpfs_inodes", 128),
        ],
        &["--cgroup-fixture", fixture.root.to_str().unwrap()],
    );
    let row = fixture.submit(
        "unattested",
        fixture.command(),
        8 * GIB,
        &[
            ("_AGCOORD_OVERFLOW", "1"),
            ("_AGCOORD_RUNTIMES", r#"["unmeasured"]"#),
        ],
    );
    assert_eq!(row["pool"], "unmeasured");
    assert_eq!(row["learned_resources"]["memory"], 2 * GIB);
    assert_eq!(row["resources"], row["submitted_resources"]);
    assert_eq!(
        row["resource_receipt"]["requested"],
        row["submitted_resources"]
    );
    signal_process(row["worker_pid"].as_u64().unwrap() as u32, "-KILL");
    let ended = wait_status(&fixture.state, "unattested", "failed");
    assert_eq!(ended["exit_status"], 137);
    assert_eq!(ended["memory_retry"], false);
    assert_eq!(ended["resource_receipt"]["applied"], json!({}));
    assert_eq!(ended["resource_receipt"]["peak"], json!({}));
}

#[test]
fn learned_claims_refuse_deleted_or_extra_current_decision_fields() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.submit("current", fixture.command(), 8 * GIB, &[]);
    fixture.finish("current", GIB);
    let database = Connection::open(fixture.state.join("queue.sqlite3")).unwrap();
    let stored: String = database
        .query_row(
            "SELECT decision_json FROM run_claims WHERE run_id='current'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut decision: Value = serde_json::from_str(&stored).unwrap();
    decision["unexpected"] = json!(true);
    database
        .execute(
            "UPDATE run_claims SET decision_json=?1 WHERE run_id='current'",
            params![decision.to_string()],
        )
        .unwrap();
    for delete in [false, true] {
        if delete {
            database
                .execute("DELETE FROM run_claims WHERE run_id='current'", [])
                .unwrap();
        }
        let refused = run(&[
            "status",
            "--state-dir",
            state_argument(&fixture.state),
            "--run-id",
            "current",
        ]);
        assert!(!refused.status.success());
        assert_eq!(
            serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
            "broker-row-invalid"
        );
    }
    assert!(fixture.broker.terminate().success());
    let refused = output_within_hang_guard(Command::new(BROKER).args([
        "serve",
        "--state-dir",
        state_argument(&fixture.state),
        "--idle-timeout",
        "1",
        "--capacity",
        "jobs=1",
        "--capacity",
        "cpu=2",
        "--capacity",
        "memory=17179869184",
        "--capacity",
        "tmpfs=8589934592",
        "--capacity",
        "tmpfs_inodes=128",
        "--cgroup-fixture",
        fixture.root.to_str().unwrap(),
    ]));
    assert!(!refused.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-row-invalid"
    );
}

#[test]
fn learned_claims_land_waits_for_a_fresh_measurement_before_publication() {
    let fixture = LearnedClaimsFixture::new();
    let gate_environment = [("_AGCOORD_GATE_ENVIRONMENT", "[]")];
    fixture.submit_kind(
        "reusable-full",
        "full",
        fixture.command(),
        8 * GIB,
        &gate_environment,
    );
    fixture.finish("reusable-full", GIB);
    for index in 0..3 {
        let id = format!("land-sample-{index}");
        fixture.submit_kind(&id, "land", fixture.command(), 8 * GIB, &gate_environment);
        fixture.finish(&id, GIB);
    }
    let row = fixture.submit_kind(
        "guarded-land",
        "land",
        fixture.command(),
        8 * GIB,
        &[
            ("_AGCOORD_GATE_ENVIRONMENT", "[]"),
            ("_AGCOORD_LAND_REUSE_FULL", "1"),
        ],
    );
    assert_eq!(row["resources"]["memory"], 2 * GIB);
    let pid = row["worker_pid"].as_u64().unwrap();
    let token = process_start_token(pid);
    let reused = json_output(&[
        "reuse-gate",
        "--state-dir",
        state_argument(&fixture.state),
        "--run-id",
        "guarded-land",
        "--worker-pid",
        &pid.to_string(),
        "--worker-start-token",
        &token,
        "--checkout",
        row["checkout"].as_str().unwrap(),
        "--head",
        row["head_sha"].as_str().unwrap(),
    ]);
    assert_eq!(reused["reused"], true);
    assert_eq!(reused["run_id"], "reusable-full");

    let phase = |name: &str| {
        let mut args = vec![
            "phase",
            "--state-dir",
            state_argument(&fixture.state),
            "--run-id",
            "guarded-land",
            "--worker-pid",
            "",
            "--worker-start-token",
            &token,
            "--checkout",
            row["checkout"].as_str().unwrap(),
            "--head",
            row["head_sha"].as_str().unwrap(),
            "--phase",
            name,
        ];
        let pid = pid.to_string();
        args[6] = &pid;
        if name == "publishing" {
            args.extend(["--gate-exit-status", "0"]);
        }
        run(&args)
    };
    assert!(phase("gating").status.success());
    let leaf = only_cgroup_leaf(&fixture.root);
    write_claim_metric(
        &leaf.join("memory.events"),
        "high 0\nmax 1\noom 0\noom_kill 0\noom_group_kill 0\n",
    );
    // The callback waits for a fresh sample inside the broker's subprocess
    // transport, so released clients never receive the private pending response.
    let refused = phase("publishing");
    assert_eq!(
        serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
        "broker-learned-limit-hit"
    );
    assert_eq!(status(&fixture.state, "guarded-land")["phase"], "gating");
    wait_for(|| {
        let result = phase("publishing");
        let error: Value = serde_json::from_slice(&result.stderr).unwrap();
        assert!(
            error["code"] == "broker-claim-sample-pending"
                || error["code"] == "broker-learned-limit-hit"
        );
        error["code"] == "broker-learned-limit-hit"
    });
    fs::remove_file(&fixture.entered).unwrap();
    signal_process(pid as u32, "-KILL");
    wait_for(|| status(&fixture.state, "guarded-land")["memory_retry"] == true);
    let retry = wait_status(&fixture.state, "guarded-land", "running");
    assert_eq!(retry["resources"]["memory"], 8 * GIB);
    assert!(retry["gate_run_id"].is_null());
    assert_eq!(retry["sequence"], row["sequence"]);
    fixture.finish("guarded-land", GIB);
}

#[test]
fn learned_claims_tmpfs_limit_retries_once_and_raises_the_next_tmpfs_claim() {
    let fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let row = fixture.submit("tmpfs-hit", fixture.command(), 8 * GIB, &[]);
    let scratch = fs::read_dir(fixture.state.join("cgroup-v2"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.is_dir()
                && path
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("scratch-")
        })
        .collect::<Vec<_>>();
    assert_eq!(scratch.len(), 1);
    // The existing fixture counts logical file lengths. A sparse file reaches its
    // fake limit without allocating or writing a GiB, and the broker owns the receipt.
    File::create(scratch[0].join("sparse-limit"))
        .unwrap()
        .set_len(GIB)
        .unwrap();
    wait_for(|| {
        status(&fixture.state, "tmpfs-hit")["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["code"] == "tmpfs-byte-limit-hit")
    });
    fs::remove_file(&fixture.entered).unwrap();
    signal_process(row["worker_pid"].as_u64().unwrap() as u32, "-KILL");
    wait_for(|| status(&fixture.state, "tmpfs-hit")["memory_retry"] == true);
    let retry = wait_status(&fixture.state, "tmpfs-hit", "running");
    assert_eq!(retry["sequence"], row["sequence"]);
    assert_eq!(retry["resources"]["memory"], 8 * GIB);
    assert_eq!(retry["resources"]["tmpfs"], 4 * GIB);
    fixture.finish("tmpfs-hit", GIB);
    let next = fixture.submit("after-tmpfs-hit", fixture.command(), 8 * GIB, &[]);
    assert_eq!(next["resources"]["tmpfs"], 2 * GIB);
    assert!(
        next["resources"]["tmpfs"].as_u64().unwrap()
            <= next["resources"]["memory"].as_u64().unwrap()
    );
    fixture.finish("after-tmpfs-hit", GIB);
}

#[test]
fn learned_claims_history_keeps_only_the_twenty_most_recent_receipts() {
    let mut fixture = LearnedClaimsFixture::new();
    for index in 0..22 {
        let id = format!("bounded-{index}");
        fixture.submit(&id, fixture.command(), 8 * GIB, &[]);
        fixture.finish(&id, if index < 2 { 5 * GIB } else { GIB });
    }
    let row = fixture.submit("after-window", fixture.command(), 8 * GIB, &[]);
    assert_eq!(row["resources"]["memory"], 2 * GIB);
    assert_eq!(row["claim_basis"]["memory"]["samples"], 20);
    fixture.finish("after-window", GIB);
    let database = Connection::open(fixture.state.join("queue.sqlite3")).unwrap();
    let count: i64 = database
        .query_row("SELECT COUNT(*) FROM claim_samples", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 20);
    let kept: i64 = database
        .query_row(
            "SELECT COUNT(*) FROM run_claims WHERE environment_json IS NOT NULL",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(kept, 0);
    let mut other = fixture.command();
    other.push("different-check".to_owned());
    let row = fixture.submit("other-history", other, 8 * GIB, &[]);
    assert_eq!(row["resources"]["memory"], 8 * GIB);
    assert_eq!(row["claim_basis"]["memory"]["samples"], 0);
    fixture.finish("other-history", GIB);

    assert!(fixture.broker.terminate().success());
    // A row submitted early can finish most recently. Upgrade seeding must use
    // completion order, just as live recording does, rather than submission order.
    database
        .execute(
            "UPDATE runs SET finished_at=strftime('%Y-%m-%dT%H:%M:%fZ','now','-1 hour')",
            [],
        )
        .unwrap();
    database.execute("UPDATE runs SET finished_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') WHERE run_id='bounded-0'",[]).unwrap();
    database
        .execute_batch(
            "DROP TABLE claim_samples; DROP TABLE run_claims;
        DELETE FROM coordinator_meta WHERE key='claim_learning_floor';",
        )
        .unwrap();
    drop(database);
    fixture.broker = RunningBroker::start_with_options(
        &fixture.state,
        &[
            ("jobs", 1),
            ("cpu", 2),
            ("memory", 16 * GIB),
            ("tmpfs", 8 * GIB),
            ("tmpfs_inodes", 128),
        ],
        &["--cgroup-fixture", fixture.root.to_str().unwrap()],
    );
    let row = fixture.submit(
        "after-completion-order-upgrade",
        fixture.command(),
        8 * GIB,
        &[],
    );
    assert_eq!(row["claim_basis"]["memory"]["highest_peak"], 5 * GIB);
    assert_eq!(row["resources"]["memory"], 7 * GIB);
    fixture.finish("after-completion-order-upgrade", GIB);
}

#[test]
fn learned_claims_a_hit_cannot_leave_an_unplaceable_cap_queued_forever() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    assert!(fixture.broker.terminate().success());
    fixture.broker = RunningBroker::start_with_options(
        &fixture.state,
        &[
            ("jobs", 1),
            ("cpu", 2),
            ("memory", 4 * GIB),
            ("tmpfs", 4 * GIB),
            ("tmpfs_inodes", 128),
        ],
        &["--cgroup-fixture", fixture.root.to_str().unwrap()],
    );
    let row = fixture.submit("cap-unavailable", fixture.command(), 8 * GIB, &[]);
    assert_eq!(row["resources"]["memory"], 2 * GIB);
    let leaf = only_cgroup_leaf(&fixture.root);
    write_claim_metric(
        &leaf.join("memory.events"),
        "high 0\nmax 1\noom 1\noom_kill 1\noom_group_kill 0\n",
    );
    wait_for(|| {
        status(&fixture.state, "cap-unavailable")["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["code"] == "memory-max-hit")
    });
    fs::remove_file(&fixture.entered).unwrap();
    signal_process(row["worker_pid"].as_u64().unwrap() as u32, "-KILL");
    wait_for(|| {
        let row = status(&fixture.state, "cap-unavailable");
        row["status"] == "failed" || row["memory_retry"] == true
    });
    let ended = status(&fixture.state, "cap-unavailable");
    assert_eq!(ended["status"], "failed");
    assert_eq!(ended["failure_reason"], "memory-retry-unavailable");
    assert_eq!(ended["sequence"], row["sequence"]);
}

#[test]
fn learned_claims_never_restart_a_land_after_publication_is_authoritative() {
    let fixture = LearnedClaimsFixture::new();
    for index in 0..3 {
        let id = format!("land-sample-{index}");
        fixture.submit_kind(&id, "land", fixture.command(), 8 * GIB, &[]);
        fixture.finish(&id, GIB);
    }
    let row = fixture.submit_kind("publishing-land", "land", fixture.command(), 8 * GIB, &[]);
    let pid = row["worker_pid"].as_u64().unwrap().to_string();
    let token = process_start_token(row["worker_pid"].as_u64().unwrap());
    let phase = |name: &str| {
        let mut command = Command::new(BROKER);
        command.args([
            "phase",
            "--state-dir",
            state_argument(&fixture.state),
            "--run-id",
            "publishing-land",
            "--worker-pid",
            &pid,
            "--worker-start-token",
            &token,
            "--checkout",
            row["checkout"].as_str().unwrap(),
            "--head",
            row["head_sha"].as_str().unwrap(),
            "--phase",
            name,
        ]);
        if name == "publishing" {
            command.args(["--gate-exit-status", "0"]);
        }
        output_within_hang_guard(&mut command)
    };
    assert!(phase("gating").status.success());
    wait_for(|| {
        let result = phase("publishing");
        if result.status.success() {
            return true;
        }
        assert_eq!(
            serde_json::from_slice::<Value>(&result.stderr).unwrap()["code"],
            "broker-claim-sample-pending"
        );
        false
    });
    assert_eq!(
        status(&fixture.state, "publishing-land")["phase"],
        "publishing"
    );
    let leaf = only_cgroup_leaf(&fixture.root);
    write_claim_metric(
        &leaf.join("memory.events"),
        "high 0\nmax 1\noom 1\noom_kill 1\noom_group_kill 0\n",
    );
    // A later gate in a batch uses the same worker after earlier publications.
    // Even its checkpoint's hit marker cannot authorize restarting that worker.
    wait_for(|| {
        let result = phase("publishing");
        assert!(!result.status.success());
        let code = serde_json::from_slice::<Value>(&result.stderr).unwrap()["code"].clone();
        assert!(code == "broker-claim-sample-pending" || code == "broker-learned-limit-hit");
        code == "broker-learned-limit-hit"
    });
    signal_process(row["worker_pid"].as_u64().unwrap() as u32, "-KILL");
    wait_for(|| {
        let row = status(&fixture.state, "publishing-land");
        row["status"] == "failed" || row["memory_retry"] == true
    });
    let ended = status(&fixture.state, "publishing-land");
    assert_eq!(ended["memory_retry"], false);
    assert_eq!(ended["status"], "failed");
}

fn assert_batch_publication_prevents_claim_retry(finish_follower: bool, cancel_leader: bool) {
    let fixture = LearnedClaimsFixture::new();
    for index in 0..3 {
        let id = format!("land-sample-{index}");
        fixture.submit_kind(&id, "land", fixture.command(), 8 * GIB, &[]);
        fixture.finish(&id, GIB);
    }
    let head = status(&fixture.state, "land-sample-2")["head_sha"]
        .as_str()
        .unwrap()
        .to_owned();
    let queue_land = |id: &str, branch: &str, request: &str| {
        let mut command = Command::new(BROKER);
        command
            .args([
                "submit",
                "--state-dir",
                state_argument(&fixture.state),
                "--run-id",
                id,
                "--kind",
                "land",
                "--label",
                "batch publication boundary",
                "--repository-id",
                "repo-a",
                "--repository",
                "repo-a",
                "--worktree-id",
                id,
                "--checkout",
                fixture.checkout.to_str().unwrap(),
                "--branch",
                branch,
                "--head",
                &head,
                "--resource",
                "jobs=1",
                "--resource",
                "cpu=1",
                "--resource",
                &format!("memory={}", 8 * GIB),
                "--resource",
                &format!("tmpfs={}", 4 * GIB),
                "--resource",
                "tmpfs_inodes=128",
                "--caller-pid",
                &std::process::id().to_string(),
                "--publication-adapter",
                "github",
                "--publication-request-json",
                request,
                "--env",
                &format!(
                    "_AGCOORD_LAND_PYTHON={}",
                    fixture.checkout.join("agcoord-test-land-python").display()
                ),
                "--",
            ])
            .args(fixture.command());
        let result = output_within_hang_guard(&mut command);
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    };
    queue_land("batch-leader", "leader", "101");
    wait_for(|| fixture.entered.exists());
    let leader = wait_status(&fixture.state, "batch-leader", "running");
    assert_eq!(leader["resources"]["memory"], 2 * GIB);
    queue_land("batch-follower", "follower", "102");
    let pid = leader["worker_pid"].as_u64().unwrap();
    let token = process_start_token(pid);
    let callback = |operation: &str, options: &[&str]| {
        let mut command = Command::new(BROKER);
        command
            .args([
                operation,
                "--state-dir",
                state_argument(&fixture.state),
                "--run-id",
                "batch-leader",
                "--worker-pid",
                &pid.to_string(),
                "--worker-start-token",
                &token,
                "--checkout",
                leader["checkout"].as_str().unwrap(),
                "--head",
                leader["head_sha"].as_str().unwrap(),
            ])
            .args(options);
        output_within_hang_guard(&mut command)
    };
    let claimed = callback("claim-batch", &["--members-json", r#"["batch-follower"]"#]);
    assert!(
        claimed.status.success(),
        "{}",
        String::from_utf8_lossy(&claimed.stderr)
    );
    let slice = callback(
        "set-batch-slice",
        &[
            "--slice-head",
            leader["head_sha"].as_str().unwrap(),
            "--members-json",
            r#"["batch-follower"]"#,
        ],
    );
    assert!(
        slice.status.success(),
        "{}",
        String::from_utf8_lossy(&slice.stderr)
    );
    assert!(
        callback(
            "batch-phase",
            &["--member-run-id", "batch-follower", "--phase", "gating"]
        )
        .status
        .success()
    );
    wait_for(|| {
        let result = callback(
            "batch-phase",
            &[
                "--member-run-id",
                "batch-follower",
                "--phase",
                "publishing",
                "--gate-exit-status",
                "0",
            ],
        );
        if result.status.success() {
            return true;
        }
        assert_eq!(
            serde_json::from_slice::<Value>(&result.stderr).unwrap()["code"],
            "broker-claim-sample-pending"
        );
        false
    });
    assert_eq!(
        status(&fixture.state, "batch-follower")["phase"],
        "publishing"
    );
    assert_ne!(
        status(&fixture.state, "batch-leader")["phase"],
        "publishing"
    );
    if cancel_leader {
        let cancelled = run(&[
            "cancel",
            "--state-dir",
            state_argument(&fixture.state),
            "--run-id",
            "batch-leader",
        ]);
        assert!(
            cancelled.status.success(),
            "{}",
            String::from_utf8_lossy(&cancelled.stderr)
        );
        wait_status(&fixture.state, "batch-leader", "cancelled");
        let follower = status(&fixture.state, "batch-follower");
        assert_eq!(
            follower["status"], "failed",
            "a published batch member restarted after cancellation: {follower}"
        );
        assert!(
            !follower["batch"]["members"]
                .as_array()
                .unwrap()
                .iter()
                .any(|member| member["status"] == "requeued")
        );
        return;
    }
    if finish_follower {
        let result = callback(
            "batch-finish",
            &[
                "--member-run-id",
                "batch-follower",
                "--exit-status",
                "0",
                "--gate-exit-status",
                "0",
            ],
        );
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        wait_status(&fixture.state, "batch-follower", "passed");
    }
    let leaf = only_cgroup_leaf(&fixture.root);
    write_claim_metric(
        &leaf.join("memory.events"),
        "high 0\nmax 1\noom 1\noom_kill 1\noom_group_kill 0\n",
    );
    wait_for(|| {
        status(&fixture.state, "batch-leader")["resource_receipt"]["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["code"] == "memory-max-hit")
    });
    signal_process(pid as u32, "-KILL");
    wait_for(|| {
        let row = status(&fixture.state, "batch-leader");
        row["memory_retry"] == true || row["status"] == "failed"
    });
    let ended = status(&fixture.state, "batch-leader");
    assert_eq!(ended["memory_retry"], false);
    assert_eq!(ended["status"], "failed");
    let follower = wait_status(
        &fixture.state,
        "batch-follower",
        if finish_follower { "passed" } else { "failed" },
    );
    assert_eq!(follower["memory_retry"], false);
    assert!(
        !follower["batch"]["members"]
            .as_array()
            .unwrap()
            .iter()
            .any(|member| member["status"] == "requeued")
    );
}

#[test]
fn learned_claims_never_restart_a_batch_after_a_follower_publishes() {
    assert_batch_publication_prevents_claim_retry(false, false);
}

#[test]
fn learned_claims_never_restart_a_batch_after_a_published_follower_finishes() {
    assert_batch_publication_prevents_claim_retry(true, false);
}

#[test]
fn learned_claims_never_requeue_a_publishing_follower_when_its_leader_is_cancelled() {
    assert_batch_publication_prevents_claim_retry(false, true);
}

#[test]
fn learned_claims_released_0171_client_can_publish_after_a_reduced_gate() {
    let Ok(python) = std::env::var("AGCOORD_TEST_RELEASED_CLIENT_PYTHON") else {
        eprintln!(
            "set AGCOORD_TEST_RELEASED_CLIENT_PYTHON to an unmodified PyPI 0.17.1 environment"
        );
        return;
    };
    let fixture = LearnedClaimsFixture::new();
    for index in 0..3 {
        let id = format!("land-sample-{index}");
        fixture.submit_kind(&id, "land", fixture.command(), 8 * GIB, &[]);
        fixture.finish(&id, GIB);
    }
    let row = fixture.submit_kind("released-land", "land", fixture.command(), 8 * GIB, &[]);
    assert_eq!(row["resources"]["memory"], 2 * GIB);
    let config = fixture.state.join("config.json");
    let mut document: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    document["native_broker"] = json!({"path":BROKER,"allow_development":true});
    fs::write(config, serde_json::to_vec(&document).unwrap()).unwrap();
    let leaf = only_cgroup_leaf(&fixture.root);
    write_claim_metric(&leaf.join("memory.peak"), GIB.to_string());
    let mut callback = Command::new(python);
    callback.args([
        "-I", "-c", concat!(
            "import agcoord,sys; from agcoord.queue import CoordinatorClient; ",
            "assert agcoord.__version__ == '0.17.1'; ",
            "c=CoordinatorClient(state_dir=sys.argv[1],autostart=False); ",
            "c.update_land_phase('released-land',phase='gating',gate_exit_status=None,worker_pid=int(sys.argv[2])); ",
            "c.update_land_phase('released-land',phase='publishing',gate_exit_status=0,worker_pid=int(sys.argv[2])); ",
            "assert c.admitted_run_status('released-land')['phase'] == 'publishing'; ",
            "print('released 0.17.1 publishing callback passed')"
        ),
        fixture.state.to_str().unwrap(), &row["worker_pid"].as_u64().unwrap().to_string(),
    ])
    .env("AGCOORD_RUN_ID", "released-land")
    .env("AGCOORD_RUN_KIND", "land")
    .env("AGCOORD_STATE_DIR", &fixture.state)
    .env("HOME", fixture._directory.path().join("client-home"));
    let result = output_within_hang_guard(&mut callback);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(
        String::from_utf8_lossy(&result.stdout)
            .contains("released 0.17.1 publishing callback passed")
    );
    let published = status(&fixture.state, "released-land");
    assert_eq!(published["phase"], "publishing");
    assert_eq!(published["memory_retry"], false);
    fixture.finish("released-land", GIB);
}

fn restart_learned_overflow(fixture: &mut LearnedClaimsFixture, pools: Value, memory: u64) {
    assert!(fixture.broker.terminate().success());
    let config = fixture.state.join("config.json");
    let mut document: Value = serde_json::from_slice(&fs::read(&config).unwrap()).unwrap();
    document["overflow_pools"] = pools;
    fs::write(config, serde_json::to_vec(&document).unwrap()).unwrap();
    fixture.broker = RunningBroker::start_with_options(
        &fixture.state,
        &[
            ("jobs", 1),
            ("cpu", 2),
            ("memory", memory),
            ("tmpfs", 4 * GIB),
            ("tmpfs_inodes", 128),
        ],
        &["--cgroup-fixture", fixture.root.to_str().unwrap()],
    );
}

fn submit_learned_overflow(fixture: &LearnedClaimsFixture, id: &str) {
    let result = submit_with_resources_and_environment(
        &fixture.state,
        &Submission {
            run_id: id,
            kind: "check",
            repository: "repo-a",
            checkout: &fixture.checkout,
            command: fixture.command(),
            gate_run_id: None,
        },
        &[
            ("cpu", 1),
            ("memory", 8 * GIB),
            ("tmpfs", 4 * GIB),
            ("tmpfs_inodes", 128),
        ],
        &[("_AGCOORD_OVERFLOW", "1")],
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn learned_claims_every_overflow_pool_uses_submitted_claims() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = write_overflow_executor(fixture._directory.path());
    let names = ["ssh", "batch", "cloud-run", "custom"];
    let pools = names
        .iter()
        .map(|name| {
            json!({"name":name,
                "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
                "max_claim":{"memory":8*GIB},
                "capabilities":["memory-receipts-v1","tmpfs-receipts-v1"],
                "executor":[executor],"wait_threshold":0,"max_runtime":600,
                "budget":{"cpu_hours_per_day":1,"rollover_utc":"06:00"}
            })
        })
        .collect::<Vec<_>>();
    restart_learned_overflow(&mut fixture, json!(pools), GIB);
    for name in names {
        let allowed = json!([name]).to_string();
        let row = fixture.submit(
            name,
            fixture.command(),
            8 * GIB,
            &[("_AGCOORD_OVERFLOW", "1"), ("_AGCOORD_RUNTIMES", &allowed)],
        );
        assert_eq!(row["pool"], name);
        assert_eq!(row["resources"], row["submitted_resources"]);
        assert_eq!(row["learned_resources"]["memory"], 2 * GIB);
        let seen = fs::read_to_string(executor.with_extension("seen")).unwrap();
        assert!(seen.contains("8589934592"), "{seen}");
        assert_eq!(
            row["resource_receipt"]["requested"],
            row["submitted_resources"]
        );
        fs::write(&fixture.release, "release").unwrap();
        let ended = wait_status(&fixture.state, name, "passed");
        assert_eq!(ended["memory_retry"], false);
        assert_eq!(ended["resource_receipt"]["peak"], json!({}));
        fs::remove_file(&fixture.release).unwrap();
        fs::remove_file(&fixture.entered).unwrap();
    }
}

#[test]
fn learned_claims_pool_waiting_demand_uses_submitted_claims_and_max_claim() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = write_overflow_executor(fixture._directory.path());
    let pools=[("too-small",4*GIB),("large-enough",16*GIB)].into_iter().map(|(name,max)| json!({
        "name":name,"capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
        "max_claim":{"memory":max},"executor":[executor],"wait_threshold":3600,"max_runtime":600
    })).collect::<Vec<_>>();
    restart_learned_overflow(&mut fixture, json!(pools), 4 * GIB);
    let entered = fixture._directory.path().join("holder-entered");
    let release = fixture._directory.path().join("holder-release");
    let _releases = ReleaseFiles(vec![release.clone()]);
    submit_ok(
        &fixture.state,
        &Submission {
            run_id: "holder",
            kind: "check",
            repository: "other",
            checkout: &fixture.checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    submit_learned_overflow(&fixture, "waiting");
    wait_status(&fixture.state, "waiting", "queued");
    let pools = snapshot(&fixture.state).unwrap()["overflow_pools"].clone();
    assert_eq!(pools[0]["waiting"]["memory"], 0);
    assert_eq!(pools[1]["waiting"]["memory"], 8 * GIB);
    fs::write(&release, "release").unwrap();
    wait_status(&fixture.state, "holder", "passed");
    wait_for(|| fixture.entered.exists());
    fixture.finish("waiting", GIB);
}

#[test]
fn learned_claims_prestart_overflow_refusal_restores_local_learned_claim() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = fixture._directory.path().join("refusing-executor");
    let release_executor = executor.with_extension("release");
    assert!(
        Command::new("mkfifo")
            .arg(&release_executor)
            .status()
            .unwrap()
            .success()
    );
    fs::write(&executor,"#!/bin/sh\nprintf '%s\\n' \"$AGCOORD_OVERFLOW_RESOURCES\" >\"$0.seen\"\nread -r release <\"$0.release\"\nexit 123\n").unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"refuses","capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor],"wait_threshold":0,"max_runtime":600
        }]),
        4 * GIB,
    );
    let entered = fixture._directory.path().join("holder-entered");
    let release = fixture._directory.path().join("holder-release");
    let _releases = ReleaseFiles(vec![release.clone()]);
    submit_ok(
        &fixture.state,
        &Submission {
            run_id: "holder",
            kind: "check",
            repository: "other",
            checkout: &fixture.checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
    );
    wait_for(|| entered.exists());
    submit_learned_overflow(&fixture, "refused");
    let placed = wait_status(&fixture.state, "refused", "running");
    wait_for(|| executor.with_extension("seen").exists());
    assert_eq!(placed["resources"]["memory"], 8 * GIB);
    fs::write(&release_executor, "release\n").unwrap();
    wait_for(|| status(&fixture.state, "refused")["status"] != "running");
    let queued = status(&fixture.state, "refused");
    assert_eq!(queued["status"], "queued", "{queued}");
    assert_eq!(queued["resources"]["memory"], 2 * GIB);
    assert_eq!(queued["resource_receipt"]["requested"]["memory"], 2 * GIB);
    assert_eq!(queued["sequence"], placed["sequence"]);
    fs::write(&release, "release").unwrap();
    wait_status(&fixture.state, "holder", "passed");
    wait_for(|| fixture.entered.exists());
    let local = wait_status(&fixture.state, "refused", "running");
    assert!(local["pool"].is_null());
    assert_eq!(local["resources"]["memory"], 2 * GIB);
    fixture.finish("refused", GIB);
}

#[test]
fn learned_claims_pool_max_claim_refuses_the_submitted_ceiling() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = write_overflow_executor(fixture._directory.path());
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"small","capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "max_claim":{"memory":4*GIB},"capabilities":["memory-receipts-v1","tmpfs-receipts-v1"],
            "executor":[executor],"wait_threshold":0,"max_runtime":600
        }]),
        4 * GIB,
    );
    let refused = submit_with_resources_and_environment(
        &fixture.state,
        &Submission {
            run_id: "too-large-for-pool",
            kind: "check",
            repository: "repo-a",
            checkout: &fixture.checkout,
            command: fixture.command(),
            gate_run_id: None,
        },
        &[
            ("cpu", 1),
            ("memory", 8 * GIB),
            ("tmpfs", 4 * GIB),
            ("tmpfs_inodes", 128),
        ],
        &[
            ("_AGCOORD_OVERFLOW", "1"),
            ("_AGCOORD_RUNTIMES", r#"["small"]"#),
        ],
    );
    assert!(
        !refused.status.success(),
        "a pool cannot accept a submitted ceiling above max_claim"
    );
}

// External executor doubles write a separate attempt result, never job output.
fn memory_executor(fixture: &LearnedClaimsFixture, mode: &str) -> PathBuf {
    let path = fixture._directory.path().join("agc");
    fs::write(
        &path,
        format!(
            r#"#!/usr/bin/python3
import json, os, pathlib, sys
mode = {mode:?}
if '--describe-memory' in sys.argv:
    with open(__file__ + '.probes', 'a') as f: f.write(str(os.getppid()) + '\n')
    if mode == 'undeclared' or (mode == 'environment' and os.environ.get('MEASUREMENT_DISABLED') == '1'): raise SystemExit(2)
    print('{{"memory_readings":1}}')
    raise SystemExit(0)
limit = json.loads(os.environ['AGCOORD_OVERFLOW_RESOURCES'])['memory']
with open(__file__ + '.seen', 'a') as f: f.write(str(limit) + '\n')
if os.environ.get('LEGITIMATE_123') == '1': raise SystemExit(123)
if mode == 'refuse' and not pathlib.Path(__file__ + '.repaired').exists() and 'AGCOORD_OVERFLOW_READING' in os.environ:
    pathlib.Path(os.environ['AGCOORD_OVERFLOW_PREPARATION']).write_text(json.dumps(dict(attempt=os.environ['AGCOORD_OVERFLOW_ATTEMPT'], unavailable=True, reason="memory.peak unavailable")))
    raise SystemExit(123)
reading = dict(attempt=os.environ.get('AGCOORD_OVERFLOW_ATTEMPT', ''),
               limit=limit, peak=limit if limit < 8589934592 else 1073741824,
               oom_kill=1 if limit < 8589934592 else 0)
if mode == 'oversized': reading['peak'] = limit + 1
if mode == 'stale': reading['attempt'] = 'previous-attempt'
print(json.dumps(reading), flush=True)
if mode != 'output-only' and 'AGCOORD_OVERFLOW_READING' in os.environ:
    pathlib.Path(os.environ['AGCOORD_OVERFLOW_READING']).write_text(json.dumps(reading))
raise SystemExit(137 if reading['oom_kill'] else 0)
"#
        ),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    path
}

#[test]
fn overflow_memory_hit_retries_at_ceiling_and_corrects_history() {
    for kind in ["overflow-ssh", "overflow-gcp-batch"] {
        let mut fixture = LearnedClaimsFixture::new();
        fixture.seed();
        let executor = memory_executor(&fixture, "valid");
        restart_learned_overflow(
            &mut fixture,
            json!([{
                "name":"measured", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
                "executor":[executor,kind], "wait_threshold":0,"max_runtime":600
            }]),
            GIB,
        );
        submit_measured_overflow(&fixture, "remote-hit");
        let ended = wait_status(&fixture.state, "remote-hit", "passed");
        assert_eq!(ended["memory_retry"], true, "{ended}");
        assert_eq!(ended["resource_receipt"]["peak"]["memory"], GIB);
        assert_eq!(
            fs::read_to_string(executor.with_file_name("agc.seen")).unwrap(),
            format!("{}\n{}\n", 2 * GIB, 8 * GIB)
        );
        let connection = Connection::open(fixture.state.join("queue.sqlite3")).unwrap();
        let count: i64 = connection
            .query_row(
                "SELECT count(*) FROM claim_samples WHERE run_id='remote-hit'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 2);
        let archived: i64 = connection
            .query_row(
                "SELECT count(*) FROM overflow_charge_history WHERE run_id='remote-hit'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(archived, 1);
        restart_learned_overflow(&mut fixture, json!([]), 16 * GIB);
        let next = fixture.submit("corrected", fixture.command(), 8 * GIB, &[]);
        assert_eq!(next["resources"]["memory"], 3 * GIB);
        fixture.finish("corrected", GIB);
    }
}

#[test]
fn overflow_memory_rejects_output_oversized_and_stale_readings() {
    for mode in ["output-only", "oversized", "stale"] {
        let mut fixture = LearnedClaimsFixture::new();
        fixture.seed();
        let executor = memory_executor(&fixture, mode);
        restart_learned_overflow(
            &mut fixture,
            json!([{
                "name":"measured", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
                "executor":[executor,"overflow-ssh"], "wait_threshold":0,"max_runtime":600
            }]),
            GIB,
        );
        submit_measured_overflow(&fixture, "invalid-reading");
        let ended = wait_status(&fixture.state, "invalid-reading", "failed");
        assert_eq!(ended["exit_status"], 137);
        assert_eq!(ended["memory_retry"], false);
        assert_eq!(ended["resource_receipt"]["peak"], json!({}));
    }
}

#[test]
fn overflow_memory_cloud_run_maximum_uses_submitted_claim() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "valid");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"cloud-run", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "max_claim":{"memory":2*GIB},"capabilities":["memory-receipts-v1"],
            "executor":[executor,"overflow-gcp-run"], "wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    let refused = submit_with_resources_and_environment(
        &fixture.state,
        &Submission {
            run_id: "too-large",
            kind: "check",
            repository: "repo-a",
            checkout: &fixture.checkout,
            command: fixture.command(),
            gate_run_id: None,
        },
        &[
            ("cpu", 1),
            ("memory", 8 * GIB),
            ("tmpfs", 4 * GIB),
            ("tmpfs_inodes", 128),
        ],
        &[
            ("_AGCOORD_OVERFLOW", "1"),
            ("_AGCOORD_RUNTIMES", r#"["cloud-run"]"#),
        ],
    );
    assert!(!refused.status.success());
    assert!(!executor.with_file_name("agc.seen").exists());
}

fn submit_measured_overflow(fixture: &LearnedClaimsFixture, id: &str) {
    let result = submit_with_resources_and_environment(
        &fixture.state,
        &Submission {
            run_id: id,
            kind: "check",
            repository: "repo-a",
            checkout: &fixture.checkout,
            command: fixture.command(),
            gate_run_id: None,
        },
        &[
            ("cpu", 1),
            ("memory", 8 * GIB),
            ("tmpfs", GIB),
            ("tmpfs_inodes", 128),
        ],
        &[("_AGCOORD_OVERFLOW", "1")],
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[test]
fn overflow_memory_waiting_and_maximum_follow_executor_measurements() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "valid");
    let pools = [
        ("ssh", "overflow-ssh"),
        ("batch", "overflow-gcp-batch"),
        ("run", "overflow-gcp-run"),
    ]
    .into_iter()
    .map(|(name, kind)| {
        json!({
            "name":name,"executor":[executor,kind],"wait_threshold":86400,"max_runtime":600,
            "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "max_claim":{"memory":2*GIB},"capabilities":["memory-receipts-v1"]
        })
    })
    .collect::<Vec<_>>();
    restart_learned_overflow(&mut fixture, json!(pools), GIB);
    submit_measured_overflow(&fixture, "waiting-measured");
    let view = snapshot(&fixture.state).unwrap();
    assert_eq!(view["overflow_pools"][0]["waiting"]["memory"], 2 * GIB);
    assert_eq!(view["overflow_pools"][1]["waiting"]["memory"], 2 * GIB);
    assert_eq!(view["overflow_pools"][2]["waiting"]["memory"], 0);
    assert!(!executor.with_file_name("agc.seen").exists());
}

#[test]
fn overflow_memory_undeclared_executor_runs_submitted_claim() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "undeclared");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"old-client", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor,"overflow-ssh"], "wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    submit_measured_overflow(&fixture, "old-client-row");
    let ended = wait_status(&fixture.state, "old-client-row", "passed");
    assert_eq!(ended["memory_retry"], false);
    assert_eq!(
        fs::read_to_string(executor.with_file_name("agc.seen")).unwrap(),
        format!("{}\n", 8 * GIB)
    );
}

#[test]
fn overflow_memory_refusal_is_remembered_without_disabling_pool() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "refuse");
    let pools = json!([{
        "name":"unmeasurable", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
        "executor":[executor,"overflow-ssh"], "wait_threshold":0,"max_runtime":600,"failure_threshold":1
    }]);
    restart_learned_overflow(&mut fixture, pools.clone(), GIB);
    submit_measured_overflow(&fixture, "refused-measurement");
    wait_status(&fixture.state, "refused-measurement", "passed");
    restart_learned_overflow(&mut fixture, pools, GIB);
    submit_measured_overflow(&fixture, "ordinary-row");
    wait_status(&fixture.state, "ordinary-row", "passed");
    assert_eq!(
        fs::read_to_string(executor.with_file_name("agc.seen")).unwrap(),
        format!("{}\n{}\n{}\n", 2 * GIB, 8 * GIB, 8 * GIB)
    );
}

#[test]
fn overflow_memory_declaration_uses_the_jobs_environment() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "environment");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"environment", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor,"overflow-ssh"], "wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    let result = submit_with_resources_and_environment(
        &fixture.state,
        &Submission {
            run_id: "environment-client",
            kind: "check",
            repository: "repo-a",
            checkout: &fixture.checkout,
            command: fixture.command(),
            gate_run_id: None,
        },
        &[
            ("cpu", 1),
            ("memory", 8 * GIB),
            ("tmpfs", GIB),
            ("tmpfs_inodes", 128),
        ],
        &[("_AGCOORD_OVERFLOW", "1"), ("MEASUREMENT_DISABLED", "1")],
    );
    assert!(result.status.success());
    let ended = wait_status(&fixture.state, "environment-client", "passed");
    assert_eq!(ended["memory_retry"], false);
    assert_eq!(
        fs::read_to_string(executor.with_file_name("agc.seen")).unwrap(),
        format!("{}\n", 8 * GIB)
    );
}

#[test]
fn overflow_memory_refusal_retries_then_reports_incident_and_recovers() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "refuse");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"repairable", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor,"overflow-ssh"], "wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    set_overflow_clock(&fixture.state, 0);
    submit_measured_overflow(&fixture, "first-refusal");
    wait_status(&fixture.state, "first-refusal", "passed");
    let view = snapshot(&fixture.state).unwrap();
    assert_eq!(
        view["overflow_pools"][0]["memory_learning"]["state"],
        "cooldown"
    );
    assert_eq!(
        status(&fixture.state, "first-refusal")["memory_learning"]["state"],
        "cooldown"
    );
    let first_deadline = view["overflow_pools"][0]["memory_learning"]["retry_at"].clone();
    set_overflow_clock(&fixture.state, 300 - CLOCK_MARGIN);
    submit_measured_overflow(&fixture, "before-cooldown-expiry");
    wait_status(&fixture.state, "before-cooldown-expiry", "passed");
    assert_eq!(
        fs::read_to_string(executor.with_extension("seen")).unwrap(),
        format!("{}\n{}\n{}\n", 2 * GIB, 8 * GIB, 8 * GIB)
    );
    assert_eq!(
        snapshot(&fixture.state).unwrap()["overflow_pools"][0]["memory_learning"]["retry_at"],
        first_deadline
    );
    set_overflow_clock(&fixture.state, 301);
    submit_measured_overflow(&fixture, "retry-refusal");
    wait_status(&fixture.state, "retry-refusal", "passed");
    let view = snapshot(&fixture.state).unwrap();
    assert_eq!(
        view["overflow_pools"][0]["memory_learning"]["state"],
        "incident"
    );
    assert!(
        view["overflow_pools"][0]["memory_learning"]["reason"]
            .as_str()
            .unwrap()
            .contains("memory.peak")
    );
    let incident_deadline = view["overflow_pools"][0]["memory_learning"]["retry_at"].clone();
    set_overflow_clock(&fixture.state, 301 + 1800 - CLOCK_MARGIN);
    submit_measured_overflow(&fixture, "before-incident-expiry");
    wait_status(&fixture.state, "before-incident-expiry", "passed");
    assert_eq!(
        fs::read_to_string(executor.with_extension("seen")).unwrap(),
        format!(
            "{}\n{}\n{}\n{}\n{}\n{}\n",
            2 * GIB,
            8 * GIB,
            8 * GIB,
            2 * GIB,
            8 * GIB,
            8 * GIB
        )
    );
    assert_eq!(
        snapshot(&fixture.state).unwrap()["overflow_pools"][0]["memory_learning"]["retry_at"],
        incident_deadline
    );
    fs::write(executor.with_file_name("agc.repaired"), "repaired").unwrap();
    set_overflow_clock(&fixture.state, 2102);
    submit_measured_overflow(&fixture, "repaired");
    wait_status(&fixture.state, "repaired", "passed");
    assert_eq!(
        snapshot(&fixture.state).unwrap()["overflow_pools"][0]["memory_learning"]["state"],
        "available"
    );
    assert_eq!(
        fs::read_to_string(executor.with_file_name("agc.seen")).unwrap(),
        format!(
            "{}\n{}\n{}\n{}\n{}\n{}\n{}\n{}\n",
            2 * GIB,
            8 * GIB,
            8 * GIB,
            2 * GIB,
            8 * GIB,
            8 * GIB,
            2 * GIB,
            8 * GIB
        )
    );
}

#[test]
fn overflow_memory_declaration_cache_rechecks_replaced_executable() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "valid");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"cached", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor,"overflow-ssh"], "wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    submit_measured_overflow(&fixture, "cached-one");
    wait_status(&fixture.state, "cached-one", "passed");
    submit_measured_overflow(&fixture, "cached-two");
    wait_status(&fixture.state, "cached-two", "passed");
    let probes = fs::read_to_string(executor.with_file_name("agc.probes"))
        .unwrap()
        .lines()
        .filter(|pid| *pid == fixture.broker.child.as_ref().unwrap().id().to_string())
        .count();
    // Client-side admission can also probe once; the serving broker must reuse its
    // declaration through placement, begin, finish, and repeated scheduler passes.
    assert_eq!(probes, 1, "serving broker must cache its declaration");
    let replacement = executor.with_file_name("replacement");
    fs::rename(&executor, &replacement).unwrap();
    memory_executor(&fixture, "undeclared");
    submit_measured_overflow(&fixture, "new-client");
    wait_status(&fixture.state, "new-client", "passed");
    assert!(
        fs::read_to_string(executor.with_file_name("agc.seen"))
            .unwrap()
            .ends_with(&format!("{}\n", 8 * GIB))
    );
}

#[test]
fn overflow_memory_refusal_rechecks_new_executor_or_destination() {
    for change in ["executable", "destination"] {
        let mut fixture = LearnedClaimsFixture::new();
        fixture.seed();
        let executor = memory_executor(&fixture, "refuse");
        let mut pools = json!([{
            "name":"repairable", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor,"overflow-ssh","--destination","original"], "wait_threshold":0,"max_runtime":600
        }]);
        restart_learned_overflow(&mut fixture, pools.clone(), GIB);
        submit_measured_overflow(&fixture, "before-change");
        wait_status(&fixture.state, "before-change", "passed");
        // Keep the cooldown well ahead of the live test clock. Replacement is the
        // event permitting this retry, never elapsed wall time.
        set_overflow_clock(&fixture.state, -CLOCK_MARGIN);
        if change == "executable" {
            fs::rename(&executor, executor.with_file_name("old-client")).unwrap();
            memory_executor(&fixture, "valid");
        } else {
            fs::write(executor.with_file_name("agc.repaired"), "repaired").unwrap();
            pools[0]["executor"][3] = json!("replacement");
            restart_learned_overflow(&mut fixture, pools, GIB);
        }
        submit_measured_overflow(&fixture, "after-change");
        let ended = wait_status(&fixture.state, "after-change", "passed");
        assert_eq!(ended["memory_retry"], true, "{change}: {ended}");
        assert_eq!(
            snapshot(&fixture.state).unwrap()["overflow_pools"][0]["memory_learning"]["state"],
            "available"
        );
        assert_eq!(
            fs::read_to_string(executor.with_file_name("agc.seen")).unwrap(),
            format!("{}\n{}\n{}\n{}\n", 2 * GIB, 8 * GIB, 2 * GIB, 8 * GIB)
        );
    }
}

#[test]
fn overflow_memory_declaration_rechecks_python_package_changed_in_place() {
    for module in ["overflow_ssh", "overflow_gcp_batch"] {
        let mut fixture = LearnedClaimsFixture::new();
        fixture.seed();
        let search = fixture._directory.path().join("python-modules");
        let package = search.join("agcoord");
        fs::create_dir_all(&package).unwrap();
        fs::write(package.join("__init__.py"), "").unwrap();
        let source = package.join(format!("{module}.py"));
        let install = |mode: &str| {
            fs::write(&source, fs::read(memory_executor(&fixture, mode)).unwrap()).unwrap();
        };
        install("undeclared");
        restart_learned_overflow(
            &mut fixture,
            json!([{
                "name":"python-package", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
                "executor":["/usr/bin/python3","-m",format!("agcoord.{module}")],"wait_threshold":0,"max_runtime":600
            }]),
            GIB,
        );
        let submit = |run_id: &str| {
            let result = submit_with_resources_and_environment(
                &fixture.state,
                &Submission {
                    run_id,
                    kind: "check",
                    repository: "repo-a",
                    checkout: &fixture.checkout,
                    command: fixture.command(),
                    gate_run_id: None,
                },
                &[
                    ("cpu", 1),
                    ("memory", 8 * GIB),
                    ("tmpfs", GIB),
                    ("tmpfs_inodes", 128),
                ],
                &[
                    ("_AGCOORD_OVERFLOW", "1"),
                    ("PYTHONPATH", search.to_str().unwrap()),
                ],
            );
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            wait_status(&fixture.state, run_id, "passed")
        };
        assert_eq!(submit("before-upgrade")["memory_retry"], false);
        // Same interpreter, argv, environment and package path; only loaded code changes.
        fs::write(
            &source,
            fs::read(memory_executor(&fixture, "valid")).unwrap(),
        )
        .unwrap();
        assert_eq!(submit("after-upgrade")["memory_retry"], true);
        fs::write(
            &source,
            fs::read(memory_executor(&fixture, "undeclared")).unwrap(),
        )
        .unwrap();
        assert_eq!(submit("after-support-removed")["memory_retry"], false);
        let broker_pid = fixture.broker.child.as_ref().unwrap().id().to_string();
        assert_eq!(
            fs::read_to_string(source.with_extension("py.probes"))
                .unwrap()
                .lines()
                .filter(|pid| *pid == broker_pid)
                .count(),
            3,
            "one serving-broker declaration per installed package version"
        );
        assert_eq!(
            fs::read_to_string(source.with_extension("py.seen")).unwrap(),
            format!("{}\n{}\n{}\n{}\n", 8 * GIB, 2 * GIB, 8 * GIB, 8 * GIB)
        );
    }
}

#[test]
fn overflow_memory_mixed_tmpfs_envelope_survives_admission_retry_and_restart() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "valid");
    let pools = json!([{
        "name":"mixed", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
        "executor":[executor,"overflow-ssh"], "wait_threshold":0,"max_runtime":600
    }]);
    restart_learned_overflow(&mut fixture, pools.clone(), GIB);
    submit_learned_overflow(&fixture, "mixed-envelope");
    wait_for(|| {
        executor.with_extension("seen").exists()
            || fixture
                .broker
                .child
                .as_mut()
                .unwrap()
                .try_wait()
                .unwrap()
                .is_some()
    });
    if fixture
        .broker
        .child
        .as_mut()
        .unwrap()
        .try_wait()
        .unwrap()
        .is_some()
    {
        let (exit, stderr) = fixture.broker.terminate_with_stderr();
        panic!("valid mixed envelope terminated broker: {exit}: {stderr}");
    }
    let row = wait_status(&fixture.state, "mixed-envelope", "passed");
    assert_eq!(row["memory_retry"], true);
    assert_eq!(
        fs::read_to_string(executor.with_extension("seen")).unwrap(),
        format!("{}\n{}\n", 4 * GIB, 8 * GIB)
    );
    assert_eq!(row["resources"]["tmpfs"], 4 * GIB);
    restart_learned_overflow(&mut fixture, pools, GIB);
    assert_eq!(status(&fixture.state, "mixed-envelope")["status"], "passed");
}

#[test]
fn overflow_memory_page_rounding_never_exceeds_submitted_ceiling() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "valid");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"rounded", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":16*GIB,"tmpfs_inodes":128},
            "executor":[executor,"overflow-ssh"], "wait_threshold":86400,"max_runtime":600
        }]),
        GIB,
    );
    let result = submit_with_resources_and_environment(
        &fixture.state,
        &Submission {
            run_id: "page-rounded",
            kind: "check",
            repository: "repo-a",
            checkout: &fixture.checkout,
            command: fixture.command(),
            gate_run_id: None,
        },
        &[
            ("cpu", 1),
            ("memory", 8 * GIB),
            ("tmpfs", 8 * GIB + 1),
            ("tmpfs_inodes", 128),
        ],
        &[
            ("_AGCOORD_OVERFLOW", "1"),
            ("_AGCOORD_RUNTIMES", r#"["rounded"]"#),
        ],
    );
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        snapshot(&fixture.state).unwrap()["overflow_pools"][0]["waiting"]["memory"],
        8 * GIB
    );
}

#[test]
fn overflow_memory_refusal_without_fallback_finishes_as_no_runtime() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "refuse");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"small", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "max_claim":{"memory":2*GIB},"executor":[executor,"overflow-ssh"],"wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    submit_measured_overflow(&fixture, "no-fallback");
    wait_for(|| {
        snapshot(&fixture.state).unwrap()["overflow_pools"][0]["memory_learning"]["state"]
            == "cooldown"
    });
    wait_for(|| status(&fixture.state, "no-fallback")["status"] != "running");
    let row = status(&fixture.state, "no-fallback");
    assert_eq!(row["status"], "interrupted", "{row}");
    assert_eq!(row["failure_reason"], "overflow-not-started");
    assert_eq!(
        fs::read_to_string(executor.with_extension("seen")).unwrap(),
        format!("{}\n", 2 * GIB)
    );
}

#[test]
fn overflow_memory_cooldown_survives_different_job_metadata() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "refuse");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"same-destination", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor,"overflow-ssh"],"wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    for id in ["build-one", "build-two"] {
        let result = submit_with_resources_and_environment(
            &fixture.state,
            &Submission {
                run_id: id,
                kind: "check",
                repository: "repo-a",
                checkout: &fixture.checkout,
                command: fixture.command(),
                gate_run_id: None,
            },
            &[
                ("cpu", 1),
                ("memory", 8 * GIB),
                ("tmpfs", GIB),
                ("tmpfs_inodes", 128),
            ],
            &[("_AGCOORD_OVERFLOW", "1"), ("CI_BUILD_ID", id)],
        );
        assert!(result.status.success());
        wait_status(&fixture.state, id, "passed");
        set_overflow_clock(&fixture.state, -CLOCK_MARGIN);
    }
    assert_eq!(
        fs::read_to_string(executor.with_extension("seen")).unwrap(),
        format!("{}\n{}\n{}\n", 2 * GIB, 8 * GIB, 8 * GIB)
    );
}

#[test]
fn overflow_memory_finished_collector_does_not_expire_later_land_work() {
    let mut fixture = LearnedClaimsFixture::new();
    let executor = fixture._directory.path().join("agc");
    let wrapper = fixture._directory.path().join("land-wrapper");
    let between = fixture._directory.path().join("between-gates");
    let proceed = fixture._directory.path().join("proceed");
    let report = fixture._directory.path().join("report");
    let _release = ReleaseFiles(vec![proceed.clone()]);
    fs::write(&executor, format!(r#"#!/bin/sh
if [ "$2" = --describe-memory ]; then echo '{{"memory_readings":1}}'; exit 0; fi
token=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)
report() {{ '{BROKER}' overflow-stage --state-dir "$AGCOORD_STATE_DIR" --run-id "$AGCOORD_RUN_ID" --owner-pid $$ --owner-start-token "$token" "$@"; }}
report --stage running || exit 125
report --stage command-finished --exit-status 0 || exit 125
exit 0
"#)).unwrap();
    fs::write(&wrapper,format!(r#"#!/bin/sh
while [ "$1" != -- ]; do shift; done
shift
"$@" || exit 125
trap 'echo stopped > "{report}"; exit 143' TERM
: > '{between}'
while [ ! -e '{proceed}' ]; do {alive} || exit 125; sleep 0.02; done
token=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)
'{BROKER}' overflow-stage --state-dir "$AGCOORD_STATE_DIR" --run-id "$AGCOORD_RUN_ID" --owner-pid $$ --owner-start-token "$token" --stage scheduled
code=$?; echo "$code" > '{report}'; exit "$code"
"#,report=report.display(),between=between.display(),proceed=proceed.display(),alive=shell_test_alive())).unwrap();
    for file in [&executor, &wrapper] {
        fs::set_permissions(file, fs::Permissions::from_mode(0o755)).unwrap();
    }
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"collecting","capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor,"overflow-gcp-batch"],"wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    set_overflow_clock(&fixture.state, 0);
    let submitted = submit_with_resources_and_environment(
        &fixture.state,
        &Submission {
            run_id: "land-after-collector",
            kind: "land",
            repository: "repo-a",
            checkout: &fixture.checkout,
            command: vec!["true".into()],
            gate_run_id: None,
        },
        &[
            ("cpu", 1),
            ("memory", 8 * GIB),
            ("tmpfs", GIB),
            ("tmpfs_inodes", 128),
        ],
        &[
            ("_AGCOORD_OVERFLOW", "1"),
            ("_AGCOORD_LAND_PYTHON", wrapper.to_str().unwrap()),
        ],
    );
    assert!(
        submitted.status.success(),
        "{}",
        String::from_utf8_lossy(&submitted.stderr)
    );
    wait_for(|| between.exists());
    // The collector has exited and been reaped by its land worker. A subsequent
    // phase still has the original runtime budget, not the collector's grace.
    set_overflow_clock(&fixture.state, 31 + CLOCK_MARGIN);
    fs::write(&proceed, "go").unwrap();
    assert_eq!(
        String::from_utf8(wait_for_nonempty_file(&report))
            .unwrap()
            .trim(),
        "0"
    );
    assert_eq!(
        wait_status(&fixture.state, "land-after-collector", "passed")["exit_status"],
        0
    );
}

#[test]
fn overflow_memory_support_cache_separates_row_environments() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "environment");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"same-destination", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor,"overflow-ssh"],"wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    for (id, disabled) in [("enabled", "0"), ("disabled", "1"), ("enabled-again", "0")] {
        let result = submit_with_resources_and_environment(
            &fixture.state,
            &Submission {
                run_id: id,
                kind: "check",
                repository: "repo-a",
                checkout: &fixture.checkout,
                command: fixture.command(),
                gate_run_id: None,
            },
            &[
                ("cpu", 1),
                ("memory", 8 * GIB),
                ("tmpfs", GIB),
                ("tmpfs_inodes", 128),
            ],
            &[
                ("_AGCOORD_OVERFLOW", "1"),
                ("MEASUREMENT_DISABLED", disabled),
            ],
        );
        assert!(result.status.success());
        wait_status(&fixture.state, id, "passed");
        set_overflow_clock(&fixture.state, -CLOCK_MARGIN);
    }
    assert_eq!(
        fs::read_to_string(executor.with_extension("seen")).unwrap(),
        format!(
            "{}\n{}\n{}\n{}\n{}\n",
            2 * GIB,
            8 * GIB,
            8 * GIB,
            3 * GIB,
            8 * GIB
        )
    );
}

#[test]
fn overflow_memory_cooldown_expiry_wakes_queued_row() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "refuse");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"small", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "max_claim":{"memory":2*GIB},"executor":[executor,"overflow-ssh"],"wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    set_overflow_clock(&fixture.state, 0);
    submit_measured_overflow(&fixture, "no-fallback");
    wait_for(|| {
        snapshot(&fixture.state).unwrap()["overflow_pools"][0]["memory_learning"]["state"]
            == "cooldown"
    });
    wait_for(|| status(&fixture.state, "no-fallback")["status"] != "running");
    let row = status(&fixture.state, "no-fallback");
    assert_eq!(row["status"], "interrupted", "{row}");
    assert_eq!(row["failure_reason"], "overflow-not-started");
    assert_eq!(
        fs::read_to_string(executor.with_extension("seen")).unwrap(),
        format!("{}\n", 2 * GIB)
    );
    set_overflow_clock(&fixture.state, -CLOCK_MARGIN);
    submit_measured_overflow(&fixture, "during-cooldown");
    wait_status(&fixture.state, "during-cooldown", "queued");
    fs::write(fixture.state.join("test-observe-idle"), "observe").unwrap();
    wait_for_nonempty_file(&fixture.state.join("test-admission-idle"));
    set_overflow_clock(&fixture.state, 301 + CLOCK_MARGIN);
    wait_status(&fixture.state, "during-cooldown", "interrupted");
    assert_eq!(
        fs::read_to_string(executor.with_extension("seen"))
            .unwrap()
            .lines()
            .count(),
        2
    );
}

#[test]
fn overflow_memory_package_probe_does_not_wait_for_inherited_pipes() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let search = fixture._directory.path().join("modules");
    fs::create_dir_all(search.join("agcoord")).unwrap();
    fs::write(search.join("agcoord/__init__.py"), "").unwrap();
    fs::write(
        search.join("agcoord/overflow_ssh.py"),
        fs::read(memory_executor(&fixture, "valid")).unwrap(),
    )
    .unwrap();
    let release = fixture._directory.path().join("release-probe-child");
    let _release = ReleaseFiles(vec![release.clone()]);
    fs::write(search.join("sitecustomize.py"), format!(r#"import os, sys, subprocess
if sys.argv[0] == '-c':
    subprocess.Popen(['/bin/sh', '-c', 'while [ ! -e "$1" ]; do {alive} || exit; sleep 0.02; done', 'probe-child', {release:?}])
"#,alive=shell_test_alive(),release=release.to_str().unwrap())).unwrap();
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"package", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":["/usr/bin/python3","-m","agcoord.overflow_ssh"],"wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    let state = fixture.state.clone();
    let checkout = fixture.checkout.clone();
    let command = fixture.command();
    let (send, receive) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let result = submit_with_resources_and_environment(
            &state,
            &Submission {
                run_id: "bounded-probe",
                kind: "check",
                repository: "repo-a",
                checkout: &checkout,
                command,
                gate_run_id: None,
            },
            &[
                ("cpu", 1),
                ("memory", 8 * GIB),
                ("tmpfs", GIB),
                ("tmpfs_inodes", 128),
            ],
            &[
                ("_AGCOORD_OVERFLOW", "1"),
                ("PYTHONPATH", search.to_str().unwrap()),
            ],
        );
        let _ = send.send(result.status.success());
    });
    let finished = receive.recv_timeout(HANG_GUARD);
    if finished.is_err() {
        // Release a blocked baseline probe before joining its submission thread.
        fs::write(&release, "release").unwrap();
    }
    thread.join().unwrap();
    assert_eq!(
        finished.ok(),
        Some(true),
        "package probe waited for a child's inherited pipe"
    );
    let row = wait_status(&fixture.state, "bounded-probe", "passed");
    // Both submission and the serving broker must finish while pipes remain held.
    fs::write(&release, "release").unwrap();
    assert_eq!(row["resources"]["memory"], 8 * GIB);
    assert_eq!(row["memory_retry"], false);
}

fn finished_command_case(mode: &str) {
    finished_command_case_for(mode, "overflow-gcp-batch");
}

/// `executor_name` selects whether the broker asks the executor for its memory
/// declaration: `overflow-gcp-batch` declares and measures, `overflow-gcp-run` never does.
fn finished_command_case_for(mode: &str, executor_name: &str) {
    let mut fixture = LearnedClaimsFixture::new();
    let executor = fixture._directory.path().join("agc");
    let reported = fixture._directory.path().join("command-result");
    let release = fixture._directory.path().join("telemetry-release");
    let duplicate = fixture._directory.path().join("duplicate-result");
    let verdict = if mode == "exit123" { 123 } else { 0 };
    let end = match mode {
        "exit123" => "exit 123".to_owned(),
        "error" => "exit 42".to_owned(),
        "duplicate" => format!(
            "report --stage running; report --stage command-finished --exit-status 42; echo $? > '{}'; exit 0",
            duplicate.display()
        ),
        _ => "exit 0".to_owned(),
    };
    let _release = ReleaseFiles(vec![release.clone()]);
    fs::write(&executor,format!(r#"#!/bin/sh
if [ "$2" = --describe-memory ]; then echo '{{"memory_readings":1}}'; exit 0; fi
token=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)
report() {{ '{broker}' overflow-stage --state-dir "$AGCOORD_STATE_DIR" --run-id "$AGCOORD_RUN_ID" --owner-pid $$ --owner-start-token "$token" "$@"; }}
report --stage running || exit 125
report --stage command-finished --exit-status {verdict}
status=$?
echo "$status" > '{reported}'
[ "$status" = 0 ] || exit 125
trap 'exit 143' TERM
while [ ! -e '{release}' ]; do {alive} || exit 125; sleep 0.02; done
{end}
"#,broker=BROKER,reported=reported.display(),release=release.display(),alive=shell_test_alive())).unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"collecting", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor,executor_name],"wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    set_overflow_clock(&fixture.state, 0);
    submit_measured_overflow(&fixture, "telemetry-after-success");
    assert_eq!(
        String::from_utf8(wait_for_nonempty_file(&reported))
            .unwrap()
            .trim(),
        "0"
    );
    // Provider verdict is already recorded; collector expiry must preserve it.
    if mode == "expiry" {
        set_overflow_clock(&fixture.state, 601);
    } else {
        fs::write(&release, "release").unwrap();
    }
    let ended = wait_status(
        &fixture.state,
        "telemetry-after-success",
        if verdict == 0 { "passed" } else { "failed" },
    );
    assert!(ended["failure_reason"].is_null(), "{ended}");
    assert_eq!(ended["exit_status"], verdict);
    assert_eq!(ended["attempts"], 1);
    if mode == "duplicate" {
        assert_ne!(
            String::from_utf8(wait_for_nonempty_file(&duplicate))
                .unwrap()
                .trim(),
            "0"
        );
    }
}

#[test]
fn overflow_memory_finished_command_survives_telemetry_past_runtime_bound() {
    finished_command_case("expiry");
}
#[test]
fn overflow_memory_finished_command_survives_collector_error() {
    finished_command_case("error");
}
#[test]
fn overflow_memory_duplicate_running_cannot_replace_completion() {
    finished_command_case("duplicate");
}
// An executor that measures nothing (Cloud Run, or a Batch pool without the memory
// declaration) still drains the job's output after the provider finished it, so its
// `command-finished` report gives it the same collection grace and keeps its verdict.
#[test]
fn overflow_unmeasured_finished_command_survives_output_drain_past_runtime_bound() {
    finished_command_case_for("expiry", "overflow-gcp-run");
}
#[test]
fn overflow_unmeasured_finished_command_survives_collector_error() {
    finished_command_case_for("error", "overflow-gcp-run");
}
#[test]
fn overflow_unmeasured_duplicate_running_cannot_replace_completion() {
    finished_command_case_for("duplicate", "overflow-gcp-run");
}

fn console_package_upgrade(safe: bool) {
    for module in ["overflow_ssh", "overflow_gcp_batch"] {
        let mut fixture = LearnedClaimsFixture::new();
        fixture.seed();
        let search = fixture._directory.path().join("python-modules");
        let package = search.join("agcoord");
        fs::create_dir_all(&package).unwrap();
        fs::write(package.join("__init__.py"), "").unwrap();
        let source = package.join(format!("{module}.py"));
        let install = |mode: &str| {
            fs::write(&source, fs::read(memory_executor(&fixture, mode)).unwrap()).unwrap();
        };
        install("undeclared");
        let launch_dir = fixture._directory.path().join("launchers");
        fs::create_dir(&launch_dir).unwrap();
        if safe {
            fs::create_dir(launch_dir.join("agcoord")).unwrap();
            fs::write(launch_dir.join("agcoord/__init__.py"), "").unwrap();
        }
        let launcher = launch_dir.join("agc");
        fs::write(
            &launcher,
            format!("#!/usr/bin/python3\nimport agcoord.{module}\n"),
        )
        .unwrap();
        fs::set_permissions(&launcher, fs::Permissions::from_mode(0o755)).unwrap();
        restart_learned_overflow(
            &mut fixture,
            json!([{
                "name":"python-package", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
                "executor":[launcher, "overflow-ssh"],"wait_threshold":0,"max_runtime":600
            }]),
            GIB,
        );
        let submit = |run_id: &str| {
            let result = submit_with_resources_and_environment(
                &fixture.state,
                &Submission {
                    run_id,
                    kind: "check",
                    repository: "repo-a",
                    checkout: &fixture.checkout,
                    command: fixture.command(),
                    gate_run_id: None,
                },
                &[
                    ("cpu", 1),
                    ("memory", 8 * GIB),
                    ("tmpfs", GIB),
                    ("tmpfs_inodes", 128),
                ],
                &[
                    ("_AGCOORD_OVERFLOW", "1"),
                    ("PYTHONPATH", search.to_str().unwrap()),
                    ("PYTHONSAFEPATH", if safe { "1" } else { "" }),
                ],
            );
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            wait_status(&fixture.state, run_id, "passed")
        };
        assert_eq!(submit("before-upgrade")["memory_retry"], false);
        // Same interpreter, argv, environment and package path; only loaded code changes.
        fs::write(
            &source,
            fs::read(memory_executor(&fixture, "valid")).unwrap(),
        )
        .unwrap();
        assert_eq!(submit("after-upgrade")["memory_retry"], true);
        fs::write(
            &source,
            fs::read(memory_executor(&fixture, "undeclared")).unwrap(),
        )
        .unwrap();
        assert_eq!(submit("after-support-removed")["memory_retry"], false);
        let broker_pid = fixture.broker.child.as_ref().unwrap().id().to_string();
        assert_eq!(
            fs::read_to_string(source.with_extension("py.probes"))
                .unwrap()
                .lines()
                .filter(|pid| *pid == broker_pid)
                .count(),
            3,
            "one serving-broker declaration per installed package version"
        );
        assert_eq!(
            fs::read_to_string(source.with_extension("py.seen")).unwrap(),
            format!("{}\n{}\n{}\n{}\n", 8 * GIB, 2 * GIB, 8 * GIB, 8 * GIB)
        );
    }
}

#[test]
fn overflow_memory_console_script_rechecks_package_changed_in_place() {
    console_package_upgrade(false);
}
#[test]
fn overflow_memory_console_safepath_fingerprints_actual_package() {
    console_package_upgrade(true);
}

#[test]
fn overflow_memory_carried_exit123_runs_once() {
    finished_command_case("exit123");
}

#[test]
fn overflow_memory_unmeasured_cooldown_command_exit123_runs_once() {
    let mut fixture = LearnedClaimsFixture::new();
    fixture.seed();
    let executor = memory_executor(&fixture, "refuse");
    restart_learned_overflow(
        &mut fixture,
        json!([{
            "name":"same-destination", "capacities":{"jobs":1,"cpu":2,"memory":16*GIB,"tmpfs":8*GIB,"tmpfs_inodes":128},
            "executor":[executor,"overflow-ssh"],"wait_threshold":0,"max_runtime":600
        }]),
        GIB,
    );
    for id in ["build-one", "build-two"] {
        let result = submit_with_resources_and_environment(
            &fixture.state,
            &Submission {
                run_id: id,
                kind: "check",
                repository: "repo-a",
                checkout: &fixture.checkout,
                command: fixture.command(),
                gate_run_id: None,
            },
            &[
                ("cpu", 1),
                ("memory", 8 * GIB),
                ("tmpfs", GIB),
                ("tmpfs_inodes", 128),
            ],
            &[
                ("_AGCOORD_OVERFLOW", "1"),
                ("LEGITIMATE_123", if id == "build-two" { "1" } else { "0" }),
            ],
        );
        assert!(result.status.success());
        let ended = wait_status(
            &fixture.state,
            id,
            if id == "build-two" {
                "failed"
            } else {
                "passed"
            },
        );
        if id == "build-two" {
            assert_eq!(ended["exit_status"], 123);
            assert_eq!(ended["attempts"], 1);
        }
        set_overflow_clock(&fixture.state, -CLOCK_MARGIN);
    }
    assert_eq!(
        fs::read_to_string(executor.with_extension("seen")).unwrap(),
        format!("{}\n{}\n{}\n", 2 * GIB, 8 * GIB, 8 * GIB)
    );
}

#[test]
fn overflow_memory_local_retry_after_overflow_oom_uses_local_verdict() {
    for (overflow_exit, local_fail, expected_status, expected_exit) in
        [(137, false, "passed", 0), (0, true, "failed", 1)]
    {
        let mut fixture = LearnedClaimsFixture::new();
        fixture.seed();
        let executor = fixture._directory.path().join("agc");
        let overflow_done = fixture._directory.path().join("overflow-done");
        fs::write(
            &executor,
            format!(
                r#"#!/bin/sh
if [ "$2" = --describe-memory ]; then echo '{{"memory_readings":1}}'; exit 0; fi
token=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)
report() {{ '{broker}' overflow-stage --state-dir "$AGCOORD_STATE_DIR" --run-id "$AGCOORD_RUN_ID" --owner-pid $$ --owner-start-token "$token" "$@"; }}
report --stage running || exit 125
report --stage command-finished --exit-status {overflow_exit} || exit 125
printf '{{"attempt":"%s","limit":%s,"peak":%s,"oom_kill":1}}' "$AGCOORD_OVERFLOW_ATTEMPT" "{limit}" "{limit}" > "$AGCOORD_OVERFLOW_READING"
: > '{overflow_done}'
exit {overflow_exit}
"#,
                broker = BROKER,
                limit = 2 * GIB,
                overflow_exit = overflow_exit,
                overflow_done = overflow_done.display(),
            ),
        )
        .unwrap();
        fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
        restart_learned_overflow(
            &mut fixture,
            json!([{
                "name": "measured",
                "capacities": {"jobs": 1, "cpu": 2, "memory": 16 * GIB, "tmpfs": 8 * GIB, "tmpfs_inodes": 128},
                "max_claim": {"memory": 2 * GIB},
                "executor": [executor, "overflow-ssh"],
                "wait_threshold": 0,
                "max_runtime": 600
            }]),
            16 * GIB,
        );

        let blocker_entered = fixture._directory.path().join("blocker-entered");
        let blocker_release = fixture._directory.path().join("blocker-release");
        let _release = ReleaseFiles(vec![blocker_release.clone(), fixture.release.clone()]);
        let blocker = submit_with_resources_and_environment(
            &fixture.state,
            &Submission {
                run_id: "local-blocker",
                kind: "check",
                repository: "repo-a",
                checkout: &fixture.checkout,
                command: blocking_command(&blocker_entered, &blocker_release, None),
                gate_run_id: None,
            },
            &[
                ("cpu", 1),
                ("memory", 8 * GIB),
                ("tmpfs", GIB),
                ("tmpfs_inodes", 128),
            ],
            &[("_AGCOORD_RUNTIMES", r#"["local"]"#)],
        );
        assert!(blocker.status.success());
        wait_for(|| blocker_entered.exists());

        if local_fail {
            fs::write(fixture._directory.path().join("fail-command"), "fail").unwrap();
        }
        submit_measured_overflow(&fixture, "local-retry");
        wait_for(|| {
            overflow_done.exists() && status(&fixture.state, "local-retry")["status"] == "queued"
        });
        fs::write(&blocker_release, "release").unwrap();
        wait_status(&fixture.state, "local-blocker", "passed");

        wait_for(|| fixture.entered.exists());
        let leaf = only_cgroup_leaf(&fixture.root);
        write_claim_metric(&leaf.join("memory.peak"), (4 * GIB).to_string());
        fs::write(&fixture.release, "release").unwrap();
        let ended = wait_status(&fixture.state, "local-retry", expected_status);
        assert_eq!(ended["exit_status"], expected_exit, "{ended}");
        assert_eq!(ended["memory_retry"], true, "{ended}");
        let connection = Connection::open(fixture.state.join("queue.sqlite3")).unwrap();
        let leftover: i64 = connection
            .query_row(
                "SELECT count(*) FROM overflow_memory_attempts WHERE run_id = 'local-retry'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(leftover, 0);
    }
}

fn submit_local_image(
    state_dir: &Path,
    run_id: &str,
    repository: &str,
    checkout: &Path,
    resources: &[(&str, u64)],
    environment: &[(&str, &str)],
    command: Vec<String>,
) -> Output {
    let mut arguments = vec![
        "submit".to_owned(),
        "--state-dir".to_owned(),
        state_argument(state_dir).to_owned(),
        "--run-id".to_owned(),
        run_id.to_owned(),
        "--kind".to_owned(),
        "check".to_owned(),
        "--label".to_owned(),
        format!("{run_id} label"),
        "--repository-id".to_owned(),
        repository.to_owned(),
        "--repository".to_owned(),
        repository.to_owned(),
        "--worktree-id".to_owned(),
        format!("worktree-{run_id}"),
        "--checkout".to_owned(),
        checkout.to_str().unwrap().to_owned(),
        "--branch".to_owned(),
        "ticket".to_owned(),
        "--head".to_owned(),
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
        "--resource".to_owned(),
        "jobs=1".to_owned(),
        "--caller-pid".to_owned(),
        std::process::id().to_string(),
        "--local-image".to_owned(),
    ];
    for (name, units) in resources {
        arguments.extend(["--resource".to_owned(), format!("{name}={units}")]);
    }
    for (name, value) in environment {
        arguments.extend(["--env".to_owned(), format!("{name}={value}")]);
    }
    arguments.push("--".to_owned());
    arguments.extend(command);
    let refs: Vec<&str> = arguments.iter().map(String::as_str).collect();
    run(&refs)
}

fn write_fake_local_image_python(path: &Path) {
    let image_id = "ab".repeat(32);
    let script = format!(
        r#"#!/bin/sh
set -eu
token=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)
report() {{
    '{broker}' local-image-stage \
        --state-dir "$AGCOORD_STATE_DIR" \
        --run-id "$AGCOORD_RUN_ID" \
        --owner-pid $$ \
        --owner-start-token "$token" \
        "$@"
}}
if [ -n "${{ARGV_OUT:-}}" ]; then
    printf '%s\n' "$@" > "$ARGV_OUT"
fi
if [ -n "${{PREP_ENTERED:-}}" ]; then
    printf '%s\n' "$$" > "$PREP_ENTERED"
fi
if [ -n "${{PREP_RELEASE:-}}" ]; then
    while [ ! -e "$PREP_RELEASE" ]; do
        sleep 0.02
    done
fi
if [ "${{PREP_FAIL:-0}}" = "1" ]; then
    report --stage unavailable --step export --detail "simulated export failure"
    exit 125
fi
report --stage prepared --image-id '{image_id}'
report --stage enter --image-id '{image_id}'
if [ -n "${{CMD_ENTERED:-}}" ]; then
    : > "$CMD_ENTERED"
fi
if [ -n "${{CMD_RELEASE:-}}" ]; then
    while [ ! -e "$CMD_RELEASE" ]; do
        sleep 0.02
    done
fi
exit 0
"#,
        broker = BROKER,
        image_id = image_id,
    );
    fs::write(path, script).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

fn start_local_image_broker(
    directory: &TestDirectory,
    capacities: &[(&str, u64)],
    overflow_pools: Option<Value>,
) -> (PathBuf, RunningBroker) {
    let fixture_raw = directory.path().join("quota-fs");
    fs::create_dir_all(&fixture_raw).unwrap();
    let fixture = fs::canonicalize(&fixture_raw).unwrap();
    let state = fixture.join("state");
    fs::create_dir_all(&state).unwrap();
    let mut config = json!({
        "bindings": {
            "disk": {
                "backend": "project-quota",
                "kind": "storage",
                "mode": "required",
                "unit": "bytes"
            },
            "disk_inodes": {
                "backend": "project-quota",
                "kind": "inodes",
                "mode": "required",
                "unit": "inodes"
            }
        }
    });
    if let Some(pools) = overflow_pools {
        config["overflow_pools"] = pools;
    }
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    let broker = RunningBroker::start_with_options(
        &state,
        capacities,
        &[
            "--project-quota-fixture",
            fixture.to_str().unwrap(),
            "--local-userns",
            "available",
        ],
    );
    (state, broker)
}

fn wait_for_path_while_live(state: &Path, run_id: &str, path: &Path) {
    wait_for(|| {
        if path.exists() {
            return true;
        }
        let row = status(state, run_id);
        let st = row["status"].as_str().unwrap_or("");
        if matches!(st, "passed" | "failed" | "cancelled" | "interrupted") {
            panic!(
                "run {run_id} ended early ({st}) before creating {}: {row}",
                path.display()
            );
        }
        false
    });
}

#[test]
fn unmanaged_broker_keeps_its_local_image_wrapper_off_host_installed_entrypoints() {
    let directory = TestDirectory::new("local-image-unmanaged-wrapper");
    let checkout = directory.path().join("repo");
    fs::create_dir_all(&checkout).unwrap();
    let fake_py = directory.path().join("fake-local-image-python");
    write_fake_local_image_python(&fake_py);
    let argv = directory.path().join("wrapper-argv");
    let (state, _broker) = start_local_image_broker(
        &directory,
        &[
            ("jobs", 2),
            ("cpu", 2),
            ("memory", 4096),
            ("disk", 64 * 1024 * 1024),
            ("disk_inodes", 4096),
        ],
        None,
    );
    let submitted = submit_local_image(
        &state,
        "img-unmanaged",
        "repo",
        &checkout,
        &[
            ("cpu", 1),
            ("memory", 1024),
            ("disk", 8 * 1024 * 1024),
            ("disk_inodes", 256),
        ],
        &[
            ("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_py.to_str().unwrap()),
            ("ARGV_OUT", argv.to_str().unwrap()),
        ],
        vec!["true".to_owned()],
    );
    assert!(submitted.status.success(), "{submitted:?}");
    wait_status(&state, "img-unmanaged", "passed");
    let words: Vec<String> = fs::read_to_string(&argv)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    let separator = words.iter().position(|word| word == "--").unwrap();
    assert_eq!(&words[..2], ["-m", "agcoord.local_image"], "{words:?}");
    // Without `--unmanaged` the wrapper runs only the host-installed entrypoints, which an
    // unmanaged broker's jobs must never use, whatever the host has installed.
    assert!(
        words[..separator].iter().any(|word| word == "--unmanaged"),
        "{words:?}"
    );
    assert_eq!(&words[separator + 1..], ["true"], "{words:?}");
}

#[test]
fn local_image_preparation_queues_same_repo_without_claims_and_wakes_on_prepared() {
    let directory = TestDirectory::new("local-image-prepare-queues");
    let checkout_a = directory.path().join("repo-a");
    let checkout_b = directory.path().join("repo-b");
    fs::create_dir_all(&checkout_a).unwrap();
    fs::create_dir_all(&checkout_b).unwrap();
    let fake_py = directory.path().join("fake-local-image-python");
    write_fake_local_image_python(&fake_py);
    let fake_py_str = fake_py.to_str().unwrap();

    let (state, _broker) = start_local_image_broker(
        &directory,
        &[
            ("jobs", 4),
            ("cpu", 4),
            ("memory", 4096),
            ("disk", 64 * 1024 * 1024),
            ("disk_inodes", 4096),
        ],
        None,
    );

    let prep1_entered = directory.path().join("prep1-entered");
    let prep1_release = directory.path().join("prep1-release");
    let cmd1_entered = directory.path().join("cmd1-entered");
    let cmd1_release = directory.path().join("cmd1-release");
    let cmd2_entered = directory.path().join("cmd2-entered");
    let cmd2_release = directory.path().join("cmd2-release");
    let _release = ReleaseFiles(vec![
        prep1_release.clone(),
        cmd1_release.clone(),
        cmd2_release.clone(),
    ]);

    let first = submit_local_image(
        &state,
        "img-a-1",
        "repo-a",
        &checkout_a,
        &[
            ("cpu", 1),
            ("memory", 1024),
            ("disk", 8 * 1024 * 1024),
            ("disk_inodes", 256),
        ],
        &[
            ("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_py_str),
            ("PREP_ENTERED", prep1_entered.to_str().unwrap()),
            ("PREP_RELEASE", prep1_release.to_str().unwrap()),
            ("CMD_ENTERED", cmd1_entered.to_str().unwrap()),
            ("CMD_RELEASE", cmd1_release.to_str().unwrap()),
        ],
        vec!["true".to_owned()],
    );
    assert!(first.status.success(), "{first:?}");
    wait_for_path_while_live(&state, "img-a-1", &prep1_entered);

    // Second local-image job for the same repo must stay queued without holding claims.
    let second = submit_local_image(
        &state,
        "img-a-2",
        "repo-a",
        &checkout_a,
        &[
            ("cpu", 1),
            ("memory", 1024),
            ("disk", 8 * 1024 * 1024),
            ("disk_inodes", 256),
        ],
        &[
            ("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_py_str),
            ("CMD_ENTERED", cmd2_entered.to_str().unwrap()),
            ("CMD_RELEASE", cmd2_release.to_str().unwrap()),
        ],
        vec!["true".to_owned()],
    );
    assert!(second.status.success(), "{second:?}");

    wait_for(|| {
        let row = status(&state, "img-a-2");
        row["status"] == "queued" && row["blocked_by"] == json!(["local-image-prepare:img-a-1"])
    });
    let snap = snapshot(&state).unwrap();
    assert_eq!(snap["allocations"]["jobs"], 1, "{snap}");
    assert_eq!(snap["allocations"]["cpu"], 1, "{snap}");
    assert_eq!(snap["allocations"]["memory"], 1024, "{snap}");
    assert_eq!(snap["allocations"]["disk"], 8 * 1024 * 1024, "{snap}");
    assert_eq!(snap["allocations"]["disk_inodes"], 256, "{snap}");

    // Unrelated native job in repo-a and local-image job in repo-b both schedule immediately.
    let native_a = submit_with_resources(
        &state,
        &Submission {
            run_id: "native-a",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout_a,
            command: vec!["true".to_owned()],
            gate_run_id: None,
        },
        &[("cpu", 1), ("memory", 512)],
    );
    assert!(native_a.status.success());
    let img_b = submit_local_image(
        &state,
        "img-b-1",
        "repo-b",
        &checkout_b,
        &[
            ("cpu", 1),
            ("memory", 512),
            ("disk", 8 * 1024 * 1024),
            ("disk_inodes", 256),
        ],
        &[("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_py_str)],
        vec!["true".to_owned()],
    );
    assert!(img_b.status.success());
    wait_status(&state, "native-a", "passed");
    wait_status(&state, "img-b-1", "passed");

    // Still queued with zero claims while img-a-1 is preparing.
    assert_eq!(status(&state, "img-a-2")["status"], "queued");

    // Release preparation on img-a-1 while keeping img-a-1's command running:
    // img-a-2 must start immediately and run concurrently with img-a-1!
    fs::write(&prep1_release, "go").unwrap();
    wait_for(|| cmd1_entered.exists() && cmd2_entered.exists());
    assert_eq!(status(&state, "img-a-1")["status"], "running");
    assert_eq!(status(&state, "img-a-2")["status"], "running");

    fs::write(&cmd1_release, "done").unwrap();
    fs::write(&cmd2_release, "done").unwrap();
    wait_status(&state, "img-a-1", "passed");
    wait_status(&state, "img-a-2", "passed");
}

#[test]
fn local_image_preparation_hold_clears_on_unavailable_cancel_and_sigkill() {
    for mode in ["unavailable", "cancel", "sigkill"] {
        let directory = TestDirectory::new(&format!("local-image-prepare-{mode}"));
        let checkout = directory.path().join("repo-a");
        fs::create_dir_all(&checkout).unwrap();
        let fake_py = directory.path().join("fake-local-image-python");
        write_fake_local_image_python(&fake_py);
        let fake_py_str = fake_py.to_str().unwrap();

        let (state, _broker) = start_local_image_broker(
            &directory,
            &[
                ("jobs", 2),
                ("cpu", 2),
                ("disk", 64 * 1024 * 1024),
                ("disk_inodes", 4096),
            ],
            None,
        );

        let prep1_entered = directory.path().join("prep1-entered");
        let prep1_release = directory.path().join("prep1-release");
        let _release = ReleaseFiles(vec![prep1_release.clone()]);

        let mut env1 = vec![
            ("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_py_str),
            ("PREP_ENTERED", prep1_entered.to_str().unwrap()),
            ("PREP_RELEASE", prep1_release.to_str().unwrap()),
        ];
        if mode == "unavailable" {
            env1.push(("PREP_FAIL", "1"));
        }
        let first = submit_local_image(
            &state,
            "prep-first",
            "repo-a",
            &checkout,
            &[("cpu", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 256)],
            &env1,
            vec!["true".to_owned()],
        );
        assert!(first.status.success(), "{mode}: {first:?}");
        wait_for_path_while_live(&state, "prep-first", &prep1_entered);

        let second = submit_local_image(
            &state,
            "prep-second",
            "repo-a",
            &checkout,
            &[("cpu", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 256)],
            &[("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_py_str)],
            vec!["true".to_owned()],
        );
        assert!(second.status.success(), "{mode}: {second:?}");
        wait_for(|| {
            status(&state, "prep-second")["blocked_by"] == json!(["local-image-prepare:prep-first"])
        });

        match mode {
            "unavailable" => {
                fs::write(&prep1_release, "fail-now").unwrap();
                let first_end = wait_status(&state, "prep-first", "failed");
                assert_eq!(first_end["failure_reason"], "local-image-unavailable");
            }
            "cancel" => {
                let cancelled = run(&[
                    "cancel",
                    "--state-dir",
                    state_argument(&state),
                    "--run-id",
                    "prep-first",
                ]);
                assert!(cancelled.status.success());
                wait_status(&state, "prep-first", "cancelled");
            }
            "sigkill" => {
                let pid: u32 = fs::read_to_string(&prep1_entered)
                    .unwrap()
                    .trim()
                    .parse()
                    .unwrap();
                signal_process(pid, "-KILL");
                wait_for(|| status(&state, "prep-first")["status"] != "running");
            }
            _ => unreachable!(),
        }

        // Second job must wake and pass in every mode (never stranded).
        let second_end = wait_status(&state, "prep-second", "passed");
        assert_eq!(second_end["exit_status"], 0, "{mode}: {second_end}");
    }
}

#[test]
fn local_image_preparation_does_not_block_overflow_to_idle_pool() {
    let directory = TestDirectory::new("local-image-prepare-overflow");
    let checkout = directory.path().join("repo-a");
    fs::create_dir_all(&checkout).unwrap();
    let fake_py = directory.path().join("fake-local-image-python");
    write_fake_local_image_python(&fake_py);
    let fake_py_str = fake_py.to_str().unwrap();

    let pool_exec = directory.path().join("pool-exec");
    fs::write(
        &pool_exec,
        format!(
            "#!/bin/sh\ntoken=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)\n\
             '{broker}' overflow-stage --state-dir \"$AGCOORD_STATE_DIR\" \
             --run-id \"$AGCOORD_RUN_ID\" --owner-pid $$ --owner-start-token \"$token\" \
             --stage running\nexit 0\n",
            broker = BROKER,
        ),
    )
    .unwrap();
    fs::set_permissions(&pool_exec, fs::Permissions::from_mode(0o755)).unwrap();

    let (state, _broker) = start_local_image_broker(
        &directory,
        &[
            ("jobs", 2),
            ("cpu", 2),
            ("disk", 64 * 1024 * 1024),
            ("disk_inodes", 4096),
        ],
        Some(json!([{
            "name": "remote-pool",
            "capacities": {"jobs": 2, "cpu": 2, "disk": 64 * 1024 * 1024, "disk_inodes": 4096},
            "executor": [pool_exec],
            "wait_threshold": 0,
            "max_start_wait": 30,
            "max_runtime": 60
        }])),
    );

    let prep1_entered = directory.path().join("prep1-entered");
    let prep1_release = directory.path().join("prep1-release");
    let _release = ReleaseFiles(vec![prep1_release.clone()]);

    let first = submit_local_image(
        &state,
        "local-prep",
        "repo-a",
        &checkout,
        &[("cpu", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 256)],
        &[
            ("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_py_str),
            ("_AGCOORD_RUNTIMES", r#"["local"]"#),
            ("PREP_ENTERED", prep1_entered.to_str().unwrap()),
            ("PREP_RELEASE", prep1_release.to_str().unwrap()),
        ],
        vec!["true".to_owned()],
    );
    assert!(first.status.success(), "{first:?}");
    wait_for_path_while_live(&state, "local-prep", &prep1_entered);

    // Overflow-eligible local-image job overflows to remote-pool while local prepares!
    let second = submit_local_image(
        &state,
        "overflow-second",
        "repo-a",
        &checkout,
        &[("cpu", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 256)],
        &[
            ("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_py_str),
            ("_AGCOORD_OVERFLOW", "1"),
        ],
        vec!["true".to_owned()],
    );
    assert!(second.status.success(), "{second:?}");
    let second_end = wait_status(&state, "overflow-second", "passed");
    assert_eq!(second_end["pool"], "remote-pool", "{second_end}");
    assert_eq!(second_end["local_image"], false, "{second_end}");

    fs::write(&prep1_release, "done").unwrap();
    wait_status(&state, "local-prep", "passed");
}

#[test]
fn local_image_preparation_suppresses_starving_preemption_and_clears_on_preempt() {
    let directory = TestDirectory::new("local-image-prepare-preempt");
    let checkout = directory.path().join("repo-a");
    fs::create_dir_all(&checkout).unwrap();
    let fake_py = directory.path().join("fake-local-image-python");
    write_fake_local_image_python(&fake_py);
    let fake_py_str = fake_py.to_str().unwrap();

    // 2 CPUs total: `prep-first` takes 1 CPU, `native-filler` takes 1 CPU;
    // an older `img-waiting` needing 2 CPUs + local-image waits on both
    // `local-image-prepare:prep-first` and `resource:cpu`, so it must NOT become
    // `starving_row` and preempt `native-filler` while `prep-first` prepares.
    let fixture_raw = directory.path().join("quota-fs");
    fs::create_dir_all(&fixture_raw).unwrap();
    let fixture = fs::canonicalize(&fixture_raw).unwrap();
    let state = fixture.join("state");
    fs::create_dir_all(&state).unwrap();
    fs::write(
        state.join("config.json"),
        serde_json::to_vec(&json!({
            "preempt_after": 0,
            "bindings": {
                "disk": {
                    "backend": "project-quota",
                    "kind": "storage",
                    "mode": "required",
                    "unit": "bytes"
                },
                "disk_inodes": {
                    "backend": "project-quota",
                    "kind": "inodes",
                    "mode": "required",
                    "unit": "inodes"
                }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    let _broker = RunningBroker::start_with_options(
        &state,
        &[
            ("jobs", 4),
            ("cpu", 2),
            ("disk", 64 * 1024 * 1024),
            ("disk_inodes", 4096),
        ],
        &[
            "--project-quota-fixture",
            fixture.to_str().unwrap(),
            "--local-userns",
            "available",
        ],
    );

    let prep_entered = directory.path().join("prep-entered");
    let prep_release = directory.path().join("prep-release");
    let filler_entered = directory.path().join("filler-entered");
    let filler_release = directory.path().join("filler-release");
    let _release = ReleaseFiles(vec![prep_release.clone(), filler_release.clone()]);

    let prep = submit_local_image(
        &state,
        "prep-first",
        "repo-a",
        &checkout,
        &[("cpu", 1), ("disk", 8 * 1024 * 1024), ("disk_inodes", 256)],
        &[
            ("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_py_str),
            ("PREP_ENTERED", prep_entered.to_str().unwrap()),
            ("PREP_RELEASE", prep_release.to_str().unwrap()),
        ],
        vec!["true".to_owned()],
    );
    assert!(prep.status.success(), "{prep:?}");
    wait_for_path_while_live(&state, "prep-first", &prep_entered);

    // Older local-image job needing 2 CPUs: blocked by both `local-image-prepare:prep-first`
    // and `resource:cpu`, so it must NOT preempt a later check while `prep-first` prepares.
    let waiting_img = submit_local_image(
        &state,
        "img-waiting",
        "repo-a",
        &checkout,
        &[("cpu", 2), ("disk", 8 * 1024 * 1024), ("disk_inodes", 256)],
        &[("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_py_str)],
        vec!["true".to_owned()],
    );
    assert!(waiting_img.status.success(), "{waiting_img:?}");
    wait_for(|| {
        let blockers = status(&state, "img-waiting")["blocked_by"].clone();
        blockers == json!(["local-image-prepare:prep-first", "resource:cpu"])
    });

    // Later native check takes the remaining 1 CPU and is NOT preempted while `prep-first` prepares.
    let filler = submit_with_resources(
        &state,
        &Submission {
            run_id: "native-filler",
            kind: "check",
            repository: "repo-other",
            checkout: &checkout,
            command: blocking_command(&filler_entered, &filler_release, None),
            gate_run_id: None,
        },
        &[("cpu", 1)],
    );
    assert!(filler.status.success(), "{filler:?}");
    wait_for_path_while_live(&state, "native-filler", &filler_entered);
    assert_eq!(status(&state, "native-filler")["cancel_requested"], false);
    assert_eq!(status(&state, "prep-first")["cancel_requested"], false);

    // Once `prep-first` finishes preparing and exits, `img-waiting` lacks only `resource:cpu`
    // and preempts `native-filler` cleanly!
    fs::write(&prep_release, "go").unwrap();
    wait_status(&state, "prep-first", "passed");
    wait_for(|| status(&state, "native-filler")["status"] == "queued");
    wait_status(&state, "img-waiting", "passed");
    fs::write(&filler_release, "done").unwrap();
    wait_status(&state, "native-filler", "passed");
}

#[test]
fn local_image_separates_bwrap_from_userns_and_requires_host_optin() {
    let temporary = TestDirectory::new("local-image-bwrap-caps");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let pool_script = temporary.path().join("pool-exec.sh");
    let pool_marker = temporary.path().join("pool-entered");
    fs::write(
        &pool_script,
        format!(
            "#!/bin/sh\necho pooled > \"{}\"\nexit 0\n",
            pool_marker.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&pool_script, fs::Permissions::from_mode(0o755)).unwrap();

    // Case 1: Host opt-in OFF (--local-image-bwrap unavailable), native bwrap ON (--local-bwrap available),
    // and one privileged overflow pool advertising userns + bwrap.
    let fake_python = temporary.path().join("fake_local_img.py");
    let recorded_args = temporary.path().join("recorded-image-args");
    fs::write(
        &fake_python,
        format!(
            "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"{}\"\nexit 0\n",
            recorded_args.display()
        ),
    )
    .unwrap();
    fs::set_permissions(&fake_python, fs::Permissions::from_mode(0o755)).unwrap();

    let (state_off, broker_off) = {
        let dir_off = TestDirectory::new("local-image-bwrap-off");
        let fixture_raw = dir_off.path().join("quota-fs");
        fs::create_dir(&fixture_raw).unwrap();
        let fixture = fs::canonicalize(&fixture_raw).unwrap();
        let state = fixture.join("state");
        fs::create_dir(&state).unwrap();
        fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
        let pools = json!([
            {
                "name": "priv-pool",
                "capacities": {"jobs": 2, "cpu": 2, "disk": 64 * 1024 * 1024, "disk_inodes": 512},
                "executor": [pool_script.to_str().unwrap()],
                "max_runtime": 60,
                "privileged": true,
                "capabilities": []
            }
        ]);
        fs::write(
            state.join("config.json"),
            json!({
                "capacities": {"jobs": 2, "cpu": 2, "disk": 64 * 1024 * 1024, "disk_inodes": 512},
                "bindings": {
                    "disk": {"kind": "storage", "unit": "bytes", "mode": "required", "backend": "project-quota"},
                    "disk_inodes": {"kind": "inodes", "unit": "inodes", "mode": "required", "backend": "project-quota"},
                },
                "overflow_pools": pools,
            })
            .to_string(),
        )
        .unwrap();
        fs::set_permissions(state.join("config.json"), fs::Permissions::from_mode(0o600)).unwrap();
        let broker = RunningBroker::start_with_options(
            &state,
            &[
                ("jobs", 2),
                ("cpu", 2),
                ("disk", 64 * 1024 * 1024),
                ("disk_inodes", 512),
            ],
            &[
                "--project-quota-fixture",
                fixture.to_str().unwrap(),
                "--local-userns",
                "available",
                "--local-bwrap",
                "available",
                "--local-image-bwrap",
                "unavailable",
            ],
        );

        let snap = snapshot(&state).unwrap();
        assert!(
            snap["local_runtime"]["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!("bwrap"))
        );
        assert!(
            snap["local_runtime"]["capabilities"]
                .as_array()
                .unwrap()
                .contains(&json!("userns"))
        );
        assert_eq!(snap["local_image_capabilities"], json!([]));
        assert_eq!(
            snap["overflow_pools"][0]["capabilities"],
            json!(["bwrap", "userns"])
        );

        // --local-image --no-overflow --require-capability userns is refused (never runs raw userns locally).
        let userns_refused = submit_local_image(
            &state,
            "img-userns-refused",
            "repo-a",
            &checkout,
            &[("cpu", 1), ("disk", 1024 * 1024), ("disk_inodes", 64)],
            &[
                ("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_python.to_str().unwrap()),
                ("_AGCOORD_CAPABILITIES", "[\"userns\"]"),
            ],
            vec!["/bin/true".to_owned()],
        );
        assert!(!userns_refused.status.success());
        assert!(
            String::from_utf8_lossy(&userns_refused.stderr).contains("never exposes raw userns")
        );

        // --local-image --no-overflow --require-capability bwrap is refused naming opt-in command.
        let bwrap_refused = submit_local_image(
            &state,
            "img-bwrap-refused",
            "repo-a",
            &checkout,
            &[("cpu", 1), ("disk", 1024 * 1024), ("disk_inodes", 64)],
            &[
                ("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_python.to_str().unwrap()),
                ("_AGCOORD_CAPABILITIES", "[\"bwrap\"]"),
            ],
            vec!["/bin/true".to_owned()],
        );
        assert!(!bwrap_refused.status.success());
        assert!(
            String::from_utf8_lossy(&bwrap_refused.stderr).contains("--enable-local-image-bwrap")
        );

        // --local-image --require-capability bwrap WITH overflow allowed overflows to priv-pool!
        let bwrap_overflow = submit_local_image(
            &state,
            "img-bwrap-overflow",
            "repo-a",
            &checkout,
            &[("cpu", 1), ("disk", 1024 * 1024), ("disk_inodes", 64)],
            &[
                ("_AGCOORD_LOCAL_IMAGE_PYTHON", fake_python.to_str().unwrap()),
                ("_AGCOORD_OVERFLOW", "1"),
                ("_AGCOORD_CAPABILITIES", "[\"bwrap\"]"),
            ],
            vec!["/bin/true".to_owned()],
        );
        assert!(bwrap_overflow.status.success(), "{bwrap_overflow:?}");
        let overflowed = wait_status(&state, "img-bwrap-overflow", "passed");
        assert_eq!(overflowed["pool"], "priv-pool");
        assert!(pool_marker.is_file());

        // Case 2: Host opt-in ON (--local-image-bwrap available) passes --bwrap only when job requested bwrap.
        drop(broker);
        (state, dir_off)
    };
    let _ = state_off;
    drop(broker_off);

    let dir_on = TestDirectory::new("local-image-bwrap-on");
    let fixture_on_raw = dir_on.path().join("quota-fs");
    fs::create_dir(&fixture_on_raw).unwrap();
    let fixture_on = fs::canonicalize(&fixture_on_raw).unwrap();
    let state_on = fixture_on.join("state");
    fs::create_dir(&state_on).unwrap();
    fs::set_permissions(&state_on, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        state_on.join("config.json"),
        json!({
            "capacities": {"jobs": 2, "cpu": 2, "disk": 64 * 1024 * 1024, "disk_inodes": 512},
            "bindings": {
                "disk": {"kind": "storage", "unit": "bytes", "mode": "required", "backend": "project-quota"},
                "disk_inodes": {"kind": "inodes", "unit": "inodes", "mode": "required", "backend": "project-quota"},
            },
        })
        .to_string(),
    )
    .unwrap();
    fs::set_permissions(
        state_on.join("config.json"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let _broker_on = RunningBroker::start_with_options(
        &state_on,
        &[
            ("jobs", 2),
            ("cpu", 2),
            ("disk", 64 * 1024 * 1024),
            ("disk_inodes", 512),
        ],
        &[
            "--project-quota-fixture",
            fixture_on.to_str().unwrap(),
            "--local-userns",
            "available",
            "--local-bwrap",
            "available",
            "--local-image-bwrap",
            "available",
        ],
    );
    let snap_on = snapshot(&state_on).unwrap();
    assert_eq!(snap_on["local_image_capabilities"], json!(["bwrap"]));

    // Ordinary local-image job does NOT receive --bwrap; opted-in bwrap job DOES receive --bwrap.
    let plain_py = temporary.path().join("fake_plain_img.py");
    let args_log = temporary.path().join("args-on.log");
    let image_id = "ab".repeat(32);
    fs::write(
        &plain_py,
        format!(
            "#!/bin/sh\nset -eu\necho \"$AGCOORD_RUN_ID:$*\" >> \"{log}\"\ntoken=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)\n'{broker}' local-image-stage --state-dir \"$AGCOORD_STATE_DIR\" --run-id \"$AGCOORD_RUN_ID\" --owner-pid $$ --owner-start-token \"$token\" --stage prepared --image-id '{image_id}'\n'{broker}' local-image-stage --state-dir \"$AGCOORD_STATE_DIR\" --run-id \"$AGCOORD_RUN_ID\" --owner-pid $$ --owner-start-token \"$token\" --stage enter --image-id '{image_id}'\nexit 0\n",
            log = args_log.display(),
            broker = BROKER,
            image_id = image_id,
        ),
    )
    .unwrap();
    fs::set_permissions(&plain_py, fs::Permissions::from_mode(0o755)).unwrap();

    let plain_ok = submit_local_image(
        &state_on,
        "img-plain-on",
        "repo-a",
        &checkout,
        &[("cpu", 1), ("disk", 1024 * 1024), ("disk_inodes", 64)],
        &[("_AGCOORD_LOCAL_IMAGE_PYTHON", plain_py.to_str().unwrap())],
        vec!["/bin/true".to_owned()],
    );
    assert!(plain_ok.status.success(), "{plain_ok:?}");
    wait_status(&state_on, "img-plain-on", "passed");

    let bwrap_ok = submit_local_image(
        &state_on,
        "img-bwrap-on",
        "repo-a",
        &checkout,
        &[("cpu", 1), ("disk", 1024 * 1024), ("disk_inodes", 64)],
        &[
            ("_AGCOORD_LOCAL_IMAGE_PYTHON", plain_py.to_str().unwrap()),
            ("_AGCOORD_CAPABILITIES", "[\"bwrap\"]"),
        ],
        vec!["/bin/true".to_owned()],
    );
    assert!(bwrap_ok.status.success(), "{bwrap_ok:?}");
    wait_status(&state_on, "img-bwrap-on", "passed");

    let lines = fs::read_to_string(&args_log).unwrap();
    let plain_line = lines
        .lines()
        .find(|l| l.starts_with("img-plain-on:"))
        .unwrap();
    let bwrap_line = lines
        .lines()
        .find(|l| l.starts_with("img-bwrap-on:"))
        .unwrap();
    assert!(!plain_line.contains("--bwrap"), "{plain_line}");
    assert!(bwrap_line.contains("--bwrap"), "{bwrap_line}");
}

#[test]
fn local_image_land_batching_separates_bwrap_and_uses_local_image_capabilities() {
    let temporary = TestDirectory::new("local-image-bwrap-batching");
    let pool_script = temporary.path().join("pool-exec.sh");
    fs::write(
        &pool_script,
        "#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
    )
    .unwrap();
    fs::set_permissions(&pool_script, fs::Permissions::from_mode(0o755)).unwrap();

    let init_git_wt = |path: &Path| {
        fs::create_dir_all(path).unwrap();
        for args in [
            vec!["init", "-q", "-b", "main"],
            vec!["config", "user.name", "AGCoord test"],
            vec!["config", "user.email", "test@example.invalid"],
            vec!["commit", "-q", "--allow-empty", "-m", "initial"],
        ] {
            let out = Command::new("git")
                .arg("-C")
                .arg(path)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let rev = Command::new("git")
            .arg("-C")
            .arg(path)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap();
        String::from_utf8(rev.stdout).unwrap().trim().to_owned()
    };

    let wt_plain_1 = temporary.path().join("wt-plain-1");
    let wt_plain_2 = temporary.path().join("wt-plain-2");
    let wt_bwrap_1 = temporary.path().join("wt-bwrap-1");
    let wt_bwrap_2 = temporary.path().join("wt-bwrap-2");
    let h_plain_1 = init_git_wt(&wt_plain_1);
    let h_plain_2 = init_git_wt(&wt_plain_2);
    let h_bwrap_1 = init_git_wt(&wt_bwrap_1);
    let h_bwrap_2 = init_git_wt(&wt_bwrap_2);

    let fake_img_py = temporary.path().join("fake_img_py.sh");
    write_fake_local_image_python(&fake_img_py);
    let land_py = temporary.path().join("fake_land_worker.py");
    fs::write(
        &land_py,
        format!(
            r#"#!/bin/sh
set -eu
out="$1"
shift
run_id=""
prev=""
for a in "$@"; do
    printf '%s\n' "$a" >> "$out"
    if [ "$prev" = "--run-id" ]; then
        run_id="$a"
    fi
    prev="$a"
done
token=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)
'{broker}' report \
    --state-dir "$AGCOORD_STATE_DIR" \
    --run-id "$run_id" \
    --worker-pid $$ \
    --worker-start-token "$token" \
    --exit-status 0 >/dev/null
exit 0
"#,
            broker = BROKER,
        ),
    )
    .unwrap();
    fs::set_permissions(&land_py, fs::Permissions::from_mode(0o755)).unwrap();

    let submit_img_land = |state: &Path,
                           run_id: &str,
                           wt: &Path,
                           head: &str,
                           branch: &str,
                           pr: &str,
                           extra_env: &[(&str, &str)],
                           argv_out: &Path| {
        let wrapper = temporary.path().join(format!("land-wrap-{run_id}.sh"));
        fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\nexec '{}' '{}' \"$@\"\n",
                land_py.display(),
                argv_out.display()
            ),
        )
        .unwrap();
        fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).unwrap();
        let mut args = vec![
            "submit".to_owned(),
            "--state-dir".to_owned(),
            state_argument(state).to_owned(),
            "--run-id".to_owned(),
            run_id.to_owned(),
            "--kind".to_owned(),
            "land".to_owned(),
            "--label".to_owned(),
            run_id.to_owned(),
            "--repository-id".to_owned(),
            "repo-img-batch".to_owned(),
            "--repository".to_owned(),
            "repo-img-batch".to_owned(),
            "--worktree-id".to_owned(),
            format!("wt-{run_id}"),
            "--checkout".to_owned(),
            wt.to_str().unwrap().to_owned(),
            "--branch".to_owned(),
            branch.to_owned(),
            "--head".to_owned(),
            head.to_owned(),
            "--resource".to_owned(),
            "jobs=1".to_owned(),
            "--resource".to_owned(),
            "cpu=1".to_owned(),
            "--resource".to_owned(),
            "disk=1048576".to_owned(),
            "--resource".to_owned(),
            "disk_inodes=64".to_owned(),
            "--caller-pid".to_owned(),
            std::process::id().to_string(),
            "--publication-adapter".to_owned(),
            "github".to_owned(),
            "--publication-request-json".to_owned(),
            pr.to_owned(),
            "--local-image".to_owned(),
            "--env".to_owned(),
            format!("_AGCOORD_LOCAL_IMAGE_PYTHON={}", fake_img_py.display()),
            "--env".to_owned(),
            format!("_AGCOORD_LAND_PYTHON={}", wrapper.display()),
            "--env".to_owned(),
            "_AGCOORD_GATE_ENVIRONMENT=[\"GATE_MODE\"]".to_owned(),
            "--env".to_owned(),
            "GATE_MODE=shared".to_owned(),
        ];
        for (k, v) in extra_env {
            args.extend(["--env".to_owned(), format!("{k}={v}")]);
        }
        args.extend(["--".to_owned(), "/bin/true".to_owned()]);
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let out = run(&refs);
        assert!(
            out.status.success(),
            "{run_id}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };

    // Part 1: Host opt-in OFF (--local-bwrap available, --local-image-bwrap unavailable) with a bwrap pool:
    // broker.rs must pass local_image_capabilities ([]) rather than self.local_runtime (["bwrap", "userns"])
    // so a plain local-image land leader never considers a bwrap follower eligible for local batching.
    let dir_off = TestDirectory::new("local-image-bwrap-batch-off");
    let pool_cfg = json!([{
        "name": "priv-pool",
        "capacities": {"jobs": 1, "cpu": 1, "disk": 64 * 1024 * 1024, "disk_inodes": 512},
        "executor": [pool_script.to_str().unwrap()],
        "max_runtime": 60,
        "privileged": true
    }]);
    let fixture_off_raw = dir_off.path().join("quota-fs");
    fs::create_dir(&fixture_off_raw).unwrap();
    let fixture_off = fs::canonicalize(&fixture_off_raw).unwrap();
    let state_off = fixture_off.join("state");
    fs::create_dir(&state_off).unwrap();
    fs::set_permissions(&state_off, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        state_off.join("config.json"),
        json!({
            "capacities": {"jobs": 1, "cpu": 1, "disk": 64 * 1024 * 1024, "disk_inodes": 512},
            "bindings": {
                "disk": {"kind": "storage", "unit": "bytes", "mode": "required", "backend": "project-quota"},
                "disk_inodes": {"kind": "inodes", "unit": "inodes", "mode": "required", "backend": "project-quota"},
            },
            "overflow_pools": pool_cfg,
        })
        .to_string(),
    )
    .unwrap();
    fs::set_permissions(
        state_off.join("config.json"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let broker_off = RunningBroker::start_with_options(
        &state_off,
        &[
            ("jobs", 1),
            ("cpu", 1),
            ("disk", 64 * 1024 * 1024),
            ("disk_inodes", 512),
        ],
        &[
            "--project-quota-fixture",
            fixture_off.to_str().unwrap(),
            "--local-userns",
            "available",
            "--local-bwrap",
            "available",
            "--local-image-bwrap",
            "unavailable",
        ],
    );
    let hold_pool_rel = dir_off.path().join("release-pool-off");
    let hold_pool_out = run(&[
        "submit",
        "--state-dir",
        state_argument(&state_off),
        "--run-id",
        "hold-pool-off",
        "--kind",
        "check",
        "--label",
        "hold-pool",
        "--repository-id",
        "repo-other-pool",
        "--repository",
        "repo-other-pool",
        "--worktree-id",
        "wt-other-pool",
        "--checkout",
        wt_bwrap_1.to_str().unwrap(),
        "--branch",
        "main",
        "--head",
        &h_bwrap_1,
        "--resource",
        "jobs=1",
        "--resource",
        "cpu=1",
        "--resource",
        "disk=1048576",
        "--resource",
        "disk_inodes=64",
        "--env",
        "_AGCOORD_OVERFLOW=1",
        "--env",
        "_AGCOORD_RUNTIMES=[\"priv-pool\"]",
        "--caller-pid",
        &std::process::id().to_string(),
        "--",
        "/bin/sh",
        "-c",
        &format!(
            "while [ ! -e '{}' ]; do sleep 0.02; done",
            hold_pool_rel.display()
        ),
    ]);
    assert!(
        hold_pool_out.status.success(),
        "{}",
        String::from_utf8_lossy(&hold_pool_out.stderr)
    );

    let hold_rel = dir_off.path().join("release-off");
    let hold_out = run(&[
        "submit",
        "--state-dir",
        state_argument(&state_off),
        "--run-id",
        "hold-off",
        "--kind",
        "check",
        "--label",
        "hold",
        "--repository-id",
        "repo-other",
        "--repository",
        "repo-other",
        "--worktree-id",
        "wt-other",
        "--checkout",
        wt_plain_1.to_str().unwrap(),
        "--branch",
        "main",
        "--head",
        &h_plain_1,
        "--resource",
        "jobs=1",
        "--resource",
        "cpu=1",
        "--resource",
        "disk=1048576",
        "--resource",
        "disk_inodes=64",
        "--env",
        "_AGCOORD_RUNTIMES=[\"local\"]",
        "--caller-pid",
        &std::process::id().to_string(),
        "--",
        "/bin/sh",
        "-c",
        &format!(
            "while [ ! -e '{}' ]; do sleep 0.02; done",
            hold_rel.display()
        ),
    ]);
    assert!(
        hold_out.status.success(),
        "{}",
        String::from_utf8_lossy(&hold_out.stderr)
    );
    let off_leader_argv = dir_off.path().join("off-leader.argv");
    submit_img_land(
        &state_off,
        "off-plain-leader",
        &wt_plain_1,
        &h_plain_1,
        "feat/off-1",
        "101",
        &[],
        &off_leader_argv,
    );
    let off_bwrap_argv = dir_off.path().join("off-bwrap.argv");
    submit_img_land(
        &state_off,
        "off-bwrap-follower",
        &wt_bwrap_1,
        &h_bwrap_1,
        "feat/off-2",
        "102",
        &[
            ("_AGCOORD_CAPABILITIES", "[\"bwrap\"]"),
            ("_AGCOORD_OVERFLOW", "1"),
        ],
        &off_bwrap_argv,
    );
    fs::write(&hold_rel, b"").unwrap();
    wait_status(&state_off, "off-plain-leader", "passed");
    let off_args = fs::read_to_string(&off_leader_argv).unwrap();
    let off_lines: Vec<&str> = off_args.lines().collect();
    let pos = off_lines
        .iter()
        .position(|a| *a == "--batch-candidates-json")
        .expect("screened off-bwrap-follower should still emit --batch-candidates-json");
    let cands: Value = serde_json::from_str(off_lines[pos + 1]).unwrap();
    assert!(cands.as_array().unwrap().is_empty(), "{off_args}");
    fs::write(&hold_pool_rel, b"").unwrap();
    wait_status(&state_off, "off-bwrap-follower", "passed");
    drop(broker_off);

    // Part 2: Host opt-in ON (--local-image-bwrap available):
    // (a) plain leader rejects bwrap follower; (b) bwrap leader batches bwrap follower & rejects plain follower.
    let dir_on = TestDirectory::new("local-image-bwrap-batch-on");
    let fixture_on_raw = dir_on.path().join("quota-fs");
    fs::create_dir(&fixture_on_raw).unwrap();
    let fixture_on = fs::canonicalize(&fixture_on_raw).unwrap();
    let state_on = fixture_on.join("state");
    fs::create_dir(&state_on).unwrap();
    fs::set_permissions(&state_on, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        state_on.join("config.json"),
        json!({
            "capacities": {"jobs": 1, "cpu": 1, "disk": 64 * 1024 * 1024, "disk_inodes": 512},
            "bindings": {
                "disk": {"kind": "storage", "unit": "bytes", "mode": "required", "backend": "project-quota"},
                "disk_inodes": {"kind": "inodes", "unit": "inodes", "mode": "required", "backend": "project-quota"},
            },
        })
        .to_string(),
    )
    .unwrap();
    fs::set_permissions(
        state_on.join("config.json"),
        fs::Permissions::from_mode(0o600),
    )
    .unwrap();
    let _broker_on = RunningBroker::start_with_options(
        &state_on,
        &[
            ("jobs", 1),
            ("cpu", 1),
            ("disk", 64 * 1024 * 1024),
            ("disk_inodes", 512),
        ],
        &[
            "--project-quota-fixture",
            fixture_on.to_str().unwrap(),
            "--local-userns",
            "available",
            "--local-bwrap",
            "available",
            "--local-image-bwrap",
            "available",
        ],
    );
    let hold_on_rel = dir_on.path().join("release-on");
    let hold_on_out = run(&[
        "submit",
        "--state-dir",
        state_argument(&state_on),
        "--run-id",
        "hold-on",
        "--kind",
        "check",
        "--label",
        "hold",
        "--repository-id",
        "repo-other",
        "--repository",
        "repo-other",
        "--worktree-id",
        "wt-other",
        "--checkout",
        wt_plain_1.to_str().unwrap(),
        "--branch",
        "main",
        "--head",
        &h_plain_1,
        "--resource",
        "jobs=1",
        "--resource",
        "cpu=1",
        "--resource",
        "disk=1048576",
        "--resource",
        "disk_inodes=64",
        "--caller-pid",
        &std::process::id().to_string(),
        "--",
        "/bin/sh",
        "-c",
        &format!(
            "while [ ! -e '{}' ]; do sleep 0.02; done",
            hold_on_rel.display()
        ),
    ]);
    assert!(hold_on_out.status.success());

    let plain1_argv = dir_on.path().join("plain1.argv");
    let bwrap1_argv = dir_on.path().join("bwrap1.argv");
    let bwrap2_argv = dir_on.path().join("bwrap2.argv");
    let plain2_argv = dir_on.path().join("plain2.argv");
    submit_img_land(
        &state_on,
        "on-plain-1",
        &wt_plain_1,
        &h_plain_1,
        "feat/on-p1",
        "201",
        &[],
        &plain1_argv,
    );
    submit_img_land(
        &state_on,
        "on-bwrap-1",
        &wt_bwrap_1,
        &h_bwrap_1,
        "feat/on-b1",
        "202",
        &[("_AGCOORD_CAPABILITIES", "[\"bwrap\"]")],
        &bwrap1_argv,
    );
    submit_img_land(
        &state_on,
        "on-bwrap-2",
        &wt_bwrap_2,
        &h_bwrap_2,
        "feat/on-b2",
        "203",
        &[("_AGCOORD_CAPABILITIES", "[\"bwrap\"]")],
        &bwrap2_argv,
    );
    submit_img_land(
        &state_on,
        "on-plain-2",
        &wt_plain_2,
        &h_plain_2,
        "feat/on-p2",
        "204",
        &[],
        &plain2_argv,
    );
    fs::write(&hold_on_rel, b"").unwrap();
    wait_status(&state_on, "on-plain-1", "passed");
    wait_status(&state_on, "on-bwrap-1", "passed");
    wait_status(&state_on, "on-bwrap-2", "passed");
    wait_status(&state_on, "on-plain-2", "passed");

    let parse_candidates = |argv_path: &Path| -> Vec<String> {
        let raw = fs::read_to_string(argv_path).unwrap();
        let lines: Vec<&str> = raw.lines().collect();
        let pos = lines
            .iter()
            .position(|a| *a == "--batch-candidates-json")
            .unwrap();
        serde_json::from_str::<Value>(lines[pos + 1])
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["run_id"].as_str().unwrap().to_owned())
            .collect()
    };
    // (a) Non-bwrap leader offered ONLY non-bwrap follower `on-plain-2`, NEVER `on-bwrap-*`.
    assert_eq!(parse_candidates(&plain1_argv), vec!["on-plain-2"]);
    // (b) Bwrap leader `on-bwrap-1` offered ONLY `on-bwrap-2`, NEVER `on-plain-2`.
    assert_eq!(parse_candidates(&bwrap1_argv), vec!["on-bwrap-2"]);
}

#[test]
fn local_image_bwrap_claim_batch_and_reuse_gate_survive_environment_scrubbing() {
    let temporary = TestDirectory::new("local-image-bwrap-scrub");
    let init_git_wt = |path: &Path| {
        fs::create_dir_all(path).unwrap();
        for args in [
            vec!["init", "-q", "-b", "main"],
            vec!["config", "user.name", "AGCoord test"],
            vec!["config", "user.email", "test@example.invalid"],
            vec!["commit", "-q", "--allow-empty", "-m", "initial"],
        ] {
            let out = Command::new("git")
                .arg("-C")
                .arg(path)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let rev = Command::new("git")
            .arg("-C")
            .arg(path)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap();
        String::from_utf8(rev.stdout).unwrap().trim().to_owned()
    };

    let wt_b1 = temporary.path().join("wt-b1");
    let wt_b2 = temporary.path().join("wt-b2");
    let wt_b3 = temporary.path().join("wt-b3");
    let wt_p1 = temporary.path().join("wt-p1");
    let h_b1 = init_git_wt(&wt_b1);
    let h_b2 = init_git_wt(&wt_b2);
    let h_b3 = init_git_wt(&wt_b3);
    let h_p1 = init_git_wt(&wt_p1);

    let fake_img_py = temporary.path().join("fake_img_py.sh");
    write_fake_local_image_python(&fake_img_py);
    let image_id = "ab".repeat(32);

    let fixture_raw = temporary.path().join("quota-fs");
    fs::create_dir(&fixture_raw).unwrap();
    let fixture = fs::canonicalize(&fixture_raw).unwrap();
    let state = fixture.join("state");
    fs::create_dir(&state).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        state.join("config.json"),
        json!({
            "capacities": {"jobs": 1, "cpu": 1, "disk": 64 * 1024 * 1024, "disk_inodes": 512},
            "bindings": {
                "disk": {"kind": "storage", "unit": "bytes", "mode": "required", "backend": "project-quota"},
                "disk_inodes": {"kind": "inodes", "unit": "inodes", "mode": "required", "backend": "project-quota"},
            },
        })
        .to_string(),
    )
    .unwrap();
    fs::set_permissions(state.join("config.json"), fs::Permissions::from_mode(0o600)).unwrap();

    let rel_hold = temporary.path().join("rel-hold");
    let rel_b1 = temporary.path().join("rel-b1");
    let rel_b2 = temporary.path().join("rel-b2");
    let rel_p1 = temporary.path().join("rel-p1");
    let rel_b3 = temporary.path().join("rel-b3");
    let _releases = ReleaseFiles(vec![
        rel_hold.clone(),
        rel_b1.clone(),
        rel_b2.clone(),
        rel_p1.clone(),
        rel_b3.clone(),
    ]);

    let _broker = RunningBroker::start_with_options(
        &state,
        &[
            ("jobs", 1),
            ("cpu", 1),
            ("disk", 64 * 1024 * 1024),
            ("disk_inodes", 512),
        ],
        &[
            "--project-quota-fixture",
            fixture.to_str().unwrap(),
            "--local-userns",
            "available",
            "--local-bwrap",
            "available",
            "--local-image-bwrap",
            "available",
        ],
    );

    let submit_img_full =
        |run_id: &str, wt_id: &str, wt: &Path, head: &str, branch: &str, require_bwrap: bool| {
            let mut args = vec![
                "submit".to_owned(),
                "--state-dir".to_owned(),
                state_argument(&state).to_owned(),
                "--run-id".to_owned(),
                run_id.to_owned(),
                "--kind".to_owned(),
                "full".to_owned(),
                "--label".to_owned(),
                run_id.to_owned(),
                "--repository-id".to_owned(),
                "repo-bwrap-scrub".to_owned(),
                "--repository".to_owned(),
                "repo-bwrap-scrub".to_owned(),
                "--worktree-id".to_owned(),
                wt_id.to_owned(),
                "--checkout".to_owned(),
                wt.to_str().unwrap().to_owned(),
                "--branch".to_owned(),
                branch.to_owned(),
                "--head".to_owned(),
                head.to_owned(),
                "--resource".to_owned(),
                "jobs=1".to_owned(),
                "--resource".to_owned(),
                "cpu=1".to_owned(),
                "--resource".to_owned(),
                "disk=1048576".to_owned(),
                "--resource".to_owned(),
                "disk_inodes=64".to_owned(),
                "--caller-pid".to_owned(),
                std::process::id().to_string(),
                "--local-image".to_owned(),
                "--env".to_owned(),
                format!("_AGCOORD_LOCAL_IMAGE_PYTHON={}", fake_img_py.display()),
                "--env".to_owned(),
                "_AGCOORD_GATE_ENVIRONMENT=[\"GATE_MODE\"]".to_owned(),
                "--env".to_owned(),
                "GATE_MODE=shared".to_owned(),
            ];
            if require_bwrap {
                args.extend([
                    "--env".to_owned(),
                    "_AGCOORD_CAPABILITIES=[\"bwrap\"]".to_owned(),
                ]);
            }
            args.extend(["--".to_owned(), "/bin/true".to_owned()]);
            let refs: Vec<&str> = args.iter().map(String::as_str).collect();
            let out = run(&refs);
            assert!(
                out.status.success(),
                "{run_id}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            wait_status(&state, run_id, "passed");
        };

    // Complete full runs so the live broker scrubs their `runs.environment_json` to `{}`:
    // - wt-b1 has ONLY a plain full receipt -> bwrap land-bwrap-1 must refuse it.
    // - wt-b2 has a plain full receipt followed by a bwrap full receipt -> bwrap follower land-bwrap-2 must reuse full-bwrap-b2.
    // - wt-b3 has a bwrap full receipt -> solo bwrap land-bwrap-3 must reuse full-bwrap-b3.
    // - wt-p1 has a plain full receipt followed by a newer bwrap full receipt -> plain land-plain-1 must skip full-bwrap-p1 and reuse full-plain-p1.
    submit_img_full("full-plain-b1", "wt-b1", &wt_b1, &h_b1, "feat/b1", false);
    submit_img_full("full-plain-b2", "wt-b2", &wt_b2, &h_b2, "feat/b2", false);
    submit_img_full("full-bwrap-b2", "wt-b2", &wt_b2, &h_b2, "feat/b2", true);
    submit_img_full("full-bwrap-b3", "wt-b3", &wt_b3, &h_b3, "feat/b3", true);
    submit_img_full("full-plain-p1", "wt-p1", &wt_p1, &h_p1, "feat/p1", false);
    submit_img_full("full-bwrap-p1", "wt-p1", &wt_p1, &h_p1, "feat/p1", true);

    {
        let db = rusqlite::Connection::open(state.join("queue.sqlite3")).unwrap();
        for full_id in [
            "full-plain-b1",
            "full-plain-b2",
            "full-bwrap-b2",
            "full-bwrap-b3",
            "full-plain-p1",
            "full-bwrap-p1",
        ] {
            let env_json: String = db
                .query_row(
                    "SELECT environment_json FROM runs WHERE run_id = ?1",
                    params![full_id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(env_json, "{}", "{full_id} must be scrubbed on completion");
        }
    }

    record_passed_lands(&state, "full-plain-b1", "repo-bwrap-scrub", 3);

    // Hold the single slot so lands queue together and screen/claim deterministically.
    let hold_entered = temporary.path().join("hold-entered");
    let hold_out = run(&[
        "submit",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "hold-scrub",
        "--kind",
        "check",
        "--label",
        "hold",
        "--repository-id",
        "repo-other",
        "--repository",
        "repo-other",
        "--worktree-id",
        "wt-other",
        "--checkout",
        wt_p1.to_str().unwrap(),
        "--branch",
        "main",
        "--head",
        &h_p1,
        "--resource",
        "jobs=1",
        "--resource",
        "cpu=1",
        "--resource",
        "disk=1048576",
        "--resource",
        "disk_inodes=64",
        "--caller-pid",
        &std::process::id().to_string(),
        "--",
        "/bin/sh",
        "-c",
        &format!(
            ": > '{}' && while [ ! -e '{}' ]; do sleep 0.02; done",
            hold_entered.display(),
            rel_hold.display()
        ),
    ]);
    assert!(hold_out.status.success());
    wait_for_path_while_live(&state, "hold-scrub", &hold_entered);

    let land_py = temporary.path().join("blocking_land_worker.sh");
    fs::write(
        &land_py,
        format!(
            r#"#!/bin/sh
set -eu
argv_out="$1"
entered="$2"
release="$3"
shift 3
run_id=""
prev=""
for a in "$@"; do
    printf '%s\n' "$a" >> "$argv_out"
    if [ "$prev" = "--run-id" ]; then
        run_id="$a"
    fi
    prev="$a"
done
: > "$entered"
while [ ! -e "$release" ]; do
    sleep 0.02
done
token=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)
'{broker}' report \
    --state-dir "$AGCOORD_STATE_DIR" \
    --run-id "$run_id" \
    --worker-pid $$ \
    --worker-start-token "$token" \
    --exit-status 0 >/dev/null
exit 0
"#,
            broker = BROKER,
        ),
    )
    .unwrap();
    fs::set_permissions(&land_py, fs::Permissions::from_mode(0o755)).unwrap();

    #[allow(clippy::too_many_arguments)]
    let submit_blocking_land = |run_id: &str,
                                wt_id: &str,
                                wt: &Path,
                                head: &str,
                                branch: &str,
                                pr: &str,
                                require_bwrap: bool,
                                argv_out: &Path,
                                entered: &Path,
                                release: &Path| {
        let wrapper = temporary.path().join(format!("wrap-{run_id}.sh"));
        fs::write(
            &wrapper,
            format!(
                "#!/bin/sh\nexec '{}' '{}' '{}' '{}' \"$@\"\n",
                land_py.display(),
                argv_out.display(),
                entered.display(),
                release.display(),
            ),
        )
        .unwrap();
        fs::set_permissions(&wrapper, fs::Permissions::from_mode(0o755)).unwrap();
        let mut args = vec![
            "submit".to_owned(),
            "--state-dir".to_owned(),
            state_argument(&state).to_owned(),
            "--run-id".to_owned(),
            run_id.to_owned(),
            "--kind".to_owned(),
            "land".to_owned(),
            "--label".to_owned(),
            run_id.to_owned(),
            "--repository-id".to_owned(),
            "repo-bwrap-scrub".to_owned(),
            "--repository".to_owned(),
            "repo-bwrap-scrub".to_owned(),
            "--worktree-id".to_owned(),
            wt_id.to_owned(),
            "--checkout".to_owned(),
            wt.to_str().unwrap().to_owned(),
            "--branch".to_owned(),
            branch.to_owned(),
            "--head".to_owned(),
            head.to_owned(),
            "--resource".to_owned(),
            "jobs=1".to_owned(),
            "--resource".to_owned(),
            "cpu=1".to_owned(),
            "--resource".to_owned(),
            "disk=1048576".to_owned(),
            "--resource".to_owned(),
            "disk_inodes=64".to_owned(),
            "--caller-pid".to_owned(),
            std::process::id().to_string(),
            "--publication-adapter".to_owned(),
            "github".to_owned(),
            "--publication-request-json".to_owned(),
            pr.to_owned(),
            "--local-image".to_owned(),
            "--env".to_owned(),
            format!("_AGCOORD_LOCAL_IMAGE_PYTHON={}", fake_img_py.display()),
            "--env".to_owned(),
            format!("_AGCOORD_LAND_PYTHON={}", wrapper.display()),
            "--env".to_owned(),
            "_AGCOORD_GATE_ENVIRONMENT=[\"GATE_MODE\"]".to_owned(),
            "--env".to_owned(),
            "GATE_MODE=shared".to_owned(),
            "--env".to_owned(),
            "_AGCOORD_LAND_REUSE_FULL=1".to_owned(),
        ];
        if require_bwrap {
            args.extend([
                "--env".to_owned(),
                "_AGCOORD_CAPABILITIES=[\"bwrap\"]".to_owned(),
            ]);
        }
        args.extend(["--".to_owned(), "/bin/true".to_owned()]);
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let out = run(&refs);
        assert!(
            out.status.success(),
            "{run_id}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };

    let b1_argv = temporary.path().join("b1.argv");
    let b2_argv = temporary.path().join("b2.argv");
    let p1_argv = temporary.path().join("p1.argv");
    let b3_argv = temporary.path().join("b3.argv");
    let b1_entered = temporary.path().join("b1.entered");
    let b2_entered = temporary.path().join("b2.entered");
    let p1_entered = temporary.path().join("p1.entered");
    let b3_entered = temporary.path().join("b3.entered");

    submit_blocking_land(
        "land-bwrap-1",
        "wt-b1",
        &wt_b1,
        &h_b1,
        "feat/b1",
        "1",
        true,
        &b1_argv,
        &b1_entered,
        &rel_b1,
    );
    submit_blocking_land(
        "land-bwrap-2",
        "wt-b2",
        &wt_b2,
        &h_b2,
        "feat/b2",
        "2",
        true,
        &b2_argv,
        &b2_entered,
        &rel_b2,
    );
    submit_blocking_land(
        "land-plain-1",
        "wt-p1",
        &wt_p1,
        &h_p1,
        "feat/p1",
        "3",
        false,
        &p1_argv,
        &p1_entered,
        &rel_p1,
    );

    fs::write(&rel_hold, b"").unwrap();
    wait_status(&state, "hold-scrub", "passed");
    wait_for_path_while_live(&state, "land-bwrap-1", &b1_entered);

    let worker_identity = |run_id: &str| -> (String, String, String, String) {
        let row = status(&state, run_id);
        let checkout_str = row["checkout"].as_str().unwrap().to_owned();
        let head_str = row["head_sha"].as_str().unwrap().to_owned();
        let db = rusqlite::Connection::open(state.join("queue.sqlite3")).unwrap();
        let (pid, token, env_json): (i64, String, String) = db
            .query_row(
                "SELECT worker_pid, worker_start_token, environment_json FROM runs WHERE run_id = ?1",
                params![run_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(env_json, "{}", "{run_id} must be scrubbed once running");
        (pid.to_string(), token, checkout_str, head_str)
    };

    let (b1_pid, b1_tok, b1_checkout, b1_head) = worker_identity("land-bwrap-1");

    // 1. After leader start scrubs `runs.environment_json = '{}'`, `claim-batch` MUST still
    //    claim compatible `bwrap` follower `land-bwrap-2` and reject non-`bwrap` `land-plain-1`.
    let claimed = json_output(&[
        "claim-batch",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-bwrap-1",
        "--worker-pid",
        &b1_pid,
        "--worker-start-token",
        &b1_tok,
        "--checkout",
        &b1_checkout,
        "--head",
        &b1_head,
        "--target-branch",
        "main",
        "--members-json",
        r#"["land-bwrap-2","land-plain-1"]"#,
    ]);
    let claimed_ids: Vec<&str> = claimed["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(claimed_ids, vec!["land-bwrap-1", "land-bwrap-2"]);
    assert_eq!(claimed["members"][0]["environment_options"], Value::Null);
    assert_eq!(
        claimed["members"][1]["environment_options"]["reuse_full"],
        json!(true)
    );
    assert_eq!(
        status(&state, "land-plain-1")["not_batched"],
        json!("execution mode differs (local-image bwrap)")
    );

    // 2. `reuse-gate` on `land-bwrap-1` MUST refuse `full-plain-b1` (non-bwrap),
    //    and `batch-reuse-gate` on `land-bwrap-2` MUST reuse `full-bwrap-b2` (bwrap).
    let b1_reuse = json_output(&[
        "reuse-gate",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-bwrap-1",
        "--worker-pid",
        &b1_pid,
        "--worker-start-token",
        &b1_tok,
        "--checkout",
        &b1_checkout,
        "--head",
        &b1_head,
        "--image-id",
        &image_id,
    ]);
    assert_eq!(b1_reuse["reused"], json!(false), "{b1_reuse}");

    let b2_reuse = json_output(&[
        "batch-reuse-gate",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-bwrap-1",
        "--worker-pid",
        &b1_pid,
        "--worker-start-token",
        &b1_tok,
        "--checkout",
        &b1_checkout,
        "--head",
        &b1_head,
        "--member-run-id",
        "land-bwrap-2",
        "--image-id",
        &image_id,
    ]);
    assert_eq!(b2_reuse["reused"], json!(true), "{b2_reuse}");
    assert_eq!(b2_reuse["run_id"], json!("full-bwrap-b2"));

    // Finish follower `land-bwrap-2` and release leader `land-bwrap-1`.
    let _ = json_output(&[
        "batch-finish",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-bwrap-1",
        "--worker-pid",
        &b1_pid,
        "--worker-start-token",
        &b1_tok,
        "--checkout",
        &b1_checkout,
        "--head",
        &b1_head,
        "--member-run-id",
        "land-bwrap-2",
        "--exit-status",
        "0",
    ]);
    fs::write(&rel_b1, b"").unwrap();
    wait_status(&state, "land-bwrap-1", "passed");
    wait_status(&state, "land-bwrap-2", "passed");

    // 3. Now `land-plain-1` starts: `reuse-gate` MUST skip newer `full-bwrap-p1` and reuse `full-plain-p1`.
    wait_for_path_while_live(&state, "land-plain-1", &p1_entered);
    let (p1_pid, p1_tok, p1_checkout, p1_head) = worker_identity("land-plain-1");
    let p1_reuse = json_output(&[
        "reuse-gate",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-plain-1",
        "--worker-pid",
        &p1_pid,
        "--worker-start-token",
        &p1_tok,
        "--checkout",
        &p1_checkout,
        "--head",
        &p1_head,
        "--image-id",
        &image_id,
    ]);
    assert_eq!(p1_reuse["reused"], json!(true), "{p1_reuse}");
    assert_eq!(p1_reuse["run_id"], json!("full-plain-p1"));
    fs::write(&rel_p1, b"").unwrap();
    wait_status(&state, "land-plain-1", "passed");

    // 4. Solo `bwrap` land `land-bwrap-3` reuses completed `bwrap` `full-bwrap-b3` after both are scrubbed.
    submit_blocking_land(
        "land-bwrap-3",
        "wt-b3",
        &wt_b3,
        &h_b3,
        "feat/b3",
        "4",
        true,
        &b3_argv,
        &b3_entered,
        &rel_b3,
    );
    wait_for_path_while_live(&state, "land-bwrap-3", &b3_entered);
    let (b3_pid, b3_tok, b3_checkout, b3_head) = worker_identity("land-bwrap-3");
    let b3_reuse = json_output(&[
        "reuse-gate",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-bwrap-3",
        "--worker-pid",
        &b3_pid,
        "--worker-start-token",
        &b3_tok,
        "--checkout",
        &b3_checkout,
        "--head",
        &b3_head,
        "--image-id",
        &image_id,
    ]);
    assert_eq!(b3_reuse["reused"], json!(true), "{b3_reuse}");
    assert_eq!(b3_reuse["run_id"], json!("full-bwrap-b3"));
    fs::write(&rel_b3, b"").unwrap();
    wait_status(&state, "land-bwrap-3", "passed");
}

fn promote(state: &Path, run_id: &str) -> Value {
    json_output(&[
        "promote",
        "--state-dir",
        state_argument(state),
        "--run-id",
        run_id,
    ])
}

/// The refusal of a promotion that must not succeed.
#[track_caller]
fn promotion_refusal(state: &Path, run_id: &str) -> Value {
    let refused = run(&[
        "promote",
        "--state-dir",
        state_argument(state),
        "--run-id",
        run_id,
    ]);
    assert!(
        !refused.status.success(),
        "{}",
        String::from_utf8_lossy(&refused.stdout)
    );
    serde_json::from_slice(&refused.stderr).unwrap()
}

/// The run IDs of the snapshot's queue, which must number their positions from one.
fn queued_ids(state: &Path) -> Vec<String> {
    let snapshot = snapshot(state).unwrap();
    let rows = snapshot["queued"].as_array().unwrap();
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["position"], json!(index + 1));
        assert_eq!(
            status(state, row["run_id"].as_str().unwrap())["position"],
            row["position"]
        );
    }
    rows.iter()
        .map(|row| row["run_id"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn promoted_rows_of_every_kind_dispatch_ahead_of_older_queued_rows() {
    let temporary = TestDirectory::new("promote-order");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let order = temporary.path().join("order");
    let _releases = ReleaseFiles(vec![release.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    // An exempt check holds the single slot while the test inspects queued promotion order.
    let anchor = Submission {
        run_id: "anchor",
        kind: "check",
        repository: "repo-anchor",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert_submitted(
        &anchor,
        submit_with_environment(&state, &anchor, &[("_AGCOORD_NO_PREEMPT", "1")]),
    );
    wait_for(|| entered.exists());
    for (run_id, kind) in [
        ("check-old", "check"),
        ("full-old", "full"),
        ("check-new", "check"),
        ("full-new", "full"),
        ("land-new", "land"),
    ] {
        submit_ok(
            &state,
            &Submission {
                run_id,
                kind,
                repository: &format!("repo-{run_id}"),
                checkout: &checkout,
                command: append_command(&order, run_id),
                gate_run_id: None,
            },
        );
    }
    assert!(status(&state, "land-new")["promoted_at"].is_null());

    let first = promote(&state, "land-new");
    assert_eq!(first["run_id"], "land-new");
    assert_eq!(first["status"], "queued");
    assert_eq!(first["position"], 1);
    let promoted_at = first["promoted_at"].as_str().unwrap().to_owned();
    // Promoted rows keep the order they were promoted in, and promoting one again neither
    // moves it nor changes its record.
    assert_eq!(promote(&state, "full-new")["position"], 2);
    assert_eq!(promote(&state, "check-new")["position"], 3);
    let repeated = promote(&state, "land-new");
    assert_eq!(repeated["promoted_at"], json!(promoted_at));
    assert_eq!(repeated["position"], 1);
    let expected = ["land-new", "full-new", "check-new", "check-old", "full-old"];
    assert_eq!(queued_ids(&state), expected);
    assert_eq!(status(&state, "anchor")["status"], "running");

    fs::write(&release, "release").unwrap();
    for run_id in expected {
        wait_status(&state, run_id, "passed");
    }
    let ran = fs::read_to_string(&order).unwrap();
    assert_eq!(ran.lines().collect::<Vec<_>>(), expected);
    // The finished row still says that it was promoted.
    assert_eq!(status(&state, "land-new")["promoted_at"], promoted_at);
    assert!(status(&state, "check-old")["promoted_at"].is_null());
    assert!(broker.terminate().success());
}

#[test]
fn promotion_keeps_lane_serialization_and_active_land_barriers() {
    let temporary = TestDirectory::new("promote-barrier");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("first-release"),
        path("old-release"),
        path("urgent-release"),
    ]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 8)]);
    let land = |run_id: &str, name: &str, worktree: &str| {
        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id,
                kind: "land",
                repository: "repo-a",
                checkout: &checkout,
                command: blocking_command(
                    &path(&format!("{name}-entered")),
                    &path(&format!("{name}-release")),
                    None,
                ),
                gate_run_id: None,
            },
            &[],
            Some(worktree),
        );
    };
    land("land-first", "first", "worktree-1");
    wait_for(|| path("first-entered").exists());
    land("land-old", "old", "worktree-2");
    land("land-urgent", "urgent", "worktree-3");
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "check-same",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: touch_command(&path("same")),
            gate_run_id: None,
        },
        &[],
        Some("worktree-1"),
    );
    promote(&state, "land-urgent");
    promote(&state, "check-same");

    // Seven job slots are free, yet the running land still holds back both promoted rows.
    let probe = |name: &str| {
        submit_check(
            &state,
            &checkout,
            name,
            "repo-probe",
            touch_command(&path(name)),
            &[],
        );
        wait_status(&state, name, "passed");
    };
    probe("probe-first");
    assert_eq!(
        status(&state, "land-urgent")["blocked_by"],
        json!([
            "gate-tree:active:land-first",
            "repository:repo-a:active:land-first"
        ])
    );
    assert_eq!(
        status(&state, "check-same")["blocked_by"],
        json!(["repository:repo-a:barrier:land-first"])
    );
    assert_eq!(
        status(&state, "land-old")["blocked_by"],
        json!([
            "gate-tree:active:land-first",
            "gate-tree:fifo:land-urgent",
            "repository:repo-a:active:land-first",
            "repository:repo-a:fifo:land-urgent"
        ])
    );
    assert!(!path("urgent-entered").exists() && !path("same").exists());

    // The lane goes to the promoted land next, and the older one waits for it alone.
    fs::write(path("first-release"), "release").unwrap();
    wait_status(&state, "land-first", "passed");
    wait_for(|| path("urgent-entered").exists());
    wait_status(&state, "check-same", "passed");
    probe("probe-second");
    assert!(!path("old-entered").exists());
    assert_eq!(
        status(&state, "land-old")["blocked_by"],
        json!([
            "gate-tree:active:land-urgent",
            "repository:repo-a:active:land-urgent"
        ])
    );
    fs::write(path("urgent-release"), "release").unwrap();
    wait_status(&state, "land-urgent", "passed");
    wait_for(|| path("old-entered").exists());
    fs::write(path("old-release"), "release").unwrap();
    wait_status(&state, "land-old", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn promotion_refuses_rows_that_are_not_queued_and_owners_without_support() {
    let temporary = TestDirectory::new("promote-refusals");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let _releases = ReleaseFiles(vec![release.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    for (run_id, command) in [
        (
            "check-passed",
            touch_command(&temporary.path().join("done")),
        ),
        ("check-failed", vec!["/usr/bin/false".to_owned()]),
    ] {
        submit_check(&state, &checkout, run_id, "repo-a", command, &[]);
        wait_status(&state, run_id, run_id.strip_prefix("check-").unwrap());
    }
    let running = Submission {
        run_id: "check-running",
        kind: "check",
        repository: "repo-a",
        checkout: &checkout,
        command: blocking_command(&entered, &release, None),
        gate_run_id: None,
    };
    assert_submitted(
        &running,
        submit_with_environment(&state, &running, &[("_AGCOORD_NO_PREEMPT", "1")]),
    );
    wait_for(|| entered.exists());
    for run_id in ["check-cancelled", "check-queued"] {
        submit_check(
            &state,
            &checkout,
            run_id,
            "repo-a",
            touch_command(&temporary.path().join(run_id)),
            &[],
        );
    }
    json_output(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "check-cancelled",
    ]);
    for current in ["passed", "failed", "running", "cancelled"] {
        let run_id = format!("check-{current}");
        assert_eq!(
            promotion_refusal(&state, &run_id),
            json!({
                "code": "broker-run-not-queued",
                "message": format!(
                    "run {run_id} is {current}; only a queued run can be promoted"
                ),
            })
        );
        assert!(status(&state, &run_id)["promoted_at"].is_null());
    }
    assert_eq!(
        promotion_refusal(&state, "check-missing")["code"],
        "broker-run-unknown"
    );

    // An owner that does not publish the capability would ignore the new order.
    let owner = state.join("broker.owner");
    let published = fs::read_to_string(&owner).unwrap();
    let earlier = published.replace("queue_promotion=1\n", "");
    assert_ne!(earlier, published);
    fs::write(&owner, earlier).unwrap();
    assert_eq!(
        promotion_refusal(&state, "check-queued")["code"],
        "broker-promotion-unsupported"
    );
    assert!(status(&state, "check-queued")["promoted_at"].is_null());
    fs::write(&owner, published).unwrap();
    promote(&state, "check-queued");

    fs::write(&release, "release").unwrap();
    wait_status(&state, "check-queued", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn a_pre_promotion_spool_upgrades_under_concurrent_readers_and_keeps_promotions() {
    let temporary = TestDirectory::new("promote-upgrade");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let order = temporary.path().join("order");
    let executor = write_overflow_executor(temporary.path());
    // A distant pool makes the rows acceptable, so they stay queued under an owner whose
    // machine is too small for them, and start under the last one.
    write_overflow_config(
        &state,
        json!({
            "name": "distant",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": [executor.to_str().unwrap()],
            "wait_threshold": 86400,
            "max_runtime": 600,
        }),
    );
    let small = [("jobs", 1), ("cpu", 1)];
    let mut broker = RunningBroker::start(&state, &small);
    for run_id in ["check-1", "check-2", "check-3"] {
        submit_overflow_ok(
            &state,
            &Submission {
                run_id,
                kind: "check",
                repository: "repo-a",
                checkout: &checkout,
                command: append_command(&order, run_id),
                gate_run_id: None,
            },
            &[("cpu", 2)],
        );
    }
    assert!(broker.terminate().success());

    // The spool as an earlier release leaves it, first opened by several clients at once.
    Connection::open(state.join("queue.sqlite3"))
        .unwrap()
        .execute_batch(
            "DROP INDEX runs_promoted;
             ALTER TABLE runs DROP COLUMN promoted_at;
             ALTER TABLE runs DROP COLUMN promoted_seq;",
        )
        .unwrap();
    let readers: Vec<_> = (0..6)
        .map(|_| {
            let state = state.clone();
            thread::spawn(move || status(&state, "check-3"))
        })
        .collect();
    for reader in readers {
        let row = reader.join().unwrap();
        assert_eq!(row["status"], "queued");
        assert_eq!(row["position"], 3);
        assert!(row["promoted_at"].is_null());
    }

    let mut broker = RunningBroker::start(&state, &small);
    let promoted_at = promote(&state, "check-3")["promoted_at"].clone();
    assert!(promoted_at.is_string());
    assert!(broker.terminate().success());
    assert!(!order.exists());

    // The replacement owner schedules by the promotion its predecessor recorded.
    let mut broker = RunningBroker::start(&state, &[("jobs", 1), ("cpu", 2)]);
    for run_id in ["check-1", "check-2", "check-3"] {
        wait_status(&state, run_id, "passed");
    }
    assert_eq!(
        fs::read_to_string(&order).unwrap(),
        "check-3\ncheck-1\ncheck-2\n"
    );
    assert_eq!(status(&state, "check-3")["promoted_at"], promoted_at);
    assert!(broker.terminate().success());
}

#[test]
fn a_promoted_row_is_placed_in_an_overflow_pool_first() {
    let temporary = TestDirectory::new("promote-overflow");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let order = temporary.path().join("order");
    let _releases = ReleaseFiles(vec![release.clone()]);
    let executor = write_overflow_executor(temporary.path());
    write_overflow_config(
        &state,
        json!({
            "name": "elsewhere",
            "capacities": {"jobs": 1, "cpu": 2},
            "executor": [executor.to_str().unwrap()],
            "wait_threshold": 0,
            "max_runtime": 600,
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    // Only the pool can hold two CPUs, and it takes one job at a time.
    let wide = |run_id: &str, command: Vec<String>| {
        submit_overflow_ok(
            &state,
            &Submission {
                run_id,
                kind: "check",
                repository: "repo-a",
                checkout: &checkout,
                command,
                gate_run_id: None,
            },
            &[("cpu", 2)],
        );
    };
    wide("over-anchor", blocking_command(&entered, &release, None));
    wait_for(|| entered.exists());
    for run_id in ["over-1", "over-2", "over-3"] {
        wide(run_id, append_command(&order, run_id));
    }
    promote(&state, "over-3");
    fs::write(&release, "release").unwrap();
    for run_id in ["over-1", "over-2", "over-3"] {
        assert_eq!(wait_status(&state, run_id, "passed")["pool"], "elsewhere");
    }
    assert_eq!(
        fs::read_to_string(&order).unwrap(),
        "over-3\nover-1\nover-2\n"
    );
    assert!(broker.terminate().success());
}

#[test]
fn a_check_promoted_ahead_of_a_starving_row_is_not_preempted_for_it() {
    let temporary = TestDirectory::new("promote-preemption");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 0}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 2), ("gpu", 1)]);
    let path = |name: &str| temporary.path().join(name);
    let names = ["one", "two", "starving", "urgent"];
    let _releases = ReleaseFiles(
        names
            .iter()
            .map(|name| path(&format!("{name}-release")))
            .collect(),
    );
    let check = |name: &str, cpu: u64| {
        submit_check(
            &state,
            &checkout,
            &format!("check-{name}"),
            "repo-a",
            attempt_command(
                &path(&format!("{name}-starts")),
                &path(&format!("{name}-release")),
            ),
            &[("cpu", cpu)],
        );
    };
    for name in ["one", "two"] {
        let holder = Submission {
            run_id: &format!("check-{name}"),
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: attempt_command(
                &path(&format!("{name}-starts")),
                &path(&format!("{name}-release")),
            ),
            gate_run_id: None,
        };
        assert_submitted(
            &holder,
            submit_in_worktree(
                &state,
                &holder,
                &[("cpu", 1)],
                &[("_AGCOORD_NO_PREEMPT", "1")],
                None,
            ),
        );
        wait_status(&state, &format!("check-{name}"), "running");
    }
    check("starving", 2);
    check("urgent", 1);
    promote(&state, "check-urgent");
    fs::write(path("one-release"), "release").unwrap();
    wait_status(&state, "check-urgent", "running");
    // Stopping the promoted check, submitted last, would now let the older row start at once.
    fs::write(path("two-release"), "release").unwrap();
    wait_status(&state, "check-two", "passed");
    submit_check(
        &state,
        &checkout,
        "check-probe",
        "repo-a",
        touch_command(&path("probe")),
        &[("gpu", 1)],
    );
    wait_status(&state, "check-probe", "passed");
    let urgent = status(&state, "check-urgent");
    assert_eq!(urgent["status"], "running");
    assert_eq!(urgent["cancel_requested"], false);
    assert_eq!(status(&state, "check-starving")["status"], "queued");

    fs::write(path("urgent-release"), "release").unwrap();
    assert_eq!(wait_status(&state, "check-urgent", "passed")["attempts"], 1);
    wait_status(&state, "check-starving", "running");
    fs::write(path("starving-release"), "release").unwrap();
    wait_status(&state, "check-starving", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn a_promoted_land_preempts_older_checks_and_requeues_them_at_their_places() {
    let temporary = TestDirectory::new("promote-land-preempts-older");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 3600}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 16), ("cpu", 24)]);
    let path = |name: &str| temporary.path().join(name);
    let names = [
        "check-1", "check-2", "check-3", "check-4", "check-5", "land",
    ];
    let _releases = ReleaseFiles(
        names
            .iter()
            .map(|name| path(&format!("{name}-release")))
            .collect(),
    );
    let submit = |name: &str| {
        submit_check(
            &state,
            &checkout,
            name,
            "repo-a",
            attempt_command(
                &path(&format!("{name}-starts")),
                &path(&format!("{name}-release")),
            ),
            &[("cpu", 8)],
        );
    };

    // Three older 8-CPU checks run on the 24-CPU host, with distinct start times.
    let mut admitted = std::collections::BTreeMap::new();
    for name in ["check-1", "check-2", "check-3"] {
        submit(name);
        let running = wait_status(&state, name, "running");
        admitted.insert(name, running);
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        admitted["check-1"]["started_at"].as_str().unwrap()
            < admitted["check-2"]["started_at"].as_str().unwrap()
    );
    assert!(
        admitted["check-2"]["started_at"].as_str().unwrap()
            < admitted["check-3"]["started_at"].as_str().unwrap()
    );
    // More older 8-CPU checks are queued behind them.
    for name in ["check-4", "check-5"] {
        submit(name);
        assert_eq!(status(&state, name)["blocked_by"], json!(["resource:cpu"]));
    }

    // A newer 16-CPU land is submitted and promoted.
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "land-promoted",
            kind: "land",
            repository: "repo-b",
            checkout: &checkout,
            command: attempt_command(&path("land-starts"), &path("land-release")),
            gate_run_id: None,
        },
        &[("cpu", 16)],
        Some("worktree-land"),
    );
    assert_eq!(
        status(&state, "land-promoted")["blocked_by"],
        json!(["resource:cpu"])
    );
    promote(&state, "land-promoted");

    // The promoted land preempts the two youngest older checks immediately and starts.
    wait_for(|| attempts_started(&path("land-starts")) == 1);
    let spared = status(&state, "check-1");
    assert_eq!(spared["status"], "running");
    assert_eq!(spared["cancel_requested"], false);
    assert_eq!(spared["attempts"], 1);
    for name in ["check-2", "check-3"] {
        let requeued = status(&state, name);
        assert_eq!(requeued["status"], "queued");
        assert_eq!(requeued["attempts"], 2);
        assert_eq!(requeued["preempted_by"], "land-promoted");
        assert_eq!(requeued["sequence"], admitted[name]["sequence"]);
        assert_eq!(requeued["created_at"], admitted[name]["created_at"]);
    }
    // The two stopped checks returned to their original places ahead of check-4 and check-5.
    assert_eq!(
        queued_ids(&state),
        vec![
            "check-2".to_owned(),
            "check-3".to_owned(),
            "check-4".to_owned(),
            "check-5".to_owned(),
        ]
    );

    // Once the land passes, the two stopped checks take the freed slots first and pass on
    // their second attempts, followed by the remaining queued checks.
    fs::write(path("land-release"), "release").unwrap();
    wait_status(&state, "land-promoted", "passed");
    wait_for(|| attempts_started(&path("check-2-starts")) == 2);
    wait_for(|| attempts_started(&path("check-3-starts")) == 2);
    assert_eq!(status(&state, "check-4")["status"], "queued");
    assert_eq!(status(&state, "check-5")["status"], "queued");

    for name in ["check-1", "check-2", "check-3", "check-4", "check-5"] {
        fs::write(path(&format!("{name}-release")), "release").unwrap();
    }
    assert_eq!(wait_status(&state, "check-1", "passed")["attempts"], 1);
    assert_eq!(wait_status(&state, "check-2", "passed")["attempts"], 2);
    assert_eq!(wait_status(&state, "check-3", "passed")["attempts"], 2);
    assert_eq!(wait_status(&state, "check-4", "passed")["attempts"], 1);
    assert_eq!(wait_status(&state, "check-5", "passed")["attempts"], 1);
    assert_eq!(
        snapshot(&state).unwrap()["allocations"],
        json!({"cpu": 0, "jobs": 0})
    );
    assert!(retained_environments(&state).is_empty());
    assert!(broker.terminate().success());
}

#[test]
fn an_unpromoted_land_does_not_preempt_older_checks_on_the_same_queue() {
    let temporary = TestDirectory::new("unpromoted-land-waits-for-older");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 0}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 16), ("cpu", 24), ("gpu", 1)]);
    let path = |name: &str| temporary.path().join(name);
    let names = [
        "check-1", "check-2", "check-3", "check-4", "check-5", "land",
    ];
    let _releases = ReleaseFiles(
        names
            .iter()
            .map(|name| path(&format!("{name}-release")))
            .collect(),
    );
    let submit = |name: &str| {
        submit_check(
            &state,
            &checkout,
            name,
            "repo-a",
            attempt_command(
                &path(&format!("{name}-starts")),
                &path(&format!("{name}-release")),
            ),
            &[("cpu", 8)],
        );
    };

    for name in ["check-1", "check-2", "check-3"] {
        submit(name);
        wait_status(&state, name, "running");
    }
    for name in ["check-4", "check-5"] {
        submit(name);
        assert_eq!(status(&state, name)["blocked_by"], json!(["resource:cpu"]));
    }
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "land-unpromoted",
            kind: "land",
            repository: "repo-b",
            checkout: &checkout,
            command: attempt_command(&path("land-starts"), &path("land-release")),
            gate_run_id: None,
        },
        &[("cpu", 16)],
        Some("worktree-land"),
    );

    // Without a promotion, releasing one 8-CPU check admits the next older 8-CPU check and
    // never preempts older running checks for the newer land.
    fs::write(path("check-1-release"), "release").unwrap();
    wait_status(&state, "check-1", "passed");
    wait_status(&state, "check-4", "running");
    submit_check(
        &state,
        &checkout,
        "check-probe",
        "repo-c",
        touch_command(&path("probe")),
        &[("gpu", 1)],
    );
    wait_status(&state, "check-probe", "passed");
    assert_eq!(status(&state, "land-unpromoted")["status"], "queued");
    assert_eq!(
        status(&state, "land-unpromoted")["blocked_by"],
        json!(["resource:cpu"])
    );
    for name in ["check-2", "check-3", "check-4"] {
        let running = status(&state, name);
        assert_eq!(running["status"], "running");
        assert_eq!(running["cancel_requested"], false);
        assert_eq!(running["attempts"], 1);
    }

    for name in ["check-2", "check-3", "check-4", "check-5"] {
        fs::write(path(&format!("{name}-release")), "release").unwrap();
    }
    for name in ["check-2", "check-3", "check-4", "check-5"] {
        assert_eq!(wait_status(&state, name, "passed")["attempts"], 1);
    }
    wait_for(|| attempts_started(&path("land-starts")) == 1);
    fs::write(path("land-release"), "release").unwrap();
    wait_status(&state, "land-unpromoted", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn a_promoted_run_never_preempts_exempt_or_earlier_promoted_work() {
    // Part 1: exempt kinds (full, land), --no-preempt checks, and earlier-promoted checks are
    // never stopped even for a promoted land, and capacity is not held back while it waits.
    for blocker_case in ["full", "land", "no-preempt", "earlier-promoted"] {
        let temporary = TestDirectory::new(&format!("promote-exempt-{blocker_case}"));
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        write_broker_config(&state, json!({"preempt_after": 0}));
        let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
        let path = |name: &str| temporary.path().join(name);
        let _releases = ReleaseFiles(vec![
            path("hold-release"),
            path("blocker-release"),
            path("land-release"),
        ]);

        if blocker_case == "earlier-promoted" {
            // Hold all CPUs briefly with a non-preemptible check so the earlier-promoted check
            // can be promoted while queued without preempting the holder.
            let hold = Submission {
                run_id: "check-hold",
                kind: "check",
                repository: "repo-a",
                checkout: &checkout,
                command: attempt_command(&path("hold-starts"), &path("hold-release")),
                gate_run_id: None,
            };
            assert_submitted(
                &hold,
                submit_in_worktree(
                    &state,
                    &hold,
                    &[("cpu", 4)],
                    &[("_AGCOORD_NO_PREEMPT", "1")],
                    None,
                ),
            );
            wait_status(&state, "check-hold", "running");
            submit_check(
                &state,
                &checkout,
                "blocker",
                "repo-a",
                attempt_command(&path("blocker-starts"), &path("blocker-release")),
                &[("cpu", 2)],
            );
            promote(&state, "blocker");
            fs::write(path("hold-release"), "release").unwrap();
            wait_status(&state, "check-hold", "passed");
        } else {
            let kind = if blocker_case == "no-preempt" {
                "check"
            } else {
                blocker_case
            };
            let submission = Submission {
                run_id: "blocker",
                kind,
                repository: "repo-a",
                checkout: &checkout,
                command: attempt_command(&path("blocker-starts"), &path("blocker-release")),
                gate_run_id: None,
            };
            let environment: &[(&str, &str)] = if blocker_case == "no-preempt" {
                &[("_AGCOORD_NO_PREEMPT", "1")]
            } else {
                &[]
            };
            assert_submitted(
                &submission,
                submit_in_worktree(&state, &submission, &[("cpu", 2)], environment, None),
            );
        }
        wait_for(|| attempts_started(&path("blocker-starts")) == 1);

        // Submit and promote a 3-CPU land: 2 CPUs are free beside the 2-CPU blocker.
        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id: "land-urgent",
                kind: "land",
                repository: "repo-b",
                checkout: &checkout,
                command: attempt_command(&path("land-starts"), &path("land-release")),
                gate_run_id: None,
            },
            &[("cpu", 3)],
            Some("worktree-land"),
        );
        promote(&state, "land-urgent");

        // Pure preemption only (no capacity holdback): a 1-CPU check still fits beside the
        // unstoppable blocker and finishes, while the blocker stays running and the land waits.
        submit_check(
            &state,
            &checkout,
            "check-fits",
            "repo-c",
            touch_command(&path("fits")),
            &[("cpu", 1)],
        );
        wait_status(&state, "check-fits", "passed");
        let blocker = status(&state, "blocker");
        assert_eq!(blocker["status"], "running", "case {blocker_case}");
        assert_eq!(blocker["cancel_requested"], false, "case {blocker_case}");
        assert_eq!(blocker["attempts"], 1, "case {blocker_case}");
        let waiting = status(&state, "land-urgent");
        assert_eq!(waiting["status"], "queued", "case {blocker_case}");
        assert_eq!(waiting["blocked_by"], json!(["resource:cpu"]));

        fs::write(path("blocker-release"), "release").unwrap();
        assert_eq!(wait_status(&state, "blocker", "passed")["attempts"], 1);
        wait_for(|| attempts_started(&path("land-starts")) == 1);
        fs::write(path("land-release"), "release").unwrap();
        wait_status(&state, "land-urgent", "passed");
        assert!(broker.terminate().success());
    }

    // Part 2: a check already preempted twice is never stopped again, even for a promoted land.
    let temporary = TestDirectory::new("promote-exempt-preempt-cap");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    write_broker_config(&state, json!({"preempt_after": 3600}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![
        path("victim-release"),
        path("land-1-release"),
        path("land-2-release"),
        path("land-3-release"),
    ]);
    submit_check(
        &state,
        &checkout,
        "check-capped",
        "repo-a",
        attempt_command(&path("victim-starts"), &path("victim-release")),
        &[("cpu", 2)],
    );
    wait_for(|| attempts_started(&path("victim-starts")) == 1);

    for (attempt_after, name) in [(2_u64, "land-1"), (3_u64, "land-2")] {
        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id: name,
                kind: "land",
                repository: "repo-b",
                checkout: &checkout,
                command: attempt_command(
                    &path(&format!("{name}-starts")),
                    &path(&format!("{name}-release")),
                ),
                gate_run_id: None,
            },
            &[("cpu", 4)],
            Some(name),
        );
        promote(&state, name);
        wait_for(|| attempts_started(&path(&format!("{name}-starts"))) == 1);
        let requeued = status(&state, "check-capped");
        assert_eq!(requeued["status"], "queued");
        assert_eq!(requeued["attempts"], attempt_after);
        fs::write(path(&format!("{name}-release")), "release").unwrap();
        wait_status(&state, name, "passed");
        wait_for(|| attempts_started(&path("victim-starts")) == attempt_after as usize);
    }

    // On its third attempt, check-capped cannot be preempted even by a third promoted land.
    assert!(!retained_environments(&state).contains(&"check-capped".to_owned()));
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "land-3",
            kind: "land",
            repository: "repo-b",
            checkout: &checkout,
            command: attempt_command(&path("land-3-starts"), &path("land-3-release")),
            gate_run_id: None,
        },
        &[("cpu", 3)],
        Some("land-3"),
    );
    promote(&state, "land-3");
    submit_check(
        &state,
        &checkout,
        "check-fits",
        "repo-c",
        touch_command(&path("fits-after-cap")),
        &[("cpu", 1)],
    );
    wait_status(&state, "check-fits", "passed");
    let capped = status(&state, "check-capped");
    assert_eq!(capped["status"], "running");
    assert_eq!(capped["cancel_requested"], false);
    assert_eq!(capped["attempts"], 3);
    assert_eq!(status(&state, "land-3")["status"], "queued");

    fs::write(path("victim-release"), "release").unwrap();
    assert_eq!(wait_status(&state, "check-capped", "passed")["attempts"], 3);
    wait_for(|| attempts_started(&path("land-3-starts")) == 1);
    fs::write(path("land-3-release"), "release").unwrap();
    wait_status(&state, "land-3", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn promoted_preemption_prefers_unpromoted_and_youngest_running_checks() {
    // Part 1: an unpromoted check (even one started earlier) is preempted before a
    // later-promoted check.
    {
        let temporary = TestDirectory::new("promote-victim-tier");
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        write_broker_config(&state, json!({"preempt_after": 3600}));
        let mut broker = RunningBroker::start(&state, &[("jobs", 16), ("cpu", 4), ("gpu", 1)]);
        let path = |name: &str| temporary.path().join(name);
        let _releases = ReleaseFiles(vec![
            path("hold-gpu-release"),
            path("hold-cpu-release"),
            path("unpromoted-release"),
            path("later-promoted-release"),
            path("urgent-release"),
        ]);

        let submit_holder = |name: &str, resources: &[(&str, u64)]| {
            let submission = Submission {
                run_id: name,
                kind: "check",
                repository: "repo-a",
                checkout: &checkout,
                command: attempt_command(
                    &path(&format!("{name}-starts")),
                    &path(&format!("{name}-release")),
                ),
                gate_run_id: None,
            };
            assert_submitted(
                &submission,
                submit_in_worktree(
                    &state,
                    &submission,
                    resources,
                    &[("_AGCOORD_NO_PREEMPT", "1")],
                    None,
                ),
            );
        };
        submit_holder("hold-gpu", &[("gpu", 1)]);
        submit_holder("hold-cpu", &[("cpu", 2)]);
        submit_check(
            &state,
            &checkout,
            "check-unpromoted",
            "repo-a",
            attempt_command(&path("unpromoted-starts"), &path("unpromoted-release")),
            &[("cpu", 2)],
        );
        wait_status(&state, "hold-gpu", "running");
        wait_status(&state, "hold-cpu", "running");
        let unpromoted_admitted = wait_status(&state, "check-unpromoted", "running");

        // Promote the starving land first (promoted_seq = 1), blocked by GPU + CPU.
        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id: "land-urgent",
                kind: "land",
                repository: "repo-b",
                checkout: &checkout,
                command: attempt_command(&path("urgent-starts"), &path("urgent-release")),
                gate_run_id: None,
            },
            &[("cpu", 2), ("gpu", 1)],
            Some("worktree-land"),
        );
        promote(&state, "land-urgent");

        // Promote a second check later (promoted_seq = 2) and let it start after check-unpromoted.
        submit_check(
            &state,
            &checkout,
            "check-later-promoted",
            "repo-c",
            attempt_command(
                &path("later-promoted-starts"),
                &path("later-promoted-release"),
            ),
            &[("cpu", 2)],
        );
        promote(&state, "check-later-promoted");
        thread::sleep(Duration::from_millis(10));
        fs::write(path("hold-cpu-release"), "release").unwrap();
        wait_status(&state, "hold-cpu", "passed");
        let later_admitted = wait_status(&state, "check-later-promoted", "running");
        assert!(
            unpromoted_admitted["started_at"].as_str().unwrap()
                < later_admitted["started_at"].as_str().unwrap()
        );

        // Releasing the GPU leaves land-urgent short of 2 CPUs.  Both checks are eligible, but
        // the unpromoted check is stopped first so the later-promoted check keeps running.
        fs::write(path("hold-gpu-release"), "release").unwrap();
        wait_status(&state, "hold-gpu", "passed");
        wait_for(|| attempts_started(&path("urgent-starts")) == 1);

        let stopped = status(&state, "check-unpromoted");
        assert_eq!(stopped["status"], "queued");
        assert_eq!(stopped["attempts"], 2);
        assert_eq!(stopped["preempted_by"], "land-urgent");
        let kept = status(&state, "check-later-promoted");
        assert_eq!(kept["status"], "running");
        assert_eq!(kept["cancel_requested"], false);
        assert_eq!(kept["attempts"], 1);

        fs::write(path("urgent-release"), "release").unwrap();
        wait_status(&state, "land-urgent", "passed");
        fs::write(path("later-promoted-release"), "release").unwrap();
        assert_eq!(
            wait_status(&state, "check-later-promoted", "passed")["attempts"],
            1
        );
        fs::write(path("unpromoted-release"), "release").unwrap();
        assert_eq!(
            wait_status(&state, "check-unpromoted", "passed")["attempts"],
            2
        );
        assert!(broker.terminate().success());
    }

    // Part 2: within the same tier, a younger running attempt (later started_at, even with an
    // older sequence) is preempted before a longer-running attempt (earlier started_at).
    {
        let temporary = TestDirectory::new("promote-victim-youngest");
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        write_broker_config(&state, json!({"preempt_after": 3600}));
        let mut broker = RunningBroker::start(
            &state,
            &[("jobs", 16), ("cpu", 4), ("gpu", 1), ("license", 1)],
        );
        let path = |name: &str| temporary.path().join(name);
        let _releases = ReleaseFiles(vec![
            path("hold-gpu-release"),
            path("hold-license-release"),
            path("older-seq-release"),
            path("newer-seq-release"),
            path("urgent-release"),
        ]);

        let submit_holder = |name: &str, resources: &[(&str, u64)]| {
            let submission = Submission {
                run_id: name,
                kind: "check",
                repository: "repo-a",
                checkout: &checkout,
                command: attempt_command(
                    &path(&format!("{name}-starts")),
                    &path(&format!("{name}-release")),
                ),
                gate_run_id: None,
            };
            assert_submitted(
                &submission,
                submit_in_worktree(
                    &state,
                    &submission,
                    resources,
                    &[("_AGCOORD_NO_PREEMPT", "1")],
                    None,
                ),
            );
        };
        submit_holder("hold-gpu", &[("gpu", 1)]);
        submit_holder("hold-license", &[("license", 1)]);
        wait_status(&state, "hold-gpu", "running");
        wait_status(&state, "hold-license", "running");

        // Older sequence waits for license; newer sequence starts first.
        submit_check(
            &state,
            &checkout,
            "check-older-seq",
            "repo-a",
            attempt_command(&path("older-seq-starts"), &path("older-seq-release")),
            &[("cpu", 2), ("license", 1)],
        );
        submit_check(
            &state,
            &checkout,
            "check-newer-seq",
            "repo-b",
            attempt_command(&path("newer-seq-starts"), &path("newer-seq-release")),
            &[("cpu", 2)],
        );
        let newer_admitted = wait_status(&state, "check-newer-seq", "running");
        thread::sleep(Duration::from_millis(10));
        fs::write(path("hold-license-release"), "release").unwrap();
        wait_status(&state, "hold-license", "passed");
        let older_admitted = wait_status(&state, "check-older-seq", "running");
        assert!(
            older_admitted["sequence"].as_i64().unwrap()
                < newer_admitted["sequence"].as_i64().unwrap()
        );
        assert!(
            older_admitted["started_at"].as_str().unwrap()
                > newer_admitted["started_at"].as_str().unwrap()
        );

        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id: "land-urgent",
                kind: "land",
                repository: "repo-c",
                checkout: &checkout,
                command: attempt_command(&path("urgent-starts"), &path("urgent-release")),
                gate_run_id: None,
            },
            &[("cpu", 2), ("gpu", 1)],
            Some("worktree-land"),
        );
        promote(&state, "land-urgent");
        fs::write(path("hold-gpu-release"), "release").unwrap();
        wait_status(&state, "hold-gpu", "passed");
        wait_for(|| attempts_started(&path("urgent-starts")) == 1);

        // The younger running attempt (older sequence) is preempted; the longer-running check
        // (newer sequence) stays running.
        let stopped = status(&state, "check-older-seq");
        assert_eq!(stopped["status"], "queued");
        assert_eq!(stopped["attempts"], 2);
        assert_eq!(stopped["preempted_by"], "land-urgent");
        let kept = status(&state, "check-newer-seq");
        assert_eq!(kept["status"], "running");
        assert_eq!(kept["cancel_requested"], false);
        assert_eq!(kept["attempts"], 1);

        fs::write(path("urgent-release"), "release").unwrap();
        wait_status(&state, "land-urgent", "passed");
        fs::write(path("newer-seq-release"), "release").unwrap();
        assert_eq!(
            wait_status(&state, "check-newer-seq", "passed")["attempts"],
            1
        );
        fs::write(path("older-seq-release"), "release").unwrap();
        assert_eq!(
            wait_status(&state, "check-older-seq", "passed")["attempts"],
            2
        );
        assert!(broker.terminate().success());
    }
}

#[test]
fn a_promoted_check_or_full_preempts_immediately_without_waiting_preempt_after() {
    for kind in ["check", "full"] {
        let temporary = TestDirectory::new(&format!("promote-immediate-{kind}"));
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        write_broker_config(&state, json!({"preempt_after": 3600}));
        let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
        let path = |name: &str| temporary.path().join(name);
        let _releases = ReleaseFiles(vec![path("older-release"), path("promoted-release")]);

        submit_check(
            &state,
            &checkout,
            "check-older",
            "repo-a",
            attempt_command(&path("older-starts"), &path("older-release")),
            &[("cpu", 2)],
        );
        wait_status(&state, "check-older", "running");

        submit_ok_in_worktree(
            &state,
            &Submission {
                run_id: "promoted-starving",
                kind,
                repository: "repo-b",
                checkout: &checkout,
                command: attempt_command(&path("promoted-starts"), &path("promoted-release")),
                gate_run_id: None,
            },
            &[("cpu", 4)],
            Some("worktree-promoted"),
        );
        assert_eq!(
            status(&state, "promoted-starving")["blocked_by"],
            json!(["resource:cpu"])
        );
        promote(&state, "promoted-starving");

        wait_for(|| attempts_started(&path("promoted-starts")) == 1);
        let requeued = status(&state, "check-older");
        assert_eq!(requeued["status"], "queued");
        assert_eq!(requeued["attempts"], 2);
        assert_eq!(requeued["preempted_by"], "promoted-starving");

        fs::write(path("promoted-release"), "release").unwrap();
        wait_status(&state, "promoted-starving", "passed");
        wait_for(|| attempts_started(&path("older-starts")) == 2);
        fs::write(path("older-release"), "release").unwrap();
        assert_eq!(wait_status(&state, "check-older", "passed")["attempts"], 2);
        assert!(broker.terminate().success());
    }
}

#[test]
fn a_promoted_land_is_offered_first_to_a_batch_leader() {
    let temporary = TestDirectory::new("promote-batch");
    let state = temporary.path().join("state");
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![path("hold-release"), path("gate-release")]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    fs::create_dir(path("hold")).unwrap();
    // Keep the slot holder non-preemptible so both lands are promoted before the leader starts.
    let hold_slot = Submission {
        run_id: "hold-slot",
        kind: "check",
        repository: "repo-hold",
        checkout: &path("hold"),
        command: blocking_command(&path("hold-entered"), &path("hold-release"), None),
        gate_run_id: None,
    };
    assert_submitted(
        &hold_slot,
        submit_with_environment(&state, &hold_slot, &[("_AGCOORD_NO_PREEMPT", "1")]),
    );
    wait_for(|| path("hold-entered").exists());
    let gate = blocking_command(&path("gate-entered"), &path("gate-release"), None);
    for (request, run_id) in ["land-1", "land-2", "land-3", "land-4"].iter().enumerate() {
        fs::create_dir(path(run_id)).unwrap();
        submit_batch_land(
            &state,
            run_id,
            &path(run_id),
            &format!("feat/{run_id}"),
            &(request + 1).to_string(),
            &gate,
        );
    }
    promote(&state, "land-3");
    promote(&state, "land-4");
    fs::write(path("hold-release"), "release").unwrap();
    wait_for(|| path("gate-entered").exists());

    let recorded = fs::read_to_string(path("land-3").join("agcoord-test-land-python.argv"))
        .expect("the promoted land leads");
    let arguments: Vec<&str> = recorded.lines().collect();
    let offered = arguments
        .iter()
        .position(|argument| *argument == "--batch-candidates-json")
        .unwrap();
    let candidates: Value = serde_json::from_str(arguments[offered + 1]).unwrap();
    let ids: Vec<_> = candidates
        .as_array()
        .unwrap()
        .iter()
        .map(|candidate| candidate["run_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["land-4", "land-1", "land-2"]);
    fs::write(path("gate-release"), "release").unwrap();
    for run_id in ["land-1", "land-2", "land-3", "land-4"] {
        wait_status(&state, run_id, "passed");
    }
    assert!(broker.terminate().success());
}

#[test]
fn land_batch_unbounded_config_scales_past_1024_and_roundtrips_max_batch_size() {
    let temporary = TestDirectory::new("unbounded-land-batch");
    let state = temporary.path().join("state");
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![path("hold-release"), path("gate-release")]);
    write_broker_config(&state, json!({"land_max_batch_size": null}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);

    // Run one real passing land on repo-batch, then clone its completed row 2126 times
    // (2127 clean gate outcomes total) so Laplace p_hat = 1/2129 < 1 - phi^(-2/2048)
    // yields adaptive B* = 2048 (above the former 1024 hard cap) while keeping every
    // terminal row schema-valid for snapshot serialization.
    fs::create_dir(path("seed-template")).unwrap();
    submit_batch_land(
        &state,
        "seed-template",
        &path("seed-template"),
        "feat/seed-template",
        "1000",
        &touch_command(&path("seed-ran")),
    );
    wait_status(&state, "seed-template", "passed");
    {
        let writer = lock_queue_writes(&state);
        let columns = writer
            .prepare(
                "SELECT name FROM pragma_table_info('runs')
                 WHERE name NOT IN ('sequence', 'run_id') ORDER BY cid",
            )
            .unwrap()
            .query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .join(", ");
        writer
            .execute(
                &format!(
                    "WITH RECURSIVE copy(number) AS (
                         SELECT 1 UNION ALL SELECT number + 1 FROM copy WHERE number < ?1
                     )
                     INSERT INTO runs (run_id, {columns})
                     SELECT 'seed-' || number, {columns} FROM runs, copy
                     WHERE run_id = 'seed-template'"
                ),
                params![2126_i64],
            )
            .unwrap();
        copy_claim_decisions(&writer, "seed-", 2126, "seed-template");
        writer
            .execute(
                "WITH RECURSIVE copy(number) AS (
                     SELECT 1 UNION ALL SELECT number + 1 FROM copy WHERE number < ?1
                 )
                 INSERT INTO run_placement_scopes
                     (run_id, allowed_runtimes_json, required_capabilities_json)
                 SELECT 'seed-' || number, allowed_runtimes_json, required_capabilities_json
                 FROM run_placement_scopes, copy
                 WHERE run_id = 'seed-template'",
                params![2126_i64],
            )
            .unwrap();
        writer.execute_batch("COMMIT").unwrap();
    }

    fs::create_dir(path("hold")).unwrap();
    submit_check(
        &state,
        &path("hold"),
        "hold-slot",
        "repo-hold",
        blocking_command(&path("hold-entered"), &path("hold-release"), None),
        &[],
    );
    wait_for(|| path("hold-entered").exists());

    let gate = blocking_command(&path("gate-entered"), &path("gate-release"), None);
    for (request, run_id) in [(1, "land-1"), (2, "land-2")] {
        fs::create_dir(path(run_id)).unwrap();
        submit_batch_land(
            &state,
            run_id,
            &path(run_id),
            &format!("feat/{run_id}"),
            &request.to_string(),
            &gate,
        );
    }

    fs::write(path("hold-release"), "release").unwrap();
    wait_for(|| path("gate-entered").exists());

    // Broker offered --batch-max-size 2048 to the leader.
    let recorded = fs::read_to_string(path("land-1").join("agcoord-test-land-python.argv"))
        .expect("leader should record invoked argv");
    let arguments: Vec<&str> = recorded.lines().collect();
    let max_idx = arguments
        .iter()
        .position(|argument| *argument == "--batch-max-size")
        .expect("leader should receive --batch-max-size");
    assert_eq!(arguments[max_idx + 1], "2048");

    let leader = status(&state, "land-1");
    let pid = leader["worker_pid"].as_u64().unwrap().to_string();
    let db = rusqlite::Connection::open(state.join("queue.sqlite3")).unwrap();
    let token: String = db
        .query_row(
            "SELECT worker_start_token FROM runs WHERE run_id = 'land-1'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    drop(db);
    let checkout_str = leader["checkout"].as_str().unwrap().to_owned();
    let head_str = leader["head_sha"].as_str().unwrap().to_owned();
    let identity = [
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "land-1",
        "--worker-pid",
        &pid,
        "--worker-start-token",
        &token,
        "--checkout",
        &checkout_str,
        "--head",
        &head_str,
    ];

    // Malformed / non-power-of-two / > i64::MAX explicit --max-batch-size values are refused.
    for invalid in ["3", "1500", "9223372036854775808"] {
        let refused = Command::new(BROKER)
            .arg("claim-batch")
            .args(identity)
            .args([
                "--target-branch",
                "main",
                "--max-batch-size",
                invalid,
                "--members-json",
                r#"["land-2"]"#,
            ])
            .output()
            .unwrap();
        assert!(
            !refused.status.success(),
            "should refuse --max-batch-size {invalid}"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&refused.stderr).unwrap()["code"],
            "broker-submission-invalid"
        );
    }

    // Valid power-of-two > 1024 (2048) claims the batch and round-trips through status & snapshot.
    let claim = Command::new(BROKER)
        .arg("claim-batch")
        .args(identity)
        .args([
            "--target-branch",
            "main",
            "--max-batch-size",
            "2048",
            "--members-json",
            r#"["land-2"]"#,
        ])
        .output()
        .unwrap();
    assert!(
        claim.status.success(),
        "{}",
        String::from_utf8_lossy(&claim.stderr)
    );
    assert_eq!(status(&state, "land-1")["batch"]["max_batch_size"], 2048);
    assert_eq!(status(&state, "land-2")["batch"]["max_batch_size"], 2048);
    let snap = snapshot(&state).unwrap();
    let active_by_id: std::collections::BTreeMap<&str, &Value> = snap["active"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["run_id"].as_str().unwrap(), row))
        .collect();
    assert_eq!(active_by_id["land-1"]["batch"]["max_batch_size"], 2048);
    assert_eq!(active_by_id["land-2"]["batch"]["max_batch_size"], 2048);

    assert!(
        Command::new(BROKER)
            .arg("batch-finish")
            .args(identity)
            .args([
                "--member-run-id",
                "land-2",
                "--exit-status",
                "0",
                "--gate-exit-status",
                "0",
            ])
            .status()
            .unwrap()
            .success()
    );
    fs::write(path("gate-release"), "release").unwrap();
    wait_status(&state, "land-1", "passed");
    wait_status(&state, "land-2", "passed");
    assert!(broker.terminate().success());
}

/// One submission of the runtime-limit and worktree tests: its own worktree and branch, and
/// optionally its own limit.
struct LimitedJob<'a> {
    run_id: &'a str,
    kind: &'a str,
    repository: &'a str,
    worktree: &'a Path,
    branch: &'a str,
    command: Vec<String>,
    resources: &'a [(&'a str, u64)],
    max_runtime: Option<&'a str>,
}

fn submit_limited(state: &Path, job: &LimitedJob<'_>) -> Output {
    if !job.worktree.join(".git").exists() {
        fs::create_dir_all(job.worktree).unwrap();
        for arguments in [
            vec!["init", "-q", "-b", job.branch],
            vec!["config", "user.name", "AGCoord test"],
            vec!["config", "user.email", "test@example.invalid"],
            vec!["commit", "-q", "--allow-empty", "-m", "initial"],
        ] {
            let git = Command::new("git")
                .arg("-C")
                .arg(job.worktree)
                .args(arguments)
                .status()
                .unwrap();
            assert!(git.success());
        }
    }
    let head = Command::new("git")
        .arg("-C")
        .arg(job.worktree)
        .args(["rev-parse", "HEAD"])
        .output()
        .unwrap();
    let head = String::from_utf8(head.stdout).unwrap();
    let mut command = Command::new(BROKER);
    command
        .args(["submit", "--state-dir", state_argument(state)])
        .args(["--run-id", job.run_id, "--kind", job.kind])
        .args(["--label", job.run_id, "--branch", job.branch])
        .args([
            "--repository-id",
            job.repository,
            "--repository",
            job.repository,
        ])
        .args(["--worktree-id", &format!("worktree-{}", job.branch)])
        .arg("--checkout")
        .arg(job.worktree)
        .args(["--head", head.trim(), "--resource", "jobs=1"])
        .args(["--caller-pid", &std::process::id().to_string()]);
    for (name, units) in job.resources {
        command.arg("--resource").arg(format!("{name}={units}"));
    }
    if let Some(limit) = job.max_runtime {
        command.args(["--max-runtime", limit]);
    }
    if job.kind == "land" {
        let python = job.worktree.join("agcoord-test-land-python");
        fs::write(
            &python,
            "#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
        )
        .unwrap();
        fs::set_permissions(&python, fs::Permissions::from_mode(0o755)).unwrap();
        // Lands whose names end differently publish different pull requests.
        let request = job.run_id.bytes().last().unwrap().to_string();
        command
            .args(["--publication-adapter", "github"])
            .args(["--publication-request-json", &request, "--env"])
            .arg(format!("_AGCOORD_LAND_PYTHON={}", python.display()));
    }
    command.arg("--").args(&job.command).output().unwrap()
}

#[track_caller]
fn submit_limited_ok(state: &Path, job: &LimitedJob<'_>) {
    let result = submit_limited(state, job);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

/// Let the broker make whole scheduling passes: a job submitted now starts and ends.
fn let_the_broker_pass(state: &Path, scratch: &Path, run_id: &str) {
    submit_limited_ok(
        state,
        &LimitedJob {
            run_id,
            kind: "check",
            repository: "repo-pass",
            worktree: scratch,
            branch: "pass",
            command: vec!["/bin/true".to_owned()],
            resources: &[],
            max_runtime: Some("2147483647"),
        },
    );
    wait_status(state, run_id, "passed");
}

#[test]
fn a_job_that_never_ends_is_stopped_at_its_limit_and_its_worktree_lands() {
    let temporary = TestDirectory::new("runtime-limit");
    let state = temporary.path().join("state");
    let worktree = temporary.path().join("worktree");
    let starts = temporary.path().join("starts");
    let never = temporary.path().join("never-released");
    let landed = temporary.path().join("landed");
    let _releases = ReleaseFiles(vec![never.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    submit_limited_ok(
        &state,
        &LimitedJob {
            run_id: "check-endless",
            kind: "check",
            repository: "repo-a",
            worktree: &worktree,
            branch: "ticket",
            // It ignores the first, polite signal.
            command: stubborn_attempt_command(&starts, &never, 0),
            resources: &[("cpu", 1)],
            max_runtime: Some("600"),
        },
    );
    wait_for(|| attempts_started(&starts) == 1);
    submit_limited_ok(
        &state,
        &LimitedJob {
            run_id: "land-waiting",
            kind: "land",
            repository: "repo-a",
            worktree: &worktree,
            branch: "ticket",
            command: touch_command(&landed),
            resources: &[("cpu", 1)],
            max_runtime: None,
        },
    );
    let endless = status(&state, "check-endless");
    assert_eq!(endless["max_runtime"], 600);
    let worker = endless["worker_pid"].as_u64().unwrap();

    // Short of its limit the job runs on, and the land of its worktree waits for it.
    set_overflow_clock(&state, 600 - CLOCK_MARGIN);
    let_the_broker_pass(&state, &temporary.path().join("pass"), "check-before");
    assert_eq!(status(&state, "check-endless")["status"], "running");
    assert_eq!(status(&state, "land-waiting")["status"], "queued");
    assert!(!landed.exists());

    set_overflow_clock(&state, 600);
    let ended = wait_status(&state, "check-endless", "failed");
    assert_eq!(ended["failure_reason"], "runtime-exceeded");
    assert_eq!(ended["exit_status"], 124);
    assert_eq!(ended["attempts"], 1);
    assert!(process_state(worker).is_none_or(|state| state == "Z"));
    let log = run_log(&state, "check-endless");
    assert!(
        log.contains(
            "check-endless reached its maximum runtime of 600 seconds on this machine; \
             stopping it (runtime-exceeded)"
        ),
        "{log}"
    );

    // The claim and the worktree are free, so the land starts and no other job must end first.
    wait_status(&state, "land-waiting", "passed");
    assert!(landed.exists());
    assert_eq!(
        snapshot(&state).unwrap()["allocations"],
        json!({"cpu": 0, "jobs": 0})
    );
    assert!(broker.terminate().success());
}

#[test]
fn a_submission_records_the_limit_it_names_or_the_default_of_its_kind() {
    let temporary = TestDirectory::new("runtime-limit-default");
    let state = temporary.path().join("state");
    let worktree = temporary.path().join("worktree");
    let limit = |run_id: &str, kind: &str, named: Option<&str>| {
        submit_limited_ok(
            &state,
            &LimitedJob {
                run_id,
                kind,
                repository: "repo-a",
                worktree: &worktree,
                branch: "ticket",
                command: vec!["/bin/true".to_owned()],
                resources: &[],
                max_runtime: named,
            },
        );
        wait_status(&state, run_id, "passed")["max_runtime"].clone()
    };
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    assert_eq!(limit("check-built-in", "check", None), 3600);
    assert_eq!(limit("full-built-in", "full", None), 10_800);
    assert_eq!(limit("land-built-in", "land", None), 10_800);

    // Each submission reads the host's configuration, and one key leaves the other alone.
    write_broker_config(&state, json!({"max_runtime": {"run": 1800}}));
    assert_eq!(limit("check-host", "check", None), 1800);
    assert_eq!(limit("full-host", "full", None), 10_800);
    write_broker_config(&state, json!({"max_runtime": {"run": 1800, "gate": 7200}}));
    assert_eq!(limit("land-host", "land", None), 7200);
    assert_eq!(limit("check-named", "check", Some("900")), 900);
    assert_eq!(limit("land-named", "land", Some("9000")), 9000);

    for named in ["0", "-1", "1.5", "1h", "2147483648", ""] {
        let refused = submit_limited(
            &state,
            &LimitedJob {
                run_id: "check-refused",
                kind: "check",
                repository: "repo-a",
                worktree: &worktree,
                branch: "ticket",
                command: vec!["/bin/true".to_owned()],
                resources: &[],
                max_runtime: Some(named),
            },
        );
        assert!(!refused.status.success(), "{named}");
        assert!(
            String::from_utf8_lossy(&refused.stderr)
                .contains("--max-runtime must be whole seconds from 1 to 2147483647"),
            "{named}"
        );
    }
    assert!(broker.terminate().success());
}

#[test]
fn invalid_default_limits_refuse_the_broker_configuration() {
    for (name, section) in [
        ("list", json!([3600])),
        ("unknown", json!({"land": 3600})),
        ("zero", json!({"run": 0})),
        ("fraction", json!({"gate": 1.5})),
        ("text", json!({"run": "1h"})),
        ("too-long", json!({"gate": 2_147_483_648_u64})),
    ] {
        let temporary = TestDirectory::new(&format!("runtime-limit-config-{name}"));
        let state = temporary.path().join("state");
        write_broker_config(&state, json!({"max_runtime": section}));
        let refused = output_within_hang_guard(Command::new(BROKER).args([
            "serve",
            "--state-dir",
            state_argument(&state),
            "--idle-timeout",
            "1",
            "--capacity",
            "jobs=1",
        ]));
        assert!(!refused.status.success(), "{name}");
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(stderr.contains("broker-config-invalid"), "{name}: {stderr}");
        assert!(stderr.contains("max_runtime"), "{name}: {stderr}");
    }
}

#[test]
fn a_callers_cancellation_wins_over_a_stop_at_the_limit() {
    let temporary = TestDirectory::new("runtime-limit-cancel");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let _releases = ReleaseFiles(vec![release.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_check(
        &state,
        &checkout,
        "check-both",
        "repo-a",
        blocking_command(&entered, &release, None),
        &[],
    );
    wait_for(|| entered.exists());
    // The broker has just asked the job to stop at its limit and has not stopped it yet.
    freeze_broker_outside_queue_writes(broker.pid(), &state);
    Connection::open(state.join("queue.sqlite3"))
        .unwrap()
        .execute(
            "UPDATE runs SET cancel_requested = 1, cancel_requested_at = '2026-08-31T00:00:00.000Z',
             failure_reason = 'runtime-exceeded' WHERE run_id = 'check-both'",
            [],
        )
        .unwrap();
    json_output(&[
        "cancel",
        "--state-dir",
        state_argument(&state),
        "--run-id",
        "check-both",
    ]);
    signal_process(broker.pid(), "-CONT");
    let ended = wait_status(&state, "check-both", "cancelled");
    assert_eq!(ended["exit_status"], 130);
    assert!(ended["failure_reason"].is_null());
    assert!(broker.terminate().success());
}

#[test]
fn a_job_in_an_overflow_pool_follows_the_limit_of_the_pool() {
    let temporary = TestDirectory::new("runtime-limit-overflow");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let _releases = ReleaseFiles(vec![release.clone()]);
    let go = temporary.path().join("go");
    fs::write(&go, "go").unwrap();
    let executor =
        write_reporting_executor(temporary.path(), &go, &temporary.path().join("attempts"));
    write_broker_config(
        &state,
        json!({
            "max_runtime": {"run": 600},
            "overflow_pools": [{
                "name": "elsewhere",
                "capacities": {"jobs": 1, "cpu": 2},
                "executor": [executor.to_str().unwrap()],
                "wait_threshold": 0,
                "max_runtime": 7200,
            }],
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 4), ("cpu", 1)]);
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-placed",
            kind: "check",
            repository: "repo-a",
            checkout: &checkout,
            command: blocking_command(&entered, &release, None),
            gate_run_id: None,
        },
        &[("cpu", 2)],
    );
    wait_for(|| entered.exists());
    set_overflow_clock(&state, 7200 - CLOCK_MARGIN);
    let_the_broker_pass(&state, &temporary.path().join("pass"), "check-pass");
    let placed = status(&state, "check-placed");
    assert_eq!(placed["status"], "running");
    assert_eq!(placed["pool"], "elsewhere");
    assert_eq!(placed["max_runtime"], 600);
    set_overflow_clock(&state, 7200);
    assert_eq!(
        wait_status(&state, "check-placed", "failed")["failure_reason"],
        "overflow-runtime-exceeded"
    );
    assert!(broker.terminate().success());
}

/// One leader of the batch tests, with the callbacks its worker makes.
struct BatchLeader {
    state: PathBuf,
    arguments: Vec<String>,
}

impl BatchLeader {
    fn new(state: &Path, run_id: &str) -> Self {
        let row = status(state, run_id);
        let pid = row["worker_pid"].as_u64().unwrap();
        let arguments = [
            "--state-dir",
            state_argument(state),
            "--run-id",
            run_id,
            "--worker-pid",
            &pid.to_string(),
            "--worker-start-token",
            &process_start_token(pid),
            "--checkout",
            row["checkout"].as_str().unwrap(),
            "--head",
            row["head_sha"].as_str().unwrap(),
        ]
        .map(str::to_owned)
        .to_vec();
        Self {
            state: state.to_owned(),
            arguments,
        }
    }

    #[track_caller]
    fn call(&self, operation: &str, options: &[&str]) {
        // A callback that meets a busy queue is retried, as the worker does.
        wait_for(|| {
            let mut command = Command::new(BROKER);
            command.arg(operation).args(&self.arguments).args(options);
            let result = output_within_hang_guard(&mut command);
            if result.status.success() {
                return true;
            }
            let stderr = String::from_utf8_lossy(&result.stderr).into_owned();
            let code = serde_json::from_slice::<Value>(&result.stderr)
                .ok()
                .and_then(|refusal| refusal["code"].as_str().map(str::to_owned));
            assert_eq!(
                code.as_deref(),
                Some("broker-claim-sample-pending"),
                "{operation}: {stderr}"
            );
            false
        });
    }

    fn start_gate(&self, members: &[&str]) {
        let members = json!(members);
        let head = "1234567890abcdef1234567890abcdef12345678";
        self.call(
            "set-batch-slice",
            &["--slice-head", head, "--members-json", &members.to_string()],
        );
        self.call(
            "record-batch-step",
            &[
                "--step-json",
                &json!({
                    "member_run_ids": members,
                    "gated_member_run_ids": members,
                    "base_sha": "0000000000000000000000000000000000000000",
                    "gating_head_sha": head,
                    "outcome": "running",
                })
                .to_string(),
            ],
        );
    }

    /// Make the job look as if it had started `seconds` ago.
    fn backdate(&self, run_id: &str, seconds: i64) {
        let changed = Connection::open(self.state.join("queue.sqlite3"))
            .and_then(|connection| {
                connection.busy_timeout(HANG_GUARD)?;
                connection.execute(
                    "UPDATE runs SET started_at = strftime(
                         '%Y-%m-%dT%H:%M:%fZ', started_at, ?1
                     ) WHERE run_id = ?2",
                    params![format!("-{seconds} seconds"), run_id],
                )
            })
            .unwrap();
        assert_eq!(changed, 1);
    }
}

/// A running land with a second one queued behind it and claimed into its batch, each with
/// its own limit.
fn start_batch_leader(
    temporary: &Path,
    state: &Path,
    limits: [&str; 2],
    never: &Path,
) -> BatchLeader {
    earn_batches_of_four(state, temporary, "repo-a");
    let entered = temporary.join("leader-entered");
    for (run_id, limit) in ["land-1", "land-2"].into_iter().zip(limits) {
        submit_limited_ok(
            state,
            &LimitedJob {
                run_id,
                kind: "land",
                repository: "repo-a",
                worktree: &temporary.join(run_id),
                branch: run_id,
                command: blocking_command(&entered, never, None),
                resources: &[],
                max_runtime: Some(limit),
            },
        );
        wait_for(|| entered.exists());
    }
    let leader = BatchLeader::new(state, "land-1");
    leader.call("claim-batch", &["--members-json", r#"["land-2"]"#]);
    leader
}

#[test]
fn each_gate_of_a_land_batch_has_the_longest_limit_of_its_members() {
    let temporary = TestDirectory::new("runtime-limit-batch");
    let state = temporary.path().join("state");
    let never = temporary.path().join("never-released");
    let _releases = ReleaseFiles(vec![never.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 4)]);
    let leader = start_batch_leader(temporary.path(), &state, ["600", "1200"], &never);

    // The leader has run for hours, but the gate it runs now has only just started.
    leader.start_gate(&["land-1", "land-2"]);
    leader.backdate("land-1", 36_000);
    let pass = temporary.path().join("pass");
    let_the_broker_pass(&state, &pass, "check-pass-1");
    assert_eq!(status(&state, "land-1")["status"], "running");
    // The leader's own limit is over; the member with the longer one still has time.
    set_overflow_clock(&state, 1200 - CLOCK_MARGIN);
    let_the_broker_pass(&state, &pass, "check-pass-2");
    assert_eq!(status(&state, "land-1")["status"], "running");
    assert_eq!(status(&state, "land-2")["status"], "running");

    set_overflow_clock(&state, 1200);
    let ended = wait_status(&state, "land-1", "failed");
    assert_eq!(ended["failure_reason"], "runtime-exceeded");
    assert_eq!(ended["exit_status"], 124);
    // Nothing was published, so the other request keeps its place and gets its own gate.
    let outcome = ended["batch"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|member| member["run_id"] == "land-2")
        .unwrap()
        .clone();
    assert_eq!(outcome["status"], "requeued", "{outcome}");
    assert!(broker.is_running());
}

#[test]
fn a_publishing_land_is_never_stopped_but_a_later_batch_gate_is() {
    let temporary = TestDirectory::new("runtime-limit-publishing");
    let state = temporary.path().join("state");
    let never = temporary.path().join("never-released");
    let _releases = ReleaseFiles(vec![never.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 4)]);
    let leader = start_batch_leader(temporary.path(), &state, ["600", "600"], &never);
    leader.start_gate(&["land-1"]);
    let row = status(&state, "land-1");
    assert!(
        advance_land_phase(&state, "land-1", &row, "gating")
            .status
            .success()
    );
    leader.call("clear-batch-slice", &[]);
    wait_for(|| {
        advance_land_phase(&state, "land-1", &row, "publishing")
            .status
            .success()
    });

    // Its limit is over, but its request is being published.
    set_overflow_clock(&state, 600);
    let_the_broker_pass(&state, &temporary.path().join("pass"), "check-pass");
    let publishing = status(&state, "land-1");
    assert_eq!(publishing["status"], "running");
    assert_eq!(publishing["phase"], "publishing");
    assert_eq!(publishing["cancel_requested"], false);

    // It has landed and now runs the gate of the other member, which never ends.
    set_overflow_clock(&state, 0);
    leader.call(
        "record-batch-step",
        &[
            "--step-json",
            &json!({
                "step": 1,
                "gate_exit_status": 0,
                "outcome": "published",
                "published_sha": "2222222222222222222222222222222222222222",
            })
            .to_string(),
        ],
    );
    leader.start_gate(&["land-2"]);
    set_overflow_clock(&state, 600);
    let published = wait_status(&state, "land-1", "passed");
    assert_eq!(published["exit_status"], 0);
    assert!(published["failure_reason"].is_null());
    let gated = wait_status(&state, "land-2", "failed");
    assert_eq!(gated["failure_reason"], "runtime-exceeded");
    assert_eq!(gated["exit_status"], 124);
    assert!(broker.terminate().success());
}

#[test]
fn a_batch_leader_learns_which_screening_outcomes_it_may_report() {
    let temporary = TestDirectory::new("batch-screening-outcomes");
    let state = temporary.path().join("state");
    let held = temporary.path().join("held");
    let hold = temporary.path().join("hold");
    let entered = temporary.path().join("leader-entered");
    let never = temporary.path().join("never-released");
    let _releases = ReleaseFiles(vec![hold.clone(), never.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    earn_batches_of_four(&state, temporary.path(), "repo-a");
    let submit = |run_id: &str, kind: &str, command: Vec<String>| {
        submit_limited_ok(
            &state,
            &LimitedJob {
                run_id,
                kind,
                repository: "repo-a",
                worktree: &temporary.path().join(run_id),
                branch: run_id,
                command,
                resources: &[],
                max_runtime: None,
            },
        );
    };
    // A leader is offered only what already waits when it starts.
    submit("check-hold", "check", blocking_command(&held, &hold, None));
    wait_for(|| held.exists());
    let gate = blocking_command(&entered, &never, None);
    submit("land-1", "land", gate.clone());
    submit("land-2", "land", touch_command(&held));
    let reports = [
        ("land-2", "excluded", "gate command differs"),
        ("land-3", "readiness", "merge or readiness screening failed"),
        ("land-4", "size", "batch size reached"),
        ("land-5", "refused", "fast check refused this combination"),
        ("land-6", "leader-refused", "fast check refused the leader"),
        ("land-7", "no-verdict", "fast check gave no verdict"),
    ];
    for (land, _, _) in &reports[1..] {
        submit(land, "land", gate.clone());
    }
    fs::write(&hold, "go").unwrap();
    wait_for(|| entered.exists());

    let leader = BatchLeader::new(&state, "land-1");
    let ask = |operation: &str, options: &[&str]| {
        let mut command = Command::new(BROKER);
        command.arg(operation).args(&leader.arguments).args(options);
        output_within_hang_guard(&mut command)
    };
    let offer: Value = serde_json::from_slice(&ask("batch-status", &[]).stdout).unwrap();
    assert_eq!(
        offer["screened_outcomes"],
        json!(reports.map(|(_, outcome, _)| outcome))
    );

    // An outcome that the broker never named is refused, and with it the whole report.
    let unknown = ask(
        "claim-batch",
        &[
            "--members-json",
            "[]",
            "--target-branch",
            "main",
            "--screened-json",
            r#"{"land-3": "size", "land-4": "disliked"}"#,
        ],
    );
    assert_eq!(unknown.status.code(), Some(2));
    let refusal: Value = serde_json::from_slice(&unknown.stderr).unwrap();
    assert_eq!(refusal["code"], "broker-command-invalid", "{refusal}");
    assert!(status(&state, "land-3")["not_batched"].is_null());

    let screened: BTreeMap<_, _> = reports
        .iter()
        .map(|(land, outcome, _)| (land, outcome))
        .collect();
    leader.call(
        "claim-batch",
        &[
            "--members-json",
            "[]",
            "--target-branch",
            "main",
            "--screened-json",
            &json!(screened).to_string(),
        ],
    );
    for (land, outcome, reason) in reports {
        let row = status(&state, land);
        assert_eq!(row["not_batched"], reason, "{outcome}");
        assert_eq!(row["status"], "queued", "{outcome}");
    }
    assert!(broker.is_running());
}

#[test]
fn a_spool_without_limits_upgrades_and_gives_live_jobs_the_default() {
    let temporary = TestDirectory::new("runtime-limit-upgrade");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let _releases = ReleaseFiles(vec![release.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    submit_check(
        &state,
        &checkout,
        "check-ended",
        "repo-a",
        vec!["/bin/true".to_owned()],
        &[],
    );
    wait_status(&state, "check-ended", "passed");
    submit_check(
        &state,
        &checkout,
        "check-running",
        "repo-a",
        blocking_command(&entered, &release, None),
        &[],
    );
    wait_for(|| entered.exists());
    submit_ok(
        &state,
        &Submission {
            run_id: "full-queued",
            kind: "full",
            repository: "repo-a",
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        },
    );
    broker.kill();

    // The spool as release 0.20.0 leaves it, first opened by several clients at once.
    Connection::open(state.join("queue.sqlite3"))
        .unwrap()
        .execute_batch("ALTER TABLE runs DROP COLUMN max_runtime")
        .unwrap();
    let readers: Vec<_> = (0..6)
        .map(|_| {
            let state = state.clone();
            thread::spawn(move || status(&state, "full-queued"))
        })
        .collect();
    for reader in readers {
        let row = reader.join().unwrap();
        assert_eq!(row["status"], "queued");
        assert!(row["max_runtime"].is_null());
    }

    write_broker_config(&state, json!({"max_runtime": {"run": 1800}}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    assert_eq!(status(&state, "check-running")["max_runtime"], 1800);
    assert_eq!(status(&state, "full-queued")["max_runtime"], 10_800);
    assert!(status(&state, "check-ended")["max_runtime"].is_null());
    broker.kill();

    // A second start changes nothing: the jobs keep the limits they were given.
    write_broker_config(&state, json!({"max_runtime": {"run": 60, "gate": 60}}));
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    assert_eq!(status(&state, "check-running")["max_runtime"], 1800);
    assert_eq!(status(&state, "full-queued")["max_runtime"], 10_800);
    // An adopted job is stopped at its limit too.
    set_overflow_clock(&state, 1800);
    let ended = wait_status(&state, "check-running", "failed");
    assert_eq!(ended["failure_reason"], "runtime-exceeded");
    wait_status(&state, "full-queued", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn a_running_job_reports_how_long_it_has_written_no_output() {
    let temporary = TestDirectory::new("output-age");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let entered = temporary.path().join("entered");
    let release = temporary.path().join("release");
    let _releases = ReleaseFiles(vec![release.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    let mut command = blocking_command(&entered, &release, None);
    command[2] = format!("echo working; {}", command[2]);
    submit_check(&state, &checkout, "check-quiet", "repo-a", command, &[]);
    wait_for(|| entered.exists() && run_log(&state, "check-quiet").contains("working"));
    submit_check(
        &state,
        &checkout,
        "check-queued",
        "repo-a",
        vec!["/bin/true".to_owned()],
        &[],
    );
    let ages = |run_id: &str| {
        let shown = status(&state, run_id)["output_age_seconds"].clone();
        let snapshot = snapshot(&state).unwrap();
        let listed = ["active", "queued"]
            .iter()
            .flat_map(|section| snapshot[section].as_array().unwrap())
            .find(|row| row["run_id"] == run_id)
            .unwrap()["output_age_seconds"]
            .clone();
        [shown, listed]
    };
    for age in ages("check-quiet") {
        assert!(age.as_i64().unwrap() < CLOCK_MARGIN, "{age}");
    }
    assert_eq!(ages("check-queued"), [Value::Null, Value::Null]);

    set_overflow_clock(&state, 900);
    for age in ages("check-quiet") {
        assert!(
            (900..900 + CLOCK_MARGIN).contains(&age.as_i64().unwrap()),
            "{age}"
        );
    }

    // Output from before this attempt started says nothing about it.
    let log = fs::File::options()
        .append(true)
        .open(state.join("logs/check-quiet.log"))
        .unwrap();
    log.set_modified(std::time::UNIX_EPOCH + Duration::from_secs(86_400))
        .unwrap();
    for age in ages("check-quiet") {
        assert!(
            (900..900 + CLOCK_MARGIN).contains(&age.as_i64().unwrap()),
            "{age}"
        );
    }
    fs::write(&release, "release").unwrap();
    wait_status(&state, "check-quiet", "passed");
    assert!(status(&state, "check-quiet")["output_age_seconds"].is_null());
    assert!(broker.terminate().success());
}

#[test]
fn a_land_passes_one_that_waits_only_for_its_own_worktree_and_that_one_goes_next() {
    let temporary = TestDirectory::new("worktree-blocked-land");
    let state = temporary.path().join("state");
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(
        ["check-a", "land-a", "land-b", "land-c", "land-d"]
            .map(|name| path(&format!("{name}-release")))
            .to_vec(),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 8)]);
    let submit = |run_id: &str, kind: &str, worktree: &str| {
        submit_limited_ok(
            &state,
            &LimitedJob {
                run_id,
                kind,
                repository: "repo-a",
                worktree: &path(worktree),
                branch: worktree,
                command: blocking_command(
                    &path(&format!("{run_id}-entered")),
                    &path(&format!("{run_id}-release")),
                    None,
                ),
                resources: &[],
                max_runtime: None,
            },
        );
    };
    let entered = |run_id: &str| path(&format!("{run_id}-entered")).exists();
    let release = |run_id: &str| fs::write(path(&format!("{run_id}-release")), "go").unwrap();

    // A check in worktree A holds up the land of worktree A and no other worktree.
    submit("check-a", "check", "worktree-a");
    wait_for(|| entered("check-a"));
    submit("land-a", "land", "worktree-a");
    submit("land-b", "land", "worktree-b");
    wait_for(|| entered("land-b"));
    let waiting = status(&state, "land-a");
    assert_eq!(waiting["status"], "queued");
    assert_eq!(waiting["position"], 1);

    // Two lands of a repository still never overlap, and a later one waits its turn.
    submit("land-c", "land", "worktree-c");
    assert_eq!(
        status(&state, "land-c")["blocked_by"],
        json!([
            "repository:repo-a:active:land-b",
            "repository:repo-a:fifo:land-a"
        ])
    );

    // Another land passes while the check still runs.
    release("land-b");
    wait_status(&state, "land-b", "passed");
    wait_for(|| entered("land-c"));
    assert_eq!(status(&state, "land-a")["position"], 1);
    submit("land-d", "land", "worktree-d");

    // Its worktree is free again, so the first land goes next, before the later one.
    release("check-a");
    wait_status(&state, "check-a", "passed");
    let blocked = status(&state, "land-d")["blocked_by"].to_string();
    assert!(blocked.contains("fifo:land-a"), "{blocked}");
    release("land-c");
    wait_for(|| entered("land-a"));
    assert_eq!(status(&state, "land-d")["status"], "queued");
    release("land-a");
    wait_for(|| entered("land-d"));
    release("land-d");
    wait_status(&state, "land-d", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn a_land_does_not_pass_one_that_waits_for_more_than_its_worktree() {
    let temporary = TestDirectory::new("worktree-and-claim-blocked-land");
    let state = temporary.path().join("state");
    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(
        ["check-a", "check-other", "land-a", "land-b"]
            .map(|name| path(&format!("{name}-release")))
            .to_vec(),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 8), ("cpu", 4)]);
    let submit = |run_id: &str, kind: &str, repository: &str, worktree: &str, cpu: u64| {
        submit_limited_ok(
            &state,
            &LimitedJob {
                run_id,
                kind,
                repository,
                worktree: &path(worktree),
                branch: worktree,
                command: blocking_command(
                    &path(&format!("{run_id}-entered")),
                    &path(&format!("{run_id}-release")),
                    None,
                ),
                resources: &[("cpu", cpu)],
                max_runtime: None,
            },
        );
    };
    let entered = |run_id: &str| path(&format!("{run_id}-entered")).exists();
    submit("check-a", "check", "repo-a", "worktree-a", 1);
    submit("check-other", "check", "repo-b", "worktree-other", 2);
    wait_for(|| entered("check-a") && entered("check-other"));

    // Without the check of its worktree, the first land still lacks a CPU that another
    // repository's job holds.  It keeps the lane, although the second land would fit.
    submit("land-a", "land", "repo-a", "worktree-a", 3);
    submit("land-b", "land", "repo-a", "worktree-b", 1);
    let_the_broker_pass(&state, &path("pass"), "check-pass");
    assert!(!entered("land-b"));
    let blocked = status(&state, "land-b")["blocked_by"].to_string();
    assert!(blocked.contains("fifo:land-a"), "{blocked}");

    // Once that CPU is free, only its worktree holds the first land up.
    fs::write(path("check-other-release"), "go").unwrap();
    wait_for(|| entered("land-b"));
    assert_eq!(status(&state, "land-a")["status"], "queued");
    assert!(!entered("land-a"));
    fs::write(path("land-b-release"), "go").unwrap();
    fs::write(path("check-a-release"), "go").unwrap();
    wait_for(|| entered("land-a"));
    fs::write(path("land-a-release"), "go").unwrap();
    wait_status(&state, "land-a", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn csp_placement_selects_cheapest_discrete_shape_omits_shared_ram_and_falls_back_across_families() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let temporary = TestDirectory::new("csp-discrete-shapes");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let records = temporary.path().join("records");
    fs::create_dir(&records).unwrap();
    let executor = temporary.path().join("shape-executor");
    fs::write(
        &executor,
        format!(
            "#!/bin/sh\n\
             printf '%s:%s\\n' \"$AGCOORD_OVERFLOW_POOL\" \"$AGCOORD_PLACEMENT_SHAPE\" \
             >'{records}'/\"$AGCOORD_RUN_ID\"\n\
             while [ \"$1\" != -- ]; do shift; done\n\
             shift\n\
             exec \"$@\"\n",
            records = records.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();

    write_overflow_config(
        &state,
        json!({
            "name": "batch",
            "capacities": {
                "cpu": 24,
                "jobs": 4,
                "family:c3d:cpu": 16,
                "family:n2d:cpu": 16,
            },
            "shapes": [
                {
                    "name": "c3d-highcpu-8",
                    "supply": {"cpu": 8, "memory": 16 * GIB},
                    "consume": {"cpu": 8, "jobs": 1, "family:c3d:cpu": 8},
                    "cost": 6.0,
                },
                {
                    "name": "c3d-highcpu-16",
                    "supply": {"cpu": 16, "memory": 32 * GIB},
                    "consume": {"cpu": 16, "jobs": 1, "family:c3d:cpu": 16},
                    "cost": 12.0,
                },
                {
                    "name": "c3d-standard-8",
                    "supply": {"cpu": 8, "memory": 32 * GIB},
                    "consume": {"cpu": 8, "jobs": 1, "family:c3d:cpu": 8},
                    "cost": 8.0,
                },
                {
                    "name": "n2d-standard-8",
                    "supply": {"cpu": 8, "memory": 32 * GIB},
                    "consume": {"cpu": 8, "jobs": 1, "family:n2d:cpu": 8},
                    "cost": 8.5,
                },
            ],
            "executor": [executor.to_str().unwrap()],
            "wait_threshold": 0,
            "max_runtime": 3600,
        }),
    );

    let path = |name: &str| temporary.path().join(name);
    let _releases = ReleaseFiles(vec![path("rel-1"), path("rel-2"), path("rel-3")]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 2)]);

    // 1. 8 CPU / 24 GiB skips `c3d-highcpu-8` (16 GiB) and picks `c3d-standard-8` (cost 8.0)
    //    over `n2d-standard-8` (cost 8.5) and `c3d-highcpu-16` (cost 12.0).
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-csp-1",
            kind: "check",
            repository: "repo-1",
            checkout: &checkout,
            command: blocking_command(&path("ent-1"), &path("rel-1"), None),
            gate_run_id: None,
        },
        &[("cpu", 8), ("memory", 24 * GIB)],
    );
    wait_for(|| path("ent-1").exists());
    assert_eq!(
        fs::read_to_string(records.join("check-csp-1")).unwrap(),
        "batch:c3d-standard-8\n"
    );
    let row1 = status(&state, "check-csp-1");
    assert_eq!(row1["pool"], "batch");
    assert_eq!(row1["placement_shape"], "c3d-standard-8");
    let snap1 = snapshot(&state).unwrap();
    assert_eq!(snap1["active"][0]["placement_shape"], "c3d-standard-8");
    assert_eq!(
        snap1["overflow_pools"][0]["allocations"],
        json!({
            "cpu": 8,
            "family:c3d:cpu": 8,
            "family:n2d:cpu": 0,
            "jobs": 1,
        })
    );

    // 2. 5 CPU / 24 GiB runs concurrently (no fake shared RAM cap across independent VMs)
    //    and deducts the shape's full 8 vCPUs from `cpu` and `family:c3d:cpu`.
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-csp-2",
            kind: "check",
            repository: "repo-2",
            checkout: &checkout,
            command: blocking_command(&path("ent-2"), &path("rel-2"), None),
            gate_run_id: None,
        },
        &[("cpu", 5), ("memory", 24 * GIB)],
    );
    wait_for(|| path("ent-2").exists());
    assert_eq!(
        fs::read_to_string(records.join("check-csp-2")).unwrap(),
        "batch:c3d-standard-8\n"
    );
    assert_eq!(
        snapshot(&state).unwrap()["overflow_pools"][0]["allocations"],
        json!({
            "cpu": 16,
            "family:c3d:cpu": 16,
            "family:n2d:cpu": 0,
            "jobs": 2,
        })
    );

    // 3. With `family:c3d:cpu` full (16/16), a third 8 CPU / 24 GiB job falls back to
    //    `n2d-standard-8` (`family:n2d:cpu`).
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-csp-3",
            kind: "check",
            repository: "repo-3",
            checkout: &checkout,
            command: blocking_command(&path("ent-3"), &path("rel-3"), None),
            gate_run_id: None,
        },
        &[("cpu", 8), ("memory", 24 * GIB)],
    );
    wait_for(|| path("ent-3").exists());
    assert_eq!(
        fs::read_to_string(records.join("check-csp-3")).unwrap(),
        "batch:n2d-standard-8\n"
    );
    assert_eq!(
        status(&state, "check-csp-3")["placement_shape"],
        "n2d-standard-8"
    );
    assert_eq!(
        snapshot(&state).unwrap()["overflow_pools"][0]["allocations"],
        json!({
            "cpu": 24,
            "family:c3d:cpu": 16,
            "family:n2d:cpu": 8,
            "jobs": 3,
        })
    );

    for rel in ["rel-1", "rel-2", "rel-3"] {
        fs::write(path(rel), "go").unwrap();
    }
    for id in ["check-csp-1", "check-csp-2", "check-csp-3"] {
        wait_status(&state, id, "passed");
    }
    let final_snap = snapshot(&state).unwrap();
    assert_eq!(
        final_snap["overflow_pools"][0]["allocations"],
        json!({
            "cpu": 0,
            "family:c3d:cpu": 0,
            "family:n2d:cpu": 0,
            "jobs": 0,
        })
    );
    assert_eq!(
        status(&state, "check-csp-3")["placement_shape"],
        "n2d-standard-8"
    );
    assert!(broker.terminate().success());
}

#[test]
fn csp_placement_charges_provisioned_shape_vcpus_against_budget_and_refuses_unsatisfiable_claims() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let temporary = TestDirectory::new("csp-budget-and-refusal");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let go = temporary.path().join("go");
    let attempts = temporary.path().join("attempts");
    let executor = write_reporting_executor(temporary.path(), &go, &attempts);

    write_overflow_config(
        &state,
        json!({
            "name": "budgeted-batch",
            "capacities": {
                "cpu": 16,
                "jobs": 4,
                "family:c3d:cpu": 16,
            },
            "shapes": [
                {
                    "name": "c3d-standard-8",
                    "supply": {"cpu": 8, "memory": 32 * GIB},
                    "consume": {"cpu": 8, "jobs": 1, "family:c3d:cpu": 8},
                    "cost": 8.0,
                },
                {
                    "name": "c3d-standard-16",
                    "supply": {"cpu": 16, "memory": 64 * GIB},
                    "consume": {"cpu": 16, "jobs": 1, "family:c3d:cpu": 16},
                    "cost": 16.0,
                },
            ],
            "executor": [executor.to_str().unwrap()],
            "wait_threshold": 0,
            "max_start_wait": 900,
            "max_runtime": 3600,
            "budget": {"cpu_hours_per_day": 15.0},
        }),
    );
    set_overflow_clock(&state, 0);
    let _releases = ReleaseFiles(vec![
        temporary.path().join("rel-first"),
        temporary.path().join("rel-second"),
    ]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 1)]);

    // 1. Statically unsatisfiable memory (> 64 GiB) is refused immediately.
    let too_much_ram = submit_in_worktree(
        &state,
        &Submission {
            run_id: "check-unsat-ram",
            kind: "check",
            repository: "repo-u1",
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        },
        &[("cpu", 4), ("memory", 128 * GIB)],
        &[("_AGCOORD_OVERFLOW", "1")],
        None,
    );
    assert!(!too_much_ram.status.success());
    let ram_err = String::from_utf8_lossy(&too_much_ram.stderr);
    assert!(ram_err.contains("broker-resource-unavailable"), "{ram_err}");
    assert!(ram_err.contains("memory="), "{ram_err}");

    // 2. 12 CPU / 48 GiB rounds up to `c3d-standard-16` (16 vCPUs * 4500 s = 20 CPU-h > 15 CPU-h),
    //    even though naive raw-claim `12 * 1.25 = 15.0` CPU-h would have fitted!
    let upsized_over_budget = submit_in_worktree(
        &state,
        &Submission {
            run_id: "check-unsat-budget",
            kind: "check",
            repository: "repo-u2",
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        },
        &[("cpu", 12), ("memory", 48 * GIB)],
        &[("_AGCOORD_OVERFLOW", "1")],
        None,
    );
    assert!(!upsized_over_budget.status.success());
    let budget_err = String::from_utf8_lossy(&upsized_over_budget.stderr);
    assert!(
        budget_err.contains("broker-resource-unavailable"),
        "{budget_err}"
    );
    assert!(budget_err.contains("c3d-standard-16"), "{budget_err}");
    assert!(budget_err.contains("20 CPU-hours"), "{budget_err}");

    // 3. A 5-CPU / 24-GiB claim places on `c3d-standard-8` and reserves 8 * (900 + 3600) =
    //    36,000 CPU-s (10.0 CPU-h), NOT 5 * 4500 = 22,500 CPU-s (6.25 CPU-h).
    let ent_first = temporary.path().join("ent-first");
    let rel_first = temporary.path().join("rel-first");
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-first",
            kind: "check",
            repository: "repo-b1",
            checkout: &checkout,
            command: blocking_command(&ent_first, &rel_first, None),
            gate_run_id: None,
        },
        &[("cpu", 5), ("memory", 24 * GIB)],
    );
    wait_for(|| line_count(&attempts) == 1);
    let snap_placed = snapshot(&state).unwrap();
    let reserved_hours = snap_placed["overflow_pools"][0]["budget"]["reserved_cpu_hours"]
        .as_f64()
        .unwrap();
    assert!((reserved_hours - 10.0).abs() < 1e-6, "{reserved_hours}");

    // Because 10.0 of 15.0 CPU-h are reserved, a second 5-CPU / 24-GiB job (needing another 10.0)
    // waits on `budget:budgeted-batch` (whereas naive 6.25 + 6.25 = 12.5 <= 15.0 would have placed it!).
    let ent_second = temporary.path().join("ent-second");
    let rel_second = temporary.path().join("rel-second");
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-second",
            kind: "check",
            repository: "repo-b2",
            checkout: &checkout,
            command: blocking_command(&ent_second, &rel_second, None),
            gate_run_id: None,
        },
        &[("cpu", 5), ("memory", 24 * GIB)],
    );
    complete_a_broker_pass(&state, &checkout, "budget-hold");
    let second_queued = status(&state, "check-second");
    assert_eq!(second_queued["status"], "queued");
    assert!(
        second_queued["blocked_by"]
            .as_array()
            .unwrap()
            .contains(&json!("budget:budgeted-batch")),
        "{second_queued}"
    );

    // Report `running` at +120 s: reservation lowers using 8 provisioned vCPUs.
    set_overflow_clock(&state, 120);
    fs::write(&go, "go").unwrap();
    wait_for(|| ent_first.exists());
    let stages = status(&state, "check-first")["overflow_stages"].clone();
    let started_after = seconds_between(
        stages["placed"].as_str().unwrap(),
        stages["running"].as_str().unwrap(),
    );
    let lowered_seconds = snapshot(&state).unwrap()["overflow_pools"][0]["budget"]["used_cpu_hours"]
        .as_f64()
        .unwrap() * 3600.0;
    assert!(
        (8.0 * (started_after + 3600.0) - 0.1..=8.0 * (started_after + 1.0 + 3600.0) + 0.1)
            .contains(&lowered_seconds),
        "{lowered_seconds} vs started_after={started_after}"
    );

    // Settle `check-first` at +1800 s: charges 8 * (~1801 s) = ~4.0 CPU-h, leaving ~11.0 CPU-h,
    // which immediately unblocks and places `check-second` (10.0 CPU-h reservation)!
    set_overflow_clock(&state, 1800);
    fs::write(&rel_first, "go").unwrap();
    wait_status(&state, "check-first", "passed");
    wait_for(|| ent_second.exists());
    assert_eq!(
        status(&state, "check-second")["placement_shape"],
        "c3d-standard-8"
    );
    fs::write(&rel_second, "go").unwrap();
    wait_status(&state, "check-second", "passed");
    assert!(broker.terminate().success());
}

#[test]
fn omitted_shapes_pass_host_placement_shape_and_strip_forged_caller_shape_on_local() {
    let temporary = TestDirectory::new("csp-host-compat");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let overflow_record = temporary.path().join("overflow-shape.txt");
    let local_record = temporary.path().join("local-shape.txt");
    let executor = temporary.path().join("compat-executor");
    fs::write(
        &executor,
        format!(
            "#!/bin/sh\n\
             printf '%s' \"$AGCOORD_PLACEMENT_SHAPE\" >'{record}'\n\
             while [ \"$1\" != -- ]; do shift; done\n\
             shift\n\
             exec \"$@\"\n",
            record = overflow_record.display(),
        ),
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();
    write_overflow_config(
        &state,
        json!({
            "name": "legacy-ssh",
            "capacities": {"jobs": 2, "cpu": 8},
            "max_claim": {"cpu": 4},
            "executor": [executor.to_str().unwrap()],
            "wait_threshold": 0,
            "max_runtime": 600,
        }),
    );
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 2)]);

    // Local run strips caller-supplied AGCOORD_PLACEMENT_SHAPE and keeps placement_shape null.
    assert_submitted(
        &Submission {
            run_id: "check-local-forged",
            kind: "check",
            repository: "repo-loc",
            checkout: &checkout,
            command: vec![],
            gate_run_id: None,
        },
        submit_in_worktree(
            &state,
            &Submission {
                run_id: "check-local-forged",
                kind: "check",
                repository: "repo-loc",
                checkout: &checkout,
                command: vec![
                    "/bin/sh".to_owned(),
                    "-c".to_owned(),
                    format!(
                        "printf '%s' \"${{AGCOORD_PLACEMENT_SHAPE:-unset}}\" >'{}'",
                        local_record.display()
                    ),
                ],
                gate_run_id: None,
            },
            &[("cpu", 1)],
            &[("AGCOORD_PLACEMENT_SHAPE", "forged-shape")],
            None,
        ),
    );
    let local_done = wait_status(&state, "check-local-forged", "passed");
    assert_eq!(local_done["pool"], Value::Null);
    assert_eq!(local_done["placement_shape"], Value::Null);
    assert_eq!(fs::read_to_string(&local_record).unwrap(), "unset");

    // Legacy pool without `shapes` synthesizes `"host"`, sets AGCOORD_PLACEMENT_SHAPE=host,
    // and exposes `"placement_shape": "host"`.
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-legacy-host",
            kind: "check",
            repository: "repo-ov",
            checkout: &checkout,
            command: vec!["/bin/true".to_owned()],
            gate_run_id: None,
        },
        &[("cpu", 4)],
    );
    let ov_done = wait_status(&state, "check-legacy-host", "passed");
    assert_eq!(ov_done["pool"], "legacy-ssh");
    assert_eq!(ov_done["placement_shape"], "host");
    assert_eq!(fs::read_to_string(&overflow_record).unwrap(), "host");
    assert!(broker.terminate().success());
}

/// A test-owned state directory whose overflow pools hold every job until it is released.
struct PoolFixture {
    temporary: TestDirectory,
    state: PathBuf,
    checkout: PathBuf,
}

impl PoolFixture {
    fn new(label: &str, reserve_after: Option<f64>, pools: Vec<Value>) -> Self {
        let temporary = TestDirectory::new(label);
        let state = temporary.path().join("state");
        let checkout = temporary.path().join("checkout");
        fs::create_dir(&checkout).unwrap();
        let executor = write_overflow_executor(temporary.path());
        let pools: Vec<Value> = pools
            .into_iter()
            .map(|mut pool| {
                pool["executor"] = json!([executor]);
                pool
            })
            .collect();
        let mut document = json!({"overflow_pools": pools});
        if let Some(seconds) = reserve_after {
            document["reserve_after"] = json!(seconds);
        }
        write_broker_config(&state, document);
        Self {
            temporary,
            state,
            checkout,
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.temporary.path().join(name)
    }

    fn releases(&self, runs: &[&str]) -> ReleaseFiles {
        ReleaseFiles(
            runs.iter()
                .map(|run| self.path(&format!("{run}-release")))
                .collect(),
        )
    }

    /// Submit a check of its own repository that runs only in `pools`, or anywhere.
    fn submit(&self, run_id: &str, cpu: u64, pools: Option<&str>) {
        let submission = Submission {
            run_id,
            kind: "check",
            repository: &format!("repo-{run_id}"),
            checkout: &self.checkout,
            command: blocking_command(
                &self.path(&format!("{run_id}-entered")),
                &self.path(&format!("{run_id}-release")),
                None,
            ),
            gate_run_id: None,
        };
        let mut environment = vec![("_AGCOORD_OVERFLOW", "1")];
        environment.extend(pools.map(|pools| ("_AGCOORD_RUNTIMES", pools)));
        assert_submitted(
            &submission,
            submit_in_worktree(
                &self.state,
                &submission,
                &[("cpu", cpu)],
                &environment,
                None,
            ),
        );
    }

    fn runs_in(&self, run_id: &str, pool: &str) {
        wait_for(|| self.path(&format!("{run_id}-entered")).exists());
        assert_eq!(status(&self.state, run_id)["pool"], pool);
    }

    fn release(&self, run_id: &str) {
        fs::write(self.path(&format!("{run_id}-release")), "go").unwrap();
        wait_status(&self.state, run_id, "passed");
    }

    fn cancel(&self, run_id: &str) {
        let output = Command::new(BROKER)
            .args(["cancel", "--state-dir", self.state.to_str().unwrap()])
            .args(["--run-id", run_id])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        wait_status(&self.state, run_id, "cancelled");
    }

    fn pass(&self, name: &str) {
        complete_a_broker_pass(&self.state, &self.checkout, name);
    }

    fn queued_row(&self, run_id: &str) -> Value {
        let shown = status(&self.state, run_id);
        assert_eq!(shown["status"], "queued", "{shown}");
        let listed = snapshot(&self.state).unwrap();
        let row = listed["queued"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["run_id"] == run_id)
            .unwrap();
        for field in ["blocked_by", "blocked_by_options", "reservation"] {
            assert_eq!(row[field], shown[field], "{field}");
        }
        shown
    }
}

fn host_pool(name: &str, cpu: u64, max_runtime: u64) -> Value {
    json!({
        "name": name,
        "capacities": {"cpu": cpu, "jobs": 8},
        "wait_threshold": 0,
        "max_start_wait": 60,
        "max_runtime": max_runtime,
    })
}

#[test]
fn a_promoted_row_reserves_one_draining_pool_and_later_rows_backfill_the_others() {
    let fixture = PoolFixture::new(
        "single-target-reservation",
        None,
        vec![host_pool("slow", 8, 7200), host_pool("fast", 8, 600)],
    );
    let _releases = fixture.releases(&["slow-1", "fast-1", "wide", "small-1", "small-2"]);
    let mut broker = RunningBroker::start(&fixture.state, &[("jobs", 2), ("cpu", 2)]);
    fixture.submit("slow-1", 4, Some("[\"slow\"]"));
    fixture.submit("fast-1", 4, Some("[\"fast\"]"));
    fixture.runs_in("slow-1", "slow");
    fixture.runs_in("fast-1", "fast");

    // Both pools lack four CPUs for the wide row.  It has only just been queued, so it holds
    // nothing until an operator promotes it.
    fixture.submit("wide", 8, None);
    fixture.pass("before-promotion");
    let wide = fixture.queued_row("wide");
    assert_eq!(wide["reservation"], Value::Null);
    assert_eq!(
        wide["blocked_by_options"],
        json!([
            {"pool": "slow", "shape": "host", "missing": ["cpu"]},
            {"pool": "fast", "shape": "host", "missing": ["cpu"]},
        ])
    );
    promote(&fixture.state, "wide");
    // `fast` ends its running job within 660 seconds, `slow` only within 7260.
    let pinned = json!({"pool": "fast", "shape": "host"});
    wait_for(|| status(&fixture.state, "wide")["reservation"] == pinned);

    // A small row that may use only the reserved pool waits, although four CPUs are free.
    fixture.submit("small-1", 4, Some("[\"fast\"]"));
    fixture.pass("held");
    let held = fixture.queued_row("small-1");
    assert_eq!(
        held["blocked_by"],
        json!(["runtime:local", "resource:cpu", "reservation:fast:wide"])
    );
    assert_eq!(
        held["blocked_by_options"],
        json!([{"pool": "fast", "shape": "host", "missing": ["reservation:wide"]}])
    );
    assert_eq!(held["reservation"], Value::Null);
    // The other pool, which the wide row could use as well, stays open to later rows, and so
    // does this machine, where the pass above ran.
    fixture.submit("small-2", 4, None);
    fixture.runs_in("small-2", "slow");
    assert_eq!(fixture.queued_row("wide")["reservation"], pinned);

    // What drains goes to the wide row, and the row it held back goes after it.
    fixture.release("fast-1");
    fixture.runs_in("wide", "fast");
    fixture.pass("after-start");
    assert_eq!(
        fixture.queued_row("small-1")["blocked_by_options"],
        json!([{"pool": "fast", "shape": "host", "missing": ["cpu"]}])
    );
    let running = status(&fixture.state, "wide");
    assert_eq!(running["reservation"], Value::Null);
    assert_eq!(running["blocked_by_options"], json!([]));
    fixture.release("wide");
    fixture.runs_in("small-1", "fast");
    for run_id in ["small-1", "small-2", "slow-1"] {
        fixture.release(run_id);
    }
    assert!(broker.terminate().success());
}

#[test]
fn a_row_reserves_only_after_reserve_after_and_cancelling_it_frees_the_pool() {
    for reserve_after in [None, Some(1.0)] {
        let fixture = PoolFixture::new(
            &format!("reserve-after-{}", reserve_after.is_some()),
            reserve_after,
            vec![host_pool("cloud", 8, 600)],
        );
        let _releases = fixture.releases(&["first", "wide", "small-1", "small-2"]);
        let mut broker = RunningBroker::start(&fixture.state, &[("jobs", 2), ("cpu", 2)]);
        fixture.submit("first", 4, None);
        fixture.runs_in("first", "cloud");
        fixture.submit("wide", 8, None);
        if reserve_after.is_some() {
            wait_for(|| {
                status(&fixture.state, "wide")["reservation"]
                    == json!({"pool": "cloud", "shape": "host"})
            });
        }
        fixture.submit("small-1", 4, None);
        if reserve_after.is_none() {
            // By default a row holds nothing back for its first 900 seconds.
            fixture.runs_in("small-1", "cloud");
            assert_eq!(fixture.queued_row("wide")["reservation"], Value::Null);
        } else {
            fixture.pass("aged");
            assert_eq!(
                fixture.queued_row("small-1")["blocked_by"],
                json!(["resource:cpu", "reservation:cloud:wide"])
            );
            // Only the oldest aged row holds a reservation.
            thread::sleep(Duration::from_millis(1100));
            fixture.pass("both-aged");
            assert_eq!(fixture.queued_row("small-1")["reservation"], Value::Null);
            fixture.cancel("wide");
            fixture.runs_in("small-1", "cloud");
        }
        if reserve_after.is_none() {
            fixture.cancel("wide");
        }
        fixture.release("first");
        fixture.release("small-1");
        assert!(broker.terminate().success());
    }
}

#[test]
fn a_reservation_leaves_other_shapes_and_the_unneeded_budget_of_its_pool_open() {
    let shape = |family: &str, cpu: u64, cost: f64| {
        json!({
            "name": format!("{family}-{cpu}"),
            "supply": {"cpu": cpu},
            "consume": {"cpu": cpu, "jobs": 1, format!("family:{family}:cpu"): cpu},
            "cost": cost,
        })
    };
    // Each vCPU reserves 60 + 3540 = 3600 seconds, one CPU-hour.
    let fixture = PoolFixture::new(
        "reservation-shapes",
        Some(0.0),
        vec![json!({
            "name": "batch",
            "capacities": {
                "cpu": 32, "jobs": 8, "family:c3d:cpu": 16, "family:n2d:cpu": 8,
            },
            "shapes": [
                shape("c3d", 16, 16.0), shape("c3d", 4, 4.0), shape("n2d", 4, 4.5),
            ],
            "wait_threshold": 0,
            "max_start_wait": 60,
            "max_runtime": 3540,
            "budget": {"cpu_hours_per_day": 26.0},
        })],
    );
    let _releases = fixture.releases(&["first", "wide", "small-1", "small-2"]);
    let mut broker = RunningBroker::start(&fixture.state, &[("jobs", 2), ("cpu", 2)]);
    fixture.submit("first", 4, None);
    fixture.runs_in("first", "batch");
    assert_eq!(status(&fixture.state, "first")["placement_shape"], "c3d-4");
    // 4 + 16 vCPUs exceed the family's 16.
    fixture.submit("wide", 16, None);
    wait_for(|| {
        status(&fixture.state, "wide")["reservation"] == json!({"pool": "batch", "shape": "c3d-16"})
    });
    assert_eq!(
        fixture.queued_row("wide")["blocked_by_options"],
        json!([{"pool": "batch", "shape": "c3d-16", "missing": ["family:c3d:cpu"]}])
    );
    // The cheaper c3d-4 has free vCPUs but they are reserved, so the row takes n2d-4.
    fixture.submit("small-1", 4, None);
    fixture.runs_in("small-1", "batch");
    assert_eq!(
        status(&fixture.state, "small-1")["placement_shape"],
        "n2d-4"
    );
    // Eight of 26 CPU-hours are used and 16 reserved, so another four would leave the wide
    // row short of budget, although n2d has four vCPUs left.
    fixture.submit("small-2", 4, None);
    fixture.pass("budget");
    let held = fixture.queued_row("small-2");
    assert_eq!(
        held["blocked_by"],
        json!(["resource:cpu", "reservation:batch:wide"])
    );
    assert_eq!(
        held["blocked_by_options"],
        json!([{"pool": "batch", "shape": "c3d-4", "missing": ["reservation:wide"]}])
    );
    fixture.release("first");
    fixture.runs_in("wide", "batch");
    for run_id in ["wide", "small-1"] {
        fixture.release(run_id);
    }
    fixture.runs_in("small-2", "batch");
    fixture.release("small-2");
    assert!(broker.terminate().success());
}

#[test]
fn blocked_by_options_name_the_closest_shape_of_every_runtime_that_could_run_a_row() {
    let gated = |name: &str, cpu: u64, wait_threshold: u64| {
        let mut pool = host_pool(name, cpu, 600);
        pool["wait_threshold"] = json!(wait_threshold);
        pool
    };
    let mut families = host_pool("families", 24, 600);
    families["capacities"]["family:a:cpu"] = json!(4);
    families["capacities"]["family:b:cpu"] = json!(4);
    let shape = |family: &str, extra: u64, cost: f64| {
        json!({
            "name": family,
            "supply": {"cpu": 4},
            "consume": {"cpu": 4 + extra, "jobs": 1, format!("family:{family}:cpu"): 4},
            "cost": cost,
        })
    };
    // After one job on `a`, that shape lacks its family; after one on `b` too, `b` lacks its
    // family and 20 more CPUs of the 24.
    families["shapes"] = json!([shape("a", 0, 1.0), shape("b", 16, 2.0)]);
    let fixture = PoolFixture::new(
        "dnf-options",
        None,
        vec![families, gated("later", 4, 3600), gated("tiny", 3, 0)],
    );
    let _releases = fixture.releases(&["held", "on-a", "on-b", "waiting"]);
    let mut broker = RunningBroker::start(&fixture.state, &[("jobs", 4), ("cpu", 4)]);
    submit_check(
        &fixture.state,
        &fixture.checkout,
        "held",
        "repo-held",
        blocking_command(
            &fixture.path("held-entered"),
            &fixture.path("held-release"),
            None,
        ),
        &[("cpu", 3)],
    );
    wait_for(|| fixture.path("held-entered").exists());
    for run_id in ["on-a", "on-b"] {
        fixture.submit(run_id, 4, Some("[\"families\"]"));
        fixture.runs_in(run_id, "families");
    }
    fixture.submit("waiting", 4, None);
    fixture.pass("options");
    let row = fixture.queued_row("waiting");
    // The flat summary for earlier readers is unchanged; `tiny` can never run the row.
    assert_eq!(row["blocked_by"], json!(["resource:cpu"]));
    assert_eq!(
        row["blocked_by_options"],
        json!([
            {"pool": "local", "shape": "host", "missing": ["cpu"]},
            {"pool": "families", "shape": "a", "missing": ["cpu", "family:a:cpu"]},
            {"pool": "later", "shape": "host", "missing": ["wait-threshold"]},
        ])
    );
    for run_id in ["on-a", "waiting", "on-b", "held"] {
        fixture.release(run_id);
    }
    assert!(broker.terminate().success());
}

#[test]
fn csp_placement_reconciles_fallback_shape_buckets_and_budget_on_stage_report() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let temporary = TestDirectory::new("csp-fallback-reconcile");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let submitted_gate = temporary.path().join("submitted-gate");
    let running_gate = temporary.path().join("running-gate");
    let executor = temporary.path().join("fallback-executor");
    fs::write(
        &executor,
        format!(
            "#!/bin/sh\n\
             set -eu\n\
             token=$(sed 's/.*) //' /proc/$$/stat | cut -d' ' -f20)\n\
             report() {{ '{broker}' overflow-stage --state-dir \"$AGCOORD_STATE_DIR\" \
                 --run-id \"$AGCOORD_RUN_ID\" --owner-pid $$ --owner-start-token \"$token\" \"$@\" >/dev/null; }}\n\
             report --stage image-pushed\n\
             while [ ! -e '{submitted_gate}' ]; do {test_alive} || exit 123; sleep 0.02; done\n\
             # Simulate stockout on primary `c3d-standard-8` and fallback launch on `n2d-standard-16`.\n\
             report --stage submitted --shape n2d-standard-16\n\
             while [ ! -e '{running_gate}' ]; do {test_alive} || exit 123; sleep 0.02; done\n\
             report --stage running\n\
             while [ \"$1\" != -- ]; do shift; done\n\
             shift\n\
             exec \"$@\"\n",
            broker = BROKER,
            submitted_gate = submitted_gate.display(),
            running_gate = running_gate.display(),
            test_alive = shell_test_alive(),
        ),
    )
    .unwrap();
    fs::set_permissions(&executor, fs::Permissions::from_mode(0o755)).unwrap();

    write_overflow_config(
        &state,
        json!({
            "name": "batch",
            "capacities": {
                "cpu": 32,
                "jobs": 4,
                "family:c3d:cpu": 16,
                "family:n2d:cpu": 16,
            },
            "shapes": [
                {
                    "name": "c3d-standard-8",
                    "supply": {"cpu": 8, "memory": 32 * GIB},
                    "consume": {"cpu": 8, "jobs": 1, "family:c3d:cpu": 8},
                    "cost": 8.0,
                },
                {
                    "name": "n2d-standard-8",
                    "supply": {"cpu": 8, "memory": 32 * GIB},
                    "consume": {"cpu": 8, "jobs": 1, "family:n2d:cpu": 8},
                    "cost": 8.5,
                },
                {
                    "name": "n2d-standard-16",
                    "supply": {"cpu": 16, "memory": 64 * GIB},
                    "consume": {"cpu": 16, "jobs": 1, "family:n2d:cpu": 16},
                    "cost": 17.0,
                },
            ],
            "executor": [executor.to_str().unwrap()],
            "wait_threshold": 0,
            "max_start_wait": 900,
            "max_runtime": 3600,
            "budget": {"cpu_hours_per_day": 30.0},
        }),
    );
    set_overflow_clock(&state, 0);
    let ent = temporary.path().join("ent");
    let rel = temporary.path().join("rel");
    let _releases = ReleaseFiles(vec![rel.clone()]);
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 1)]);

    // 1. Broker initially selects `c3d-standard-8` (8 vCPUs -> 10.0 CPU-h reserved, `family:c3d:cpu = 8`).
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "check-reconcile",
            kind: "check",
            repository: "repo-rec",
            checkout: &checkout,
            command: blocking_command(&ent, &rel, None),
            gate_run_id: None,
        },
        &[("cpu", 5), ("memory", 24 * GIB)],
    );
    wait_for(|| status(&state, "check-reconcile")["overflow_stages"]["image_pushed"].is_string());
    let snap_before = snapshot(&state).unwrap();
    assert_eq!(
        snap_before["active"][0]["placement_shape"],
        "c3d-standard-8"
    );
    assert_eq!(
        snap_before["overflow_pools"][0]["allocations"],
        json!({
            "cpu": 8,
            "family:c3d:cpu": 8,
            "family:n2d:cpu": 0,
            "jobs": 1,
        })
    );
    assert!(
        (snap_before["overflow_pools"][0]["budget"]["reserved_cpu_hours"]
            .as_f64()
            .unwrap()
            - 10.0)
            .abs()
            < 1e-6
    );

    // 2. Executor reports fallback launch on `n2d-standard-16`: broker frees `family:c3d:cpu`,
    //    deducts `family:n2d:cpu = 16` and `cpu = 16`, updates `placement_shape`, and raises
    //    budget reservation to 16 * 4500 s = 20.0 CPU-hours.
    fs::write(&submitted_gate, "go").unwrap();
    wait_for(|| status(&state, "check-reconcile")["overflow_stages"]["submitted"].is_string());
    let snap_after_fb = snapshot(&state).unwrap();
    assert_eq!(
        snap_after_fb["active"][0]["placement_shape"],
        "n2d-standard-16"
    );
    assert_eq!(
        snap_after_fb["overflow_pools"][0]["allocations"],
        json!({
            "cpu": 16,
            "family:c3d:cpu": 0,
            "family:n2d:cpu": 16,
            "jobs": 1,
        })
    );
    assert!(
        (snap_after_fb["overflow_pools"][0]["budget"]["reserved_cpu_hours"]
            .as_f64()
            .unwrap()
            - 20.0)
            .abs()
            < 1e-6
    );

    // 3. Running at +120 s and settling at +1800 s charge 16 vCPUs (~8.0 CPU-h), not 8 or 5.
    set_overflow_clock(&state, 120);
    fs::write(&running_gate, "go").unwrap();
    wait_for(|| ent.exists());
    set_overflow_clock(&state, 1800);
    fs::write(&rel, "go").unwrap();
    let done = wait_status(&state, "check-reconcile", "passed");
    assert_eq!(done["placement_shape"], "n2d-standard-16");
    let final_snap = snapshot(&state).unwrap();
    let settled_hours = final_snap["overflow_pools"][0]["budget"]["used_cpu_hours"]
        .as_f64()
        .unwrap();
    assert!(
        (16.0 * 1800.0 / 3600.0 - 0.1..=16.0 * 1810.0 / 3600.0 + 0.1).contains(&settled_hours),
        "expected ~8.0 CPU-h for 16 vCPUs over 1800 s, got {settled_hours}"
    );
    assert!(broker.terminate().success());
}

fn set_allocation_history_clock(state: &Path, at: i64) {
    let temporary = state.join("test-allocation-history-clock.next");
    fs::write(&temporary, at.to_string()).unwrap();
    fs::rename(temporary, state.join("test-allocation-history-clock")).unwrap();
}

fn allocation_history(state: &Path, seconds: &str) -> Value {
    json_output(&[
        "allocation-history",
        "--state-dir",
        state_argument(state),
        "--seconds",
        seconds,
    ])
}

fn wait_for_allocation_sample(state: &Path, at: i64) {
    // Observe storage directly: no API, TUI, or reader can be responsible for the write.
    wait_for(|| {
        Connection::open(state.join("queue.sqlite3"))
            .unwrap()
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM allocation_history WHERE captured_at = ?1)",
                [at],
                |row| row.get::<_, bool>(0),
            )
            .unwrap()
    });
}

#[test]
fn allocation_history_records_without_clients_and_survives_restart_and_upgrade() {
    let temporary = TestDirectory::new("allocation-history-restart");
    let state = temporary.path().join("state");
    fs::create_dir(&state).unwrap();
    set_allocation_history_clock(&state, 1_800_000_000);
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 8)]);
    wait_for_allocation_sample(&state, 1_800_000_000);
    set_allocation_history_clock(&state, 1_800_000_001);
    wait_for_allocation_sample(&state, 1_800_000_001);
    assert!(broker.terminate().success());

    let first = allocation_history(&state, "900");
    assert_eq!(first["samples"].as_array().unwrap().len(), 2);
    assert_eq!(
        first["samples"][0]["runtimes"]["local"]["allocations"]["cpu"],
        0
    );
    let connection = Connection::open(state.join("queue.sqlite3")).unwrap();
    let version: i64 = connection
        .query_row("PRAGMA data_version", [], |row| row.get(0))
        .unwrap();
    assert_eq!(allocation_history(&state, "900"), first);
    assert_eq!(
        connection
            .query_row("PRAGMA data_version", [], |row| row.get::<_, i64>(0))
            .unwrap(),
        version
    );
    assert!(
        !state.join("broker.sock").exists(),
        "reading must not start the owner"
    );

    // A minute with no owner is a gap, not sixty fabricated zero observations.
    set_allocation_history_clock(&state, 1_800_000_061);
    let mut replacement = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 16)]);
    wait_for_allocation_sample(&state, 1_800_000_061);
    assert!(replacement.terminate().success());
    let restarted = allocation_history(&state, "900");
    let samples = restarted["samples"].as_array().unwrap();
    assert_eq!(samples.len(), 3);
    assert_eq!(samples[0]["runtimes"]["local"]["capacities"]["cpu"], 8);
    assert_eq!(samples[2]["runtimes"]["local"]["capacities"]["cpu"], 16);

    // Earlier protocol-5 installations have no history table. Reads remain read-only;
    // only starting the upgraded serving owner initializes this optional table.
    connection
        .execute_batch("DROP TABLE allocation_history")
        .unwrap();
    let old = allocation_history(&state, "300");
    assert_eq!(old["state"], "not-recorded");
    assert_eq!(old["samples"], json!([]));
    assert_eq!(
        connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name = 'allocation_history'",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
    let mut upgraded = RunningBroker::start(&state, &[("jobs", 2)]);
    wait_for_allocation_sample(&state, 1_800_000_061);
    assert!(upgraded.terminate().success());
    assert_eq!(allocation_history(&state, "300")["state"], "recorded");
}

#[test]
fn allocation_history_records_local_and_overflow_allocations_and_returns_to_zero() {
    let temporary = TestDirectory::new("allocation-history-pools");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&checkout).unwrap();
    let executor = write_overflow_executor(temporary.path());
    write_overflow_config(
        &state,
        json!({
            "name": "cloud", "capacities": {"jobs": 2, "cpu": 8},
            "executor": [executor], "wait_threshold": 0, "max_runtime": 3600,
        }),
    );
    set_allocation_history_clock(&state, 1_800_000_000);
    let mut broker = RunningBroker::start(&state, &[("jobs", 2), ("cpu", 2)]);
    wait_for_allocation_sample(&state, 1_800_000_000);
    let local_entered = temporary.path().join("local-entered");
    let local_release = temporary.path().join("local-release");
    let pool_entered = temporary.path().join("pool-entered");
    let pool_release = temporary.path().join("pool-release");
    let _releases = ReleaseFiles(vec![local_release.clone(), pool_release.clone()]);
    submit_ok_in_worktree(
        &state,
        &Submission {
            run_id: "history-local",
            kind: "check",
            repository: "local-repo",
            checkout: &checkout,
            command: blocking_command(&local_entered, &local_release, None),
            gate_run_id: None,
        },
        &[("cpu", 2)],
        None,
    );
    submit_overflow_ok(
        &state,
        &Submission {
            run_id: "history-pool",
            kind: "check",
            repository: "pool-repo",
            checkout: &checkout,
            command: blocking_command(&pool_entered, &pool_release, None),
            gate_run_id: None,
        },
        &[("cpu", 3)],
    );
    wait_for(|| local_entered.exists() && pool_entered.exists());
    set_allocation_history_clock(&state, 1_800_000_001);
    wait_for_allocation_sample(&state, 1_800_000_001);
    fs::write(&local_release, "release").unwrap();
    fs::write(&pool_release, "release").unwrap();
    wait_status(&state, "history-local", "passed");
    wait_status(&state, "history-pool", "passed");
    set_allocation_history_clock(&state, 1_800_000_002);
    wait_for_allocation_sample(&state, 1_800_000_002);
    assert!(broker.terminate().success());
    let history = allocation_history(&state, "300");
    let samples = history["samples"].as_array().unwrap();
    assert_eq!(samples.len(), 3);
    assert_eq!(
        samples[1]["runtimes"]["local"]["allocations"],
        json!({"jobs": 1, "cpu": 2})
    );
    assert_eq!(
        samples[1]["runtimes"]["cloud"]["allocations"],
        json!({"jobs": 1, "cpu": 3})
    );
    assert_eq!(
        samples[1]["runtimes"]["cloud"]["capacities"],
        json!({"jobs": 2, "cpu": 8})
    );
    for runtime in ["local", "cloud"] {
        assert_eq!(
            samples[2]["runtimes"][runtime]["allocations"],
            json!({"jobs": 0, "cpu": 0})
        );
    }
}

#[test]
fn allocation_history_retention_is_bounded_by_age_and_count_and_clock_regression() {
    let temporary = TestDirectory::new("allocation-history-retention");
    let state = temporary.path().join("state");
    fs::create_dir(&state).unwrap();
    set_allocation_history_clock(&state, 1_800_000_000);
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    wait_for_allocation_sample(&state, 1_800_000_000);
    assert!(broker.terminate().success());
    let connection = Connection::open(state.join("queue.sqlite3")).unwrap();
    // Seed retained rows from rapid owner restarts at one timestamp; the next owner must
    // prune even though none is old enough for age-based eviction.
    connection.execute("INSERT INTO allocation_history(captured_at, runtimes_json) SELECT captured_at, runtimes_json FROM allocation_history", []).unwrap();
    for _ in 0..9 {
        connection.execute("INSERT INTO allocation_history(captured_at, runtimes_json) SELECT captured_at, runtimes_json FROM allocation_history", []).unwrap();
    }
    let mut replacement = RunningBroker::start(&state, &[("jobs", 1)]);
    wait_for(|| {
        connection
            .query_row("SELECT COUNT(*) FROM allocation_history", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
            == 900
    });
    set_allocation_history_clock(&state, 1_800_000_901);
    wait_for_allocation_sample(&state, 1_800_000_901);
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM allocation_history", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    set_allocation_history_clock(&state, 1_800_000_800);
    wait_for_allocation_sample(&state, 1_800_000_800);
    assert_eq!(
        connection
            .query_row("SELECT COUNT(*) FROM allocation_history", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert!(replacement.terminate().success());
    let invalid = run(&[
        "allocation-history",
        "--state-dir",
        state_argument(&state),
        "--seconds",
        "901",
    ]);
    assert!(!invalid.status.success());
}

#[test]
fn allocation_history_failures_park_only_recording_and_recover_without_stopping_jobs() {
    let temporary = TestDirectory::new("allocation-history-incident");
    let state = temporary.path().join("state");
    let checkout = temporary.path().join("checkout");
    fs::create_dir(&state).unwrap();
    fs::create_dir(&checkout).unwrap();
    set_allocation_history_clock(&state, 1_800_000_000);
    let mut broker = RunningBroker::start(&state, &[("jobs", 1)]);
    wait_for_allocation_sample(&state, 1_800_000_000);
    let connection = Connection::open(state.join("queue.sqlite3")).unwrap();
    connection.execute_batch("CREATE TRIGGER deny_history BEFORE INSERT ON allocation_history BEGIN SELECT RAISE(FAIL, 'test recorder storage failure'); END;").unwrap();
    for at in 1_800_000_001..=1_800_000_003 {
        set_allocation_history_clock(&state, at);
        wait_for(|| {
            fs::read_to_string(state.join("allocation-history-incident.json"))
                .ok()
                .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
                .is_some_and(|incident| incident["failed_at"] == at)
        });
    }
    let incident = allocation_history(&state, "300");
    assert_eq!(incident["incident"]["state"], "parked");
    assert_eq!(incident["samples"].as_array().unwrap().len(), 1);
    let ran = temporary.path().join("ran-while-recording-parked");
    submit_check(
        &state,
        &checkout,
        "history-keeps-scheduling",
        "repo",
        touch_command(&ran),
        &[],
    );
    wait_status(&state, "history-keeps-scheduling", "passed");
    assert!(ran.exists());
    connection
        .execute_batch("DROP TRIGGER deny_history")
        .unwrap();
    set_allocation_history_clock(&state, 1_800_000_063);
    wait_for_allocation_sample(&state, 1_800_000_063);
    wait_for(|| !state.join("allocation-history-incident.json").exists());
    assert_eq!(allocation_history(&state, "300")["incident"], Value::Null);
    assert!(broker.terminate().success());
}
