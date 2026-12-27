use crate::error::{AppError, Result};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

pub const MAINTENANCE_IMPLEMENTATION: &str = "rust-native-maintenance";
pub const OWNER_LOCK_RETRY: Duration = Duration::from_millis(250);
const OWNER_LOCK_RETRY_POLL: Duration = Duration::from_millis(5);

pub struct OwnerLock {
    file: File,
    state_dir: PathBuf,
}

impl OwnerLock {
    pub fn acquire(state_dir: &Path) -> Result<Self> {
        Self::acquire_with_retry(state_dir, Duration::ZERO, None)
    }

    /// A broker supplies its starting identity, published before the guard is returned.
    /// Maintenance callers acquire only the lock and publish no broker identity.
    pub fn acquire_with_retry(
        state_dir: &Path,
        retry_for: Duration,
        starting_metadata: Option<&str>,
    ) -> Result<Self> {
        let path = state_dir.join("broker.lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&path)
            .map_err(|error| {
                AppError::new(
                    "broker-owner-lock-unavailable",
                    format!("cannot open broker ownership file: {error}"),
                )
            })?;
        file.set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(|error| {
                AppError::new(
                    "broker-owner-lock-unavailable",
                    format!("cannot protect broker ownership file: {error}"),
                )
            })?;
        let deadline = Instant::now() + retry_for;
        loop {
            // SAFETY: flock receives a live descriptor owned by `file`; the descriptor remains
            // open for the lifetime of this guard and no pointer crosses the FFI boundary.
            let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
            if result == 0 {
                break;
            }
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::EWOULDBLOCK) {
                if Instant::now() < deadline {
                    thread::sleep(OWNER_LOCK_RETRY_POLL);
                    continue;
                }
                return Err(AppError::new(
                    "broker-already-owned",
                    "another native or Python broker already owns this state directory",
                ));
            }
            return Err(AppError::new(
                "broker-owner-lock-unavailable",
                format!("cannot lock broker ownership file: {error}"),
            ));
        }
        let mut owner = Self {
            file,
            state_dir: state_dir.to_owned(),
        };
        if let Some(metadata) = starting_metadata {
            owner.publish(metadata)?;
        }
        Ok(owner)
    }

    pub fn publish(&mut self, metadata: &str) -> Result<()> {
        publish_owner_record(&self.state_dir, metadata)
    }
}

/// Keep the exclusion inode stable. Readers open only a complete, atomically replaced record.
pub fn publish_owner_record(state_dir: &Path, metadata: &str) -> Result<()> {
    static SERIAL: AtomicU64 = AtomicU64::new(0);
    let temporary = state_dir.join(format!(
        ".broker.owner-{}-{}-{}.tmp",
        std::process::id(),
        process_start_token(std::process::id()).unwrap_or_default(),
        SERIAL.fetch_add(1, Ordering::Relaxed),
    ));
    let result = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        let owner = fs::metadata(state_dir)?;
        let created = file.metadata()?;
        if created.uid() != owner.uid() || created.gid() != owner.gid() {
            // SAFETY: this is the newly created private temporary record. A root
            // maintenance holder publishes it for the unprivileged spool owner.
            if unsafe { libc::fchown(file.as_raw_fd(), owner.uid(), owner.gid()) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
        }
        file.write_all(metadata.as_bytes())?;
        file.sync_all()?;
        fs::rename(&temporary, state_dir.join("broker.owner"))?;
        File::open(state_dir)?.sync_all()
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result.map_err(|error| {
        AppError::new(
            "broker-owner-metadata-failed",
            format!("cannot publish broker ownership metadata: {error}"),
        )
    })
}

impl Drop for OwnerLock {
    fn drop(&mut self) {
        // SAFETY: the descriptor is valid until `self.file` is dropped immediately after
        // this method. Unlock failure cannot be recovered during destruction.
        let _ = unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_UN) };
    }
}

enum OwnerObservation {
    Ready(Option<BTreeMap<String, String>>),
    Handoff(AppError),
}

pub fn live_owner_metadata(state_dir: &Path) -> Result<Option<BTreeMap<String, String>>> {
    let deadline = Instant::now() + OWNER_LOCK_RETRY;
    loop {
        match observe_live_owner_metadata(state_dir)? {
            OwnerObservation::Ready(fields) => return Ok(fields),
            OwnerObservation::Handoff(error) => {
                if Instant::now() >= deadline {
                    return Err(error);
                }
                thread::sleep(OWNER_LOCK_RETRY_POLL);
            }
        }
    }
}

fn observe_live_owner_metadata(state_dir: &Path) -> Result<OwnerObservation> {
    let path = state_dir.join("broker.lock");
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(OwnerObservation::Ready(None));
        }
        Err(error) => {
            return Err(AppError::new(
                "broker-owner-lock-unavailable",
                format!("cannot read broker ownership file: {error}"),
            ));
        }
    };
    // SAFETY: flock receives a live descriptor; shared probes never exclude concurrent
    // read-only observers while still detecting any exclusive owner on `broker.lock`.
    let result = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) };
    if result == 0 {
        // SAFETY: see the acquisition above; this releases only the shared probe lock.
        let _ = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
        return Ok(OwnerObservation::Ready(None));
    }
    let error = std::io::Error::last_os_error();
    if error.raw_os_error() != Some(libc::EWOULDBLOCK) {
        return Err(AppError::new(
            "broker-owner-lock-unavailable",
            format!("cannot probe broker ownership file: {error}"),
        ));
    }
    let mut record = match File::open(state_dir.join("broker.owner")) {
        Ok(record) => record,
        Err(error) => {
            let refusal = AppError::new(
                "broker-owner-metadata-invalid",
                format!(
                    "live owner has no readable current-format record: {error}; drain legacy brokers with their matching client before upgrading"
                ),
            );
            return if error.kind() == std::io::ErrorKind::NotFound {
                Ok(OwnerObservation::Handoff(refusal))
            } else {
                Err(refusal)
            };
        }
    };
    let mut metadata = String::new();
    record.read_to_string(&mut metadata).map_err(|error| {
        AppError::new(
            "broker-owner-metadata-invalid",
            format!("cannot read live broker ownership metadata: {error}"),
        )
    })?;
    if metadata.len() > 1024 * 1024 {
        return Err(AppError::new(
            "broker-owner-metadata-invalid",
            "live broker ownership metadata is oversized",
        ));
    }
    let mut fields = BTreeMap::new();
    for line in metadata.lines() {
        let (key, value) = line.split_once('=').ok_or_else(|| {
            AppError::new(
                "broker-owner-metadata-invalid",
                "live owner metadata contains an invalid line",
            )
        })?;
        if fields.insert(key.to_owned(), value.to_owned()).is_some() {
            return Err(AppError::new(
                "broker-owner-metadata-invalid",
                "live owner metadata contains a duplicate key",
            ));
        }
    }
    let pid = fields
        .get("pid")
        .and_then(|value| value.parse::<u32>().ok())
        .filter(|pid| *pid > 0)
        .ok_or_else(|| {
            AppError::new("broker-owner-metadata-invalid", "live owner PID is invalid")
        })?;
    let expected_token = fields
        .get("process_start_token")
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            AppError::new(
                "broker-owner-metadata-invalid",
                "live owner process token is missing",
            )
        })?;
    if !fields.contains_key("phase") {
        return Err(AppError::new(
            "broker-owner-metadata-invalid",
            "live owner phase is missing",
        ));
    }
    // Never attribute an earlier process's complete record to a new lock holder. Between
    // exclusive `flock` acquisition and atomic `broker.owner` rename (or while an exiting
    // holder's kernel descriptor table is closing), the previous record remains on disk briefly.
    let Some(token) = process_start_token(pid) else {
        return Ok(OwnerObservation::Handoff(AppError::new(
            "broker-owner-metadata-invalid",
            "owner lock record has no live process; retry ownership inspection",
        )));
    };
    if !same_process(pid, &token) || expected_token != &token {
        return Ok(OwnerObservation::Handoff(AppError::new(
            "broker-owner-metadata-invalid",
            "owner lock record belongs to an earlier process; retry ownership inspection",
        )));
    }
    if fields.get("implementation").map(String::as_str) == Some(MAINTENANCE_IMPLEMENTATION) {
        if fields.get("phase").map(String::as_str) != Some("maintenance")
            || !fields.contains_key("process_start_token")
        {
            return Err(AppError::new(
                "broker-owner-metadata-invalid",
                "maintenance owner identity is incomplete",
            ));
        }
        // The flock still excludes brokers, but no broker supervises runs under this holder.
        return Ok(OwnerObservation::Ready(None));
    }
    Ok(OwnerObservation::Ready(Some(fields)))
}

pub fn prepare_private_directory(path: &Path) -> Result<()> {
    if !path.exists() {
        fs::create_dir_all(path).map_err(|error| {
            AppError::new(
                "broker-state-invalid",
                format!("cannot create state directory: {error}"),
            )
        })?;
    }
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        AppError::new(
            "broker-state-invalid",
            format!("cannot inspect state directory: {error}"),
        )
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(AppError::new(
            "broker-state-invalid",
            "state path must be a real directory",
        ));
    }
    // SAFETY: geteuid takes no arguments and has no preconditions.
    if metadata.uid() != unsafe { libc::geteuid() } {
        return Err(AppError::new(
            "broker-state-invalid",
            "state directory belongs to another user",
        ));
    }
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).map_err(|error| {
        AppError::new(
            "broker-state-invalid",
            format!("cannot protect state directory: {error}"),
        )
    })
}

fn process_identity(pid: u32) -> Option<(String, u32, u32, String)> {
    let raw = fs::read(format!("/proc/{pid}/stat")).ok()?;
    let stat = String::from_utf8_lossy(&raw);
    let closing = stat.rfind(')')?;
    let fields: Vec<_> = stat.get(closing + 2..)?.split_whitespace().collect();
    Some((
        fields.first()?.to_string(),
        fields.get(1)?.parse().ok()?,
        fields.get(2)?.parse().ok()?,
        fields.get(19)?.to_string(),
    ))
}

/// A live process, other than the caller, that a cgroup holds.
#[derive(Debug, PartialEq, Eq)]
pub struct GroupMember {
    pub pid: u32,
    /// Its arguments joined by spaces, empty when they cannot be read.
    pub command: String,
}

/// The live processes other than this one that the cgroup whose directory is `group` holds,
/// in PID order.
///
/// A zombie has already ended, and a process that ended since the list was read is skipped.
pub fn group_members(group: &Path) -> std::io::Result<Vec<GroupMember>> {
    let own = std::process::id();
    let listed = fs::read_to_string(group.join("cgroup.procs"))?;
    let mut members = Vec::new();
    for value in listed.split_whitespace() {
        let pid = value.parse::<u32>().map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("cgroup.procs lists {value:?}, which is not a process ID"),
            )
        })?;
        if pid == own {
            continue;
        }
        let Some((state, ..)) = process_identity(pid) else {
            continue;
        };
        if !matches!(state.as_str(), "Z" | "X" | "x") {
            members.push(GroupMember {
                pid,
                command: process_command(pid),
            });
        }
    }
    members.sort_by_key(|member| member.pid);
    members.dedup_by_key(|member| member.pid);
    Ok(members)
}

fn process_command(pid: u32) -> String {
    fs::read(format!("/proc/{pid}/cmdline"))
        .unwrap_or_default()
        .split(|byte| *byte == 0)
        .filter(|argument| !argument.is_empty())
        .map(String::from_utf8_lossy)
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn process_start_token(pid: u32) -> Option<String> {
    process_identity(pid).map(|(_state, _parent, _process_group, token)| token)
}

pub fn same_process(pid: u32, token: &str) -> bool {
    process_identity(pid).is_some_and(|(state, _parent, _process_group, observed)| {
        !matches!(state.as_str(), "Z" | "X" | "x") && observed == token
    })
}

/// Whether `pid` (proven by `token`) is a live direct child of the live process
/// `parent_pid` (proven by `parent_token`). Unlike `same_worker_process`, the child need
/// not lead its own process group: a command started by a scratch launcher shares the
/// launcher's group.
pub fn direct_child_of(pid: u32, token: &str, parent_pid: u32, parent_token: &str) -> bool {
    let Some((state, observed_parent, _group, observed)) = process_identity(pid) else {
        return false;
    };
    if matches!(state.as_str(), "Z" | "X" | "x")
        || observed != token
        || observed_parent != parent_pid
    {
        return false;
    }
    same_process(parent_pid, parent_token)
}

pub fn is_descendant_process(
    pid: u32,
    token: &str,
    ancestor_pid: u32,
    ancestor_token: &str,
) -> bool {
    let mut current_pid = pid;
    let mut expected_token = token.to_owned();
    let mut visited = std::collections::BTreeSet::new();
    while current_pid > 0 && visited.insert(current_pid) {
        let Some((state, parent_pid, _process_group, observed)) = process_identity(current_pid)
        else {
            return false;
        };
        if matches!(state.as_str(), "Z" | "X" | "x") || observed != expected_token {
            return false;
        }
        if current_pid == ancestor_pid {
            return observed == ancestor_token;
        }
        let Some((_parent_state, _grandparent, _parent_group, parent_token)) =
            process_identity(parent_pid)
        else {
            return false;
        };
        current_pid = parent_pid;
        expected_token = parent_token;
    }
    false
}

pub fn same_worker_process(pid: Option<u32>, token: Option<&str>) -> bool {
    match (pid, token) {
        (Some(pid), Some(token)) => {
            process_identity(pid).is_some_and(|(state, _parent, process_group, observed)| {
                !matches!(state.as_str(), "Z" | "X" | "x")
                    && process_group == pid
                    && observed == token
            })
        }
        _ => false,
    }
}

pub fn worker_identity_conflicts(pid: Option<u32>, token: Option<&str>) -> bool {
    match (pid, token) {
        (Some(pid), Some(token)) => {
            process_identity(pid).is_some_and(|(_state, _parent, process_group, observed)| {
                process_group != pid || observed != token
            })
        }
        _ => false,
    }
}

pub fn process_group_exists(process_group: u32) -> bool {
    let Ok(process_group) = i32::try_from(process_group) else {
        return false;
    };
    // SAFETY: signal zero performs only an existence/permission probe for this numeric
    // process group and cannot deliver a signal.
    let result = unsafe { libc::kill(-process_group, 0) };
    if result == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

pub fn signal_process_group(pid: u32, signal: i32) -> Result<()> {
    let process_group = i32::try_from(pid).map_err(|_| {
        AppError::new(
            "broker-worker-identity-invalid",
            "worker PID is out of range",
        )
    })?;
    // SAFETY: kill receives a numeric process-group ID and signal. Negative PID targets
    // exactly the worker-owned process group established at spawn.
    let result = unsafe { libc::kill(-process_group, signal) };
    if result == 0 {
        return Ok(());
    }
    let error = std::io::Error::last_os_error();
    if error.raw_os_error() == Some(libc::ESRCH) {
        return Ok(());
    }
    Err(AppError::new(
        "broker-worker-signal-failed",
        format!("cannot signal worker process group: {error}"),
    ))
}

pub fn sync_file(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|error| {
            AppError::new(
                "broker-migration-backup-failed",
                format!("cannot sync migration backup: {error}"),
            )
        })
}

#[cfg(test)]
mod tests {
    use super::{GroupMember, group_members};
    use std::fs;
    use std::process::{Command, Stdio};

    #[test]
    fn group_members_are_the_live_listed_processes_other_than_the_caller() {
        let group = std::env::temp_dir().join(format!(
            "agcoord-group-members-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir(&group).unwrap();
        let mut running = Command::new("sleep")
            .arg("30")
            .stdin(Stdio::null())
            .spawn()
            .unwrap();
        // An exited child that is not yet reaped is a zombie: it has already ended.
        let mut ended = Command::new("true").spawn().unwrap();
        let ended_pid = ended.id();
        while fs::read_to_string(format!("/proc/{ended_pid}/stat"))
            .is_ok_and(|stat| !stat.contains(") Z "))
        {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let mut reaped = Command::new("true").spawn().unwrap();
        let reaped_pid = reaped.id();
        reaped.wait().unwrap();
        fs::write(
            group.join("cgroup.procs"),
            format!(
                "{reaped_pid}\n{}\n{ended_pid}\n{}\n{}\n",
                running.id(),
                std::process::id(),
                running.id()
            ),
        )
        .unwrap();
        let members = group_members(&group);
        running.kill().unwrap();
        running.wait().unwrap();
        ended.wait().unwrap();
        assert_eq!(
            members.unwrap(),
            vec![GroupMember {
                pid: running.id(),
                command: "sleep 30".to_owned(),
            }]
        );

        fs::write(group.join("cgroup.procs"), "12 x\n").unwrap();
        assert_eq!(
            group_members(&group).unwrap_err().kind(),
            std::io::ErrorKind::InvalidData
        );
        fs::remove_dir_all(&group).unwrap();
    }
}
